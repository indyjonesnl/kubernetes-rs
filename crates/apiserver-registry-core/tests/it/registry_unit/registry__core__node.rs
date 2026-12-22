//! Unit tests moved from `src/registry/core/node.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_apiserver_registry::ssa::ResetFields;
    pub use kubernetes_rs_common::feature_gates::{self, Feature};
    pub use kubernetes_rs_common::resources::Node;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::ipaddress::get_warnings_for_cidr;
    pub use kubernetes_rs_validation::node::{validate_node, validate_node_update};
    pub use kubernetes_rs_validation_base::field::{ErrorList, Path};
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_registry_core::node::*;
    use kubernetes_rs_common::resources::NodeStatus;

    fn node(status: serde_json::Value) -> Node {
        let mut node: Node = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": "n", "resourceVersion": "1"},
            "spec": {"podCIDRs": ["10.0.0.0/24"]},
            "status": status
        }))
        .unwrap();
        convert_to_internal(&mut node);
        node
    }

    fn ctx() -> RequestContext {
        RequestContext::new(None)
    }

    #[test]
    fn strategy_flags_match_upstream() {
        assert!(!Strategy.namespace_scoped());
        assert!(!Strategy.allow_create_on_update());
        assert!(Strategy.allow_unconditional_update());
        assert!(Strategy.default_garbage_collection_policy(&ctx()).is_none());
        assert!(!StatusStrategy.namespace_scoped());
        assert!(!StatusStrategy.allow_create_on_update());
        assert!(StatusStrategy.allow_unconditional_update());
    }

    /// `SetDefaults_NodeStatus` (v1/defaults.go:346-354).
    #[test]
    fn allocatable_defaults_to_capacity() {
        let n = node(serde_json::json!({"capacity": {"cpu": "2"}}));
        assert_eq!(
            n.status.unwrap().allocatable,
            Some([("cpu".to_string(), "2".to_string())].into())
        );
    }

    /// `TestNodeStrategy` (strategy_test.go): create keeps status, but not
    /// `status.config` or, with its gate off, `status.declaredFeatures`.
    #[test]
    fn create_keeps_status_but_drops_disabled_fields() {
        let mut n = node(serde_json::json!({
            "capacity": {"cpu": "2"},
            "config": {"error": "x"},
            "declaredFeatures": ["A"]
        }));
        Strategy.prepare_for_create(&ctx(), &mut n);
        let status = n.status.as_ref().unwrap();
        assert_eq!(status.capacity.as_ref().unwrap()["cpu"], "2");
        assert!(status.config.is_none());
        assert!(status.declared_features.is_none());
        let errs = Strategy.validate(&ctx(), &n);
        assert!(errs.is_empty(), "{errs:?}");
    }

    #[test]
    fn update_keeps_status_and_status_update_keeps_spec() {
        let old = node(serde_json::json!({"capacity": {"cpu": "2"}}));
        let mut new = node(serde_json::json!({"capacity": {"cpu": "9"}}));
        new.spec.as_mut().unwrap().unschedulable = Some(true);
        Strategy.prepare_for_update(&ctx(), &mut new, &old);
        assert_eq!(
            new.status.as_ref().unwrap().capacity,
            old.status.as_ref().unwrap().capacity
        );
        assert_eq!(new.spec.as_ref().unwrap().unschedulable, Some(true));

        let mut status =
            node(serde_json::json!({"capacity": {"cpu": "9"}, "config": {"error": "x"}}));
        status.spec.as_mut().unwrap().unschedulable = Some(true);
        StatusStrategy.prepare_for_update(&ctx(), &mut status, &old);
        assert_eq!(status.spec.as_ref().unwrap().unschedulable, None);
        let s: &NodeStatus = status.status.as_ref().unwrap();
        assert_eq!(s.capacity.as_ref().unwrap()["cpu"], "9");
        assert!(s.config.is_none(), "config was not in use");
    }

    /// `nodeWarnings` (strategy.go:306-311) with `GetWarningsForCIDR`.
    #[test]
    fn an_ambiguous_pod_cidr_warns() {
        let mut n = node(serde_json::json!({}));
        n.spec.as_mut().unwrap().pod_cidrs = Some(vec!["10.0.0.8/24".into()]);
        assert_eq!(
            Strategy.warnings_on_create(&ctx(), &n),
            vec![
                r#"spec.podCIDRs[0]: CIDR value "10.0.0.8/24" is ambiguous in this context (should be "10.0.0.0/24" or "10.0.0.8/32"?)"#
            ]
        );
    }
    fn with_spec(f: impl FnOnce(&mut kubernetes_rs_common::resources::NodeSpec)) -> Node {
        let mut n = node(serde_json::json!({}));
        f(n.spec.as_mut().unwrap());
        n
    }

    fn config_source() -> Option<kubernetes_rs_common::resources::node::NodeConfigSource> {
        Some(kubernetes_rs_common::resources::node::NodeConfigSource { config_map: None })
    }

    /// `dropDisabledFields` (strategy.go:94-105): `spec.configSource` is cleared
    /// on create, and on update unless the old node already used it.
    #[test]
    fn config_source_is_dropped_on_create_and_on_update_unless_in_use() {
        let mut created = with_spec(|s| s.config_source = config_source());
        Strategy.prepare_for_create(&ctx(), &mut created);
        assert!(created.spec.unwrap().config_source.is_none());

        let old = with_spec(|_| {});
        let mut updated = with_spec(|s| s.config_source = config_source());
        Strategy.prepare_for_update(&ctx(), &mut updated, &old);
        assert!(updated.spec.unwrap().config_source.is_none());

        let old = with_spec(|s| s.config_source = config_source());
        let mut updated = with_spec(|s| s.config_source = config_source());
        Strategy.prepare_for_update(&ctx(), &mut updated, &old);
        assert!(updated.spec.unwrap().config_source.is_some());
    }

    /// `TestWarningOnUpdateAndCreate` (strategy_test.go:288-377): (old, new, text).
    #[test]
    fn config_source_and_external_id_warn_like_upstream() {
        let cs =
            |n: &mut kubernetes_rs_common::resources::NodeSpec| n.config_source = config_source();
        let ext = |n: &mut kubernetes_rs_common::resources::NodeSpec| {
            n.external_id = Some("externalID".into())
        };
        let cases: Vec<(Node, Node, &str)> = vec![
            (with_spec(|_| {}), with_spec(|_| {}), ""),
            (
                with_spec(|_| {}),
                with_spec(cs),
                "spec.configSource: the feature is removed",
            ),
            (
                with_spec(cs),
                with_spec(cs),
                "spec.configSource: the feature is removed",
            ),
            (with_spec(cs), with_spec(|_| {}), ""),
            (
                with_spec(|_| {}),
                with_spec(ext),
                "spec.externalID: this field is deprecated, and is unused by Kubernetes",
            ),
            (
                with_spec(ext),
                with_spec(ext),
                "spec.externalID: this field is deprecated, and is unused by Kubernetes",
            ),
            (with_spec(ext), with_spec(|_| {}), ""),
        ];
        for (i, (old, new, text)) in cases.iter().enumerate() {
            // The harness's nodes carry podCIDRs 10.0.0.0/24, which does not warn.
            for got in [
                Strategy.warnings_on_update(&ctx(), new, old),
                Strategy.warnings_on_create(&ctx(), new),
            ] {
                if text.is_empty() {
                    assert!(got.is_empty(), "case {i}: {got:?}");
                } else {
                    assert_eq!(got, vec![text.to_string()], "case {i}");
                }
            }
        }
    }
}
