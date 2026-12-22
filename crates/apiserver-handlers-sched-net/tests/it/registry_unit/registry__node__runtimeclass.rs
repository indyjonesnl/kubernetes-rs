//! Unit tests moved from `src/registry/node/runtimeclass.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_common::resources::RuntimeClass;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::runtimeclass::{
        get_warnings_for_runtime_class, validate_runtime_class, validate_runtime_class_update,
    };
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_handlers_sched_net::registry::node::runtimeclass::*;

    fn rc(handler: &str) -> RuntimeClass {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "node.k8s.io/v1", "kind": "RuntimeClass",
            "metadata": {"name": "rc"}, "handler": handler
        }))
        .unwrap()
    }

    fn ctx() -> RequestContext {
        RequestContext::new(None)
    }

    #[test]
    fn strategy_matches_upstream() {
        assert!(!Strategy.namespace_scoped());
        assert!(Strategy.allow_create_on_update());
        assert!(!Strategy.allow_unconditional_update());
        assert!(Strategy.validate(&ctx(), &rc("runc")).is_empty());
        let errs = Strategy.validate_update(&ctx(), &rc("crun"), &rc("runc"));
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert_eq!(errs[0].field, "handler");
    }

    /// `GetWarningsForRuntimeClass` (pkg/api/node/util.go:47-60).
    #[test]
    fn a_deprecated_node_label_warns() {
        let mut obj = rc("runc");
        obj.scheduling = serde_json::from_value(serde_json::json!({
            "nodeSelector": {"beta.kubernetes.io/os": "linux", "kubernetes.io/os": "linux"}
        }))
        .unwrap();
        assert_eq!(
            Strategy.warnings_on_create(&ctx(), &obj),
            vec![
                "scheduling.nodeSelector: deprecated since v1.14; use \"kubernetes.io/os\" instead"
                    .to_string()
            ]
        );
    }
}
