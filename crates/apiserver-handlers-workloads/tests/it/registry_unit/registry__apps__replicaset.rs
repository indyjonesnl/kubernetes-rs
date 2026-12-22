//! Unit tests moved from `src/registry/apps/replicaset.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::rest::GarbageCollectionPolicy;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_apiserver_registry::scale::Scalable;
    pub use kubernetes_rs_apiserver_registry::scale::ScaleRest;
    pub use kubernetes_rs_apiserver_registry::ssa::ResetFields;
    pub use kubernetes_rs_common::equality::semantic_equal;
    pub use kubernetes_rs_common::resources::{
        ReplicaSet, ReplicaSetStatus, Scale, ScaleSpec, ScaleStatus,
    };
    pub use kubernetes_rs_common::types::{ObjectMeta, TypeMeta};
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::apps::{
        validate_replicaset, validate_replicaset_status_update, validate_replicaset_update,
    };
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use kubernetes_rs_validation_base::metav1::is_dns1123_label;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_handlers_workloads::registry::apps::replicaset::*;
    use std::collections::HashMap;

    fn replica_set() -> ReplicaSet {
        let mut rs: ReplicaSet = serde_json::from_value(serde_json::json!({
            "apiVersion": "apps/v1", "kind": "ReplicaSet",
            "metadata": {"name": "r", "namespace": "default", "generation": 4},
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": "r"}},
                "template": {
                    "metadata": {"labels": {"app": "r"}},
                    "spec": {"containers": [{"name": "c", "image": "i"}]}
                }
            },
            "status": {"replicas": 1}
        }))
        .unwrap();
        convert_to_internal(&mut rs);
        rs
    }

    fn ctx() -> RequestContext {
        RequestContext::new(Some("default"))
    }

    #[test]
    fn strategy_flags_match_upstream() {
        assert!(Strategy.namespace_scoped());
        assert!(!Strategy.allow_create_on_update());
        assert!(Strategy.allow_unconditional_update());
        assert_eq!(
            Strategy.default_garbage_collection_policy(&ctx()),
            Some(GarbageCollectionPolicy::DeleteDependents)
        );
        assert!(!StatusStrategy.allow_create_on_update());
        assert!(StatusStrategy.allow_unconditional_update());
    }

    /// strategy.go:80-86.
    #[test]
    fn prepare_for_create_resets_status_and_generation() {
        let mut rs = replica_set();
        Strategy.prepare_for_create(&ctx(), &mut rs);
        assert_eq!(rs.status, Some(ReplicaSetStatus::default()));
        assert_eq!(rs.metadata.generation, Some(1));
    }

    /// strategy.go:90-109: only a spec change bumps the generation.
    #[test]
    fn prepare_for_update_keeps_status_and_bumps_generation_on_spec() {
        let old = replica_set();

        let mut annotated = old.clone();
        annotated.status = None;
        annotated.metadata.annotations = Some(HashMap::from([("a".into(), "1".into())]));
        Strategy.prepare_for_update(&ctx(), &mut annotated, &old);
        assert_eq!(annotated.status, old.status);
        assert_eq!(
            annotated.metadata.generation,
            Some(4),
            "annotations do not bump"
        );

        let mut scaled = old.clone();
        scaled.spec.replicas = 3;
        Strategy.prepare_for_update(&ctx(), &mut scaled, &old);
        assert_eq!(scaled.metadata.generation, Some(5));
    }

    /// strategy.go:209-215: spec is kept, labels are not reset.
    #[test]
    fn status_prepare_for_update_keeps_spec_only() {
        let old = replica_set();
        let mut new = old.clone();
        new.spec.replicas = 9;
        new.metadata.labels = Some(HashMap::from([("l".into(), "new".into())]));
        new.status = Some(ReplicaSetStatus {
            replicas: 2,
            ..ReplicaSetStatus::default()
        });
        StatusStrategy.prepare_for_update(&ctx(), &mut new, &old);
        assert_eq!(new.spec.replicas, 1);
        assert_eq!(new.metadata.labels.unwrap()["l"], "new");
        assert_eq!(new.status.unwrap().replicas, 2);
    }

    /// storage.go:266-288.
    #[test]
    fn scale_from_replica_set_maps_replicas_and_selector() {
        let rs = replica_set();
        let scale = scale_from_replica_set(&rs).unwrap();
        assert_eq!(scale.spec.replicas, 1);
        assert_eq!(scale.status.replicas, 1);
        assert_eq!(scale.status.selector, "app=r");
        assert_eq!(scale.metadata.name, "r");
    }

    /// Upstream `dropDisabledStatusFields` (strategy.go): gate off and the old
    /// status lacks the field -> dropped; old has it, or gate on -> kept.
    #[test]
    #[serial_test::serial]
    fn status_drops_terminating_replicas_when_gate_off() {
        use kubernetes_rs_common::feature_gates::{self, Feature};
        let _gate =
            feature_gates::with_feature(Feature::DeploymentReplicaSetTerminatingReplicas, false);
        let old = replica_set();
        let mut new = old.clone();
        new.status = Some(ReplicaSetStatus {
            terminating_replicas: Some(3),
            ..Default::default()
        });
        StatusStrategy.prepare_for_update(&ctx(), &mut new, &old);
        assert_eq!(new.status.unwrap().terminating_replicas, None);

        let mut old2 = replica_set();
        old2.status = Some(ReplicaSetStatus {
            terminating_replicas: Some(1),
            ..Default::default()
        });
        let mut new2 = old2.clone();
        new2.status = Some(ReplicaSetStatus {
            terminating_replicas: Some(3),
            ..Default::default()
        });
        StatusStrategy.prepare_for_update(&ctx(), &mut new2, &old2);
        assert_eq!(new2.status.unwrap().terminating_replicas, Some(3));
    }

    #[test]
    #[serial_test::serial]
    fn status_keeps_terminating_replicas_when_gate_on() {
        let old = replica_set();
        let mut new = old.clone();
        new.status = Some(ReplicaSetStatus {
            terminating_replicas: Some(3),
            ..Default::default()
        });
        StatusStrategy.prepare_for_update(&ctx(), &mut new, &old);
        assert_eq!(new.status.unwrap().terminating_replicas, Some(3));
    }

    fn with_template_node_selector(o: &mut ReplicaSet) {
        o.spec.template.spec.node_selector = Some(HashMap::from([(
            "beta.kubernetes.io/os".to_string(),
            "linux".to_string(),
        )]));
    }

    /// `GetWarningsForPodTemplate` on create, rooted at `spec.template`.
    #[test]
    fn create_warns_about_the_pod_template() {
        let mut o = replica_set();
        assert!(Strategy
            .warnings_on_create(&ctx(), &o)
            .iter()
            .all(|w| !w.contains("nodeSelector")));
        with_template_node_selector(&mut o);
        let warnings = Strategy.warnings_on_create(&ctx(), &o);
        assert!(warnings.contains(&r#"spec.template.spec.nodeSelector[beta.kubernetes.io/os]: deprecated since v1.14; use "kubernetes.io/os" instead"#.to_string()), "{warnings:?}");
    }

    /// Only a changed generation re-evaluates the template.
    #[test]
    fn update_warns_only_when_the_generation_changed() {
        let old = replica_set();
        let mut new = old.clone();

        with_template_node_selector(&mut new);
        assert!(Strategy.warnings_on_update(&ctx(), &new, &old).is_empty());
        new.metadata.generation = Some(old.metadata.generation.unwrap() + 1);
        let warnings = Strategy.warnings_on_update(&ctx(), &new, &old);
        assert_eq!(warnings, vec![r#"spec.template.spec.nodeSelector[beta.kubernetes.io/os]: deprecated since v1.14; use "kubernetes.io/os" instead"#.to_string()]);
    }
}
