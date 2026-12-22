//! Unit tests moved from `src/registry/coordination/lease.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_common::resources::Lease;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::lease::validate_lease;
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_handlers_sched_net::registry::coordination::lease::*;

    fn lease(spec: serde_json::Value) -> Lease {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
            "metadata": {"name": "l", "namespace": "default"}, "spec": spec
        }))
        .unwrap()
    }

    fn ctx() -> RequestContext {
        RequestContext::new(Some("default"))
    }

    #[test]
    fn strategy_flags_match_upstream() {
        assert!(Strategy.namespace_scoped());
        assert!(Strategy.allow_create_on_update());
        assert!(!Strategy.allow_unconditional_update());
    }

    /// `TestLeaseStrategy`-style check of the CoordinatedLeaderElection-off
    /// drop (strategy.go:47-70).
    #[test]
    #[serial_test::serial]
    fn gated_fields_are_dropped_unless_already_stored() {
        let gated = serde_json::json!({
            "holderIdentity": "h", "strategy": "OldestEmulationVersion",
            "preferredHolder": "p"
        });
        let mut created = lease(gated.clone());
        Strategy.prepare_for_create(&ctx(), &mut created);
        let spec = created.spec.as_ref().unwrap();
        assert!(spec.strategy.is_none() && spec.preferred_holder.is_none());

        let old = lease(gated.clone());
        let mut kept = lease(gated.clone());
        Strategy.prepare_for_update(&ctx(), &mut kept, &old);
        assert_eq!(
            kept.spec.as_ref().unwrap().strategy.as_deref(),
            Some("OldestEmulationVersion")
        );

        let mut dropped = lease(gated);
        Strategy.prepare_for_update(&ctx(), &mut dropped, &lease(serde_json::json!({})));
        assert!(dropped.spec.as_ref().unwrap().strategy.is_none());
    }

    /// With CoordinatedLeaderElection enabled, `PrepareForCreate` and
    /// `PrepareForUpdate` keep `strategy` and `preferredHolder`
    /// (strategy.go:50, :61).
    #[test]
    #[serial_test::serial]
    fn gated_fields_are_kept_when_gate_enabled() {
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        let _g = with_feature(Feature::CoordinatedLeaderElection, true);
        let gated = serde_json::json!({
            "holderIdentity": "h", "strategy": "OldestEmulationVersion",
            "preferredHolder": "p"
        });
        let mut created = lease(gated.clone());
        Strategy.prepare_for_create(&ctx(), &mut created);
        let spec = created.spec.as_ref().unwrap();
        assert!(spec.strategy.is_some() && spec.preferred_holder.is_some());
        let mut updated = lease(gated);
        Strategy.prepare_for_update(&ctx(), &mut updated, &lease(serde_json::json!({})));
        assert!(updated.spec.as_ref().unwrap().strategy.is_some());
    }
}
