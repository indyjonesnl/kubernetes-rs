//! Unit tests moved from `src/registry/certificates/clustertrustbundle.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_common::resources::ClusterTrustBundle;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::clustertrustbundle::{
        validate_cluster_trust_bundle, validate_cluster_trust_bundle_update,
        ValidateClusterTrustBundleOptions,
    };
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_handlers_auth::registry::certificates::clustertrustbundle::*;

    /// strategy_test.go:26-48.
    #[test]
    fn strategy_flags_and_warnings() {
        let s = Strategy;
        let obj = ClusterTrustBundle::default();
        let ctx = RequestContext::new(None);
        assert!(RestCreateStrategy::warnings_on_create(&s, &ctx, &obj).is_empty());
        assert!(!RestUpdateStrategy::<ClusterTrustBundle>::allow_create_on_update(&s));
        assert!(RestUpdateStrategy::warnings_on_update(&s, &ctx, &obj, &obj).is_empty());
        assert!(!RestUpdateStrategy::<ClusterTrustBundle>::allow_unconditional_update(&s));
        assert!(!NamespaceScopedStrategy::namespace_scoped(&s));
    }
}
