//! Unit tests moved from `src/registry/core/configmap.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_api_server::registry::generic::Store;
    pub use kubernetes_rs_api_server::registry::rest::{
        GroupResource, NamespaceScopedStrategy, RequestContext, RestCreateStrategy,
        RestDeleteStrategy, RestUpdateStrategy,
    };
    pub use kubernetes_rs_common::resources::ConfigMap;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::configmap::{
        validate_config_map, validate_config_map_update,
    };
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_api_server::registry::core::configmap::*;

    /// The strategy flags `strategy_test.go` and the store configuration pin.
    #[test]
    fn strategy_flags_match_upstream() {
        assert!(Strategy.namespace_scoped());
        assert!(!Strategy.allow_create_on_update());
        assert!(Strategy.allow_unconditional_update());
        let ctx = RequestContext::new(Some("default"));
        assert!(Strategy.default_garbage_collection_policy(&ctx).is_none());
        assert!(Strategy.graceful().is_none());
    }
}
