//! Unit tests moved from `src/handlers/poddisruptionbudget.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use axum::{
        body::Bytes,
        extract::{Path, Query, State},
        http::HeaderMap,
        response::{IntoResponse, Response},
        Extension,
    };
    pub use kubernetes_rs_apiserver_endpoints::endpoints::handlers as endpoints;
    pub use kubernetes_rs_apiserver_endpoints::endpoints::handlers::RequestScope;
    pub use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
    pub use kubernetes_rs_apiserver_registry::policy::poddisruptionbudget;
    pub use kubernetes_rs_common::{
        admission::{GroupVersionKind, GroupVersionResource},
        authz::{Decision, RequestAttributes},
        resources::PodDisruptionBudget,
        List, Result,
    };
    pub use kubernetes_rs_middleware::AuthContext;
    pub use kubernetes_rs_storage::build_prefix;
    pub use std::collections::HashMap;
    pub use std::sync::Arc;
    pub use tracing::debug;
}

mod tests {
    use kubernetes_rs_common::resources::PodDisruptionBudget;
    use kubernetes_rs_common::resources::{IntOrString, PodDisruptionBudgetSpec};
    use kubernetes_rs_common::types::LabelSelector;
    use std::collections::HashMap;

    #[test]
    fn test_pdb_handler_structure() {
        // Basic test to ensure handler structure is correct
        let spec = PodDisruptionBudgetSpec {
            min_available: Some(IntOrString::Int(2)),
            max_unavailable: None,
            selector: Some(LabelSelector {
                match_labels: Some(HashMap::from([("app".to_string(), "web".to_string())])),
                match_expressions: None,
            }),
            unhealthy_pod_eviction_policy: None,
        };

        let pdb = PodDisruptionBudget::new("test-pdb", "default", spec);
        assert_eq!(pdb.metadata.name, "test-pdb");
        assert_eq!(pdb.metadata.namespace, Some("default".to_string()));
    }
}
