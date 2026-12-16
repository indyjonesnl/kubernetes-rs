//! Route table for the ops handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The ops group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // FlowControl API Priority and Fairness - PriorityLevelConfigurations (cluster-scoped)
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations",
            get(crate::flowcontrol::list_priority_level_configurations)
                .post(crate::flowcontrol::create_priority_level_configuration)
                .delete(crate::flowcontrol::deletecollection_prioritylevelconfigurations),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations/:name",
            get(crate::flowcontrol::get_priority_level_configuration)
                .put(crate::flowcontrol::update_priority_level_configuration)
                .patch(crate::flowcontrol::patch_priority_level_configuration)
                .delete(crate::flowcontrol::delete_priority_level_configuration),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations/:name/status",
            get(crate::flowcontrol::get_priority_level_configuration_status)
                .put(crate::flowcontrol::update_priority_level_configuration_status)
                .patch(crate::flowcontrol::patch_priority_level_configuration_status),
        )
        // FlowControl API - FlowSchemas (cluster-scoped)
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas",
            get(crate::flowcontrol::list_flow_schemas)
                .post(crate::flowcontrol::create_flow_schema)
                .delete(crate::flowcontrol::deletecollection_flowschemas),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas/:name",
            get(crate::flowcontrol::get_flow_schema)
                .put(crate::flowcontrol::update_flow_schema)
                .patch(crate::flowcontrol::patch_flow_schema)
                .delete(crate::flowcontrol::delete_flow_schema),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas/:name/status",
            get(crate::flowcontrol::get_flow_schema_status)
                .put(crate::flowcontrol::update_flow_schema_status)
                .patch(crate::flowcontrol::patch_flow_schema_status),
        )
        // Metrics API - metrics.k8s.io/v1beta1
        .route(
            "/apis/metrics.k8s.io/v1beta1/nodes/:name",
            get(crate::metrics::get_node_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/nodes",
            get(crate::metrics::list_node_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/namespaces/:namespace/pods/:name",
            get(crate::metrics::get_pod_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/namespaces/:namespace/pods",
            get(crate::metrics::list_pod_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/pods",
            get(crate::metrics::list_all_pod_metrics),
        )
}
