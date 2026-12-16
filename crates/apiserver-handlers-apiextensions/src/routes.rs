//! Route table for the apiextensions handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{routing::get, Router};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The apiextensions group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // CustomResourceDefinitions (cluster-scoped)
        .route(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
            get(crate::crd::list_crds)
                .post(crate::crd::create_crd)
                .delete(crate::crd::deletecollection_customresourcedefinitions),
        )
        .route(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/:name",
            get(crate::crd::get_crd)
                .put(crate::crd::update_crd)
                .patch(crate::crd::patch_crd)
                .delete(crate::crd::delete_crd),
        )
        .route(
            "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/:name/status",
            get(crate::crd::get_crd_status)
                .put(crate::crd::update_crd_status)
                .patch(crate::crd::patch_crd_status),
        )
        // APIService (cluster-scoped, aggregator layer). Handlers require
        // Extension<AuthContext> for authz checks, so these routes must live
        // in protected_routes — the public discovery route at
        // /apis/apiregistration.k8s.io/v1 stays public (no AuthContext).
        .route(
            "/apis/apiregistration.k8s.io/v1/apiservices",
            get(crate::apiservice::list_apiservices)
                .post(crate::apiservice::create_apiservice)
                .delete(crate::apiservice::deletecollection_apiservices),
        )
        .route(
            "/apis/apiregistration.k8s.io/v1/apiservices/:name",
            get(crate::apiservice::get_apiservice)
                .put(crate::apiservice::update_apiservice)
                .patch(crate::apiservice::patch_apiservice)
                .delete(crate::apiservice::delete_apiservice),
        )
        .route(
            "/apis/apiregistration.k8s.io/v1/apiservices/:name/status",
            get(crate::apiservice::get_apiservice_status)
                .put(crate::apiservice::update_apiservice_status)
                .patch(crate::apiservice::patch_apiservice_status),
        )
        // Custom Metrics API - custom.metrics.k8s.io/v1beta2
        .route(
            "/apis/custom.metrics.k8s.io/v1beta2/namespaces/:namespace/:resource/:name/:metric",
            get(crate::custom_metrics::get_custom_metric),
        )
        .route(
            "/apis/custom.metrics.k8s.io/v1beta2/namespaces/:namespace/:resource/:metric",
            get(crate::custom_metrics::list_custom_metrics),
        )
        .route(
            "/apis/custom.metrics.k8s.io/v1beta2/namespaces/:namespace/metrics/:metric",
            get(crate::custom_metrics::get_namespace_metric),
        )
        .route(
            "/apis/custom.metrics.k8s.io/v1beta2/:resource/:name/:metric",
            get(crate::custom_metrics::get_cluster_metric),
        )
        // External Metrics API - external.metrics.k8s.io/v1beta1
        .route(
            "/apis/external.metrics.k8s.io/v1beta1/namespaces/:namespace/:metric",
            get(crate::external_metrics::list_external_metrics),
        )
        // Watch routes for remaining resource types
        .route(
            "/apis/apiextensions.k8s.io/v1/watch/customresourcedefinitions",
            get(crate::watches::watch_crds),
        )
}
