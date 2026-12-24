//! Route table for the core-pod handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{
    routing::{any, get, post},
    Router,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The core-pod group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // Pods
        .route(
            "/api/v1/namespaces/:namespace/pods",
            get(crate::pod::list)
                .post(crate::pod::create)
                .delete(crate::pod::deletecollection_pods),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name",
            get(crate::pod::get)
                .put(crate::pod::update)
                .patch(crate::pod::patch)
                .delete(crate::pod::delete_pod),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/status",
            get(crate::pod::get_status)
                .put(crate::pod::update_status)
                .patch(crate::pod::patch_status),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/log",
            get(crate::pod_subresources::get_logs),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/exec",
            get(crate::pod_subresources::exec).post(crate::pod_subresources::exec),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/attach",
            get(crate::pod_subresources::attach).post(crate::pod_subresources::attach),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/portforward",
            get(crate::pod_subresources::portforward).post(crate::pod_subresources::portforward),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/binding",
            post(crate::pod::create_binding),
        )
        .route(
            "/api/v1/namespaces/:namespace/bindings",
            post(crate::pod::create_legacy_binding),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/eviction",
            post(crate::pod::create_eviction),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/resize",
            get(crate::pod::get_resize)
                .put(crate::pod::update_resize)
                .patch(crate::pod::patch_resize),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/ephemeralcontainers",
            get(crate::pod::get_ephemeralcontainers)
                .put(crate::pod::update_ephemeralcontainers)
                .patch(crate::pod::patch_ephemeralcontainers),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/proxy",
            any(crate::proxy::proxy_pod_root),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/proxy/",
            any(crate::proxy::proxy_pod_root),
        )
        .route(
            "/api/v1/namespaces/:namespace/pods/:name/proxy/*path",
            any(crate::proxy::proxy_pod),
        )
        // Watch pods in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/pods",
            get(crate::watches::watch_pods),
        )
        // Pods (all namespaces)
        .route("/api/v1/pods", get(crate::pod::list_all_pods))
        .route(
            "/api/v1/namespaces/:namespace/services/:name/proxy",
            any(crate::proxy::proxy_service_root),
        )
        .route(
            "/api/v1/namespaces/:namespace/services/:name/proxy/",
            any(crate::proxy::proxy_service_root),
        )
        .route(
            "/api/v1/namespaces/:namespace/services/:name/proxy/*path",
            any(crate::proxy::proxy_service),
        )
        // Nodes
        .route(
            "/api/v1/nodes",
            get(crate::node::list)
                .post(crate::node::create)
                .delete(crate::node::deletecollection_nodes),
        )
        .route(
            "/api/v1/nodes/:name",
            get(crate::node::get)
                .put(crate::node::update)
                .patch(crate::node::patch)
                .delete(crate::node::delete_node),
        )
        .route(
            "/api/v1/nodes/:name/status",
            get(crate::node::get_status)
                .put(crate::node::update_status)
                .patch(crate::node::patch_status),
        )
        .route(
            "/api/v1/nodes/:name/proxy",
            any(crate::proxy::proxy_node_root),
        )
        .route(
            "/api/v1/nodes/:name/proxy/",
            any(crate::proxy::proxy_node_root),
        )
        .route(
            "/api/v1/nodes/:name/proxy/*path",
            any(crate::proxy::proxy_node),
        )
        // Watch nodes (cluster-scoped)
        .route("/api/v1/watch/nodes", get(crate::watches::watch_nodes))
}
