//! `WithMuxAndDiscoveryComplete` + the not-found handler through the real
//! router (mux_discovery_complete_test.go, not_found_handler_test.go).
//!
//! Before `MuxAndDiscoveryComplete` an unknown path under any route set
//! (public health paths, protected API paths, the root) is a negotiated 503
//! while served paths are unaffected; after it, unknown paths are 404. A
//! fresh lifecycle per test: the process-wide singleton is one-shot and
//! shared, as upstream's tests construct fresh lifecycle signals.

use std::sync::Arc;

use axum::{body::Body, http::Request, http::StatusCode};
use kubernetes_rs_api_server::{
    lifecycle::ApiServerLifecycle, router::build_router_with_lifecycle, state::ApiServerState,
};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn req(uri: &str) -> Request<Body> {
    Request::builder().uri(uri).body(Body::empty()).unwrap()
}

#[tokio::test]
async fn real_router_unknown_paths_are_503_until_complete() {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let l: &'static ApiServerLifecycle = Box::leak(Box::new(ApiServerLifecycle::new()));
    let router = build_router_with_lifecycle(Arc::new(state), l);
    l.track_mux_and_discovery();
    for path in [
        "/some-unknown-path",
        "/healthz/unknown-check",
        "/apis/unknown.example.com/v1/things",
        "/api/v1/unknownthings",
    ] {
        let resp = router.clone().oneshot(req(path)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(resp.headers()["retry-after"], "5", "{path}");
    }
    for path in ["/healthz", "/version", "/api/v1/namespaces"] {
        let resp = router.clone().oneshot(req(path)).await.unwrap();
        assert_ne!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_ne!(resp.status(), StatusCode::NOT_FOUND, "{path}");
    }
    l.signals.mux_and_discovery_complete.signal();
    for path in ["/some-unknown-path", "/apis/unknown.example.com/v1/things"] {
        let resp = router.clone().oneshot(req(path)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{path}");
    }
}
