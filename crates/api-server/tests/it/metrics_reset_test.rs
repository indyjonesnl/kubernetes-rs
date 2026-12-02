//! `--profiling` selects `routes.MetricsWithReset` over `routes.DefaultMetrics`
//! (apiserver/pkg/server/config.go:1114-1123): `DELETE /metrics` resets the
//! resettable metrics and answers `metrics reset\n`
//! (component-base/metrics/http.go:77-87). Driven through `build_router`, so
//! the authentication chain and the disabled-mode fallback are in play.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn app(profiling: bool, skip_auth: bool, anonymous: bool) -> (axum::Router, Arc<MetricsRegistry>) {
    let metrics = Arc::new(MetricsRegistry::new().with_api_server_metrics().unwrap());
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"metrics-reset-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        metrics.clone(),
        skip_auth,
    )
    .with_profiling_enabled(profiling)
    .with_anonymous_enabled(anonymous);
    (build_router(Arc::new(state), None), metrics)
}

async fn call(app: &axum::Router, method: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .method(method)
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

const SERIES: &str = "kubernetes_rs_api_errors_total{type=\"boom\"} 1";

#[tokio::test]
async fn delete_metrics_resets_vec_metrics_when_profiling_is_enabled() {
    let (app, metrics) = app(true, true, true);
    metrics
        .api_server
        .as_ref()
        .unwrap()
        .errors_total
        .with_label_values(&["boom"])
        .inc();
    let (s, b) = call(&app, "GET").await;
    assert_eq!(s, StatusCode::OK);
    assert!(b.contains(SERIES), "{b}");

    let (s, b) = call(&app, "DELETE").await;
    assert_eq!((s, b.as_str()), (StatusCode::OK, "metrics reset\n"));

    let (_, b) = call(&app, "GET").await;
    assert!(!b.contains("type=\"boom\""), "series survived reset: {b}");
}

#[tokio::test]
async fn delete_metrics_is_not_routed_when_profiling_is_disabled() {
    let (app, metrics) = app(false, true, true);
    metrics
        .api_server
        .as_ref()
        .unwrap()
        .errors_total
        .with_label_values(&["boom"])
        .inc();
    // DefaultMetrics: GET only.
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::METHOD_NOT_ALLOWED);
    let (_, b) = call(&app, "GET").await;
    assert!(b.contains(SERIES), "{b}");
}

#[tokio::test]
async fn delete_metrics_requires_authentication() {
    // `--anonymous-auth=false`: an unauthenticated DELETE must hit the chain's
    // 401 (with anonymous on, AlwaysAllowAuthorizer would admit it).
    let (app, _) = app(true, false, false);
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}
