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

fn app(profiling: bool, anonymous: bool) -> (axum::Router, Arc<MetricsRegistry>) {
    let metrics = Arc::new(MetricsRegistry::new().with_api_server_metrics().unwrap());
    let state = ApiServerState::new(
        Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new()))),
        Arc::new(TokenManager::new(b"metrics-reset-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        metrics.clone(),
    )
    .with_profiling_enabled(profiling)
    .with_anonymous_enabled(anonymous);
    (build_router(Arc::new(state)), metrics)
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
    let (app, metrics) = app(true, true);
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

/// `DefaultMetrics` is `legacyregistry.Handler()` behind `PathRecorderMux`,
/// neither of which looks at the method: without profiling DELETE serves the
/// metrics like any other method and resets nothing.
#[tokio::test]
async fn delete_metrics_does_not_reset_when_profiling_is_disabled() {
    let (app, metrics) = app(false, true);
    metrics
        .api_server
        .as_ref()
        .unwrap()
        .errors_total
        .with_label_values(&["boom"])
        .inc();
    for method in ["DELETE", "POST"] {
        let (s, b) = call(&app, method).await;
        assert_eq!(s, StatusCode::OK, "{method}");
        assert!(b.contains(SERIES), "{method}: {b}");
    }
    let (_, b) = call(&app, "GET").await;
    assert!(b.contains(SERIES), "{b}");
}

/// `HandlerWithReset` (component-base/metrics/http.go:77-87) resets on DELETE
/// only; every other method serves the metrics.
#[tokio::test]
async fn other_methods_serve_metrics_when_profiling_is_enabled() {
    let (app, _metrics) = app(true, true);
    for method in ["POST", "PUT", "PATCH", "OPTIONS"] {
        let (s, b) = call(&app, method).await;
        assert_eq!(s, StatusCode::OK, "{method}");
        assert_ne!(b, "metrics reset\n", "{method}");
    }
}

#[tokio::test]
async fn delete_metrics_requires_authentication() {
    // `--anonymous-auth=false`: an unauthenticated DELETE must hit the chain's
    // 401 (with anonymous on, AlwaysAllowAuthorizer would admit it).
    let (app, _) = app(true, false);
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

/// A `*Vec` registered in the process-global registry through
/// `register_vec` is reset by `DELETE /metrics`, as `kubeRegistry.Reset`
/// resets every tracked `Resettable` (component-base/metrics/registry.go:395-402,
/// registry_test.go `TestShowHiddenMetric`/reset tests); an unlabelled counter
/// is not `Resettable` and survives.
#[tokio::test]
async fn delete_metrics_resets_process_global_vec_and_keeps_plain_counters() {
    let (app, _metrics) = app(true, true);
    let vec = prometheus::IntCounterVec::new(
        prometheus::Opts::new("test_global_resettable_total", "test"),
        &["l"],
    )
    .unwrap();
    kubernetes_rs_common::observability::register_vec(prometheus::default_registry(), &vec)
        .unwrap();
    vec.with_label_values(&["x"]).inc();
    let plain = prometheus::IntCounter::new("test_global_plain_total", "test").unwrap();
    prometheus::default_registry()
        .register(Box::new(plain.clone()))
        .unwrap();
    plain.inc();

    let (_, b) = call(&app, "GET").await;
    assert!(b.contains("test_global_resettable_total{l=\"x\"} 1"), "{b}");
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::OK);
    let (_, b) = call(&app, "GET").await;
    assert!(
        !b.contains("test_global_resettable_total{l=\"x\"}"),
        "global vec series survived reset: {b}"
    );
    assert!(b.contains("test_global_plain_total 1"), "{b}");
}

/// A `*Vec` registered through `register_tracked` in a PRIVATE registry is not
/// part of the process-global reset list: `DELETE /metrics` leaves it alone.
#[tokio::test]
async fn delete_metrics_does_not_reset_private_registry_vecs() {
    let (app, _metrics) = app(true, true);
    let private = prometheus::Registry::new();
    let vec = prometheus::IntCounterVec::new(
        prometheus::Opts::new("test_private_registry_total", "test"),
        &["l"],
    )
    .unwrap();
    kubernetes_rs_common::observability::register_tracked(&private, &vec).unwrap();
    vec.with_label_values(&["x"]).inc();
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(vec.with_label_values(&["x"]).get(), 1);
}

/// The flow-control vectors (counters, gauges and the custom
/// `TimingRatioHistogramVec`) are `Resettable` upstream and registered through
/// `kubeRegistry`, so `DELETE /metrics` clears their series.
#[tokio::test]
async fn delete_metrics_resets_flow_control_series() {
    let (app, _metrics) = app(true, true);
    kubernetes_rs_api_server::flow_control_metrics::register_all();
    kubernetes_rs_api_server::flow_control_metrics::add_reject(
        "pl-reset-test",
        "fs-reset-test",
        "queue-full",
    );
    kubernetes_rs_api_server::flow_control_metrics::add_in_queues(
        "pl-reset-test",
        "fs-reset-test",
        1,
        1,
    );
    let (_, b) = call(&app, "GET").await;
    assert!(b.contains("pl-reset-test"), "{b}");
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::OK);
    let (_, b) = call(&app, "GET").await;
    assert!(
        !b.contains("pl-reset-test"),
        "flow-control series survived reset: {b}"
    );
}

/// The custom `TimingRatioHistogramVec` (`demand_seats`) is `Resettable`
/// upstream (timing_ratio_histogram.go `Reset`): DELETE /metrics drops its
/// members.
#[tokio::test]
async fn delete_metrics_resets_timing_ratio_histogram_vec() {
    let (app, _metrics) = app(true, true);
    kubernetes_rs_api_server::flow_control_metrics::register_all();
    kubernetes_rs_api_server::flow_control_metrics::set_seat_demand("pl-timing-reset", 3.0);
    let (_, b) = call(&app, "GET").await;
    assert!(b.contains("pl-timing-reset"), "{b}");
    let (s, _) = call(&app, "DELETE").await;
    assert_eq!(s, StatusCode::OK);
    let (_, b) = call(&app, "GET").await;
    assert!(
        !b.contains("pl-timing-reset"),
        "timing-ratio series survived reset: {b}"
    );
}
