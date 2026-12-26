//! `/metrics/slis` and the health-check SLIs.
//!
//! Upstream: `apiserver/pkg/server/config.go:1115-1126` installs
//! `slis.SLIMetrics` (`SLIMetricsWithReset` under `--profiling`), and
//! `handleRootHealth` (`server/healthz/healthz.go:283-303`) observes every
//! check it runs.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
};
use kubernetes_rs_api_server::root_index::{listed_paths, ZpagesInstalled};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn state(profiling: bool) -> Arc<ApiServerState> {
    Arc::new(
        ApiServerState::new(
            Arc::new(StorageBackend::new_memory()),
            Arc::new(TokenManager::new(b"test-secret")),
            Arc::new(AlwaysAllowAuthorizer),
            Arc::new(MetricsRegistry::new()),
        )
        .with_profiling_enabled(profiling),
    )
}

async fn send(router: &axum::Router, method: Method, uri: &str) -> (StatusCode, String) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
#[serial_test::serial]
async fn root_health_checks_are_served_as_slis() {
    kubernetes_rs_common::slis::reset();
    let router = build_router(state(false));
    send(&router, Method::GET, "/livez?exclude=log").await;

    let (status, body) = send(&router, Method::GET, "/metrics/slis").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for line in [
        r#"kubernetes_healthcheck{name="ping",type="livez"} 1"#,
        r#"kubernetes_healthchecks_total{name="ping",status="success",type="livez"} 1"#,
        "process_start_time_seconds ",
    ] {
        assert!(body.contains(line), "missing {line}:\n{body}");
    }
    // An excluded check is not run, so not observed.
    assert!(!body.contains(r#"name="log""#), "{body}");

    // Without `--profiling` there is no reset.
    let (_, body) = send(&router, Method::DELETE, "/metrics/slis").await;
    assert!(body.contains(r#"name="ping""#), "{body}");

    let router = build_router(state(true));
    let (status, body) = send(&router, Method::DELETE, "/metrics/slis").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "metrics reset\n"));
    let (_, body) = send(&router, Method::GET, "/metrics/slis").await;
    assert!(!body.contains(r#"name="ping""#), "{body}");
}

#[tokio::test]
async fn metrics_slis_is_a_listed_path() {
    let paths = listed_paths(&state(true), ZpagesInstalled::default(), None);
    assert!(paths.iter().any(|p| p == "/metrics/slis"), "{paths:?}");
    assert!(kubernetes_rs_api_server::zpages::listed_paths(false)
        .iter()
        .any(|p| p == "/metrics/slis"));
}
