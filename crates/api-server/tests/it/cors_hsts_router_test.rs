//! `--cors-allowed-origins` and `--strict-transport-security-directives`
//! through the real router.
//!
//! Upstream: `apiserver/pkg/server/config.go:1056-1079` installs `WithCORS` and
//! `WithHSTS` in `DefaultBuildHandlerChain`; the filters' behaviour is
//! `filters/cors_test.go` / `filters/hsts.go`.

use std::sync::Arc;

use axum::{
    body::Body,
    http::{header, Method, Request},
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_middleware::cors::Cors;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn router(origins: &[&str], hsts: &[&str]) -> axum::Router {
    let origins: Vec<String> = origins.iter().map(|s| s.to_string()).collect();
    let hsts: Vec<String> = hsts.iter().map(|s| s.to_string()).collect();
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )
    .with_cors(Cors::new(&origins, None, None, None, "true").unwrap())
    .with_hsts(kubernetes_rs_middleware::hsts::hsts_header_value(&hsts));
    build_router(Arc::new(state))
}

async fn get(
    router: axum::Router,
    method: Method,
    origin: Option<&str>,
) -> axum::response::Response {
    let mut b = Request::builder().method(method).uri("/version");
    if let Some(o) = origin {
        b = b.header(header::ORIGIN, o);
    }
    router
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn cors_headers_only_for_allowed_origins() {
    let r = router(&["^https://example\\.com$"], &[]);
    let resp = get(r.clone(), Method::GET, Some("https://example.com")).await;
    assert_eq!(
        resp.headers().get("access-control-allow-origin").unwrap(),
        "https://example.com"
    );
    assert_eq!(
        resp.headers()
            .get("access-control-allow-credentials")
            .unwrap(),
        "true"
    );
    let resp = get(r.clone(), Method::GET, Some("https://evil.com")).await;
    assert!(resp.headers().get("access-control-allow-origin").is_none());
    // A preflight from an allowed origin is answered by the filter.
    let resp = get(r, Method::OPTIONS, Some("https://example.com")).await;
    assert_eq!(resp.status(), 204);
}

#[tokio::test]
async fn no_cors_or_hsts_without_flags() {
    let r = router(&[], &[]);
    let resp = get(r, Method::GET, Some("https://example.com")).await;
    assert!(resp.headers().get("access-control-allow-origin").is_none());
    assert!(resp.headers().get("strict-transport-security").is_none());
}

/// The startup path: the parsed flags, applied to the state as `cli.rs` does.
#[tokio::test]
async fn serving_flags_reach_the_router() {
    use clap::Parser;
    let args = kubernetes_rs_api_server::cli::Args::parse_from([
        "api-server",
        "--cors-allowed-origins=^https://example\\.com$",
        "--strict-transport-security-directives=max-age=1,includeSubDomains",
    ]);
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    );
    let state = args.upstream.apply_cors_and_hsts(state).unwrap();
    let r = build_router(Arc::new(state));
    let resp = get(r, Method::GET, Some("https://example.com")).await;
    assert_eq!(
        resp.headers().get("access-control-allow-origin").unwrap(),
        "https://example.com"
    );
    assert_eq!(
        resp.headers().get("strict-transport-security").unwrap(),
        "max-age=1; includeSubDomains"
    );
}

#[tokio::test]
async fn hsts_header_joins_directives() {
    let r = router(&[], &["max-age=31536000", "includeSubDomains"]);
    let resp = get(r, Method::GET, None).await;
    assert_eq!(
        resp.headers().get("strict-transport-security").unwrap(),
        "max-age=31536000; includeSubDomains"
    );
}
