//! `?pretty=true` and human user agents get indented JSON
//! (endpoints/handlers/negotiation/negotiate.go:59-61 `NegotiateOutputMediaType`
//! picks `info.PrettySerializer`, :102-120 `isPrettyPrint`); the pretty
//! serializer is `json.MarshalIndent(obj, "", "  ")`
//! (apimachinery/pkg/runtime/serializer/json/json.go:240-246).

use std::sync::Arc;

use axum::{body::Body, http::Request, http::StatusCode};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

async fn get(path: &str, user_agent: &str) -> String {
    let (_, body) = get_accept(path, user_agent, "").await;
    String::from_utf8(body).unwrap()
}

/// The response's content type and body.
async fn get_accept(path: &str, user_agent: &str, accept: &str) -> (String, Vec<u8>) {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    let resp = build_router(Arc::new(state))
        .oneshot(
            Request::builder()
                .uri(path)
                .header("user-agent", user_agent)
                .header("accept", accept)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK, "{path}");
    let content_type = resp.headers()["content-type"].to_str().unwrap().to_string();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (content_type, bytes.to_vec())
}

#[tokio::test]
async fn object_responses_are_pretty_printed_on_request() {
    let path = "/api/v1/namespaces/default/configmaps";
    for (path, user_agent) in [
        (format!("{path}?pretty=true"), "kubectl/v1.35.0"),
        (path.to_string(), "curl/8.5.0"),
        (path.to_string(), "Mozilla/5.0 (X11)"),
    ] {
        let body = get(&path, user_agent).await;
        assert!(body.starts_with("{\n  \""), "{path} {user_agent}: {body}");
        assert!(!body.ends_with('\n'), "{body:?}");
    }
}

#[tokio::test]
async fn object_responses_stay_compact_otherwise() {
    let path = "/api/v1/namespaces/default/configmaps";
    for (path, user_agent) in [
        (path.to_string(), "kubectl/v1.35.0"),
        (format!("{path}?pretty=false"), "curl/8.5.0"),
    ] {
        let body = get(&path, user_agent).await;
        assert!(!body.contains("\n "), "{path} {user_agent}: {body}");
    }
}

/// Only the JSON serializer has a `PrettySerializer` (negotiate.go:59), so a
/// YAML or protobuf response is the same with and without a pretty request.
#[tokio::test]
async fn other_serializers_ignore_the_pretty_request() {
    let path = "/api/v1/namespaces/default/configmaps";
    for accept in [
        "application/yaml",
        "application/yaml;pretty=1",
        "application/vnd.kubernetes.protobuf",
        "application/vnd.kubernetes.protobuf;pretty=1",
    ] {
        let plain = get_accept(path, "kubectl/v1.35.0", accept).await;
        for (path, user_agent) in [
            (format!("{path}?pretty=true"), "kubectl/v1.35.0"),
            (path.to_string(), "curl/8.5.0"),
        ] {
            let got = get_accept(&path, user_agent, accept).await;
            assert_eq!(got.0, plain.0, "{accept} {path} {user_agent}");
            assert_eq!(got.1, plain.1, "{accept} {path} {user_agent}");
        }
    }
}
