//! `/api` and `/apis` answer an unsatisfiable `Accept` with a 406
//! `NotAcceptable` Status, as `WriteObjectNegotiated` does
//! (responsewriters/writers.go:333-344, negotiation/errors.go:37-48;
//! callers discovery/legacy.go:79, discovery/root.go:140; negotiate_test.go:269).
//! `/version` is `WriteRawJSON` upstream and is not negotiated.

use std::sync::Arc;

use axum::{body::Body, http::Request, http::StatusCode, Router};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn router() -> Router {
    let state = ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    );
    build_router(Arc::new(state))
}

async fn get(path: &str, accept: &str) -> (StatusCode, String, serde_json::Value) {
    let resp = router()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("accept", accept)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let v = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, ct, v)
}

#[tokio::test]
async fn unsatisfiable_accept_is_406_not_acceptable() {
    for path in ["/api", "/apis"] {
        let (status, ct, v) = get(path, "text/plain").await;
        assert_eq!(status, StatusCode::NOT_ACCEPTABLE, "{path}");
        assert_eq!(ct, "application/json", "{path}");
        assert_eq!(v["kind"], "Status", "{path}");
        assert_eq!(v["apiVersion"], "v1", "{path}");
        assert_eq!(v["status"], "Failure", "{path}");
        assert_eq!(v["reason"], "NotAcceptable", "{path}");
        assert_eq!(v["code"], 406, "{path}");
        assert_eq!(v["metadata"], serde_json::json!({}), "{path}");
        assert_eq!(
            v["message"],
            "only the following media types are accepted: application/json, application/yaml, application/vnd.kubernetes.protobuf",
            "{path}"
        );
    }
}

#[tokio::test]
async fn satisfiable_and_wildcard_accept_still_work() {
    for path in ["/api", "/apis"] {
        for accept in [
            "application/json",
            "*/*",
            "text/plain, application/json",
            "",
        ] {
            let (status, _, v) = get(path, accept).await;
            assert_eq!(status, StatusCode::OK, "{path} {accept:?}");
            assert_ne!(v["reason"], "NotAcceptable", "{path} {accept:?}");
        }
    }
}

#[tokio::test]
async fn version_is_not_negotiated() {
    let (status, _, v) = get("/version", "text/plain").await;
    assert_eq!(status, StatusCode::OK);
    assert!(v.get("gitVersion").is_some());
}
