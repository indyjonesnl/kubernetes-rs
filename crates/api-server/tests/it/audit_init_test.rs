//! `WithAuditInit` on the real handler chain, ported from
//! apiserver/pkg/endpoints/filters/audit_init_test.go `TestWithAuditID`.
//! No audit policy is installed here: the ID does not depend on auditing.

use std::sync::Arc;

use axum::body::Body;
use axum::http::Request;
use axum::Router;
use kubernetes_rs_api_server::router::build_router;
use kubernetes_rs_api_server::state::ApiServerState;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use tower::ServiceExt;

fn app() -> Router {
    build_router(Arc::new(ApiServerState::new(
        Arc::new(StorageBackend::new_memory()),
        Arc::new(TokenManager::new(b"test-secret")),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
        true,
    )))
}

async fn audit_ids(uri: &str, client_id: Option<&str>) -> Vec<String> {
    let mut req = Request::builder().uri(uri);
    if let Some(id) = client_id {
        req = req.header("Audit-ID", id);
    }
    let resp = app()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    resp.headers()
        .get_all("Audit-ID")
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn the_client_audit_id_is_echoed_untruncated() {
    let large = format!("{}-{}", uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    for id in ["foo-bar-baz", large.as_str()] {
        assert_eq!(audit_ids("/api/v1/namespaces", Some(id)).await, [id]);
    }
}

#[tokio::test]
async fn an_audit_id_is_generated_when_the_client_sends_none() {
    // A served request, an unrouted path and a long-running one.
    for uri in [
        "/api/v1/namespaces",
        "/nothing/here",
        "/api/v1/namespaces?watch=true&timeoutSeconds=1",
    ] {
        for client_id in [None, Some("")] {
            let ids = audit_ids(uri, client_id).await;
            assert_eq!(ids.len(), 1, "{uri}: {ids:?}");
            assert!(uuid::Uuid::parse_str(&ids[0]).is_ok(), "{uri}: {ids:?}");
        }
    }
}
