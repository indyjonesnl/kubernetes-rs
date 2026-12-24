//! `--anonymous-auth=false` end-to-end through the real router: with the flag
//! off (the upstream default is on), an unauthenticated request to a protected
//! route is rejected with a negotiated 401, while a valid ServiceAccount token
//! and the default (anonymous allowed) are admitted.
//!
//! Upstream: `pkg/kubeapiserver/authenticator/config.go:242-246` — with the
//! flag false, the anonymous authenticator is not appended to the union
//! chain, so nothing authenticates a credential-less request and it fails.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
};
use kubernetes_rs_api_server::{router::build_router, state::ApiServerState};
use kubernetes_rs_common::auth::{ServiceAccountClaims, TokenManager};
use kubernetes_rs_common::authz::AlwaysAllowAuthorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::{json, Value};
use tower::ServiceExt;

const SECRET: &[u8] = b"test-secret";

fn build_router_for(
    anonymous_enabled: Option<bool>,
) -> (axum::Router, Arc<StorageBackend>, Arc<TokenManager>) {
    let backend = Arc::new(StorageBackend::new_memory());
    let token_manager = Arc::new(TokenManager::new(SECRET));
    let mut state = ApiServerState::new(
        backend.clone(),
        token_manager.clone(),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    );
    if let Some(enabled) = anonymous_enabled {
        state = state.with_anonymous_enabled(enabled);
    }
    let state = Arc::new(state);
    (build_router(state), backend, token_manager)
}

async fn send(
    router: axum::Router,
    method: axum::http::Method,
    uri: &str,
    bearer: Option<&str>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some(t) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let resp = router
        .oneshot(b.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

async fn seed_service_account(storage: &StorageBackend, name: &str, namespace: &str, uid: &str) {
    storage
        .create(
            &build_key("serviceaccounts", Some(namespace), name),
            &json!({
                "apiVersion": "v1",
                "kind": "ServiceAccount",
                "metadata": { "name": name, "namespace": namespace, "uid": uid },
            }),
        )
        .await
        .unwrap();
}

fn sa_token(tm: &TokenManager, name: &str, namespace: &str, uid: &str) -> String {
    tm.generate_token(ServiceAccountClaims::new(
        name.to_string(),
        namespace.to_string(),
        uid.to_string(),
        1,
    ))
    .unwrap()
}

const COLLECTION: &str = "/api/v1/namespaces";

/// Anonymous off: a credential-less request to a protected route is rejected
/// with a negotiated 401 (no WWW-Authenticate).
#[tokio::test]
async fn anonymous_disabled_rejects_credential_less_request() {
    let (router, _storage, _tm) = build_router_for(Some(false));
    let (status, headers, body) = send(router, axum::http::Method::GET, COLLECTION, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json",
        "401 must be a negotiated Status"
    );
    assert!(headers.get(header::WWW_AUTHENTICATE).is_none());
    let v: Value = serde_json::from_slice(&body).expect("JSON Status body");
    assert_eq!(v["kind"], "Status");
    assert_eq!(v["reason"], "Unauthorized");
    assert_eq!(v["code"], 401);
}

/// Anonymous off: a valid ServiceAccount token still authenticates and is
/// authorized (AlwaysAllowAuthorizer), so the request is admitted.
#[tokio::test]
async fn valid_token_admitted_when_anonymous_disabled() {
    let (router, storage, tm) = build_router_for(Some(false));
    seed_service_account(&storage, "alice", "default", "uid-alice").await;
    let token = sa_token(&tm, "alice", "default", "uid-alice");
    let (status, _, _) = send(router, axum::http::Method::GET, COLLECTION, Some(&token)).await;
    assert_eq!(status, StatusCode::OK);
}

/// Anonymous off: an invalid token is a plain authenticator failure.
#[tokio::test]
async fn invalid_token_rejected_when_anonymous_disabled() {
    let (router, _storage, _tm) = build_router_for(Some(false));
    let (status, _, _) = send(
        router,
        axum::http::Method::GET,
        COLLECTION,
        Some("not-a-jwt"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Anonymous on (the upstream default): a credential-less request is admitted
/// as anonymous and answered.
#[tokio::test]
async fn anonymous_enabled_admits_credential_less_request() {
    let (router, _storage, _tm) = build_router_for(Some(true));
    let (status, _, _) = send(router, axum::http::Method::GET, COLLECTION, None).await;
    assert_eq!(status, StatusCode::OK);
}

/// Anonymous enabled by default (no flag wired): credential-less admitted.
#[tokio::test]
async fn anonymous_default_admits_credential_less_request() {
    let (router, _storage, _tm) = build_router_for(None);
    let (status, _, _) = send(router, axum::http::Method::GET, COLLECTION, None).await;
    assert_eq!(status, StatusCode::OK);
}

/// `anonymous.conditions` (anonymous.go `Authenticator`): only the listed paths,
/// compared exactly, may be anonymous; other requests are 401 unless they
/// authenticate.
#[tokio::test]
async fn anonymous_conditions_limit_the_paths() {
    let backend = Arc::new(StorageBackend::new_memory());
    let token_manager = Arc::new(TokenManager::new(SECRET));
    let state = ApiServerState::new(
        backend.clone(),
        token_manager.clone(),
        Arc::new(AlwaysAllowAuthorizer),
        Arc::new(MetricsRegistry::new()),
    )
    .with_anonymous_paths([
        "/version".to_string(),
        "/api/v1/namespaces/default".to_string(),
    ]);
    let router = build_router(Arc::new(state));
    seed_service_account(&backend, "alice", "default", "uid-alice").await;
    let token = sa_token(&token_manager, "alice", "default", "uid-alice");
    let get = |uri: &'static str, bearer: Option<&str>| {
        let router = router.clone();
        let bearer = bearer.map(str::to_string);
        async move {
            send(router, axum::http::Method::GET, uri, bearer.as_deref())
                .await
                .0
        }
    };

    assert_eq!(get("/version", None).await, StatusCode::OK);
    assert_eq!(get("/version?timeout=1s", None).await, StatusCode::OK);
    // `req.URL.Path` keeps the trailing slash, so it is another path.
    assert_eq!(get("/version/", None).await, StatusCode::UNAUTHORIZED);
    assert_eq!(get(COLLECTION, None).await, StatusCode::UNAUTHORIZED);
    assert_eq!(get(COLLECTION, Some(&token)).await, StatusCode::OK);
    // `req.URL.Path` is decoded (`%74` is `t`); no such namespace is seeded.
    assert_eq!(
        get("/api/v1/namespaces/defaul%74", None).await,
        StatusCode::NOT_FOUND
    );
    // The comparison is case-sensitive.
    assert_eq!(get("/Version", None).await, StatusCode::UNAUTHORIZED);
}
