//! `--anonymous-auth=false` (authentication.go:359, :600): unauthenticated
//! requests are rejected with the same negotiated 401 as every other
//! authentication failure, instead of being admitted as `system:anonymous`.
//!
//! Upstream: with the flag false, `pkg/kubeapiserver/authenticator/
//! config.go:242-246` appends no anonymous authenticator to the chain (plain
//! `union.New`, no `union.NewFailOnError`), so a request with no credentials
//! fails authentication. `bearertoken` returns `(nil, false, nil)` for a
//! missing `Authorization` header, `NewAggregate([])` is nil, so the request
//! fails with `ok=false, err=nil` — the negotiated 401, no `WWW-Authenticate`.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    middleware::from_fn,
    routing::get,
    Extension, Router,
};
use kubernetes_rs_common::auth::{BootstrapTokenManager, ServiceAccountClaims, TokenManager};
use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
use kubernetes_rs_middleware::auth_middleware;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::{json, Value};
use tower::ServiceExt;

fn app(
    tokens: Arc<TokenManager>,
    storage: Arc<StorageBackend>,
    anonymous_enabled: Option<bool>,
) -> Router {
    let authorizer: Arc<dyn Authorizer> = Arc::new(AlwaysAllowAuthorizer);
    let mut router = Router::new()
        .route("/api/v1/pods", get(|| async { "ok" }))
        .layer(from_fn(auth_middleware))
        .layer(Extension(tokens))
        .layer(Extension(Arc::new(BootstrapTokenManager::new())))
        .layer(Extension(storage))
        .layer(Extension(authorizer));
    if let Some(enabled) = anonymous_enabled {
        router = router.layer(Extension(enabled));
    }
    router
}

async fn send(app: Router, req: Request<Body>) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

fn assert_unauthorized_json(status: StatusCode, headers: &axum::http::HeaderMap, body: &[u8]) {
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json",
        "401 must be a negotiated Status, not text/plain"
    );
    assert!(
        headers.get(header::WWW_AUTHENTICATE).is_none(),
        "upstream's Unauthorized handler sets no WWW-Authenticate"
    );
    let v: Value = serde_json::from_slice(body).expect("JSON Status body");
    assert_eq!(v["kind"], "Status");
    assert_eq!(v["apiVersion"], "v1");
    assert_eq!(v["status"], "Failure");
    assert_eq!(v["reason"], "Unauthorized");
    assert_eq!(v["message"], "Unauthorized");
    assert_eq!(v["code"], 401);
}

fn get_req(bearer: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().uri("/api/v1/pods");
    if let Some(t) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    b.body(Body::empty()).unwrap()
}

/// A live ServiceAccount to authenticate a bound token against (matching uid).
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

/// A bound ServiceAccount token (the `kubernetes.io` claim path) for `alice`
/// in `default`. The audience is non-empty, so the request takes the bound
/// path (`validate_service_account_claims`), which requires a live ServiceAccount.
fn sa_token(tm: &TokenManager, name: &str, namespace: &str, uid: &str) -> String {
    tm.generate_token(ServiceAccountClaims::new(
        name.to_string(),
        namespace.to_string(),
        uid.to_string(),
        1,
    ))
    .unwrap()
}

/// The flag, off: no credential and nothing in the chain authenticates the
/// request — it must be rejected, not admitted as anonymous.
#[tokio::test]
async fn anonymous_disabled_rejects_unauthenticated_request() {
    let tm = Arc::new(TokenManager::new(b"secret"));
    let storage = Arc::new(StorageBackend::new_memory());
    let (s, h, b) = send(app(tm, storage, Some(false)), get_req(None)).await;
    assert_unauthorized_json(s, &h, &b);
}

/// Absent bool extension: the upstream default (true) is honored, so the
/// request is admitted as anonymous.
#[tokio::test]
async fn anonymous_enabled_admits_unauthenticated_request_by_default() {
    let tm = Arc::new(TokenManager::new(b"secret"));
    let storage = Arc::new(StorageBackend::new_memory());
    let (s, _, _) = send(app(tm, storage, None), get_req(None)).await;
    assert_eq!(s, StatusCode::OK);
}

/// Explicitly enabled flag: also admitted as anonymous.
#[tokio::test]
async fn anonymous_enabled_admits_unauthenticated_request() {
    let tm = Arc::new(TokenManager::new(b"secret"));
    let storage = Arc::new(StorageBackend::new_memory());
    let (s, _, _) = send(app(tm, storage, Some(true)), get_req(None)).await;
    assert_eq!(s, StatusCode::OK);
}

/// The flag only decides the fallback for *unauthenticated* requests: a valid
/// ServiceAccount token authenticates and is authorized even with the flag off.
#[tokio::test]
async fn valid_token_is_admitted_when_anonymous_disabled() {
    let tm = Arc::new(TokenManager::new(b"secret"));
    let storage = Arc::new(StorageBackend::new_memory());
    seed_service_account(&storage, "alice", "default", "uid-alice").await;
    let token = sa_token(&tm, "alice", "default", "uid-alice");
    let (s, _, b) = send(app(tm, storage, Some(false)), get_req(Some(&token))).await;
    assert_eq!(s, StatusCode::OK, "body: {:?}", String::from_utf8_lossy(&b));
}

/// An invalid token with the flag off is still an authenticator failure (401),
/// not an anonymous-auth miss.
#[tokio::test]
async fn invalid_token_is_rejected_when_anonymous_disabled() {
    let tm = Arc::new(TokenManager::new(b"secret"));
    let storage = Arc::new(StorageBackend::new_memory());
    let (s, h, b) = send(app(tm, storage, Some(false)), get_req(Some("not-a-jwt"))).await;
    assert_unauthorized_json(s, &h, &b);
}
