//! `--token-auth-file` through the real `auth_middleware` chain.
//!
//! Upstream: `pkg/kubeapiserver/authenticator/config.go:134` puts the token
//! file authenticator FIRST in the token union (`union.New` returns on the
//! first `ok`), it is wrapped by `WrapAudienceAgnosticToken` (:136-138) and the
//! whole union by `group.NewAuthenticatedGroupAdder` (:240).
//!
//! The authenticator is a process-wide `OnceLock`, so every test in this file
//! installs the same fixture (the first `set` wins; all are identical).

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::from_fn,
    routing::get,
    Extension, Json, Router,
};
use kubernetes_rs_common::auth::{
    BootstrapTokenManager, ServiceAccountClaims, ServiceAccountOptions, TokenManager,
};
use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
use kubernetes_rs_middleware::tokenfile::TokenFileAuthenticator;
use kubernetes_rs_middleware::{auth_middleware, set_token_file_authenticator, AuthContext};
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::{json, Value};
use tower::ServiceExt;

/// A valid HS256 ServiceAccount JWT (secret "secret") for `default/bob`,
/// generated once and ALSO listed in the token file: a real collision.
fn collision_jwt() -> &'static str {
    static JWT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    JWT.get_or_init(|| sa_token(&TokenManager::new(b"secret"), "bob", "uid-bob"))
}

fn install() {
    let csv = format!(
        "static-tok,static-user,uid-1,\"team-a,team-b\"\n\
         tok-no-groups,plain-user,uid-2\n\
         {},file-wins,uid-3\n",
        collision_jwt()
    );
    set_token_file_authenticator(Arc::new(
        TokenFileAuthenticator::from_csv(&csv, "test.csv").unwrap(),
    ));
}

fn app(tokens: Arc<TokenManager>, storage: Arc<StorageBackend>) -> Router {
    install();
    let authorizer: Arc<dyn Authorizer> = Arc::new(AlwaysAllowAuthorizer);
    Router::new()
        .route(
            "/api/v1/pods",
            get(
                |Extension(ctx): Extension<AuthContext>, headers: HeaderMap| async move {
                    let names: Vec<&str> = headers.keys().map(|k| k.as_str()).collect();
                    Json(json!({
                        "user": ctx.user.username,
                        "groups": ctx.user.groups,
                        "headers": names,
                        "protocol": headers
                            .get("sec-websocket-protocol")
                            .and_then(|v| v.to_str().ok()),
                    }))
                },
            ),
        )
        .layer(from_fn(auth_middleware))
        .layer(Extension(tokens))
        .layer(Extension(Arc::new(BootstrapTokenManager::new())))
        .layer(Extension(storage))
        .layer(Extension(authorizer))
}

async fn get_as(app: Router, token: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .uri("/api/v1/pods")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn fresh() -> (Arc<TokenManager>, Arc<StorageBackend>) {
    (
        Arc::new(TokenManager::new(b"secret")),
        Arc::new(StorageBackend::new_memory()),
    )
}

async fn seed_sa(storage: &StorageBackend, name: &str, uid: &str) {
    storage
        .create(
            &build_key("serviceaccounts", Some("default"), name),
            &json!({"apiVersion":"v1","kind":"ServiceAccount",
                    "metadata":{"name":name,"namespace":"default","uid":uid}}),
        )
        .await
        .unwrap();
}

fn sa_token(tm: &TokenManager, name: &str, uid: &str) -> String {
    tm.generate_token(ServiceAccountClaims::new(
        name.into(),
        "default".into(),
        uid.into(),
        1,
    ))
    .unwrap()
}

/// A listed token authenticates, keeps its CSV groups and gains
/// `system:authenticated` (`NewAuthenticatedGroupAdder`).
#[tokio::test]
async fn static_token_authenticates_with_groups_and_authenticated_group() {
    let (tm, st) = fresh();
    let (s, v) = get_as(app(tm, st), "static-tok").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "static-user");
    assert_eq!(
        v["groups"],
        json!(["team-a", "team-b", "system:authenticated"])
    );
}

/// A record without the groups column has only the authenticated group.
#[tokio::test]
async fn static_token_without_groups_column() {
    let (tm, st) = fresh();
    let (s, v) = get_as(app(tm, st), "tok-no-groups").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "plain-user");
    assert_eq!(v["groups"], json!(["system:authenticated"]));
}

/// A token the file does not list falls through to the service account
/// authenticator (union order), which still works.
#[tokio::test]
async fn unknown_static_token_falls_through_to_service_account() {
    let (tm, st) = fresh();
    seed_sa(&st, "alice", "uid-alice").await;
    let token = sa_token(&tm, "alice", "uid-alice");
    let (s, v) = get_as(app(tm, st), &token).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "system:serviceaccount:default:alice");
}

/// A token nobody knows is a 401, not an anonymous admission.
#[tokio::test]
async fn unknown_token_is_unauthorized() {
    let (tm, st) = fresh();
    let (s, _) = get_as(app(tm, st), "no-such-token").await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

/// Static identity wins over the service account chain: the JWT is a valid,
/// live ServiceAccount token AND is listed in the file; the file authenticator
/// is first in the union, so the file identity is returned.
#[tokio::test]
async fn token_file_wins_over_service_account_on_collision() {
    let (tm, st) = fresh();
    seed_sa(&st, "bob", "uid-bob").await;
    let (s, v) = get_as(app(tm, st), collision_jwt()).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "file-wins");
}

/// With `--api-audiences` configured, a static token is still accepted: the
/// wrapper is audience agnostic and answers with implicit ∩ target audiences
/// (audagnostic.go:26-45), which are the API audiences themselves.
#[tokio::test]
async fn static_token_is_accepted_with_custom_api_audiences() {
    let fixture = |name: &str| {
        format!(
            "{}/../common/tests/fixtures/sa/{}",
            env!("CARGO_MANIFEST_DIR"),
            name
        )
    };
    let tm = Arc::new(
        TokenManager::new(b"unused")
            .with_service_account_options(&ServiceAccountOptions {
                key_files: vec![fixture("rsa.pub")],
                signing_key_file: Some(fixture("rsa-pkcs1.key")),
                issuers: vec!["https://kubernetes.default.svc".into()],
                api_audiences: vec!["api-aud".into()],
                ..Default::default()
            })
            .unwrap(),
    );
    let st = Arc::new(StorageBackend::new_memory());
    let (s, v) = get_as(app(tm, st), "static-tok").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "static-user");
}

/// `WithAuthentication` deletes `Authorization` once the request is
/// authenticated (filters/authentication.go:88-89), and the impersonation
/// filter deletes the impersonation headers it acted on
/// (filters/impersonation/impersonation.go:172-180), so no handler (the node,
/// pod and service proxies among them) can pass them on.
#[tokio::test]
async fn credential_headers_do_not_reach_the_handler() {
    let (tm, st) = fresh();
    let req = Request::builder()
        .uri("/api/v1/pods")
        .header(header::AUTHORIZATION, "Bearer static-tok")
        .header("Impersonate-User", "someone")
        .header("Impersonate-Group", "g")
        .header("Impersonate-Uid", "u")
        .header("Impersonate-Extra-Scopes", "s")
        .header("X-Other", "kept")
        .body(Body::empty())
        .unwrap();
    let resp = app(tm, st).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let v: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["user"], "someone");
    assert_eq!(v["headers"], json!(["x-other"]));
}

/// A websocket handshake offering `protocols`, the way a browser does it: it
/// cannot set `Authorization`.
async fn websocket_get(protocols: &str) -> (StatusCode, Value) {
    use base64::Engine;
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("static-tok");
    let bad = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("no-such-token");
    let (tm, st) = fresh();
    let req = Request::builder()
        .uri("/api/v1/pods")
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(
            header::SEC_WEBSOCKET_PROTOCOL,
            protocols.replace("{tok}", &token).replace("{bad}", &bad),
        )
        .body(Body::empty())
        .unwrap();
    let resp = app(tm, st).oneshot(req).await.unwrap();
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

/// `bearertoken.New(tokenAuth), websocket.NewProtocolAuthenticator(tokenAuth)`
/// (pkg/kubeapiserver/authenticator/config.go:211): the subprotocol token
/// authenticates and is removed before the request is served
/// (request/websocket/protocol.go:93-98).
#[tokio::test]
async fn websocket_bearer_subprotocol_authenticates_and_is_removed() {
    let (s, v) =
        websocket_get("base64url.bearer.authorization.k8s.io.{tok}, v5.channel.k8s.io").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["user"], "static-user");
    assert_eq!(v["protocol"], "v5.channel.k8s.io");
}

/// A rejected subprotocol token is an authentication error, not anonymous;
/// so is offering no other subprotocol (protocol.go:84-90).
#[tokio::test]
async fn websocket_bearer_subprotocol_failures_are_unauthorized() {
    for protocols in [
        "base64url.bearer.authorization.k8s.io.{bad}, v5.channel.k8s.io",
        "base64url.bearer.authorization.k8s.io.{tok}",
    ] {
        let (s, _) = websocket_get(protocols).await;
        assert_eq!(s, StatusCode::UNAUTHORIZED, "{protocols}");
    }
}

/// `bearertoken.go:41-55`: the header is trimmed, the scheme is matched in any
/// case and the token ends at the next space; no token is no credential.
#[tokio::test]
async fn authorization_header_is_parsed_like_upstream() {
    for (value, user) in [
        ("bearer static-tok", "static-user"),
        ("  BEARER static-tok trailing ", "static-user"),
        ("Bearer ", "system:anonymous"),
    ] {
        let (tm, st) = fresh();
        let req = Request::builder()
            .uri("/api/v1/pods")
            .header(header::AUTHORIZATION, value)
            .body(Body::empty())
            .unwrap();
        let resp = app(tm, st).oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{value:?}");
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["user"], user, "{value:?}");
    }
}
