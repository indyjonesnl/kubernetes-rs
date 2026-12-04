//! `--api-audiences` through the authentication filter.
//!
//! Upstream (`pkg/serviceaccount/jwt.go:334-411`,
//! `staging/src/k8s.io/apiserver/pkg/endpoints/filters/authentication.go:79-86`):
//! a token whose audiences do not intersect the configured API audiences is
//! rejected with 401, and a legacy token (no audience) is observed as such
//! right after the signature and issuer checks pass and BEFORE the audience
//! intersection can reject it — so even a legacy token rejected for another
//! reason (e.g. an issued-in-the-future `iat`) is still counted as a legacy use.
//!
//! The HS256 path (`TokenManager::new`, no API audiences) and the RS256 path
//! (`with_service_account_options`, `--api-audiences` configured) are both
//! exercised.

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    middleware::from_fn,
    routing::get,
    Extension, Router,
};
use kubernetes_rs_common::auth::{
    ServiceAccountClaims, ServiceAccountOptions, TokenManager, LEGACY_ISSUER,
};
use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
use kubernetes_rs_middleware::auth_middleware;
use kubernetes_rs_middleware::serviceaccount_metrics;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use serde_json::json;
use std::sync::Arc;
use tower::ServiceExt;

const ISSUER: &str = "https://kubernetes.default.svc";
const API_AUD: &str = "api-aud";

fn fixture(name: &str) -> String {
    format!(
        "{}/../common/tests/fixtures/sa/{}",
        env!("CARGO_MANIFEST_DIR"),
        name
    )
}

/// An upstream-shaped RSA manager with `--service-account-issuer` and
/// `--api-audiences` configured (and no default aud enforcement otherwise).
fn manager_with_audiences(api_audiences: Vec<String>) -> Arc<TokenManager> {
    let tm = TokenManager::new(b"unused")
        .with_service_account_options(&ServiceAccountOptions {
            key_files: vec![fixture("rsa.pub")],
            signing_key_file: Some(fixture("rsa-pkcs1.key")),
            issuers: vec![ISSUER.to_string()],
            api_audiences,
            ..Default::default()
        })
        .unwrap();
    Arc::new(tm)
}

async fn seed_service_account(s: &StorageBackend) {
    s.create(
        &build_key("serviceaccounts", Some("ns"), "sa"),
        &json!({"apiVersion": "v1", "kind": "ServiceAccount",
                "metadata": {"name": "sa", "namespace": "ns", "uid": "uid-1"}}),
    )
    .await
    .unwrap();
}

fn app(tokens: Arc<TokenManager>, storage: Arc<StorageBackend>) -> Router {
    let authorizer: Arc<dyn Authorizer> = Arc::new(AlwaysAllowAuthorizer);
    Router::new()
        .route("/api/v1/pods", get(|| async { "ok" }))
        .layer(from_fn(auth_middleware))
        .layer(Extension(tokens))
        .layer(Extension(Arc::new(
            kubernetes_rs_common::auth::BootstrapTokenManager::new(),
        )))
        .layer(Extension(storage))
        .layer(Extension(authorizer))
}

async fn send(app: Router, req: Request<Body>) -> StatusCode {
    let resp = app.oneshot(req).await.unwrap();
    resp.status()
}

fn get_req(bearer: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().uri("/api/v1/pods");
    if let Some(t) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    b.body(Body::empty()).unwrap()
}

/// Provision the manager-with-audiences token for a bound service account.
fn bound_token(tm: &TokenManager, aud: Vec<String>) -> String {
    let mut claims = ServiceAccountClaims::new("sa".into(), "ns".into(), "uid-1".into(), 1);
    claims.aud = aud;
    tm.generate_token(claims).unwrap()
}

/// When `--api-audiences` is configured, a token whose audiences match the
/// API audiences passes authentication (this is the intersected-audiences
/// response that `--api-audiences` flows into the authenticator).
#[tokio::test]
async fn matching_audience_token_is_accepted() {
    let storage = storage_with_sa().await;
    let tm = manager_with_audiences(vec![API_AUD.to_string()]);
    let token = bound_token(&tm, vec![API_AUD.to_string()]);

    let status = send(app(tm, storage), get_req(Some(&token))).await;
    assert_eq!(status, StatusCode::OK);
}

async fn storage_with_sa() -> Arc<StorageBackend> {
    let s = StorageBackend::new_memory();
    seed_service_account(&s).await;
    Arc::new(s)
}

/// A token whose audiences do not intersect the configured API audiences is
/// rejected with 401 by the authenticator's own audience intersection
/// (jwt.go:396-402), even though the signature and issuer verify.
#[tokio::test]
async fn mismatched_audience_token_is_rejected() {
    let storage = storage_with_sa().await;
    let tm = manager_with_audiences(vec![API_AUD.to_string()]);
    let token = bound_token(&tm, vec!["other-aud".to_string()]);

    let status = send(app(tm, storage), get_req(Some(&token))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Anonymous requests still authenticate when API audiences are configured;
/// the configured audiences only restrict service-account tokens.
#[tokio::test]
async fn anonymous_request_is_accepted_with_audiences_configured() {
    let storage = storage_with_sa().await;
    let tm = manager_with_audiences(vec![API_AUD.to_string()]);

    let status = send(app(tm, storage), get_req(None)).await;
    assert_eq!(status, StatusCode::OK);
}

/// `jwt.go:383-387`: a legacy token (no audience) is observed right after
/// the signature and issuer checks pass and BEFORE the audience intersection /
/// validator can reject it. The observation must even fire when a later check
/// (an issued-in-the-future `iat`) rejects the token — the annotation is
/// recorded and `serviceaccount_legacy_tokens_total` is bumped.
#[tokio::test]
async fn legacy_token_observed_even_when_rejected_later() {
    let tm = TokenManager::new(b"secret"); // no --api-audiences configured
    let mut claims = ServiceAccountClaims::new("sa".into(), "ns".into(), "uid-1".into(), 1);
    claims.iss = LEGACY_ISSUER.to_string();
    claims.aud = Vec::new();
    claims.exp = 0; // legacy secret-based tokens carry no exp
    claims.iat = chrono::Utc::now().timestamp() + 3600; // issued in the future
    let token = tm.generate_token(claims).unwrap();

    let m = serviceaccount_metrics();
    let before = m.legacy_tokens_total.get();

    let storage = storage_with_sa().await;
    let status = send(app(Arc::new(tm), storage), get_req(Some(&token))).await;

    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        m.legacy_tokens_total.get() > before,
        "legacy observation must record before the rejecting checks"
    );
}

/// `authentication_attempts{result=<r>}`.
fn attempts(result: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|f| f.name() == "authentication_attempts")
        .flat_map(|f| f.get_metric().iter())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "result" && l.value() == result)
        })
        .map(|m| m.get_counter().value())
        .sum()
}

/// `recordAuthenticationMetrics` (filters/metrics.go:127): a correctly signed
/// service-account token rejected for its audience makes `AuthenticateToken`
/// return an error, so the attempt is labelled `error`, not `failure`.
/// (`>=` deltas: the counter family is process-global and other tests in this
/// binary record into it concurrently.)
#[tokio::test]
async fn audience_mismatch_is_recorded_as_error() {
    let storage = storage_with_sa().await;
    let tm = manager_with_audiences(vec![API_AUD.to_string()]);
    let token = bound_token(&tm, vec!["other-aud".to_string()]);
    let e0 = attempts("error");

    let status = send(app(tm, storage), get_req(Some(&token))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(attempts("error") >= e0 + 1.0);
}

/// `hasCorrectIssuer` false -> `(nil, false, nil)` -> `failure`, not `error`.
#[tokio::test]
async fn foreign_issuer_token_is_recorded_as_failure() {
    let storage = storage_with_sa().await;
    let tm = manager_with_audiences(vec![API_AUD.to_string()]);
    let f0 = attempts("failure");

    let status = send(app(tm, storage), get_req(Some("not-a-jwt"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(attempts("failure") >= f0 + 1.0);
}
