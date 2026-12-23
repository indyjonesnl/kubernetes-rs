//! `TokenReview.status.error` is the authenticator's own error text.
//!
//! Upstream `tokenreview.REST.Create`
//! (`pkg/registry/authentication/tokenreview/storage.go:88-93`) does
//! `Status.Authenticated = ok; if err != nil { Status.Error = err.Error() }`.
//! A token the service-account authenticator does not claim (not a JWT, or a
//! JWT from another issuer) is `(nil, false, nil)`, which the bearer-token
//! request authenticator in front of it turns into its own `invalidToken`
//! (`request/bearertoken/bearertoken.go:70-73`): authenticated=false and the
//! error "invalid bearer token" (the `authn` oracle's `tokenReview` block). A token with this cluster's issuer that is then rejected carries the
//! authenticator's error (`jwt.go:334-411`, e.g. go-jose's
//! "error in cryptographic primitive" for a bad signature). The handler used
//! to answer every failure with one invented sentence.

use kubernetes_rs_common::auth::{KubeRef, KubernetesClaims, ServiceAccountClaims, TokenManager};
use kubernetes_rs_middleware::secure_serving::authn::{AuthResult, Response, TokenAuthenticator};
use kubernetes_rs_middleware::tokenfile::TokenFileAuthenticator;
use kubernetes_rs_middleware::BootstrapTokenAuthenticate;
use kubernetes_rs_storage::StorageBackend;
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};
use std::sync::Arc;

const SERVER_SECRET: &[u8] = b"tokenreview-server-secret";
const ISSUER: &str = "https://kubernetes.default.svc.cluster.local";

fn claims(iss: &str) -> ServiceAccountClaims {
    let now = chrono::Utc::now();
    ServiceAccountClaims {
        sub: "system:serviceaccount:default:sa".to_string(),
        namespace: "default".to_string(),
        uid: "uid-1".to_string(),
        iat: now.timestamp(),
        exp: (now + chrono::Duration::hours(1)).timestamp(),
        iss: iss.to_string(),
        aud: vec!["https://kubernetes.default.svc".to_string()],
        kubernetes: Some(KubernetesClaims {
            namespace: "default".to_string(),
            svcacct: KubeRef {
                name: "sa".to_string(),
                uid: "uid-1".to_string(),
            },
            pod: None,
            node: None,
            secret: None,
            warnafter: None,
        }),
        pod_name: None,
        pod_uid: None,
        node_name: None,
        node_uid: None,
        jti: String::new(),
    }
}

async fn review(token: &str) -> Value {
    review_for(token, &[]).await
}

async fn review_for(token: &str, audiences: &[&str]) -> Value {
    let api = TestApiServer::builder().secret(SERVER_SECRET).build();
    let (status, body) = api
        .post(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            &json!({
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "spec": { "token": token, "audiences": audiences },
            }),
        )
        .await;
    assert_eq!(status.as_u16(), 201, "{body}");
    body["status"].clone()
}

#[tokio::test]
async fn a_token_that_is_not_a_jwt_is_unauthenticated_with_invalid_bearer_token() {
    let status = review("not-a-jwt").await;
    assert_eq!(status["authenticated"], json!(false), "{status}");
    assert_eq!(status["error"], json!("invalid bearer token"), "{status}");
}

#[tokio::test]
async fn a_jwt_from_another_issuer_is_unauthenticated_with_invalid_bearer_token() {
    let token = TokenManager::new(b"other")
        .generate_token(claims("https://elsewhere.example"))
        .unwrap();
    let status = review(&token).await;
    assert_eq!(status["authenticated"], json!(false), "{status}");
    assert_eq!(status["error"], json!("invalid bearer token"), "{status}");
}

#[tokio::test]
async fn a_bad_signature_reports_the_authenticators_error_text() {
    let token = TokenManager::new(b"some-other-secret")
        .generate_token(claims(ISSUER))
        .unwrap();
    let status = review(&token).await;
    assert_eq!(status["authenticated"], json!(false), "{status}");
    assert_eq!(
        status["error"],
        json!("go-jose/go-jose: error in cryptographic primitive"),
        "{status}"
    );
}

/// `tokenreview.REST` runs the API server's whole request authenticator, so
/// every token authenticator of `pkg/kubeapiserver/authenticator/config.go`
/// answers a TokenReview, the audience-agnostic ones wrapped by
/// `WrapAudienceAgnosticToken` and the union by the authenticated-group adder.
#[tokio::test]
async fn a_token_file_token_is_reviewed() {
    kubernetes_rs_middleware::set_token_file_authenticator(Arc::new(
        TokenFileAuthenticator::from_csv("file-token,alice,uid-a,dev\n", "f").unwrap(),
    ));
    let status = review("file-token").await;
    assert_eq!(status["authenticated"], json!(true), "{status}");
    assert_eq!(status["user"]["username"], json!("alice"), "{status}");
    assert_eq!(status["user"]["uid"], json!("uid-a"), "{status}");
    assert_eq!(
        status["user"]["groups"],
        json!(["dev", "system:authenticated"]),
        "{status}"
    );
    // The harness configures no API audiences, so the response has none.
    assert!(status.get("audiences").is_none(), "{status}");

    // No requested audience the API server has: not authenticated.
    let status = review_for("file-token", &["elsewhere"]).await;
    assert_eq!(status["authenticated"], json!(false), "{status}");
    assert_eq!(status["error"], json!("invalid bearer token"), "{status}");
}

struct StubBootstrap;

#[async_trait::async_trait]
impl BootstrapTokenAuthenticate for StubBootstrap {
    async fn authenticate_token(
        &self,
        _storage: &StorageBackend,
        token: &str,
    ) -> Result<Option<kubernetes_rs_common::auth::UserInfo>, kubernetes_rs_common::Error> {
        Ok(
            (token == "abcdef.0123456789abcdef").then(|| kubernetes_rs_common::auth::UserInfo {
                username: "system:bootstrap:abcdef".to_string(),
                uid: String::new(),
                groups: vec!["system:bootstrappers".to_string()],
                extra: Default::default(),
            }),
        )
    }
}

#[tokio::test]
async fn a_bootstrap_token_is_reviewed() {
    kubernetes_rs_middleware::set_bootstrap_token_authenticator(Arc::new(StubBootstrap));
    let status = review("abcdef.0123456789abcdef").await;
    assert_eq!(status["authenticated"], json!(true), "{status}");
    assert_eq!(
        status["user"]["username"],
        json!("system:bootstrap:abcdef"),
        "{status}"
    );
    assert_eq!(
        status["user"]["groups"],
        json!(["system:bootstrappers", "system:authenticated"]),
        "{status}"
    );
}

/// Stands in for the webhook (or OIDC) authenticator.
struct StubWebhook;

#[async_trait::async_trait]
impl TokenAuthenticator for StubWebhook {
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        self.authenticate_token_with_audiences(token, &[]).await
    }

    async fn authenticate_token_with_audiences(
        &self,
        token: &str,
        audiences: &[String],
    ) -> AuthResult {
        match token {
            "webhook-token" => Ok(Some(Response {
                user: kubernetes_rs_common::auth::UserInfo {
                    username: "bob".to_string(),
                    uid: String::new(),
                    groups: Vec::new(),
                    extra: Default::default(),
                },
                audiences: audiences.to_vec(),
            })),
            "webhook-outage" => Err("webhook unavailable".to_string()),
            _ => Ok(None),
        }
    }
}

#[tokio::test]
async fn a_webhook_token_is_reviewed_with_the_requested_audiences() {
    kubernetes_rs_middleware::set_webhook_token_authenticator(Arc::new(StubWebhook));
    let status = review_for("webhook-token", &["mine"]).await;
    assert_eq!(status["authenticated"], json!(true), "{status}");
    assert_eq!(status["user"]["username"], json!("bob"), "{status}");
    assert_eq!(status["audiences"], json!(["mine"]), "{status}");

    // The union keeps an authenticator's error.
    let status = review("webhook-outage").await;
    assert_eq!(status["authenticated"], json!(false), "{status}");
    assert_eq!(status["error"], json!("webhook unavailable"), "{status}");
}

struct CountingWebhook(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl TokenAuthenticator for CountingWebhook {
    async fn authenticate_token(&self, token: &str) -> AuthResult {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok((token == "cached-token").then(|| Response {
            user: kubernetes_rs_common::auth::UserInfo {
                username: "carol".to_string(),
                uid: String::new(),
                groups: vec![],
                extra: Default::default(),
            },
            audiences: vec![],
        }))
    }
}

/// `tokencache.New(tokenAuth, true, 10s, 0)` around the union (config.go:204):
/// a success is served from the cache, a failure is not.
#[tokio::test]
async fn the_union_caches_successes_but_not_failures() {
    let webhook = Arc::new(CountingWebhook(Default::default()));
    kubernetes_rs_middleware::set_webhook_token_authenticator(webhook.clone());
    let api = TestApiServer::builder().secret(SERVER_SECRET).build();
    let calls = || webhook.0.load(std::sync::atomic::Ordering::SeqCst);
    for (token, want_calls) in [
        ("cached-token", 1),
        ("cached-token", 1),
        ("unknown-token", 2),
        ("unknown-token", 3),
    ] {
        let (status, body) = api
            .post(
                "/apis/authentication.k8s.io/v1/tokenreviews",
                &json!({
                    "apiVersion": "authentication.k8s.io/v1",
                    "kind": "TokenReview",
                    "spec": { "token": token },
                }),
            )
            .await;
        assert_eq!(status.as_u16(), 201, "{body}");
        assert_eq!(calls(), want_calls, "{token}: {body}");
    }
}
