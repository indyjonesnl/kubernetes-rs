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
use kubernetes_rs_test_support::harness::TestApiServer;
use serde_json::{json, Value};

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
    let api = TestApiServer::builder().secret(SERVER_SECRET).build();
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
