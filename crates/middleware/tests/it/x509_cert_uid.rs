//! The API server's x509 authenticator is `CommonNameUserConversion` with
//! `parseUIDFromCert`
//! (staging/src/k8s.io/apiserver/pkg/authentication/request/x509/x509.go:279-330):
//! the UID comes from the `1.3.6.1.4.1.57683.2` subject attribute, the
//! certificate fingerprint is the credential ID, and a bad UID fails the
//! authenticator instead of falling through to anonymous.

use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    middleware::from_fn,
    routing::get,
    Extension, Router,
};
use kubernetes_rs_common::auth::{BootstrapTokenManager, TokenManager};
use kubernetes_rs_common::authz::{AlwaysAllowAuthorizer, Authorizer};
use kubernetes_rs_common::feature_gates::{self, Feature};
use kubernetes_rs_middleware::{auth_middleware, AuthContext, PeerCertificates};
use kubernetes_rs_storage::StorageBackend;
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use serde_json::{json, Value};
use tower::ServiceExt;

/// A self-signed `CN=alice` certificate, optionally with an `x509.UID`
/// subject attribute.
fn cert(uid: Option<&str>) -> Vec<u8> {
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "alice");
    if let Some(uid) = uid {
        dn.push(DnType::CustomDnType(vec![1, 3, 6, 1, 4, 1, 57683, 2]), uid);
    }
    let mut params = CertificateParams::default();
    params.distinguished_name = dn;
    let key = KeyPair::generate().unwrap();
    params.self_signed(&key).unwrap().der().to_vec()
}

/// Send one request presenting `der` as the verified client certificate and
/// return the status and the authenticated user the handler saw.
async fn authenticate(der: Vec<u8>) -> (StatusCode, Value) {
    let authorizer: Arc<dyn Authorizer> = Arc::new(AlwaysAllowAuthorizer);
    let app = Router::new()
        .route(
            "/api/v1/pods",
            get(|Extension(ctx): Extension<AuthContext>| async move {
                axum::Json(json!({
                    "username": ctx.user.username,
                    "uid": ctx.user.uid,
                    "groups": ctx.user.groups,
                    "extra": ctx.user.extra,
                }))
            }),
        )
        .layer(from_fn(auth_middleware))
        .layer(Extension(Arc::new(TokenManager::new(b"secret"))))
        .layer(Extension(Arc::new(BootstrapTokenManager::new())))
        .layer(Extension(Arc::new(StorageBackend::new_memory())))
        .layer(Extension(authorizer));
    let mut req = Request::builder()
        .uri("/api/v1/pods")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(PeerCertificates(Arc::new(vec![der])));
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn cert_uid_and_credential_id_reach_the_user() {
    let der = cert(Some("42"));
    let (status, user) = authenticate(der).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(user["username"], "alice");
    assert_eq!(user["uid"], "42");
    assert_eq!(user["groups"], json!(["system:authenticated"]));
    let id = user["extra"]["authentication.kubernetes.io/credential-id"][0]
        .as_str()
        .unwrap();
    assert!(id.starts_with("X509SHA256="), "{id}");
}

#[tokio::test]
async fn empty_cert_uid_is_unauthorized_not_anonymous() {
    let (status, body) = authenticate(cert(Some(""))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
}

#[tokio::test]
#[serial_test::serial]
async fn cert_uid_is_ignored_with_the_gate_off() {
    let was = feature_gates::set(Feature::AllowParsingUserUIDFromCertAuth, false);
    let (status, user) = authenticate(cert(Some("42"))).await;
    feature_gates::set(Feature::AllowParsingUserUIDFromCertAuth, was);
    assert_eq!(status, StatusCode::OK);
    assert_eq!(user["uid"], "");
}
