//! Distributed groups claims through the JWT authenticator, cases from
//! upstream `oidc_test.go` `TestDistributedClaims` (`claimResolver.expand` /
//! `resolve`, `getClaimJWT`).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_api_server::oidc_authenticator::{
    DiscoveryKeys, OidcAuthenticator, OidcOptions, StaticKeys,
};
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

const ISS: &str = "https://auth.example.com";
const AUD: &str = "my-client";

fn pem() -> Vec<u8> {
    fixture("rsa-pkcs1.key")
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(format!(
        "{}/../common/tests/fixtures/sa/{name}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

struct Idp {
    base: String,
    jwk: Value,
    kid: String,
    /// The private key this provider signs with.
    pem: Vec<u8>,
    /// Claims of the JWT served at `/groups` (`iss` is filled in).
    dist_claims: Value,
    /// Status of `/groups` (200 unless a test overrides it).
    groups_status: u16,
}

type Shared = Arc<Idp>;

async fn discovery(State(s): State<Shared>) -> Json<Value> {
    Json(json!({"issuer": s.base, "jwks_uri": format!("{}/keys", s.base)}))
}

async fn keys(State(s): State<Shared>) -> Json<Value> {
    Json(json!({"keys": [s.jwk.clone()]}))
}

async fn groups(State(s): State<Shared>, h: HeaderMap) -> (StatusCode, String) {
    // `getClaimJWT` sends the access token as a bearer token.
    if h.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer tok") {
        return (StatusCode::UNAUTHORIZED, String::new());
    }
    if s.groups_status != 200 {
        return (
            StatusCode::from_u16(s.groups_status).unwrap(),
            String::new(),
        );
    }
    let mut c = s.dist_claims.clone();
    c["iss"] = json!(s.base);
    let mut hd = Header::new(Algorithm::RS256);
    hd.kid = Some(s.kid.clone());
    (
        StatusCode::OK,
        encode(&hd, &c, &EncodingKey::from_rsa_pem(&s.pem).unwrap()).unwrap(),
    )
}

/// An in-process issuer that also serves the distributed claim endpoint.
async fn idp(dist_claims: Value, groups_status: u16) -> String {
    provider(pem(), dist_claims, groups_status).await
}

async fn provider(pem: Vec<u8>, dist_claims: Value, groups_status: u16) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let sk = signing_key_from_pem(&pem).unwrap();
    let state: Shared = Arc::new(Idp {
        base: base.clone(),
        jwk: serde_json::to_value(&sk.public.jwk).unwrap(),
        kid: sk.key_id,
        pem,
        dist_claims,
        groups_status,
    });
    let app = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/keys", get(keys))
        .route("/groups", get(groups))
        .with_state(state);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

fn dist_ok() -> Value {
    json!({"aud": AUD, "sub": "user-1", "exp": now() + 600, "groups": ["a", "b"]})
}

fn authn() -> (OidcAuthenticator, EncodingKey, String) {
    let o = OidcOptions::from_flags(
        ISS,
        AUD,
        "sub",
        "-",
        "groups",
        "g:",
        "",
        &["RS256".to_string()],
        &[],
    )
    .unwrap();
    let sk = signing_key_from_pem(&pem()).unwrap();
    let set: JwkSet = serde_json::from_value(json!({"keys": [sk.public.jwk.clone()]})).unwrap();
    (
        OidcAuthenticator::new(o, Arc::new(StaticKeys(set))),
        EncodingKey::from_rsa_pem(&pem()).unwrap(),
        sk.key_id,
    )
}

fn token(key: &EncodingKey, kid: &str, extra: Value) -> String {
    let mut c = json!({"iss": ISS, "aud": AUD, "sub": "user-1", "exp": now() + 600});
    for (k, v) in extra.as_object().unwrap() {
        c[k] = v.clone();
    }
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some(kid.to_string());
    encode(&h, &c, key).unwrap()
}

fn refs(base: &str) -> Value {
    json!({
        "_claim_names": {"groups": "src1"},
        "_claim_sources": {"src1": {"endpoint": format!("{base}/groups"), "access_token": "tok"}},
    })
}

#[tokio::test]
async fn distributed_groups_claim_is_resolved() {
    let base = idp(dist_ok(), 200).await;
    let (a, key, kid) = authn();
    let r = a
        .authenticate_token(&token(&key, &kid, refs(&base)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.user.groups, vec!["g:a", "g:b"]);
}

#[tokio::test]
async fn normal_groups_claim_skips_resolution() {
    // The endpoint is unreachable; a present claim must not trigger a fetch.
    let (a, key, kid) = authn();
    let mut extra = refs("http://127.0.0.1:1");
    extra["groups"] = json!(["x"]);
    let r = a
        .authenticate_token(&token(&key, &kid, extra))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.user.groups, vec!["g:x"]);
}

#[tokio::test]
async fn endpoint_error_status_is_an_error() {
    let base = idp(dist_ok(), 503).await;
    let (a, key, kid) = authn();
    let e = a
        .authenticate_token(&token(&key, &kid, refs(&base)))
        .await
        .unwrap_err();
    assert!(
        e.contains("error while getting distributed claim JWT: 503"),
        "{e}"
    );
}

#[tokio::test]
async fn distributed_jwt_without_the_claim_is_an_error() {
    let base = idp(json!({"aud": AUD, "exp": now() + 600}), 200).await;
    let (a, key, kid) = authn();
    let e = a
        .authenticate_token(&token(&key, &kid, refs(&base)))
        .await
        .unwrap_err();
    assert!(e.contains("did not contain claim: groups"), "{e}");
}

#[tokio::test]
async fn distributed_jwt_with_wrong_audience_fails_verification() {
    let base = idp(
        json!({"aud": "other", "exp": now() + 600, "groups": ["a"]}),
        200,
    )
    .await;
    let (a, key, kid) = authn();
    let e = a
        .authenticate_token(&token(&key, &kid, refs(&base)))
        .await
        .unwrap_err();
    assert!(e.contains("verify distributed claim token"), "{e}");
}

#[tokio::test]
async fn malformed_references_are_errors() {
    let (a, key, kid) = authn();
    // _claim_names without _claim_sources
    let e = a
        .authenticate_token(&token(
            &key,
            &kid,
            json!({"_claim_names": {"groups": "src1"}}),
        ))
        .await
        .unwrap_err();
    assert!(e.contains("oidc: no claim sources"), "{e}");
    // the named source is missing
    let e = a
        .authenticate_token(&token(
            &key,
            &kid,
            json!({"_claim_names": {"groups": "src9"}, "_claim_sources": {"src1": {"endpoint": "http://x"}}}),
        ))
        .await
        .unwrap_err();
    assert!(
        e.contains("contained a source src9 missing in _claims_sources"),
        "{e}"
    );
    // names for another claim: nothing to resolve
    let r = a
        .authenticate_token(&token(
            &key,
            &kid,
            json!({"_claim_names": {"other": "src1"}, "_claim_sources": {"src1": {"endpoint": "http://x"}}}),
        ))
        .await
        .unwrap()
        .unwrap();
    assert!(r.user.groups.is_empty());
}

/// `resolveDistributedClaims` verifies the claim JWT with a verifier for the
/// JWT's own `iss` (oidc.go, `claimResolver.Verifier`): two providers with
/// their own discovery documents and signing keys, one authenticating the user
/// and the other signing the groups.
#[tokio::test]
async fn distributed_claims_from_a_second_issuer_use_its_keys() {
    // The first provider, and its key, only sign the ID token.
    let original = provider(pem(), json!({}), 200).await;
    let distributed = provider(fixture("rsa2.key"), dist_ok(), 200).await;
    let o = OidcOptions::from_flags(
        &original,
        AUD,
        "sub",
        "-",
        "groups",
        "g:",
        "",
        &["RS256".to_string()],
        &[],
    )
    .unwrap();
    let a = OidcAuthenticator::new(o, Arc::new(DiscoveryKeys::new(&original, None).unwrap()));
    let key = EncodingKey::from_rsa_pem(&pem()).unwrap();
    let kid = signing_key_from_pem(&pem()).unwrap().key_id;
    assert_ne!(
        kid,
        signing_key_from_pem(&fixture("rsa2.key")).unwrap().key_id
    );
    let mut extra = refs(&distributed);
    extra["iss"] = json!(original);
    let r = a
        .authenticate_token(&token(&key, &kid, extra))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.user.username, "user-1");
    assert_eq!(r.user.groups, vec!["g:a", "g:b"]);
}
