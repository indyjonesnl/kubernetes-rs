//! The discovery-backed key set behind the production JWT authenticator:
//! go-oidc v2.3.0 `remoteKeySet.verify` / `keysFromRemote` / `updateKeys`
//! (vendor/github.com/coreos/go-oidc/jwks.go), which is what
//! `plugin/pkg/authenticator/token/oidc/oidc.go` verifies signatures with.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_apiserver_plumbing::oidc_authenticator::{
    DiscoveryKeys, OidcAuthenticator, OidcOptions,
};
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

struct Provider {
    base: String,
    keys: Mutex<Value>,
    cache_control: Option<&'static str>,
    key_fetches: AtomicUsize,
}

async fn discovery(State(p): State<Arc<Provider>>) -> Json<Value> {
    Json(json!({"issuer": p.base, "jwks_uri": format!("{}/keys", p.base)}))
}

async fn keys(State(p): State<Arc<Provider>>) -> impl IntoResponse {
    p.key_fetches.fetch_add(1, Ordering::SeqCst);
    // Slow enough for concurrent verifications to overlap.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let body = Json(p.keys.lock().unwrap().clone());
    match p.cache_control {
        Some(v) => ([(header::CACHE_CONTROL, v)], body).into_response(),
        None => body.into_response(),
    }
}

fn pem(name: &str) -> Vec<u8> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../common/tests/fixtures/sa");
    std::fs::read(format!("{dir}/{name}")).unwrap()
}

/// The JWKS of the fixture key `name`, published under the one kid `k`.
fn jwks(name: &str) -> Value {
    let mut jwk =
        serde_json::to_value(signing_key_from_pem(&pem(name)).unwrap().public.jwk).unwrap();
    jwk["kid"] = json!("k");
    json!({"keys": [jwk]})
}

fn token(name: &str, issuer: &str) -> String {
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some("k".to_string());
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let key = EncodingKey::from_rsa_pem(&pem(name)).unwrap();
    let claims = json!({"iss": issuer, "aud": "c", "sub": "u", "exp": exp});
    encode(&h, &claims, &key).unwrap()
}

async fn provider(cache_control: Option<&'static str>) -> (Arc<Provider>, OidcAuthenticator) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let p = Arc::new(Provider {
        base: base.clone(),
        keys: Mutex::new(jwks("rsa-pkcs1.key")),
        cache_control,
        key_fetches: AtomicUsize::new(0),
    });
    let app = Router::new()
        .route("/.well-known/openid-configuration", get(discovery))
        .route("/keys", get(keys))
        .with_state(p.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let algs = ["RS256".to_string()];
    let opts = OidcOptions::from_flags(&base, "c", "sub", "-", "", "", "", &algs, &[]).unwrap();
    let keys = DiscoveryKeys::new(&base, None).unwrap();
    (p, OidcAuthenticator::new(opts, Arc::new(keys)))
}

/// Without cache headers the keys "expire immediately", so a token the cached
/// keys do not verify refetches at once, even under an unchanged kid.
#[tokio::test]
async fn a_rotated_key_is_picked_up_at_once() {
    let (p, authn) = provider(None).await;
    let old = token("rsa-pkcs1.key", &p.base);
    authn.authenticate_token(&old).await.unwrap().unwrap();

    *p.keys.lock().unwrap() = jwks("rsa2.key");
    let new = token("rsa2.key", &p.base);
    authn.authenticate_token(&new).await.unwrap().unwrap();
    assert_eq!(p.key_fetches.load(Ordering::SeqCst), 2);
}

/// "Keys haven't expired, don't refresh."
#[tokio::test]
async fn unexpired_keys_are_not_refetched() {
    let (p, authn) = provider(Some("public, max-age=3600")).await;
    let old = token("rsa-pkcs1.key", &p.base);
    authn.authenticate_token(&old).await.unwrap().unwrap();

    *p.keys.lock().unwrap() = jwks("rsa2.key");
    let new = token("rsa2.key", &p.base);
    let err = authn.authenticate_token(&new).await.unwrap_err();
    assert!(err.contains("failed to verify signature"), "{err}");
    assert_eq!(p.key_fetches.load(Ordering::SeqCst), 1);
}

/// Keys that expire within `keysExpiryDelta` (30s) are refetched.
#[tokio::test]
async fn keys_about_to_expire_are_refetched() {
    let (p, authn) = provider(Some("max-age=20")).await;
    let old = token("rsa-pkcs1.key", &p.base);
    authn.authenticate_token(&old).await.unwrap().unwrap();

    *p.keys.lock().unwrap() = jwks("rsa2.key");
    let new = token("rsa2.key", &p.base);
    authn.authenticate_token(&new).await.unwrap().unwrap();
}

/// `keysFromRemote`: concurrent callers wait on the one inflight request.
#[tokio::test]
async fn concurrent_refreshes_share_one_fetch() {
    let (p, authn) = provider(None).await;
    let t = token("rsa-pkcs1.key", &p.base);
    let (a, b, c) = tokio::join!(
        authn.authenticate_token(&t),
        authn.authenticate_token(&t),
        authn.authenticate_token(&t)
    );
    a.unwrap().unwrap();
    b.unwrap().unwrap();
    c.unwrap().unwrap();
    assert_eq!(p.key_fetches.load(Ordering::SeqCst), 1);
}

/// `issuer.discoveryURL` (oidc.go `discoveryURLRoundTripper`): the provider
/// configuration is read from there, while tokens and the document still name
/// the issuer URL, which need not serve anything.
#[tokio::test]
async fn discovery_url_replaces_the_well_known_location() {
    const ISSUER: &str = "https://issuer.invalid";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let document = json!({"issuer": ISSUER, "jwks_uri": format!("{base}/keys")});
    let app = Router::new()
        .route("/elsewhere", get(move || async move { Json(document) }))
        .route("/keys", get(|| async { Json(jwks("rsa-pkcs1.key")) }));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let algs = ["RS256".to_string()];
    let mut opts =
        OidcOptions::from_flags(ISSUER, "c", "sub", "-", "", "", "", &algs, &[]).unwrap();
    opts.discovery_url = Some(format!("{base}/elsewhere"));
    let authn = OidcAuthenticator::from_options(opts).unwrap();
    let user = authn
        .authenticate_token(&token("rsa-pkcs1.key", ISSUER))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(user.user.username, "u");
}
