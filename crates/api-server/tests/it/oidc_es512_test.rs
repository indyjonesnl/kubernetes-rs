//! ES512 (ECDSA P-521 / SHA-512) tokens through the JWT authenticator.
//! Upstream: `oidc.go` `AllValidSigningAlgorithms` (:242-257) includes ES512;
//! go-oidc verifies it like any other algorithm (`oidc_test.go` `TestToken`
//! uses `jose.ES512` among the table signing algorithms).

use std::sync::Arc;

use async_trait::async_trait;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::signature::{EcdsaKeyPair, KeyPair, ECDSA_P521_SHA512_FIXED_SIGNING};
use base64::Engine;
use jsonwebtoken::jwk::JwkSet;
use kubernetes_rs_api_server::oidc_authenticator::{KeySource, OidcAuthenticator, OidcOptions};
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

const ISS: &str = "https://auth.example.com";
const AUD: &str = "my-client";
const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::URL_SAFE_NO_PAD;

struct P521Keys(Vec<Value>);

#[async_trait]
impl KeySource for P521Keys {
    async fn keys(&self, _refresh: bool) -> Result<JwkSet, String> {
        Ok(JwkSet { keys: vec![] })
    }
    async fn p521_keys(&self, _refresh: bool) -> Result<Vec<Value>, String> {
        Ok(self.0.clone())
    }
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn keypair() -> EcdsaKeyPair {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P521_SHA512_FIXED_SIGNING, &rng).unwrap();
    EcdsaKeyPair::from_pkcs8(&ECDSA_P521_SHA512_FIXED_SIGNING, pkcs8.as_ref()).unwrap()
}

fn jwk(kp: &EcdsaKeyPair, kid: &str) -> Value {
    let p = kp.public_key().as_ref();
    assert_eq!(p.len(), 133);
    json!({"kty": "EC", "crv": "P-521", "kid": kid, "use": "sig", "alg": "ES512",
        "x": B64.encode(&p[1..67]), "y": B64.encode(&p[67..])})
}

fn sign(kp: &EcdsaKeyPair, kid: &str, claims: &Value) -> String {
    let header = json!({"alg": "ES512", "typ": "JWT", "kid": kid});
    let input = format!(
        "{}.{}",
        B64.encode(header.to_string()),
        B64.encode(claims.to_string())
    );
    let sig = kp.sign(&SystemRandom::new(), input.as_bytes()).unwrap();
    format!("{input}.{}", B64.encode(sig.as_ref()))
}

fn claims() -> Value {
    json!({"iss": ISS, "aud": AUD, "sub": "user-1", "exp": now() + 600})
}

fn authn(kp: &EcdsaKeyPair, algs: &[&str]) -> OidcAuthenticator {
    let algs: Vec<String> = algs.iter().map(|s| s.to_string()).collect();
    let o = OidcOptions::from_flags(ISS, AUD, "sub", "-", "", "", "", &algs, &[]).unwrap();
    OidcAuthenticator::new(o, Arc::new(P521Keys(vec![jwk(kp, "k1")])))
}

#[tokio::test]
async fn es512_token_authenticates() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let r = a
        .authenticate_token(&sign(&kp, "k1", &claims()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.user.username, "user-1");
}

#[tokio::test]
async fn es512_tampered_payload_is_rejected() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let t = sign(&kp, "k1", &claims());
    let parts: Vec<&str> = t.split('.').collect();
    let mut c = claims();
    c["sub"] = json!("admin");
    let forged = format!("{}.{}.{}", parts[0], B64.encode(c.to_string()), parts[2]);
    let e = a.authenticate_token(&forged).await.unwrap_err();
    assert!(e.contains("failed to verify signature"), "{e}");
}

#[tokio::test]
async fn es512_signed_by_another_key_is_rejected() {
    let a = authn(&keypair(), &["ES512"]);
    let other = keypair();
    let e = a
        .authenticate_token(&sign(&other, "k1", &claims()))
        .await
        .unwrap_err();
    assert!(e.contains("failed to verify signature"), "{e}");
}

#[tokio::test]
async fn es512_not_in_allow_list_is_rejected() {
    let kp = keypair();
    let a = authn(&kp, &["RS256"]);
    let e = a
        .authenticate_token(&sign(&kp, "k1", &claims()))
        .await
        .unwrap_err();
    assert!(e.contains("unsupported algorithm"), "{e}");
}

#[tokio::test]
async fn es512_wrong_audience_and_expired_are_rejected() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let mut c = claims();
    c["aud"] = json!("someone-else");
    let e = a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap_err();
    assert!(e.contains("expected audience"), "{e}");
    let mut c = claims();
    c["exp"] = json!(now() - 10);
    let e = a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap_err();
    assert!(e.contains("expired"), "{e}");
}

#[tokio::test]
async fn es512_audience_array_is_accepted() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let mut c = claims();
    c["aud"] = json!(["other", AUD]);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
}
