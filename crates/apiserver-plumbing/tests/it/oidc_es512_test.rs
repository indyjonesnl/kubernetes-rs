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
use kubernetes_rs_apiserver_plumbing::oidc_authenticator::KeySource;
use kubernetes_rs_apiserver_plumbing::oidc_authenticator::OidcAuthenticator;
use kubernetes_rs_apiserver_plumbing::oidc_authenticator::OidcOptions;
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

fn authn_keys(keys: Arc<dyn KeySource>) -> OidcAuthenticator {
    let algs = vec!["ES512".to_string()];
    let o = OidcOptions::from_flags(ISS, AUD, "sub", "-", "", "", "", &algs, &[]).unwrap();
    OidcAuthenticator::new(o, keys)
}

fn sign_without_kid(kp: &EcdsaKeyPair, claims: &Value) -> String {
    let header = json!({"alg": "ES512", "typ": "JWT"});
    let input = format!(
        "{}.{}",
        B64.encode(header.to_string()),
        B64.encode(claims.to_string())
    );
    let sig = kp.sign(&SystemRandom::new(), input.as_bytes()).unwrap();
    format!("{input}.{}", B64.encode(sig.as_ref()))
}

// go-oidc verify.go:288-294: `nbf` is checked with a one minute leeway.
#[tokio::test]
async fn es512_nbf_in_the_future_is_rejected_within_leeway_accepted() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let mut c = claims();
    c["nbf"] = json!(now() + 3600);
    let e = a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap_err();
    assert!(
        e.contains("oidc: current time ") && e.contains("before the nbf (not before) time: "),
        "{e}"
    );
    // Within the 1 minute leeway.
    c["nbf"] = json!(now() + 30);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
    // In the past.
    c["nbf"] = json!(now() - 10);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
}

// jwks.go:104-140: a token without `kid` is tried against every key.
#[tokio::test]
async fn es512_missing_kid_tries_every_key() {
    let (k1, k2) = (keypair(), keypair());
    let a = authn_keys(Arc::new(P521Keys(vec![jwk(&k1, "k1"), jwk(&k2, "k2")])));
    for kp in [&k1, &k2] {
        let r = a
            .authenticate_token(&sign_without_kid(kp, &claims()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.user.username, "user-1");
    }
    let e = a
        .authenticate_token(&sign_without_kid(&keypair(), &claims()))
        .await
        .unwrap_err();
    assert!(e.contains("failed to verify signature"), "{e}");
}

// Duplicate key IDs: every matching key is tried, not only the first.
#[tokio::test]
async fn es512_duplicate_kid_tries_every_match() {
    let (k1, k2) = (keypair(), keypair());
    let a = authn_keys(Arc::new(P521Keys(vec![jwk(&k1, "dup"), jwk(&k2, "dup")])));
    for kp in [&k1, &k2] {
        assert!(a
            .authenticate_token(&sign(kp, "dup", &claims()))
            .await
            .unwrap()
            .is_some());
    }
}

/// A key set whose refresh brings in a rotated key.
struct Rotating {
    old: Value,
    new: Value,
    refreshed: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl KeySource for Rotating {
    async fn keys(&self, _refresh: bool) -> Result<JwkSet, String> {
        Ok(JwkSet { keys: vec![] })
    }
    async fn p521_keys(&self, refresh: bool) -> Result<Vec<Value>, String> {
        if refresh {
            self.refreshed
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![self.old.clone(), self.new.clone()])
        } else {
            Ok(vec![self.old.clone()])
        }
    }
}

// remoteKeySet.verify: when no cached key verifies, refresh and try again.
#[tokio::test]
async fn es512_key_rotation_refreshes_and_retries() {
    let (old, new) = (keypair(), keypair());
    let src = Arc::new(Rotating {
        old: jwk(&old, "old"),
        new: jwk(&new, "new"),
        refreshed: Default::default(),
    });
    let a = authn_keys(src.clone());
    // A token from the old key verifies from the cache, no refresh.
    assert!(a
        .authenticate_token(&sign(&old, "old", &claims()))
        .await
        .unwrap()
        .is_some());
    assert_eq!(src.refreshed.load(std::sync::atomic::Ordering::SeqCst), 0);
    // The rotated key only appears after a refresh.
    assert!(a
        .authenticate_token(&sign(&new, "new", &claims()))
        .await
        .unwrap()
        .is_some());
    assert_eq!(src.refreshed.load(std::sync::atomic::Ordering::SeqCst), 1);
    // The same holds for a token without `kid`.
    assert!(a
        .authenticate_token(&sign_without_kid(&new, &claims()))
        .await
        .unwrap()
        .is_some());
}

// go-oidc jsonTime.UnmarshalJSON (oidc.go:426): a mistyped nbf/exp fails claim
// parsing instead of disabling the check.
#[tokio::test]
async fn es512_mistyped_time_claims_are_rejected() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    for name in ["nbf", "exp"] {
        for bad in [json!("abc"), json!(true), json!({"a": 1}), json!([1])] {
            let mut c = claims();
            c[name] = bad.clone();
            let e = a
                .authenticate_token(&sign(&kp, "k1", &c))
                .await
                .unwrap_err();
            assert!(
                e.contains("failed to unmarshal claims"),
                "{name} {bad}: {e}"
            );
        }
    }
    // A quoted number must be valid JSON number syntax (go json.Number):
    // Rust's parse() would accept all of these, Go rejects them.
    for name in ["nbf", "exp"] {
        for bad in [
            "+123", "01", "1.", ".5", "1e", "0x10", "", " 1", "NaN", "1e9999", "-1e9999",
        ] {
            let mut c = claims();
            c[name] = json!(bad);
            let e = a
                .authenticate_token(&sign(&kp, "k1", &c))
                .await
                .unwrap_err();
            assert!(
                e.contains("failed to unmarshal claims"),
                "{name} {bad:?}: {e}"
            );
        }
    }
    // Valid quoted numbers are accepted, like json.Number.
    let mut c = claims();
    c["nbf"] = json!(format!("{}", now() - 10));
    c["exp"] = json!(format!("{}.5e0", now() + 600));
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
    // Float values are accepted and truncated like int64(f).
    let mut c = claims();
    c["nbf"] = json!((now() as f64) - 10.5);
    c["exp"] = json!((now() as f64) + 600.5);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
}

// go-oidc: `nbf` is `*jsonTime`, so an explicit null is a nil pointer and the
// claim is absent (accepted); `exp` is a value `jsonTime`, so null fails
// claim parsing (oidc.go:372-374, 426).
#[tokio::test]
async fn es512_null_time_claims_follow_the_go_field_types() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    let mut c = claims();
    c["nbf"] = json!(null);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
    let mut c = claims();
    c["exp"] = json!(null);
    let e = a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap_err();
    assert!(e.contains("failed to unmarshal claims"), "{e}");
}

// go-oidc unmarshals `iat` (value jsonTime) and `aud` ([]string) strictly even
// though iat is never otherwise used (oidc.go:372-374, 408-422).
#[tokio::test]
async fn es512_iat_and_audience_array_are_unmarshalled_strictly() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    for bad in [json!(null), json!("invalid"), json!(true), json!({"a": 1})] {
        let mut c = claims();
        c["iat"] = bad.clone();
        let e = a
            .authenticate_token(&sign(&kp, "k1", &c))
            .await
            .unwrap_err();
        assert!(e.contains("failed to unmarshal claims"), "iat {bad}: {e}");
    }
    let mut c = claims();
    c["iat"] = json!(now() - 5);
    assert!(a
        .authenticate_token(&sign(&kp, "k1", &c))
        .await
        .unwrap()
        .is_some());
    let good = c["aud"].clone();
    let aud0 = if good.is_array() {
        good[0].clone()
    } else {
        good
    };
    for bad in [json!(123), json!(null), json!({"a": 1})] {
        let mut c = claims();
        c["aud"] = json!([aud0.clone(), bad.clone()]);
        let e = a
            .authenticate_token(&sign(&kp, "k1", &c))
            .await
            .unwrap_err();
        assert!(e.contains("failed to unmarshal claims"), "aud {bad}: {e}");
    }
}

fn sign_with_header(
    kp: &EcdsaKeyPair,
    header: &Value,
    claims: &Value,
    raw_payload: bool,
) -> String {
    let h = B64.encode(header.to_string());
    let payload = claims.to_string();
    let input = if raw_payload {
        format!("{h}.{payload}")
    } else {
        format!("{h}.{}", B64.encode(&payload))
    };
    let sig = kp.sign(&SystemRandom::new(), input.as_bytes()).unwrap();
    format!("{h}.{}.{}", B64.encode(&payload), B64.encode(sig.as_ref()))
}

// go-jose: `kid` must be a string (shared.go:388), `crit` must be a []string of
// supported extensions (signing.go:362-370, only `b64`), `b64:false` signs the
// raw payload (jws.go:120-134).
#[tokio::test]
async fn es512_jose_header_kid_crit_and_b64_follow_go_jose() {
    let kp = keypair();
    let a = authn(&kp, &["ES512"]);
    for bad in [
        json!(123),
        json!(true),
        json!([1]),
        json!({"a": 1}),
        json!(null),
    ] {
        let h = json!({"alg": "ES512", "kid": bad});
        let e = a
            .authenticate_token(&sign_with_header(&kp, &h, &claims(), false))
            .await
            .unwrap_err();
        assert!(e.contains("malformed jwt"), "kid {bad}: {e}");
    }
    for crit in [
        json!(["unknown"]),
        json!(["b64", "x"]),
        json!("b64"),
        json!([1]),
    ] {
        let h = json!({"alg": "ES512", "kid": "k1", "crit": crit});
        let e = a
            .authenticate_token(&sign_with_header(&kp, &h, &claims(), false))
            .await
            .unwrap_err();
        assert!(e.contains("failed to verify signature"), "crit {crit}: {e}");
    }
    // Supported crit + b64:false: signature over the raw payload verifies.
    let h = json!({"alg": "ES512", "kid": "k1", "crit": ["b64"], "b64": false});
    assert!(a
        .authenticate_token(&sign_with_header(&kp, &h, &claims(), true))
        .await
        .unwrap()
        .is_some());
    // ...and one signed over the base64url payload does not.
    assert!(a
        .authenticate_token(&sign_with_header(&kp, &h, &claims(), false))
        .await
        .is_err());
    // An empty kid still tries every key.
    let h = json!({"alg": "ES512", "kid": ""});
    assert!(a
        .authenticate_token(&sign_with_header(&kp, &h, &claims(), false))
        .await
        .unwrap()
        .is_some());
}

// go-oidc verify.go:251-262: Google's legacy no-scheme issuer is accepted, but
// only when the verifier's issuer is https://accounts.google.com.
#[tokio::test]
async fn es512_google_legacy_issuer_is_accepted_only_for_google() {
    let kp = keypair();
    let algs = vec!["ES512".to_string()];
    let google = OidcOptions::from_flags(
        "https://accounts.google.com",
        AUD,
        "sub",
        "-",
        "",
        "",
        "",
        &algs,
        &[],
    )
    .unwrap();
    let a = OidcAuthenticator::new(google, Arc::new(P521Keys(vec![jwk(&kp, "k1")])));
    for iss in ["accounts.google.com", "https://accounts.google.com"] {
        let mut c = claims();
        c["iss"] = json!(iss);
        assert!(
            a.authenticate_token(&sign(&kp, "k1", &c))
                .await
                .unwrap()
                .is_some(),
            "{iss}"
        );
    }
    // A non-Google verifier never accepts it.
    let other = authn(&kp, &["ES512"]);
    let mut c = claims();
    c["iss"] = json!("accounts.google.com");
    // (another issuer's token is "not ours" -> `Ok(None)`, or an error)
    assert!(!matches!(
        other.authenticate_token(&sign(&kp, "k1", &c)).await,
        Ok(Some(_))
    ));
}
