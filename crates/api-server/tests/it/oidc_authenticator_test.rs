//! `--oidc-*` JWT authenticator, ported from upstream oidc_test.go
//! (`TestOIDCAuthentication` claim-mapping cases): issuer short-circuit,
//! audience, expiry, username prefix rules, `email_verified`, groups as
//! string or array, required claims, and signing-algorithm allow list.

use std::sync::Arc;

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_api_server::oidc_authenticator::{OidcAuthenticator, OidcOptions, StaticKeys};
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

const ISS: &str = "https://auth.example.com";
const AUD: &str = "my-client";

fn pem() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../common/tests/fixtures/sa/rsa-pkcs1.key"
    ))
    .unwrap()
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn opts(f: impl FnOnce(&mut Vec<String>)) -> OidcOptions {
    let mut v = vec![];
    f(&mut v);
    OidcOptions::from_flags(ISS, AUD, "sub", "", "", "", "", &["RS256".to_string()], &v).unwrap()
}

fn authn(o: OidcOptions) -> (OidcAuthenticator, EncodingKey, String) {
    let sk = signing_key_from_pem(&pem()).unwrap();
    let set: JwkSet = serde_json::from_value(json!({"keys": [sk.public.jwk.clone()]})).unwrap();
    (
        OidcAuthenticator::new(o, Arc::new(StaticKeys(set))),
        EncodingKey::from_rsa_pem(&pem()).unwrap(),
        sk.key_id,
    )
}

fn token(key: &EncodingKey, kid: &str, alg: Algorithm, claims: Value) -> String {
    let mut h = Header::new(alg);
    h.kid = Some(kid.to_string());
    encode(&h, &claims, key).unwrap()
}

fn base() -> Value {
    json!({"iss": ISS, "aud": AUD, "sub": "user-1", "exp": now() + 600})
}

#[tokio::test]
async fn default_username_is_issuer_prefixed_sub() {
    let (a, key, kid) = authn(opts(|_| {}));
    let t = token(&key, &kid, Algorithm::RS256, base());
    let r = a.authenticate_token(&t).await.unwrap().unwrap();
    assert_eq!(r.user.username, "https://auth.example.com#user-1");
}

#[tokio::test]
async fn username_prefix_dash_means_no_prefix_and_email_has_none_by_default() {
    let o =
        OidcOptions::from_flags(ISS, AUD, "sub", "-", "", "", "", &["RS256".into()], &[]).unwrap();
    let (a, key, kid) = authn(o);
    let t = token(&key, &kid, Algorithm::RS256, base());
    assert_eq!(
        a.authenticate_token(&t)
            .await
            .unwrap()
            .unwrap()
            .user
            .username,
        "user-1"
    );

    let o =
        OidcOptions::from_flags(ISS, AUD, "email", "", "", "", "", &["RS256".into()], &[]).unwrap();
    let (a, key, kid) = authn(o);
    let mut c = base();
    c["email"] = json!("jane@example.com");
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert_eq!(
        a.authenticate_token(&t)
            .await
            .unwrap()
            .unwrap()
            .user
            .username,
        "jane@example.com"
    );
}

#[tokio::test]
async fn email_not_verified_is_rejected() {
    let o =
        OidcOptions::from_flags(ISS, AUD, "email", "", "", "", "", &["RS256".into()], &[]).unwrap();
    let (a, key, kid) = authn(o);
    let mut c = base();
    c["email"] = json!("jane@example.com");
    c["email_verified"] = json!(false);
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert_eq!(
        a.authenticate_token(&t).await.unwrap_err(),
        "oidc: email not verified"
    );
}

#[tokio::test]
async fn groups_claim_string_or_array_with_prefix() {
    let o = OidcOptions::from_flags(
        ISS,
        AUD,
        "sub",
        "-",
        "groups",
        "oidc:",
        "",
        &["RS256".into()],
        &[],
    )
    .unwrap();
    let (a, key, kid) = authn(o);
    let mut c = base();
    c["groups"] = json!(["a", "b"]);
    let t = token(&key, &kid, Algorithm::RS256, c.clone());
    assert_eq!(
        a.authenticate_token(&t).await.unwrap().unwrap().user.groups,
        vec!["oidc:a", "oidc:b"]
    );
    c["groups"] = json!("solo");
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert_eq!(
        a.authenticate_token(&t).await.unwrap().unwrap().user.groups,
        vec!["oidc:solo"]
    );
}

#[tokio::test]
async fn other_issuer_is_not_ours_and_bad_audience_or_expiry_errors() {
    let (a, key, kid) = authn(opts(|_| {}));
    let mut c = base();
    c["iss"] = json!("https://other.example.com");
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert!(a.authenticate_token(&t).await.unwrap().is_none());

    let mut c = base();
    c["aud"] = json!("someone-else");
    let t = token(&key, &kid, Algorithm::RS256, c);
    let e = a.authenticate_token(&t).await.unwrap_err();
    assert!(
        e.starts_with("oidc: verify token: oidc: expected audience"),
        "{e}"
    );

    let mut c = base();
    c["exp"] = json!(now() - 10);
    let t = token(&key, &kid, Algorithm::RS256, c);
    let e = a.authenticate_token(&t).await.unwrap_err();
    assert!(e.starts_with("oidc: verify token:"), "{e}");

    assert!(a.authenticate_token("not-a-jwt").await.unwrap().is_none());
}

/// GHSA-h395-gr6q-cpjc: a time claim of the wrong JSON type must not be skipped.
#[tokio::test]
async fn malformed_time_claims_are_rejected() {
    let (a, key, kid) = authn(opts(|_| {}));
    for (claim, value) in [
        ("exp", json!("never")),
        ("exp", json!(true)),
        ("nbf", json!("tomorrow")),
        // go-oidc's `jsonTime` reads a quoted number as a number.
        ("nbf", json!((now() + 3600).to_string())),
    ] {
        let mut c = base();
        c[claim] = value.clone();
        let t = token(&key, &kid, Algorithm::RS256, c);
        let e = a.authenticate_token(&t).await.unwrap_err();
        assert!(e.starts_with("oidc: verify token:"), "{claim}={value}: {e}");
    }
}

#[tokio::test]
async fn multiple_audiences_match_any() {
    let (a, key, kid) = authn(opts(|_| {}));
    let mut c = base();
    c["aud"] = json!(["x", AUD]);
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert!(a.authenticate_token(&t).await.unwrap().is_some());
}

#[tokio::test]
async fn required_claims() {
    let (a, key, kid) = authn(opts(|v| v.push("hd=example.com".to_string())));
    let t = token(&key, &kid, Algorithm::RS256, base());
    assert_eq!(
        a.authenticate_token(&t).await.unwrap_err(),
        "oidc: required claim hd not present in ID token"
    );
    let mut c = base();
    c["hd"] = json!("evil.com");
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert_eq!(
        a.authenticate_token(&t).await.unwrap_err(),
        "oidc: required claim hd value does not match. Got = evil.com, want = example.com"
    );
    let mut c = base();
    c["hd"] = json!("example.com");
    let t = token(&key, &kid, Algorithm::RS256, c);
    assert!(a.authenticate_token(&t).await.unwrap().is_some());
}

#[tokio::test]
async fn signing_alg_not_in_allow_list_is_rejected() {
    let o =
        OidcOptions::from_flags(ISS, AUD, "sub", "", "", "", "", &["RS384".into()], &[]).unwrap();
    let (a, key, kid) = authn(o);
    let t = token(&key, &kid, Algorithm::RS256, base());
    let e = a.authenticate_token(&t).await.unwrap_err();
    assert!(e.contains("unsupported algorithm"), "{e}");
}

#[test]
fn invalid_flags_are_rejected() {
    let e = OidcOptions::from_flags(ISS, AUD, "sub", "", "", "", "", &["HS256".into()], &[])
        .unwrap_err();
    assert!(e.contains("unsupported signing algorithm"), "{e}");
    assert!(
        OidcOptions::from_flags(ISS, AUD, "sub", "", "", "", "", &[], &["noequals".into()])
            .is_err()
    );
}

// go-oidc verify.go:288-294: `nbf` with a one minute leeway, on the
// jsonwebtoken (non-ES512) path too.
#[tokio::test]
async fn nbf_in_the_future_is_rejected_within_leeway_accepted() {
    let (a, key, kid) = authn(opts(|_| {}));
    let mut c = base();
    c["nbf"] = json!(now() + 3600);
    let e = a
        .authenticate_token(&token(&key, &kid, Algorithm::RS256, c))
        .await
        .unwrap_err();
    assert!(e.contains("before the nbf (not before) time: "), "{e}");
    let mut c = base();
    c["nbf"] = json!(now() + 30);
    assert!(a
        .authenticate_token(&token(&key, &kid, Algorithm::RS256, c))
        .await
        .unwrap()
        .is_some());
}
