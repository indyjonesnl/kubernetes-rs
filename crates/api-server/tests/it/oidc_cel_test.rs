//! CEL claim mappings and validation rules of the JWT authenticator, cases
//! from upstream oidc_test.go (`TestToken` with `claimMappings.*.expression`,
//! `claimValidationRules[].expression`, `userValidationRules`) and
//! validation_test.go (email_verified rule, extra keys).

use std::sync::Arc;

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use kubernetes_rs_api_server::authentication_config::{
    load_from_data, validate_authentication_configuration,
};
use kubernetes_rs_api_server::oidc_authenticator::{OidcAuthenticator, OidcOptions, StaticKeys};
use kubernetes_rs_common::sa_keys::signing_key_from_pem;
use kubernetes_rs_middleware::secure_serving::authn::TokenAuthenticator;
use serde_json::{json, Value};

const HEAD: &str = "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\njwt:\n- issuer: {url: 'https://auth.example.com', audiences: [my-client]}\n";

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

fn setup(rest: &str) -> (OidcAuthenticator, String) {
    let cfg = load_from_data(format!("{HEAD}{rest}").as_bytes()).unwrap();
    let verrs = validate_authentication_configuration(&cfg);
    assert!(verrs.is_empty(), "{verrs:?}");
    let opts = OidcOptions::from_jwt_authenticator(&cfg.jwt[0]).unwrap();
    let sk = signing_key_from_pem(&pem()).unwrap();
    let set: JwkSet = serde_json::from_value(json!({"keys": [sk.public.jwk.clone()]})).unwrap();
    (
        OidcAuthenticator::new(opts, Arc::new(StaticKeys(set))),
        sk.key_id,
    )
}

fn token(kid: &str, extra: Value) -> String {
    let mut c = json!({"iss": "https://auth.example.com", "aud": "my-client",
        "sub": "s1", "exp": now() + 600});
    for (k, v) in extra.as_object().unwrap() {
        c[k] = v.clone();
    }
    let mut h = Header::new(Algorithm::RS256);
    h.kid = Some(kid.to_string());
    encode(&h, &c, &EncodingKey::from_rsa_pem(&pem()).unwrap()).unwrap()
}

#[tokio::test]
async fn username_groups_uid_extra_expressions() {
    let (a, kid) = setup(
        "  claimMappings:\n    username: {expression: \"'k8s-' + claims.sub\"}\n    groups: {expression: 'claims.roles'}\n    uid: {expression: 'claims.sub + \"-uid\"'}\n    extra:\n    - {key: example.org/team, valueExpression: 'claims.team'}\n    - {key: example.org/empty, valueExpression: \"''\"}\n",
    );
    let t = token(
        &kid,
        json!({"roles": ["a", "b"], "team": "core", "jti": "j1"}),
    );
    let u = a.authenticate_token(&t).await.unwrap().unwrap().user;
    assert_eq!(u.username, "k8s-s1");
    assert_eq!(u.groups, vec!["a", "b"]);
    assert_eq!(u.uid, "s1-uid");
    assert_eq!(u.extra["example.org/team"], vec!["core"]);
    assert!(!u.extra.contains_key("example.org/empty"));
    assert_eq!(
        u.extra["authentication.kubernetes.io/credential-id"],
        vec!["JTI=j1"]
    );
}

#[tokio::test]
async fn username_expression_errors() {
    let (a, kid) = setup("  claimMappings:\n    username: {expression: \"claims.empty\"}\n");
    let t = token(&kid, json!({"empty": ""}));
    assert_eq!(
        a.authenticate_token(&t).await.unwrap_err(),
        "oidc: empty username via CEL expression is not allowed"
    );
    let (a, kid) = setup("  claimMappings:\n    username: {expression: \"claims.n\"}\n");
    let t = token(&kid, json!({"n": 5}));
    assert_eq!(
        a.authenticate_token(&t).await.unwrap_err(),
        "oidc: error evaluating username claim expression: username claim expression must return a string"
    );
}

#[tokio::test]
async fn groups_claim_wins_over_expression() {
    let (a, kid) = setup(
        "  claimMappings:\n    username: {claim: sub, prefix: ''}\n    groups: {claim: g, prefix: 'p:'}\n",
    );
    let t = token(&kid, json!({"g": ["x"]}));
    assert_eq!(
        a.authenticate_token(&t).await.unwrap().unwrap().user.groups,
        vec!["p:x"]
    );
}

#[tokio::test]
async fn claim_and_user_validation_rules() {
    let (a, kid) = setup(
        "  claimValidationRules:\n  - {expression: \"claims.hd == 'example.com'\", message: wrong hd}\n  claimMappings:\n    username: {claim: sub, prefix: ''}\n  userValidationRules:\n  - {expression: \"!user.username.startsWith('system:')\", message: reserved name}\n",
    );
    let bad = token(&kid, json!({"hd": "evil.com"}));
    assert_eq!(
        a.authenticate_token(&bad).await.unwrap_err(),
        "oidc: error evaluating claim validation expression: validation expression 'claims.hd == 'example.com'' failed: wrong hd"
    );
    let ok = token(&kid, json!({"hd": "example.com"}));
    assert!(a.authenticate_token(&ok).await.unwrap().is_some());
    let sys = token(&kid, json!({"hd": "example.com", "sub": "system:admin"}));
    assert_eq!(
        a.authenticate_token(&sys).await.unwrap_err(),
        "oidc: error evaluating user info validation rule: validation expression '!user.username.startsWith('system:')' failed: reserved name"
    );
}

fn verrs(rest: &str) -> Vec<String> {
    validate_authentication_configuration(
        &load_from_data(format!("{HEAD}{rest}").as_bytes()).unwrap(),
    )
}

#[test]
fn validation_rules_for_cel_config() {
    // claims.email requires claims.email_verified somewhere
    let e = verrs("  claimMappings:\n    username: {expression: 'claims.email'}\n");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("claims.email_verified must be used"), "{e:?}");
    assert!(verrs("  claimMappings:\n    username: {expression: 'claims.email_verified ? claims.email : \"\"'}\n").is_empty());

    // extra keys
    let e = verrs(
        "  claimMappings:\n    username: {claim: sub, prefix: ''}\n    extra:\n    - {key: foo, valueExpression: 'claims.a'}\n    - {key: Example.org/x, valueExpression: 'claims.a'}\n    - {key: kubernetes.io/x, valueExpression: 'claims.a'}\n    - {key: example.org/y}\n",
    );
    assert!(
        e.iter()
            .any(|m| m.contains("must be a domain-prefixed path")),
        "{e:?}"
    );
    assert!(e.iter().any(|m| m.contains("must be lowercase")), "{e:?}");
    assert!(
        e.iter().any(|m| m.contains("reserved for Kubernetes use")),
        "{e:?}"
    );
    assert!(
        e.contains(&"jwt[0].claimMappings.extra[3].valueExpression: Required value".to_string()),
        "{e:?}"
    );

    // a CEL expression that does not compile
    let e = verrs("  claimMappings:\n    username: {expression: 'claims.('}\n");
    assert!(e.iter().any(|m| m.contains("compilation failed")), "{e:?}");
}
