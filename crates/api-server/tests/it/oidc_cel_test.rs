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
    let verrs = validate_authentication_configuration(&cfg, &[]);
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
        &[],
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

fn user_rule(expr: &str) -> Vec<String> {
    verrs(&format!(
        "  claimMappings:\n    username: {{claim: sub, prefix: ''}}\n  userValidationRules:\n  - expression: \"{expr}\"\n"
    ))
}

fn claim_rule(expr: &str) -> Vec<String> {
    verrs(&format!(
        "  claimMappings:\n    username: {{claim: sub, prefix: ''}}\n  claimValidationRules:\n  - expression: \"{expr}\"\n"
    ))
}

fn username_expr(expr: &str, rest: &str) -> Vec<String> {
    verrs(&format!(
        "  claimMappings:\n    username: {{expression: \"{expr}\"}}\n{rest}"
    ))
}

// validation_test.go:1203, 1213, 1861, 1332: the `claims` / `user` environments
// type-check the expression and the validation rules must be bool.
#[test]
fn cel_expressions_are_type_checked_against_the_authn_environments() {
    assert_eq!(
        claim_rule("foo.bar"),
        vec![
            "jwt[0].claimValidationRules[0].expression: Invalid value: \"foo.bar\": compilation failed: ERROR: <input>:1:1: undeclared reference to 'foo' (in container '')\n | foo.bar\n | ^"
        ]
    );
    assert_eq!(
        claim_rule("claims.foo"),
        vec![
            "jwt[0].claimValidationRules[0].expression: Invalid value: \"claims.foo\": must evaluate to bool"
        ]
    );
    assert!(claim_rule("claims.foo == 'bar'").is_empty());
    assert_eq!(
        user_rule("user.username"),
        vec![
            "jwt[0].userValidationRules[0].expression: Invalid value: \"user.username\": must evaluate to bool"
        ]
    );
    assert!(user_rule("user.username.startsWith('a')").is_empty());
    // `claims` is not declared in the user environment, nor `user` in claims.
    let e = user_rule("claims.sub == 'a'");
    assert!(e[0].contains("undeclared reference to 'claims'"), "{e:?}");
    let e = claim_rule("user.username == 'a'");
    assert!(e[0].contains("undeclared reference to 'user'"), "{e:?}");
    // A type error in a mapping is a compile error; mappings accept any result.
    let e = username_expr("1 + 'a'", "");
    assert!(e[0].contains("compilation failed"), "{e:?}");
    let e = username_expr("foo.bar", "");
    assert_eq!(
        e,
        vec![
            "jwt[0].claimMappings.username.expression: Invalid value: \"foo.bar\": compilation failed: ERROR: <input>:1:1: undeclared reference to 'foo' (in container '')\n | foo.bar\n | ^"
        ]
    );
    // `ReturnTypes()` of a claim mapping is `AnyType`: an int result compiles.
    assert!(username_expr("claims.sub", "").is_empty());
    assert!(username_expr("1", "").is_empty());
    // validation_test.go:791: `claims.?email_verified.orValue(true)` is not bool.
    let e = claim_rule("claims.?email_verified.orValue(true)");
    assert!(e[0].ends_with("must evaluate to bool"), "{e:?}");
}

// validation_test.go:504-604, 1669: `usesEmailClaim` walks the AST.
#[test]
fn email_claim_use_is_detected_from_the_ast() {
    let want_errs = |expr: &str, e: Vec<String>| {
        assert_eq!(e.len(), 1, "{expr}: {e:?}");
        assert!(e[0].contains("claims.email_verified must be used"), "{e:?}");
    };
    let want = |expr: &str| want_errs(expr, username_expr(expr, ""));
    want("claims.email");
    want("['yay', string(claims.email), 'panda'].join(' ')");
    want("claims.?email.orValue('x')");
    want("{claims.?email: 'panda'}.size() > 0 ? 'a' : 'b'");
    want("{'fancy': claims.?email}.size() > 0 ? 'a' : 'b'");
    want("['a'].map(i, i + claims.email)[0]");
    want("has(claims.email) ? claims.email : claims.sub");
    // Text inside a string literal, or a different claim, is not a use.
    assert!(username_expr("'claims.email'", "").is_empty());
    assert!(username_expr("claims.email_other", "").is_empty());
    // `email_verified` only inside a string literal does not satisfy the rule.
    want("claims.email + 'claims.email_verified'");
    // A real selection of email_verified does, in the mapping, an extra mapping
    // or a claim validation rule.
    assert!(username_expr("claims.email_verified ? claims.email : 'x'", "").is_empty());
    assert!(username_expr(
        "claims.email",
        "    extra:\n    - {key: example.org/v, valueExpression: 'string(claims.email_verified)'}\n"
    )
    .is_empty());
    let e = verrs(
        "  claimValidationRules:\n  - expression: 'claims.email_verified == true'\n  claimMappings:\n    username: {expression: 'claims.email'}\n",
    );
    assert!(e.is_empty(), "{e:?}");
    // The string-literal form in a validation rule does not count either.
    let e = verrs(
        "  claimValidationRules:\n  - expression: \"'claims.email_verified' == 'x'\"\n  claimMappings:\n    username: {expression: 'claims.email'}\n",
    );
    want_errs("literal rule", e);
}

// `IsDomainPrefixedPath`: DNS-1123 host and RFC 3986 path characters.
#[test]
fn extra_keys_are_domain_prefixed_paths() {
    let key = |k: &str| -> Vec<String> {
        verrs(&format!(
            "  claimMappings:\n    username: {{claim: sub, prefix: ''}}\n    extra:\n    - {{key: \"{k}\", valueExpression: 'claims.a'}}\n"
        ))
    };
    assert!(key("example.org/foo").is_empty());
    assert!(key("example.org/foo/bar-baz_1.2~x").is_empty());
    assert_eq!(
        key("foo"),
        vec!["jwt[0].claimMappings.extra[0].key: Invalid value: \"foo\": must be a domain-prefixed path (such as \"acme.io/foo\")"]
    );
    let e = key("bad_domain/foo");
    assert!(
        e.iter().any(|m| m.contains("Invalid value: \"bad_domain\"")
            && m.contains("a lowercase RFC 1123 subdomain")),
        "{e:?}"
    );
    let e = key("example.org/foo bar");
    assert!(
        e.iter().any(|m| m.contains("Invalid value: \"foo bar\": Invalid path (regex used for validation is '[A-Za-z0-9/\\-._~%!$&'()*+,;=:]+')")),
        "{e:?}"
    );
    let e = key("example.org/foo?bar");
    assert!(e.iter().any(|m| m.contains("Invalid path")), "{e:?}");
    // validation_test.go:1578
    assert_eq!(
        key("example.org/Foo")
            .iter()
            .filter(|m| m.contains("must be lowercase"))
            .count(),
        1
    );
}

// The expressions are compiled once at construction into immutable programs, so
// concurrent authentications through one authenticator evaluate in parallel
// (oidc.go keeps compiled `cel.Program`s; there is no global evaluation lock).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_authentications_share_the_compiled_programs() {
    let (a, kid) = setup(
        "  claimValidationRules:\n  - {expression: \"claims.hd == 'example.com'\", message: wrong hd}\n  claimMappings:\n    username: {expression: \"'u-' + claims.n\"}\n    groups: {expression: 'claims.roles'}\n  userValidationRules:\n  - {expression: \"!user.username.startsWith('system:')\", message: reserved name}\n",
    );
    let a = Arc::new(a);
    let mut tasks = Vec::new();
    for i in 0..64 {
        let a = a.clone();
        let t = token(
            &kid,
            json!({"hd": "example.com", "n": format!("{i}"), "roles": [format!("g{i}")]}),
        );
        tasks.push(tokio::spawn(async move {
            let u = a.authenticate_token(&t).await.unwrap().unwrap().user;
            (i, u)
        }));
    }
    for t in tasks {
        let (i, u) = t.await.unwrap();
        assert_eq!(u.username, format!("u-{i}"));
        assert_eq!(u.groups, vec![format!("g{i}")]);
    }
}
