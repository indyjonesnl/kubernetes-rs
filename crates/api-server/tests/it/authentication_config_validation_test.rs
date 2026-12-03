//! `ValidateAuthenticationConfiguration` (validation.go:47), cases ported from
//! `TestValidateAuthenticationConfiguration` (validation_test.go): issuer URL
//! rules, audiences, duplicate issuers, claim mapping prefixes, claim
//! validation rules and user validation rules.

use kubernetes_rs_api_server::authentication_config::{
    load_from_data, validate_authentication_configuration,
};

fn errs(yaml: &str) -> Vec<String> {
    let c = load_from_data(yaml.as_bytes()).unwrap();
    validate_authentication_configuration(&c)
}

const HEAD: &str = "apiVersion: apiserver.config.k8s.io/v1\nkind: AuthenticationConfiguration\n";

fn jwt(issuer_extra: &str, rest: &str) -> String {
    format!(
        "{HEAD}jwt:\n- issuer:\n    url: https://a.example.com\n    audiences: [aud]\n{issuer_extra}  claimMappings:\n    username: {{claim: sub, prefix: ''}}\n{rest}"
    )
}

#[test]
fn valid_config_and_zero_authenticators() {
    assert!(errs(&jwt("", "")).is_empty());
    assert!(errs(&format!("{HEAD}jwt: []\n")).is_empty());
}

#[test]
fn issuer_url_rules() {
    let bad = |url: &str| -> Vec<String> {
        errs(&format!(
            "{HEAD}jwt:\n- issuer: {{url: '{url}', audiences: [a]}}\n  claimMappings: {{username: {{claim: sub, prefix: ''}}}}\n"
        ))
    };
    assert!(bad("http://x.example.com")[0].contains("URL scheme must be https"));
    assert!(bad("https://u:p@x.example.com")[0].contains("must not contain a username or password"));
    assert!(bad("https://x.example.com?q=1")[0].contains("must not contain a query"));
    assert!(bad("https://x.example.com#f")[0].contains("must not contain a fragment"));
    let e = errs(&format!(
        "{HEAD}jwt:\n- issuer: {{audiences: [a]}}\n  claimMappings: {{username: {{claim: sub, prefix: ''}}}}\n"
    ));
    assert_eq!(e, vec!["jwt[0].issuer.url: Required value"]);
}

#[test]
fn audiences_and_duplicates() {
    let e = errs(&format!(
        "{HEAD}jwt:\n- issuer: {{url: 'https://a.example.com'}}\n  claimMappings: {{username: {{claim: sub, prefix: ''}}}}\n"
    ));
    assert_eq!(
        e,
        vec!["jwt[0].issuer.audiences: Required value: at least one jwt[0].issuer.audiences is required"]
    );
    let e = errs(&jwt("", "").replace("[aud]", "[a, a]"));
    assert!(e.iter().any(|m| m.contains("Duplicate value")), "{e:?}");
    assert!(
        e.iter()
            .any(|m| m.contains("audienceMatchPolicy must be MatchAny for multiple audiences")),
        "{e:?}"
    );
    let entry = "- issuer: {url: 'https://a.example.com', audiences: [a]}\n  claimMappings: {username: {claim: sub, prefix: ''}}\n";
    let e = errs(&format!("{HEAD}jwt:\n{entry}{entry}"));
    assert!(
        e.iter()
            .any(|m| m == "jwt[1].issuer.url: Duplicate value: \"https://a.example.com\""),
        "{e:?}"
    );
}

#[test]
fn claim_mapping_rules() {
    let e = errs(&format!(
        "{HEAD}jwt:\n- issuer: {{url: 'https://a.example.com', audiences: [a]}}\n  claimMappings: {{username: {{claim: sub}}}}\n"
    ));
    assert_eq!(
        e,
        vec!["jwt[0].claimMappings.username.prefix: Required value: prefix is required when claim is set. It can be set to an empty string to disable prefixing"]
    );
    let e = errs(&format!(
        "{HEAD}jwt:\n- issuer: {{url: 'https://a.example.com', audiences: [a]}}\n  claimMappings: {{username: {{}}}}\n"
    ));
    assert_eq!(
        e,
        vec!["jwt[0].claimMappings.username: Required value: claim or expression is required"]
    );
    let e = errs(&jwt("", "    uid: {claim: c, expression: e}\n"));
    assert!(
        e[0].contains("claim and expression can't both be set"),
        "{e:?}"
    );
}

#[test]
fn claim_validation_and_user_validation_rules() {
    let rules = "  claimValidationRules:\n  - {claim: hd, requiredValue: x}\n  - {claim: hd, requiredValue: y}\n  - {claim: z, message: m}\n  - {}\n";
    let e = errs(&jwt("", rules));
    assert!(
        e.contains(&"jwt[0].claimValidationRules[1].claim: Duplicate value: \"hd\"".to_string()),
        "{e:?}"
    );
    assert!(
        e.iter()
            .any(|m| m.contains("claimValidationRules[2].message")
                && m.contains("may not be specified when claim is set")),
        "{e:?}"
    );
    assert!(
        e.contains(
            &"jwt[0].claimValidationRules[3]: Required value: claim or expression is required"
                .to_string()
        ),
        "{e:?}"
    );

    let e = errs(&jwt(
        "",
        "  userValidationRules:\n  - expression: 'true'\n  - expression: 'true'\n  - message: m\n",
    ));
    assert!(
        e.contains(
            &"jwt[0].userValidationRules[1].expression: Duplicate value: \"true\"".to_string()
        ),
        "{e:?}"
    );
    assert!(
        e.contains(&"jwt[0].userValidationRules[2].expression: Required value".to_string()),
        "{e:?}"
    );
}

#[test]
fn anonymous_conditions_need_enabled() {
    let e = errs(&format!(
        "{HEAD}anonymous:\n  enabled: false\n  conditions:\n  - path: /livez\n"
    ));
    assert_eq!(e.len(), 1);
    assert!(
        e[0].contains("enabled should be set to true when conditions are defined"),
        "{e:?}"
    );
}
