//! `ValidateAuthenticationConfiguration` (validation.go:47), cases ported from
//! `TestValidateAuthenticationConfiguration` (validation_test.go): issuer URL
//! rules, audiences, duplicate issuers, claim mapping prefixes, claim
//! validation rules and user validation rules.

use kubernetes_rs_apiserver_plumbing::authentication_config::load_from_data;
use kubernetes_rs_apiserver_plumbing::authentication_config::validate_authentication_configuration;

fn errs(yaml: &str) -> Vec<String> {
    let c = load_from_data(yaml.as_bytes()).unwrap();
    validate_authentication_configuration(&c, &[])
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

const TEST_CA: &str = "      -----BEGIN CERTIFICATE-----\n      MIIBbzCCARWgAwIBAgIUTlHSKUbCP2fMqzy+QN0xDWSWI6owCgYIKoZIzj0EAwIw\n      DDEKMAgGA1UEAwwBdDAgFw0yNjEyMDkwOTA5NDJaGA8yMTI2MTExNTA5MDk0Mlow\n      DDEKMAgGA1UEAwwBdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABIG6PtWvRSWX\n      hsK4BKhLnFYtjgGO66jHb5i8D2MsRmyG83W9ZF56IM3JBaTZQCJGXNw7wvIGbn98\n      rDmll9k/2OWjUzBRMB0GA1UdDgQWBBT+fV77YIU5sToKRkqi74vu9fYCazAfBgNV\n      HSMEGDAWgBT+fV77YIU5sToKRkqi74vu9fYCazAPBgNVHRMBAf8EBTADAQH/MAoG\n      CCqGSM49BAMCA0gAMEUCIFzK6sLAqTbilcQ+pj8ugAZnNmNnTXIeuySy2Nb4Rcan\n      AiEApTBPi6m/zFOri6hYGHLepgDJcApWVyq4mHbKfhUhyTg=\n      -----END CERTIFICATE-----";

fn errs_with(yaml: &str, disallowed: &[&str]) -> Vec<String> {
    let c = load_from_data(yaml.as_bytes()).unwrap();
    let d: Vec<String> = disallowed.iter().map(|s| s.to_string()).collect();
    validate_authentication_configuration(&c, &d)
}

/// `validateURL`: an issuer equal to a `serviceAccountIssuers` entry is rejected
/// (validation.go:158-163); the list is sorted in the message.
#[test]
fn issuer_must_not_overlap_service_account_issuers() {
    let y = jwt("", "");
    let e = errs_with(&y, &["https://z.example.com", "https://a.example.com"]);
    assert_eq!(
        e,
        vec![
            r#"jwt[0].issuer.url: Invalid value: "https://a.example.com": URL must not overlap with disallowed issuers: [https://a.example.com https://z.example.com]"#
        ]
    );
    assert!(errs_with(&y, &["https://other.example.com"]).is_empty());
    assert!(errs_with(&y, &[]).is_empty());
    // The discovery URL is not an issuer and is checked against no set.
    let y = jwt("    discoveryURL: https://d.example.com/.well-known\n", "");
    assert!(errs_with(&y, &["https://d.example.com/.well-known"]).is_empty());
}

/// `validateURL` reports `url.Parse` errors instead of accepting them.
#[test]
fn issuer_url_parse_errors_are_reported() {
    let bad = |url: &str| -> Vec<String> {
        errs(&format!(
            "{HEAD}jwt:\n- issuer: {{url: '{url}', audiences: [a]}}\n  claimMappings: {{username: {{claim: sub, prefix: ''}}}}\n"
        ))
    };
    let e = bad("https://exa%zzmple.com");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("invalid URL escape"), "{e:?}");
    let e = bad("https://[::1");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("missing ']' in host"), "{e:?}");
    let e = bad("https://x.example.com/%zz");
    assert!(e[0].contains("invalid URL escape"), "{e:?}");
    // An empty userinfo is still `u.User != nil`.
    let e = bad("https://@x.example.com");
    assert!(e[0].contains("username or password"), "{e:?}");
    // A scheme-less value parses; only the scheme rule fires.
    let e = bad("x.example.com");
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].contains("URL scheme must be https"), "{e:?}");
}

/// `validateCertificateAuthority` (validation.go:220-232).
#[test]
fn certificate_authority_is_parsed() {
    let ca = |pem: &str| -> Vec<String> {
        errs(&jwt(&format!("    certificateAuthority: |\n{pem}\n"), ""))
    };
    assert!(ca(TEST_CA).is_empty(), "{:?}", ca(TEST_CA));
    let want = |e: Vec<String>, msg: &str| {
        assert_eq!(
            e,
            vec![format!(
                "jwt[0].issuer.certificateAuthority: Invalid value: \"<omitted>\": {msg}"
            )]
        )
    };
    let none = "data does not contain any valid RSA or ECDSA certificates";
    want(ca("      not a pem"), none);
    // A malformed block is skipped by `pem.Decode`, leaving no certificate.
    want(
        ca("      -----BEGIN CERTIFICATE-----\n      %%%%\n      -----END CERTIFICATE-----"),
        none,
    );
    // A non-CERTIFICATE block is ignored.
    want(
        ca("      -----BEGIN PRIVATE KEY-----\n      AAAA\n      -----END PRIVATE KEY-----"),
        none,
    );
    // A CERTIFICATE block that is not an X.509 certificate fails to parse.
    want(
        ca("      -----BEGIN CERTIFICATE-----\n      AAAA\n      -----END CERTIFICATE-----"),
        "x509: malformed certificate",
    );
    // A valid certificate followed by junk is accepted.
    assert!(ca(&format!("{TEST_CA}\n      junk")).is_empty());
}
