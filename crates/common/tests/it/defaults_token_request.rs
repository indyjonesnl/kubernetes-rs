//! `SetDefaults_TokenRequestSpec` (pkg/apis/authentication/v1/defaults.go:28).

use kubernetes_rs_common::defaults::default_token_request_spec;
use kubernetes_rs_common::resources::authentication::TokenRequestSpec;

#[test]
fn token_request_expiration_defaults_to_one_hour() {
    let mut spec: TokenRequestSpec = serde_json::from_value(serde_json::json!({
        "audiences": ["a"]
    }))
    .unwrap();
    assert_eq!(spec.expiration_seconds, None);
    default_token_request_spec(&mut spec);
    assert_eq!(spec.expiration_seconds, Some(3600));

    spec.expiration_seconds = Some(900);
    default_token_request_spec(&mut spec);
    assert_eq!(spec.expiration_seconds, Some(900));
}
