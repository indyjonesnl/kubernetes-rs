//! `spec.versions[].deprecationWarning`: `validateDeprecationWarning`
//! (staging/src/k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/
//! validation/validation.go:322-350), with the cases of
//! `Test_validateDeprecationWarning`.

use kubernetes_rs_resources::crd::CustomResourceDefinitionSpec;
use kubernetes_rs_validation::crd::validate_custom_resource_definition_spec;
use kubernetes_rs_validation::field::Path;
use serde_json::{json, Value};

/// The `deprecationWarning` error details for one version.
fn details(deprecated: bool, warning: Option<&str>) -> Vec<String> {
    let mut version = json!({
        "name": "v1",
        "served": true,
        "storage": true,
        "deprecated": deprecated,
        "schema": {"openAPIV3Schema": {"type": "object"}},
    });
    if let Some(warning) = warning {
        version["deprecationWarning"] = Value::from(warning);
    }
    let spec: CustomResourceDefinitionSpec = serde_json::from_value(json!({
        "group": "example.com",
        "names": {"plural": "things", "singular": "thing", "kind": "Thing", "listKind": "ThingList"},
        "scope": "Namespaced",
        "versions": [version],
    }))
    .unwrap();
    validate_custom_resource_definition_spec(&spec, &Path::new("spec"))
        .iter()
        .filter(|e| e.field == "spec.versions[0].deprecationWarning")
        .map(|e| e.detail.clone())
        .collect()
}

#[test]
fn deprecation_warning_follows_upstream() {
    const ONLY_DEPRECATED: &str = "can only be set for deprecated versions";
    let long = "x".repeat(256);
    let too_long = "x".repeat(257);
    let nonprintable =
        "must only contain printable UTF-8 characters; non-printable character found at index 12";
    let cases: [(bool, Option<&str>, &[&str]); 10] = [
        (false, None, &[]),
        (false, Some(""), &[ONLY_DEPRECATED]),
        (false, Some("foo"), &[ONLY_DEPRECATED]),
        (true, Some("Iñtërnâtiônàlizætiøn,💝🐹🌇⛔"), &[]),
        (true, Some(&long), &[]),
        (true, Some(&too_long), &["must be <= 256 characters long"]),
        (true, Some(""), &["must not be an empty string"]),
        (true, Some("Test message\nfoo"), &[nonprintable]),
        (true, Some("Test message\u{8}"), &[nonprintable]),
        (true, Some("Test message\u{0}"), &[nonprintable]),
    ];
    for (deprecated, warning, want) in cases {
        assert_eq!(
            details(deprecated, warning),
            want,
            "deprecated={deprecated} warning={warning:?}"
        );
    }
}
