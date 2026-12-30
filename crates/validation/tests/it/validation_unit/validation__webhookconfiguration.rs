//! Unit tests moved from `src/validation/webhookconfiguration.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_common::resources::admission_webhook::{
        FailurePolicy, LabelSelector as WebhookLabelSelector, MatchCondition, MatchPolicy,
        MutatingWebhook, MutatingWebhookConfiguration, ReinvocationPolicy, RuleWithOperations,
        SideEffectClass, ValidatingWebhook, ValidatingWebhookConfiguration,
    };
    pub use kubernetes_rs_common::resources::WebhookClientConfig;
    pub use kubernetes_rs_validation::field::{Error, ErrorList, Path};
    pub use kubernetes_rs_validation::metav1::{
        is_dns1035_label, is_dns1123_subdomain, validate_label_selector,
        LabelSelectorValidationOptions,
    };
    pub use kubernetes_rs_validation::validating_admission_policy::validate_match_conditions;
    pub use kubernetes_rs_validation::validating_admission_policy::PreexistingExpressions;
    pub use std::collections::HashSet;
}

mod deep_validation_tests {
    use super::__parent::*;
    use kubernetes_rs_validation::webhookconfiguration::*;

    fn p() -> Path {
        Path::new("clientConfig")
    }

    #[test]
    fn valid_https_url_passes() {
        assert!(validate_webhook_url("https://example.com/hook", &p().child("url")).is_empty());
    }

    #[test]
    fn http_scheme_rejected() {
        let errs = validate_webhook_url("http://example.com", &p().child("url"));
        assert!(errs.iter().any(|e| e.detail.contains("https")), "{errs:?}");
    }

    #[test]
    fn url_with_query_and_fragment_rejected() {
        let errs = validate_webhook_url("https://example.com/h?a=1#frag", &p().child("url"));
        assert!(errs.iter().any(|e| e.detail.contains("query")), "{errs:?}");
        assert!(
            errs.iter().any(|e| e.detail.contains("fragment")),
            "{errs:?}"
        );
    }

    #[test]
    fn service_requires_name_and_namespace() {
        let errs = validate_webhook_service("", "", None, None, &p().child("service"));
        assert!(errs.iter().any(|e| e.field.ends_with("name")), "{errs:?}");
        assert!(
            errs.iter().any(|e| e.field.ends_with("namespace")),
            "{errs:?}"
        );
    }

    #[test]
    fn service_port_out_of_range_rejected() {
        let errs = validate_webhook_service("svc", "ns", None, Some(0), &p().child("service"));
        assert!(
            errs.iter().any(|e| e.detail.contains("port is not valid")),
            "{errs:?}"
        );
        assert!(
            validate_webhook_service("svc", "ns", None, Some(443), &p().child("service"))
                .is_empty()
        );
    }

    #[test]
    fn service_path_empty_segment_rejected() {
        let errs =
            validate_webhook_service("svc", "ns", Some("/a//b"), None, &p().child("service"));
        assert!(
            errs.iter().any(|e| e.detail.contains("may not be empty")),
            "{errs:?}"
        );
        assert!(validate_webhook_service(
            "svc",
            "ns",
            Some("/mutate"),
            None,
            &p().child("service")
        )
        .is_empty());
    }

    #[test]
    fn admission_review_version_must_be_dns1035() {
        // Leading digit is valid DNS1123 but not DNS1035.
        let errs = validate_admission_review_versions(
            &["1v".to_string(), "v1".to_string()],
            &Path::new("admissionReviewVersions"),
        );
        assert!(
            errs.iter().any(|e| e.detail.contains("DNS-1035")),
            "{errs:?}"
        );
    }
}

mod match_condition_update_tests {
    use super::__parent::*;
    use kubernetes_rs_validation::webhookconfiguration::*;
    use serde_json::json;

    fn config(conditions: serde_json::Value) -> ValidatingWebhookConfiguration {
        serde_json::from_value(json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingWebhookConfiguration",
            "metadata": { "name": "hook.example.com" },
            "webhooks": [{
                "name": "hook.example.com",
                "clientConfig": { "url": "https://example.com/hook" },
                "sideEffects": "None",
                "admissionReviewVersions": ["v1"],
                "matchConditions": conditions,
            }],
        }))
        .expect("fixture decodes")
    }

    /// The create path always validates: a duplicate name is an error.
    #[test]
    fn a_create_validates_match_conditions() {
        let bad = config(json!([
            { "name": "same", "expression": "true" },
            { "name": "same", "expression": "false" }
        ]));
        let errs = validate_validating_webhook_configuration(&bad);
        assert!(
            errs.iter()
                .any(|e| e.field == "webhooks[0].matchConditions[1].name"),
            "{errs:?}"
        );
    }

    /// Upstream `ignoreValidatingWebhookMatchConditions` (`validation.go:605`):
    /// an unchanged list is left alone, so an object stored before the rule
    /// existed stays updatable.
    #[test]
    fn an_update_that_keeps_the_list_is_spared() {
        let bad = config(json!([
            { "name": "same", "expression": "true" },
            { "name": "same", "expression": "false" }
        ]));
        let errs = validate_validating_webhook_configuration_update(&bad, &bad);
        assert!(errs.is_empty(), "{errs:?}");
    }

    /// Changing any entry re-validates the whole list.
    #[test]
    fn an_update_that_changes_the_list_is_validated() {
        let old = config(json!([
            { "name": "same", "expression": "true" },
            { "name": "same", "expression": "false" }
        ]));
        let new = config(json!([
            { "name": "same", "expression": "true" },
            { "name": "same", "expression": "changed" }
        ]));
        let errs = validate_validating_webhook_configuration_update(&new, &old);
        assert!(
            errs.iter()
                .any(|e| e.field == "webhooks[0].matchConditions[1].name"),
            "{errs:?}"
        );
    }

    /// A list that grows is a change even when every kept entry matches.
    #[test]
    fn a_longer_list_is_validated() {
        let old = config(json!([{ "name": "one", "expression": "true" }]));
        let new = config(json!([
            { "name": "one", "expression": "true" },
            { "name": "one", "expression": "false" }
        ]));
        let errs = validate_validating_webhook_configuration_update(&new, &old);
        assert!(
            errs.iter()
                .any(|e| e.field == "webhooks[0].matchConditions[1].name"),
            "{errs:?}"
        );
    }
}

/// The `rules[].resources` cases of upstream
/// `pkg/apis/admissionregistration/validation/validation_test.go`
/// (`TestValidateValidatingWebhookConfiguration`).
mod rule_resources_tests {
    use kubernetes_rs_validation::field::Path;
    use kubernetes_rs_validation::webhookconfiguration::validate_rule_parts;

    fn errors(resources: &[&str]) -> Vec<String> {
        let strings = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        validate_rule_parts(
            &strings(&["CREATE"]),
            &strings(&["a"]),
            &strings(&["a"]),
            &strings(resources),
            None,
            &Path::new("webhooks").index(0).child("rules").index(0),
        )
        .iter()
        .map(ToString::to_string)
        .collect()
    }

    const FIELD: &str = "webhooks[0].rules[0].resources";

    #[test]
    fn accepted_combinations() {
        for resources in [
            &["a/*", "a"][..],
            &["*/a", "a"],
            &["*", "a/b"],
            &["*", "*/a", "x/*"],
            &["a/b", "a/c"],
        ] {
            assert_eq!(errors(resources), Vec::<String>::new(), "{resources:?}");
        }
    }

    #[test]
    fn single_wildcard_cannot_mix_with_resources_without_subresources() {
        assert_eq!(
            errors(&["*", "a"]),
            [format!(
                r#"{FIELD}: Invalid value: ["*","a"]: if '*' is present, must not specify other resources without subresources"#
            )]
        );
    }

    #[test]
    fn wildcard_subresource_cannot_mix_with_its_own_subresource() {
        assert_eq!(
            errors(&["a/*", "a/x"]),
            [format!(
                r#"{FIELD}[1]: Invalid value: "a/x": if 'a/*' is present, must not specify a/x"#
            )]
        );
    }

    #[test]
    fn wildcard_resource_cannot_mix_with_its_own_resource() {
        assert_eq!(
            errors(&["*/a", "x/a"]),
            [format!(
                r#"{FIELD}[1]: Invalid value: "x/a": if '*/a' is present, must not specify x/a"#
            )]
        );
    }

    #[test]
    fn double_wildcard_cannot_mix_with_other_resources() {
        assert_eq!(
            errors(&["*/*", "a"]),
            [format!(
                r#"{FIELD}: Invalid value: ["*/*","a"]: if '*/*' is present, must not specify other resources"#
            )]
        );
    }

    #[test]
    fn empty_resource_is_required() {
        assert_eq!(errors(&[""]), [format!("{FIELD}[0]: Required value")]);
    }
}
