//! The CR create/update handler must report CEL failures through the
//! oracle-checked `validate_cel_expressions` (port of
//! `schema/cel.Validator.Validate`, strategy.go:217-224, :305-312), not the
//! older per-rule evaluator. Pinned here so a regression to the old evaluator
//! is caught: the old one ignored `reason` and rendered other bad-value text.
use kubernetes_rs_apiserver_handlers_apiextensions::custom_resource::validate_custom_resource_phase;
use kubernetes_rs_apiserver_handlers_apiextensions::custom_resource::CrPhase;
use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use serde_json::json;

fn crd() -> CustomResourceDefinition {
    serde_json::from_value(json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "foos.example.com"},
        "spec": {
            "group": "example.com",
            "scope": "Namespaced",
            "names": {"plural": "foos", "singular": "foo", "kind": "Foo", "listKind": "FooList"},
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {
                    "type": "object",
                    "properties": {"spec": {
                        "type": "object",
                        "properties": {"a": {"type": "integer"}},
                        "x-kubernetes-validations": [
                            {"rule": "self.a > 5", "reason": "FieldValueForbidden"},
                            {"rule": "self.a > 7"}
                        ]
                    }}
                }}
            }]
        }
    }))
    .unwrap()
}

fn cr(a: i64) -> CustomResource {
    serde_json::from_value(json!({
        "apiVersion": "example.com/v1", "kind": "Foo",
        "metadata": {"name": "x", "namespace": "default"},
        "spec": {"a": a}
    }))
    .unwrap()
}

#[test]
fn create_reports_upstream_error_text_for_every_failed_rule() {
    let e = validate_custom_resource_phase(&crd(), "v1", &cr(1), None, CrPhase::Cel)
        .expect_err("rules fail")
        .to_string();
    // reason FieldValueForbidden => Forbidden type (no bad value); default
    // detail `failed rule: <rule>`; both failures aggregated.
    assert!(
        e.contains("spec: Forbidden: failed rule: self.a > 5"),
        "{e}"
    );
    assert!(
        e.contains("spec: Invalid value: failed rule: self.a > 7"),
        "{e}"
    );
}

#[test]
fn update_reports_the_same_text() {
    let e = validate_custom_resource_phase(&crd(), "v1", &cr(1), Some(&cr(9)), CrPhase::Cel)
        .expect_err("rules fail")
        .to_string();
    assert!(
        e.contains("spec: Forbidden: failed rule: self.a > 5"),
        "{e}"
    );
}
