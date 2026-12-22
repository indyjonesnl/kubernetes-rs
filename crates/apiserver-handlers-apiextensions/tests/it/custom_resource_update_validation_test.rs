//! UPDATE validation of a custom resource runs the same kube-openapi
//! validator as CREATE, with ratcheting: upstream
//! `customResourceStrategy.ValidateUpdate` -> `validator.ValidateUpdate` ->
//! `ValidateCustomResourceUpdate` (`apiextensions-apiserver/pkg/registry/
//! customresource/{strategy,validator}.go`,
//! `pkg/apiserver/validation/{validation,ratcheting}.go`). Before the update
//! path used the same port as create it ignored `anyOf`/`oneOf`/`allOf`/`not`
//! and reported only the first error. The exact text is compared with real Go
//! by `conformance/oracle/crdratchet`; these tests pin the handler wiring.

use kubernetes_rs_apiserver_handlers_apiextensions::custom_resource::validate_custom_resource_with_old;
use kubernetes_rs_common::resources::{CustomResource, CustomResourceDefinition};
use serde_json::{json, Value};

fn crd(spec_schema: Value) -> CustomResourceDefinition {
    serde_json::from_value(json!({
        "apiVersion": "apiextensions.k8s.io/v1",
        "kind": "CustomResourceDefinition",
        "metadata": {"name": "crontabs.stable.example.com"},
        "spec": {
            "group": "stable.example.com",
            "names": {"plural": "crontabs", "singular": "crontab", "kind": "CronTab", "listKind": "CronTabList"},
            "scope": "Namespaced",
            "versions": [{
                "name": "v1", "served": true, "storage": true,
                "schema": {"openAPIV3Schema": {
                    "type": "object",
                    "properties": {"spec": spec_schema},
                }}
            }]
        }
    }))
    .unwrap()
}

fn cr(spec: Value) -> CustomResource {
    serde_json::from_value(json!({
        "apiVersion": "stable.example.com/v1",
        "kind": "CronTab",
        "metadata": {"name": "a", "namespace": "default"},
        "spec": spec,
    }))
    .unwrap()
}

fn update(schema: Value, old: Value, new: Value) -> Result<(), String> {
    validate_custom_resource_with_old(&crd(schema), "v1", &cr(new), Some(&cr(old)))
        .map_err(|e| e.to_string())
}

#[test]
fn update_enforces_any_of_like_create() {
    let schema = json!({
        "type": "object",
        "properties": {"a": {"anyOf": [
            {"type": "integer", "minimum": 10},
            {"type": "string", "minLength": 3}
        ]}}
    });
    let err = update(schema, json!({"a": 11}), json!({"a": 3})).unwrap_err();
    assert!(
        err.contains("must validate at least one schema (anyOf)"),
        "{err}"
    );
}

#[test]
fn update_reports_every_error_not_only_the_first() {
    let schema = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string", "minLength": 3},
            "n": {"type": "integer", "maximum": 5}
        }
    });
    let err = update(
        schema,
        json!({"name": "abc", "n": 1}),
        json!({"name": "a", "n": 9}),
    )
    .unwrap_err();
    assert!(err.contains("spec.name"), "{err}");
    assert!(err.contains("spec.n"), "{err}");
}

#[test]
fn update_ratchets_an_unchanged_invalid_sibling() {
    let schema = json!({
        "type": "object",
        "properties": {
            "name": {"type": "string", "minLength": 3},
            "n": {"type": "integer", "maximum": 5}
        }
    });
    // `name` was already invalid and is unchanged; only `n` changes (validly).
    update(
        schema.clone(),
        json!({"name": "a", "n": 1}),
        json!({"name": "a", "n": 2}),
    )
    .unwrap();
    // The changed field is still validated.
    let err = update(
        schema,
        json!({"name": "a", "n": 1}),
        json!({"name": "a", "n": 9}),
    )
    .unwrap_err();
    assert!(err.contains("spec.n"), "{err}");
    assert!(!err.contains("spec.name"), "{err}");
}

#[test]
fn update_does_not_correlate_properties_outside_the_schema() {
    // Key() cannot correlate `u` (no schema for it), so the object is never
    // equal to its old value and its own (object-level) error is reported
    // even though only `u` changed; the unchanged property `a` still
    // ratchets (its own errors are dropped).
    let schema = json!({
        "type": "object",
        "maxProperties": 1,
        "properties": {"a": {"type": "string", "minLength": 3}}
    });
    let err = update(
        schema.clone(),
        json!({"a": "ab", "u": 1}),
        json!({"a": "ab", "u": 2}),
    )
    .unwrap_err();
    assert!(err.contains("Too many"), "{err}");
    assert!(!err.contains("spec.a"), "{err}");
    // With nothing outside the schema, the object correlates fully and is equal.
    update(schema, json!({"a": "ab"}), json!({"a": "ab"})).unwrap();
}
