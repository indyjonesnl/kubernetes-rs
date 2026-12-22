//! Tests for ReplicationController field validation.
//!
//! Mirrors upstream `ValidateReplicationControllerSpec`
//! (`pkg/apis/core/validation/validation.go`, release-1.35). Runs after
//! defaulting, so a valid fixture carries an explicit selector.

use kubernetes_rs_common::resources::workloads::ReplicationController;
use kubernetes_rs_validation::field::{Error, ErrorType};
use kubernetes_rs_validation::replicationcontroller::validate_replication_controller;
use serde_json::json;

fn rc(spec: serde_json::Value) -> ReplicationController {
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "ReplicationController",
        "metadata": {"name": "rc", "namespace": "default"},
        "spec": spec
    }))
    .unwrap()
}

fn has(errs: &[Error], field: &str, ty: ErrorType) -> bool {
    errs.iter().any(|e| e.field == field && e.error_type == ty)
}

#[test]
fn valid_rc_passes() {
    let errs = validate_replication_controller(&rc(json!({
        "replicas": 3,
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": [{"name": "c", "image": "nginx", "imagePullPolicy": "IfNotPresent", "terminationMessagePolicy": "File"}]}}
    })));
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

#[test]
fn negative_replicas_rejected() {
    let errs = validate_replication_controller(&rc(json!({
        "replicas": -1,
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": []}}
    })));
    assert!(
        has(&errs, "spec.replicas", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

#[test]
fn empty_selector_required() {
    let errs = validate_replication_controller(&rc(json!({
        "selector": {},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": []}}
    })));
    assert!(
        has(&errs, "spec.selector", ErrorType::Required),
        "got: {errs:?}"
    );
}

#[test]
fn template_labels_must_match_selector() {
    let errs = validate_replication_controller(&rc(json!({
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {"app": "other"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": []}}
    })));
    assert!(
        errs.iter().any(|e| e.field.starts_with("spec.template")),
        "got: {errs:?}"
    );
}

#[test]
fn negative_min_ready_seconds_rejected() {
    let errs = validate_replication_controller(&rc(json!({
        "selector": {"app": "web"},
        "minReadySeconds": -5,
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": []}}
    })));
    assert!(
        has(&errs, "spec.minReadySeconds", ErrorType::Invalid),
        "got: {errs:?}"
    );
}

#[test]
fn absent_replicas_required() {
    // Upstream `ValidateReplicationControllerSpec` (validation.go:7056-7057):
    // `replicas == nil` -> Required.
    let errs = validate_replication_controller(&rc(json!({
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": []}}
    })));
    assert!(
        has(&errs, "spec.replicas", ErrorType::Required),
        "got: {errs:?}"
    );
}

#[test]
fn non_always_restart_policy_not_supported() {
    // Upstream `ValidatePodTemplateSpecForRC` (validation.go:7041-7042).
    let errs = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {
            "metadata": {"labels": {"app": "web"}},
            "spec": {"terminationGracePeriodSeconds": 30, "containers": [], "restartPolicy": "Never"}
        }
    })));
    assert!(
        has(
            &errs,
            "spec.template.spec.restartPolicy",
            ErrorType::NotSupported
        ),
        "got: {errs:?}"
    );
}

#[test]
fn always_restart_policy_ok() {
    let errs = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {
            "metadata": {"labels": {"app": "web"}},
            "spec": {"terminationGracePeriodSeconds": 30, "containers": [{"name": "c", "image": "nginx", "imagePullPolicy": "IfNotPresent", "terminationMessagePolicy": "File"}], "restartPolicy": "Always"}
        }
    })));
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

#[test]
fn active_deadline_seconds_forbidden() {
    // Upstream `ValidatePodTemplateSpecForRC` (validation.go:7044-7046).
    let errs = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {
            "metadata": {"labels": {"app": "web"}},
            "spec": {"terminationGracePeriodSeconds": 30, "containers": [], "activeDeadlineSeconds": 30}
        }
    })));
    assert!(
        has(
            &errs,
            "spec.template.spec.activeDeadlineSeconds",
            ErrorType::Forbidden
        ),
        "got: {errs:?}"
    );
}

fn rendered(errs: &[Error]) -> Vec<String> {
    errs.iter().map(|e| e.to_string()).collect()
}

/// `ValidatePodTemplateSpecForRC` (validation.go:7030-7031): `Template` is a
/// pointer, and a missing one is `Required value` with nothing else checked.
#[test]
fn missing_template_is_required_and_nothing_else_is_checked() {
    let errs = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"}
    })));
    assert_eq!(rendered(&errs), vec!["spec.template: Required value"]);
}

/// The spec is validated minReadySeconds, selector, replicas, template
/// (validation.go:7056-7063); an empty selector and a missing template both
/// report, in that order.
#[test]
fn errors_come_in_upstream_order() {
    let errs = validate_replication_controller(&rc(json!({
        "replicas": -1,
        "minReadySeconds": -2,
        "selector": {}
    })));
    assert_eq!(
        rendered(&errs),
        vec![
            "spec.minReadySeconds: Invalid value: -2: must be greater than or equal to 0",
            "spec.selector: Required value",
            "spec.replicas: Invalid value: -1: must be greater than or equal to 0",
            "spec.template: Required value",
        ]
    );
}

/// `field.Invalid(..., template.Labels, ...)` (validation.go:7038): a nil Go map
/// marshals as `null`, an empty one as `{}`.
#[test]
fn selector_mismatch_renders_nil_labels_as_null_and_empty_as_object() {
    let nil_labels = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {"spec": {"terminationGracePeriodSeconds": 30, "containers": [{"name": "c", "image": "nginx", "imagePullPolicy": "IfNotPresent", "terminationMessagePolicy": "File"}]}}
    })));
    assert_eq!(
        rendered(&nil_labels),
        vec!["spec.template.metadata.labels: Invalid value: null: `selector` does not match template `labels`"]
    );
    let empty_labels = validate_replication_controller(&rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": [{"name": "c", "image": "nginx", "imagePullPolicy": "IfNotPresent", "terminationMessagePolicy": "File"}]}}
    })));
    assert_eq!(
        rendered(&empty_labels),
        vec!["spec.template.metadata.labels: Invalid value: {}: `selector` does not match template `labels`"]
    );
}

/// `ValidateReplicationController` goes through `ValidateObjectMetaWithOpts`
/// (validation.go:6975), which validates the generated name, not
/// `generateName` (apimachinery objectmeta.go:221-231).
#[test]
fn generate_name_is_not_validated() {
    let mut obj = rc(json!({
        "replicas": 1,
        "selector": {"app": "web"},
        "template": {"metadata": {"labels": {"app": "web"}}, "spec": {"terminationGracePeriodSeconds": 30, "containers": [{"name": "c", "image": "nginx", "imagePullPolicy": "IfNotPresent", "terminationMessagePolicy": "File"}]}}
    }));
    obj.metadata.generate_name = Some("Bad_".to_string());
    let errs = validate_replication_controller(&obj);
    assert!(errs.is_empty(), "unexpected errors: {errs:?}");
}

/// `validate.LongName` (apimachinery validate/strfmt.go:68-77) rejects the
/// name with the `format=k8s-long-name` origin.
#[test]
fn bad_name_is_rejected_as_a_long_name() {
    let mut obj = rc(json!({"selector": {"app": "web"}}));
    obj.metadata.name = "Bad_".to_string();
    let errs = validate_replication_controller(&obj);
    assert!(
        errs.iter()
            .any(|e| e.field == "metadata.name" && e.origin == "format=k8s-long-name"),
        "got: {errs:?}"
    );
}
