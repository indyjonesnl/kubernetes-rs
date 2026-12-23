//! `validationActions`, `reason` and audit annotations of the
//! ValidatingAdmissionPolicy dispatcher. Upstream:
//! `policy/validating/dispatcher.go:Dispatch` and `admission_test.go`.

use crate::side_effects::{self, SideEffects};
use crate::AdmissionWebhookManager;
use kubernetes_rs_common::admission::{GroupVersionKind, Operation};
use kubernetes_rs_common::Error;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::Arc;

async fn manager(
    spec: Value,
    bindings: &[(&str, Value)],
) -> AdmissionWebhookManager<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let mut spec = spec;
    spec["matchConstraints"] = json!({});
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicies/p",
            &json!({"metadata": {"name": "p"}, "spec": spec}),
        )
        .await
        .unwrap();
    for (name, actions) in bindings {
        storage
            .create::<Value>(
                &format!("/registry/validatingadmissionpolicybindings/{name}"),
                &json!({"metadata": {"name": name},
                        "spec": {"policyName": "p", "validationActions": actions}}),
            )
            .await
            .unwrap();
    }
    AdmissionWebhookManager::new(storage)
}

async fn run(
    m: &AdmissionWebhookManager<MemoryStorage>,
) -> (kubernetes_rs_common::Result<()>, SideEffects) {
    let gvk = GroupVersionKind {
        group: "apps".into(),
        version: "v1".into(),
        kind: "Deployment".into(),
    };
    let obj = json!({"metadata": {"name": "d", "namespace": "ns1"}, "spec": {"replicas": 7}});
    side_effects::collect(m.run_validating_admission_policies_ext(
        &Operation::Create,
        &gvk,
        Some(&obj),
        None,
        Some("deployments"),
        Some("ns1"),
    ))
    .await
}

fn status(r: kubernetes_rs_common::Result<()>) -> kubernetes_rs_common::types::Status {
    match r.unwrap_err() {
        Error::Status(s) => *s,
        other => panic!("not a Status error: {other}"),
    }
}

fn small() -> Value {
    json!({"validations": [{"expression": "object.spec.replicas <= 5"}]})
}

const MSG: &str = "failed expression: object.spec.replicas <= 5";

#[tokio::test]
async fn deny_is_a_forbidden_status_with_the_binding_name() {
    let m = manager(small(), &[("b", json!(["Deny"]))]).await;
    let (r, fx) = run(&m).await;
    let s = status(r);
    let denied = format!("ValidatingAdmissionPolicy 'p' with binding 'b' denied request: {MSG}");
    assert_eq!(
        s.message.as_deref(),
        Some(&*format!("deployments.apps \"d\" is forbidden: {denied}"))
    );
    assert_eq!(s.reason.as_deref(), Some("Invalid"));
    assert_eq!(s.code, Some(422));
    let details = s.details.unwrap();
    assert_eq!(details.name.as_deref(), Some("d"));
    assert_eq!(details.group.as_deref(), Some("apps"));
    assert_eq!(details.kind.as_deref(), Some("deployments"));
    assert_eq!(
        details.causes.unwrap()[0].message.as_deref(),
        Some(&*denied)
    );
    assert!(fx.warnings.is_empty() && fx.audit_annotations.is_empty());
}

#[tokio::test]
async fn reason_selects_the_status_code() {
    for (reason, code) in [
        ("Forbidden", 403),
        ("Unauthorized", 401),
        ("RequestEntityTooLarge", 413),
        ("Invalid", 422),
    ] {
        let m = manager(
            json!({"validations": [{"expression": "false", "reason": reason}]}),
            &[("b", json!(["Deny"]))],
        )
        .await;
        let s = status(run(&m).await.0);
        assert_eq!(s.reason.as_deref(), Some(reason));
        assert_eq!(s.code, Some(code));
    }
}

#[tokio::test]
async fn warn_and_audit_admit_and_report() {
    let m = manager(small(), &[("b", json!(["Warn", "Audit"]))]).await;
    let (r, fx) = run(&m).await;
    r.unwrap();
    assert_eq!(
        fx.warnings,
        [format!(
            "Validation failed for ValidatingAdmissionPolicy 'p' with binding 'b': {MSG}"
        )]
    );
    assert_eq!(
        fx.audit_annotations,
        [(
            "validation.policy.admission.k8s.io/validation_failure".to_string(),
            r#"[{"message":"failed expression: object.spec.replicas \u003c= 5","policy":"p","binding":"b","expressionIndex":0,"validationActions":["Warn","Audit"]}]"#
                .to_string()
        )]
    );
}

/// Every binding is dispatched before the denial is returned.
#[tokio::test]
async fn a_denial_does_not_hide_a_later_warning() {
    let m = manager(small(), &[("a", json!(["Deny"])), ("b", json!(["Warn"]))]).await;
    let (r, fx) = run(&m).await;
    assert_eq!(status(r).code, Some(422));
    assert_eq!(fx.warnings.len(), 1);
}

#[tokio::test]
async fn evaluation_errors_follow_validation_actions() {
    let m = manager(
        json!({"failurePolicy": "Fail", "validations": [{"expression": "object.nope == 1"}]}),
        &[("b", json!(["Warn"]))],
    )
    .await;
    let (r, fx) = run(&m).await;
    r.unwrap();
    assert_eq!(fx.warnings.len(), 1);
}

#[tokio::test]
async fn audit_annotations_are_published_per_policy() {
    let m = manager(
        json!({"auditAnnotations": [
            {"key": "replicas", "valueExpression": "' ' + string(object.spec.replicas) + ' '"},
            {"key": "none", "valueExpression": "null"}]}),
        &[("a", json!(["Deny"])), ("b", json!(["Deny"]))],
    )
    .await;
    let (r, fx) = run(&m).await;
    r.unwrap();
    assert_eq!(
        fx.audit_annotations,
        [("p/replicas".to_string(), "7".to_string())]
    );
}

#[tokio::test]
async fn audit_annotation_of_another_type_denies() {
    let m = manager(
        json!({"failurePolicy": "Ignore",
               "auditAnnotations": [{"key": "k", "valueExpression": "1"}]}),
        &[("b", json!(["Audit"]))],
    )
    .await;
    let s = status(run(&m).await.0);
    assert!(s
        .message
        .unwrap()
        .contains("valueExpression '1' resulted in unsupported return type"),);
}

/// `extractResourceName` (admission/errors.go): an object with neither name
/// nor generateName is `"Unknown"`.
#[tokio::test]
async fn a_nameless_object_is_forbidden_as_unknown() {
    let m = manager(small(), &[("b", json!(["Deny"]))]).await;
    let gvk = GroupVersionKind {
        group: "apps".into(),
        version: "v1".into(),
        kind: "Deployment".into(),
    };
    let s = status(
        m.run_validating_admission_policies_ext(
            &Operation::Create,
            &gvk,
            Some(&json!({"metadata": {}, "spec": {"replicas": 7}})),
            None,
            Some("deployments"),
            Some("ns1"),
        )
        .await,
    );
    assert!(s
        .message
        .unwrap()
        .starts_with("deployments.apps \"Unknown\" is forbidden: "));
    assert_eq!(s.details.unwrap().name.as_deref(), Some("Unknown"));
}
