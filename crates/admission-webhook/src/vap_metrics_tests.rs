//! What `validating/dispatcher.go:Dispatch` observes (:226-279), read back
//! from the process registry like `metrics_test.go` `TestNoUtils`.

use crate::AdmissionWebhookManager;
use kubernetes_rs_common::admission::{GroupVersionKind, Operation};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::Arc;

/// Evaluate one policy named `policy` with one binding `b`.
async fn run(policy: &str, spec: Value, actions: Value) {
    let storage = Arc::new(MemoryStorage::new());
    let mut spec = spec;
    spec["matchConstraints"] = json!({});
    storage
        .create::<Value>(
            &format!("/registry/validatingadmissionpolicies/{policy}"),
            &json!({"metadata": {"name": policy}, "spec": spec}),
        )
        .await
        .unwrap();
    storage
        .create::<Value>(
            "/registry/validatingadmissionpolicybindings/b",
            &json!({"metadata": {"name": "b"},
                    "spec": {"policyName": policy, "validationActions": actions}}),
        )
        .await
        .unwrap();
    let gvk = GroupVersionKind {
        group: "apps".into(),
        version: "v1".into(),
        kind: "Deployment".into(),
    };
    let obj = json!({"metadata": {"name": "d", "namespace": "ns1"}, "spec": {"replicas": 7}});
    let _ = AdmissionWebhookManager::new(storage)
        .run_validating_admission_policies_ext(
            &Operation::Create,
            &gvk,
            Some(&obj),
            None,
            Some("deployments"),
            Some("ns1"),
        )
        .await;
}

/// `(error_type, enforcement_action, check_total, duration sample count)`
/// of every series of `policy`, sorted.
fn series(policy: &str) -> Vec<(String, String, u64, u64)> {
    let families = prometheus::default_registry().gather();
    let labels = |m: &prometheus::proto::Metric, name: &str| {
        m.get_label()
            .iter()
            .find(|l| l.name() == name)
            .map(|l| l.value().to_string())
            .unwrap_or_default()
    };
    let family = |name: &str| {
        families
            .iter()
            .filter(|f| f.name() == name)
            .flat_map(|f| f.get_metric())
            .filter(|m| labels(m, "policy") == policy)
            .collect::<Vec<_>>()
    };
    let latency = family("apiserver_validating_admission_policy_check_duration_seconds");
    let mut out: Vec<_> = family("apiserver_validating_admission_policy_check_total")
        .into_iter()
        .map(|m| {
            assert_eq!(labels(m, "policy_binding"), "b");
            let key = |m| (labels(m, "error_type"), labels(m, "enforcement_action"));
            let (error_type, action) = key(m);
            let samples = latency
                .iter()
                .find(|h| key(h) == key(m))
                .map(|h| h.get_histogram().get_sample_count())
                .unwrap_or(0);
            (error_type, action, m.get_counter().value() as u64, samples)
        })
        .collect();
    out.sort();
    out
}

fn one(error_type: &str, action: &str) -> (String, String, u64, u64) {
    (error_type.to_string(), action.to_string(), 1, 1)
}

fn validation(expression: &str) -> Value {
    json!({"validations": [{"expression": expression}]})
}

#[tokio::test]
async fn each_validation_action_of_a_failure_is_observed() {
    run("m-deny", validation("false"), json!(["Deny"])).await;
    assert_eq!(series("m-deny"), [one("invalid_error", "deny")]);

    run("m-warn", validation("false"), json!(["Warn", "Audit"])).await;
    assert_eq!(
        series("m-warn"),
        [one("invalid_error", "audit"), one("invalid_error", "warn")]
    );
}

/// `ActionAdmit` is observed only when the evaluation errored.
#[tokio::test]
async fn only_an_ignored_error_is_observed_as_allow() {
    run("m-pass", validation("true"), json!(["Deny"])).await;
    assert_eq!(series("m-pass"), []);

    let mut spec = validation("object.spec.missing == 1");
    spec["failurePolicy"] = json!("Ignore");
    run("m-ignore", spec, json!(["Deny"])).await;
    assert_eq!(series("m-ignore"), [one("invalid_error", "allow")]);

    let spec = json!({
        "failurePolicy": "Ignore",
        "matchConditions": [{"name": "c", "expression": "object.spec.missing == 1"}],
        "validations": [{"expression": "true"}],
    });
    run("m-match", spec, json!(["Deny"])).await;
    assert_eq!(series("m-match"), [one("invalid_error", "allow")]);
}

/// An audit annotation error is a rejection whatever the binding says (:265-279).
#[tokio::test]
async fn audit_annotation_error_is_a_rejection() {
    let spec =
        json!({"auditAnnotations": [{"key": "k", "valueExpression": "object.spec.missing"}]});
    run("m-annotation", spec, json!(["Warn"])).await;
    assert_eq!(series("m-annotation"), [one("invalid_error", "deny")]);
}
