//! What `admission.go` records (:329-528), read back from the process
//! registry. Upstream: `metrics/metrics_test.go`.

use kubernetes_rs_apiserver_admission::{PodSecurityAdmission, PodSecurityExemptions};
use kubernetes_rs_common::resources::{Namespace, Pod};
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::Storage;
use serde_json::{json, Value};
use std::sync::Arc;

async fn storage(labels: Value) -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let ns: Namespace = serde_json::from_value(json!({"apiVersion": "v1", "kind": "Namespace",
               "metadata": {"name": "ns", "labels": labels}}))
    .unwrap();
    storage
        .create("/registry/namespaces/ns", &ns)
        .await
        .unwrap();
    storage
}

fn privileged_pod() -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "ns"},
        "spec": {"containers": [{"name": "c", "image": "i",
                 "securityContext": {"privileged": true}}]}
    }))
    .unwrap()
}

/// The non-zero series of `name` labelled `subresource`, as
/// `label=value,...` in label-name order. The registry is process-wide, so
/// each test reads only its own `subresource`.
fn series(name: &str, subresource: &str) -> Vec<String> {
    let mut out: Vec<String> = prometheus::default_registry()
        .gather()
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| f.get_metric())
        .filter(|m| {
            m.get_counter().value() > 0.0
                && m.get_label()
                    .iter()
                    .any(|l| l.name() == "subresource" && l.value() == subresource)
        })
        .map(|m| {
            let labels: Vec<String> = m
                .get_label()
                .iter()
                .map(|l| format!("{}={}", l.name(), l.value()))
                .collect();
            format!("{} {}", labels.join(","), m.get_counter().value())
        })
        .collect();
    out.sort();
    out
}

/// Enforce and audit are recorded even for a denied request; warn is not.
#[tokio::test]
async fn evaluations_are_recorded_per_mode() {
    let storage = storage(json!({
        "pod-security.kubernetes.io/enforce": "baseline",
        "pod-security.kubernetes.io/audit": "restricted",
        "pod-security.kubernetes.io/audit-version": "v1.99",
        "pod-security.kubernetes.io/warn": "restricted",
    }))
    .await;
    let denied = PodSecurityAdmission::new()
        .with_request("CREATE", Some("per-mode"))
        .admit_outcome(&storage, "ns", &privileged_pod(), "u")
        .await;
    assert!(denied.is_err());
    assert_eq!(
        series("pod_security_evaluations_total", "per-mode"),
        [
            "decision=deny,mode=audit,policy_level=restricted,policy_version=future,request_operation=create,resource=pod,subresource=per-mode 1",
            "decision=deny,mode=enforce,policy_level=baseline,policy_version=latest,request_operation=create,resource=pod,subresource=per-mode 1",
        ]
    );
}

#[tokio::test]
async fn a_controller_is_labelled_controller_with_the_operation() {
    let storage = storage(json!({"pod-security.kubernetes.io/warn": "baseline",
                                 "pod-security.kubernetes.io/warn-version": "v1.30"}))
    .await;
    let deployment = json!({"spec": {"template": {"spec": privileged_pod().spec}}});
    PodSecurityAdmission::new()
        .with_request("UPDATE", Some("controller-test"))
        .validate_pod_controller(
            &storage,
            "ns",
            None,
            "apps",
            "deployments",
            &deployment,
            "u",
        )
        .await;
    assert_eq!(
        series("pod_security_evaluations_total", "controller-test"),
        ["decision=deny,mode=warn,policy_level=baseline,policy_version=v1.30,request_operation=update,resource=controller,subresource=controller-test 1"]
    );
}

#[tokio::test]
async fn exemptions_and_errors_are_recorded() {
    let storage = storage(json!({"pod-security.kubernetes.io/enforce": "bogus"})).await;
    let exempt = PodSecurityAdmission::with_exemptions(PodSecurityExemptions {
        usernames: vec!["root".into()],
        ..Default::default()
    })
    .with_request("UPDATE", Some("ephemeralcontainers"));
    exempt
        .admit_outcome(&storage, "ns", &privileged_pod(), "root")
        .await
        .unwrap();
    assert_eq!(
        series("pod_security_exemptions_total", "ephemeralcontainers"),
        ["request_operation=update,resource=pod,subresource=ephemeralcontainers 1"]
    );

    // An unparsable label is a non-fatal error, a failed lookup a fatal one.
    let request = PodSecurityAdmission::new().with_request("CREATE", Some("errors"));
    let _ = request
        .admit_outcome(&storage, "ns", &privileged_pod(), "u")
        .await;
    let _ = request
        .admit_outcome(&storage, "missing", &privileged_pod(), "u")
        .await;
    assert_eq!(
        series("pod_security_errors_total", "errors"),
        [
            "fatal=false,request_operation=create,resource=pod,subresource=errors 1",
            "fatal=true,request_operation=create,resource=pod,subresource=errors 1",
        ]
    );
}
