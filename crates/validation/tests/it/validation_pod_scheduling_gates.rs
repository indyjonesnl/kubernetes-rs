//! `ValidatePodCreate`'s "nodeName with schedulingGates" check
//! (`pkg/apis/core/validation/validation.go:5608-5611`, release-1.35; upstream
//! test `TestValidatePodCreateWithSchedulingGates`).

use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_validation::pod::validate_pod_create;
use serde_json::{json, Value};

fn errs(extra: Value) -> Vec<String> {
    let mut spec = json!({
        "containers": [{"name": "c", "image": "nginx",
                        "imagePullPolicy": "Always",
                        "terminationMessagePolicy": "File"}],
        "restartPolicy": "Always",
        "dnsPolicy": "ClusterFirst",
    });
    for (k, v) in extra.as_object().unwrap() {
        spec[k] = v.clone();
    }
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": spec
    }))
    .expect("must decode");
    validate_pod_create(&pod, false)
        .iter()
        .map(|e| e.to_string())
        .filter(|e| e.starts_with("spec.nodeName"))
        .collect()
}

#[test]
fn node_name_is_forbidden_while_gated() {
    assert_eq!(
        errs(json!({"nodeName": "n", "schedulingGates": [{"name": "example.com/g"}]})),
        vec![
            "spec.nodeName: Forbidden: cannot be set until all schedulingGates have been cleared"
                .to_string()
        ]
    );
}

#[test]
fn node_name_or_gates_alone_are_allowed() {
    assert!(errs(json!({"nodeName": "n"})).is_empty());
    assert!(errs(json!({"schedulingGates": [{"name": "example.com/g"}]})).is_empty());
}
