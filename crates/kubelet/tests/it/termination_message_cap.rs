//! `normalizeStatus` (pkg/kubelet/status/status_manager.go) on the statuses
//! the kubelet sends.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::cri_runtime::status::normalize_status;
use serde_json::{json, Value};

fn terminated(message: &str) -> Value {
    json!({"terminated": {"exitCode": 1, "message": message}})
}

fn message(pod: &Value, list: &str, state: &str) -> String {
    pod["status"][list][0][state]["terminated"]["message"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn state_and_last_state_of_every_container_kind_are_capped() {
    // 'é' is two bytes, so a share that ends inside one moves back.
    let long = format!("a{}", "é".repeat(4096));
    let status = |name: &str| {
        json!([{"name": name, "ready": false, "restartCount": 1,
                "state": terminated(&long), "lastState": terminated(&long)}])
    };
    let mut pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns"},
        "spec": {
            "containers": [{"name": "app", "image": "x"}],
            "initContainers": [{"name": "init", "image": "x"}],
            "ephemeralContainers": [{"name": "debug", "image": "x"}]
        },
        "status": {
            "containerStatuses": status("app"),
            "initContainerStatuses": status("init"),
            "ephemeralContainerStatuses": status("debug")
        }
    }))
    .unwrap();

    normalize_status(&mut pod);

    let pod = serde_json::to_value(&pod).unwrap();
    // 12 KiB over 3 containers is 4096 bytes: 'a' and 2047 whole 'é'.
    let expected = format!("a{}", "é".repeat(2047));
    for list in [
        "containerStatuses",
        "initContainerStatuses",
        "ephemeralContainerStatuses",
    ] {
        for state in ["state", "lastState"] {
            assert_eq!(message(&pod, list, state), expected, "{list}.{state}");
        }
    }
}
