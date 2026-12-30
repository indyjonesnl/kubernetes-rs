//! `normalizeStatus` (pkg/kubelet/status/status_manager.go) on the statuses
//! the kubelet sends.

use kubernetes_rs_common::resources::{ContainerStatus, Pod};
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

/// `TestStatusNormalizeTimeStamp` (status_manager_test.go) and the sorting of
/// `normalizeStatus` (status_manager.go:1233-1240).
#[test]
fn timestamps_are_truncated_and_container_statuses_sorted() {
    let now = "2026-01-02T03:04:05.123456789Z";
    let status = |name: &str| {
        json!({"name": name, "ready": false, "restartCount": 0,
               "state": {"running": {"startedAt": now}},
               "lastState": {"terminated": {"exitCode": 0, "startedAt": now, "finishedAt": now}}})
    };
    let mut pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns"},
        "spec": {
            "containers": [{"name": "a", "image": "x"}, {"name": "b", "image": "x"}],
            "initContainers": [{"name": "z", "image": "x"}, {"name": "m", "image": "x"}]
        },
        "status": {
            "startTime": now,
            "conditions": [{"type": "Ready", "status": "True",
                            "lastProbeTime": now, "lastTransitionTime": now}],
            "containerStatuses": [status("b"), status("a")],
            "initContainerStatuses": [status("m"), status("z")],
            "ephemeralContainerStatuses": [status("d"), status("c")]
        }
    }))
    .unwrap();

    normalize_status(&mut pod);

    let status = pod.status.unwrap();
    let whole = |t: Option<chrono::DateTime<chrono::Utc>>| t.unwrap().timestamp_subsec_nanos() == 0;
    assert!(whole(status.start_time));
    let condition = &status.conditions.as_ref().unwrap()[0];
    assert!(whole(condition.last_probe_time) && whole(condition.last_transition_time));
    let names = |list: &Option<Vec<ContainerStatus>>| -> Vec<String> {
        list.iter().flatten().map(|s| s.name.clone()).collect()
    };
    assert_eq!(names(&status.container_statuses), ["a", "b"]);
    assert_eq!(names(&status.init_container_statuses), ["z", "m"]);
    assert_eq!(names(&status.ephemeral_container_statuses), ["c", "d"]);
    let first = &status.container_statuses.as_ref().unwrap()[0];
    let second = Some("2026-01-02T03:04:05Z");
    let running = first.state.as_ref().unwrap().running.as_ref().unwrap();
    assert_eq!(running.started_at.as_deref(), second);
    let last = first.last_state.as_ref().unwrap();
    let terminated = last.terminated.as_ref().unwrap();
    assert_eq!(terminated.started_at.as_deref(), second);
    assert_eq!(terminated.finished_at.as_deref(), second);
}
