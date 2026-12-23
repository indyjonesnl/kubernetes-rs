//! `GeneratePodReadyToStartContainersCondition` (status/generate.go:270-288).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::pod_conditions::set_pod_ready_to_start_containers;

#[test]
fn follows_the_sandbox_and_keeps_the_time_while_the_status_holds() {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p"},
        "spec": {"containers": []},
        "status": {"conditions": [{
            "type": "PodReadyToStartContainers", "status": "True",
            "lastTransitionTime": "2020-01-01T00:00:00Z"
        }]}
    }))
    .unwrap();
    let old = pod.status.as_ref().unwrap().conditions.clone().unwrap();
    let now = chrono::Utc::now();

    let mut conditions = old.clone();
    set_pod_ready_to_start_containers(&pod, false, &mut conditions, now);
    assert_eq!(conditions.len(), 1);
    assert_eq!(conditions[0].status, "True");
    assert_eq!(
        conditions[0].last_transition_time,
        old[0].last_transition_time
    );

    set_pod_ready_to_start_containers(&pod, true, &mut conditions, now);
    assert_eq!(conditions.len(), 1);
    assert_eq!(conditions[0].status, "False");
    assert_eq!(conditions[0].last_transition_time, Some(now));
}
