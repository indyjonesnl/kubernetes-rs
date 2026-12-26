//! `restartCount` is an `int32` upstream: the two places where
//! `convertToAPIContainerStatuses` adds one by hand
//! (pkg/kubelet/kubelet_pods.go) wrap instead of failing.

use kubernetes_rs_common::resources::pod::ContainerStatus;
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_kubelet::container_statuses::{
    convert_to_api_container_statuses, ConvertContext, RuntimeStatus,
};
use kubernetes_rs_kubelet::lifecycle::RuntimeContainerState;
use serde_json::json;

fn convert(runtime_statuses: &[RuntimeStatus]) -> Vec<ContainerStatus> {
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"},
        "spec": {"containers": [{"name": "c", "image": "i"}]},
    }))
    .unwrap();
    let previous: ContainerStatus = serde_json::from_value(json!({
        "name": "c", "restartCount": i32::MAX, "ready": true,
        "image": "i", "imageID": "", "state": {"running": {}},
    }))
    .unwrap();
    let containers: Vec<Container> = pod.spec.clone().unwrap().containers;
    let ctx = ConvertContext {
        pod: &pod,
        runtime_statuses,
        previous: std::slice::from_ref(&previous),
        start_failure: &|_| None,
        supports_rro: false,
        ephemeral: &[],
    };
    convert_to_api_container_statuses(&ctx, &containers, false, false)
}

#[test]
fn a_container_the_runtime_no_longer_knows_wraps_its_restart_count() {
    let out = convert(&[]);
    assert_eq!(out[0].restart_count, i32::MIN);
}

#[test]
fn a_container_in_unknown_state_wraps_its_restart_count() {
    let out = convert(&[RuntimeStatus {
        id: "containerd://x".to_string(),
        name: "c".to_string(),
        state: RuntimeContainerState::Unknown,
        created_at: 0,
        started_at: None,
        finished_at: None,
        exit_code: 0,
        image: "i".to_string(),
        image_ref: String::new(),
        restart_count: 0,
        reason: String::new(),
        message: String::new(),
        resources: None,
        user: None,
    }]);
    assert_eq!(out[0].restart_count, i32::MIN);
}
