//! `kubelet_started_{pods,containers}{,_errors}_total`, counted where
//! `kubeGenericRuntimeManager.SyncPod` counts them
//! (`kuberuntime_manager.go:1532-1698`, release-1.35).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::CriContainerRuntime;
use kubernetes_rs_kubelet_runtime::started_metrics::{
    container_type, STARTED_CONTAINERS_ERRORS_TOTAL, STARTED_CONTAINERS_TOTAL,
    STARTED_PODS_ERRORS_TOTAL, STARTED_PODS_TOTAL,
};
use prometheus::core::Collector;

fn pod(name: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": name},
        "spec": {"containers": [
            {"name": "app", "image": "busybox:latest", "imagePullPolicy": "Never"}
        ]}
    }))
    .unwrap()
}

#[tokio::test]
#[serial_test::serial]
async fn started_pods_and_containers_are_counted_with_their_errors() {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI");
    let pods = || (STARTED_PODS_TOTAL.get(), STARTED_PODS_ERRORS_TOTAL.get());
    let containers = || {
        STARTED_CONTAINERS_TOTAL
            .with_label_values(&["container"])
            .get()
    };
    let errors = |code: &str| {
        STARTED_CONTAINERS_ERRORS_TOTAL
            .with_label_values(&["container", code])
            .get()
    };

    let before = pods();
    let base = containers();
    let create_errors = errors("CreateContainerError");
    let run_errors = errors("RunContainerError");
    fake.inject_error("RunPodSandbox", tonic::Status::internal("no sandbox"));
    runtime.start_pod(&pod("a")).await.unwrap_err();
    assert_eq!(pods(), (before.0 + 1, before.1 + 1));
    assert_eq!(containers(), base);

    runtime.start_pod(&pod("b")).await.unwrap();
    assert_eq!(pods(), (before.0 + 2, before.1 + 1));
    assert_eq!(containers(), base + 1);

    fake.inject_error("CreateContainer", tonic::Status::internal("no create"));
    runtime.start_pod(&pod("c")).await.unwrap_err();
    assert_eq!(errors("CreateContainerError"), create_errors + 1);

    fake.inject_error("StartContainer", tonic::Status::internal("no start"));
    runtime.start_pod(&pod("d")).await.unwrap_err();
    assert_eq!(errors("RunContainerError"), run_errors + 1);
    assert_eq!(containers(), base + 3);
}

/// `kuberuntime_manager.go:1685-1688`: the attempt is counted, but
/// `startContainer` is never reached, so there is no start error.
#[tokio::test]
#[serial_test::serial]
async fn an_image_volume_failure_is_not_a_container_start_error() {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI");
    let mut pod = pod("v");
    let spec = pod.spec.as_mut().unwrap();
    spec.volumes = serde_json::from_value(serde_json::json!(
        [{"name": "data", "image": {"reference": "missing:latest", "pullPolicy": "Never"}}]
    ))
    .unwrap();
    spec.containers[0].volume_mounts = serde_json::from_value(serde_json::json!(
        [{"name": "data", "mountPath": "/data"}]
    ))
    .unwrap();
    let attempts = || {
        STARTED_CONTAINERS_TOTAL
            .with_label_values(&["container"])
            .get()
    };
    // Every `code` of the error counter.
    let errors = || -> f64 {
        STARTED_CONTAINERS_ERRORS_TOTAL
            .collect()
            .iter()
            .flat_map(|family| family.get_metric())
            .map(|metric| metric.get_counter().value())
            .sum()
    };

    let before = (attempts(), errors());
    let err = runtime.start_pod(&pod).await.unwrap_err();
    assert!(err.to_string().contains("missing:latest"), "{err}");
    assert_eq!((attempts(), errors()), (before.0 + 1, before.1));
}

/// `kuberuntime_manager.go:1585-1590`: a sandbox that fails because the pod
/// is being deleted is not an error.
#[tokio::test]
#[serial_test::serial]
async fn a_sandbox_failure_of_a_terminating_pod_is_not_counted() {
    let fake = FakeCri::new();
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI");
    let before = (STARTED_PODS_TOTAL.get(), STARTED_PODS_ERRORS_TOTAL.get());

    let _sync = runtime.grace_periods.interruptible();
    runtime.grace_periods.request_termination("t");
    fake.inject_error("RunPodSandbox", tonic::Status::internal("no sandbox"));
    runtime.start_pod(&pod("t")).await.unwrap_err();
    assert_eq!(
        (STARTED_PODS_TOTAL.get(), STARTED_PODS_ERRORS_TOTAL.get()),
        (before.0 + 1, before.1)
    );
}

#[test]
fn the_container_type_label_follows_the_spec() {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p"},
        "spec": {
            "initContainers": [{"name": "init", "image": "x"}],
            "containers": [{"name": "app", "image": "x"}],
            "ephemeralContainers": [{"name": "debug", "image": "x"}]
        }
    }))
    .unwrap();
    assert_eq!(container_type(&pod, "init"), "init_container");
    assert_eq!(container_type(&pod, "app"), "container");
    assert_eq!(container_type(&pod, "debug"), "ephemeral_container");
}
