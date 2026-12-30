//! `kubelet_started_{pods,containers}{,_errors}_total`, counted where
//! `kubeGenericRuntimeManager.SyncPod` counts them
//! (`kuberuntime_manager.go:1532-1698`, release-1.35).

use std::path::PathBuf;
use std::sync::Arc;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::CriContainerRuntime;
use kubernetes_rs_kubelet_runtime::started_metrics::{
    container_type, STARTED_CONTAINERS_ERRORS_TOTAL, STARTED_CONTAINERS_TOTAL,
    STARTED_PODS_ERRORS_TOTAL, STARTED_PODS_TOTAL, STARTED_USER_NAMESPACED_PODS_ERRORS_TOTAL,
    STARTED_USER_NAMESPACED_PODS_TOTAL,
};
use kubernetes_rs_kubelet_runtime::userns::{UserNsPodsManager, UsernsManager};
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

/// A host whose runtime handlers support user namespaces.
struct UsernsHost(PathBuf);

impl UserNsPodsManager for UsernsHost {
    fn handler_supports_user_namespaces(&self, _handler: &str) -> Result<bool, String> {
        Ok(true)
    }
    fn get_pod_dir(&self, uid: &str) -> PathBuf {
        self.0.join(uid)
    }
    fn list_pods_from_disk(&self) -> std::io::Result<Vec<String>> {
        Ok(Vec::new())
    }
    fn get_kubelet_mappings(&self, _ids_per_pod: u32) -> Result<(u32, u32), String> {
        Ok((65536, 65536 * 110))
    }
    fn get_max_pods(&self) -> usize {
        110
    }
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

/// `kuberuntime_manager.go:1533-1551`: a user namespaced pod is counted when
/// its sandbox is to be created, and its sync's failure as a user namespace
/// error.
#[tokio::test]
#[serial_test::serial]
async fn user_namespaced_pods_are_counted_with_their_errors() {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let userns = UsernsManager::make(Arc::new(UsernsHost(dir.path().into())), None, true)
        .unwrap()
        .map(Arc::new);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_userns_manager(userns);
    let counts = || {
        (
            STARTED_USER_NAMESPACED_PODS_TOTAL.get(),
            STARTED_USER_NAMESPACED_PODS_ERRORS_TOTAL.get(),
        )
    };
    let userns_pod = |name: &str| {
        let mut pod = pod(name);
        pod.spec.as_mut().unwrap().host_users = Some(false);
        std::fs::create_dir_all(dir.path().join(name)).unwrap();
        pod
    };
    let before = counts();

    runtime.start_pod(&pod("host")).await.unwrap();
    assert_eq!(counts(), before);

    runtime.start_pod(&userns_pod("ok")).await.unwrap();
    assert_eq!(counts(), (before.0 + 1, before.1));

    // A sync that keeps the sandbox starts no pod.
    runtime.start_pod(&userns_pod("ok")).await.unwrap();
    assert_eq!(counts(), (before.0 + 1, before.1));

    // A failure after the sandbox, not only of the sandbox itself.
    fake.inject_error("CreateContainer", tonic::Status::internal("no create"));
    runtime.start_pod(&userns_pod("create")).await.unwrap_err();
    assert_eq!(counts(), (before.0 + 2, before.1 + 1));

    fake.inject_error("RunPodSandbox", tonic::Status::internal("no sandbox"));
    runtime.start_pod(&userns_pod("sandbox")).await.unwrap_err();
    assert_eq!(counts(), (before.0 + 3, before.1 + 2));

    // `:1585-1590`: not an error when the pod is being deleted.
    let deleted = userns_pod("deleted");
    let _sync = runtime.grace_periods.interruptible();
    runtime.grace_periods.request_termination("deleted");
    fake.inject_error("RunPodSandbox", tonic::Status::internal("no sandbox"));
    runtime.start_pod(&deleted).await.unwrap_err();
    assert_eq!(counts(), (before.0 + 4, before.1 + 2));
}
