//! A pod sync has to fit the stack of a default (2 MiB) thread (#5781).
//! Rust-specific: goroutine stacks grow, so upstream has no counterpart. In a
//! debug build an `async fn`'s poll frame holds every local of its whole body.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{Storage, StorageBackend};
use std::sync::Arc;

/// Half of tokio's default worker stack (2 MiB), leaving room for the pod worker
/// under the sync and for deeper paths than this one.
const STACK_BUDGET: usize = 1024 * 1024;

async fn admit_and_sync() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "u1"},
        "spec": {
            "nodeName": "node-test",
            "hostNetwork": true,
            "containers": [{"name": "c", "image": "x"}]
        }
    }))
    .unwrap();

    let _: Pod = storage.create("/registry/pods/ns/p", &pod).await.unwrap();

    assert!(kubelet.admit_pod(&pod).await);
    kubelet.sync_pod(&pod).await.unwrap();
    assert!(
        fake.called().iter().any(|c| c.contains("StartContainer")),
        "the sync must reach the container start: {:?}",
        fake.called()
    );
    // The next sync takes the running-pod path.
    let running: Pod = storage.get("/registry/pods/ns/p").await.unwrap();
    kubelet.sync_pod(&running).await.unwrap();
}

/// The path of the reported overflow: a sidecar with probes fails its liveness
/// probe, is killed through its preStop hook and started again.
async fn sync_a_probe_failing_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    let exec = |command: &str| serde_json::json!({"exec": {"command": [command]}, "periodSeconds": 1, "failureThreshold": 1});
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "u1"},
        "spec": {
            "nodeName": "node-test",
            "hostNetwork": true,
            "initContainers": [{
                "name": "sidecar", "image": "x", "restartPolicy": "Always",
                "startupProbe": exec("startup"),
                "readinessProbe": exec("ready"),
                "livenessProbe": exec("live"),
                "lifecycle": {"preStop": {"exec": {"command": ["pre-stop"]}}}
            }],
            "containers": [{"name": "c", "image": "x"}]
        }
    }))
    .unwrap();
    let _: Pod = storage.create("/registry/pods/ns/p", &pod).await.unwrap();
    fake.set_exec_exit_code("live", 1);
    assert!(kubelet.admit_pod(&pod).await);

    let starts = || {
        fake.called()
            .iter()
            .filter(|c| c.contains("StartContainer"))
            .count()
    };
    // Start, startup probe, liveness failure and kill, restart.
    for _ in 0..8 {
        let current: Pod = storage.get("/registry/pods/ns/p").await.unwrap();
        kubelet.sync_pod(&current).await.unwrap();
        // The sidecar, the app container, and the sidecar again.
        if starts() >= 3 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    }
    assert!(
        fake.exec_calls().iter().any(|(_, c)| c == "pre-stop"),
        "the failed sidecar must be killed through its preStop hook: {:?}",
        fake.exec_calls()
    );
    assert!(
        starts() >= 3,
        "the sidecar must be started again: {:?}",
        fake.called()
    );
}

/// Run `test` on a thread with [`STACK_BUDGET`] of stack.
fn within_the_stack_budget<F, Fut>(test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .stack_size(STACK_BUDGET)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(test())
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
#[serial_test::serial]
fn a_pod_sync_fits_in_a_default_thread_stack() {
    within_the_stack_budget(admit_and_sync);
}

#[test]
#[serial_test::serial]
fn a_sidecar_probe_restart_fits_in_a_default_thread_stack() {
    within_the_stack_budget(sync_a_probe_failing_sidecar);
}

/// The kubelet binary's workers get the stack the all-in-one binary's get.
#[test]
fn the_kubelet_runtime_workers_have_more_than_the_default_stack() {
    let runtime = kubernetes_rs_kubelet::cli::runtime().unwrap();
    let deep = runtime.spawn(async {
        let frame = std::hint::black_box([1u8; 3 * 1024 * 1024]);
        frame[frame.len() - 1]
    });
    assert_eq!(runtime.block_on(deep).unwrap(), 1);
}
