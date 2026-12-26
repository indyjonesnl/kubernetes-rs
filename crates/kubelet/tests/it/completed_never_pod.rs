//! A `restartPolicy: Never` pod whose container exited before the kubelet saw
//! it running is `Succeeded`, not `Pending` (#6137): upstream takes the phase
//! from the container statuses (`getPhase`, kubelet_pods.go).

use kubernetes_rs_common::resources::{Pod, PodStatus};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

/// One sync of a Pending `Never` pod whose only container already exited.
async fn sync_exited_pod(exit_code: i32) -> Option<Phase> {
    sync_pod_with_exited("c", exit_code, serde_json::json!([]), false)
        .await
        .phase
}

/// The status after one sync of a Pending `Never` pod whose container `exited`
/// is the only one the runtime has.
async fn sync_pod_with_exited(
    exited: &str,
    exit_code: i32,
    init_containers: serde_json::Value,
    restarting: bool,
) -> PodStatus {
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
            "restartPolicy": "Never",
            "initContainers": init_containers,
            "containers": [{"name": "c", "image": "x"}]
        },
        "status": {"phase": "Pending", "reason": "ContainerCreating"}
    }))
    .unwrap();
    let key = build_key("pods", Some("ns"), "p");
    storage.create(&key, &pod).await.unwrap();

    let labels = [
        ("io.kubernetes.pod.uid", "u1"),
        ("io.kubernetes.pod.name", "p"),
        ("io.kubernetes.pod.namespace", "ns"),
        ("io.kubernetes.container.name", exited),
    ];
    fake.add_sandbox("s1", &labels);
    fake.add_full_container(v1::Container {
        id: "c1".into(),
        pod_sandbox_id: "s1".into(),
        metadata: Some(v1::ContainerMetadata {
            name: exited.into(),
            attempt: 0,
        }),
        state: v1::ContainerState::ContainerExited as i32,
        labels: labels
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        ..Default::default()
    });
    fake.set_exit_code("c1", exit_code);
    if restarting {
        // A newer instance, so the exited one is the `lastState`.
        fake.add_full_container(v1::Container {
            id: "c2".into(),
            pod_sandbox_id: "s1".into(),
            metadata: Some(v1::ContainerMetadata {
                name: exited.into(),
                attempt: 1,
            }),
            state: v1::ContainerState::ContainerCreated as i32,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            created_at: 2,
            ..Default::default()
        });
    }

    kubelet.sync_pod(&pod).await.unwrap();

    let stored: Pod = storage.get(&key).await.unwrap();
    stored.status.unwrap_or_default()
}

#[tokio::test]
#[serial_test::serial]
async fn a_never_pod_that_completed_while_pending_succeeds() {
    assert_eq!(sync_exited_pod(0).await, Some(Phase::Succeeded));
}

#[tokio::test]
#[serial_test::serial]
async fn a_never_pod_that_failed_while_pending_fails() {
    assert_eq!(sync_exited_pod(1).await, Some(Phase::Failed));
}

/// A failed init container, exited or waiting with that exit as its
/// `lastState`, never leaves the pod `Initialized`.
#[test]
#[serial_test::serial]
fn a_failed_init_container_leaves_the_pod_uninitialized() {
    // The init restart path of `sync_pod` overflows the default test stack in a
    // debug build.
    std::thread::Builder::new()
        .stack_size(256 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(check_failed_init_container())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn check_failed_init_container() {
    for restarting in [false, true] {
        let init = serde_json::json!([{"name": "init", "image": "x"}]);
        let status = sync_pod_with_exited("init", 1, init, restarting).await;

        let initialized = status
            .conditions
            .iter()
            .flatten()
            .find(|c| c.condition_type == "Initialized")
            .map(|c| c.status.as_str());
        assert_ne!(
            initialized,
            Some("True"),
            "restarting={restarting}: {status:?}"
        );
        if !restarting {
            assert_eq!(status.phase, Some(Phase::Failed), "{status:?}");
        }
    }
}

/// `generateAPIPodStatus` (kubelet_pods.go:1926-1936) only copies a previous
/// `status.message`; the kubelet writes none of its own on a finished pod.
#[tokio::test]
#[serial_test::serial]
async fn a_finished_pod_gets_no_invented_message() {
    for exit_code in [0, 1] {
        let status = sync_pod_with_exited("c", exit_code, serde_json::json!([]), false).await;
        assert_eq!(status.message, None, "exit code {exit_code}");
    }
}
