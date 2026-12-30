//! A container the runtime created but never started is started again by the
//! next sync, whatever the restart policy (`ShouldContainerBeRestarted`,
//! pkg/kubelet/container/helpers.go; `computePodActions` cases "Restart the
//! container if the container is in created state").

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

/// One sync of a `Running` pod whose container `b` is in the created state and
/// whose container `a` is `a_state`. Returns the `(attempt, state)` of every
/// instance of `b` the runtime holds afterwards.
async fn sync_pod_with_created(restart_policy: &str, a_running: bool) -> Vec<(u32, i32)> {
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
            "restartPolicy": restart_policy,
            "containers": [{"name": "a", "image": "x"}, {"name": "b", "image": "x"}]
        },
        "status": {"phase": "Running"}
    }))
    .unwrap();
    storage
        .create(&build_key("pods", Some("ns"), "p"), &pod)
        .await
        .unwrap();

    let labels = |name: &str| {
        [
            ("io.kubernetes.pod.uid", "u1"),
            ("io.kubernetes.pod.name", "p"),
            ("io.kubernetes.pod.namespace", "ns"),
            ("io.kubernetes.container.name", name),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
    };
    fake.add_sandbox("s1", &[("io.kubernetes.pod.uid", "u1")]);
    let a_state = if a_running {
        v1::ContainerState::ContainerRunning
    } else {
        v1::ContainerState::ContainerCreated
    };
    for (id, name, state) in [
        ("a0", "a", a_state),
        ("b0", "b", v1::ContainerState::ContainerCreated),
    ] {
        fake.add_full_container(v1::Container {
            id: id.into(),
            pod_sandbox_id: "s1".into(),
            metadata: Some(v1::ContainerMetadata {
                name: name.into(),
                attempt: 0,
            }),
            state: state as i32,
            labels: labels(name).into_iter().collect(),
            ..Default::default()
        });
    }

    kubelet.sync_pod(&pod).await.unwrap();

    let containers = kubernetes_rs_cri::CriClient::connect(&format!("unix://{}", sock.display()))
        .await
        .unwrap()
        .list_containers(None)
        .await
        .unwrap();
    containers
        .into_iter()
        .filter_map(|c| {
            let metadata = c.metadata?;
            (metadata.name == "b").then_some((metadata.attempt, c.state))
        })
        .collect()
}

#[tokio::test]
#[serial_test::serial]
async fn a_created_container_is_started_again() {
    let running = v1::ContainerState::ContainerRunning as i32;
    for restart_policy in ["Always", "OnFailure", "Never"] {
        for a_running in [true, false] {
            let instances = sync_pod_with_created(restart_policy, a_running).await;
            assert!(
                instances.contains(&(1, running)),
                "restartPolicy={restart_policy} a_running={a_running}: {instances:?}"
            );
        }
    }
}
