//! A pod's sandboxes are numbered: `PodSandboxChanged`
//! (`pkg/kubelet/kuberuntime/util/util.go:30-69`, release-1.35) gives a new
//! sandbox the latest one's `Attempt + 1`, and the container configs of a sync
//! carry the same number (`kuberuntime_manager.go:1579`, `:1647`).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::CriContainerRuntime;

fn pod(restart_policy: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "uid-attempt"},
        "spec": {"restartPolicy": restart_policy, "containers": [
            {"name": "app", "image": "busybox:latest", "imagePullPolicy": "Never"}
        ]}
    }))
    .unwrap()
}

async fn runtime() -> (FakeCri, CriContainerRuntime, tempfile::TempDir) {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI");
    (fake, runtime, dir)
}

#[tokio::test]
async fn a_new_sandbox_takes_the_next_attempt() {
    let pod = pod("Always");
    let (fake, runtime, _dir) = runtime().await;

    runtime.start_pod(&pod).await.unwrap();
    assert_eq!(fake.sandbox_attempts(), [0]);

    for attempt in 1..=2 {
        let id = runtime.sandbox_id_for_pod(&pod).await.unwrap().unwrap();
        runtime.cri_client().stop_pod_sandbox(&id).await.unwrap();
        runtime.start_pod(&pod).await.unwrap();
        // The stopped sandboxes stay, for GC.
        assert_eq!(fake.sandbox_attempts(), (0..=attempt).collect::<Vec<_>>());
        assert_eq!(fake.create_sandbox_attempts().last(), Some(&attempt));
    }

    // A container started into the running sandbox carries its number.
    let mut sidecar = pod.spec.as_ref().unwrap().containers[0].clone();
    sidecar.name = "late".to_string();
    runtime
        .start_container(&pod, &sidecar, &Default::default(), None, None, None)
        .await
        .unwrap();
    assert_eq!(fake.create_sandbox_attempts().last(), Some(&2));
}

/// `PodSandboxChanged` looks at every sandbox: an older ready one is not kept
/// when the latest is not ready, nor is any when two are ready.
#[tokio::test]
async fn only_a_single_ready_latest_sandbox_is_kept() {
    let labels = [("io.kubernetes.pod.uid", "uid-attempt")];
    for stale in [
        v1::PodSandboxState::SandboxNotready,
        v1::PodSandboxState::SandboxReady,
    ] {
        let pod = pod("Always");
        let (fake, runtime, _dir) = runtime().await;
        runtime.start_pod(&pod).await.unwrap();
        let first = runtime.sandbox_id_for_pod(&pod).await.unwrap().unwrap();
        // A later sandbox (created_at orders the two attempts 0).
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64;
        fake.add_sandbox_created_at("stale", &labels, stale, now, &["10.0.0.2"]);

        runtime.start_pod(&pod).await.unwrap();

        let sandboxes = fake.sandboxes();
        let ready: Vec<&str> = sandboxes
            .iter()
            .filter(|(_, state)| *state == v1::PodSandboxState::SandboxReady)
            .map(|(id, _)| id.as_str())
            .collect();
        assert_eq!(ready.len(), 1, "{stale:?}: {sandboxes:?}");
        assert!(![first.as_str(), "stale"].contains(&ready[0]), "{stale:?}");
        assert_eq!(fake.sandbox_attempts().last(), Some(&1), "{stale:?}");
    }
}

/// `computePodActions`: a `Never` pod that had containers is killed and gets
/// no new sandbox.
#[tokio::test]
async fn a_never_pod_with_containers_gets_no_new_sandbox() {
    let pod = pod("Never");
    let (fake, runtime, _dir) = runtime().await;
    runtime.start_pod(&pod).await.unwrap();
    let before = fake.sandboxes();
    let id = before[0].0.clone();
    runtime.cri_client().stop_pod_sandbox(&id).await.unwrap();

    runtime.start_pod(&pod).await.unwrap();

    assert_eq!(
        fake.sandboxes(),
        [(id, v1::PodSandboxState::SandboxNotready)]
    );
    assert_eq!(fake.create_sandbox_attempts(), [0]);
}
