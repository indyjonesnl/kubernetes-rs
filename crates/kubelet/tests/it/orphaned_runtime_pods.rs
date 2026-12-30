//! Orphaned runtime pods are found by UID (`HandlePodCleanups`,
//! pkg/kubelet/kubelet_pods.go: every `runningPod.ID` unknown to the pod
//! workers is killed).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

struct TestKubelet {
    kubelet: Kubelet,
    fake: FakeCri,
    storage: Arc<StorageBackend>,
    dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

async fn test_kubelet() -> TestKubelet {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let server = fake.serve(&sock);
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
    TestKubelet {
        kubelet,
        fake,
        storage,
        dir,
        _server: server,
    }
}

/// A ready sandbox of the pod `ns/name` with this UID, old enough to be killed.
fn add_runtime_pod(fake: &FakeCri, name: &str, uid: &str) {
    fake.add_pod_sandbox(v1::PodSandbox {
        id: format!("sandbox-{uid}"),
        metadata: Some(v1::PodSandboxMetadata {
            name: name.into(),
            uid: uid.into(),
            namespace: "ns".into(),
            attempt: 0,
        }),
        state: v1::PodSandboxState::SandboxReady as i32,
        created_at: 1,
        labels: [
            ("io.kubernetes.pod.uid", uid),
            ("io.kubernetes.pod.name", name),
            ("io.kubernetes.pod.namespace", "ns"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .into_iter()
        .collect(),
        ..Default::default()
    });
}

fn pod(name: &str, uid: &str, node: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "ns", "uid": uid},
        "spec": {"nodeName": node, "containers": [{"name": "c", "image": "x"}]}
    }))
    .unwrap()
}

async fn store(storage: &StorageBackend, pod: &Pod) {
    let key = build_key("pods", Some("ns"), &pod.metadata.name);
    storage.create(&key, pod).await.unwrap();
}

fn sandbox_ids(fake: &FakeCri) -> Vec<String> {
    let mut ids: Vec<String> = fake.sandboxes().into_iter().map(|(id, _)| id).collect();
    ids.sort();
    ids
}

/// A StatefulSet pod recreated while the kubelet was down: the old UID's
/// runtime pod is an orphan although its name is taken.
#[tokio::test]
#[serial_test::serial]
async fn the_runtime_pod_of_a_replaced_pod_is_killed() {
    let t = test_kubelet().await;
    let new = pod("web-0", "uid-new", "node-test");
    store(&t.storage, &new).await;
    add_runtime_pod(&t.fake, "web-0", "uid-old");
    add_runtime_pod(&t.fake, "web-0", "uid-new");

    t.kubelet
        .cleanup_orphaned_containers(std::slice::from_ref(&new), std::slice::from_ref(&new))
        .await
        .unwrap();

    assert_eq!(sandbox_ids(&t.fake), ["sandbox-uid-new"]);
}

/// The finished worker of a terminal pod that is still configured stays in
/// `workingPods` (`SyncKnownPods`, pod_workers.go), so `HandlePodCleanups` does
/// not take its runtime pod for an orphan.
#[tokio::test]
#[serial_test::serial]
async fn the_runtime_pod_of_a_terminal_pod_in_the_api_is_not_an_orphan() {
    let t = test_kubelet().await;
    for (name, phase) in [("done", "Succeeded"), ("broken", "Failed")] {
        let mut terminal = pod(name, &format!("uid-{name}"), "node-test");
        terminal.status =
            Some(serde_json::from_value(serde_json::json!({"phase": phase})).unwrap());
        store(&t.storage, &terminal).await;
        add_runtime_pod(&t.fake, name, &terminal.metadata.uid);
    }
    let pods: Vec<Pod> = t.storage.list("/registry/pods/").await.unwrap();

    t.kubelet
        .cleanup_orphaned_containers(&pods, &pods)
        .await
        .unwrap();

    assert_eq!(
        sandbox_ids(&t.fake),
        ["sandbox-uid-broken", "sandbox-uid-done"]
    );
}

/// Another node's static pod, on a runtime the kubelets share, runs under the
/// hash its mirror pod names, not under the mirror's UID.
#[tokio::test]
#[serial_test::serial]
async fn another_nodes_static_pod_is_left_alone() {
    let t = test_kubelet().await;
    let mut mirror = pod("etcd-other", "uid-mirror", "node-other");
    mirror.metadata.annotations =
        Some([("kubernetes.io/config.mirror".into(), "uid-static".into())].into());
    store(&t.storage, &mirror).await;
    add_runtime_pod(&t.fake, "etcd-other", "uid-static");

    t.kubelet
        .cleanup_orphaned_containers(&[], std::slice::from_ref(&mirror))
        .await
        .unwrap();

    assert_eq!(sandbox_ids(&t.fake), ["sandbox-uid-static"]);
}

/// `syncLoopIteration` skips housekeeping until `sourcesReady.AllReady()`
/// (kubelet.go): before the manifests are read, a static pod looks unknown.
#[tokio::test]
#[serial_test::serial]
async fn no_runtime_pod_is_killed_before_every_source_delivered() {
    let t = test_kubelet().await;
    let manifests = t.dir.path().join("manifests");
    std::fs::create_dir(&manifests).unwrap();
    let kubelet = Arc::new(t.kubelet.with_pod_manifest_path(Some(manifests)));
    add_runtime_pod(&t.fake, "gone", "uid-gone");

    kubelet.sync_loop().await.unwrap();
    assert_eq!(sandbox_ids(&t.fake), ["sandbox-uid-gone"]);

    kubelet.poll_static_pods().await;
    kubelet.sync_loop().await.unwrap();
    assert_eq!(sandbox_ids(&t.fake), Vec::<String>::new());
}
