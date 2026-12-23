//! The sandbox observation belongs to the pod's sync: upstream has one worker
//! per pod (`pod_workers.go`), so a sync that does not get the pod's lock must
//! neither query the runtime nor overwrite what the running sync observed.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;

#[tokio::test]
#[serial_test::serial]
async fn a_skipped_sync_does_not_observe_the_sandbox() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let kubelet = Kubelet::new(
        "node-test".into(),
        Arc::new(StorageBackend::new_memory()),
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
        "spec": {"nodeName": "node-test", "containers": [{"name": "c", "image": "x"}]}
    }))
    .unwrap();

    let _running_sync = kubelet.pod_sync_locks.try_acquire("ns/p").unwrap();
    let before = fake.called().len();
    kubelet.sync_pod(&pod).await.unwrap();
    assert_eq!(fake.called()[before..], [] as [String; 0]);
}
