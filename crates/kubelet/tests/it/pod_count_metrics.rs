//! The pod count gauges of `HandlePodCleanups` (kubelet_pods.go:1340-1349).

use std::sync::Arc;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::{Kubelet, PodWorkerState};
use kubernetes_rs_kubelet::server_metrics::{
    ACTIVE_POD_COUNT, DESIRED_POD_COUNT, MIRROR_POD_COUNT,
};
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};

fn pod(name: &str, annotation: Option<(&str, &str)>) -> Pod {
    let mut pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": format!("{name}-uid")},
        "spec": {"nodeName": "node-test", "containers": [{"name": "c", "image": "busybox"}]},
    }))
    .unwrap();
    pod.metadata.annotations = annotation.map(|(k, v)| [(k.to_string(), v.to_string())].into());
    pod
}

#[serial_test::serial]
#[tokio::test]
async fn the_sync_loop_counts_desired_active_and_mirror_pods() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Arc::new(
        Kubelet::new(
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
        .unwrap(),
    );
    let mirror = pod("static", Some(("kubernetes.io/config.mirror", "hash")));
    for p in [&pod("running", None), &pod("finished", None), &mirror] {
        let key = build_key("pods", Some("default"), &p.metadata.name);
        storage.create(&key, p).await.unwrap();
    }
    let file_pod = pod("static", Some(("kubernetes.io/config.source", "file")));
    kubelet
        .static_pods
        .lock()
        .unwrap()
        .insert("default/static".into(), file_pod);
    kubelet
        .pod_states
        .lock()
        .unwrap()
        .insert("finished-uid".into(), PodWorkerState::TerminatedPod);

    kubelet.sync_loop().await.unwrap();

    let desired = |s: &str| DESIRED_POD_COUNT.with_label_values(&[s]).get();
    let active = |s: &str| ACTIVE_POD_COUNT.with_label_values(&[s]).get();
    assert_eq!((desired(""), desired("true")), (2, 1));
    assert_eq!((active(""), active("true")), (1, 1));
    assert_eq!(MIRROR_POD_COUNT.get(), 1);
}
