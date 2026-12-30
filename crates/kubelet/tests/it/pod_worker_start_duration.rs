//! `metrics.PodWorkerStartDuration` (`SyncPod`, kubelet.go:1968-1984): from the
//! kubelet first seeing a pod to the first `SyncPod` of it.

use std::sync::Arc;

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::podcertificate::NoOpManager;
use kubernetes_rs_kubelet::server_metrics::POD_WORKER_START_DURATION;
use kubernetes_rs_storage::StorageBackend;

fn pod(uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": uid, "namespace": "default", "uid": uid},
        "spec": {"nodeName": "node-test", "containers": [{"name": "c", "image": "busybox"}]},
    }))
    .unwrap()
}

#[tokio::test]
#[serial_test::serial]
async fn only_the_first_sync_of_a_seen_pod_is_measured() {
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
    let count = || POD_WORKER_START_DURATION.get_sample_count();
    let sync = |pod: Pod| {
        let kubelet = &kubelet;
        async move {
            let interrupt = kubelet.grace_periods.interruptible();
            let _ = kubelet.sync_pod_until_terminating(&pod, &interrupt).await;
        }
    };
    let before = count();

    // A sync cancelled before it starts has not run `SyncPod`: nothing is
    // measured, and the pod's next sync is still its first.
    kubelet.pod_cache.handle_pod_update(pod("c"), &NoOpManager);
    let interrupt = kubelet.grace_periods.interruptible();
    kubelet.grace_periods.request_termination("c");
    let outcome = kubelet
        .sync_pod_until_terminating(&pod("c"), &interrupt)
        .await;
    assert!(outcome.is_none(), "{outcome:?}");
    drop(interrupt);
    assert_eq!(count(), before);
    sync(pod("c")).await;
    assert_eq!(count(), before + 1);
    let before = count();

    kubelet.pod_cache.handle_pod_update(pod("a"), &NoOpManager);
    sync(pod("a")).await;
    assert_eq!(count(), before + 1);
    // A later update is not a creation.
    kubelet.pod_cache.handle_pod_update(pod("a"), &NoOpManager);
    sync(pod("a")).await;
    assert_eq!(count(), before + 1);

    // `SyncPod` measures on entry, so one that then fails on the runtime has
    // still started its worker.
    fake.fail_list_containers("runtime unavailable");
    kubelet.pod_cache.handle_pod_update(pod("e"), &NoOpManager);
    let interrupt = kubelet.grace_periods.interruptible();
    let outcome = kubelet
        .sync_pod_until_terminating(&pod("e"), &interrupt)
        .await;
    drop(interrupt);
    fake.clear_list_containers_failure();
    assert!(matches!(outcome, Some(Err(_))), "{outcome:?}");
    assert_eq!(count(), before + 2);
    let before = before + 1;

    // A pod admission rejects never reaches a pod worker.
    let mut rejected = pod("d");
    rejected.spec.as_mut().unwrap().security_context = serde_json::from_value(serde_json::json!({
        "sysctls": [{"name": "kernel.msgmax", "value": "1"}]
    }))
    .unwrap();
    kubelet
        .pod_cache
        .handle_pod_update(rejected.clone(), &NoOpManager);
    sync(rejected).await;
    assert_eq!(count(), before + 1);

    // A pod first seen terminating gets no `SyncPod`.
    let mut deleted = pod("b");
    deleted.metadata.deletion_timestamp = Some(chrono::Utc::now());
    kubelet
        .pod_cache
        .handle_pod_update(deleted.clone(), &NoOpManager);
    sync(deleted).await;
    assert_eq!(count(), before + 1);
}
