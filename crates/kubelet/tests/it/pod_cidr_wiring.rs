//! `Kubelet::update_pod_cidr` (pkg/kubelet/kubelet_network.go:30-50) on the
//! in-process fake CRI: the runtime gets the CIDR once, a repeat is
//! deduplicated, several CIDRs are comma-joined, and a failed runtime update
//! still reports a change (`return true, err`) without remembering the CIDR.

use std::sync::Arc;

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::StorageBackend;

struct T {
    kubelet: Arc<Kubelet>,
    fake: FakeCri,
    _dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

/// Callers must be `#[serial_test::serial]`: the CRI endpoint is read from the
/// process environment by `Kubelet::new`.
async fn new_test_kubelet() -> T {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let server = fake.serve(&sock);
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
    T {
        kubelet: Arc::new(kubelet),
        fake,
        _dir: dir,
        _server: server,
    }
}

fn rpcs(t: &T) -> usize {
    t.fake
        .called()
        .iter()
        .filter(|c| *c == "UpdateRuntimeConfig")
        .count()
}

#[serial_test::serial]
#[tokio::test]
async fn initial_cidr_reaches_the_runtime_and_a_repeat_is_deduplicated() {
    let t = new_test_kubelet().await;
    let (changed, r) = t.kubelet.update_pod_cidr("10.244.1.0/24").await;
    assert!(changed && r.is_ok());
    assert_eq!(t.fake.pod_cidrs(), vec!["10.244.1.0/24"]);
    let (changed, r) = t.kubelet.update_pod_cidr("10.244.1.0/24").await;
    assert!(!changed && r.is_ok());
    assert_eq!(rpcs(&t), 1, "same CIDR twice is one RPC");
}

#[serial_test::serial]
#[tokio::test]
async fn a_changed_cidr_is_sent_again_and_dual_stack_is_comma_joined() {
    let t = new_test_kubelet().await;
    t.kubelet.update_pod_cidr("10.244.1.0/24").await.1.unwrap();
    let (changed, r) = t.kubelet.update_pod_cidr("10.244.2.0/24,fd00:2::/64").await;
    assert!(changed && r.is_ok());
    assert_eq!(
        t.fake.pod_cidrs(),
        vec!["10.244.1.0/24", "10.244.2.0/24,fd00:2::/64"]
    );
}

#[serial_test::serial]
#[tokio::test]
async fn a_failed_runtime_update_is_still_a_change_and_is_retried() {
    // kubelet_network.go:43-46: "better to be on the safe side to still
    // return true here"; the CIDR is not remembered, so the next sync retries.
    let t = new_test_kubelet().await;
    t.fake.fail_update_runtime_config(Some("runtime down"));
    let (changed, r) = t.kubelet.update_pod_cidr("10.244.1.0/24").await;
    assert!(changed, "a failure still reports a change");
    assert!(r
        .unwrap_err()
        .to_string()
        .contains("failed to update pod CIDR"));
    assert!(t.fake.pod_cidrs().is_empty());
    t.fake.fail_update_runtime_config(None);
    let (changed, r) = t.kubelet.update_pod_cidr("10.244.1.0/24").await;
    assert!(changed && r.is_ok());
    assert_eq!(t.fake.pod_cidrs(), vec!["10.244.1.0/24"]);
}

#[serial_test::serial]
#[tokio::test]
async fn concurrent_updates_with_one_cidr_send_one_rpc() {
    // `updatePodCIDRMux`: the second caller sees the CIDR the first applied.
    let t = new_test_kubelet().await;
    let (a, b) = tokio::join!(
        t.kubelet.update_pod_cidr("10.244.1.0/24"),
        t.kubelet.update_pod_cidr("10.244.1.0/24")
    );
    assert_eq!([a.0, b.0].iter().filter(|c| **c).count(), 1);
    assert_eq!(rpcs(&t), 1);
}
