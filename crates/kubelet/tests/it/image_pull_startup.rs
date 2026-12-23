//! Startup cost of the image pull manager: `PullManager.initialize`
//! (`pkg/kubelet/images/pullmanager/image_pull_manager.go`) lists the
//! runtime's images only when a previous run left pull intents.

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::config::KubeletConfiguration;
use kubernetes_rs_kubelet::image_manager::image_pull_manager::{
    FsPullRecordsAccessor, PullRecordsAccessor,
};
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;

#[tokio::test]
#[serial_test::serial]
async fn startup_lists_images_only_to_recover_pull_intents() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let records = tempfile::tempdir().unwrap();
    let new_kubelet = || async {
        let mut k = Kubelet::new(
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
        k.eviction_root_dir = records.path().to_path_buf();
        k
    };
    let lists = |fake: &FakeCri| fake.called().iter().filter(|c| *c == "ListImages").count();
    let config = KubeletConfiguration::default();

    let k = new_kubelet().await;
    let before = lists(&fake);
    k.with_image_pull_manager(&config).await.unwrap();
    assert_eq!(lists(&fake), before, "no intents: no ListImages");

    FsPullRecordsAccessor::new(records.path())
        .unwrap()
        .write_image_pull_intent("present_image:latest")
        .unwrap();
    let k = new_kubelet().await;
    let before = lists(&fake);
    k.with_image_pull_manager(&config).await.unwrap();
    assert_eq!(lists(&fake), before + 1, "an intent to recover: ListImages");
}
