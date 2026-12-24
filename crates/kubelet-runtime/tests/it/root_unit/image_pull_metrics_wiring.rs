//! The image manager metrics are recorded by `EnsureImageExists` and the
//! pull manager (`pkg/kubelet/images/metrics.go`, `pullmanager/metrics.go`,
//! `ImagePullDuration`).

use kubernetes_rs_common::resources::{Pod, PodSpec};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet_runtime::credentialprovider::NodeKeyring;
use kubernetes_rs_kubelet_runtime::image_gc::Image;
use kubernetes_rs_kubelet_runtime::image_manager::image_pull_manager_core::new_main_kubelet_image_pull_manager;
use kubernetes_rs_kubelet_runtime::image_manager::image_pull_metrics::{
    image_size_bucket, ENSURE_IMAGE_REQUESTS_TOTAL, IMAGE_PULL_METRICS,
};
use std::time::Duration;

#[test]
fn image_size_buckets_have_exclusive_lower_bounds() {
    assert_eq!(image_size_bucket(0), "N/A");
    assert_eq!(image_size_bucket(1), "0-10MB");
    assert_eq!(image_size_bucket(10 * 1024 * 1024), "0-10MB");
    assert_eq!(image_size_bucket(10 * 1024 * 1024 + 1), "10MB-100MB");
    assert_eq!(image_size_bucket(u64::MAX), "GT100GB");
}

#[tokio::test]
async fn ensure_image_records_request_and_pull_manager_metrics() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = FakeCri::new();
    let sock = tmp.path().join("fake-cri.sock");
    fake.serve(&sock);
    fake.add_image("metrics_image:latest");
    let mut rt = kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime::connect(
        &sock,
        tmp.path().to_str().unwrap(),
    )
    .await
    .unwrap()
    .with_node_keyring(NodeKeyring::new(vec![], vec![], Duration::from_secs(300)));
    let manager = new_main_kubelet_image_pull_manager(
        Some("AlwaysVerify"),
        &[],
        tmp.path(),
        None,
        110,
        Vec::<Image>::new(),
    )
    .unwrap()
    .unwrap();
    rt.image_pull_manager = Some(manager);
    let mut pod = Pod::new("p", PodSpec::default());
    pod.metadata.namespace = Some("ns".into());
    pod.metadata.uid = "uid".into();

    let requests = |present: &str, required: &str| {
        ENSURE_IMAGE_REQUESTS_TOTAL
            .with_label_values(&["ifnotpresent", present, required])
            .get()
    };
    let checks = || {
        IMAGE_PULL_METRICS
            .must_pull_checks_total
            .with_label_values(&["mustAuthenticate"])
            .get()
    };
    let (requests_before, checks_before) = (requests("true", "true"), checks());

    rt.ensure_image_ref(
        "metrics_image",
        Some("IfNotPresent"),
        Some((&pod, "c")),
        None,
    )
    .await
    .unwrap();

    assert!(requests("true", "true") > requests_before);
    assert!(checks() > checks_before);
    let families: Vec<String> = prometheus::default_registry()
        .gather()
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    for name in [
        "kubelet_image_manager_ensure_image_requests_total",
        "kubelet_image_pull_duration_seconds",
        "kubelet_imagemanager_image_mustpull_checks_total",
        "kubelet_imagemanager_ondisk_pulledrecords",
    ] {
        assert!(families.iter().any(|f| f == name), "{name} not exposed");
    }
}
