//! The image pull manager wiring of `NewKubeGenericRuntimeManager`
//! (`pkg/kubelet/kuberuntime/kuberuntime_manager.go:316-345`) and its effect
//! on `EnsureImageExists` for a present image
//! (`pkg/kubelet/images/image_manager.go:241-262`, `TestEnsureImageExistsWithPullManager`-style).

use kubernetes_rs_common::resources::{Pod, PodSpec};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet_runtime::credentialprovider::NodeKeyring;
use kubernetes_rs_kubelet_runtime::image_gc::Image;
use kubernetes_rs_kubelet_runtime::image_manager::image_pull_manager_core::{
    new_main_kubelet_image_pull_manager, ImagePullManager,
};
use std::sync::Arc;
use std::time::Duration;

fn build(
    policy: Option<&str>,
    allowlist: &[&str],
    dir: &std::path::Path,
) -> Result<Option<Arc<dyn ImagePullManager>>, String> {
    let allowlist: Vec<String> = allowlist.iter().map(|s| s.to_string()).collect();
    new_main_kubelet_image_pull_manager(policy, &allowlist, dir, None, 110, Vec::<Image>::new())
        .map(|m| m.map(|m| m as Arc<dyn ImagePullManager>))
}

#[test]
fn gate_off_is_the_noop_manager() {
    let tmp = tempfile::tempdir().unwrap();
    assert!(build(None, &[], tmp.path()).unwrap().is_none());
    // No records directory is created.
    assert!(!tmp.path().join("image_manager").exists());
}

#[test]
fn gate_on_builds_the_manager_and_records_dirs() {
    let tmp = tempfile::tempdir().unwrap();
    for policy in ["NeverVerify", "NeverVerifyPreloadedImages", "AlwaysVerify"] {
        assert!(build(Some(policy), &[], tmp.path()).unwrap().is_some());
    }
    assert!(tmp.path().join("image_manager/pulling").is_dir());
    assert!(tmp.path().join("image_manager/pulled").is_dir());
    assert!(build(
        Some("NeverVerifyAllowlistedImages"),
        &["a.io/b/*"],
        tmp.path()
    )
    .unwrap()
    .is_some());
}

#[test]
fn invalid_policy_or_allowlist_fails() {
    let tmp = tempfile::tempdir().unwrap();
    assert!(build(Some("Bogus"), &[], tmp.path()).is_err());
    assert!(build(Some("NeverVerifyAllowlistedImages"), &["a*/b"], tmp.path()).is_err());
}

async fn run(policy: Option<&str>) -> Vec<String> {
    let tmp = tempfile::tempdir().unwrap();
    let fake = FakeCri::new();
    let sock = tmp.path().join("fake-cri.sock");
    fake.serve(&sock);
    fake.add_image("present_image:latest");
    let mut rt = kubernetes_rs_kubelet_runtime::cri_runtime::CriContainerRuntime::connect(
        &sock,
        tmp.path().to_str().unwrap(),
    )
    .await
    .unwrap()
    .with_node_keyring(NodeKeyring::new(vec![], vec![], Duration::from_secs(300)));
    let records = tempfile::tempdir().unwrap();
    rt.image_pull_manager = build(policy, &[], records.path()).unwrap();
    let mut pod = Pod::new("p", PodSpec::default());
    pod.metadata.namespace = Some("ns".into());
    pod.metadata.uid = "uid".into();
    rt.ensure_image_ref(
        "present_image",
        Some("IfNotPresent"),
        Some((&pod, "c")),
        None,
    )
    .await
    .unwrap();
    fake.called()
}

#[tokio::test(flavor = "multi_thread")]
async fn present_image_pull_decision_follows_the_policy() {
    let pulled = |calls: &[String]| calls.iter().any(|c| c == "PullImage");
    // Gate off: a present image is used without checking who may access it.
    assert!(!pulled(&run(None).await));
    // A preloaded image (no pull record) is not verified.
    assert!(!pulled(&run(Some("NeverVerifyPreloadedImages")).await));
    assert!(!pulled(&run(Some("NeverVerify")).await));
    // AlwaysVerify with no record of this pod's credentials: pull again.
    assert!(pulled(&run(Some("AlwaysVerify")).await));
}
