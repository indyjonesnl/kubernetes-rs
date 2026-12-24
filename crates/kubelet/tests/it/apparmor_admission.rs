//! The AppArmor admit handler (#6113), after `TestValidateBadHost` and
//! `TestValidateValidHost` (pkg/security/apparmor/validate_test.go).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::apparmor::{admit, validate_host};
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
use std::sync::Arc;

const ANNOTATION: &str = "container.apparmor.security.beta.kubernetes.io/test";

fn pod_with_profile(annotation: Option<&str>) -> Pod {
    let annotations = match annotation {
        Some(value) => serde_json::json!({ ANNOTATION: value }),
        None => serde_json::json!({"foo": "bar"}),
    };
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "u1", "annotations": annotations},
        "spec": {"nodeName": "node-test", "containers": [{"name": "test", "image": "x"}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap()
}

#[test]
fn a_bad_host_rejects_only_pods_that_need_apparmor() {
    let host = Err("expected host error".to_string());
    for (profile, admitted) in [
        (None, true),
        (Some("unconfined"), true),
        (Some("runtime/default"), false),
        (Some("localhost/docker-default"), false),
    ] {
        let got = admit(&pod_with_profile(profile), &host);
        assert_eq!(got.is_ok(), admitted, "{profile:?}: {got:?}");
    }
}

#[test]
fn a_valid_host_rejects_only_an_empty_localhost_profile() {
    for (profile, admitted) in [
        (None, true),
        (Some("runtime/default"), true),
        (Some("localhost//usr/sbin/ntpd"), true),
        (Some("localhost/"), false),
        (Some("localhost/ "), false),
    ] {
        let got = admit(&pod_with_profile(profile), &Ok(()));
        assert_eq!(got.is_ok(), admitted, "{profile:?}: {got:?}");
    }
}

#[test]
fn only_a_pending_pod_is_checked() {
    let host = Err("no".to_string());
    let mut pod = pod_with_profile(Some("runtime/default"));
    pod.status = serde_json::from_value(serde_json::json!({"phase": "Running"})).unwrap();
    assert_eq!(admit(&pod, &host), Ok(()));
    pod.status = None;
    assert_eq!(admit(&pod, &host), Ok(()));
}

#[test]
fn the_host_needs_the_securityfs_entry_and_the_enabled_parameter() {
    let sys = tempfile::tempdir().unwrap();
    assert!(validate_host(sys.path()).is_err());
    std::fs::create_dir_all(sys.path().join("kernel/security/apparmor")).unwrap();
    std::fs::create_dir_all(sys.path().join("module/apparmor/parameters")).unwrap();
    let enabled = sys.path().join("module/apparmor/parameters/enabled");
    std::fs::write(&enabled, "N\n").unwrap();
    assert!(validate_host(sys.path()).is_err());
    std::fs::write(&enabled, "Y\n").unwrap();
    assert_eq!(validate_host(sys.path()), Ok(()));
}

#[tokio::test]
#[serial_test::serial]
async fn the_kubelet_rejects_a_pod_it_cannot_enforce_apparmor_for() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(StorageBackend::new_memory());
    let mut kubelet = Kubelet::new(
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
    kubelet.apparmor_host = Err("AppArmor is not enabled on the host".into());
    let pod = pod_with_profile(Some("runtime/default"));
    let key = build_key("pods", Some("ns"), "p");
    storage.create(&key, &pod).await.unwrap();

    assert!(!kubelet.admit_pod(&pod).await);

    let status = storage.get::<Pod>(&key).await.unwrap().status.unwrap();
    assert_eq!(status.reason.as_deref(), Some("AppArmor"));
    assert_eq!(
        status.message.as_deref(),
        Some("Pod was rejected: Cannot enforce AppArmor: AppArmor is not enabled on the host")
    );
}
