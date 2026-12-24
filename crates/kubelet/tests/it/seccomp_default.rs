//! `seccompDefault` (release-1.35): `getSeccompProfile`
//! (`pkg/kubelet/kuberuntime/helpers.go`) falls back to `RuntimeDefault` for a
//! container with no seccomp profile of its own or its pod's.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1::security_profile::ProfileType;
use kubernetes_rs_kubelet::cri_runtime::CriContainerRuntime;

/// The seccomp profile type sent for each container, by name.
async fn created_profiles(
    seccomp_default: bool,
    pod_security_context: serde_json::Value,
) -> Vec<(String, Option<i32>)> {
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "uid-s"},
        "spec": {"securityContext": pod_security_context, "containers": [
            {"name": "unset", "image": "busybox:latest", "imagePullPolicy": "Never"},
            {"name": "unconfined", "image": "busybox:latest", "imagePullPolicy": "Never",
             "securityContext": {"seccompProfile": {"type": "Unconfined"}}}
        ]}
    }))
    .unwrap();
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("fake-cri.sock");
    fake.serve(&sock);
    let rt = CriContainerRuntime::connect(&sock, tmp.path().to_str().unwrap())
        .await
        .unwrap()
        .with_seccomp_default(seccomp_default);
    rt.start_pod(&pod).await.unwrap();

    fake.create_configs()
        .into_iter()
        .map(|c| {
            let profile = c
                .linux
                .and_then(|l| l.security_context)
                .and_then(|s| s.seccomp);
            (c.metadata.unwrap().name, profile.map(|p| p.profile_type))
        })
        .collect()
}

#[tokio::test]
async fn an_unset_profile_becomes_runtime_default_when_enabled() {
    assert_eq!(
        created_profiles(true, serde_json::json!({})).await,
        [
            (
                "unset".to_string(),
                Some(ProfileType::RuntimeDefault as i32)
            ),
            (
                "unconfined".to_string(),
                Some(ProfileType::Unconfined as i32)
            ),
        ]
    );
}

#[tokio::test]
async fn an_unset_profile_is_left_alone_when_disabled() {
    assert_eq!(
        created_profiles(false, serde_json::json!({})).await,
        [
            ("unset".to_string(), None),
            (
                "unconfined".to_string(),
                Some(ProfileType::Unconfined as i32)
            ),
        ]
    );
}

/// The pod's profile is applied before the fallback; a container's own
/// profile still wins over it.
#[tokio::test]
async fn the_pod_profile_wins_over_the_default() {
    let pod_level = serde_json::json!({"seccompProfile":
        {"type": "Localhost", "localhostProfile": "p.json"}});
    assert_eq!(
        created_profiles(true, pod_level).await,
        [
            ("unset".to_string(), Some(ProfileType::Localhost as i32)),
            (
                "unconfined".to_string(),
                Some(ProfileType::Unconfined as i32)
            ),
        ]
    );
}
