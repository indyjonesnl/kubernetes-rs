//! `/var/log/containers` symlinks: `legacy_test.go`, `startContainer`
//! (kuberuntime_container.go:302-317), `removeContainerLog` (:1383-1409) and
//! `evictPodLogsDirectories` (kuberuntime_gc.go:350-397).

use std::path::Path;

use kubernetes_rs_common::resources::pod::Pod;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1::ContainerState;
use kubernetes_rs_kubelet_runtime::cri_runtime::runtime::{ContainerGcPolicy, CriContainerRuntime};
use kubernetes_rs_kubelet_runtime::legacy_logs::{
    container_id_from_legacy_log_symlink, legacy_log_symlink,
};

#[test]
fn symlink_names_follow_upstream() {
    let dir = Path::new("/var/log/containers");
    assert_eq!(
        legacy_log_symlink(dir, "0123456789abcdef", "app", "web", "default"),
        dir.join("web_default_app-0123456789abcdef.log")
    );
    let long = legacy_log_symlink(dir, &"1".repeat(80), "app", &"p".repeat(253), "default");
    let name = long.file_name().unwrap().to_str().unwrap();
    assert_eq!(name.len(), 255);
    assert!(name.ends_with(".log"));

    let id = |s| container_id_from_legacy_log_symlink(s);
    assert_eq!(id("/d/p_ns_c-abcdef.log"), Some("abcdef"));
    assert_eq!(id("/d/p_ns_c-abcdef.invalidsuffix"), None);
    assert_eq!(id("/d/p_ns_c-abcde.log"), None);
}

#[tokio::test]
async fn a_started_container_is_symlinked_until_it_is_removed() {
    let fake = FakeCri::new();
    fake.add_image("busybox:latest");
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    let logs = dir.path().join("containers");
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_container_logs_dir(logs.to_str().unwrap())
        .unwrap();
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web", "namespace": "default", "uid": "uid-l"},
        "spec": {"containers": [
            {"name": "app", "image": "busybox:latest", "imagePullPolicy": "Never"}
        ]}
    }))
    .unwrap();
    // The runtime writes the log file; the fake does not. Something has to be
    // at the path when the container starts, and a `0.log` file would count as
    // an earlier instance (`calcRestartCountByLogDir`), so it is a directory
    // until then.
    let log = dir.path().join("default_web_uid-l/app/0.log");
    std::fs::create_dir_all(&log).unwrap();

    runtime.start_pod(&pod).await.unwrap();
    std::fs::remove_dir(&log).unwrap();
    std::fs::write(&log, "hello\n").unwrap();

    let links: Vec<_> = std::fs::read_dir(&logs)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(links.len(), 1, "{links:?}");
    let name = links[0].file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("web_default_app-"), "{name}");
    assert_eq!(std::fs::read_link(&links[0]).unwrap(), log);

    // Leaves the dead container for the GC.
    runtime.kill_finished_pod(&pod, 0).await.unwrap();
    runtime
        .garbage_collect_containers(
            &ContainerGcPolicy {
                max_per_pod_container: 0,
                ..Default::default()
            },
            true,
            |_| true,
        )
        .await
        .unwrap();
    assert!(std::fs::symlink_metadata(&links[0]).is_err());
}

#[tokio::test]
async fn dead_symlinks_are_swept_unless_the_container_still_runs() {
    let fake = FakeCri::new();
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("cri.sock");
    fake.serve(&sock);
    fake.add_container("running1", &[], ContainerState::ContainerRunning);
    fake.add_container("exited01", &[], ContainerState::ContainerExited);
    let logs = dir.path().join("containers");
    let runtime = CriContainerRuntime::connect(&sock, dir.path().to_str().unwrap())
        .await
        .expect("connect to fake CRI")
        .with_container_logs_dir(logs.to_str().unwrap())
        .unwrap();
    let target = dir.path().join("there");
    std::fs::write(&target, "").unwrap();
    let link = |name: &str, to: &Path| {
        let path = logs.join(name);
        std::os::unix::fs::symlink(to, &path).unwrap();
        path
    };
    let gone = dir.path().join("gone");
    let running = link("p_ns_c-running1.log", &gone);
    let exited = link("p_ns_c-exited01.log", &gone);
    let unknown = link("p_ns_c-unknown1.log", &gone);
    let healthy = link("p_ns_c-exited99.log", &target);
    let other = link("p_ns_c-exited01.txt", &gone);

    runtime.remove_dead_container_log_symlinks().await;

    let exists = |p: &Path| std::fs::symlink_metadata(p).is_ok();
    assert!(exists(&running));
    assert!(!exists(&exited));
    assert!(!exists(&unknown));
    assert!(exists(&healthy));
    assert!(exists(&other));
}
