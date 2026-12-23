//! A probed container goes from not ready to ready through the kubelet's sync:
//! `UpdatePodStatus` (prober_manager.go) reports it ready only once the probe
//! has succeeded.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{Storage, StorageBackend};
use std::sync::Arc;

/// The pod start future does not fit a test thread's stack in a debug build.
#[test]
#[serial_test::serial]
fn a_successful_readiness_probe_makes_the_container_ready() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(starts_not_ready_then_becomes_ready())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn starts_not_ready_then_becomes_ready() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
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
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "u1"},
        "spec": {"nodeName": "node-test", "hostNetwork": true, "containers": [{
            "name": "c", "image": "x",
            "readinessProbe": {"exec": {"command": ["true"]}, "successThreshold": 2,
                               "periodSeconds": 1}
        }]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    let key = "/registry/pods/ns/p";
    storage.create(key, &pod).await.unwrap();

    // A failing probe holds the container not ready across the syncs that
    // start it and several probe periods after.
    fake.set_exec_exit_code("true", 1);
    let mut seen = Vec::new();
    for _ in 0..5 {
        seen.extend(sync_and_read_ready(&kubelet, &storage, key).await);
    }
    assert!(seen.len() >= 3, "{seen:?}");
    assert!(seen.iter().all(|ready| !ready), "failing probe: {seen:?}");

    // Once it succeeds, `successThreshold` results in a row make it ready.
    fake.set_exec_exit_code("true", 0);
    let probes_before = fake.exec_calls().len();
    let mut seen = Vec::new();
    for _ in 0..6 {
        seen.extend(sync_and_read_ready(&kubelet, &storage, key).await);
        if seen.last() == Some(&true) {
            break;
        }
    }
    assert_eq!(seen.first(), Some(&false), "one success of two: {seen:?}");
    assert_eq!(seen.last(), Some(&true), "{seen:?}");
    assert!(fake.exec_calls().len() >= probes_before + 2, "sync probes");
}

/// One sync, then the written `ready` of the running container; then waits out
/// the probe period.
async fn sync_and_read_ready(
    kubelet: &Kubelet,
    storage: &StorageBackend,
    key: &str,
) -> Option<bool> {
    let pod: Pod = storage.get(key).await.unwrap();
    kubelet.sync_pod(&pod).await.unwrap();
    let pod: Pod = storage.get(key).await.unwrap();
    let ready = pod
        .status
        .and_then(|s| s.container_statuses)
        .and_then(|c| c.into_iter().find(|c| c.name == "c"))
        .filter(|c| c.state.as_ref().is_some_and(|s| s.running.is_some()))
        .map(|c| c.ready);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    ready
}

/// `isContainerStarted` (prober_manager.go): a readiness probe that would
/// succeed does not make the container ready before its startup probe has.
#[test]
#[serial_test::serial]
fn readiness_waits_for_the_startup_probe() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(not_ready_until_started())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn not_ready_until_started() {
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
        "metadata": {"name": "p", "namespace": "ns", "uid": "u2"},
        "spec": {"nodeName": "node-test", "hostNetwork": true, "containers": [{
            "name": "c", "image": "x",
            "startupProbe": {"exec": {"command": ["true"]}},
            "readinessProbe": {"exec": {"command": ["true"]}}
        }]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    let runtime = &kubelet.runtime;
    runtime.start_pod(&pod).await.unwrap();
    runtime.add_probe_workers(&pod);

    let mut statuses = runtime.get_container_statuses(&pod).await.unwrap();
    runtime.apply_readiness(&pod, &mut statuses).await;
    assert_eq!(
        (statuses[0].started, statuses[0].ready),
        (Some(false), false)
    );

    // The probe workers read the published status.
    let mut published = pod.clone();
    published.status.as_mut().unwrap().container_statuses = Some(statuses.clone());
    assert!(runtime.check_liveness(&published).await.unwrap().is_empty());
    let mut statuses = runtime.get_container_statuses(&pod).await.unwrap();
    runtime.apply_readiness(&published, &mut statuses).await;
    // Readiness is disabled until `Started` is published (`doProbe`).
    published.status.as_mut().unwrap().container_statuses = Some(statuses.clone());
    runtime.apply_readiness(&published, &mut statuses).await;
    assert_eq!((statuses[0].started, statuses[0].ready), (Some(true), true));
}

/// A sidecar with a startup probe holds the pod Pending until the probe has
/// succeeded, so the probe must run in that phase too (worker.go).
#[test]
#[serial_test::serial]
fn a_sidecar_startup_probe_runs_while_the_pod_is_pending() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(sidecar_starts_and_pod_runs())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn sidecar_starts_and_pod_runs() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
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
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": "u3"},
        "spec": {"nodeName": "node-test", "hostNetwork": true,
            "initContainers": [{
                "name": "s", "image": "x", "restartPolicy": "Always",
                "startupProbe": {"exec": {"command": ["true"]}, "periodSeconds": 1}
            }],
            "containers": [{"name": "c", "image": "x"}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    let key = "/registry/pods/ns/p";
    storage.create(key, &pod).await.unwrap();

    let mut last = None;
    for _ in 0..6 {
        let pod: Pod = storage.get(key).await.unwrap();
        kubelet.sync_pod(&pod).await.unwrap();
        let status = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        let started = status
            .init_container_statuses
            .as_ref()
            .and_then(|c| c.first())
            .and_then(|c| c.started);
        last = Some((status.phase, started));
        if last == Some((Some(Phase::Running), Some(true))) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    }
    panic!("sidecar never started: {last:?}");
}
