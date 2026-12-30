//! The kubelet talks to the api-server through three clients, each with its
//! own limiter: the API client (`kubeAPIQPS`/`kubeAPIBurst`), the event client
//! (`eventRecordQPS`/`eventBurst`) and an unthrottled heartbeat client for node
//! status and lease updates (`cmd/kubelet/app/server.go:685-735, 1092-1098`;
//! `kubelet_node_status.go` `tryUpdateNodeStatus` uses `kl.heartbeatClient`,
//! `recordEvent` the event client, `registerWithAPIServer` the API client).
//!
//! The three backends here are distinct memory stores, so where a write lands
//! shows which client it went through.

use std::sync::Arc;

use kubernetes_rs_common::resources::{EventSource, EventType, Node, ObjectReference};
use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_storage::{build_key, Storage, StorageBackend};

struct T {
    kubelet: Kubelet,
    api: Arc<StorageBackend>,
    events: Arc<StorageBackend>,
    heartbeat: Arc<StorageBackend>,
    _dir: tempfile::TempDir,
    _server: tokio::task::JoinHandle<()>,
}

/// Callers must be `#[serial_test::serial]`: the CRI endpoint is read from the
/// process environment by `Kubelet::new`.
async fn new_test_kubelet(split: bool) -> T {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let api = Arc::new(StorageBackend::new_memory());
    let events = Arc::new(StorageBackend::new_memory());
    let heartbeat = Arc::new(StorageBackend::new_memory());
    let mut kubelet = Kubelet::new(
        "node-test".into(),
        api.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    if split {
        kubelet = kubelet
            .with_event_storage(Some(events.clone()))
            .with_heartbeat_storage(Some(heartbeat.clone()));
    }
    T {
        kubelet,
        api,
        events,
        heartbeat,
        _dir: dir,
        _server: server,
    }
}

fn event_count(s: &StorageBackend) -> usize {
    futures::executor::block_on(async {
        s.list::<serde_json::Value>("/registry/events/")
            .await
            .map(|v| v.len())
            .unwrap_or(0)
    })
}

#[serial_test::serial]
#[tokio::test]
async fn without_a_split_every_client_is_the_one_backend() {
    let t = new_test_kubelet(false).await;
    assert!(Arc::ptr_eq(&t.kubelet.event_storage, &t.kubelet.storage));
    assert!(Arc::ptr_eq(
        &t.kubelet.heartbeat_storage,
        &t.kubelet.storage
    ));
    // `None` leaves the defaults alone (standalone storage mode).
    let k = t
        .kubelet
        .with_event_storage(None)
        .with_heartbeat_storage(None);
    assert!(Arc::ptr_eq(&k.event_storage, &k.storage));
    assert!(Arc::ptr_eq(&k.heartbeat_storage, &k.storage));
}

#[serial_test::serial]
#[tokio::test]
async fn node_events_go_through_the_event_client() {
    let t = new_test_kubelet(true).await;
    assert!(Arc::ptr_eq(&t.kubelet.event_storage, &t.events));
    let node_ref = ObjectReference {
        kind: Some("Node".into()),
        name: Some("node-test".into()),
        ..Default::default()
    };
    t.kubelet
        .node_event_recorder
        .event(
            &node_ref,
            &EventSource {
                component: "kubelet".into(),
                host: Some("node-test".into()),
            },
            EventType::Normal,
            "Starting",
            "Starting kubelet.",
        )
        .await
        .unwrap();
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(event_count(&t.events), 1, "the event client carried it");
    assert_eq!(event_count(&t.api), 0, "not the API client");
    assert_eq!(event_count(&t.heartbeat), 0, "not the heartbeat client");
}

#[serial_test::serial]
#[tokio::test]
async fn node_status_is_read_and_patched_through_the_heartbeat_client() {
    let t = new_test_kubelet(true).await;
    // `registerWithAPIServer` uses the API client.
    t.kubelet.register_node().await.unwrap();
    let key = build_key("nodes", None, "node-test");
    let registered: Node = t.api.get(&key).await.unwrap();
    assert!(t.heartbeat.get::<Node>(&key).await.is_err());

    // `tryUpdateNodeStatus` reads the node through the heartbeat client: it is
    // not there yet, so the update fails rather than falling back to the API
    // client.
    assert!(t.kubelet.update_node_status().await.is_err());

    // Once the heartbeat backend has the node, the status update lands there
    // and the API backend's copy is left alone.
    t.heartbeat.create(&key, &registered).await.unwrap();
    t.kubelet.update_node_status().await.unwrap();
    let heartbeat_node: Node = t.heartbeat.get(&key).await.unwrap();
    let api_node: Node = t.api.get(&key).await.unwrap();
    assert!(
        heartbeat_node
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .is_some_and(|c| !c.is_empty()),
        "node status was written to the heartbeat backend"
    );
    assert_eq!(
        api_node.metadata.resource_version, registered.metadata.resource_version,
        "the API backend was not written by the status update"
    );
}

fn node_ref() -> ObjectReference {
    ObjectReference {
        kind: Some("Node".into()),
        name: Some("node-test".into()),
        ..Default::default()
    }
}

async fn record(k: &Kubelet) {
    k.event_recorder
        .get()
        .event(
            &node_ref(),
            &EventSource {
                component: "kubelet".into(),
                host: Some("node-test".into()),
            },
            EventType::Normal,
            "Starting",
            "Starting kubelet.",
        )
        .await
        .unwrap();
}

/// `kubeDeps.Recorder` is built from the event client (`makeEventRecorder`,
/// `cmd/kubelet/app/server.go:565-581`), so the recorder the components share
/// writes through the event client once `with_event_storage` has run.
#[serial_test::serial]
#[tokio::test]
async fn the_shared_recorder_goes_through_the_event_client() {
    let t = new_test_kubelet(true).await;
    record(&t.kubelet).await;
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(event_count(&t.events), 1, "the event client carried it");
    assert_eq!(event_count(&t.api), 0, "not the API client");
}

/// Without a separate event client the shared recorder writes to the API
/// backend, as before.
#[serial_test::serial]
#[tokio::test]
async fn without_a_split_the_shared_recorder_uses_the_api_backend() {
    let t = new_test_kubelet(false).await;
    record(&t.kubelet).await;
    // The recorder queues: let its sink write.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(event_count(&t.api), 1);
    assert_eq!(event_count(&t.events), 0);
}

/// The volume manager and the pod certificate manager hold the kubelet's one
/// recorder (`NewVolumeManager` `kubelet.go:996-1006`, `NewIssuingManager`
/// `:956-960`), so their events follow it to the event client.
#[serial_test::serial]
#[tokio::test]
async fn volume_and_certificate_managers_share_the_kubelet_recorder() {
    let t = new_test_kubelet(true).await;
    let volumes = t.kubelet.runtime.volumes.as_ref().expect("volume manager");
    let held = volumes
        .shared_event_recorder()
        .expect("the volume manager holds the shared recorder");
    assert!(Arc::ptr_eq(held, &t.kubelet.event_recorder));
    if let Some(issuing) = &t.kubelet.pod_certificate_issuing {
        let held = issuing.recorder.as_ref().expect("issuing recorder");
        assert!(Arc::ptr_eq(held, &t.kubelet.event_recorder));
    }
}
