//! The DaemonSet controller's events (pkg/controller/daemon/daemon_controller.go
//! and the `RealPodControl` it records through, controller_utils.go).

use crate::statefulset_events::CreateFailingStorage;
use kubernetes_rs_common::resources::{DaemonSet, Event, Node, Pod};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_controller_apps::daemonset::DaemonSetController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

fn daemonset(selector: serde_json::Value) -> DaemonSet {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": {"name": "agent", "namespace": "default", "uid": "u1"},
        "spec": {"selector": selector,
                 "template": {"metadata": {"labels": {"app": "agent"}},
                              "spec": {"containers": [{"name": "c", "image": "i"}]}}}
    }))
    .unwrap()
}

/// The set's events as `(type, reason, message)`, sorted by reason.
async fn events(storage: &CreateFailingStorage) -> Vec<(String, String, String)> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    let mut events: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.involved_object.kind.as_deref(), Some("DaemonSet"));
            assert_eq!(e.involved_object.name.as_deref(), Some("agent"));
            assert_eq!(e.source.component, "daemonset-controller");
            (format!("{:?}", e.event_type), e.reason, e.message)
        })
        .collect();
    events.sort_by(|a, b| a.1.cmp(&b.1));
    events
}

async fn setup(
    failing: Option<&'static str>,
    failing_delete: Option<&'static str>,
) -> Arc<CreateFailingStorage> {
    let storage = Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing,
        exists: false,
        failing_delete,
        forbidden: None,
    });
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"}
    }))
    .unwrap();
    storage
        .inner
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
    storage
}

async fn sync(storage: &Arc<CreateFailingStorage>, set: DaemonSet) -> bool {
    let key = build_key("daemonsets", Some("default"), "agent");
    let mut stored: DaemonSet = match storage.get(&key).await {
        Ok(stored) => stored,
        Err(_) => storage.create(&key, &set).await.unwrap(),
    };
    DaemonSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await
        .is_ok()
}

fn matching() -> serde_json::Value {
    json!({"matchLabels": {"app": "agent"}})
}

async fn only_pod(storage: &CreateFailingStorage) -> Pod {
    let mut pods: Vec<Pod> = storage
        .list(&build_prefix("pods", Some("default")))
        .await
        .unwrap();
    assert_eq!(pods.len(), 1);
    pods.remove(0)
}

async fn finish_pod(storage: &CreateFailingStorage, phase: Phase) -> String {
    let mut pod = only_pod(storage).await;
    pod.status.get_or_insert_default().phase = Some(phase);
    let name = pod.metadata.name.clone();
    storage
        .update(&build_key("pods", Some("default"), &name), &pod)
        .await
        .unwrap();
    name
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn a_failed_daemon_pod_is_reported_and_its_deletion_recorded() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(matching())).await);
    let name = only_pod(&storage).await.metadata.name;
    assert_eq!(
        events(&storage).await,
        [event(
            "Normal",
            "SuccessfulCreate",
            &format!("Created pod: {name}")
        )]
    );

    finish_pod(&storage, Phase::Failed).await;
    sync(&storage, daemonset(matching())).await;
    let events = events(&storage).await;
    assert!(events.contains(&event(
        "Warning",
        "FailedDaemonPod",
        &format!("Found failed daemon pod default/{name} on node n1, will try to kill it")
    )));
    assert!(events.contains(&event(
        "Normal",
        "SuccessfulDelete",
        &format!("Deleted pod: {name}")
    )));
}

#[tokio::test]
async fn a_succeeded_daemon_pod_is_reported() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(matching())).await);
    let name = finish_pod(&storage, Phase::Succeeded).await;
    sync(&storage, daemonset(matching())).await;
    assert!(events(&storage).await.contains(&event(
        "Normal",
        "SucceededDaemonPod",
        &format!("Found succeeded daemon pod default/{name} on node n1, will try to delete it")
    )));
}

#[tokio::test]
async fn a_failed_pod_create_records_a_warning() {
    let storage = setup(Some("/registry/pods/"), None).await;
    assert!(!sync(&storage, daemonset(matching())).await);
    let events = events(&storage).await;
    assert_eq!(events.len(), 1, "{events:?}");
    let (kind, reason, message) = &events[0];
    assert_eq!(
        (kind.as_str(), reason.as_str()),
        ("Warning", "FailedCreate")
    );
    assert!(message.starts_with("Error creating: "), "{message}");
    assert!(message.contains("API server down"), "{message}");
}

/// A `NamespaceTerminatingCause` rejection is neither an event
/// (controller_utils.go:594) nor a sync error (daemon_controller.go:1033-1038).
#[tokio::test]
async fn a_create_rejected_by_a_terminating_namespace_records_no_event() {
    let storage = setup(Some("/registry/pods/"), None).await;
    let storage = Arc::new(CreateFailingStorage {
        inner: Arc::into_inner(storage).unwrap().inner,
        failing: Some("/registry/pods/"),
        exists: false,
        failing_delete: None,
        forbidden: Some(
            "unable to create new content in namespace default because it is being terminated",
        ),
    });
    assert!(sync(&storage, daemonset(matching())).await);
    assert_eq!(events(&storage).await, []);
}

#[tokio::test]
async fn a_failed_pod_delete_records_a_warning() {
    let storage = setup(None, Some("/registry/pods/")).await;
    assert!(sync(&storage, daemonset(matching())).await);
    finish_pod(&storage, Phase::Failed).await;
    assert!(!sync(&storage, daemonset(matching())).await);
    let events = events(&storage).await;
    assert!(
        events
            .iter()
            .any(|(kind, reason, message)| kind == "Warning"
                && reason == "FailedDelete"
                && message.starts_with("Error deleting: ")),
        "{events:?}"
    );
}

#[tokio::test]
async fn a_daemonset_selecting_all_pods_is_reported_and_not_synced() {
    let storage = setup(None, None).await;
    assert!(sync(&storage, daemonset(json!({}))).await);
    assert_eq!(
        events(&storage).await,
        [event(
            "Warning",
            "SelectingAll",
            "This daemon set is selecting all pods. A non-empty selector is required."
        )]
    );
}
