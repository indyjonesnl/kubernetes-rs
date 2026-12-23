//! The node lifecycle controller's events: `monitorNodeHealth`
//! (pkg/controller/nodelifecycle/node_lifecycle_controller.go:687-757) and
//! `MarkPodsNotReady` (pkg/controller/util/node/controller_utils.go:120-160).

use chrono::Duration;
use kubernetes_rs_common::resources::{Event, Node, Pod};
use kubernetes_rs_controller_node::node::NodeController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

/// Every event as `(kind, name, type, reason, message)`, sorted.
async fn events(storage: &MemoryStorage) -> Vec<[String; 5]> {
    let events: Vec<Event> = storage.list(&build_prefix("events", None)).await.unwrap();
    let mut events: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.source.component, "node-controller");
            [
                e.involved_object.kind.unwrap_or_default(),
                e.involved_object.name.unwrap_or_default(),
                format!("{:?}", e.event_type),
                e.reason,
                e.message,
            ]
        })
        .collect();
    events.sort();
    events
}

fn event(kind: &str, name: &str, event_type: &str, reason: &str, message: &str) -> [String; 5] {
    [kind, name, event_type, reason, message].map(str::to_string)
}

async fn create_node(storage: &MemoryStorage) {
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "node-uid"},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .unwrap();
    storage
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
}

fn registered() -> [String; 5] {
    event(
        "Node",
        "n1",
        "Normal",
        "RegisteredNode",
        "Node n1 event: Registered Node n1 in Controller",
    )
}

#[tokio::test]
async fn adding_and_removing_a_node_records_events() {
    let storage = Arc::new(MemoryStorage::new());
    let controller = NodeController::new(storage.clone());
    create_node(&storage).await;
    controller.monitor_node_health().await.unwrap();
    controller.monitor_node_health().await.unwrap();
    assert_eq!(events(&storage).await, [registered()]);

    storage
        .delete(&build_key("nodes", None, "n1"))
        .await
        .unwrap();
    controller.monitor_node_health().await.unwrap();
    assert_eq!(
        events(&storage).await,
        [
            registered(),
            event(
                "Node",
                "n1",
                "Normal",
                "RemovingNode",
                "Node n1 event: Removing Node n1 from Controller",
            ),
        ]
    );
}

#[tokio::test]
async fn a_node_going_not_ready_is_reported_on_the_node_and_its_pods() {
    let storage = Arc::new(MemoryStorage::new());
    let controller = NodeController::new(storage.clone());
    create_node(&storage).await;
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web", "namespace": "default", "uid": "pod-uid"},
        "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i"}]},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]}
    }))
    .unwrap();
    storage
        .create(&build_key("pods", Some("default"), "web"), &pod)
        .await
        .unwrap();

    controller.seed_first_seen_for_test("n1");
    controller.monitor_node_health().await.unwrap();
    controller.advance_clock_for_test(Duration::seconds(3600));
    controller.monitor_node_health().await.unwrap();
    controller.monitor_node_health().await.unwrap();

    assert_eq!(
        events(&storage).await,
        [
            event(
                "Node",
                "n1",
                "Normal",
                "NodeNotReady",
                "Node n1 status is now: NodeNotReady",
            ),
            registered(),
            event("Pod", "web", "Warning", "NodeNotReady", "Node is not ready"),
        ]
    );
}
