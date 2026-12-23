//! `scheduler_event_handling_duration_seconds` from the pod and node handlers
//! (`pkg/scheduler/eventhandlers.go:53-98,100-103,245-246,321-328,362-364,
//! 402-403,429-468,472-473`), driven through the relist.

use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::metrics::metrics;
use kubernetes_rs_scheduler::queue::events::{
    node_scheduling_properties_change, pod_scheduling_properties_change, ActionType, ClusterEvent,
    EventResource, EVENT_ASSIGNED_POD_ADD, EVENT_ASSIGNED_POD_DELETE, EVENT_UNSCHEDULED_POD_ADD,
    EVENT_UNSCHEDULED_POD_DELETE, EVENT_UNSCHEDULED_POD_UPDATE,
};
use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
use kubernetes_rs_scheduler::scheduler::{Scheduler, SeenObjects};
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

fn count(evt: &ClusterEvent) -> u64 {
    metrics()
        .event_handling_latency
        .with_label_values(&[evt.label().as_str()])
        .get_sample_count()
}

fn counts(events: &[ClusterEvent]) -> Vec<u64> {
    events.iter().map(count).collect()
}

/// Every label gained an observation. The histogram is process-global, so
/// other tests of this binary may add their own.
fn assert_observed(step: &str, events: &[ClusterEvent], before: &[u64]) {
    assert!(!events.is_empty(), "{step}: no events to check");
    for (evt, before) in events.iter().zip(before) {
        assert!(count(evt) > *before, "{step}: {} not observed", evt.label());
    }
}

fn pod(name: &str, node: Option<&str>) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": format!("uid-{name}")},
        "spec": {"nodeName": node, "containers": [{"name": "c", "image": "i"}]}
    }))
    .unwrap()
}

fn node() -> Node {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"}
    }))
    .unwrap()
}

#[tokio::test]
async fn pod_and_node_handlers_observe_event_handling_latency() {
    let storage = Arc::new(MemoryStorage::new());
    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());
    // Without `start_informers`, `resync` lists the storage directly.
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    let mut seen = SeenObjects::default();
    let node_key = build_key("nodes", None, "n1");
    let pending_key = build_key("pods", Some("default"), "pending");
    let bound_key = build_key("pods", Some("default"), "bound");

    let adds = [
        ClusterEvent::new(EventResource::Node, ActionType::ADD),
        EVENT_UNSCHEDULED_POD_ADD,
        EVENT_ASSIGNED_POD_ADD,
    ];
    let before = counts(&adds);
    let old_node: Node = storage.create(&node_key, &node()).await.unwrap();
    let old_pending: Pod = storage
        .create(&pending_key, &pod("pending", None))
        .await
        .unwrap();
    let old_bound: Pod = storage
        .create(&bound_key, &pod("bound", Some("n1")))
        .await
        .unwrap();
    scheduler.resync(&queue, &mut seen).await;
    assert_observed("add", &adds, &before);

    let labels = Some([("zone".to_string(), "a".to_string())].into());
    let mut new_node = old_node.clone();
    new_node.metadata.labels = labels.clone();
    let mut new_pending = old_pending.clone();
    new_pending.metadata.labels = labels.clone();
    let mut new_bound = old_bound.clone();
    new_bound.metadata.labels = labels;
    let mut updates = vec![EVENT_UNSCHEDULED_POD_UPDATE];
    updates.extend(node_scheduling_properties_change(&new_node, &old_node));
    updates.extend(pod_scheduling_properties_change(&new_pending, &old_pending));
    updates.extend(pod_scheduling_properties_change(&new_bound, &old_bound));
    let before = counts(&updates);
    storage.update(&node_key, &new_node).await.unwrap();
    storage.update(&pending_key, &new_pending).await.unwrap();
    storage.update(&bound_key, &new_bound).await.unwrap();
    scheduler.resync(&queue, &mut seen).await;
    assert_observed("update", &updates, &before);

    let deletes = [
        ClusterEvent::new(EventResource::Node, ActionType::DELETE),
        EVENT_UNSCHEDULED_POD_DELETE,
        EVENT_ASSIGNED_POD_DELETE,
    ];
    let before = counts(&deletes);
    storage.delete(&pending_key).await.unwrap();
    storage.delete(&bound_key).await.unwrap();
    storage.delete(&node_key).await.unwrap();
    scheduler.resync(&queue, &mut seen).await;
    assert_observed("delete", &deletes, &before);
}
