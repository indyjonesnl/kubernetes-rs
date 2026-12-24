//! `Scheduler.skipPodSchedule` (pkg/scheduler/schedule_one.go:399-419): a pod
//! that is being deleted, or already assumed, gets no scheduling cycle.

use kubernetes_rs_common::resources::{Event, Node, Pod};
use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::{build_key, build_prefix, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

async fn cluster(pod: serde_json::Value) -> (Arc<MemoryStorage>, Pod) {
    let storage = Arc::new(MemoryStorage::new());
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "n1-uid"},
        "status": {"allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"}}
    }))
    .unwrap();
    storage
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
    let pod: Pod = serde_json::from_value(pod).unwrap();
    let pod: Pod = storage
        .create(&build_key("pods", Some("default"), "p"), &pod)
        .await
        .unwrap();
    (storage, pod)
}

fn pending_pod(metadata_extra: serde_json::Value) -> serde_json::Value {
    let mut metadata = json!({"name": "p", "namespace": "default", "uid": "p-uid"});
    metadata
        .as_object_mut()
        .unwrap()
        .extend(metadata_extra.as_object().unwrap().clone());
    json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": metadata,
        "spec": {"containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": "Pending"}
    })
}

async fn schedule(storage: &Arc<MemoryStorage>, scheduler: &Scheduler<MemoryStorage>) -> Pod {
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    scheduler
        .try_schedule_pod(&queue, "pods/default/p")
        .await
        .unwrap();
    storage
        .get(&build_key("pods", Some("default"), "p"))
        .await
        .unwrap()
}

fn node_name(pod: &Pod) -> Option<&str> {
    pod.spec.as_ref().and_then(|s| s.node_name.as_deref())
}

#[tokio::test]
async fn a_deleting_pod_is_not_scheduled() {
    let (storage, _) = cluster(pending_pod(json!({
        "deletionTimestamp": "2026-01-01T00:00:00Z",
        "finalizers": ["example.com/keep"]
    })))
    .await;
    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());

    let pod = schedule(&storage, &scheduler).await;

    assert_eq!(node_name(&pod), None);
    // The recorder writes in the background.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].reason, "FailedScheduling");
    assert_eq!(events[0].message, "skip schedule deleting pod: default/p");
}

#[tokio::test]
async fn an_assumed_pod_is_not_scheduled_again() {
    let (storage, pod) = cluster(pending_pod(json!({}))).await;
    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());
    let mut assumed = pod.clone();
    assumed.spec.as_mut().unwrap().node_name = Some("n1".to_string());
    scheduler.cache.assume_pod(&assumed).unwrap();

    let pod = schedule(&storage, &scheduler).await;

    assert_eq!(node_name(&pod), None);
}
