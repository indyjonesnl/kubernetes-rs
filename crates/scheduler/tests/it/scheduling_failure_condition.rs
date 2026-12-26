//! `handleSchedulingFailure` (pkg/scheduler/schedule_one.go:1093-1112): every
//! failed cycle records `FailedScheduling` and patches the pod's
//! `PodScheduled` condition.

use kubernetes_rs_common::resources::{Event, Node, Pod, PodCondition};
use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::{build_key, build_prefix, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

async fn create_node(storage: &MemoryStorage, cpu: &str) {
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "n1-uid"},
        "status": {"allocatable": {"cpu": cpu, "memory": "8Gi", "pods": "110"}}
    }))
    .unwrap();
    storage
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
}

async fn create_pod(storage: &MemoryStorage, name: &str, spec: serde_json::Value) {
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default", "uid": format!("{name}-uid"),
                     "generation": 3},
        "spec": spec,
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    storage
        .create(&build_key("pods", Some("default"), name), &pod)
        .await
        .unwrap();
}

fn requesting(cpu: &str, priority: i32) -> serde_json::Value {
    json!({"priority": priority, "containers": [
        {"name": "c", "image": "i", "resources": {"requests": {"cpu": cpu}}}
    ]})
}

/// One cycle for `default/p`: the pod afterwards, and its events.
async fn schedule(storage: &Arc<MemoryStorage>) -> (Pod, Vec<Event>) {
    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    scheduler
        .try_schedule_pod(&queue, "pods/default/p")
        .await
        .unwrap();
    // The recorder writes in the background.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let pod = storage
        .get(&build_key("pods", Some("default"), "p"))
        .await
        .unwrap();
    let mut events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    events.retain(|e| e.reason == "FailedScheduling");
    (pod, events)
}

fn scheduled_condition(pod: &Pod) -> PodCondition {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|c| c.iter().find(|c| c.condition_type == "PodScheduled"))
        .cloned()
        .expect("PodScheduled condition")
}

fn assert_unschedulable(pod: &Pod, events: &[Event], message: &str) {
    let condition = scheduled_condition(pod);
    assert_eq!(condition.status, "False");
    assert_eq!(condition.reason.as_deref(), Some("Unschedulable"));
    assert_eq!(condition.message.as_deref(), Some(message));
    assert_eq!(condition.observed_generation, Some(3));
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].message, message);
}

#[tokio::test]
async fn a_pod_that_fits_no_node_is_marked_unschedulable() {
    let storage = Arc::new(MemoryStorage::new());
    create_node(&storage, "1").await;
    create_pod(&storage, "p", requesting("2", 0)).await;

    let (pod, events) = schedule(&storage).await;

    // `FitError.Error()` (framework/types.go:806-858) appends the PostFilter
    // status message: DynamicResources' reason, then DefaultPreemption's
    // (framework.go:1080-1123). A request above the node's allocatable is
    // UnschedulableAndUnresolvable, so no node is a preemption candidate.
    assert_unschedulable(
        &pod,
        &events,
        "0/1 nodes are available: 1 Insufficient cpu. no new claims to deallocate, \
         preemption: 0/1 nodes are available: 1 Preemption is not helpful for scheduling.",
    );
}

/// `SelectVictimsOnNode` with no lower-priority pod
/// (default_preemption.go:246).
#[tokio::test]
async fn a_node_without_victims_is_reported_by_preemption() {
    let storage = Arc::new(MemoryStorage::new());
    create_node(&storage, "1").await;
    let mut holder = requesting("1", 100);
    holder["nodeName"] = json!("n1");
    create_pod(&storage, "holder", holder).await;
    create_pod(&storage, "p", requesting("1", 0)).await;

    let (pod, events) = schedule(&storage).await;

    assert_unschedulable(
        &pod,
        &events,
        "0/1 nodes are available: 1 Insufficient cpu. no new claims to deallocate, \
         preemption: 0/1 nodes are available: 1 No preemption victims found for incoming pod.",
    );
}

/// `PodEligibleToPreemptOthers` (default_preemption.go:317-320).
#[tokio::test]
async fn a_pod_that_never_preempts_says_so() {
    let storage = Arc::new(MemoryStorage::new());
    create_node(&storage, "1").await;
    let mut spec = requesting("2", 0);
    spec["preemptionPolicy"] = json!("Never");
    create_pod(&storage, "p", spec).await;

    let (pod, events) = schedule(&storage).await;

    assert_unschedulable(
        &pod,
        &events,
        "0/1 nodes are available: 1 Insufficient cpu. no new claims to deallocate, \
         preemption: not eligible due to preemptionPolicy=Never.",
    );
}

/// `ErrNoNodesAvailable` (schedule_one.go:154-157).
#[tokio::test]
async fn a_cluster_without_nodes_marks_the_pod_unschedulable() {
    let storage = Arc::new(MemoryStorage::new());
    create_pod(&storage, "p", requesting("1", 0)).await;

    let (pod, events) = schedule(&storage).await;

    assert_unschedulable(&pod, &events, "no nodes available to schedule pods");
}

/// A nominating PostFilter still ends in `handleSchedulingFailure`.
#[tokio::test]
async fn a_preempting_pod_is_marked_unschedulable_and_nominated() {
    let storage = Arc::new(MemoryStorage::new());
    create_node(&storage, "1").await;
    let mut victim = requesting("1", 1);
    victim["nodeName"] = json!("n1");
    create_pod(&storage, "victim", victim).await;
    create_pod(&storage, "p", requesting("1", 100)).await;

    let (pod, events) = schedule(&storage).await;

    assert_unschedulable(
        &pod,
        &events,
        "0/1 nodes are available: 1 Insufficient cpu.",
    );
    let nominated = pod.status.and_then(|s| s.nominated_node_name);
    assert_eq!(nominated.as_deref(), Some("n1"));
}
