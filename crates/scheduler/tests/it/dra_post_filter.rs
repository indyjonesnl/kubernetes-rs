//! `RunPostFilterPlugins` (framework.go:1080-1125) runs DynamicResources
//! before DefaultPreemption: a pod that fits nowhere because of an allocated
//! claim gets the claim deallocated (dynamicresources.go:777-830).

use kubernetes_rs_common::resources::{Node, Pod, ResourceClaim};
use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn failed_cycle_deallocates_the_claim_no_node_can_use() {
    let storage = Arc::new(MemoryStorage::new());
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "n1-uid", "labels": {"kubernetes.io/hostname": "n1"}},
        "status": {"allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"}}
    }))
    .unwrap();
    let claim: ResourceClaim = serde_json::from_value(json!({
        "apiVersion": "resource.k8s.io/v1", "kind": "ResourceClaim",
        "metadata": {"name": "c", "namespace": "default", "uid": "c-uid"},
        "spec": {"devices": {}},
        "status": {"allocation": {"devices": {}, "nodeSelector": {"nodeSelectorTerms": [
            {"matchExpressions": [
                {"key": "kubernetes.io/hostname", "operator": "In", "values": ["gone"]}
            ]}
        ]}}}
    }))
    .unwrap();
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "p-uid"},
        "spec": {"containers": [{"name": "c", "image": "i"}],
                 "resourceClaims": [{"name": "r", "resourceClaimName": "c"}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    storage
        .create(&build_key("nodes", None, "n1"), &node)
        .await
        .unwrap();
    let claim_key = build_key("resourceclaims", Some("default"), "c");
    storage.create(&claim_key, &claim).await.unwrap();
    let pod_key = build_key("pods", Some("default"), "p");
    storage.create(&pod_key, &pod).await.unwrap();

    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    scheduler
        .try_schedule_pod(&queue, "pods/default/p")
        .await
        .unwrap();

    let claim: ResourceClaim = storage.get(&claim_key).await.unwrap();
    assert!(
        claim.status.and_then(|s| s.allocation).is_none(),
        "the allocation is still there"
    );
}
