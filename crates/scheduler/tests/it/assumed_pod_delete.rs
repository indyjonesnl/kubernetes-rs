//! `TestDeletePod/delete assumed pod` (`pkg/scheduler/eventhandlers_test.go:
//! 1091`): the informer's copy of an assumed pod is still unassigned, so the
//! deletion takes `deletePodFromSchedulingQueue` (`eventhandlers.go:346-377`).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::queue::{priority_sort_less, PriorityQueue, PriorityQueueOptions};
use kubernetes_rs_scheduler::scheduler::{Scheduler, SeenObjects};
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn deleting_an_assumed_pod_forgets_it() {
    let storage = Arc::new(MemoryStorage::new());
    let scheduler =
        Scheduler::new_with_name(storage.clone(), 3600, "default-scheduler".to_string());
    // Without `start_informers`, `resync` lists the storage directly.
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    let mut seen = SeenObjects::default();
    let key = build_key("pods", Some("default"), "p");
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "uid-p"},
        "spec": {"containers": [{"name": "c", "image": "i"}]}
    }))
    .unwrap();
    let pod: Pod = storage.create(&key, &pod).await.unwrap();
    scheduler.resync(&queue, &mut seen).await;

    let mut assumed = pod.clone();
    assumed.spec.as_mut().unwrap().node_name = Some("n1".to_string());
    scheduler.cache.assume_pod(&assumed).unwrap();
    storage.delete(&key).await.unwrap();
    scheduler.resync(&queue, &mut seen).await;

    assert!(
        scheduler.cache.get_pod(&pod).is_err(),
        "the deleted assumed pod is still in the cache"
    );
}
