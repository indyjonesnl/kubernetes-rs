//! A pod event whose handler could not read the controller is not lost.
//! Upstream's handlers read the informer's indexer
//! (`resolveControllerRef`, `getPodReplicaSets`,
//! pkg/controller/replicaset/replica_set.go:289-321), which cannot fail.

use kubernetes_rs_controller_apps::replicaset::ReplicaSetController;
use kubernetes_rs_controller_support::pod_informer::SharedPodInformer;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, WatchEvent, WorkQueue};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

fn replicaset() -> Value {
    json!({"apiVersion": "apps/v1", "kind": "ReplicaSet",
           "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
           "spec": {"selector": {"matchLabels": {"app": "web"}},
                    "template": {"metadata": {"labels": {"app": "web"}},
                                 "spec": {"containers": [{"name": "c", "image": "i"}]}}}})
}

fn pod_added(owners: Value) -> WatchEvent {
    let pod = json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web-1", "namespace": "default", "uid": "p1",
                     "resourceVersion": "1", "labels": {"app": "web"},
                     "ownerReferences": owners},
        "spec": {"containers": [{"name": "c", "image": "i"}]}});
    WatchEvent::Added("/registry/pods/default/web-1".into(), pod.to_string())
}

/// Deliver a pod add while the ReplicaSet cannot be read, then let the read
/// succeed: the ReplicaSet must still be queued.
async fn queued_after_a_failed_read(owners: Value) {
    let storage = Arc::new(MemoryStorage::new());
    let key = build_key("replicasets", Some("default"), "web");
    // Unreadable as a ReplicaSet: the handler's read fails.
    let _: Value = storage.create(&key, &json!({"spec": 3})).await.unwrap();
    let informer = Arc::new(SharedPodInformer::new(
        storage.clone(),
        Duration::from_secs(3600),
    ));
    let queue = WorkQueue::new();
    informer
        .add_event_handler(
            Arc::new(ReplicaSetController::new(storage.clone(), 1)),
            queue.clone(),
        )
        .await;

    informer.on_event(&pod_added(owners)).await;
    assert_eq!(queue.len().await, 0);
    storage.update_raw(&key, &replicaset()).await.unwrap();

    let queued = tokio::time::timeout(Duration::from_secs(5), queue.get())
        .await
        .expect("the ReplicaSet is queued once it can be read");
    assert_eq!(queued.as_deref(), Some("replicasets/default/web"));
}

#[tokio::test]
async fn an_owned_pods_add_survives_a_failed_read() {
    queued_after_a_failed_read(json!([{"apiVersion": "apps/v1", "kind": "ReplicaSet",
        "name": "web", "uid": "u1", "controller": true}]))
    .await;
}

#[tokio::test]
async fn an_orphan_pods_add_survives_a_failed_list() {
    queued_after_a_failed_read(json!([])).await;
}
