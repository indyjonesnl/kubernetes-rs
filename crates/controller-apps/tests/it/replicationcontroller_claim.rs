//! RC adoption rechecks the live object first: the RC controller is the
//! ReplicaSet controller over adapters, so it claims through
//! `PodControllerRefManager.ClaimPods` with `RecheckDeletionTimestamp`
//! (pkg/controller/replicaset/replica_set.go:792-806).

use kubernetes_rs_common::resources::{Pod, ReplicationController};
use kubernetes_rs_controller_apps::replicationcontroller::ReplicationControllerController;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

fn rc(uid: &str) -> ReplicationController {
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "ReplicationController",
        "metadata": {"name": "web", "namespace": "default", "uid": uid},
        "spec": {
            "replicas": 1,
            "selector": {"app": "web"},
            "template": {
                "metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": "img"}]}
            }
        }
    }))
    .unwrap()
}

/// Sync `listed` against a store holding `live` and one matching orphan pod,
/// and return that pod afterwards.
async fn sync_with_orphan(
    listed: ReplicationController,
    live: ReplicationController,
) -> (kubernetes_rs_common::Result<()>, Pod) {
    let storage = Arc::new(MemoryStorage::new());
    let rc_key = build_key("replicationcontrollers", Some("default"), "web");
    storage.create(&rc_key, &live).await.unwrap();
    let pod_key = build_key("pods", Some("default"), "orphan");
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "orphan", "namespace": "default", "uid": "p1",
                     "labels": {"app": "web"}},
        "spec": {"containers": [{"name": "c", "image": "img"}]},
        "status": {"phase": "Running"}
    }))
    .unwrap();
    storage.create(&pod_key, &pod).await.unwrap();

    let controller = ReplicationControllerController::new(storage.clone(), 10);
    let result = controller.reconcile_rc(&listed).await.map(|_| ());
    (result, storage.get(&pod_key).await.unwrap())
}

#[tokio::test]
async fn adopts_a_matching_orphan() {
    let (result, pod) = sync_with_orphan(rc("u1"), rc("u1")).await;
    result.unwrap();
    let owners = pod.metadata.owner_references.unwrap();
    assert_eq!(owners.len(), 1);
    assert_eq!(owners[0].uid, "u1");
    assert_eq!(owners[0].kind, "ReplicationController");
    assert_eq!(owners[0].controller, Some(true));
    assert_eq!(owners[0].block_owner_deletion, Some(true));
}

#[tokio::test]
async fn does_not_adopt_once_the_live_rc_is_being_deleted() {
    let mut live = rc("u1");
    live.metadata.deletion_timestamp = Some(chrono::Utc::now());
    let (result, pod) = sync_with_orphan(rc("u1"), live).await;
    let err = result.unwrap_err().to_string();
    assert!(err.contains("has just been deleted"), "{err}");
    assert_eq!(pod.metadata.owner_references, None);
}

#[tokio::test]
async fn does_not_adopt_for_a_recreated_rc() {
    let (result, pod) = sync_with_orphan(rc("u1"), rc("u2")).await;
    let err = result.unwrap_err().to_string();
    assert!(err.contains("is gone: got uid u2, wanted u1"), "{err}");
    assert_eq!(pod.metadata.owner_references, None);
}
