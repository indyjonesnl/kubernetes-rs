//! `rolloutRecreate` (pkg/controller/deployment/recreate.go): no new pods
//! while old ones run, `oldPodsRunning` included.

use kubernetes_rs_controller_manager::controllers::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

async fn create(storage: &MemoryStorage, resource: &str, object: Value) {
    let name = object["metadata"]["name"].as_str().unwrap().to_string();
    let _: Value = storage
        .create(&build_key(resource, Some("ns"), &name), &object)
        .await
        .unwrap();
}

fn replicaset(name: &str, image: &str, replicas: i32, status_replicas: i32) -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "ReplicaSet",
        "metadata": {"name": name, "namespace": "ns", "uid": format!("{name}-uid"),
            "labels": {"app": "web"},
            "ownerReferences": [{"apiVersion": "apps/v1", "kind": "Deployment",
                "name": "web", "uid": "web-uid", "controller": true}]},
        "spec": {"replicas": replicas, "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": image}]}}},
        "status": {"replicas": status_replicas}
    })
}

/// A Recreate Deployment on image `new`, its old ReplicaSet, and optionally a
/// pod of that ReplicaSet in `phase`, terminating if `deleting`.
async fn seed(
    old: Value,
    pod: Option<(&str, bool)>,
) -> (Arc<MemoryStorage>, DeploymentController<MemoryStorage>) {
    let storage = Arc::new(MemoryStorage::new());
    create(
        &storage,
        "deployments",
        json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "web", "namespace": "ns", "uid": "web-uid", "generation": 1},
            "spec": {"replicas": 1, "strategy": {"type": "Recreate"},
                "selector": {"matchLabels": {"app": "web"}},
                "template": {"metadata": {"labels": {"app": "web"}},
                    "spec": {"containers": [{"name": "c", "image": "new"}]}}}
        }),
    )
    .await;
    create(&storage, "replicasets", old).await;
    if let Some((phase, deleting)) = pod {
        let mut pod = json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "ns", "labels": {"app": "web"},
                "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet",
                    "name": "web-old", "uid": "web-old-uid", "controller": true}]},
            "spec": {"containers": [{"name": "c", "image": "old"}]},
            "status": {"phase": phase}
        });
        if deleting {
            pod["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
        }
        create(&storage, "pods", pod).await;
    }
    let controller = DeploymentController::new(storage.clone(), 10);
    (storage, controller)
}

/// The replica counts of the ReplicaSets after `syncs` reconciles, by image.
async fn sync(
    storage: &MemoryStorage,
    controller: &DeploymentController<MemoryStorage>,
    syncs: usize,
) -> Vec<(String, i64)> {
    for _ in 0..syncs {
        controller.reconcile_all().await.unwrap();
    }
    let sets: Vec<Value> = storage.list("/registry/replicasets/ns/").await.unwrap();
    let mut sets: Vec<(String, i64)> = sets
        .iter()
        .map(|rs| {
            (
                rs["spec"]["template"]["spec"]["containers"][0]["image"]
                    .as_str()
                    .unwrap()
                    .to_string(),
                rs["spec"]["replicas"].as_i64().unwrap_or(0),
            )
        })
        .collect();
    sets.sort();
    sets
}

fn old_only() -> Vec<(String, i64)> {
    vec![("old".to_string(), 0)]
}

fn rolled_out() -> Vec<(String, i64)> {
    vec![("new".to_string(), 1), ("old".to_string(), 0)]
}

#[tokio::test]
async fn terminating_old_pod_holds_back_the_new_replicaset() {
    let (s, c) = seed(replicaset("web-old", "old", 0, 0), Some(("Running", true))).await;
    assert_eq!(sync(&s, &c, 2).await, old_only());
}

#[tokio::test]
async fn pods_of_a_scaled_down_replicaset_hold_back_later_syncs() {
    let (s, c) = seed(replicaset("web-old", "old", 1, 0), Some(("Running", false))).await;
    assert_eq!(sync(&s, &c, 3).await, old_only());
}

/// `TestOldPodsRunning`: "old RSs without pods but with non-zero status
/// replicas".
#[tokio::test]
async fn old_status_replicas_hold_back_the_new_replicaset() {
    let (s, c) = seed(replicaset("web-old", "old", 0, 1), None).await;
    assert_eq!(sync(&s, &c, 2).await, old_only());
}

#[tokio::test]
async fn terminal_old_pods_do_not_hold_back_the_new_replicaset() {
    for phase in ["Succeeded", "Failed"] {
        let (s, c) = seed(replicaset("web-old", "old", 0, 0), Some((phase, false))).await;
        assert_eq!(sync(&s, &c, 1).await, rolled_out(), "{phase}");
    }
}

/// An existing new ReplicaSet (a rollback) is not scaled up before the old one
/// is gone.
#[tokio::test]
async fn existing_new_replicaset_waits_for_old_pods() {
    let (s, c) = seed(replicaset("web-old", "old", 1, 1), Some(("Running", false))).await;
    create(&s, "replicasets", replicaset("web-new", "new", 0, 0)).await;
    assert_eq!(
        sync(&s, &c, 3).await,
        vec![("new".to_string(), 0), ("old".to_string(), 0)]
    );
}
