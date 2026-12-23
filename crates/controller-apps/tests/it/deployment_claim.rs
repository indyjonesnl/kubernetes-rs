//! `getReplicaSetsForDeployment` (pkg/controller/deployment/
//! deployment_controller.go:531-556): adopt and release through
//! `ReplicaSetControllerRefManager.ClaimReplicaSets`.

use kubernetes_rs_common::resources::{Deployment, ReplicaSet};
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;

fn deployment(uid: &str, selector: Value) -> Deployment {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "uid": uid},
        "spec": {
            "replicas": 0,
            "selector": selector,
            "template": {
                "metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": "img"}]}
            }
        }
    }))
    .unwrap()
}

fn replicaset(labels: Value, owner: Option<&str>) -> ReplicaSet {
    let mut rs = json!({
        "apiVersion": "apps/v1",
        "kind": "ReplicaSet",
        "metadata": {"name": "old", "namespace": "default", "uid": "r1", "labels": labels},
        "spec": {
            "replicas": 0,
            "selector": {"matchLabels": {"app": "web"}},
            "template": {
                "metadata": {"labels": {"app": "web"}},
                "spec": {"containers": [{"name": "c", "image": "older"}]}
            }
        }
    });
    if let Some(uid) = owner {
        rs["metadata"]["ownerReferences"] = json!([{
            "apiVersion": "apps/v1", "kind": "Deployment", "name": "web",
            "uid": uid, "controller": true, "blockOwnerDeletion": true
        }]);
    }
    serde_json::from_value(rs).unwrap()
}

fn web() -> Value {
    json!({"matchLabels": {"app": "web"}})
}

/// Sync `listed` against a store holding `live` and `rs`, and return the
/// ReplicaSet's owner UIDs afterwards.
async fn sync(
    listed: Deployment,
    live: Deployment,
    rs: ReplicaSet,
) -> (kubernetes_rs_common::Result<()>, Vec<String>) {
    let storage = Arc::new(MemoryStorage::new());
    let key = build_key("deployments", Some("default"), "web");
    storage.create(&key, &live).await.unwrap();
    let rs_key = build_key("replicasets", Some("default"), "old");
    storage.create(&rs_key, &rs).await.unwrap();

    let controller = DeploymentController::new(storage.clone(), 10);
    let result = controller.reconcile_deployment(&listed).await;
    let rs: ReplicaSet = storage.get(&rs_key).await.unwrap();
    let owners = rs.metadata.owner_references.unwrap_or_default();
    (result, owners.into_iter().map(|o| o.uid).collect())
}

#[tokio::test]
async fn adopts_a_matching_orphan() {
    let d = deployment("u1", web());
    let (result, owners) = sync(d.clone(), d, replicaset(json!({"app": "web"}), None)).await;
    result.unwrap();
    assert_eq!(owners, ["u1"]);
}

#[tokio::test]
async fn adopts_by_match_expressions() {
    let selector =
        json!({"matchExpressions": [{"key": "app", "operator": "In", "values": ["web"]}]});
    let d = deployment("u1", selector);
    let (result, owners) = sync(d.clone(), d, replicaset(json!({"app": "web"}), None)).await;
    result.unwrap();
    assert_eq!(owners, ["u1"]);
}

#[tokio::test]
async fn releases_a_replicaset_that_stopped_matching() {
    let d = deployment("u1", web());
    let rs = replicaset(json!({"app": "other"}), Some("u1"));
    let (result, owners) = sync(d.clone(), d, rs).await;
    result.unwrap();
    assert!(owners.is_empty(), "{owners:?}");
}

#[tokio::test]
async fn does_not_adopt_once_the_live_deployment_is_being_deleted() {
    let mut live = deployment("u1", web());
    live.metadata.deletion_timestamp = Some(chrono::Utc::now());
    let rs = replicaset(json!({"app": "web"}), None);
    let (result, owners) = sync(deployment("u1", web()), live, rs).await;
    let err = result.unwrap_err().to_string();
    assert!(err.contains("has just been deleted"), "{err}");
    assert!(owners.is_empty(), "{owners:?}");
}

#[tokio::test]
async fn does_not_adopt_for_a_recreated_deployment() {
    let rs = replicaset(json!({"app": "web"}), None);
    let (result, owners) = sync(deployment("u1", web()), deployment("u2", web()), rs).await;
    let err = result.unwrap_err().to_string();
    assert!(err.contains("is gone: got uid u2, wanted u1"), "{err}");
    assert!(owners.is_empty(), "{owners:?}");
}
