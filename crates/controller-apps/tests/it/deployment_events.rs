//! The Deployment controller's events (pkg/controller/deployment:
//! `deployment_controller.go` `syncDeployment`, `sync.go`).

use crate::statefulset_events::CreateFailingStorage;
use kubernetes_rs_common::resources::{Deployment, Event, ReplicaSet};
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

fn deployment(replicas: i32, selector: serde_json::Value) -> Deployment {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"replicas": replicas, "selector": selector,
                 "template": {"metadata": {"labels": {"app": "web"}},
                              "spec": {"containers": [{"name": "c", "image": "i"}]}}}
    }))
    .unwrap()
}

fn matching() -> serde_json::Value {
    json!({"matchLabels": {"app": "web"}})
}

fn storage(failing: Option<&'static str>) -> Arc<CreateFailingStorage> {
    Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing,
        exists: false,
        failing_delete: None,
        forbidden: None,
        silent_watch: None,
    })
}

/// The Deployment's events as `(type, reason, message)`, sorted by message.
async fn events(storage: &CreateFailingStorage) -> Vec<(String, String, String)> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    let mut events: Vec<_> = events
        .into_iter()
        .map(|e| {
            assert_eq!(e.involved_object.kind.as_deref(), Some("Deployment"));
            assert_eq!(e.involved_object.name.as_deref(), Some("web"));
            assert_eq!(e.source.component, "deployment-controller");
            (format!("{:?}", e.event_type), e.reason, e.message)
        })
        .collect();
    events.sort_by(|a, b| a.2.cmp(&b.2));
    events
}

async fn sync(storage: &Arc<CreateFailingStorage>, set: Deployment) -> bool {
    let key = build_key("deployments", Some("default"), "web");
    let stored: Deployment = match storage.get::<Deployment>(&key).await {
        Ok(mut stored) => {
            stored.spec = set.spec;
            storage.update(&key, &stored).await.unwrap()
        }
        Err(_) => storage.create(&key, &set).await.unwrap(),
    };
    DeploymentController::new(storage.clone(), 10)
        .reconcile_deployment(&stored)
        .await
        .is_ok()
}

async fn replica_set_name(storage: &CreateFailingStorage) -> String {
    let sets: Vec<ReplicaSet> = storage
        .list(&build_prefix("replicasets", Some("default")))
        .await
        .unwrap();
    assert_eq!(sets.len(), 1);
    sets[0].metadata.name.clone()
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn creating_and_scaling_a_replica_set_is_recorded() {
    let storage = storage(None);
    assert!(sync(&storage, deployment(2, matching())).await);
    let name = replica_set_name(&storage).await;
    let created = event(
        "Normal",
        "ScalingReplicaSet",
        &format!("Scaled up replica set {name} from 0 to 2"),
    );
    assert_eq!(events(&storage).await, [created]);

    assert!(sync(&storage, deployment(3, matching())).await);
    assert!(events(&storage).await.contains(&event(
        "Normal",
        "ScalingReplicaSet",
        &format!("Scaled up replica set {name} from 2 to 3")
    )));

    assert!(sync(&storage, deployment(1, matching())).await);
    assert!(events(&storage).await.contains(&event(
        "Normal",
        "ScalingReplicaSet",
        &format!("Scaled down replica set {name} from 3 to 1")
    )));
}

#[tokio::test]
async fn a_failed_replica_set_create_records_a_warning() {
    let storage = storage(Some("/registry/replicasets/"));
    assert!(!sync(&storage, deployment(1, matching())).await);
    let events = events(&storage).await;
    assert_eq!(events.len(), 1, "{events:?}");
    let (kind, reason, message) = &events[0];
    assert_eq!(
        (kind.as_str(), reason.as_str()),
        ("Warning", "ReplicaSetCreateError")
    );
    assert!(
        message.starts_with("Failed to create new replica set \"web-"),
        "{message}"
    );
}

#[tokio::test]
async fn a_deployment_selecting_all_pods_is_reported_and_not_synced() {
    let storage = storage(None);
    assert!(sync(&storage, deployment(1, json!({}))).await);
    assert_eq!(
        events(&storage).await,
        [event(
            "Warning",
            "SelectingAll",
            "This deployment is selecting all pods. A non-empty selector is required."
        )]
    );
    let sets: Vec<ReplicaSet> = storage
        .list(&build_prefix("replicasets", Some("default")))
        .await
        .unwrap();
    assert!(sets.is_empty());
}
