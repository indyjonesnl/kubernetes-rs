//! The annotation rollback of the Deployment controller
//! (pkg/controller/deployment/rollback.go).

use kubernetes_rs_common::resources::{Deployment, Event, ReplicaSet};
use kubernetes_rs_controller_apps::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, build_prefix, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

const ROLLBACK_TO: &str = "deprecated.deployment.rollback.to";

fn key() -> String {
    build_key("deployments", Some("default"), "web")
}

async fn stored(storage: &MemoryStorage) -> Deployment {
    storage.get(&key()).await.unwrap()
}

async fn sync(storage: &Arc<MemoryStorage>) {
    DeploymentController::new(storage.clone(), 10)
        .reconcile_deployment(&stored(storage).await)
        .await
        .unwrap();
}

async fn edit(storage: &Arc<MemoryStorage>, image: &str, annotation: (&str, &str)) {
    let mut deployment = stored(storage).await;
    deployment.spec.template.spec.containers[0].image = image.to_string();
    deployment
        .metadata
        .annotations
        .get_or_insert_with(Default::default)
        .insert(annotation.0.to_string(), annotation.1.to_string());
    storage.update(&key(), &deployment).await.unwrap();
}

/// Revision 1 runs image `v1`, revision 2 (current) image `v2`.
async fn two_revisions() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    let deployment: Deployment = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1",
                     "annotations": {"kubernetes.io/change-cause": "create"}},
        "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "web"}},
                 "template": {"metadata": {"labels": {"app": "web"}},
                              "spec": {"containers": [{"name": "c", "image": "v1"}]}}}
    }))
    .unwrap();
    storage.create(&key(), &deployment).await.unwrap();
    sync(&storage).await;
    edit(&storage, "v2", ("kubernetes.io/change-cause", "edit")).await;
    sync(&storage).await;
    let sets: Vec<ReplicaSet> = storage
        .list(&build_prefix("replicasets", Some("default")))
        .await
        .unwrap();
    assert_eq!(sets.len(), 2);
    storage
}

async fn rollback_events(storage: &MemoryStorage) -> Vec<(String, String, String)> {
    let events: Vec<Event> = storage
        .list(&build_prefix("events", Some("default")))
        .await
        .unwrap();
    events
        .into_iter()
        .filter(|e| e.reason.starts_with("DeploymentRollback"))
        .map(|e| (format!("{:?}", e.event_type), e.reason, e.message))
        .collect()
}

/// Requests a rollback, syncs, and returns the Deployment's image, change
/// cause and the rollback events; the request must be gone.
async fn roll_back(revision: &str) -> (String, String, Vec<(String, String, String)>) {
    let storage = two_revisions().await;
    edit(&storage, "v2", (ROLLBACK_TO, revision)).await;
    sync(&storage).await;
    let deployment = stored(&storage).await;
    let annotations = deployment.metadata.annotations.unwrap();
    assert!(!annotations.contains_key(ROLLBACK_TO), "{annotations:?}");
    (
        deployment.spec.template.spec.containers[0].image.clone(),
        annotations["kubernetes.io/change-cause"].clone(),
        rollback_events(&storage).await,
    )
}

fn event(kind: &str, reason: &str, message: &str) -> (String, String, String) {
    (kind.to_string(), reason.to_string(), message.to_string())
}

#[tokio::test]
async fn rollback_restores_the_template_and_annotations_of_the_revision() {
    for revision in ["1", "0"] {
        let (image, cause, events) = roll_back(revision).await;
        assert_eq!((image.as_str(), cause.as_str()), ("v1", "create"));
        assert_eq!(
            events,
            [event(
                "Normal",
                "DeploymentRollback",
                "Rolled back deployment \"web\" to revision 1"
            )]
        );
    }
}

#[tokio::test]
async fn rollback_to_an_unknown_revision_gives_up() {
    let (image, _, events) = roll_back("9").await;
    assert_eq!(image, "v2");
    assert_eq!(
        events,
        [event(
            "Warning",
            "DeploymentRollbackRevisionNotFound",
            "Unable to find the revision to rollback to."
        )]
    );
}

#[tokio::test]
async fn rollback_to_the_current_template_is_skipped() {
    let (image, _, events) = roll_back("2").await;
    assert_eq!(image, "v2");
    assert_eq!(
        events,
        [event(
            "Warning",
            "DeploymentRollbackTemplateUnchanged",
            "The rollback revision contains the same template as current deployment \"web\""
        )]
    );
}
