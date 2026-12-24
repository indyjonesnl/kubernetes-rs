//! A surging DaemonSet rolling update (pkg/controller/daemon/update.go
//! `rollingUpdate`, daemon_controller.go `podsShouldBeOnNode`).

use kubernetes_rs_common::resources::{DaemonSet, Node, Pod};
use kubernetes_rs_controller_apps::daemonset::DaemonSetController;
use kubernetes_rs_storage::{MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;

const DS: &str = "/registry/daemonsets/default/web";

fn pod_key(name: &str) -> String {
    format!("/registry/pods/default/{name}")
}

/// The pods not being deleted, as `(name, image)`, sorted by image.
async fn live(storage: &MemoryStorage) -> Vec<(String, String)> {
    let pods: Vec<Pod> = storage.list("/registry/pods/default/").await.unwrap();
    let mut live: Vec<_> = pods
        .into_iter()
        .filter(|p| p.metadata.deletion_timestamp.is_none())
        .map(|p| (p.metadata.name, p.spec.unwrap().containers[0].image.clone()))
        .collect();
    live.sort_by(|a, b| a.1.cmp(&b.1));
    live
}

async fn set_ready(storage: &MemoryStorage, name: &str) {
    let mut pod: Pod = storage.get(&pod_key(name)).await.unwrap();
    pod.status = Some(
        serde_json::from_value(json!({
            "phase": "Running",
            "conditions": [{"type": "Ready", "status": "True"}],
        }))
        .unwrap(),
    );
    storage.update(&pod_key(name), &pod).await.unwrap();
}

async fn sync(controller: &DaemonSetController<MemoryStorage>, storage: &MemoryStorage) {
    let mut ds: DaemonSet = storage.get(DS).await.unwrap();
    controller.reconcile(&mut ds).await.unwrap();
}

/// A surging set with one node whose `v1` pod is ready or not, updated to
/// `v2` and synced once.
async fn updated(
    old_ready: bool,
) -> (
    DaemonSetController<MemoryStorage>,
    Arc<MemoryStorage>,
    String,
) {
    let storage = Arc::new(MemoryStorage::new());
    let controller = DaemonSetController::new(storage.clone());
    let node: Node = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1", "uid": "n1"}
    }))
    .unwrap();
    storage.create("/registry/nodes/n1", &node).await.unwrap();
    let ds: DaemonSet = serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "DaemonSet",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1", "generation": 1},
        "spec": {
            "selector": {"matchLabels": {"app": "web"}},
            "updateStrategy": {"type": "RollingUpdate",
                               "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}},
            "template": {"metadata": {"labels": {"app": "web"}},
                         "spec": {"containers": [{"name": "c", "image": "v1"}]}}
        }
    }))
    .unwrap();
    storage.create(DS, &ds).await.unwrap();
    sync(&controller, &storage).await;
    let old = live(&storage).await[0].0.clone();
    if old_ready {
        set_ready(&storage, &old).await;
    }
    let mut ds: DaemonSet = storage.get(DS).await.unwrap();
    ds.spec.template.spec.containers[0].image = "v2".to_string();
    storage.update(DS, &ds).await.unwrap();
    sync(&controller, &storage).await;
    (controller, storage, old)
}

fn images(pods: &[(String, String)]) -> Vec<&str> {
    pods.iter().map(|(_, image)| image.as_str()).collect()
}

#[tokio::test]
async fn the_old_pod_stays_until_the_surge_pod_is_available() {
    let (controller, storage, old) = updated(true).await;
    let pods = live(&storage).await;
    assert_eq!(images(&pods), ["v1", "v2"]);
    assert_eq!(pods[0].0, old);

    sync(&controller, &storage).await;
    assert_eq!(images(&live(&storage).await), ["v1", "v2"]);

    set_ready(&storage, &pods[1].0).await;
    sync(&controller, &storage).await;
    assert_eq!(images(&live(&storage).await), ["v2"]);
}

#[tokio::test]
async fn an_unready_old_pod_is_removed_once_its_replacement_exists() {
    let (controller, storage, _) = updated(false).await;
    assert_eq!(images(&live(&storage).await), ["v1", "v2"]);
    sync(&controller, &storage).await;
    assert_eq!(images(&live(&storage).await), ["v2"]);
}
