//! What wakes the Endpoints controller
//! (pkg/controller/endpoint/endpoints_controller.go).

use crate::events::{Fail, FailingStorage};
use kubernetes_rs_common::resources::Endpoints;
use kubernetes_rs_controller_endpoints::endpoints::EndpointsController;
use kubernetes_rs_storage::{MemoryStorage, Storage};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

const SVC: &str = "/registry/services/default/web";
const POD: &str = "/registry/pods/default/web-1";
const EP: &str = "/registry/endpoints/default/web";

fn storage(silent_watch: bool) -> Arc<FailingStorage> {
    Arc::new(FailingStorage {
        inner: MemoryStorage::new(),
        fail: std::sync::Mutex::new(None),
        silent_watch,
    })
}

fn service() -> Value {
    json!({"apiVersion": "v1", "kind": "Service",
           "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
           "spec": {"selector": {"app": "web"}, "clusterIP": "10.0.0.1",
                    "ipFamilies": ["IPv4"], "ports": [{"port": 80}]}})
}

fn pod(app: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
           "metadata": {"name": "web-1", "namespace": "default", "uid": "p1",
                        "labels": {"app": app}},
           "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i"}]},
           "status": {"phase": "Running", "podIP": "10.1.0.1",
                      "podIPs": [{"ip": "10.1.0.1"}],
                      "conditions": [{"type": "Ready", "status": "True"}]}})
}

fn endpoints(name: &str, annotations: Value) -> Value {
    json!({"apiVersion": "v1", "kind": "Endpoints",
           "metadata": {"name": name, "namespace": "default",
                        "annotations": annotations}})
}

async fn create(storage: &FailingStorage, key: &str, object: Value) {
    let _: Value = storage.create(key, &object).await.unwrap();
}

/// Long enough for every queued sync, far short of any resync.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

async fn addresses(storage: &FailingStorage) -> Option<usize> {
    let endpoints: Endpoints = storage.get(EP).await.ok()?;
    Some(
        endpoints
            .subsets
            .iter()
            .map(|s| s.addresses.as_ref().map_or(0, Vec::len))
            .sum(),
    )
}

async fn start(storage: &Arc<FailingStorage>) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let task = tokio::spawn(Arc::new(EndpointsController::new(storage.clone())).run());
    settle().await;
    task
}

/// A running controller over one Service and its ready pod.
async fn started() -> (
    Arc<FailingStorage>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let storage = storage(false);
    create(&storage, SVC, service()).await;
    create(&storage, POD, pod("web")).await;
    let task = start(&storage).await;
    assert_eq!(addresses(&storage).await, Some(1));
    (storage, task)
}

/// `onEndpointsDelete`.
#[tokio::test(start_paused = true)]
async fn a_deleted_endpoints_is_recreated() {
    let (storage, task) = started().await;
    storage.delete(EP).await.unwrap();
    settle().await;
    assert_eq!(addresses(&storage).await, Some(1));
    task.abort();
}

/// `GetPodUpdateProjectionKey`: the Services of the old labels are synced too.
#[tokio::test(start_paused = true)]
async fn a_pod_relabelled_away_leaves_the_endpoints() {
    let (storage, task) = started().await;
    let mut stored: Value = storage.get(POD).await.unwrap();
    stored["metadata"]["labels"] = json!({"app": "other"});
    let _: Value = storage.update(POD, &stored).await.unwrap();
    settle().await;
    assert_eq!(addresses(&storage).await, Some(0));
    task.abort();
}

/// `syncService` of a Service that is gone deletes its Endpoints.
#[tokio::test(start_paused = true)]
async fn a_deleted_service_loses_its_endpoints() {
    let (storage, task) = started().await;
    storage.delete(SVC).await.unwrap();
    settle().await;
    assert_eq!(addresses(&storage).await, None);
    task.abort();
}

/// A failed delete of those Endpoints is retried.
#[tokio::test(start_paused = true)]
async fn a_failed_delete_of_a_deleted_services_endpoints_is_retried() {
    let (storage, task) = started().await;
    *storage.fail.lock().unwrap() = Some(Fail::Delete("/registry/endpoints/"));
    storage.inner.delete(SVC).await.unwrap();
    settle().await;
    assert_eq!(addresses(&storage).await, Some(1));
    *storage.fail.lock().unwrap() = None;
    // The queue's back-off runs on the real clock.
    for _ in 0..100 {
        if addresses(&storage).await.is_none() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        settle().await;
    }
    assert_eq!(addresses(&storage).await, None);
    task.abort();
}

/// `checkLeftoverEndpoints`.
#[tokio::test(start_paused = true)]
async fn leftover_endpoints_are_deleted_at_startup() {
    let storage = storage(false);
    create(&storage, EP, endpoints("web", json!({}))).await;
    let leader = "/registry/endpoints/default/leader";
    let annotations = json!({"control-plane.alpha.kubernetes.io/leader": "{}"});
    create(&storage, leader, endpoints("leader", annotations)).await;
    let task = start(&storage).await;
    assert_eq!(addresses(&storage).await, None);
    assert!(storage.get::<Endpoints>(leader).await.is_ok());
    task.abort();
}

/// Only events and the informer resync wake a Service: no periodic sweep.
#[tokio::test(start_paused = true)]
async fn a_change_no_event_reported_waits_for_the_resync() {
    let storage = storage(true);
    let task = start(&storage).await;
    create(&storage, SVC, service()).await;
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!(addresses(&storage).await, None);
    // `ResyncPeriod` is at most 24h.
    tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
    assert_eq!(addresses(&storage).await, Some(0));
    task.abort();
}
