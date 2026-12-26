//! What wakes a StatefulSet (pkg/controller/statefulset/stateful_set.go).

use crate::statefulset_events::CreateFailingStorage;
use kubernetes_rs_common::resources::{Pod, StatefulSet};
use kubernetes_rs_controller_apps::statefulset::StatefulSetController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

const SET_KEY: &str = "/registry/statefulsets/default/web";

fn set(replicas: i32, policy: &str, image: &str) -> StatefulSet {
    serde_json::from_value(json!({
        "apiVersion": "apps/v1", "kind": "StatefulSet",
        "metadata": {"name": "web", "namespace": "default", "uid": "u1"},
        "spec": {"replicas": replicas, "serviceName": "web", "podManagementPolicy": policy,
                 "selector": {"matchLabels": {"app": "web"}},
                 "template": {"metadata": {"labels": {"app": "web"}},
                              "spec": {"containers": [{"name": "c", "image": image}]}}}
    }))
    .unwrap()
}

fn storage(
    failing_delete: Option<&'static str>,
    silent_watch: Option<StatefulSet>,
) -> Arc<CreateFailingStorage> {
    Arc::new(CreateFailingStorage {
        inner: MemoryStorage::new(),
        failing: None,
        exists: false,
        failing_delete,
        forbidden: None,
        silent_watch,
    })
}

fn pod_key(ordinal: i32) -> String {
    build_key("pods", Some("default"), &format!("web-{ordinal}"))
}

async fn set_pod_status(storage: &CreateFailingStorage, ordinal: i32, phase: &str) {
    let mut pod: serde_json::Value = storage.get(&pod_key(ordinal)).await.unwrap();
    pod["status"] = json!({
        "phase": phase,
        "conditions": [{"type": "Ready", "status": "True",
                        "lastTransitionTime": chrono::Utc::now()}],
    });
    let _: Pod = serde_json::from_value(pod.clone()).unwrap();
    storage.update_raw(&pod_key(ordinal), &pod).await.unwrap();
}

async fn sync(storage: &Arc<CreateFailingStorage>) -> anyhow::Result<()> {
    let mut stored: StatefulSet = storage.get(SET_KEY).await.unwrap();
    StatefulSetController::new(storage.clone())
        .reconcile(&mut stored)
        .await
}

/// Two running pods of `set(2, policy)`, then the set rewritten as `next`,
/// synced while every pod delete fails.
async fn sync_with_failing_delete(
    policy: &str,
    phase: &str,
    next: StatefulSet,
) -> anyhow::Result<()> {
    let storage = storage(Some("/registry/pods/"), None);
    storage
        .create(SET_KEY, &set(2, policy, "v1"))
        .await
        .unwrap();
    // OrderedReady creates one pod per sync.
    sync(&storage).await.unwrap();
    set_pod_status(&storage, 0, "Running").await;
    sync(&storage).await.unwrap();
    set_pod_status(&storage, 1, phase).await;
    let mut stored: StatefulSet = storage.get(SET_KEY).await.unwrap();
    stored.spec = next.spec;
    storage.update(SET_KEY, &stored).await.unwrap();
    sync(&storage).await
}

/// `processCondemned`, `processReplica` and the rolling update all return the
/// delete error (stateful_set_control.go), so the key is requeued.
#[tokio::test]
async fn a_failed_pod_delete_fails_the_sync() {
    for (what, policy, phase, next) in [
        (
            "ordered scale-down",
            "OrderedReady",
            "Running",
            set(1, "OrderedReady", "v1"),
        ),
        (
            "parallel scale-down",
            "Parallel",
            "Running",
            set(1, "Parallel", "v1"),
        ),
        (
            "terminal pod",
            "OrderedReady",
            "Failed",
            set(2, "OrderedReady", "v1"),
        ),
        (
            "rolling update",
            "OrderedReady",
            "Running",
            set(2, "OrderedReady", "v2"),
        ),
    ] {
        let error = sync_with_failing_delete(policy, phase, next)
            .await
            .expect_err(what);
        assert!(
            error.to_string().contains("API server down"),
            "{what}: {error}"
        );
    }
}

/// The status is written before the error is returned (`performUpdate`).
#[tokio::test]
async fn the_status_is_written_when_a_pod_delete_fails() {
    let storage = storage(Some("/registry/pods/"), None);
    storage
        .create(SET_KEY, &set(1, "Parallel", "v1"))
        .await
        .unwrap();
    sync(&storage).await.unwrap();
    set_pod_status(&storage, 0, "Running").await;
    let mut stored: StatefulSet = storage.get(SET_KEY).await.unwrap();
    stored.spec.replicas = Some(0);
    storage.update(SET_KEY, &stored).await.unwrap();
    sync(&storage).await.expect_err("the delete fails");
    let stored: StatefulSet = storage.get(SET_KEY).await.unwrap();
    assert_eq!(stored.status.unwrap().ready_replicas, Some(1));
}

/// `enqueueSSAfter` at the end of `syncStatefulSet` (stateful_set.go:525-536).
#[tokio::test]
async fn a_ready_but_unavailable_pod_schedules_an_availability_check() {
    let storage = storage(None, None);
    let mut slow = set(1, "OrderedReady", "v1");
    slow.spec.min_ready_seconds = Some(600);
    let mut stored = storage.create(SET_KEY, &slow).await.unwrap();
    let controller = StatefulSetController::new(storage.clone());
    controller.reconcile(&mut stored).await.unwrap();
    let delayed = |controller: Arc<StatefulSetController<CreateFailingStorage>>| async move {
        let inner = controller.queue().inner.lock().await;
        inner.delayed.contains_key("statefulsets/default/web")
    };
    let controller = Arc::new(controller);
    assert!(!delayed(controller.clone()).await, "no pod is ready yet");

    set_pod_status(&storage, 0, "Running").await;
    let mut stored: StatefulSet = storage.get(SET_KEY).await.unwrap();
    controller.reconcile(&mut stored).await.unwrap();
    assert!(delayed(controller).await);
}

async fn pod_exists_after(storage: &CreateFailingStorage, wait: Duration) -> bool {
    tokio::time::sleep(wait).await;
    storage.get::<Pod>(&pod_key(0)).await.is_ok()
}

/// The reflector watches from its list, so a set written as the watch opens is
/// not lost.
#[tokio::test(start_paused = true)]
async fn a_set_written_as_the_watch_opens_is_synced() {
    let storage = storage(None, Some(set(1, "OrderedReady", "v1")));
    let task = tokio::spawn(Arc::new(StatefulSetController::new(storage.clone())).run());
    assert!(pod_exists_after(&storage, Duration::from_secs(1)).await);
    task.abort();
}

/// Only events and the informer resync wake a set: no periodic sweep.
#[tokio::test(start_paused = true)]
async fn a_set_no_event_reported_waits_for_the_resync() {
    let mut other = set(0, "OrderedReady", "v1");
    other.metadata.name = "other".to_string();
    let storage = storage(None, Some(other));
    let task = tokio::spawn(Arc::new(StatefulSetController::new(storage.clone())).run());
    tokio::time::sleep(Duration::from_secs(1)).await;
    storage
        .create(SET_KEY, &set(1, "OrderedReady", "v1"))
        .await
        .unwrap();
    assert!(!pod_exists_after(&storage, Duration::from_secs(300)).await);
    // `ResyncPeriod` is at most 24h.
    assert!(pod_exists_after(&storage, Duration::from_secs(24 * 3600)).await);
    task.abort();
}
