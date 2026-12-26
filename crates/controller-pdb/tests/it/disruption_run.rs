//! What wakes the disruption controller (pkg/controller/disruption/disruption.go):
//! the Pod and PodDisruptionBudget event handlers, the recheck and stale pod
//! disruption delays, and the informer resync.

use kubernetes_rs_common::resources::{Pod, PodDisruptionBudget};
use kubernetes_rs_controller_pdb::pod_disruption_budget::{
    PodDisruptionBudgetController, StalePodDisruptionController,
};
use kubernetes_rs_storage::{MemoryStorage, Storage, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Result<T> = kubernetes_rs_common::Result<T>;

const PDB_KEY: &str = "/registry/poddisruptionbudgets/default/web";
const POD_KEY: &str = "/registry/pods/default/web-0";

fn pdb(spec: Value) -> Value {
    let mut spec = spec;
    spec["selector"] = json!({"matchLabels": {"app": "web"}});
    json!({"apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
           "metadata": {"name": "web", "namespace": "default", "uid": "p1", "generation": 1},
           "spec": spec})
}

fn pod() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
           "metadata": {"name": "web-0", "namespace": "default", "uid": "u1",
                        "labels": {"app": "web"},
                        "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet",
                                             "name": "web", "uid": "r1", "controller": true}]},
           "spec": {"containers": [{"name": "c", "image": "i"}]},
           "status": {"phase": "Running",
                      "conditions": [{"type": "Ready", "status": "True"}]}})
}

fn replica_set() -> Value {
    json!({"apiVersion": "apps/v1", "kind": "ReplicaSet",
           "metadata": {"name": "web", "namespace": "default", "uid": "r1"},
           "spec": {"replicas": 1}})
}

/// A pod whose `DisruptionTarget` condition has long been stale.
fn stale_pod() -> Value {
    let mut pod = pod();
    pod["status"]["conditions"] = json!([{"type": "DisruptionTarget", "status": "True",
        "lastTransitionTime": "2000-01-01T00:00:00Z"}]);
    pod
}

/// `MemoryStorage` whose reads can fail once and whose watches can be silent.
#[derive(Default)]
struct FaultStorage {
    inner: MemoryStorage,
    /// The next list of exactly this prefix fails.
    fail_list: Mutex<Option<&'static str>>,
    /// The next get of exactly this key fails.
    fail_get: Mutex<Option<&'static str>>,
    /// No watch delivers an event; opening the watch of the object's resource
    /// stores it, a write landing just as the watch is established.
    silent_watch: Mutex<Option<(&'static str, Value)>>,
    silent: bool,
}

fn fail_once(fault: &Mutex<Option<&'static str>>, key: &str) -> Result<()> {
    let mut fault = fault.lock().unwrap();
    if *fault == Some(key) {
        *fault = None;
        return Err(kubernetes_rs_common::Error::Storage(
            "API server down".to_string(),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl Storage for FaultStorage {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.create(key, value).await
    }
    async fn create_with_ttl<T>(&self, key: &str, value: &T, ttl: u64) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.create_with_ttl(key, value, ttl).await
    }
    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
        fail_once(&self.fail_get, key)?;
        self.inner.get(key).await
    }
    async fn update<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.update(key, value).await
    }
    async fn update_raw(&self, key: &str, value: &Value) -> Result<()> {
        self.inner.update_raw(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }
    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        fail_once(&self.fail_list, prefix)?;
        self.inner.list(prefix).await
    }
    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        if !self.silent {
            return self.inner.watch(prefix).await;
        }
        let write = {
            let mut write = self.silent_watch.lock().unwrap();
            match &*write {
                Some((key, _)) if key.starts_with(prefix) => write.take(),
                _ => None,
            }
        };
        if let Some((key, value)) = write {
            self.inner.create(key, &value).await?;
        }
        Ok(Box::pin(futures::stream::pending()))
    }
    async fn watch_from_revision(&self, prefix: &str, revision: i64) -> Result<WatchStream> {
        self.inner.watch_from_revision(prefix, revision).await
    }
    async fn current_revision(&self) -> Result<i64> {
        self.inner.current_revision().await
    }
    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        self.inner.is_revision_compacted(revision).await
    }
}

fn silent(write: Option<(&'static str, Value)>) -> Arc<FaultStorage> {
    Arc::new(FaultStorage {
        silent_watch: Mutex::new(write),
        silent: true,
        ..Default::default()
    })
}

async fn seed(storage: &FaultStorage, pdb_spec: Value) {
    for (key, value) in [
        ("/registry/replicasets/default/web", replica_set()),
        (POD_KEY, pod()),
        (PDB_KEY, pdb(pdb_spec)),
    ] {
        storage.create(key, &value).await.unwrap();
    }
}

fn run(storage: &Arc<FaultStorage>) -> tokio::task::JoinHandle<()> {
    let controller = Arc::new(PodDisruptionBudgetController::new(storage.clone()));
    tokio::spawn(async move {
        let _ = controller.run().await;
    })
}

fn run_stale(storage: &Arc<FaultStorage>) -> tokio::task::JoinHandle<()> {
    let controller = Arc::new(StalePodDisruptionController::new(storage.clone()));
    tokio::spawn(async move {
        let _ = controller.run().await;
    })
}

/// `(currentHealthy, disruptionsAllowed)` after `wait`.
async fn status_after(storage: &FaultStorage, wait: Duration) -> Option<(i32, i32)> {
    tokio::time::sleep(wait).await;
    let pdb: PodDisruptionBudget = storage.inner.get(PDB_KEY).await.ok()?;
    pdb.status
        .map(|s| (s.current_healthy, s.disruptions_allowed))
}

async fn condition_after(storage: &FaultStorage, wait: Duration) -> Option<String> {
    tokio::time::sleep(wait).await;
    let pod: Pod = storage.inner.get(POD_KEY).await.ok()?;
    Some(pod.status?.conditions?.first()?.status.clone())
}

const SECONDS_10: Duration = Duration::from_secs(10);

/// The reflector watches from its list, so a budget written as the watch opens
/// is not lost.
#[tokio::test(start_paused = true)]
async fn a_budget_written_as_the_watch_opens_is_synced() {
    let storage = silent(Some((PDB_KEY, pdb(json!({"minAvailable": 0})))));
    let task = run(&storage);
    assert!(status_after(&storage, SECONDS_10).await.is_some());
    task.abort();
}

/// Only events and the informer resync wake a budget: no periodic sweep.
#[tokio::test(start_paused = true)]
async fn a_budget_no_event_reported_waits_for_the_resync() {
    let storage = silent(None);
    let task = run(&storage);
    tokio::time::sleep(Duration::from_secs(1)).await;
    seed(&storage, json!({"minAvailable": 0})).await;
    assert_eq!(status_after(&storage, Duration::from_secs(300)).await, None);
    // `ResyncPeriod` is at most 24h.
    assert_eq!(
        status_after(&storage, Duration::from_secs(24 * 3600)).await,
        Some((1, 1))
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_failed_budget_list_is_retried() {
    let storage = silent(None);
    seed(&storage, json!({"minAvailable": 0})).await;
    *storage.fail_list.lock().unwrap() = Some("/registry/poddisruptionbudgets/");
    let task = run(&storage);
    assert_eq!(status_after(&storage, SECONDS_10).await, Some((1, 1)));
    task.abort();
}

/// Upstream's `getPdbForPod` reads a lister, so a pod event is never dropped.
#[tokio::test(start_paused = true)]
async fn a_pod_event_is_not_lost_when_its_budget_lookup_fails() {
    let storage = Arc::new(FaultStorage::default());
    seed(&storage, json!({"minAvailable": 0})).await;
    let task = run(&storage);
    assert_eq!(status_after(&storage, SECONDS_10).await, Some((1, 1)));
    *storage.fail_list.lock().unwrap() = Some("/registry/poddisruptionbudgets/default/");
    let mut unready = pod();
    unready["status"]["conditions"][0]["status"] = json!("False");
    storage.update_raw(POD_KEY, &unready).await.unwrap();
    assert_eq!(status_after(&storage, SECONDS_10).await, Some((0, 0)));
    task.abort();
}

/// The reads upstream serves from listers cannot fail there, so a failure here
/// is retried and not left at the `failSafe` status.
#[tokio::test(start_paused = true)]
async fn a_failed_cache_read_is_retried() {
    for (fail_list, fail_get) in [
        (Some("/registry/pods/default/"), None),
        (None, Some("/registry/replicasets/default/web")),
    ] {
        let storage = silent(None);
        seed(&storage, json!({"maxUnavailable": 1})).await;
        *storage.fail_list.lock().unwrap() = fail_list;
        *storage.fail_get.lock().unwrap() = fail_get;
        let task = run(&storage);
        assert_eq!(
            status_after(&storage, SECONDS_10).await,
            Some((1, 1)),
            "{fail_list:?} {fail_get:?}"
        );
        task.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn a_stale_pod_written_as_the_watch_opens_is_cleared() {
    let storage = silent(Some((POD_KEY, stale_pod())));
    let task = run_stale(&storage);
    assert_eq!(
        condition_after(&storage, SECONDS_10).await.as_deref(),
        Some("False")
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_stale_pod_no_event_reported_waits_for_the_resync() {
    let storage = silent(None);
    let task = run_stale(&storage);
    tokio::time::sleep(Duration::from_secs(1)).await;
    storage.create(POD_KEY, &stale_pod()).await.unwrap();
    assert_eq!(
        condition_after(&storage, Duration::from_secs(300))
            .await
            .as_deref(),
        Some("True")
    );
    assert_eq!(
        condition_after(&storage, Duration::from_secs(24 * 3600))
            .await
            .as_deref(),
        Some("False")
    );
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_failed_pod_list_is_retried() {
    let storage = silent(None);
    storage.create(POD_KEY, &stale_pod()).await.unwrap();
    *storage.fail_list.lock().unwrap() = Some("/registry/pods/");
    let task = run_stale(&storage);
    assert_eq!(
        condition_after(&storage, SECONDS_10).await.as_deref(),
        Some("False")
    );
    task.abort();
}
