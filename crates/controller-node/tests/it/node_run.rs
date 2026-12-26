//! What wakes the node lifecycle controller
//! (pkg/controller/nodelifecycle/node_lifecycle_controller.go:375-431): the Pod
//! and Node handlers, the informer resync and its own periodic loops.

use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_controller_node::node::NodeController;
use kubernetes_rs_storage::{MemoryStorage, Storage, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Result<T> = kubernetes_rs_common::Result<T>;

const NODE_KEY: &str = "/registry/nodes/n1";
const POD_KEY: &str = "/registry/pods/default/web";
const SECONDS_10: Duration = Duration::from_secs(10);

/// `MemoryStorage` with silent watches, whose reads can fail once.
#[derive(Default)]
struct FaultStorage {
    inner: MemoryStorage,
    /// The next list of exactly this prefix fails.
    fail_list: Mutex<Option<&'static str>>,
    /// The next get of exactly this key fails.
    fail_get: Mutex<Option<&'static str>>,
    /// The next update of exactly this key fails.
    fail_update: Mutex<Option<&'static str>>,
    /// Opening the watch of the object's resource stores it, a write landing
    /// just as the watch is established.
    write_on_watch: Mutex<Option<(&'static str, Value)>>,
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
        fail_once(&self.fail_update, key)?;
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
        let write = {
            let mut write = self.write_on_watch.lock().unwrap();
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
    async fn watch_from_revision(&self, prefix: &str, _revision: i64) -> Result<WatchStream> {
        self.watch(prefix).await
    }
    async fn current_revision(&self) -> Result<i64> {
        self.inner.current_revision().await
    }
    async fn is_revision_compacted(&self, revision: i64) -> Result<bool> {
        self.inner.is_revision_compacted(revision).await
    }
}

/// An unschedulable node the per-node pass has not tainted yet.
fn cordoned_node() -> Value {
    json!({"apiVersion": "v1", "kind": "Node",
           "metadata": {"name": "n1", "uid": "node-uid"},
           "spec": {"unschedulable": true}})
}

fn run(storage: &Arc<FaultStorage>) -> tokio::task::JoinHandle<()> {
    let controller = Arc::new(NodeController::new(storage.clone()));
    tokio::spawn(async move {
        let _ = controller.run().await;
    })
}

async fn tainted_after(storage: &FaultStorage, wait: Duration) -> bool {
    tokio::time::sleep(wait).await;
    let Ok(node) = storage.inner.get::<Node>(NODE_KEY).await else {
        return false;
    };
    node.spec
        .and_then(|s| s.taints)
        .into_iter()
        .flatten()
        .any(|t| t.key == "node.kubernetes.io/unschedulable")
}

/// The reflector watches from its list, so a node written as the watch opens is
/// not lost.
#[tokio::test(start_paused = true)]
async fn a_node_written_as_the_watch_opens_is_processed() {
    let storage = Arc::new(FaultStorage {
        write_on_watch: Mutex::new(Some((NODE_KEY, cordoned_node()))),
        ..Default::default()
    });
    let task = run(&storage);
    assert!(tainted_after(&storage, SECONDS_10).await);
    task.abort();
}

/// Only events and the informer resync wake the per-node pass: no periodic
/// sweep.
#[tokio::test(start_paused = true)]
async fn a_node_no_event_reported_waits_for_the_resync() {
    let storage = Arc::new(FaultStorage::default());
    let task = run(&storage);
    tokio::time::sleep(Duration::from_secs(1)).await;
    storage.create(NODE_KEY, &cordoned_node()).await.unwrap();
    assert!(!tainted_after(&storage, Duration::from_secs(300)).await);
    // `ResyncPeriod` is at most 24h.
    assert!(tainted_after(&storage, Duration::from_secs(24 * 3600)).await);
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_failed_node_read_is_retried() {
    for (fail_list, fail_get) in [(Some("/registry/nodes/"), None), (None, Some(NODE_KEY))] {
        let storage = Arc::new(FaultStorage::default());
        storage.create(NODE_KEY, &cordoned_node()).await.unwrap();
        *storage.fail_list.lock().unwrap() = fail_list;
        *storage.fail_get.lock().unwrap() = fail_get;
        let task = run(&storage);
        assert!(
            tainted_after(&storage, SECONDS_10).await,
            "{fail_list:?} {fail_get:?}"
        );
        task.abort();
    }
}

/// `doNodeProcessingPassWorker` (node_lifecycle_controller.go:516-538) logs a
/// failed label reconcile and calls `Done`: the node is not queued again.
#[tokio::test(start_paused = true)]
async fn a_failed_label_reconcile_is_not_requeued() {
    let storage = Arc::new(FaultStorage::default());
    let node = json!({"apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "node-uid",
                     "labels": {"kubernetes.io/os": "linux"}}});
    storage.create(NODE_KEY, &node).await.unwrap();
    *storage.fail_update.lock().unwrap() = Some(NODE_KEY);
    let task = run(&storage);
    tokio::time::sleep(SECONDS_10).await;
    assert_eq!(*storage.fail_update.lock().unwrap(), None);
    let node: Node = storage.inner.get(NODE_KEY).await.unwrap();
    assert_eq!(
        node.metadata.labels.unwrap().get("beta.kubernetes.io/os"),
        None
    );
    task.abort();
}

/// A pod assigned to an unready node is marked NotReady by the pod queue,
/// however its assignment was first seen.
#[tokio::test(start_paused = true)]
async fn a_pod_assignment_is_not_lost() {
    let pod = json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web", "namespace": "default", "uid": "pod-uid"},
        "spec": {"nodeName": "n1", "containers": [{"name": "c", "image": "i"}]},
        "status": {"conditions": [{"type": "Ready", "status": "True"}]}});
    let node = json!({"apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n1", "uid": "node-uid"},
        "status": {"conditions": [{"type": "Ready", "status": "False"}]}});
    for fail_list in [false, true] {
        let storage = Arc::new(FaultStorage::default());
        storage.create(NODE_KEY, &node).await.unwrap();
        let controller = Arc::new(NodeController::new(storage.clone()));
        // `nodeHealthMap` knows the node before the pod arrives.
        controller.monitor_node_health().await.unwrap();
        if fail_list {
            storage.create(POD_KEY, &pod).await.unwrap();
            *storage.fail_list.lock().unwrap() = Some("/registry/pods/");
        } else {
            *storage.write_on_watch.lock().unwrap() = Some((POD_KEY, pod.clone()));
        }
        let task = tokio::spawn(controller.run());
        tokio::time::sleep(SECONDS_10).await;
        let stored: Pod = storage.inner.get(POD_KEY).await.unwrap();
        let ready = &stored.status.unwrap().conditions.unwrap()[0];
        assert_eq!(ready.status, "False", "failed list: {fail_list}");
        task.abort();
    }
}
