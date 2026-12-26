//! What wakes a Deployment: upstream has no periodic sweep, only the handlers
//! of `deployment_controller.go` and `requeueStuckDeployment` (progress.go).
//! Each wait is shorter than the 5s sweep this controller used to run.

use kubernetes_rs_common::Result;
use kubernetes_rs_controller_manager::controllers::deployment::DeploymentController;
use kubernetes_rs_storage::{build_key, MemoryStorage, Storage, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

fn deployment() -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "ns", "uid": "web-uid", "generation": 1},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app": "web"}},
            "template": {"metadata": {"labels": {"app": "web"}},
                         "spec": {"containers": [{"name": "c", "image": "new"}]}}
        }
    })
}

fn old_replicaset(owners: Value) -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "ReplicaSet",
        "metadata": {"name": "web-old", "namespace": "ns", "uid": "old-uid",
                     "labels": {"app": "web"}, "ownerReferences": owners},
        "spec": {"replicas": 0, "selector": {"matchLabels": {"app": "web"}},
                 "template": {"metadata": {"labels": {"app": "web"}},
                              "spec": {"containers": [{"name": "c", "image": "old"}]}}}
    })
}

async fn create(storage: &MemoryStorage, resource: &str, object: Value) {
    let name = object["metadata"]["name"].as_str().unwrap().to_string();
    let _: Value = storage
        .create(&build_key(resource, Some("ns"), &name), &object)
        .await
        .unwrap();
}

async fn list(storage: &MemoryStorage, resource: &str) -> Vec<Value> {
    storage
        .list(&format!("/registry/{resource}/ns/"))
        .await
        .unwrap()
}

fn start(storage: &Arc<MemoryStorage>) -> tokio::task::JoinHandle<()> {
    let controller = Arc::new(DeploymentController::new(storage.clone(), 3600));
    tokio::spawn(async move {
        let _ = controller.run().await;
    })
}

/// Poll until `done` holds, for less than the old sweep's period.
macro_rules! wait_for {
    ($what:literal, $done:expr) => {
        tokio::time::timeout(Duration::from_millis(4000), async {
            while !$done {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect($what)
    };
}

#[tokio::test]
async fn stuck_deployment_is_checked_at_its_progress_deadline() {
    let storage = Arc::new(MemoryStorage::new());
    let mut d = deployment();
    d["spec"]["progressDeadlineSeconds"] = json!(1);
    create(&storage, "deployments", d).await;
    let task = start(&storage);

    wait_for!(
        "the deadline was never checked",
        list(&storage, "deployments").await[0]["status"]["conditions"]
            .as_array()
            .is_some_and(|c| c.iter().any(|c| c["reason"] == "ProgressDeadlineExceeded"))
    );
    task.abort();
}

/// Creates an orphan ReplicaSet while the controller lists ReplicaSets for the
/// first time: after its watch, so the list and an `Added` event both hold it.
#[derive(Default)]
struct OrphanDuringList {
    inner: MemoryStorage,
    created: AtomicBool,
}

#[async_trait::async_trait]
impl Storage for OrphanDuringList {
    async fn create<T>(&self, key: &str, value: &T) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        self.inner.create(key, value).await
    }
    async fn get<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Send + Sync,
    {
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
        if prefix == "/registry/replicasets/" && !self.created.swap(true, SeqCst) {
            // Time for anything already queued to be synced without it.
            tokio::time::sleep(Duration::from_millis(200)).await;
            create(&self.inner, "replicasets", old_replicaset(Value::Null)).await;
        }
        self.inner.list(prefix).await
    }
    async fn watch(&self, prefix: &str) -> Result<WatchStream> {
        self.inner.watch(prefix).await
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

#[tokio::test]
async fn orphan_replicaset_created_during_the_initial_list_is_adopted() {
    let storage = Arc::new(OrphanDuringList::default());
    create(&storage.inner, "deployments", deployment()).await;
    let controller = Arc::new(DeploymentController::new(storage.clone(), 3600));
    // Settle the rollout first, so that no write of its own wakes it again.
    storage.created.store(true, SeqCst);
    for _ in 0..3 {
        controller.reconcile_all().await.unwrap();
    }
    storage.created.store(false, SeqCst);
    let task = tokio::spawn(controller.run());

    wait_for!(
        "the orphan was never adopted",
        list(&storage.inner, "replicasets").await.iter().any(|rs| {
            rs["metadata"]["name"] == "web-old"
                && rs["metadata"]["ownerReferences"][0]["uid"] == "web-uid"
        })
    );
    task.abort();
}

#[tokio::test]
async fn orphan_replicaset_is_adopted_when_it_appears() {
    let storage = Arc::new(MemoryStorage::new());
    create(&storage, "deployments", deployment()).await;
    let task = start(&storage);
    tokio::time::sleep(Duration::from_millis(500)).await;

    create(&storage, "replicasets", old_replicaset(Value::Null)).await;

    wait_for!(
        "the orphan was never adopted",
        list(&storage, "replicasets").await.iter().any(|rs| {
            rs["metadata"]["name"] == "web-old"
                && rs["metadata"]["ownerReferences"][0]["uid"] == "web-uid"
        })
    );
    task.abort();
}
