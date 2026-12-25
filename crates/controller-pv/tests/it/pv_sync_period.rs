//! `--pvclaimbinder-sync-period`: `run` syncs every claim and volume again at
//! that period (`wait.Until(ctrl.resync, ctrl.resyncPeriod)`,
//! pkg/controller/volume/persistentvolume/pv_controller_base.go:325).

use kubernetes_rs_common::resources::PersistentVolume;
use kubernetes_rs_common::Result;
use kubernetes_rs_controller_pv::pv_binder::PVBinderController;
use kubernetes_rs_storage::memory::MemoryStorage;
use kubernetes_rs_storage::{build_key, Storage, WatchStream};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

/// Watches deliver nothing and lists fail until healed, so only the periodic
/// sync can hand a key to the workers.
#[derive(Default)]
struct Unwatched {
    inner: MemoryStorage,
    healed: AtomicBool,
}

#[async_trait::async_trait]
impl Storage for Unwatched {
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
    async fn update_raw(&self, key: &str, value: &serde_json::Value) -> Result<()> {
        self.inner.update_raw(key, value).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key).await
    }
    async fn list<T>(&self, prefix: &str) -> Result<Vec<T>>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
    {
        if !self.healed.load(SeqCst) {
            return Err(kubernetes_rs_common::Error::Internal(
                "connection refused".to_string(),
            ));
        }
        self.inner.list(prefix).await
    }
    async fn watch(&self, _prefix: &str) -> Result<WatchStream> {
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

#[tokio::test]
async fn run_syncs_at_the_configured_period() {
    let storage = Arc::new(Unwatched::default());
    let key = build_key("persistentvolumes", None, "pv1");
    let volume: PersistentVolume = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "PersistentVolume",
        "metadata": {"name": "pv1"},
        "spec": {
            "capacity": {"storage": "1Gi"},
            "accessModes": ["ReadWriteOnce"],
            "hostPath": {"path": "/tmp/pv1"}
        }
    }))
    .unwrap();
    storage.create(&key, &volume).await.unwrap();

    let controller = Arc::new(
        PVBinderController::new(storage.clone()).with_sync_period(Duration::from_millis(100)),
    );
    let run = tokio::spawn(controller.run());
    tokio::time::sleep(Duration::from_millis(50)).await;
    storage.healed.store(true, SeqCst);

    // syncVolume marks an unclaimed volume Available.
    let mut phase = None;
    for _ in 0..100 {
        let got: serde_json::Value = storage.get(&key).await.unwrap();
        phase = got["status"]["phase"].as_str().map(str::to_string);
        if phase.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    run.abort();
    assert_eq!(phase.as_deref(), Some("Available"));
}
