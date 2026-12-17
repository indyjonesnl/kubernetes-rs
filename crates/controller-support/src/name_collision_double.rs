//! Storage double that fails the first N pod creates with `AlreadyExists`, standing in for a generated pod
//! name colliding with one already in the namespace. Shared by the workload controllers' name-retry tests.
//! Moved out of the ReplicationController test module (#5473) so the controller crates can use it.

use kubernetes_rs_storage::memory::MemoryStorage;
use std::sync::Arc;

/// Fails the first `n` pod creates with AlreadyExists, then behaves. Stands
/// in for a generated pod name colliding with one already in the namespace.
pub struct NameCollisionStorage {
    inner: Arc<MemoryStorage>,
    remaining_collisions: std::sync::atomic::AtomicUsize,
}

impl NameCollisionStorage {
    pub fn new(inner: Arc<MemoryStorage>, collisions: usize) -> Self {
        Self {
            inner,
            remaining_collisions: std::sync::atomic::AtomicUsize::new(collisions),
        }
    }
}

#[async_trait::async_trait]
impl kubernetes_rs_storage::Storage for NameCollisionStorage {
    async fn create<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        use std::sync::atomic::Ordering;
        if key.starts_with("/registry/pods/")
            && self
                .remaining_collisions
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                    if n > 0 {
                        Some(n - 1)
                    } else {
                        None
                    }
                })
                .is_ok()
        {
            return Err(kubernetes_rs_common::Error::AlreadyExists(format!(
                "pods {key} already exists"
            )));
        }
        self.inner.create(key, value).await
    }

    async fn get<T>(&self, key: &str) -> kubernetes_rs_common::Result<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.get(key).await
    }

    async fn update<T>(&self, key: &str, value: &T) -> kubernetes_rs_common::Result<T>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.update(key, value).await
    }

    async fn update_raw(
        &self,
        key: &str,
        value: &serde_json::Value,
    ) -> kubernetes_rs_common::Result<()> {
        self.inner.update_raw(key, value).await
    }

    async fn delete(&self, key: &str) -> kubernetes_rs_common::Result<()> {
        self.inner.delete(key).await
    }

    async fn list<T>(&self, prefix: &str) -> kubernetes_rs_common::Result<Vec<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        self.inner.list(prefix).await
    }

    async fn watch(
        &self,
        prefix: &str,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
        self.inner.watch(prefix).await
    }

    async fn watch_from_revision(
        &self,
        prefix: &str,
        revision: i64,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_storage::WatchStream> {
        self.inner.watch_from_revision(prefix, revision).await
    }

    async fn current_revision(&self) -> kubernetes_rs_common::Result<i64> {
        self.inner.current_revision().await
    }

    async fn is_revision_compacted(&self, revision: i64) -> kubernetes_rs_common::Result<bool> {
        self.inner.is_revision_compacted(revision).await
    }
}
