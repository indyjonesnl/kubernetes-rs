//! The ResourceSlice informer store the DynamicResources plugin reads.
//!
//! `resourceslicetracker.Tracker.ListPatchedResourceSlices`
//! (`staging/src/k8s.io/dynamic-resource-allocation/resourceslice/tracker/tracker.go:256-262`)
//! lists the informer store; `scheduler.go:328-345` builds the tracker over
//! that informer. DeviceTaintRules are applied by the caller.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use kubernetes_rs_common::resources::ResourceSlice;

/// Slices by name (they are cluster scoped), fed by the informer handler.
#[derive(Default)]
pub struct ResourceSliceCache {
    slices: Mutex<BTreeMap<String, ResourceSlice>>,
    synced: AtomicBool,
}

impl ResourceSliceCache {
    /// An informer add or update.
    pub fn insert(&self, slice: ResourceSlice) {
        self.lock().insert(slice.metadata.name.clone(), slice);
    }

    /// An informer delete.
    pub fn remove(&self, slice: &ResourceSlice) {
        self.lock().remove(&slice.metadata.name);
    }

    /// `HasSynced`: the informer's initial list is in the store.
    pub fn mark_synced(&self) {
        self.synced.store(true, Ordering::SeqCst);
    }

    /// The store's content, `None` while no synced informer feeds it.
    pub fn list(&self) -> Option<Vec<ResourceSlice>> {
        self.synced
            .load(Ordering::SeqCst)
            .then(|| self.lock().values().cloned().collect())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ResourceSlice>> {
        self.slices.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use kubernetes_rs_common::signal::ShutdownContext;
    use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};

    use super::*;
    use crate::data_plane::DataPlane;
    use crate::queue::{ActionType, EventResource, PriorityQueue, PriorityQueueOptions};

    fn slice(name: &str) -> ResourceSlice {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "resource.k8s.io/v1",
            "kind": "ResourceSlice",
            "metadata": {"name": name},
            "spec": {"driver": "d", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}}
        }))
        .unwrap()
    }

    async fn wait_for(cache: &ResourceSliceCache, names: &[&str]) {
        let listed = || {
            cache
                .list()
                .map(|l| l.into_iter().map(|s| s.metadata.name).collect::<Vec<_>>())
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while listed().is_none_or(|l| l != names) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("want {names:?}, got {:?}", listed()));
    }

    /// The informer keeps the store current: initial list, add, delete.
    #[tokio::test]
    async fn the_resource_slice_informer_feeds_the_store() {
        let storage = Arc::new(MemoryStorage::new());
        let key = |n: &str| build_key("resourceslices", None, n);
        storage.create(&key("a"), &slice("a")).await.unwrap();
        let data = DataPlane::Storage(Arc::clone(&storage));
        let queue = PriorityQueue::new(
            crate::queue::priority_sort_less(),
            PriorityQueueOptions::default(),
        );
        let gvk_map = [(EventResource::ResourceSlice, ActionType::ADD)].into();
        let claims = crate::queue::dra_hints::ResourceClaimCache::new(Arc::default());
        let cache = Arc::new(ResourceSliceCache::default());
        assert_eq!(cache.list().map(|l| l.len()), None);

        let syncs = crate::resource_events::add_resource_event_handlers(
            &data,
            &queue,
            &gvk_map,
            Duration::from_millis(10),
            &claims,
            &cache,
            &ShutdownContext::default(),
        );
        crate::resource_events::wait_for_handlers_sync(&syncs).await;
        cache.mark_synced();
        wait_for(&cache, &["a"]).await;

        storage.create(&key("b"), &slice("b")).await.unwrap();
        wait_for(&cache, &["a", "b"]).await;
        storage.delete(&key("a")).await.unwrap();
        wait_for(&cache, &["b"]).await;
    }
}
