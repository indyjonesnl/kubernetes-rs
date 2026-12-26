//! The `resourceslicetracker.Tracker` the DynamicResources plugin reads
//! (`staging/src/k8s.io/dynamic-resource-allocation/resourceslice/tracker/tracker.go`):
//! the ResourceSlice informer store with the matching DeviceTaintRules applied.
//! `scheduler.go:328-345` builds it over the informers; the DeviceTaintRule
//! one only feeds it under `DRADeviceTaintRules`, so with the gate off there
//! are no rules and the slices are listed as they are.
//!
//! Upstream also re-syncs every slice on DeviceClass events. In release-1.35
//! `applyPatches` does not read classes, so those never change a slice and
//! are not subscribed to here.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule;
use kubernetes_rs_common::resources::ResourceSlice;

use crate::device_taint_rules::apply_device_taint_rules;

/// A patched slice before and after a DeviceTaintRule change.
pub type SliceUpdate = (ResourceSlice, ResourceSlice);

/// Slices and rules by name (both are cluster scoped), fed by the informer
/// handlers.
#[derive(Default)]
pub struct ResourceSliceCache {
    store: Mutex<Store>,
    synced: AtomicBool,
}

#[derive(Default)]
struct Store {
    slices: BTreeMap<String, ResourceSlice>,
    /// `patchedResourceSlices`, holding only the slices a rule changes, so
    /// that unpatched ones are not stored twice.
    patched: BTreeMap<String, ResourceSlice>,
    rules: BTreeMap<String, DeviceTaintRule>,
}

impl Store {
    fn view(&self, name: &str) -> Option<&ResourceSlice> {
        self.patched.get(name).or_else(|| self.slices.get(name))
    }

    /// `syncSlice`: patch one stored slice again.
    fn sync(&mut self, name: &str) {
        let patched = self
            .slices
            .get(name)
            .and_then(|slice| apply_device_taint_rules(slice, self.rules.values()));
        match patched {
            Some(p) => self.patched.insert(name.to_string(), p),
            None => self.patched.remove(name),
        };
    }

    /// Patch every slice again and report those whose taints changed
    /// (`syncSlice` without `sendEvent`: only the taints are compared).
    fn sync_all(&mut self) -> Vec<SliceUpdate> {
        let names: Vec<String> = self.slices.keys().cloned().collect();
        let mut updates = Vec::new();
        for name in names {
            let Some(old) = self.view(&name).cloned() else {
                continue;
            };
            self.sync(&name);
            if let Some(new) = self.view(&name) {
                let taints = |s: &ResourceSlice| {
                    s.spec
                        .devices
                        .iter()
                        .map(|d| d.taints.clone())
                        .collect::<Vec<_>>()
                };
                if taints(&old) != taints(new) {
                    updates.push((old, new.clone()));
                }
            }
        }
        updates
    }
}

impl ResourceSliceCache {
    /// A ResourceSlice informer add or update.
    pub fn insert(&self, slice: ResourceSlice) {
        let mut store = self.lock();
        let name = slice.metadata.name.clone();
        store.slices.insert(name.clone(), slice);
        store.sync(&name);
    }

    /// A ResourceSlice informer delete.
    pub fn remove(&self, slice: &ResourceSlice) {
        let mut store = self.lock();
        store.slices.remove(&slice.metadata.name);
        store.patched.remove(&slice.metadata.name);
    }

    /// A DeviceTaintRule informer add or update: the slices it changed.
    pub fn insert_rule(&self, rule: DeviceTaintRule) -> Vec<SliceUpdate> {
        let mut store = self.lock();
        store.rules.insert(rule.metadata.name.clone(), rule);
        store.sync_all()
    }

    /// A DeviceTaintRule informer delete: the slices it changed.
    pub fn remove_rule(&self, rule: &DeviceTaintRule) -> Vec<SliceUpdate> {
        let mut store = self.lock();
        store.rules.remove(&rule.metadata.name);
        store.sync_all()
    }

    /// `HasSynced`: the informers' initial lists are in the store.
    pub fn mark_synced(&self) {
        self.synced.store(true, Ordering::SeqCst);
    }

    /// `ListPatchedResourceSlices`, `None` while no synced informer feeds it.
    pub fn list(&self) -> Option<Vec<ResourceSlice>> {
        self.synced.load(Ordering::SeqCst).then(|| {
            let store = self.lock();
            store
                .slices
                .keys()
                .filter_map(|name| store.view(name).cloned())
                .collect()
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Store> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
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

    fn rule(name: &str, key: &str, device: Option<&str>) -> DeviceTaintRule {
        let mut spec = serde_json::json!({"taint": {"key": key, "effect": "NoSchedule"}});
        if let Some(d) = device {
            spec["deviceSelector"] = serde_json::json!({"device": d});
        }
        serde_json::from_value(serde_json::json!({"metadata": {"name": name}, "spec": spec}))
            .unwrap()
    }

    fn taints(slice: &ResourceSlice) -> Vec<Vec<&str>> {
        slice
            .spec
            .devices
            .iter()
            .map(|d| d.taints.iter().map(|t| t.key.as_str()).collect())
            .collect()
    }

    /// Rules append to the slice's own taints, a rule that matches nothing
    /// reports no update, and neither does a repeated one; a later slice
    /// update is patched too.
    #[test]
    fn rules_patch_stored_slices_and_report_only_changes() {
        let cache = ResourceSliceCache::default();
        cache.mark_synced();
        let mut a = slice("a");
        a.spec.devices = serde_json::from_value(serde_json::json!([
            {"name": "dev0", "taints": [{"key": "pre", "effect": "NoSchedule"}]},
            {"name": "dev1"}
        ]))
        .unwrap();
        cache.insert(a.clone());

        assert!(cache
            .insert_rule(rule("r0", "none", Some("dev9")))
            .is_empty());
        let updates = cache.insert_rule(rule("r1", "first", Some("dev0")));
        assert_eq!(updates.len(), 1);
        assert_eq!(taints(&updates[0].0), [vec!["pre"], vec![]]);
        assert_eq!(taints(&updates[0].1), [vec!["pre", "first"], vec![]]);
        assert!(cache
            .insert_rule(rule("r1", "first", Some("dev0")))
            .is_empty());

        cache.insert(a);
        assert_eq!(
            taints(&cache.list().unwrap()[0]),
            [vec!["pre", "first"], vec![]]
        );
        let updates = cache.remove_rule(&rule("r1", "first", Some("dev0")));
        assert_eq!(taints(&updates[0].1), [vec!["pre"], vec![]]);
        assert_eq!(taints(&cache.list().unwrap()[0]), [vec!["pre"], vec![]]);
    }

    /// The tracker with `EnableDeviceTaintRules` (tracker.go `syncSlice`): the
    /// listed slices carry the matching rules' taints, and a rule change that
    /// alters them is a ResourceSlice update event for the queue.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_device_taint_rule_patches_the_slices_and_fires_a_slice_update() {
        use crate::queue::{ClusterEvent, PriorityQueueOptions, QueueingHint};
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        use std::sync::atomic::AtomicUsize;

        let _gate = with_feature(Feature::DRADeviceTaintRules, true);
        let storage = Arc::new(MemoryStorage::new());
        let mut a = slice("a");
        a.spec.devices = serde_json::from_value(serde_json::json!([{"name": "dev0"}])).unwrap();
        storage
            .create(&build_key("resourceslices", None, "a"), &a)
            .await
            .unwrap();

        let events = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&events);
        let update = ClusterEvent::new(EventResource::ResourceSlice, ActionType::UPDATE);
        let hints: crate::queue::QueueingHintMap = [(
            update,
            vec![crate::queue::QueueingHintFunction {
                plugin_name: "P".to_string(),
                queueing_hint_fn: Arc::new(move |_, _, _| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(QueueingHint::QueueSkip)
                }),
            }],
        )]
        .into();
        let queue = PriorityQueue::new(
            crate::queue::priority_sort_less(),
            PriorityQueueOptions {
                queueing_hint_map: [(crate::profile::DEFAULT_SCHEDULER_NAME.to_string(), hints)]
                    .into(),
                ..Default::default()
            },
        );
        // A pod rejected by "P": the only kind of pod events are evaluated for.
        queue.add(
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "p", "namespace": "ns", "uid": "u"}, "spec": {}
            }))
            .unwrap(),
        );
        let mut p_info = queue.pop().await.unwrap();
        p_info.unschedulable_plugins = ["P".to_string()].into();
        queue
            .add_unschedulable_if_not_present(p_info, queue.scheduling_cycle())
            .unwrap();

        let data = DataPlane::Storage(Arc::clone(&storage));
        let gvk_map = [(EventResource::ResourceSlice, ActionType::UPDATE)].into();
        let claims = crate::queue::dra_hints::ResourceClaimCache::new(Arc::default());
        let cache = Arc::new(ResourceSliceCache::default());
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

        let taint_keys = || {
            cache.list().unwrap()[0].spec.devices[0]
                .taints
                .iter()
                .map(|t| t.key.clone())
                .collect::<Vec<_>>()
        };
        let wait_for_taints = |want: &'static [&'static str]| async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                while taint_keys() != want {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("want taints {want:?}, got {:?}", taint_keys()));
        };

        let rule_key = build_key("devicetaintrules", None, "r");
        let rule: serde_json::Value = serde_json::json!({
            "apiVersion": "resource.k8s.io/v1alpha3",
            "kind": "DeviceTaintRule",
            "metadata": {"name": "r"},
            "spec": {"taint": {"key": "example.com/broken", "effect": "NoSchedule"}}
        });
        assert_eq!(events.load(Ordering::SeqCst), 0);
        storage.create(&rule_key, &rule).await.unwrap();
        wait_for_taints(&["example.com/broken"]).await;
        assert_eq!(events.load(Ordering::SeqCst), 1);

        storage.delete(&rule_key).await.unwrap();
        wait_for_taints(&[]).await;
        assert_eq!(events.load(Ordering::SeqCst), 2);
    }
}
