//! Resource event handlers that feed the scheduling queue.
//!
//! Ported from upstream (release-1.35):
//! - `pkg/scheduler/scheduler.go`: `unionedGVKs` (`:635-647`), the union of
//!   every profile's registered `ClusterEvent` action types per resource.
//! - `pkg/scheduler/eventhandlers.go`: `addAllEventHandlers` (`:479-726`),
//!   in particular `buildEvtResHandler` (`:535-579`) and the per-resource
//!   `switch gvk` (`:581-710`): an informer is only started for a resource
//!   some enabled plugin's `EventsToRegister` names, a handler is only
//!   installed for the action types registered for it, and each handler calls
//!   `SchedulingQueue.MoveAllToActiveOrBackoffQueue(evt, oldObj, newObj, nil)`.
//!
//! Covered here: PersistentVolume, PersistentVolumeClaim, StorageClass,
//! CSINode, CSIDriver, CSIStorageCapacity, VolumeAttachment, ResourceClaim,
//! ResourceSlice and DeviceClass. Workload (GenericWorkload gate, off in
//! 1.35) and the dynamic-informer fallback for custom resources are not
//! watched. Deviation: upstream's DRA handlers hang off the DRA manager's
//! caches (`resourceClaimCache`, `resourceSliceTracker`, the extended-resource
//! cache for DeviceClass); here they are plain list/watches.

use crate::data_plane::spawn_until_stopped;
use crate::data_plane::DataPlane;
use crate::default_selector_listers::DefaultSelectorListers;
use crate::queue::dra_hints::ResourceClaimCache;
use crate::queue::{
    ActionType, ClusterEvent, EventObject, EventResource, PriorityQueue, QueueingHintMapPerProfile,
};
use crate::resource_slice_cache::ResourceSliceCache;
use futures::StreamExt;
use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule;
use kubernetes_rs_common::resources::{
    CSIDriver, CSINode, CSIStorageCapacity, DeviceClass, PersistentVolume, PersistentVolumeClaim,
    ReplicaSet, ReplicationController, ResourceClaim, ResourceSlice, Service, StatefulSet,
    StorageClass, VolumeAttachment,
};
use kubernetes_rs_common::signal::ShutdownContext;
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_storage::{Storage, WatchEvent};
use serde::{de::DeserializeOwned, Serialize};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// `unionedGVKs` (`scheduler.go:635-647`).
pub fn unioned_gvks(per_profile: &QueueingHintMapPerProfile) -> HashMap<EventResource, ActionType> {
    let mut gvk_map: HashMap<EventResource, ActionType> = HashMap::new();
    for hints in per_profile.values() {
        for evt in hints.keys() {
            *gvk_map.entry(evt.resource).or_insert(ActionType::NONE) |= evt.action_type;
        }
    }
    gvk_map
}

/// An object an event handler can key and version.
pub trait Watched: Serialize + DeserializeOwned + Clone + Send + Sync + 'static {
    fn meta(&self) -> &ObjectMeta;
}

macro_rules! watched {
    ($($t:ty),*) => {$(impl Watched for $t { fn meta(&self) -> &ObjectMeta { &self.metadata } })*};
}
watched!(
    PersistentVolume,
    PersistentVolumeClaim,
    StorageClass,
    CSINode,
    CSIDriver,
    CSIStorageCapacity,
    VolumeAttachment,
    ResourceClaim,
    ResourceSlice,
    DeviceClass,
    DeviceTaintRule,
    Service,
    ReplicationController,
    ReplicaSet,
    StatefulSet
);

fn object_key(m: &ObjectMeta) -> String {
    format!("{}/{}", m.namespace.as_deref().unwrap_or(""), m.name)
}

/// Mirrors an upsert (`false`) / delete (`true`) into an informer-style cache.
type StoreFn<T> = Box<dyn Fn(&T, bool) + Send + Sync>;

/// `buildEvtResHandler` (`eventhandlers.go:535-579`) for one resource. Our
/// watches deliver only the new object, so the last-seen copy per key
/// supplies the informer's `oldObj`.
pub struct ResourceEventHandler<T> {
    queue: Arc<PriorityQueue>,
    resource: EventResource,
    at: ActionType,
    seen: HashMap<String, T>,
    /// The informer cache the handler runs behind: kept current before an
    /// event is dispatched, so hint functions reading it see the new state.
    store: Option<StoreFn<T>>,
}

/// The body of `buildEvtResHandler`'s three funcs.
fn dispatch_event<T: Watched>(
    queue: &PriorityQueue,
    resource: EventResource,
    at: ActionType,
    old: Option<T>,
    new: Option<T>,
) {
    let evt = ClusterEvent::new(resource, at);
    debug!(event = %evt.label(), "resource event");
    // buildEvtResHandler (eventhandlers.go:520-580): `start := time.Now()`
    // ... `metrics.EventHandlingLatency.WithLabelValues(evt.Label())
    // .Observe(metrics.SinceInSeconds(start))`.
    let start = std::time::Instant::now();
    queue.move_all_to_active_or_backoff_queue(
        &evt,
        old.map(|o| Arc::new(o) as Arc<EventObject>),
        new.map(|n| Arc::new(n) as Arc<EventObject>),
        None,
    );
    crate::metrics::metrics()
        .event_handling_latency
        .with_label_values(&[evt.label().as_str()])
        .observe(start.elapsed().as_secs_f64());
}

impl<T: Watched> ResourceEventHandler<T> {
    pub fn new(queue: Arc<PriorityQueue>, resource: EventResource, at: ActionType) -> Self {
        Self {
            queue,
            resource,
            at,
            seen: HashMap::new(),
            store: None,
        }
    }

    fn dispatch(&self, at: ActionType, old: Option<T>, new: Option<T>) {
        dispatch_event(&self.queue, self.resource, at, old, new);
    }

    /// `AddFunc` / `UpdateFunc`: the first sighting of a key is an add, later
    /// ones updates. An unchanged resourceVersion never fires (informer
    /// resync period 0, `options.go:336`), so relists stay quiet.
    pub fn on_upsert(&mut self, obj: T) {
        if let Some(store) = &self.store {
            store(&obj, false);
        }
        let key = object_key(obj.meta());
        match self.seen.insert(key, obj.clone()) {
            None => {
                if self.at.contains(ActionType::ADD) {
                    self.dispatch(ActionType::ADD, None, Some(obj));
                }
            }
            Some(old) => {
                let rv = obj.meta().resource_version.as_ref();
                if rv.is_some() && rv == old.meta().resource_version.as_ref() {
                    return;
                }
                if self.at.contains(ActionType::UPDATE) {
                    self.dispatch(ActionType::UPDATE, Some(old), Some(obj));
                }
            }
        }
    }

    /// `DeleteFunc`: only objects the handler knew about.
    pub fn on_delete(&mut self, obj: T) {
        if let Some(store) = &self.store {
            store(&obj, true);
        }
        if self.seen.remove(&object_key(obj.meta())).is_none() {
            return;
        }
        if self.at.contains(ActionType::DELETE) {
            self.dispatch(ActionType::DELETE, Some(obj), None);
        }
    }

    /// Replay what a (re)list shows: adds/updates, and deletes for keys that
    /// disappeared while the watch was down.
    pub fn resync(&mut self, items: Vec<T>) {
        let live: HashSet<String> = items.iter().map(|o| object_key(o.meta())).collect();
        for item in items {
            self.on_upsert(item);
        }
        let gone: Vec<T> = self
            .seen
            .iter()
            .filter(|(k, _)| !live.contains(*k))
            .map(|(_, o)| o.clone())
            .collect();
        for obj in gone {
            self.on_delete(obj);
        }
    }
}

/// Storage mode: watch `/registry/<prefix>`; (re)list on every (re)connect
/// to cover the gap, like an informer's relist.
async fn run_storage_feed<T: Watched, S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    prefix: String,
    mut handler: ResourceEventHandler<T>,
    retry: Duration,
    synced: Arc<AtomicBool>,
) {
    loop {
        // Watch first, then list: events between the two are replayed from
        // the stream and deduplicated by resourceVersion.
        let mut watch = match storage.watch(&prefix).await {
            Ok(w) => w,
            Err(e) => {
                warn!("scheduler: watch {} failed: {}, retrying", prefix, e);
                tokio::time::sleep(retry).await;
                continue;
            }
        };
        match storage.list::<T>(&prefix).await {
            Ok(items) => {
                handler.resync(items);
                // `HasSynced`: the initial list has been delivered to the handler.
                synced.store(true, Ordering::SeqCst);
            }
            Err(e) => warn!("scheduler: list {} failed: {}", prefix, e),
        }
        loop {
            match watch.next().await {
                Some(Ok(WatchEvent::Added(_, v) | WatchEvent::Modified(_, v))) => {
                    match serde_json::from_str::<T>(&v) {
                        Ok(o) => handler.on_upsert(o),
                        Err(e) => warn!("scheduler: cannot decode watched {}: {}", prefix, e),
                    }
                }
                Some(Ok(WatchEvent::Deleted(_, v))) => match serde_json::from_str::<T>(&v) {
                    Ok(o) => handler.on_delete(o),
                    Err(e) => warn!("scheduler: cannot decode deleted {}: {}", prefix, e),
                },
                Some(Err(e)) => {
                    warn!("scheduler: watch {} error: {}, reconnecting", prefix, e);
                    break;
                }
                None => break,
            }
        }
        tokio::time::sleep(retry).await;
    }
}

/// API mode: a reflector over `path`, subscribed before it runs. A lagged or
/// closed subscription falls back to a relist from the reflector store.
fn spawn_api_feed<T: Watched>(
    stop: &ShutdownContext,
    api: &crate::data_plane::ApiBackend,
    path: &'static str,
    mut handler: ResourceEventHandler<T>,
    synced: Arc<AtomicBool>,
) {
    use kubernetes_rs_client::reflector::{ApiListWatch, Reflector, StoreEvent};
    let lw = Arc::new(ApiListWatch::new(Arc::clone(&api.client), path));
    let key_fn: fn(&T) -> String = |o| object_key(o.meta());
    let reflector = Arc::new(Reflector::new(lw, key_fn));
    let mut sub = reflector.subscribe();
    let runner = Arc::clone(&reflector);
    spawn_until_stopped(stop, async move { runner.run().await });
    spawn_until_stopped(stop, async move {
        // `HasSynced`: the reflector's initial list is in the store (the
        // informer delivers it to the handler as adds; see the note above).
        reflector.wait_for_cache_sync().await;
        handler.resync(reflector.store().items());
        synced.store(true, Ordering::SeqCst);
        loop {
            match sub.recv().await {
                // A key the handler has not seen is surfaced as the add the
                // informer reported.
                Ok(StoreEvent::Added(o) | StoreEvent::Modified { new: o, .. }) => {
                    handler.on_upsert(o)
                }
                Ok(
                    StoreEvent::Deleted(o)
                    | StoreEvent::DeletedFinalStateUnknown { obj: Some(o), .. },
                ) => handler.on_delete(o),
                Ok(StoreEvent::DeletedFinalStateUnknown { obj: None, .. }) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    handler.resync(reflector.store().items());
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            }
        }
    });
}

/// The DeviceTaintRule handler of the ResourceSlice tracker
/// (`tracker.go` `deviceTaintAdd`/`Update`/`Delete`), started under
/// `DRADeviceTaintRules` (`scheduler.go:341-344`). It registers no queue
/// event of its own: a rule that changes a slice's taints reaches the
/// scheduler's ResourceSlice handler as an update of that slice.
fn start_device_taint_rule_feed<S: Storage + Send + Sync + 'static>(
    data: &DataPlane<S>,
    queue: &Arc<PriorityQueue>,
    gvk_map: &HashMap<EventResource, ActionType>,
    retry: Duration,
    syncs: &RefCell<Vec<Arc<AtomicBool>>>,
    slices: &Arc<ResourceSliceCache>,
    stop: &ShutdownContext,
) {
    let resource = EventResource::ResourceSlice;
    let Some(slice_at) = gvk_map.get(&resource).copied() else {
        return;
    };
    if !enabled(Feature::DRADeviceTaintRules) {
        return;
    }
    let store: StoreFn<DeviceTaintRule> = Box::new({
        let (slices, queue) = (Arc::clone(slices), Arc::clone(queue));
        move |rule: &DeviceTaintRule, deleted| {
            let updates = if deleted {
                slices.remove_rule(rule)
            } else {
                slices.insert_rule(rule.clone())
            };
            if !slice_at.contains(ActionType::UPDATE) {
                return;
            }
            for (old, new) in updates {
                dispatch_event(&queue, resource, ActionType::UPDATE, Some(old), Some(new));
            }
        }
    });
    // Its own action types are empty, so the handler only feeds the store.
    start_feed::<DeviceTaintRule, S>(
        data,
        queue,
        &HashMap::from([(resource, ActionType::NONE)]),
        resource,
        "devicetaintrules",
        "/apis/resource.k8s.io/v1alpha3/devicetaintrules",
        retry,
        syncs,
        Some(store),
        stop,
    );
}

#[allow(clippy::too_many_arguments)]
fn start_feed<T: Watched, S: Storage + Send + Sync + 'static>(
    data: &DataPlane<S>,
    queue: &Arc<PriorityQueue>,
    gvk_map: &HashMap<EventResource, ActionType>,
    resource: EventResource,
    prefix: &str,
    path: &'static str,
    retry: Duration,
    syncs: &RefCell<Vec<Arc<AtomicBool>>>,
    store: Option<StoreFn<T>>,
    stop: &ShutdownContext,
) {
    let Some(at) = gvk_map.get(&resource).copied() else {
        return;
    };
    // `registeredHandlers` (eventhandlers.go:723): one registration per
    // handler, each reporting `HasSynced`.
    let synced = Arc::new(AtomicBool::new(false));
    syncs.borrow_mut().push(Arc::clone(&synced));
    let mut handler = ResourceEventHandler::<T>::new(Arc::clone(queue), resource, at);
    handler.store = store;
    match data {
        DataPlane::Api(api) => spawn_api_feed::<T>(stop, api, path, handler, synced),
        DataPlane::Storage(s) => {
            spawn_until_stopped(
                stop,
                run_storage_feed::<T, S>(
                    Arc::clone(s),
                    kubernetes_rs_storage::build_prefix(prefix, None),
                    handler,
                    retry,
                    synced,
                ),
            );
        }
    }
}

/// The informers of `PodTopologySpread.setListers` (`plugin.go:128-133`),
/// feeding the listers the queueing hints read. Like any informer of the
/// factory they sync before scheduling starts: add the returned flags to the
/// ones given to [`wait_for_handlers_sync`]. No queue event is registered for
/// these resources, so the handlers only keep `listers` current.
pub fn start_default_selector_feeds<S: Storage + Send + Sync + 'static>(
    data: &DataPlane<S>,
    queue: &Arc<PriorityQueue>,
    listers: &DefaultSelectorListers,
    retry: Duration,
    stop: &ShutdownContext,
) -> Vec<Arc<AtomicBool>> {
    let syncs = RefCell::new(Vec::new());
    // `ActionType::NONE` under any resource: nothing is ever dispatched.
    let resource = EventResource::Pod;
    let none = HashMap::from([(resource, ActionType::NONE)]);
    macro_rules! feed {
        ($t:ty, $store:ident, $prefix:literal, $path:literal) => {{
            let listers = listers.clone();
            let store: StoreFn<$t> = Box::new(move |o, deleted| listers.$store(o, deleted));
            start_feed::<$t, S>(
                data,
                queue,
                &none,
                resource,
                $prefix,
                $path,
                retry,
                &syncs,
                Some(store),
                stop,
            );
        }};
    }
    feed!(Service, service, "services", "/api/v1/services");
    feed!(
        ReplicationController,
        replication_controller,
        "replicationcontrollers",
        "/api/v1/replicationcontrollers"
    );
    feed!(
        ReplicaSet,
        replica_set,
        "replicasets",
        "/apis/apps/v1/replicasets"
    );
    feed!(
        StatefulSet,
        stateful_set,
        "statefulsets",
        "/apis/apps/v1/statefulsets"
    );
    syncs.into_inner()
}

/// The resource arms of `addAllEventHandlers`' `switch gvk`
/// (`eventhandlers.go:581-710`): start a feed for each resource named in
/// `gvk_map`. Returns the handler registrations' `HasSynced` flags
/// (`sched.registeredHandlers`, `eventhandlers.go:723`) for
/// [`wait_for_handlers_sync`].
pub fn add_resource_event_handlers<S: Storage + Send + Sync + 'static>(
    data: &DataPlane<S>,
    queue: &Arc<PriorityQueue>,
    gvk_map: &HashMap<EventResource, ActionType>,
    retry: Duration,
    claims: &ResourceClaimCache,
    slices: &Arc<ResourceSliceCache>,
    stop: &ShutdownContext,
) -> Vec<Arc<AtomicBool>> {
    use EventResource as R;
    let syncs = RefCell::new(Vec::new());
    start_feed::<CSINode, S>(
        data,
        queue,
        gvk_map,
        R::CsiNode,
        "csinodes",
        "/apis/storage.k8s.io/v1/csinodes",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<CSIDriver, S>(
        data,
        queue,
        gvk_map,
        R::CsiDriver,
        "csidrivers",
        "/apis/storage.k8s.io/v1/csidrivers",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<CSIStorageCapacity, S>(
        data,
        queue,
        gvk_map,
        R::CsiStorageCapacity,
        "csistoragecapacities",
        "/apis/storage.k8s.io/v1/csistoragecapacities",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<PersistentVolume, S>(
        data,
        queue,
        gvk_map,
        R::PersistentVolume,
        "persistentvolumes",
        "/api/v1/persistentvolumes",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<PersistentVolumeClaim, S>(
        data,
        queue,
        gvk_map,
        R::PersistentVolumeClaim,
        "persistentvolumeclaims",
        "/api/v1/persistentvolumeclaims",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<StorageClass, S>(
        data,
        queue,
        gvk_map,
        R::StorageClass,
        "storageclasses",
        "/apis/storage.k8s.io/v1/storageclasses",
        retry,
        &syncs,
        None,
        stop,
    );
    start_feed::<VolumeAttachment, S>(
        data,
        queue,
        gvk_map,
        R::VolumeAttachment,
        "volumeattachments",
        "/apis/storage.k8s.io/v1/volumeattachments",
        retry,
        &syncs,
        None,
        stop,
    );
    // DynamicResourceAllocation is GA/on in 1.35 (`eventhandlers.go:638-668`).
    start_feed::<ResourceClaim, S>(
        data,
        queue,
        gvk_map,
        R::ResourceClaim,
        "resourceclaims",
        "/apis/resource.k8s.io/v1/resourceclaims",
        retry,
        &syncs,
        Some(Box::new({
            let claims = claims.clone();
            move |claim: &ResourceClaim, deleted| {
                if deleted {
                    claims.remove(claim)
                } else {
                    claims.insert(claim.clone())
                }
            }
        })),
        stop,
    );
    start_feed::<ResourceSlice, S>(
        data,
        queue,
        gvk_map,
        R::ResourceSlice,
        "resourceslices",
        "/apis/resource.k8s.io/v1/resourceslices",
        retry,
        &syncs,
        Some(Box::new({
            let slices = Arc::clone(slices);
            move |slice: &ResourceSlice, deleted| {
                if deleted {
                    slices.remove(slice)
                } else {
                    slices.insert(slice.clone())
                }
            }
        })),
        stop,
    );
    start_device_taint_rule_feed(data, queue, gvk_map, retry, &syncs, slices, stop);
    start_feed::<DeviceClass, S>(
        data,
        queue,
        gvk_map,
        R::DeviceClass,
        "deviceclasses",
        "/apis/resource.k8s.io/v1/deviceclasses",
        retry,
        &syncs,
        None,
        stop,
    );
    syncs.into_inner()
}

/// `syncedPollPeriod` (`eventhandlers.go:481`).
const SYNCED_POLL_PERIOD: Duration = Duration::from_millis(100);

/// `Scheduler.WaitForHandlersSync` (`eventhandlers.go:486-495`): poll every
/// `syncedPollPeriod` until every registered handler `HasSynced`.
pub async fn wait_for_handlers_sync(handlers: &[Arc<AtomicBool>]) {
    while !handlers.iter().all(|h| h.load(Ordering::SeqCst)) {
        tokio::time::sleep(SYNCED_POLL_PERIOD).await;
    }
}
