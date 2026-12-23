use crate::address_type::{address_types_for_service, get_endpoint_addresses};
use crate::endpointslice_tracker::EndpointSliceTracker;
use crate::events::record_warning;
use crate::trigger_time_tracker::{format_rfc3339_nano, TriggerTimeTracker};
use anyhow::{anyhow, Result};
use futures::StreamExt;
use kubernetes_rs_common::names::simple_name_generator;
use kubernetes_rs_common::resources::endpointslice::{
    Endpoint, EndpointConditions, EndpointPort, EndpointReference,
};
use kubernetes_rs_common::resources::{EndpointSlice, Pod, Service};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_controller_support::pod_creation::is_namespace_terminating_rejection;
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, Storage, WatchEvent, WorkQueue,
};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info};

/// How often the watch loop re-enqueues every Service as a safety
/// net. Upstream has no such controller-level sweep: it is purely event
/// driven, and only its informers resync, every `MinResyncPeriod`
/// (`staging/src/k8s.io/controller-manager/config/v1alpha1/defaults.go:31-33`,
/// 12h; `ResyncPeriod` in `cmd/kube-controller-manager/app/controllermanager.go:176-181`
/// multiplies it by a random 1-2 factor, see [`resync_period`]). Each
/// resync re-fires the service handler, `onServiceUpdate`
/// (`endpointslice_controller.go:122-126`). This replaces a 5s sweep (#2208).
/// Carry the identity of the stored slice over to the slice about to replace it.
///
/// Upstream updates `existingSlice.DeepCopy()` with the new endpoints and
/// labels (staging/src/k8s.io/endpointslice/reconciler.go:551, :559), so the
/// object it PUTs keeps the stored UID. The API server turns a non-empty
/// `metadata.uid` on an update into a UID precondition
/// (`defaultUpdatedObjectInfo.Preconditions`,
/// staging/src/k8s.io/apiserver/pkg/registry/rest/update.go:188-203), so a
/// freshly built slice carrying a new random UID is a permanent 409 once
/// EndpointSlice is served by the generic Store (#2108).
fn adopt_existing_identity(slice: &mut EndpointSlice, existing: &EndpointSlice) {
    slice.metadata.uid = existing.metadata.uid.clone();
    slice.metadata.creation_timestamp = existing.metadata.creation_timestamp;
    slice.metadata.resource_version = existing.metadata.resource_version.clone();
}

pub const MANAGED_BY_LABEL: &str = "endpointslice.kubernetes.io/managed-by";
pub const SERVICE_NAME_LABEL: &str = "kubernetes.io/service-name";
pub const CONTROLLER_NAME: &str = "endpointslice-controller.k8s.io";

/// `endpointSliceChangeMinSyncDelay`
/// (pkg/controller/endpointslice/endpointslice_controller.go:69).
const ENDPOINT_SLICE_CHANGE_MIN_SYNC_DELAY: std::time::Duration = std::time::Duration::from_secs(1);

/// `ManagedByController` (staging/src/k8s.io/endpointslice/reconciler.go:666-669).
fn managed_by_controller(slice: &EndpointSlice) -> bool {
    slice
        .metadata
        .labels
        .as_ref()
        .and_then(|l| l.get(MANAGED_BY_LABEL))
        .map(String::as_str)
        == Some(CONTROLLER_NAME)
}

/// `ServiceControllerKey` (staging/src/k8s.io/endpointslice/utils.go:201-210,
/// `ns/<service-name label>`; no label -> error -> nothing queued), in the
/// `services/ns/name` form this controller's queue uses.
fn service_controller_key(slice: &EndpointSlice) -> Option<String> {
    let svc = slice
        .metadata
        .labels
        .as_ref()?
        .get(SERVICE_NAME_LABEL)
        .filter(|s| !s.is_empty())?;
    Some(format!(
        "services/{}/{}",
        slice.metadata.namespace.as_deref().unwrap_or(""),
        svc
    ))
}

/// What the informer's indexer remembers of a slice, for
/// `onEndpointSliceUpdate`'s `prevObj`: only the labels the handler compares.
#[derive(Clone, Debug, PartialEq)]
pub struct SliceLabels {
    service_name: Option<String>,
    managed_by_controller: bool,
}

impl SliceLabels {
    fn of(slice: &EndpointSlice) -> Self {
        Self {
            service_name: slice
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get(SERVICE_NAME_LABEL))
                .cloned(),
            managed_by_controller: managed_by_controller(slice),
        }
    }
}

/// A slice the Service should have.
struct DesiredSlice {
    address_type: &'static str,
    ports: Vec<EndpointPort>,
    endpoints: Vec<Endpoint>,
}

/// `NewPortMapKey` (staging/src/k8s.io/endpointslice/util/controller_utils.go):
/// the same ports in any order are the same key.
fn port_map_key(ports: &[EndpointPort]) -> Vec<String> {
    let mut key: Vec<String> = ports
        .iter()
        .map(|p| serde_json::to_string(p).unwrap_or_default())
        .collect();
    key.sort();
    key
}

/// Which stored slice each desired slice is written to, and which stored
/// slices are left to delete.
///
/// - `reconcileByAddressType` (reconciler.go:176-187): an owned slice
///   (`ownedBy`, utils.go:158-165) serves the desired slice with its address
///   type and port map.
/// - `finalize` (reconciler.go:413-437): a desired slice without one takes over
///   an owned slice of its address type that would otherwise be deleted.
/// - Otherwise it is `None`: a new slice, to be created (never updated) under
///   a `generateName` name.
fn assign_slice_names(
    service: &Service,
    desired: &[DesiredSlice],
    existing: Vec<EndpointSlice>,
) -> (Vec<Option<String>>, Vec<EndpointSlice>) {
    let owned_by_service =
        |slice: &EndpointSlice| {
            slice.metadata.owner_references.iter().flatten().any(|o| {
                o.uid == service.metadata.uid && o.kind == "Service" && o.api_version == "v1"
            })
        };
    let mut left: Vec<Option<EndpointSlice>> = existing.into_iter().map(Some).collect();
    let mut claim = |matches: &dyn Fn(&EndpointSlice) -> bool| {
        left.iter_mut()
            .find(|s| {
                s.as_ref()
                    .is_some_and(|s| owned_by_service(s) && matches(s))
            })
            .and_then(Option::take)
            .map(|s| s.metadata.name)
    };
    let mut names: Vec<Option<String>> = desired
        .iter()
        .map(|d| {
            claim(&|s| {
                s.address_type == d.address_type && port_map_key(&s.ports) == port_map_key(&d.ports)
            })
        })
        .collect();
    for (name, d) in names.iter_mut().zip(desired) {
        if name.is_none() {
            *name = claim(&|s| s.address_type == d.address_type);
        }
    }
    (names, left.into_iter().flatten().collect())
}

/// Port of `onEndpointSliceAdd` / `onEndpointSliceUpdate` /
/// `onEndpointSliceDelete` (endpointslice_controller.go:542-592): the
/// Services to queue (`queueServiceForEndpointSlice`, :596-610) for one slice
/// watch event. `known` is the informer cache of previous label state, updated
/// here as the indexer is before handlers fire.
pub fn services_to_queue_for_slice_event(
    tracker: &EndpointSliceTracker,
    known: &mut HashMap<String, SliceLabels>,
    event: &WatchEvent,
) -> Vec<String> {
    let (key, value) = match event {
        WatchEvent::Added(k, v) | WatchEvent::Modified(k, v) | WatchEvent::Deleted(k, v) => (k, v),
    };
    let Ok(slice) = serde_json::from_str::<EndpointSlice>(value) else {
        return vec![];
    };
    let current = SliceLabels::of(&slice);
    let add_path = |slice: &EndpointSlice| -> Vec<String> {
        if managed_by_controller(slice) && tracker.should_sync(slice) {
            service_controller_key(slice).into_iter().collect()
        } else {
            vec![]
        }
    };
    match event {
        WatchEvent::Added(..) => {
            known.insert(key.clone(), current);
            add_path(&slice)
        }
        WatchEvent::Modified(..) => {
            let Some(prev) = known.insert(key.clone(), current.clone()) else {
                // Never seen (cannot happen after the initial LIST): an add.
                return add_path(&slice);
            };
            // Slice generation does not change when labels change. Although
            // the controller will never change LabelServiceName, users might
            // (:564-574): queue both the new and the previous Service.
            if current.service_name != prev.service_name {
                let mut keys: Vec<String> = service_controller_key(&slice).into_iter().collect();
                let mut prev_slice = slice.clone();
                prev_slice.metadata.labels = Some(
                    prev.service_name
                        .iter()
                        .map(|n| (SERVICE_NAME_LABEL.to_string(), n.clone()))
                        .collect(),
                );
                keys.extend(service_controller_key(&prev_slice));
                return keys;
            }
            if current.managed_by_controller != prev.managed_by_controller
                || (current.managed_by_controller && tracker.should_sync(&slice))
            {
                return service_controller_key(&slice).into_iter().collect();
            }
            vec![]
        }
        WatchEvent::Deleted(..) => {
            known.remove(key);
            // `HandleDeletion` returns false if we did not expect the slice
            // to be deleted; then the Service needs another sync (:585-591).
            if managed_by_controller(&slice)
                && tracker.has(&slice)
                && !tracker.handle_deletion(&slice)
            {
                return service_controller_key(&slice).into_iter().collect();
            }
            vec![]
        }
    }
}

pub use kubernetes_rs_controller_core::{resync_period, INFORMER_RESYNC_PERIOD};

type LabelSet = HashMap<String, String>;

/// Port of `endpointsliceutil.PodProjectionKey`
/// (`staging/src/k8s.io/endpointslice/util/controller_utils.go:48-53`): all pod
/// information needed to find the services that may need an update.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PodProjectionKey {
    pub namespace: String,
    /// The pod's current labels.
    pub labels: LabelSet,
    /// Set if the pod's labels changed (an Update event).
    pub old_labels: Option<LabelSet>,
    /// Set if the pod changed in a way that may affect endpoint membership.
    pub pod_changed: bool,
}

/// Port of `podEndpointsChanged` (`controller_utils.go`, same file): returns
/// `(podChanged, labelsChanged)`.
fn pod_endpoints_changed(old: &Pod, new: &Pod) -> (bool, bool) {
    let hostname = |p: &Pod| p.spec.as_ref().and_then(|s| s.hostname.clone());
    let subdomain = |p: &Pod| p.spec.as_ref().and_then(|s| s.subdomain.clone());
    // `reflect.DeepEqual(newPod.Labels, oldPod.Labels)`: nil and empty maps
    // are unequal in Go; here both decode alike, so treat them as equal.
    let labels = |p: &Pod| p.metadata.labels.clone().unwrap_or_default();
    let labels_changed = labels(new) != labels(old)
        || hostname(new) != hostname(old)
        || subdomain(new) != subdomain(old);

    // `newPod.DeletionTimestamp != oldPod.DeletionTimestamp` compares
    // *pointers*, and informer objects are distinct allocations, so it is true
    // whenever either timestamp is set.
    if new.metadata.deletion_timestamp.is_some() || old.metadata.deletion_timestamp.is_some() {
        return (true, labels_changed);
    }
    if kubernetes_rs_common::podutil::is_pod_ready(old)
        != kubernetes_rs_common::podutil::is_pod_ready(new)
    {
        return (true, labels_changed);
    }
    let ips = |p: &Pod| -> Vec<String> {
        p.status
            .as_ref()
            .and_then(|s| s.pod_i_ps.as_ref())
            .map(|v| v.iter().map(|i| i.ip.clone()).collect())
            .unwrap_or_default()
    };
    if ips(old) != ips(new) {
        return (true, labels_changed);
    }
    (false, labels_changed)
}

/// Port of `GetPodUpdateProjectionKey` (`controller_utils.go:58-103`).
/// `old` is `None` for an add, `new` is `None` for a delete.
pub fn get_pod_update_projection_key(
    old: Option<&Pod>,
    new: Option<&Pod>,
) -> Option<PodProjectionKey> {
    let key_of = |p: &Pod| PodProjectionKey {
        namespace: p.metadata.namespace.clone().unwrap_or_default(),
        labels: p.metadata.labels.clone().unwrap_or_default(),
        ..Default::default()
    };
    let (old, new) = match (old, new) {
        (None, None) => return None,
        (None, Some(n)) => return Some(key_of(n)),
        (Some(o), None) => return Some(key_of(o)),
        (Some(o), Some(n)) => (o, n),
    };
    // "Safe to ignore pod informer resync events as service informer already
    // handles resync for all services." (controller_utils.go:79). Go compares
    // strings, so two unset resourceVersions are equal too.
    if old.metadata.resource_version == new.metadata.resource_version {
        return None;
    }
    let (pod_changed, labels_changed) = pod_endpoints_changed(old, new);
    if !pod_changed && !labels_changed {
        return None;
    }
    if !labels_changed {
        return Some(key_of(new));
    }
    Some(PodProjectionKey {
        old_labels: Some(old.metadata.labels.clone().unwrap_or_default()),
        pod_changed,
        ..key_of(new)
    })
}

/// Port of `determineNeededServiceUpdates` (`controller_utils.go:268-278`).
pub fn determine_needed_service_updates(
    old_services: &std::collections::HashSet<String>,
    services: &std::collections::HashSet<String>,
    pod_changed: bool,
) -> std::collections::HashSet<String> {
    if pod_changed {
        // the labels and pod changed: all services need to be updated
        services.union(old_services).cloned().collect()
    } else {
        // only the labels changed: the symmetric difference
        services
            .symmetric_difference(old_services)
            .cloned()
            .collect()
    }
}

/// Port of `GetServicesToUpdate` + `getServicesForPod` (`controller_utils.go`),
/// over an already-listed namespace's services. Returns work-queue keys.
pub fn get_services_to_update(
    services: &[Service],
    key: &PodProjectionKey,
) -> std::collections::HashSet<String> {
    let matching = |labels: &LabelSet| -> std::collections::HashSet<String> {
        services
            .iter()
            .filter_map(|svc| {
                // "a nil selector means selectors match nothing, not everything"
                let selector = svc.spec.selector.as_ref()?;
                selector
                    .iter()
                    .all(|(k, v)| labels.get(k) == Some(v))
                    .then(|| format!("services/{}/{}", key.namespace, svc.metadata.name))
            })
            .collect()
    };
    let current = matching(&key.labels);
    match &key.old_labels {
        Some(old) => determine_needed_service_updates(&matching(old), &current, key.pod_changed),
        None => current,
    }
}

/// Pods by namespace then name: the stand-in for upstream's shared pod
/// informer cache (`c.podLister`, `endpointslice_controller.go:137,208-210`).
type PodSnapshot = HashMap<String, HashMap<String, Pod>>;

/// EndpointSliceController builds EndpointSlices directly from Services and Pods,
/// following the same approach as the K8s endpointslice controller.
///
/// Key behavior (matching K8s):
/// - Iterates over Services with selectors
/// - Finds matching pods by label selector
/// - For each pod, computes which service ports the pod actually serves
///   using FindPort logic (matching containerPort to service targetPort)
/// - Groups pods by their port mapping
/// - Creates separate EndpointSlices for each port group
///
/// This ensures that pods only appear in EndpointSlices with the ports
/// they actually serve, fixing the conformance test failure where pods
/// were incorrectly associated with all service ports.
/// Workers draining the service queue (and services reconciled at once by the
/// `reconcile_all` sweep).
///
/// Upstream's `ConcurrentServiceEndpointSyncs` default
/// (pkg/controller/endpointslice/config/v1alpha1/defaults.go:35), the number
/// of workers draining its service workqueue. Tunable there from 1 to 50 via
/// `--concurrent-service-endpoint-syncs`
/// (cmd/kube-controller-manager/app/options/endpointslicecontroller.go:28-45).
const CONCURRENT_SERVICE_ENDPOINT_SYNCS: usize = 5;

/// `EndpointSliceControllerConfiguration`; the defaults are
/// pkg/controller/endpointslice/config/v1alpha1/defaults.go.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Options {
    /// `--concurrent-service-endpoint-syncs`.
    pub concurrent_syncs: usize,
    /// `--endpointslice-updates-batch-period`: the delay of syncs triggered
    /// by pod and EndpointSlice changes.
    pub batch_period: std::time::Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            concurrent_syncs: CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            batch_period: std::time::Duration::ZERO,
        }
    }
}

pub struct EndpointSliceController<S: Storage> {
    pub storage: Arc<S>,
    /// Snapshot of every pod, shared by all service workers and kept current
    /// from the pod watch, as upstream's `podLister` is by the pod informer
    /// (`endpointslice_controller.go:137,410`). `None` until the initial LIST
    /// of a (re)connect has landed; `reconcile_service` then falls back to its
    /// own LIST (direct callers such as tests, and the window before sync --
    /// upstream instead blocks workers on `WaitForNamedCacheSync`, :294).
    pub pod_cache: Arc<std::sync::RwLock<Option<PodSnapshot>>>,
    /// `c.podsSynced` (`endpointslice_controller.go:294`): flips to `true`
    /// once the first pod LIST has landed and never goes back, like
    /// `HasSynced`. `run` workers do not start syncing before it.
    pub pods_synced: tokio::sync::watch::Sender<bool>,
    /// `c.podQueue` (`endpointslice_controller.go:247-250`): projection keys
    /// from pod events, resolved to services by `pod_queue_worker`. Upstream
    /// keys it by pointer, so every key is distinct and none is deduplicated;
    /// an unbounded channel has the same semantics.
    pub pod_queue_tx: tokio::sync::mpsc::UnboundedSender<PodQueueItem>,
    pub pod_queue_rx: Arc<tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<PodQueueItem>>>,
    /// `c.endpointSliceTracker` (`endpointslice_controller.go:154,224`).
    pub slice_tracker: EndpointSliceTracker,
    /// `c.triggerTimeTracker` (`endpointslice_controller.go:158,238`): computes
    /// the `endpoints.kubernetes.io/last-change-trigger-time` annotation.
    pub trigger_time_tracker: TriggerTimeTracker,
    /// `c.eventRecorder`.
    recorder: EventRecorder<S>,
    options: Options,
}

/// `v1.EndpointsLastChangeTriggerTime`.
const LAST_CHANGE_TRIGGER_TIME_ANNOTATION: &str =
    "endpoints.kubernetes.io/last-change-trigger-time";

/// `addTriggerTimeAnnotation` (staging/src/k8s.io/endpointslice/utils.go:187-197):
/// export the trigger time, or clear the annotation when there is none.
fn add_trigger_time_annotation(
    slice: &mut EndpointSlice,
    trigger_time: Option<chrono::DateTime<chrono::Utc>>,
) {
    let annotations = slice
        .metadata
        .annotations
        .get_or_insert_with(Default::default);
    match trigger_time {
        Some(t) => {
            annotations.insert(
                LAST_CHANGE_TRIGGER_TIME_ANNOTATION.to_string(),
                format_rfc3339_nano(t),
            );
        }
        None => {
            annotations.remove(LAST_CHANGE_TRIGGER_TIME_ANNOTATION);
        }
    }
}

/// A `podQueue` entry plus its `NumRequeues` count (`handlePodErr`).
pub struct PodQueueItem {
    pub key: PodProjectionKey,
    pub requeues: u32,
}

/// `maxRetries` (`endpointslice_controller.go`): how often `handlePodErr`
/// requeues a failing pod key before dropping it.
const POD_QUEUE_MAX_RETRIES: u32 = 15;

impl<S: Storage + 'static> EndpointSliceController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self::with_options(storage, Options::default())
    }

    pub fn with_options(storage: Arc<S>, options: Options) -> Self {
        let (pod_queue_tx, pod_queue_rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            recorder: EventRecorder::new(storage.clone()),
            storage,
            pod_cache: Arc::new(std::sync::RwLock::new(None)),
            pods_synced: tokio::sync::watch::channel(false).0,
            pod_queue_tx,
            pod_queue_rx: Arc::new(tokio::sync::Mutex::new(pod_queue_rx)),
            slice_tracker: EndpointSliceTracker::new(),
            trigger_time_tracker: TriggerTimeTracker::new(),
            options,
        }
    }

    /// Initial/relist half of the pod informer: replace the snapshot with one
    /// LIST of every pod.
    pub async fn sync_pod_cache(&self) -> bool {
        match self.storage.list::<Pod>(&build_prefix("pods", None)).await {
            Ok(pods) => {
                let mut snapshot = PodSnapshot::new();
                for pod in pods {
                    let ns = pod.metadata.namespace.clone().unwrap_or_default();
                    snapshot
                        .entry(ns)
                        .or_default()
                        .insert(pod.metadata.name.clone(), pod);
                }
                *self.pod_cache.write().unwrap() = Some(snapshot);
                self.pods_synced.send_replace(true);
                true
            }
            Err(e) => {
                tracing::error!("Failed to list pods for the pod snapshot: {}", e);
                *self.pod_cache.write().unwrap() = None;
                false
            }
        }
    }

    /// Watch half of the pod informer: fold one event into the snapshot.
    /// Must run before the event is turned into service enqueues, so a worker
    /// woken by it sees the new pod (the informer indexer is updated before
    /// handlers fire).
    ///
    /// Returns `(old, new)` as the informer's update handler sees them: `old`
    /// is the snapshot's previous copy (`None` for an add), `new` is `None`
    /// for a delete.
    fn apply_pod_event(
        &self,
        event: &kubernetes_rs_storage::WatchEvent,
    ) -> (Option<Pod>, Option<Pod>) {
        use kubernetes_rs_storage::WatchEvent;
        let (value, deleted) = match event {
            WatchEvent::Added(_, v) | WatchEvent::Modified(_, v) => (v, false),
            WatchEvent::Deleted(_, v) => (v, true),
        };
        let Ok(pod) = serde_json::from_str::<Pod>(value) else {
            return (None, None);
        };
        let ns = pod.metadata.namespace.clone().unwrap_or_default();
        let mut guard = self.pod_cache.write().unwrap();
        let previous = guard
            .as_ref()
            .and_then(|snap| snap.get(&ns))
            .and_then(|pods| pods.get(&pod.metadata.name))
            .cloned();
        if let Some(snapshot) = guard.as_mut() {
            if deleted {
                if let Some(pods) = snapshot.get_mut(&ns) {
                    pods.remove(&pod.metadata.name);
                }
            } else {
                snapshot
                    .entry(ns)
                    .or_default()
                    .insert(pod.metadata.name.clone(), pod.clone());
            }
        }
        if deleted {
            (Some(pod), None)
        } else {
            (previous, Some(pod))
        }
    }

    /// `c.podLister.Pods(ns).List(labels.Everything())` against the snapshot;
    /// `None` when the snapshot is not synced.
    fn cached_pods(&self, namespace: &str) -> Option<Vec<Pod>> {
        let guard = self.pod_cache.read().unwrap();
        let snapshot = guard.as_ref()?;
        Some(
            snapshot
                .get(namespace)
                .map(|pods| pods.values().cloned().collect())
                .unwrap_or_default(),
        )
    }

    /// Watch-based run loop. Watches services and pods as primary resources.
    /// When a pod changes, we find services whose selector matches the pod
    /// and enqueue them for reconciliation.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let queue = WorkQueue::named("endpoint_slice");

        // A pool of workers over one queue, as upstream does: `Run` starts
        // `workers` goroutines each looping `processNextServiceWorkItem` over
        // `serviceQueue` (pkg/controller/endpointslice/
        // endpointslice_controller.go, `Run`), with workers defaulting to
        // `ConcurrentServiceEndpointSyncs` = 5
        // (endpointslice/config/v1alpha1/defaults.go:35). WorkQueue never
        // hands one key to two workers (see `WorkQueue::get`). A single worker
        // let the 5s resync walk N services serially (#1869).
        for _ in 0..self.options.concurrent_syncs {
            let worker_queue = queue.clone();
            let worker_self = Arc::clone(&self);
            tokio::spawn(async move {
                // `cache.WaitForNamedCacheSyncWithContext(ctx, c.podsSynced, ...)`
                // before any worker starts (endpointslice_controller.go:294).
                worker_self.wait_for_pods_synced().await;
                worker_self.worker(worker_queue).await;
            });
            // `wait.Until(c.podQueueWorker ...)` runs beside each service
            // worker (endpointslice_controller.go:301-305).
            let pod_worker_queue = queue.clone();
            let pod_worker_self = Arc::clone(&self);
            tokio::spawn(async move {
                pod_worker_self.wait_for_pods_synced().await;
                pod_worker_self.pod_queue_worker(pod_worker_queue).await;
            });
        }

        loop {
            // Unsynced until this connect's LIST lands; workers fall back to
            // their own LIST meanwhile.
            *self.pod_cache.write().unwrap() = None;

            let svc_prefix = build_prefix("services", None);
            let pod_prefix = build_prefix("pods", None);

            let svc_watch = match self.storage.watch(&svc_prefix).await {
                Ok(w) => w,
                Err(e) => {
                    tracing::error!("Failed to establish service watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            let pod_watch = match self.storage.watch(&pod_prefix).await {
                Ok(w) => w,
                Err(e) => {
                    tracing::error!("Failed to establish pod watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            let slice_watch = match self
                .storage
                .watch(&build_prefix("endpointslices", None))
                .await
            {
                Ok(w) => w,
                Err(e) => {
                    tracing::error!("Failed to establish endpointslice watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            // Informer order: watches are open first, then the LIST, so no
            // pod event falls between them; buffered events replay on top of
            // the snapshot. Only then enqueue (relist -> handlers fire).
            if !self.sync_pod_cache().await {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
            self.enqueue_all(&queue).await;

            let mut svc_watch = svc_watch;
            let mut pod_watch = pod_watch;
            let mut slice_watch = slice_watch;
            // The slice informer's indexer: previous labels for update events.
            let mut known_slices: HashMap<String, SliceLabels> = self
                .storage
                .list::<EndpointSlice>(&build_prefix("endpointslices", None))
                .await
                .unwrap_or_default()
                .iter()
                .map(|s| {
                    let key = build_key(
                        "endpointslices",
                        s.metadata.namespace.as_deref(),
                        &s.metadata.name,
                    );
                    (key, SliceLabels::of(s))
                })
                .collect();
            let mut resync = tokio::time::interval(resync_period());
            resync.tick().await;

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = svc_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Service watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Service watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = pod_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let (old, new) = self.apply_pod_event(&ev);
                                self.on_pod_update(old.as_ref(), new.as_ref());
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Pod watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Pod watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = slice_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                for key in services_to_queue_for_slice_event(
                                    &self.slice_tracker,
                                    &mut known_slices,
                                    &ev,
                                ) {
                                    // `queueServiceForEndpointSlice`
                                    // (endpointslice_controller.go:603-609).
                                    queue
                                        .add_after(
                                            key,
                                            ENDPOINT_SLICE_CHANGE_MIN_SYNC_DELAY
                                                .max(self.options.batch_period),
                                        )
                                        .await;
                                }
                            }
                            Some(Err(e)) => {
                                tracing::warn!("EndpointSlice watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("EndpointSlice watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }

    /// Blocks until the first pod LIST has landed: `WaitForNamedCacheSync`
    /// (`endpointslice_controller.go:294`).
    pub async fn wait_for_pods_synced(&self) {
        let mut rx = self.pods_synced.subscribe();
        let _ = rx.wait_for(|synced| *synced).await;
    }

    /// `onPodUpdate` (`endpointslice_controller.go:529-535`): project the pod
    /// event to a [`PodProjectionKey`] and put it on `podQueue`; a
    /// `pod_queue_worker` finds the matching services later.
    pub fn on_pod_update(&self, old: Option<&Pod>, new: Option<&Pod>) {
        if let Some(key) = get_pod_update_projection_key(old, new) {
            let _ = self.pod_queue_tx.send(PodQueueItem { key, requeues: 0 });
        }
    }

    /// `podQueueWorker` / `processNextPodWorkItem` / `handlePodErr`
    /// (`endpointslice_controller.go:456-489`).
    async fn pod_queue_worker(&self, service_queue: WorkQueue) {
        loop {
            // Hold the receiver lock only while waiting, as `podQueue.Get`.
            let item = self.pod_queue_rx.lock().await.recv().await;
            let Some(mut item) = item else { return };
            match self.sync_pod(&item.key, &service_queue).await {
                Ok(()) => {}
                Err(e) if item.requeues < POD_QUEUE_MAX_RETRIES => {
                    tracing::debug!("Error syncing pod, retrying: {}", e);
                    // AddRateLimited: DefaultTypedControllerRateLimiter's
                    // per-item exponential backoff (5ms base, doubling).
                    let delay = std::time::Duration::from_millis(5u64 << item.requeues.min(10));
                    item.requeues += 1;
                    let tx = self.pod_queue_tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        let _ = tx.send(item);
                    });
                }
                Err(e) => tracing::error!("Dropping pod out of the queue: {}", e),
            }
        }
    }

    /// `syncPod` (`endpointslice_controller.go:491-508`): resolve the key to
    /// the services it affects and queue exactly those, instead of every
    /// service in the namespace.
    pub async fn sync_pod(&self, key: &PodProjectionKey, service_queue: &WorkQueue) -> Result<()> {
        let services = self
            .storage
            .list::<Service>(&build_prefix("services", Some(&key.namespace)))
            .await?;
        for svc_key in get_services_to_update(&services, key) {
            // `AddAfter(service, c.endpointUpdatesBatchPeriod)`
            // (endpointslice_controller.go:503); a zero period is `Add`.
            if self.options.batch_period.is_zero() {
                service_queue.add(svc_key).await;
            } else {
                service_queue
                    .add_after(svc_key, self.options.batch_period)
                    .await;
            }
        }
        Ok(())
    }

    /// Main reconciliation loop — syncs EndpointSlices for all Services
    pub async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let parts: Vec<&str> = key.splitn(3, '/').collect();
            let (ns, name) = match parts.len() {
                3 => (parts[1], parts[2]),
                _ => {
                    queue.done(&key).await;
                    continue;
                }
            };
            let storage_key = build_key("services", Some(ns), name);
            match self.storage.get::<Service>(&storage_key).await {
                Ok(service) => match self.reconcile_service(&service).await {
                    Ok(()) => queue.forget(&key).await,
                    Err(e) => {
                        tracing::error!("Failed to reconcile {}: {}", key, e);
                        queue.requeue_rate_limited(key.clone()).await;
                    }
                },
                Err(_) => {
                    // `c.endpointSliceTracker.DeleteService`
                    // (endpointslice_controller.go:388-390).
                    self.trigger_time_tracker.delete_service(ns, name);
                    self.slice_tracker.delete_service(ns, name);
                    queue.forget(&key).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self.storage.list::<Service>("/registry/services/").await {
            Ok(items) => {
                for item in &items {
                    let ns = item.metadata.namespace.as_deref().unwrap_or("");
                    let key = format!("services/{}/{}", ns, item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                tracing::error!("Failed to list services for enqueue: {}", e);
            }
        }
    }

    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting endpointslice reconciliation");

        // List all services across all namespaces
        let services: Vec<Service> = self
            .storage
            .list(&build_prefix("services", None))
            .await
            .unwrap_or_default();

        // Track which service names we've seen for orphan cleanup
        let mut service_names: std::collections::HashSet<(String, String)> =
            std::collections::HashSet::new();

        // Group by namespace so the namespace's pods are fetched once and
        // reused by every service in it.
        //
        // This used to LIST every pod in the namespace per service. Measured on
        // a live kine cluster after a conformance run: 154 `latency-svc-*`
        // services in one namespace, walked at ~1 service per 1.2s. The sweep
        // could not finish inside its own 5s resync, kept the storage backend
        // at ~1013% CPU serving the repeated LISTs, and starved the rest of the
        // controller-manager badly enough that 335 namespaces sat in
        // Terminating with zero drain progress over 60s.
        //
        // Upstream reads pods from a shared informer cache and reconciles
        // services from a rate-limited workqueue with
        // `ConcurrentServiceEndpointSyncs` = 5 workers
        // (endpointslice/config/v1alpha1/defaults.go:35). We are still a sweep
        // rather than event-driven, but we no longer pay a LIST per service and
        // no longer walk them one at a time.
        let mut by_namespace: std::collections::BTreeMap<&str, Vec<&Service>> =
            std::collections::BTreeMap::new();
        for service in &services {
            let ns = service.metadata.namespace.as_deref().unwrap_or("default");
            service_names.insert((ns.to_string(), service.metadata.name.clone()));
            by_namespace.entry(ns).or_default().push(service);
        }

        for (ns, ns_services) in by_namespace {
            let all_pods: Vec<Pod> = match self.storage.list(&build_prefix("pods", Some(ns))).await
            {
                Ok(pods) => pods,
                Err(e) => {
                    error!("Failed to list pods in {ns}: {e}");
                    for service in ns_services {
                        self.record_list_pods_failure(service, &e).await;
                    }
                    continue;
                }
            };

            for chunk in ns_services.chunks(self.options.concurrent_syncs) {
                let results = futures::future::join_all(
                    chunk
                        .iter()
                        .map(|service| self.reconcile_service_with_pods(service, &all_pods)),
                )
                .await;
                for (service, result) in chunk.iter().zip(results) {
                    if let Err(e) = result {
                        error!(
                            "Failed to reconcile endpointslices for service {}/{}: {}",
                            ns, service.metadata.name, e
                        );
                    }
                }
            }
        }

        // Clean up orphaned EndpointSlices (whose Service no longer exists)
        let all_slices: Vec<EndpointSlice> = self
            .storage
            .list(&build_prefix("endpointslices", None))
            .await
            .unwrap_or_default();

        for slice in all_slices {
            let ns = slice.metadata.namespace.as_deref().unwrap_or("default");
            let svc_name = slice
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("kubernetes.io/service-name"))
                .map(|s| s.as_str());

            if let Some(svc_name) = svc_name {
                // Only delete slices managed by our controllers
                let managed_by = slice
                    .metadata
                    .labels
                    .as_ref()
                    .and_then(|l| l.get("endpointslice.kubernetes.io/managed-by"))
                    .map(|v| v.as_str());

                let should_delete = match managed_by {
                    Some("endpointslice-controller.k8s.io") => {
                        // Selector-based: delete if service no longer exists
                        !service_names.contains(&(ns.to_string(), svc_name.to_string()))
                    }
                    _ => false,
                };

                if should_delete {
                    let key = build_key("endpointslices", Some(ns), &slice.metadata.name);
                    debug!(
                        "Deleting orphaned EndpointSlice {}/{}",
                        ns, slice.metadata.name
                    );
                    let _ = self.storage.delete(&key).await;
                }
            }
        }

        Ok(())
    }

    /// Reconcile EndpointSlices for a single Service
    /// Reconcile one service, fetching the namespace's pods itself.
    ///
    /// Used by the watch-driven path. It reads pods from the shared snapshot
    /// (`podLister`, endpointslice_controller.go:410) and only LISTs when the
    /// snapshot is not synced (direct callers). The sweep
    /// uses [`Self::reconcile_service_with_pods`] instead, so a namespace full
    /// of services costs one pod LIST rather than one per service.
    pub async fn reconcile_service(&self, service: &Service) -> Result<()> {
        let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
        let all_pods: Vec<Pod> = match self.cached_pods(namespace) {
            Some(pods) => pods,
            None => match self
                .storage
                .list(&build_prefix("pods", Some(namespace)))
                .await
            {
                Ok(pods) => pods,
                Err(e) => {
                    self.record_list_pods_failure(service, &e).await;
                    return Err(e.into());
                }
            },
        };
        self.reconcile_service_with_pods(service, &all_pods).await
    }

    /// Reconcile one service against an already-fetched pod set for its
    /// namespace.
    ///
    /// Upstream reads pods from a shared informer cache rather than listing
    /// per service (pkg/controller/endpointslice/endpointslice_controller.go);
    /// this is the same property — fetch once, reuse across every service that
    /// shares the namespace.
    async fn reconcile_service_with_pods(&self, service: &Service, all_pods: &[Pod]) -> Result<()> {
        let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
        let service_name = &service.metadata.name;

        // Skip ExternalName services (K8s: services with Type ExternalName receive no endpoints)
        if matches!(
            service.spec.service_type,
            Some(kubernetes_rs_common::resources::ServiceType::ExternalName)
        ) {
            return Ok(());
        }

        // Services without selectors (nil selector) are skipped.
        // Services with EMPTY selectors (selector: {}) still get EndpointSlices
        // but with no endpoints. K8s endpointslice controller handles both cases.
        let selector = match &service.spec.selector {
            Some(s) => s,
            None => return Ok(()), // nil selector = skip (headless without selector)
        };

        // Log at INFO so we can confirm the controller reconciles after pod changes
        info!(
            "Reconciling endpointslices for service {}/{} (matching_pods will follow)",
            namespace, service_name
        );

        // Pods come from the caller — one LIST per namespace per pass.

        // K8s endpointslice controller keeps terminating pods in slices with
        // terminating=true (rather than dropping them). Dropping them on the first
        // reconcile breaks rolling updates and the "serve" conformance tests that
        // race-check endpoint serving as pods are recreated. Only pods that are
        // fully terminal (Succeeded/Failed) are excluded.
        let publish_not_ready = service.spec.publish_not_ready_addresses.unwrap_or(false);

        let matching_pods: Vec<&Pod> = all_pods
            .iter()
            .filter(|pod| {
                // Match label selector
                if let Some(pod_labels) = &pod.metadata.labels {
                    selector.iter().all(|(k, v)| pod_labels.get(k) == Some(v))
                } else {
                    false
                }
            })
            .filter(|pod| {
                // K8s ShouldPodBeInEndpointSlice() excludes only:
                // - Pods in terminal phase (Succeeded/Failed)
                // - Pods without an IP
                // Terminating pods (with deletionTimestamp) are KEPT and marked
                // terminating=true so kube-proxy can drain them gracefully.
                let phase = pod.status.as_ref().and_then(|s| s.phase.as_ref());
                !matches!(phase, Some(Phase::Succeeded) | Some(Phase::Failed))
            })
            .collect();

        // endpointslice_controller.go:440-444: compute before reconciling so the
        // tracker advances even when the sync turns out to be a no-op. Upstream
        // passes every selector-matched pod (`podLister.List(selector)`), not
        // just those that qualify for a slice.
        let selected_pods: Vec<&Pod> = all_pods
            .iter()
            .filter(|pod| match &pod.metadata.labels {
                Some(pod_labels) => selector.iter().all(|(k, v)| pod_labels.get(k) == Some(v)),
                None => false,
            })
            .collect();
        let last_change_trigger_time = self
            .trigger_time_tracker
            .compute_endpoint_last_change_trigger_time(namespace, service, &selected_pods);

        info!(
            "EndpointSlice reconcile {}/{}: {} matching pods (from {} total in namespace)",
            namespace,
            service_name,
            matching_pods.len(),
            all_pods.len()
        );

        // Topology-aware routing. When a Service requests topology hints — via
        // `trafficDistribution: PreferClose` or the
        // `service.kubernetes.io/topology-mode: Auto` annotation — the
        // EndpointSlice controller stamps each endpoint with its node's zone
        // and a matching `hints.forZones` so kube-proxy can prefer same-zone
        // endpoints. Mirrors upstream pkg/controller/endpointslice/topologycache
        // (here simplified to a per-endpoint same-zone hint rather than the full
        // proportional-allocation heuristic).
        let topology_enabled = Self::topology_hints_requested(service);
        let node_zones: HashMap<String, String> = if topology_enabled {
            self.build_node_zone_map().await
        } else {
            HashMap::new()
        };

        // Group pods by their resolved port mapping.
        // Each group gets its own EndpointSlice with only the ports those pods serve.
        // This follows K8s's reconcileByAddressType / getEndpointPorts pattern.
        // Use (serialized ports, ports) as key since EndpointPort doesn't implement Hash.
        //
        // Slices are built per address type (`Reconciler.Reconcile` ->
        // `reconcileByAddressType`, reconciler.go:105-176), each from the pod
        // addresses of that type.
        let address_types = address_types_for_service(service);
        let mut desired: Vec<DesiredSlice> = Vec::new();
        for address_type in address_types {
            let mut port_groups: HashMap<String, (Vec<EndpointPort>, Vec<Endpoint>)> =
                HashMap::new();

            for pod in &matching_pods {
                let endpoint_ports = self.get_endpoint_ports(service, pod);
                if endpoint_ports.is_empty() {
                    continue; // Pod doesn't serve any of the service's ports
                }

                // `podToEndpoint` -> `getEndpointAddresses` (utils.go:45, :105-122);
                // `if len(endpoint.Addresses) > 0` (reconciler.go:226): a pod with
                // no address of this type is not an endpoint of this slice set.
                let addresses = pod
                    .status
                    .as_ref()
                    .map(|s| get_endpoint_addresses(s, address_type))
                    .unwrap_or_default();
                if addresses.is_empty() {
                    continue;
                }

                let pod_ready = pod
                    .status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .map(|conditions| {
                        conditions
                            .iter()
                            .any(|c| c.condition_type == "Ready" && c.status == "True")
                    })
                    .unwrap_or(false);

                let is_terminating = pod.metadata.deletion_timestamp.is_some();

                // K8s endpointslice condition semantics:
                // - ready: pod is Ready AND not terminating, OR publishNotReadyAddresses=true
                // - serving: pod is Ready (independent of terminating state)
                // - terminating: pod has deletionTimestamp
                // Ref: pkg/controller/endpointslice/utils.go — podEndpointConditions
                let ready = if publish_not_ready {
                    true
                } else {
                    pod_ready && !is_terminating
                };
                let serving = if publish_not_ready { true } else { pod_ready };

                let endpoint = Endpoint {
                    addresses,
                    conditions: Some(EndpointConditions {
                        ready: Some(ready),
                        serving: Some(serving),
                        terminating: Some(is_terminating),
                    }),
                    hostname: pod.spec.as_ref().and_then(|s| {
                        if s.subdomain.is_some() {
                            s.hostname.clone().or(Some(pod.metadata.name.clone()))
                        } else {
                            None
                        }
                    }),
                    target_ref: Some(EndpointReference {
                        kind: Some("Pod".to_string()),
                        namespace: pod.metadata.namespace.clone(),
                        name: Some(pod.metadata.name.clone()),
                        uid: Some(pod.metadata.uid.clone()),
                        resource_version: None,
                        field_path: None,
                        ..Default::default()
                    }),
                    node_name: pod.spec.as_ref().and_then(|s| s.node_name.clone()),
                    zone: None,
                    hints: None,
                    deprecated_topology: None,
                };

                // Stamp zone + same-zone hint when topology routing is enabled and
                // the backing node carries a topology.kubernetes.io/zone label.
                let mut endpoint = endpoint;
                if topology_enabled {
                    if let Some(node_name) = endpoint.node_name.as_ref() {
                        if let Some(zone) = node_zones.get(node_name) {
                            endpoint.zone = Some(zone.clone());
                            endpoint.hints = Some(
                                kubernetes_rs_common::resources::endpointslice::EndpointHints {
                                    for_zones: Some(vec![
                                        kubernetes_rs_common::resources::endpointslice::ForZone {
                                            name: zone.clone(),
                                        },
                                    ]),
                                    for_nodes: None,
                                },
                            );
                        }
                    }
                }

                let port_key = serde_json::to_string(&endpoint_ports).unwrap_or_default();
                port_groups
                    .entry(port_key)
                    .or_insert_with(|| (endpoint_ports, Vec::new()))
                    .1
                    .push(endpoint);
            }

            // If no port groups were created but the service has ports,
            // create an empty slice with the service's ports
            if port_groups.is_empty() && !service.spec.ports.is_empty() {
                let ports: Vec<EndpointPort> = service
                    .spec
                    .ports
                    .iter()
                    .map(|sp| EndpointPort {
                        // K8s always sets port name, even if empty string.
                        // A nil name causes kubectl describe to crash (nil pointer deref).
                        name: Some(sp.name.clone().unwrap_or_default()),
                        port: Some(sp.port as i32),
                        protocol: sp.protocol.clone(),
                        app_protocol: sp.app_protocol.clone(),
                    })
                    .collect();
                let port_key = serde_json::to_string(&ports).unwrap_or_default();
                port_groups.insert(port_key, (ports, Vec::new()));
            }

            // Sorted by port map so the order of the slices is stable.
            let mut port_groups: Vec<_> = port_groups.into_iter().collect();
            port_groups.sort_by(|a, b| a.0.cmp(&b.0));
            desired.extend(port_groups.into_iter().map(|(_key, (ports, endpoints))| {
                DesiredSlice {
                    address_type,
                    ports,
                    endpoints,
                }
            }));
        }

        // The slices this controller already has for the Service
        // (`syncService` lists by service-name, `Reconcile` keeps its own
        // `managed-by`). A failed list must not read as "no slices": that
        // would create a second set.
        let es_prefix = build_prefix("endpointslices", Some(namespace));
        let mut existing_slices: Vec<EndpointSlice> = match self.storage.list(&es_prefix).await {
            Ok(slices) => slices,
            Err(e) => {
                self.record_service_warning(
                    service,
                    "FailedToListEndpointSlices",
                    &format!(
                        "Error listing Endpoint Slices for Service {namespace}/{service_name}: {e}"
                    ),
                )
                .await;
                return Err(e.into());
            }
        };
        existing_slices.retain(|slice| {
            managed_by_controller(slice)
                && slice
                    .metadata
                    .labels
                    .as_ref()
                    .and_then(|l| l.get(SERVICE_NAME_LABEL))
                    == Some(service_name)
        });
        existing_slices.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));

        // `reconciler.Reconcile`.
        let reconciled: Result<()> = async {
            let (names, stale) = assign_slice_names(service, &desired, existing_slices);
            for (wanted, claimed) in desired.into_iter().zip(names) {
                // `finalize` (reconciler.go:443-445): no new slices for a Service
                // pending deletion, so as not to race the garbage collector.
                if claimed.is_none() && service.metadata.deletion_timestamp.is_some() {
                    continue;
                }
                // `generateName` (`getEndpointSlicePrefix`, utils.go:147-154).
                let is_new = claimed.is_none();
                let slice_name =
                    claimed.unwrap_or_else(|| simple_name_generator(&format!("{service_name}-")));
                let DesiredSlice {
                    address_type,
                    ports,
                    endpoints,
                } = wanted;
                let mut slice = EndpointSlice::new(&slice_name, address_type);
                slice.metadata.namespace = Some(namespace.to_string());
                slice.ports = ports;
                slice.endpoints = endpoints;

                // Set labels
                let labels = slice.metadata.labels.get_or_insert_with(Default::default);
                labels.insert(
                    "kubernetes.io/service-name".to_string(),
                    service_name.clone(),
                );
                labels.insert(
                    "endpointslice.kubernetes.io/managed-by".to_string(),
                    "endpointslice-controller.k8s.io".to_string(),
                );

                // Set owner reference to the Service
                slice.metadata.owner_references =
                    Some(vec![kubernetes_rs_common::types::OwnerReference {
                        api_version: "v1".to_string(),
                        kind: "Service".to_string(),
                        name: service_name.clone(),
                        uid: service.metadata.uid.clone(),
                        controller: Some(true),
                        block_owner_deletion: Some(true),
                    }]);

                let slice_key = build_key("endpointslices", Some(namespace), &slice_name);

                // A new slice is created outright, as upstream's `Create`: a name
                // collision then fails with AlreadyExists and the next sync draws
                // another name, never overwriting someone else's slice.
                let stored = if is_new {
                    Err(kubernetes_rs_common::Error::NotFound(slice_key.clone()))
                } else {
                    self.storage.get::<EndpointSlice>(&slice_key).await
                };
                // Check if existing slice matches — skip write if nothing changed
                match stored {
                    Ok(existing) => {
                        if existing.endpoints == slice.endpoints && existing.ports == slice.ports {
                            continue;
                        }
                        adopt_existing_identity(&mut slice, &existing);
                        // reconciler.go:459.
                        add_trigger_time_annotation(&mut slice, last_change_trigger_time);
                        match self.storage.update(&slice_key, &slice).await {
                            Ok(updated) => {
                                // reconciler.go:464.
                                self.slice_tracker.update(&updated);
                                info!(
                                    "Updated endpointslice {}/{} for service ({} endpoints)",
                                    namespace,
                                    slice_name,
                                    slice.endpoints.len()
                                );
                            }
                            Err(e) => {
                                return Err(anyhow!(
                        "failed to update {slice_name} EndpointSlice for Service {namespace}/{service_name}: {e}"
                    ))
                            }
                        }
                    }
                    // Only an ABSENT slice may be created. Treating every read
                    // error as "absent" turned a transient (or decode) failure into
                    // an endless create/AlreadyExists loop that never updated the
                    // slice, so endpoints went stale for as long as the error
                    // lasted.
                    Err(kubernetes_rs_common::Error::NotFound(_)) => {
                        slice.metadata.resource_version = None;
                        // reconciler.go:444.
                        add_trigger_time_annotation(&mut slice, last_change_trigger_time);
                        let created = match self.storage.create(&slice_key, &slice).await {
                            Ok(created) => created,
                            // reconciler.go:447-450: creates keep failing in a
                            // terminating namespace, so the item is dropped.
                            Err(e) if is_namespace_terminating_rejection(&e) => return Ok(()),
                            Err(e) => {
                                return Err(anyhow!(
                        "failed to create EndpointSlice for Service {namespace}/{service_name}: {e}"
                    ))
                            }
                        };
                        // reconciler.go:453.
                        self.slice_tracker.update(&created);
                        info!(
                            "Created endpointslice {}/{} for service",
                            namespace, slice_name
                        );
                    }
                    Err(e) => {
                        error!(
                            "Cannot read endpointslice {}/{}: {} — not creating a duplicate",
                            namespace, slice_name, e
                        );
                        return Err(e.into());
                    }
                }
            }

            // Delete the slices no desired slice claimed (`finalize`).
            for existing in &stale {
                let slice_name = &existing.metadata.name;
                let stale_key = build_key("endpointslices", Some(namespace), slice_name);
                self.storage.delete(&stale_key).await.map_err(|e| {
                    anyhow!(
                        "failed to delete {slice_name} EndpointSlice for Service {namespace}/{service_name}: {e}"
                    )
                })?;
                // reconciler.go:473.
                self.slice_tracker.expect_deletion(existing);
                info!(
                    "Deleted stale endpointslice {}/{} (no longer needed for service {})",
                    namespace, slice_name, service_name
                );
            }

            Ok(())
        }
        .await;
        if let Err(e) = &reconciled {
            self.record_service_warning(
                service,
                "FailedToUpdateEndpointSlices",
                &format!(
                    "Error updating Endpoint Slices for Service {namespace}/{service_name}: {e}"
                ),
            )
            .await;
        }
        reconciled
    }

    /// A `syncService` Warning about `service`.
    async fn record_service_warning(&self, service: &Service, reason: &str, message: &str) {
        record_warning(
            &self.recorder,
            "endpoint-slice-controller",
            "Service",
            &service.metadata,
            reason,
            message,
        )
        .await;
    }

    async fn record_list_pods_failure(
        &self,
        service: &Service,
        error: &kubernetes_rs_common::Error,
    ) {
        let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
        let message = format!(
            "Error listing Pods for Service {namespace}/{}: {error}",
            service.metadata.name
        );
        self.record_service_warning(service, "FailedToListPods", &message)
            .await;
    }

    /// Whether a Service requests topology-aware endpoint hints. Mirrors
    /// upstream which enables hints for `trafficDistribution: PreferClose` or
    /// the legacy `service.kubernetes.io/topology-mode: Auto` annotation.
    fn topology_hints_requested(service: &Service) -> bool {
        if service.spec.traffic_distribution.as_deref() == Some("PreferClose") {
            return true;
        }
        service
            .metadata
            .annotations
            .as_ref()
            .and_then(|a| a.get("service.kubernetes.io/topology-mode"))
            .map(|mode| mode == "Auto")
            .unwrap_or(false)
    }

    /// Build a map of node name -> zone from the `topology.kubernetes.io/zone`
    /// label on each Node. Nodes without the label are omitted.
    async fn build_node_zone_map(&self) -> HashMap<String, String> {
        let nodes: Vec<kubernetes_rs_common::resources::Node> = self
            .storage
            .list(&build_prefix("nodes", None))
            .await
            .unwrap_or_default();

        let mut map = HashMap::new();
        for node in nodes {
            if let Some(zone) = node
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("topology.kubernetes.io/zone"))
            {
                map.insert(node.metadata.name.clone(), zone.clone());
            }
        }
        map
    }

    /// Compute endpoint ports for a pod based on the service's port definitions.
    /// Follows K8s's getEndpointPorts() logic:
    /// - For each service port, try to find a matching containerPort on the pod
    /// - If the service uses a named targetPort, look up the container port by name
    /// - If the service uses a numeric targetPort, use it directly
    /// - If no match is found, skip that port (don't include it)
    pub fn get_endpoint_ports(&self, service: &Service, pod: &Pod) -> Vec<EndpointPort> {
        let mut endpoint_ports = Vec::new();

        for sp in &service.spec.ports {
            let port_num = match self.find_port(pod, sp) {
                Some(p) => p,
                None => continue, // Pod doesn't serve this port
            };

            endpoint_ports.push(EndpointPort {
                // K8s always sets port name, even if empty string
                name: Some(sp.name.clone().unwrap_or_default()),
                port: Some(port_num),
                protocol: sp.protocol.clone(),
                app_protocol: sp.app_protocol.clone(),
            });
        }

        endpoint_ports
    }

    /// Find the container port on a pod that corresponds to a service port.
    /// Implements K8s's FindPort logic:
    /// - If targetPort is a string (named port), search pod containers for a
    ///   containerPort with that name
    /// - If targetPort is a number, use it directly
    /// - If targetPort is not set, use the service port number
    fn find_port(
        &self,
        pod: &Pod,
        service_port: &kubernetes_rs_common::resources::ServicePort,
    ) -> Option<i32> {
        match &service_port.target_port {
            Some(kubernetes_rs_common::resources::IntOrString::String(name)) => {
                // Named port — search pod containers
                if let Ok(port_num) = name.parse::<i32>() {
                    // It's actually a numeric string
                    return Some(port_num);
                }
                // Look up named port in pod containers
                if let Some(spec) = &pod.spec {
                    for container in &spec.containers {
                        if let Some(ports) = &container.ports {
                            for cp in ports {
                                if cp.name.as_deref() == Some(name.as_str()) {
                                    return Some(cp.container_port);
                                }
                            }
                        }
                    }
                }
                None // Pod doesn't have this named port
            }
            Some(kubernetes_rs_common::resources::IntOrString::Int(port)) => Some(*port),
            None => Some(service_port.port as i32), // Default to service port
        }
    }

    /// Clean up orphaned EndpointSlices whose owning Service no longer exists. Used by external callers and tests; the regular
    /// reconcile loop also runs this cleanup.
    pub async fn cleanup_orphans(&self) -> Result<()> {
        let all_slices: Vec<EndpointSlice> = self
            .storage
            .list(&build_prefix("endpointslices", None))
            .await
            .unwrap_or_default();

        for slice in all_slices {
            let ns = slice.metadata.namespace.as_deref().unwrap_or("default");
            let svc_name = slice
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("kubernetes.io/service-name"))
                .cloned();

            let Some(svc_name) = svc_name else { continue };

            let managed_by = slice
                .metadata
                .labels
                .as_ref()
                .and_then(|l| l.get("endpointslice.kubernetes.io/managed-by"))
                .cloned();

            let should_delete = match managed_by.as_deref() {
                Some("endpointslice-controller.k8s.io") => {
                    // Selector-based: delete if owning Service no longer exists
                    self.storage
                        .get::<Service>(&build_key("services", Some(ns), &svc_name))
                        .await
                        .is_err()
                }
                _ => false,
            };

            if should_delete {
                let key = build_key("endpointslices", Some(ns), &slice.metadata.name);
                let _ = self.storage.delete(&key).await;
            }
        }
        Ok(())
    }
}
