use crate::address_type::{address_types_for_service, get_endpoint_addresses};
use crate::endpointslice_tracker::EndpointSliceTracker;
use crate::events::record_warning;
use crate::pod_endpoints::{find_port, should_pod_be_in_endpoints, should_set_hostname};
use crate::slice_reconciler::{reconcile_address_type, PortGroup, SlicePlan};
use crate::topology_cache::{
    is_node_ready, remove_hints_from_slices, Event, SliceInfo, TopologyCache, HINTS_DISABLED,
};
use crate::trafficdist;
use crate::trigger_time_tracker::{format_rfc3339_nano, TriggerTimeTracker};
use anyhow::{anyhow, Result};
use futures::StreamExt;
use kubernetes_rs_common::resources::endpointslice::{
    Endpoint, EndpointConditions, EndpointPort, EndpointReference,
};
use kubernetes_rs_common::resources::{
    EndpointSlice, EventSource, Node, ObjectReference, Pod, Service,
};
use kubernetes_rs_controller_support::pod_creation::is_namespace_terminating_rejection;
use kubernetes_rs_storage::{
    build_key, build_prefix, extract_key, EventRecorder, Storage, WatchEvent, WorkQueue,
    WorkQueueConfig,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

/// How often the watch loop re-enqueues every Service as a safety
/// net. Upstream has no such controller-level sweep: it is purely event
/// driven, and only its informers resync, every `MinResyncPeriod`
/// (`staging/src/k8s.io/controller-manager/config/v1alpha1/defaults.go:31-33`,
/// 12h; `ResyncPeriod` in `cmd/kube-controller-manager/app/controllermanager.go:176-181`
/// multiplies it by a random 1-2 factor, see [`resync_period`]). Each
/// resync re-fires the service handler, `onServiceUpdate`
/// (`endpointslice_controller.go:122-126`). This replaces a 5s sweep (#2208).
pub use crate::slice_reconciler::{CONTROLLER_NAME, MANAGED_BY_LABEL, SERVICE_NAME_LABEL};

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
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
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

/// Node name to readiness and zone label: what `updateNode` compares.
type NodeTopology = HashMap<String, (bool, Option<String>)>;

fn node_topology(node: &Node) -> (String, (bool, Option<String>)) {
    let zone = node
        .metadata
        .labels
        .as_ref()
        .and_then(|l| l.get("topology.kubernetes.io/zone"))
        .filter(|z| !z.is_empty())
        .cloned();
    (node.metadata.name.clone(), (is_node_ready(node), zone))
}

/// `hintsEnabled` (utils.go:359-368): the deprecated annotation wins.
fn hints_enabled(service: &Service) -> bool {
    service.metadata.annotations.as_ref().is_some_and(|a| {
        a.get("service.kubernetes.io/topology-aware-hints")
            .or_else(|| a.get("service.kubernetes.io/topology-mode"))
            .is_some_and(|v| v == "Auto" || v == "auto")
    })
}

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

/// `MaxEndpointsPerSlice`
/// (pkg/controller/endpointslice/config/v1alpha1/defaults.go:38).
const MAX_ENDPOINTS_PER_SLICE: usize = 100;

/// `EndpointSliceControllerConfiguration`; the defaults are
/// pkg/controller/endpointslice/config/v1alpha1/defaults.go.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Options {
    /// `--concurrent-service-endpoint-syncs`.
    pub concurrent_syncs: usize,
    /// `--endpointslice-updates-batch-period`: the delay of syncs triggered
    /// by pod and EndpointSlice changes.
    pub batch_period: std::time::Duration,
    /// `--max-endpoints-per-slice`.
    pub max_endpoints_per_slice: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            concurrent_syncs: CONCURRENT_SERVICE_ENDPOINT_SYNCS,
            batch_period: std::time::Duration::ZERO,
            max_endpoints_per_slice: MAX_ENDPOINTS_PER_SLICE,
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
    /// `c.topologyCache`.
    topology_cache: TopologyCache,
    /// The node informer's view, `None` until the first Node LIST.
    node_cache: std::sync::RwLock<Option<NodeTopology>>,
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

/// `defaultSyncBackOff` (`endpointslice_controller.go:72`).
const DEFAULT_SYNC_BACK_OFF: Duration = Duration::from_secs(1);
/// `maxSyncBackOff` (`endpointslice_controller.go:74`).
const MAX_SYNC_BACK_OFF: Duration = Duration::from_secs(1000);

/// `serviceQueue` (`NewController`): the per-item back-off and the overall
/// 10 qps / 100 bucket.
pub fn service_queue() -> WorkQueue {
    WorkQueue::named_with_config(
        "endpoint_slice",
        WorkQueueConfig {
            base_delay: DEFAULT_SYNC_BACK_OFF,
            max_delay: MAX_SYNC_BACK_OFF,
        },
    )
}

/// `maxRetries` (`endpointslice_controller.go:62`): how often a failing
/// Service or pod key is requeued before it is dropped.
const MAX_RETRIES: u32 = 15;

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
            topology_cache: TopologyCache::default(),
            node_cache: std::sync::RwLock::new(None),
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
        let queue = service_queue();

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
            *self.node_cache.write().unwrap() = None;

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
            let node_watch = match self.storage.watch(&build_prefix("nodes", None)).await {
                Ok(w) => w,
                Err(e) => {
                    tracing::error!("Failed to establish node watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };
            // `nodesSynced` comes before the workers, as the pods do.
            self.check_node_topology_distribution(&queue).await;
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
            let mut node_watch = node_watch;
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
                    event = node_watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                if self.apply_node_event(&ev) {
                                    self.check_node_topology_distribution(&queue).await;
                                }
                            }
                            Some(Err(e)) => {
                                tracing::warn!("Node watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                tracing::warn!("Node watch stream ended, reconnecting");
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
                Err(e) if item.requeues < MAX_RETRIES => {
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

    /// `syncService` (endpointslice_controller.go:371-393): only NotFound
    /// means the Service is deleted; any other read error is returned.
    async fn sync_service(&self, namespace: &str, name: &str) -> Result<()> {
        let key = build_key("services", Some(namespace), name);
        match self.storage.get::<Service>(&key).await {
            Ok(service) => self.reconcile_service(&service).await,
            Err(kubernetes_rs_common::Error::NotFound(_)) => {
                // `c.endpointSliceTracker.DeleteService`
                // (endpointslice_controller.go:388-390).
                self.trigger_time_tracker.delete_service(namespace, name);
                self.slice_tracker.delete_service(namespace, name);
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// `handleErr` (endpointslice_controller.go:352-369).
    async fn handle_err(&self, queue: &WorkQueue, key: &str, result: Result<()>) {
        match result {
            Ok(()) => queue.forget(key).await,
            Err(e) if queue.num_requeues(key).await < MAX_RETRIES => {
                tracing::info!(
                    "Error syncing endpoint slices for service {}, retrying: {}",
                    key,
                    e
                );
                queue.requeue_rate_limited(key.to_string()).await;
            }
            Err(e) => {
                tracing::error!(
                    "Retry budget exceeded, dropping service {} out of the queue: {}",
                    key,
                    e
                );
                queue.forget(key).await;
            }
        }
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
            let result = self.sync_service(ns, name).await;
            self.handle_err(&queue, &key, result).await;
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

        let publish_not_ready = service.spec.publish_not_ready_addresses.unwrap_or(false);

        // `ShouldPodBeInEndpoints(pod, true)` (reconciler.go:192): terminating
        // pods stay in the slices, terminal ones and ones without an IP do not.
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
            .filter(|pod| should_pod_be_in_endpoints(pod, true))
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

        // `r.nodeLister.Get` (reconciler.go:212): each Node is read once a
        // sync; `None` is a Node that does not exist.
        let mut nodes: HashMap<String, Option<Node>> = HashMap::new();
        let mut skipped: Vec<String> = Vec::new();

        // Without the node watch (direct callers) the topology cache is fed here.
        if hints_enabled(service) && self.node_cache.read().unwrap().is_none() {
            match self.list_nodes().await {
                Ok(nodes) => self.topology_cache.set_nodes(&nodes),
                Err(e) => error!("Error listing Nodes: {e}"),
            }
        }

        // Slices are built per address type (`Reconciler.Reconcile` ->
        // `reconcileByAddressType`, reconciler.go:105-176), each from the pod
        // addresses of that type, grouped there by port mapping.
        let address_types = address_types_for_service(service);
        let mut desired: Vec<(&'static str, Vec<PortGroup>)> = Vec::new();
        for address_type in address_types {
            let mut port_groups: Vec<PortGroup> = Vec::new();

            for pod in &matching_pods {
                // A pod for which no port resolves keeps its place, in the
                // group of the ports that did (reconciler.go:196-210).
                let endpoint_ports = self.get_endpoint_ports(service, pod);

                let node_name = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_deref())
                    .unwrap_or_default();
                if !nodes.contains_key(node_name) {
                    let node = self.get_node(node_name).await?;
                    nodes.insert(node_name.to_string(), node);
                }
                let node = nodes.get(node_name).and_then(Option::as_ref);
                // reconciler.go:219-224: the sync is retried, and the slices
                // are written without the pod unless every address is wanted.
                if node.is_none() && !publish_not_ready {
                    skipped.push(format!(
                        "skipping Pod {} for Service {namespace}/{service_name}: Node {node_name} Not Found",
                        pod.metadata.name
                    ));
                    continue;
                }

                let endpoint = pod_to_endpoint(pod, node, service, address_type);
                // `if len(endpoint.Addresses) > 0` (reconciler.go:228).
                if endpoint.addresses.is_empty() {
                    continue;
                }

                port_groups.push((endpoint_ports, vec![endpoint]));
            }

            desired.push((address_type, port_groups));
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
                // `dropEndpointSlicesPendingDeletion`
                // (endpointslice_controller.go:433, :664-673).
                && slice.metadata.deletion_timestamp.is_none()
        });
        existing_slices.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));

        // `Reconciler.Reconcile` (reconciler.go:107-165): the slices of an
        // address type the Service no longer has are deleted; each supported
        // type is reconciled on its own, and one failing does not stop the rest.
        let mut by_type: HashMap<&str, Vec<EndpointSlice>> = HashMap::new();
        let mut unsupported = Vec::new();
        let service_key = format!("{namespace}/{service_name}");
        for slice in existing_slices {
            match desired.iter().find(|(t, _)| *t == slice.address_type) {
                Some((t, _)) => by_type.entry(t).or_default().push(slice),
                None => {
                    self.topology_cache
                        .remove_hints(&service_key, &slice.address_type);
                    unsupported.push(slice)
                }
            }
        }
        let mut reconciled: Result<()> = Ok(());
        for (address_type, port_groups) in desired {
            let mut events = Vec::new();
            let plan = reconcile_address_type(
                service,
                address_type,
                by_type.remove(address_type).unwrap_or_default(),
                port_groups,
                self.options.max_endpoints_per_slice,
                |plan| events = self.reconcile_hints(service, address_type, plan),
            );
            let written = self.finalize(service, plan, last_change_trigger_time).await;
            for event in events {
                self.record_hint_event(service, event).await;
            }
            reconciled = reconciled.and(written);
        }
        for slice in unsupported {
            let deleted = self.delete_slice(service, &slice).await;
            reconciled = reconciled.and(deleted);
        }
        // `Reconcile` returns the skipped pods with the write errors.
        if !skipped.is_empty() {
            let skipped = skipped.join(", ");
            reconciled = match reconciled {
                Ok(()) => Err(anyhow!(skipped)),
                Err(e) => Err(anyhow!("{skipped}, {e}")),
            };
        }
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

    /// The writes of `finalize` (reconciler.go:439-476).
    async fn finalize(
        &self,
        service: &Service,
        plan: SlicePlan,
        trigger_time: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<()> {
        let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
        let service_name = &service.metadata.name;
        let key = |slice: &EndpointSlice| {
            build_key("endpointslices", Some(namespace), &slice.metadata.name)
        };

        // No new slices for a Service pending deletion, so as not to race the
        // garbage collector (:442).
        if service.metadata.deletion_timestamp.is_none() {
            for mut slice in plan.create {
                add_trigger_time_annotation(&mut slice, trigger_time);
                // Created outright: a name collision fails with AlreadyExists
                // and the next sync draws another name.
                let created = match self.storage.create(&key(&slice), &slice).await {
                    Ok(created) => created,
                    // :447-450: creates keep failing in a terminating
                    // namespace, so the item is dropped.
                    Err(e) if is_namespace_terminating_rejection(&e) => return Ok(()),
                    Err(e) => {
                        return Err(anyhow!(
                            "failed to create EndpointSlice for Service {namespace}/{service_name}: {e}"
                        ))
                    }
                };
                self.slice_tracker.update(&created);
                info!(
                    "Created endpointslice {}/{} for service",
                    namespace, created.metadata.name
                );
            }
        }

        for mut slice in plan.update {
            add_trigger_time_annotation(&mut slice, trigger_time);
            let updated = self
                .storage
                .update(&key(&slice), &slice)
                .await
                .map_err(|e| {
                    anyhow!(
                        "failed to update {} EndpointSlice for Service {namespace}/{service_name}: {e}",
                        slice.metadata.name
                    )
                })?;
            self.slice_tracker.update(&updated);
            info!(
                "Updated endpointslice {}/{} for service ({} endpoints)",
                namespace,
                updated.metadata.name,
                updated.endpoints.len()
            );
        }

        for slice in &plan.delete {
            self.delete_slice(service, slice).await?;
        }
        Ok(())
    }

    async fn delete_slice(&self, service: &Service, slice: &EndpointSlice) -> Result<()> {
        let namespace = service.metadata.namespace.as_deref().unwrap_or("default");
        let slice_name = &slice.metadata.name;
        self.storage
            .delete(&build_key("endpointslices", Some(namespace), slice_name))
            .await
            .map_err(|e| {
                anyhow!(
                    "failed to delete {slice_name} EndpointSlice for Service {namespace}/{}: {e}",
                    service.metadata.name
                )
            })?;
        self.slice_tracker.expect_deletion(slice);
        info!(
            "Deleted endpointslice {}/{} (no longer needed for service {})",
            namespace, slice_name, service.metadata.name
        );
        Ok(())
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

    /// The hints step of `reconcileByAddressType` (reconciler.go:293-348): the
    /// topology annotation wins over `trafficDistribution`.
    fn reconcile_hints(
        &self,
        service: &Service,
        address_type: &str,
        plan: &mut SlicePlan,
    ) -> Vec<Event> {
        let mut si = SliceInfo {
            service_key: format!(
                "{}/{}",
                service.metadata.namespace.as_deref().unwrap_or("default"),
                service.metadata.name
            ),
            address_type: address_type.to_string(),
            to_create: std::mem::take(&mut plan.create),
            to_update: std::mem::take(&mut plan.update),
            unchanged: std::mem::take(&mut plan.unchanged),
        };
        let annotated = hints_enabled(service);
        // `validTrafficDistribution` (:77-92).
        let traffic_distribution = service
            .spec
            .traffic_distribution
            .as_deref()
            .filter(|t| !annotated && trafficdist::is_close(t));
        let mut events = Vec::new();
        if annotated {
            events = self.topology_cache.add_hints(&mut si);
        } else {
            if self.topology_cache.has_populated_hints(&si.service_key) {
                events.push(Event::disabled(HINTS_DISABLED, address_type));
            }
            self.topology_cache
                .remove_hints(&si.service_key, address_type);
            if traffic_distribution.is_none() {
                remove_hints_from_slices(&mut si);
            }
        }
        if traffic_distribution.is_some() {
            trafficdist::reconcile_hints(
                traffic_distribution,
                &mut si.to_create,
                &mut si.to_update,
                std::mem::take(&mut si.unchanged),
            );
        }
        plan.create = si.to_create;
        plan.update = si.to_update;
        events
    }

    async fn record_hint_event(&self, service: &Service, event: Event) {
        let involved = ObjectReference {
            kind: Some("Service".to_string()),
            namespace: service.metadata.namespace.clone(),
            name: Some(service.metadata.name.clone()),
            uid: Some(service.metadata.uid.clone()),
            api_version: Some("v1".to_string()),
            resource_version: service.metadata.resource_version.clone(),
            ..Default::default()
        };
        let source = EventSource {
            component: "endpoint-slice-controller".to_string(),
            host: None,
        };
        if let Err(e) = self
            .recorder
            .event(
                &involved,
                &source,
                event.event_type,
                event.reason,
                &event.message,
            )
            .await
        {
            tracing::warn!("failed to record {} event: {e}", event.reason);
        }
    }

    async fn list_nodes(&self) -> kubernetes_rs_common::Result<Vec<Node>> {
        self.storage.list(&build_prefix("nodes", None)).await
    }

    /// `checkNodeTopologyDistribution` (endpointslice_controller.go:632-649):
    /// update the topology cache and queue the Services now overloaded.
    async fn check_node_topology_distribution(&self, queue: &WorkQueue) {
        // A failed list keeps the topology as it was (:636-640).
        let nodes = match self.list_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                error!("Error listing Nodes: {e}");
                return;
            }
        };
        self.topology_cache.set_nodes(&nodes);
        *self.node_cache.write().unwrap() = Some(nodes.iter().map(node_topology).collect());
        for key in self.topology_cache.get_overloaded_services() {
            queue.add(format!("services/{key}")).await;
        }
    }

    /// `addNode` / `updateNode` / `deleteNode`
    /// (endpointslice_controller.go:611-630): whether a Node event changes the
    /// topology (an update only through readiness or zone).
    fn apply_node_event(&self, event: &kubernetes_rs_storage::WatchEvent) -> bool {
        use kubernetes_rs_storage::WatchEvent;
        let (value, deleted) = match event {
            WatchEvent::Added(_, v) | WatchEvent::Modified(_, v) => (v, false),
            WatchEvent::Deleted(_, v) => (v, true),
        };
        let Ok(node) = serde_json::from_str::<Node>(value) else {
            return false;
        };
        let mut guard = self.node_cache.write().unwrap();
        let Some(cache) = guard.as_mut() else {
            return true;
        };
        let (name, topology) = node_topology(&node);
        if deleted {
            cache.remove(&name);
            return true;
        }
        cache.insert(name, topology.clone()) != Some(topology)
    }

    /// The Node of this name, or `None` if there is none.
    async fn get_node(&self, name: &str) -> Result<Option<Node>> {
        if name.is_empty() {
            return Ok(None);
        }
        match self.storage.get(&build_key("nodes", None, name)).await {
            Ok(node) => Ok(Some(node)),
            Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// `getEndpointPorts` (utils.go:80-102): the Service ports that resolve on
    /// this pod.
    pub fn get_endpoint_ports(&self, service: &Service, pod: &Pod) -> Vec<EndpointPort> {
        service
            .spec
            .ports
            .iter()
            .filter_map(|sp| {
                Some(EndpointPort {
                    name: Some(sp.name.clone().unwrap_or_default()),
                    port: Some(find_port(pod, sp)?),
                    protocol: sp.protocol.clone(),
                    app_protocol: sp.app_protocol.clone(),
                })
            })
            .collect()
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

/// `podToEndpoint` (`staging/src/k8s.io/endpointslice/utils.go:37-77`).
fn pod_to_endpoint(
    pod: &Pod,
    node: Option<&Node>,
    service: &Service,
    address_type: &str,
) -> Endpoint {
    let serving = kubernetes_rs_common::podutil::is_pod_ready(pod);
    let terminating = pod.metadata.deletion_timestamp.is_some();
    // `ready` is never true for a terminating pod, unless every address is
    // published.
    let ready =
        service.spec.publish_not_ready_addresses.unwrap_or(false) || (serving && !terminating);
    let spec = pod.spec.as_ref();
    Endpoint {
        addresses: pod
            .status
            .as_ref()
            .map(|s| get_endpoint_addresses(s, address_type))
            .unwrap_or_default(),
        conditions: Some(EndpointConditions {
            ready: Some(ready),
            serving: Some(serving),
            terminating: Some(terminating),
        }),
        hostname: should_set_hostname(pod, service)
            .then(|| spec.and_then(|s| s.hostname.clone()))
            .flatten(),
        target_ref: Some(EndpointReference {
            kind: Some("Pod".to_string()),
            namespace: pod.metadata.namespace.clone(),
            name: Some(pod.metadata.name.clone()),
            uid: Some(pod.metadata.uid.clone()),
            ..Default::default()
        }),
        node_name: spec
            .and_then(|s| s.node_name.clone())
            .filter(|n| !n.is_empty()),
        zone: node
            .and_then(|n| n.metadata.labels.as_ref())
            .and_then(|l| l.get("topology.kubernetes.io/zone"))
            .filter(|zone| !zone.is_empty())
            .cloned(),
        hints: None,
        deprecated_topology: None,
    }
}

#[cfg(test)]
mod worker_tests {
    use super::*;
    use kubernetes_rs_storage::{MemoryStorage, WorkQueueConfig};
    use std::time::Duration;

    /// `handleErr` (endpointslice_controller.go:352-369): a Service whose sync failed `maxRetries` times
    /// is dropped from the queue and forgotten.
    #[tokio::test]
    async fn a_service_failing_max_retries_times_is_dropped() {
        let storage = Arc::new(MemoryStorage::new());
        let stored = build_key("services", Some("default"), "web");
        // Unreadable as a Service: every sync fails.
        let _: serde_json::Value = storage
            .create(&stored, &serde_json::json!({"spec": 3}))
            .await
            .unwrap();
        let controller = Arc::new(EndpointSliceController::new(storage));
        // A back-off this long never matures during the test.
        let queue = WorkQueue::named_with_config(
            "test",
            WorkQueueConfig {
                base_delay: Duration::from_secs(3600),
                max_delay: Duration::from_secs(3600),
            },
        );
        let key = "services/default/web".to_string();
        for _ in 0..15 {
            queue.requeue_rate_limited(key.clone()).await;
        }
        queue.add(key.clone()).await;
        let worker_queue = queue.clone();
        let worker = tokio::spawn(async move { controller.worker(worker_queue).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        queue.shutdown().await;
        worker.await.unwrap();
        assert_eq!(queue.num_requeues(&key).await, 0);
    }
}
