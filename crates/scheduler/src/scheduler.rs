use chrono::Utc;
use kubernetes_rs_common::{
    resources::{EventType, Node, ObjectReference, Pod, PriorityClass},
    types::Phase,
};
use kubernetes_rs_storage::{
    build_key, build_prefix, EventRecorder, Storage, StorageBackend, WatchEvent,
};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tracing::{debug, error, info, warn};

use crate::advanced::parse_resource_quantity;
use crate::api_calls::sync_status;
use crate::async_preemption::{async_preemption_enabled, AsyncPreemption};
use crate::data_plane::{ApiBackend, DataPlane};
use crate::diagnosis::{fit_error_message, Diagnosis};
use crate::framework_runtime::{names, ExtensionPoint};
use crate::fwk::CycleState;
use crate::profile::DEFAULT_SCHEDULER_NAME;
use crate::queue::{
    hints, node_scheduling_properties_change, pod_scheduling_properties_change, priority_sort_less,
    ActionType, ClusterEvent, EventObject, EventResource, NominatingInfo, NominatingMode,
    PriorityQueue, PriorityQueueOptions, QueuedPodInfo, EVENT_ASSIGNED_POD_ADD,
    EVENT_ASSIGNED_POD_DELETE, EVENT_ASSIGNED_POD_UPDATE, EVENT_UNSCHEDULED_POD_ADD,
    EVENT_UNSCHEDULED_POD_DELETE, EVENT_UNSCHEDULED_POD_UPDATE,
};
use crate::volume_binding;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A pod that finished its scheduling cycle (`schedulingCycle`,
/// schedule_one.go:195-262): assumed in the cache and Reserved on `node_name`,
/// ready for its binding cycle.
pub struct AssumedPod {
    /// The pod as the cycle read it (no `spec.nodeName`).
    pub pod: Pod,
    pub node_name: String,
    pub cycle_state: CycleState,
    /// `start` of `ScheduleOne` (schedule_one.go:102), for the
    /// `scheduler_scheduling_attempt_duration_seconds` observations. The
    /// worker overwrites it with the real start of the cycle.
    pub start: std::time::Instant,
}

/// `fwk.ProfileName()` of the framework a pod is scheduled with: its
/// `spec.schedulerName` (the `Profiles[pod.Spec.SchedulerName]` lookup,
/// schedule_one.go:391), defaulted.
fn profile_name(pod: &Pod) -> String {
    pod.spec
        .as_ref()
        .and_then(|s| s.scheduler_name.clone())
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| DEFAULT_SCHEDULER_NAME.to_string())
}

/// `getAttemptsLabel` (schedule_one.go:1022): attempts capped to avoid a
/// high-cardinality label.
fn attempts_label(attempts: usize) -> String {
    if attempts >= 15 {
        "15+".to_string()
    } else {
        attempts.to_string()
    }
}

impl std::fmt::Debug for AssumedPod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssumedPod")
            .field("pod", &self.pod.metadata.name)
            .field("node_name", &self.node_name)
            .finish()
    }
}

/// Why a binding cycle failed, for `handleBindingCycleError`.
#[derive(Debug)]
pub struct BindingFailure {
    pub error: kubernetes_rs_common::Error,
    /// `status.IsRejected()`: decides whether the AssignedPodDelete move
    /// happens before or after the failure handler (schedule_one.go:356-368).
    pub rejected: bool,
    /// `FitError.Diagnosis.UnschedulablePlugins`: set when WaitOnPermit
    /// rejects the pod (bindingCycle, schedule_one.go:302-314), which the
    /// failure handler passes on to the queue. Empty for every other failure.
    pub unschedulable_plugins: std::collections::HashSet<String>,
}

impl BindingFailure {
    fn error(msg: String) -> Self {
        Self {
            error: kubernetes_rs_common::Error::Internal(msg),
            rejected: false,
            unschedulable_plugins: Default::default(),
        }
    }
}

/// How the scheduling cycle ended, from `assume` through `RunPermitPlugins`.
enum ReserveOutcome {
    /// Assumed, Reserved and permitted (or waiting in Permit).
    Assumed(Box<AssumedPod>),
    /// A Permit plugin rejected the pod: upstream's `FitError` with the
    /// rejecting plugin recorded in the diagnosis (schedule_one.go:242-252).
    Rejected(Box<Diagnosis>),
}

/// Outcome of one scheduling cycle for `handleSchedulingFailure`.
#[derive(Debug)]
pub enum ScheduleOutcome {
    /// Assumed and Reserved; the caller runs the binding cycle as a task
    /// (`go func() { bindingCycle .. }()`, schedule_one.go:123). Only returned
    /// when the scheduler is running (`weak_self` set); a cycle driven
    /// directly binds inline and returns `Done`.
    Assumed(Box<AssumedPod>),
    /// Bound, or nothing to do (deleted / already assigned / not ours).
    Done,
    /// `FitError`: no node fit; the plugins that rejected the pod
    /// (`Diagnosis.UnschedulablePlugins`). Empty when the failure was not a
    /// fit error (e.g. no nodes registered), which the queue treats as an
    /// error and backs off.
    Unschedulable(
        std::collections::HashSet<String>,
        std::collections::HashSet<String>,
    ),
}

/// `pluginMetricsSamplePercent` (schedule_one.go:51): the share of scheduling
/// cycles that record `plugin_execution_duration_seconds`.
const PLUGIN_METRICS_SAMPLE_PERCENT: i32 = 10;

/// The `CycleState` of one scheduling cycle (schedule_one.go:103-107).
fn new_cycle_state() -> CycleState {
    let mut state = CycleState::new();
    state.set_record_plugin_metrics(rand::random_range(0..100) < PLUGIN_METRICS_SAMPLE_PERCENT);
    state
}

/// The scheduler's `MetricAsyncRecorder`; its flush loop ends with `stop`.
fn new_metrics_recorder(
    stop: &kubernetes_rs_common::signal::ShutdownContext,
) -> crate::queue::scheduling_queue::SharedMetricRecorder {
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let stop = stop.clone();
    tokio::spawn(async move {
        stop.cancelled().await;
        let _ = stop_tx.send(true);
    });
    let (recorder, _stopped) = crate::metrics::MetricAsyncRecorder::new(
        crate::metrics::metrics().clone(),
        1000,
        std::time::Duration::from_secs(1),
        stop_rx,
    );
    Arc::new(std::sync::Mutex::new(recorder))
}

/// `metrics.EventHandlingLatency.WithLabelValues(evt.Label()).Observe(secs)`.
fn observe_event_handling(evt: &ClusterEvent, seconds: f64) {
    crate::metrics::metrics()
        .event_handling_latency
        .with_label_values(&[evt.label().as_str()])
        .observe(seconds);
}

/// The handlers' `start := time.Now(); defer
/// metrics.EventHandlingLatency...Observe(metrics.SinceInSeconds(start))`.
struct EventTimer {
    evt: ClusterEvent,
    start: std::time::Instant,
}

impl EventTimer {
    fn new(evt: ClusterEvent) -> Self {
        Self {
            evt,
            start: std::time::Instant::now(),
        }
    }
}

impl Drop for EventTimer {
    fn drop(&mut self) {
        observe_event_handling(&self.evt, self.start.elapsed().as_secs_f64());
    }
}

/// Last-seen pods (by `ns/name`) and nodes (by name): the `oldObj` the
/// informer would pass to the update/delete handlers.
#[derive(Default)]
pub struct SeenObjects {
    pods: HashMap<String, Pod>,
    nodes: HashMap<String, Node>,
}

type ApiSubscriptions = (
    tokio::sync::broadcast::Receiver<kubernetes_rs_client::reflector::StoreEvent<Pod>>,
    tokio::sync::broadcast::Receiver<kubernetes_rs_client::reflector::StoreEvent<Node>>,
);

/// `utilfeature.DefaultFeatureGate.Enabled(features.OpportunisticBatching)`
/// (Beta, on in 1.35).
fn opportunistic_batching_enabled() -> bool {
    gate_enabled("OpportunisticBatching")
}

/// `utilfeature.DefaultFeatureGate.Enabled(name)` for a gate no [`Feature`]
/// variant models.
fn gate_enabled(name: &str) -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled(name).unwrap_or(false)
}

/// `assignedPod` (eventhandlers.go:470-472).
fn assigned_pod(pod: &Pod) -> bool {
    !pod_node_name(pod).is_empty()
}

fn pod_node_name(pod: &Pod) -> &str {
    pod.spec
        .as_ref()
        .and_then(|s| s.node_name.as_deref())
        .unwrap_or("")
}

/// `newPodInformer`'s field selector (scheduler.go:651-656):
/// `status.phase!=Succeeded,status.phase!=Failed`.
fn is_terminal_pod(pod: &Pod) -> bool {
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(Phase::Succeeded) | Some(Phase::Failed)
    )
}

fn pod_key(pod: &Pod) -> String {
    crate::queue::pod_key(pod)
}

/// Both objects carry a resourceVersion and it is the same one: the relist
/// returned the object the watch already delivered.
fn same_resource_version(old: &Pod, new: &Pod) -> bool {
    old.metadata.resource_version.is_some()
        && old.metadata.resource_version == new.metadata.resource_version
}

/// `corev1helpers.PodPriority`.
fn pod_priority(pod: &Pod) -> i32 {
    pod.spec.as_ref().and_then(|s| s.priority).unwrap_or(0)
}

/// `hasNominatedNodeNameChanged` (eventhandlers.go:342-344).
fn has_nominated_node_name_changed(old_pod: &Pod, new_pod: &Pod) -> bool {
    let nn = |p: &Pod| {
        p.status
            .as_ref()
            .and_then(|s| s.nominated_node_name.clone())
            .unwrap_or_default()
    };
    let old = nn(old_pod);
    !old.is_empty() && old != nn(new_pod)
}

/// Aborts the task when dropped: ties a background task to the future that
/// started it.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct Scheduler<S: Storage + Send + Sync + 'static = StorageBackend> {
    /// All reads/writes flow through the data plane — either storage directly
    /// (all-in-one) or the api-server over HTTP (in-cluster static pod). See
    /// `data_plane.rs` for the classification of the original 22 storage sites.
    pub data: DataPlane<S>,
    pub interval: Duration,
    /// Scheduling profiles by scheduler name (`Scheduler.Profiles`,
    /// pkg/scheduler/scheduler.go). A single `default-scheduler` profile unless
    /// the configuration lists more.
    pub profiles: crate::profile::Map,
    /// Unified event recorder for STORAGE mode — the scheduler is the source of
    /// truth for the `Scheduled` / `FailedScheduling` events, routed through the
    /// shared `EventCorrelator` (dedup/count/series + spam-filter) like
    /// upstream's `recorder.Eventf` after bind. `None` in API mode, where events
    /// POST through the data plane's client recorder instead.
    pub recorder: Option<EventRecorder<S>>,
    /// Long-lived VolumeBinding assume caches (`volumeBinder.pvCache` /
    /// `pvcCache`), refreshed from the volume listers every cycle.
    pub volume_binder: Arc<std::sync::Mutex<crate::volume_assume::VolumeBinder>>,
    /// DynamicResources' `inFlightAllocations`.
    pub claim_tracker: Arc<crate::dra_allocated::ClaimTracker>,
    /// The ResourceSlice informer store.
    pub resource_slice_cache: Arc<crate::resource_slice_cache::ResourceSliceCache>,
    /// Poll interval of `BindPodVolumes` (1s upstream).
    pub volume_bind_poll: Duration,
    /// `Scheduler.nextStartNodeIndex` (scheduler.go): where the next cycle
    /// starts looking for feasible nodes, so every node gets examined.
    pub next_start_node_index: AtomicUsize,
    /// `cacheImpl.nodeTree` (cache.go): the order cycles visit nodes in.
    node_tree: Arc<std::sync::Mutex<crate::node_tree::NodeTree>>,
    /// Test override of `getOffsetRand` (default_preemption.go:185-189, a
    /// package variable upstream tests replace); `usize::MAX` = random.
    pub preemption_offset_override: AtomicUsize,
    /// The `Evaluator`'s `preempting` / `lastVictimsPendingPreemption` state
    /// (preemption.go:136-144), consulted by DefaultPreemption's PreEnqueue.
    pub preemption: Arc<AsyncPreemption>,
    /// This scheduler as an `Arc`, set by [`Scheduler::run`], so a scheduling
    /// cycle can hand the preemption to a task that outlives it
    /// (`go func() { .. }()`, preemption.go:569). Unset when a cycle is driven
    /// directly (tests): the victims are then evicted in the cycle.
    pub weak_self: std::sync::OnceLock<std::sync::Weak<Self>>,
    /// Observes each `PreemptPod` call just before it is made; the upstream
    /// tests replace `ev.PreemptPod` to do the same
    /// (`TestPrepareCandidateAsyncSetsPreemptingSets`).
    pub before_preempt_pod: std::sync::Mutex<Option<PreemptPodObserver>>,
    /// `Scheduler.Cache` (scheduler.go): the assumed-pod state machine.
    pub cache: crate::cache::SchedulerCache,
    /// Binding cycles running as tasks (see `async_binding`).
    pub bindings: Arc<crate::async_binding::InFlightBindings>,
    /// Storage mode only: the informers behind NodeVolumeLimits' listers
    /// (csi.go `pvLister`, `pvcLister`, `scLister`, `vaLister`,
    /// `csiDriverLister`, CSINode), started by [`Scheduler::run`]. Unset while
    /// a cycle is driven directly, where the listers fall back to an
    /// in-process list. API mode keeps its reflectors in the `DataPlane`.
    pub(crate) storage_volumes: std::sync::OnceLock<Arc<crate::data_plane::VolumeReflectors>>,
    /// The scheduling queue, built by [`Scheduler::start_informers`] together
    /// with the event handlers and informers feeding it (`New` +
    /// `InformerFactory.Start`, once per process).
    informers: tokio::sync::OnceCell<Arc<PriorityQueue>>,
    /// Read by `/readyz`'s `sched-handler-sync` check: set once
    /// `WaitForHandlersSync` has returned (server.go:285-289,
    /// `handlerSyncReadyCh`).
    handlers_synced: Arc<std::sync::atomic::AtomicBool>,
    /// The pod/node handlers' last-seen objects (`oldObj` for update/delete),
    /// shared by [`Scheduler::start_informers`]' initial delivery and the
    /// event loop in [`Scheduler::run`].
    seen: tokio::sync::Mutex<SeenObjects>,
    /// API mode: the pod/node subscriptions taken before the initial delivery
    /// so no event falls between it and the event loop (the informer's
    /// list-then-watch handoff). Taken by [`Scheduler::run`].
    api_subs: std::sync::Mutex<Option<ApiSubscriptions>>,
    /// Storage mode only: the pods/nodes informers (#3794), started by
    /// [`Scheduler::run`]. Unset while a cycle is driven directly, where the
    /// reads fall back to an in-process list. API mode keeps its reflectors
    /// in the `DataPlane`.
    pub(crate) storage_listers: std::sync::OnceLock<Arc<crate::data_plane::StorageListers>>,
    /// See [`Scheduler::with_informer_stop`].
    informer_stop: kubernetes_rs_common::signal::ShutdownContext,
    /// `Scheduler.Extenders` (scheduler.go): the configured HTTP extenders.
    pub extenders: Vec<Arc<crate::extender::HttpExtender>>,
    pod_max_in_unschedulable_pods_duration: Duration,
    /// `Scheduler.APIDispatcher` (scheduler.go:353-355): set only in API mode
    /// when the `SchedulerAsyncAPICalls` gate is on (Beta, off by default in
    /// 1.35). Started and closed by [`Scheduler::run`].
    pub api_dispatcher: Option<Arc<crate::api_dispatcher::ApiDispatcher>>,
}

/// See [`Scheduler::before_preempt_pod`].
pub type PreemptPodObserver = Arc<dyn Fn(&Pod) + Send + Sync>;

impl Scheduler<StorageBackend> {
    /// Construct an api-server-backed scheduler (in-cluster static pod mode)
    /// over the given profiles. Reads come from the pods/nodes informers;
    /// writes go through the binding subresource + status PUT; events POST to
    /// `/api/v1/.../events`.
    pub fn new_api_with_profiles(
        api: ApiBackend,
        interval_secs: u64,
        profiles: crate::profile::Map,
    ) -> Self {
        let client = Arc::clone(&api.client);
        Self {
            data: DataPlane::Api(api),
            recorder: None,
            interval: Duration::from_secs(interval_secs),
            profiles,
            volume_binder: Arc::default(),
            claim_tracker: Arc::default(),
            resource_slice_cache: Arc::default(),
            volume_bind_poll: crate::volume_bind::BIND_POLL_INTERVAL,
            next_start_node_index: AtomicUsize::new(0),
            node_tree: Default::default(),
            preemption_offset_override: AtomicUsize::new(usize::MAX),
            preemption: AsyncPreemption::new(),
            weak_self: std::sync::OnceLock::new(),
            before_preempt_pod: std::sync::Mutex::new(None),
            cache: crate::cache::SchedulerCache::default(),
            bindings: Arc::default(),
            storage_volumes: std::sync::OnceLock::new(),
            informers: tokio::sync::OnceCell::new(),
            handlers_synced: Arc::default(),
            seen: tokio::sync::Mutex::default(),
            api_subs: std::sync::Mutex::new(None),
            storage_listers: std::sync::OnceLock::new(),
            informer_stop: Default::default(),
            extenders: Vec::new(),
            pod_max_in_unschedulable_pods_duration:
                crate::queue::scheduling_queue::DEFAULT_POD_MAX_IN_UNSCHEDULABLE_PODS_DURATION,
            // scheduler.go:353-355: `if feature.DefaultFeatureGate.Enabled(
            // features.SchedulerAsyncAPICalls) { apiDispatcher =
            // apidispatcher.New(client, options.parallelism,
            // apicalls.Relevances) }`.
            api_dispatcher: gate_enabled("SchedulerAsyncAPICalls").then(|| {
                Arc::new(crate::api_dispatcher::ApiDispatcher::new(
                    Arc::clone(&client),
                    crate::api_calls::relevances(),
                ))
            }),
        }
    }
}

/// A map holding one defaulted profile named `scheduler_name`.
fn single_profile(scheduler_name: &str) -> crate::profile::Map {
    crate::profile::Map::new_map(vec![crate::profile::Profile::named(scheduler_name)])
        .expect("a single named, defaulted profile is always valid")
}

impl<S: Storage + Send + Sync + 'static> Scheduler<S> {
    pub fn new_with_name(storage: Arc<S>, interval_secs: u64, scheduler_name: String) -> Self {
        Self::new_with_profiles(storage, interval_secs, single_profile(&scheduler_name))
    }

    /// Construct over a multi-profile [`crate::profile::Map`].
    pub fn new_with_profiles(
        storage: Arc<S>,
        interval_secs: u64,
        profiles: crate::profile::Map,
    ) -> Self {
        Self {
            recorder: Some(EventRecorder::new(Arc::clone(&storage))),
            data: DataPlane::Storage(storage),
            interval: Duration::from_secs(interval_secs),
            profiles,
            volume_binder: Arc::default(),
            claim_tracker: Arc::default(),
            resource_slice_cache: Arc::default(),
            volume_bind_poll: crate::volume_bind::BIND_POLL_INTERVAL,
            next_start_node_index: AtomicUsize::new(0),
            node_tree: Default::default(),
            preemption_offset_override: AtomicUsize::new(usize::MAX),
            preemption: AsyncPreemption::new(),
            weak_self: std::sync::OnceLock::new(),
            before_preempt_pod: std::sync::Mutex::new(None),
            cache: crate::cache::SchedulerCache::default(),
            bindings: Arc::default(),
            storage_volumes: std::sync::OnceLock::new(),
            informers: tokio::sync::OnceCell::new(),
            handlers_synced: Arc::default(),
            seen: tokio::sync::Mutex::default(),
            api_subs: std::sync::Mutex::new(None),
            storage_listers: std::sync::OnceLock::new(),
            informer_stop: Default::default(),
            extenders: Vec::new(),
            pod_max_in_unschedulable_pods_duration:
                crate::queue::scheduling_queue::DEFAULT_POD_MAX_IN_UNSCHEDULABLE_PODS_DURATION,
            api_dispatcher: None,
        }
    }

    /// Register the node tree on the node informer (`addAllEventHandlers`);
    /// call before the reflector runs.
    fn follow_node_events(
        &self,
        events: tokio::sync::mpsc::UnboundedReceiver<
            kubernetes_rs_client::reflector::StoreEvent<Node>,
        >,
    ) {
        let tree = Arc::clone(&self.node_tree);
        tree.lock()
            .unwrap_or_else(|e| e.into_inner())
            .follow(events);
        crate::data_plane::spawn_until_stopped(
            &self.informer_stop,
            std::future::poll_fn(move |cx| {
                tree.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .poll_events(cx)
            }),
        );
    }

    /// The snapshot's node list (`updateNodeInfoSnapshotList`, cache.go:290):
    /// the nodes in `nodeTree` order.
    pub(crate) async fn snapshot_nodes(&self) -> kubernetes_rs_common::Result<Vec<Node>> {
        let nodes = self.data.list_nodes(self.storage_listers()).await?;
        let mut tree = self.node_tree.lock().unwrap_or_else(|e| e.into_inner());
        Ok(tree.snapshot(nodes))
    }

    /// `WithPodMaxInUnschedulablePodsDuration` (scheduler.go:236-241).
    pub fn with_pod_max_in_unschedulable_pods_duration(mut self, duration: Duration) -> Self {
        self.pod_max_in_unschedulable_pods_duration = duration;
        self
    }

    /// Install the extenders (`WithExtenders`, scheduler.go).
    pub fn with_extenders(mut self, extenders: Vec<Arc<crate::extender::HttpExtender>>) -> Self {
        self.extenders = extenders;
        self
    }

    /// The storage-mode pods/nodes informers, once the run loop has
    /// started them. `None` while a cycle is driven directly (tests), where
    /// reads fall back to an in-process list.
    fn storage_listers(&self) -> Option<&crate::data_plane::StorageListers> {
        self.storage_listers.get().map(|l| l.as_ref())
    }

    /// `hasExtenderFilters` (schedule_one.go).
    fn has_extender_filters(&self) -> bool {
        self.extenders.iter().any(|e| e.is_filter())
    }

    /// `hasScoring` (schedule_one.go): score plugins or a prioritizing extender.
    fn has_scoring(&self, fw: &crate::framework_runtime::Framework) -> bool {
        fw.has_score_plugins() || self.extenders.iter().any(|e| e.is_prioritizer())
    }

    /// `extendersBinding` (schedule_one.go): the first interested binder
    /// extender binds the pod. `None` when no extender is a binder interested
    /// in the pod (upstream's `bound == false`). An ignorable extender that
    /// fails is skipped (schedule_one.go:1001-1004).
    pub async fn extenders_binding(
        &self,
        pod: &Pod,
        node_name: &str,
    ) -> Option<anyhow::Result<()>> {
        for extender in &self.extenders {
            if !extender.is_binder() || !extender.is_interested(pod) {
                continue;
            }
            let mut binding = kubernetes_rs_common::resources::Binding::new(
                pod.metadata.name.clone(),
                pod.metadata.namespace.clone().unwrap_or_default(),
                kubernetes_rs_common::resources::binding::ObjectReference::new(node_name)
                    .with_kind("Node"),
            );
            binding.metadata.uid = pod.metadata.uid.clone();
            match extender.bind(&binding).await {
                // `err != nil && extender.IsIgnorable()`: skip this extender
                // and look for another binder (schedule_one.go:1001-1004).
                Err(e) if extender.is_ignorable() => {
                    tracing::info!(
                        extender = %extender.name(),
                        error = %e,
                        "Skipping extender in bind as it returned error and has ignorable flag set"
                    );
                    continue;
                }
                result => return Some(result),
            }
        }
        None
    }

    /// `callExtenders` (preemption.go:371-428): let each preemption-capable,
    /// interested extender narrow the candidates (node -> victims). An
    /// ignorable extender's error, and nodes it reports no victims for, are
    /// skipped; otherwise a failure or a node without victims is an error.
    /// Candidates are keyed by unique node name (`CandidatesToVictimsMap`).
    pub async fn call_extenders_for_preemption(
        &self,
        pod: &Pod,
        candidates: Vec<crate::advanced::PreemptionCandidate>,
        nodes: &[Node],
        all_pods: &[Pod],
    ) -> anyhow::Result<Vec<crate::advanced::PreemptionCandidate>> {
        use crate::extender::Victims;
        use std::collections::BTreeMap;
        if self.extenders.is_empty() {
            return Ok(candidates);
        }
        let mut victims_map: BTreeMap<String, Victims> = candidates
            .into_iter()
            .map(|c| {
                (
                    c.node_name,
                    Victims {
                        pods: c.victims,
                        num_pdb_violations: c.num_pdb_violations,
                    },
                )
            })
            .collect();
        if victims_map.is_empty() {
            return Ok(Vec::new());
        }
        let node_infos = |name: &str| -> anyhow::Result<crate::fwk::NodeInfo<'_>> {
            let node = nodes
                .iter()
                .find(|n| n.metadata.name == name)
                .ok_or_else(|| anyhow::anyhow!("node {name:?} not found in the snapshot"))?;
            Ok(crate::fwk::NodeInfo::new(node, all_pods))
        };
        for extender in &self.extenders {
            if !extender.supports_preemption() || !extender.is_interested(pod) {
                continue;
            }
            let mut result = match extender
                .process_preemption(pod, &victims_map, &node_infos)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if extender.is_ignorable() {
                        debug!(
                            "Skipped extender as it returned error and has ignorable flag set: extender={} err={}",
                            extender.name(),
                            e
                        );
                        continue;
                    }
                    return Err(e);
                }
            };
            // "Check if the returned victims are valid."
            let empty: Vec<String> = result
                .iter()
                .filter(|(_, v)| v.pods.is_empty())
                .map(|(n, _)| n.clone())
                .collect();
            for node_name in empty {
                if extender.is_ignorable() {
                    result.remove(&node_name);
                    continue;
                }
                anyhow::bail!("expected at least one victim pod on node {node_name:?}");
            }
            // "Replace victimsMap with new result after preemption."
            victims_map = result;
            // "If node list becomes empty, no preemption can happen regardless
            // of other extenders."
            if victims_map.is_empty() {
                break;
            }
        }
        Ok(victims_map
            .into_iter()
            .map(|(node_name, v)| crate::advanced::PreemptionCandidate {
                node_name,
                victims: v.pods,
                num_pdb_violations: v.num_pdb_violations,
            })
            .collect())
    }

    /// `findNodesThatPassExtenders` (schedule_one.go): extenders run in order,
    /// each seeing what the previous one left. Rejections are recorded as the
    /// nodes' status (`Unschedulable`, or `UnschedulableAndUnresolvable` which
    /// takes precedence); an ignorable extender's error is skipped.
    async fn find_nodes_that_pass_extenders<'a>(
        &self,
        pod: &Pod,
        mut feasible: Vec<NodeEval<'a>>,
        diag: &mut Diagnosis,
    ) -> Result<Vec<NodeEval<'a>>, String> {
        for extender in &self.extenders {
            if feasible.is_empty() {
                break;
            }
            if !extender.is_interested(pod) {
                continue;
            }
            let nodes: Vec<Node> = feasible.iter().map(|e| e.node.clone()).collect();
            let outcome = match extender.filter(pod, &nodes).await {
                Ok(o) => o,
                Err(e) => {
                    if extender.is_ignorable() {
                        info!(
                            "Skipping extender {} as it returned error and has ignorable flag set: {}",
                            extender.name(),
                            e
                        );
                        continue;
                    }
                    return Err(e.to_string());
                }
            };
            for node in outcome.failed_and_unresolvable_nodes.keys() {
                diag.set_node_code(node, crate::fwk::Code::UnschedulableAndUnresolvable);
            }
            for node in outcome.failed_nodes.keys() {
                if outcome.failed_and_unresolvable_nodes.contains_key(node) {
                    continue;
                }
                diag.set_node_code(node, crate::fwk::Code::Unschedulable);
            }
            diag.add_node_reasons(
                outcome
                    .failed_and_unresolvable_nodes
                    .values()
                    .cloned()
                    .chain(
                        outcome
                            .failed_nodes
                            .iter()
                            .filter(|(n, _)| {
                                !outcome.failed_and_unresolvable_nodes.contains_key(*n)
                            })
                            .map(|(_, m)| m.clone()),
                    ),
            );
            let keep: std::collections::HashSet<&str> = outcome
                .filtered
                .iter()
                .map(|n| n.metadata.name.as_str())
                .collect();
            feasible.retain(|e| keep.contains(e.node.metadata.name.as_str()));
        }
        Ok(feasible)
    }

    /// `frameworkForPod` (schedule_one.go:390-396).
    pub fn profile_for(&self, pod: &Pod) -> Result<&crate::profile::Profile, String> {
        self.profiles.framework_for_pod(pod)
    }

    /// Persist `status.nominatedNodeName`, through the APICacher when set.
    async fn write_nominated_node_name(&self, pod: &Pod, pod_key: &str, node_name: &str) {
        if let Some(queued) =
            self.patch_through_api_cache(pod, None, Some(NominatingInfo::override_node(node_name)))
        {
            log_status_patch_error(pod, queued);
            return;
        }
        let node = node_name.to_string();
        self.update_pod_status_with_retry(pod_key, move |p| {
            if let Some(ref mut status) = p.status {
                status.nominated_node_name = Some(node.clone());
            }
        })
        .await;
    }

    /// Overlay the queue nominator's nominations onto a freshly-read pod list
    /// so the nominated-pod space reservation sees them before the informer
    /// propagates the `/status` write (upstream reads
    /// `NominatedPodsForNode`, runtime/framework.go:1200; our reservation
    /// reads `status.nominatedNodeName` from the pod list instead). Bound pods
    /// are skipped; the nominator drops them on delete / after scheduling.
    fn apply_nominations(&self, queue: &PriorityQueue, all_pods: &mut [Pod]) {
        let noms = queue.nominated_nodes();
        if noms.is_empty() {
            return;
        }
        for pod in all_pods.iter_mut() {
            let bound = pod
                .spec
                .as_ref()
                .and_then(|s| s.node_name.as_ref())
                .is_some();
            if bound {
                continue;
            }
            if let Some(node) = noms.get(&pod.metadata.uid) {
                let status = pod.status.get_or_insert_with(Default::default);
                if status.nominated_node_name.is_none() {
                    status.nominated_node_name = Some(node.clone());
                }
            }
        }
    }

    /// The scheduler cache's half of the node snapshot (`UpdateSnapshot`,
    /// cache.go:194): a pod assumed on a node whose binding the pod list does
    /// not show yet is counted there, so a cycle that starts while a binding
    /// task is still running does not hand the same room out twice. A pod the
    /// list already shows assigned is left alone (the watch event confirms
    /// the cache entry), and `current` (the pod being scheduled) never counts
    /// against itself.
    fn apply_assumed_pods(&self, current: &Pod, all_pods: &mut [Pod]) {
        let assumed = self.cache.assumed_pods();
        if assumed.is_empty() {
            return;
        }
        for pod in all_pods.iter_mut() {
            if pod.metadata.uid == current.metadata.uid || assigned_pod(pod) {
                continue;
            }
            if let Some(a) = assumed.iter().find(|a| a.metadata.uid == pod.metadata.uid) {
                if let Some(spec) = pod.spec.as_mut() {
                    spec.node_name = a.spec.as_ref().and_then(|s| s.node_name.clone());
                }
            }
        }
    }

    /// `responsibleForPod` (eventhandlers.go:474-476):
    /// `profiles.HandlesSchedulerName(pod.Spec.SchedulerName)`.
    fn responsible_for_pod(&self, pod: &Pod) -> bool {
        self.profiles
            .handles_scheduler_name(crate::profile::pod_scheduler_name(pod))
    }

    /// Emit a pod-scoped event through the unified recorder, sourced from the
    /// pod's profile (`source.component` = its `schedulerName`, the recorder
    /// `NewRecorderFactory` builds per profile, profile.go:85-90). Errors are
    /// logged, never propagated — a failed event must not abort a
    /// bind/scheduling decision.
    async fn emit_pod_event(&self, pod: &Pod, event_type: EventType, reason: &str, message: &str) {
        self.emit_pod_event_from(pod, pod, None, event_type, reason, message)
            .await;
    }

    /// [`Scheduler::emit_pod_event`] about `pod`, recorded by the profile of
    /// `recorder_pod` (`Eventf(victim, preemptor, ..)` goes through the
    /// preemptor's profile recorder), with `related` as the event's secondary
    /// object.
    async fn emit_pod_event_from(
        &self,
        recorder_pod: &Pod,
        pod: &Pod,
        related: Option<&Pod>,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        let component = crate::profile::pod_scheduler_name(recorder_pod);
        let message = &truncate_message(message);
        let regarding = pod_reference(pod);
        let related = related.map(pod_reference);
        // Storage mode records through the storage recorder.
        if let Some(recorder) = self.recorder.as_ref() {
            // `recorderImpl.makeEvent` (client-go/tools/events/event_recorder.go:91-108):
            // action, reportingController and reportingInstance.
            let details = kubernetes_rs_storage::EventDetails {
                action: event_action(reason).map(str::to_string),
                reporting_component: Some(component.to_string()),
                reporting_instance: Some(reporting_instance(component)),
                related,
            };
            // Not awaited: `Eventf` never delays scheduling.
            drop(recorder.event_with_details(&regarding, event_type, reason, message, &details));
        } else {
            self.data
                .emit_event_api(
                    component,
                    regarding,
                    related,
                    event_type,
                    reason,
                    event_action(reason),
                    message,
                    &reporting_instance(component),
                )
                .await;
        }
    }

    /// Persist a pod **status** change with one-attempt retry on
    /// resource-version Conflict, via the `/status` subresource (API mode) or a
    /// whole-pod write (storage mode). Used for `nominatedNodeName` and the
    /// `Unschedulable` PodScheduled condition: the api-server rejects status
    /// changes on a whole-pod PUT, and without the persisted `nominatedNodeName`
    /// reservation preemption live-locks (preempt → victims recreated → preempt
    /// again). The mutator re-applies to the freshly-read pod on Conflict, so it
    /// must be idempotent.
    async fn update_pod_status_with_retry<F>(&self, pod_key: &str, mutate: F)
    where
        F: Fn(&mut Pod) + Send,
    {
        match self.try_update_pod_status_with_retry(pod_key, mutate).await {
            Ok(()) | Err(kubernetes_rs_common::Error::NotFound(_)) => {}
            Err(e) => {
                error!(error = %e, pod = pod_key, "scheduler: failed to update pod status");
            }
        }
    }

    /// [`Self::update_pod_status_with_retry`] for a caller that acts on the
    /// error, a vanished pod included.
    async fn try_update_pod_status_with_retry<F>(
        &self,
        pod_key: &str,
        mutate: F,
    ) -> kubernetes_rs_common::Result<()>
    where
        F: Fn(&mut Pod) + Send,
    {
        let (ns, name) = parse_pod_storage_key(pod_key);
        let mut attempt = 0;
        loop {
            let mut pod: Pod = self.data.get_pod(ns, name).await?;
            mutate(&mut pod);
            match self.data.update_pod_status(ns, name, &pod).await {
                Ok(_) => return Ok(()),
                Err(kubernetes_rs_common::Error::Conflict(_)) if attempt == 0 => attempt += 1,
                Err(e) => return Err(e),
            }
        }
    }

    /// What the pod informer lists (`Informers().Core().V1().Pods().Lister()`),
    /// for `/metrics/resources`; empty until the informers have started.
    pub fn listed_pods(&self) -> Vec<Pod> {
        match &self.data {
            DataPlane::Api(api) => api.pods.store().items(),
            DataPlane::Storage(_) => self
                .storage_listers
                .get()
                .map(|listers| listers.pods())
                .unwrap_or_default(),
        }
    }

    /// `New` (scheduler.go:282-341) + `addAllEventHandlers` + the informer
    /// factory's `Start`/`WaitForCacheSync` + `sched.WaitForHandlersSync`
    /// (cmd/kube-scheduler/app/server.go:271-289). Runs once per process,
    /// before leader election, as upstream does with the default
    /// `DelayCacheUntilActive=false` (server.go:291-293): a standby replica
    /// has synced caches and reports `/readyz` ready. Returns the scheduling
    /// queue; later calls (and [`Scheduler::run`]) get the same one.
    pub async fn start_informers(self: &Arc<Self>) -> Arc<PriorityQueue> {
        let _ = self.weak_self.set(Arc::downgrade(self));
        self.informers
            .get_or_init(|| async {
                // `New` (scheduler.go:282-341): the per-profile QueueingHintMap feeds
                // the scheduling queue; PrioritySort is the only queue-sort plugin.
                // The DynamicResources hints read claims through this lister, which the
                // ResourceClaim feed keeps current.
                let claim_cache = crate::queue::dra_hints::ResourceClaimCache::new(Arc::clone(
                    &self.claim_tracker,
                ));
                // The PodTopologySpread hints read the listers `DefaultSelector`
                // consults (`setListers`, podtopologyspread/plugin.go:128-133).
                let selector_listers =
                    crate::default_selector_listers::DefaultSelectorListers::default();
                let queueing_hint_map = hints::build_queueing_hint_map_per_profile(
                    self.profiles.profiles(),
                    &claim_cache,
                    &selector_listers,
                );
                // `unionedGVKs` (scheduler.go:635-647) decides which resource
                // handlers `addAllEventHandlers` installs below.
                let gvk_map = crate::resource_events::unioned_gvks(&queueing_hint_map);
                // `profiles[options.profiles[0].SchedulerName].QueueSortFunc()`
                // (scheduler.go:407); every profile agrees on it (validated in
                // `Map::new_map`).
                // `metrics.NewMetricsAsyncRecorder(1000, time.Second, stop)`
                // (scheduler.go:323), shared by the queue (scheduler.go:413-415)
                // and every profile's framework.
                let metrics_recorder = new_metrics_recorder(&self.informer_stop);
                for profile in self.profiles.profiles() {
                    profile
                        .framework
                        .set_metrics_recorder(Arc::clone(&metrics_recorder));
                }
                let mut queue_options = PriorityQueueOptions {
                    queueing_hint_map,
                    metrics_recorder: Some(metrics_recorder),
                    plugin_metrics_sample_percent: PLUGIN_METRICS_SAMPLE_PERCENT,
                    // `WithPreEnqueuePluginMap` (scheduler.go:388-414): gated pods
                    // stay out of activeQ.
                    pre_enqueue_plugin_map:
                        crate::queue::scheduling_gates::build_pre_enqueue_plugin_map_with_state(
                            self.profiles.profiles(),
                            Some(&self.preemption),
                            Some(&claim_cache),
                        ),
                    // `--pod-max-in-unschedulable-pods-duration` (default 5m):
                    // pods rejected by the volume plugins
                    // are requeued by the PV/PVC/StorageClass/CSI* events fed by
                    // `add_resource_event_handlers`, not by a short flush.
                    pod_max_in_unschedulable_pods_duration: self
                        .pod_max_in_unschedulable_pods_duration,
                    ..Default::default()
                };
                // `WithPodInitialBackoffDuration` / `WithPodMaxBackoffDuration`
                // (scheduler.go:410-411) from the configuration.
                if let Some((initial, max)) = self.profiles.backoff_durations() {
                    queue_options.pod_initial_backoff_duration = initial;
                    queue_options.pod_max_backoff_duration = max;
                }
                let queue = PriorityQueue::new(
                    self.profiles
                        .profiles()
                        .next()
                        .map(|p| p.framework.queue_sort_func())
                        .unwrap_or_else(priority_sort_less),
                    queue_options,
                );
                let mut handlers = crate::resource_events::add_resource_event_handlers(
                    &self.data,
                    &queue,
                    &gvk_map,
                    self.interval,
                    &claim_cache,
                    &self.resource_slice_cache,
                    &self.informer_stop,
                );
                if crate::default_selector_listers::DefaultSelectorListers::needed(
                    self.profiles.profiles(),
                ) {
                    handlers.extend(crate::resource_events::start_default_selector_feeds(
                        &self.data,
                        &queue,
                        &selector_listers,
                        self.interval,
                        &self.informer_stop,
                    ));
                }
                // `cc.InformerFactory.Start` + `WaitForCacheSync`
                // (server.go:271-278), then the pod and node handlers'
                // initial list: informers deliver it to the handlers as adds
                // before they report `HasSynced`, so no scheduling cycle runs
                // before the queue and the listers (notably NodeVolumeLimits')
                // are populated.
                let pods_synced = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let nodes_synced = Arc::new(std::sync::atomic::AtomicBool::new(false));
                handlers.push(Arc::clone(&pods_synced));
                handlers.push(Arc::clone(&nodes_synced));
                let mut seen = self.seen.lock().await;
                match &self.data {
                    DataPlane::Api(api) => {
                        // Subscribe before the replay: events after the list
                        // are buffered for `run`'s loop, not lost.
                        let subs = (api.pods.subscribe(), api.nodes.subscribe());
                        self.follow_node_events(api.nodes.subscribe_buffered());
                        let pods = Arc::clone(&api.pods);
                        let nodes = Arc::clone(&api.nodes);
                        crate::data_plane::spawn_until_stopped(&self.informer_stop, async move {
                            pods.run().await
                        });
                        crate::data_plane::spawn_until_stopped(&self.informer_stop, async move {
                            nodes.run().await
                        });
                        api.volumes.spawn(&self.informer_stop);
                        api.wait_for_cache_sync().await;
                        for p in api.pods.store().items() {
                            self.on_pod_event(&queue, &mut seen, p);
                        }
                        for n in api.nodes.store().items() {
                            self.on_node_event(&queue, &mut seen, n);
                        }
                        *self.api_subs.lock().unwrap() = Some(subs);
                    }
                    DataPlane::Storage(storage) => {
                        let volumes =
                            Arc::new(crate::data_plane::VolumeReflectors::for_storage(storage));
                        volumes.spawn(&self.informer_stop);
                        volumes.wait_for_cache_sync().await;
                        let _ = self.storage_volumes.set(volumes);
                        // The pods/nodes informers (#3794): the same start +
                        // WaitForCacheSync gate as the volume listers, so no
                        // scheduling cycle reads a half-populated store.
                        let listers =
                            Arc::new(crate::data_plane::StorageListers::for_storage(storage));
                        self.follow_node_events(listers.nodes.subscribe_buffered());
                        listers.spawn(&self.informer_stop);
                        listers.wait_for_cache_sync().await;
                        let _ = self.storage_listers.set(listers);
                        // The pod/node informers' initial list.
                        self.resync(&queue, &mut seen).await;
                    }
                }
                drop(seen);
                pods_synced.store(true, std::sync::atomic::Ordering::SeqCst);
                nodes_synced.store(true, std::sync::atomic::Ordering::SeqCst);
                // `sched.WaitForHandlersSync(ctx)` then
                // `close(handlerSyncReadyCh)` (server.go:284-289).
                crate::resource_events::wait_for_handlers_sync(&handlers).await;
                if gvk_map.contains_key(&crate::queue::EventResource::ResourceClaim) {
                    self.claim_tracker.mark_synced();
                }
                if gvk_map.contains_key(&crate::queue::EventResource::ResourceSlice) {
                    self.resource_slice_cache.mark_synced();
                }
                self.handlers_synced
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                info!("Handlers synced");
                queue
            })
            .await
            .clone()
    }

    /// The `ctx` of `informerFactory.Start(ctx.Done())`: the informers
    /// started by [`Scheduler::start_informers`] stop when it is cancelled.
    pub fn with_informer_stop(
        mut self,
        stop: kubernetes_rs_common::signal::ShutdownContext,
    ) -> Self {
        self.informer_stop = stop;
        self
    }

    /// Share the flag behind `/readyz`'s `sched-handler-sync` check
    /// (`handlerSyncReadyCh`): [`Scheduler::start_informers`] sets it once the
    /// handlers have synced.
    pub fn with_handlers_synced(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.handlers_synced = flag;
        self
    }

    pub async fn run(self: Arc<Self>) -> kubernetes_rs_common::Result<()> {
        use futures::StreamExt;

        let _ = self.weak_self.set(Arc::downgrade(&self));
        // `cache.run` (cache.go:47-48, :731-735): `go wait.Until(func() {
        // cache.cleanupAssumedPods(logger, time.Now()) }, cache.period,
        // cache.stop)` with `cleanAssumedPeriod` (cache.go:38). The sweep also
        // reports the cache-size metrics. `cache.stop` is the sender below:
        // dropping this future (the scheduler stopping) closes it.
        let (_cache_stop_tx, cache_stop_rx) = tokio::sync::oneshot::channel::<()>();
        {
            let weak = Arc::downgrade(&self);
            tokio::spawn(kubernetes_rs_common::wait::until(
                move || {
                    let weak = weak.clone();
                    async move {
                        if let Some(s) = weak.upgrade() {
                            s.cache.cleanup_assumed_pods(std::time::Instant::now());
                        }
                    }
                },
                crate::cache::CLEAN_ASSUMED_PERIOD,
                async move {
                    let _ = cache_stop_rx.await;
                },
            ));
        }
        info!(
            "Scheduler profiles {:?} started (watch-based, resync every {:?})",
            self.profiles.names(),
            self.interval
        );

        let queue = self.start_informers().await;
        queue.run();

        // `CacheDebugger.ListenForSignal` (debugger.go:55-76; signal.go: SIGUSR2):
        // compare the listers with the cache and dump both. Upstream stops on
        // `ctx.Done()`; here the task is aborted when `run` returns or its
        // future is dropped (the caller's cancellation).
        let _debugger = {
            let this = Arc::clone(&self);
            let q = Arc::clone(&queue);
            // `signal.Notify(ch, compareSignal)` runs before the goroutine
            // starts (debugger.go:55-60): register here, so a signal sent right
            // after startup is never the default (terminating) action.
            let sig = crate::debugger::CompareSignal::new();
            if let Err(e) = &sig {
                tracing::warn!(error = %e, "Cannot register the cache debugger signal");
            }
            AbortOnDrop(tokio::spawn(async move {
                let Ok(mut sig) = sig else {
                    return;
                };
                while sig.recv().await.is_some() {
                    let nodes = this.data.list_nodes(this.storage_listers()).await;
                    let pods = this.data.list_pods(this.storage_listers()).await;
                    let (pending, summary) = q.pending_pods();
                    // The comparer's error is ignored by the signal handler
                    // (`d.Comparer.Compare(logger)`), which dumps regardless.
                    if let Err(e) = crate::debugger::compare(
                        &nodes.as_ref().map(|n| n.clone()).map_err(|e| e.to_string()),
                        &pods.as_ref().map(|p| p.clone()).map_err(|e| e.to_string()),
                        &this.cache,
                        &pending,
                    ) {
                        tracing::warn!(error = %e, "Cache comparer failed");
                    }
                    crate::debugger::dump_all(
                        &this.cache,
                        |n| q.nominated_pods_for_node(n),
                        &pending,
                        &summary,
                    );
                }
            }))
        };
        // scheduler.go:542-556 `Run`: `if sched.APIDispatcher != nil {
        // sched.APIDispatcher.Run(logger) }` and `defer
        // sched.APIDispatcher.Close()` on return.
        struct CloseDispatcher(Option<Arc<crate::api_dispatcher::ApiDispatcher>>);
        impl Drop for CloseDispatcher {
            fn drop(&mut self) {
                if let Some(d) = &self.0 {
                    d.close();
                }
            }
        }
        if let Some(d) = &self.api_dispatcher {
            d.run();
        }
        let _close_dispatcher = CloseDispatcher(self.api_dispatcher.clone());

        let worker_queue = Arc::clone(&queue);
        let worker_self = Arc::clone(&self);
        tokio::spawn(async move {
            worker_self.worker(worker_queue).await;
        });

        // The informer hands `addPod`/`updatePod`/`deletePod` both the old and
        // the new object; our watches deliver only the new one, so keep the
        // last-seen copy per key to supply `oldObj`.
        let mut seen = self.seen.lock().await;

        // API mode: drive the queue from the pods/nodes reflectors instead of
        // a storage watch.
        if let DataPlane::Api(api) = &self.data {
            let (mut pod_sub, mut node_sub) = self
                .api_subs
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| (api.pods.subscribe(), api.nodes.subscribe()));
            let mut resync = tokio::time::interval(self.interval);
            resync.tick().await; // consume the immediate first tick
            loop {
                use kubernetes_rs_client::reflector::StoreEvent;
                tokio::select! {
                    ev = pod_sub.recv() => {
                        match ev {
                            Ok(StoreEvent::Added(p) | StoreEvent::Modified { new: p, .. }) => {
                                self.on_pod_event(&queue, &mut seen, p);
                            }
                            Ok(StoreEvent::Deleted(p) | StoreEvent::DeletedFinalStateUnknown { obj: Some(p), .. }) => {
                                self.on_pod_deleted(&queue, &mut seen, &p);
                            }
                            Ok(StoreEvent::DeletedFinalStateUnknown { obj: None, .. }) => {}
                            // Lagged/closed: fall back to a full resync below.
                            Err(_) => { self.resync(&queue, &mut seen).await; }
                        }
                    }
                    ev = node_sub.recv() => {
                        match ev {
                            Ok(StoreEvent::Added(n) | StoreEvent::Modified { new: n, .. }) => {
                                self.on_node_event(&queue, &mut seen, n);
                            }
                            Ok(StoreEvent::Deleted(n) | StoreEvent::DeletedFinalStateUnknown { obj: Some(n), .. }) => {
                                self.on_node_deleted(&queue, &mut seen, &n);
                            }
                            Ok(StoreEvent::DeletedFinalStateUnknown { obj: None, .. }) => {}
                            Err(_) => { self.resync(&queue, &mut seen).await; }
                        }
                    }
                    _ = resync.tick() => {
                        self.resync(&queue, &mut seen).await;
                    }
                }
            }
        }

        // Storage mode (all-in-one): watch /registry/pods and /registry/nodes
        // directly.
        let storage = match &self.data {
            DataPlane::Storage(s) => Arc::clone(s),
            DataPlane::Api(_) => unreachable!("API mode handled above"),
        };
        loop {
            self.resync(&queue, &mut seen).await;

            let pod_watch = storage.watch(&build_prefix("pods", None)).await;
            let node_watch = storage.watch(&build_prefix("nodes", None)).await;
            let (mut pod_watch, mut node_watch) = match (pod_watch, node_watch) {
                (Ok(p), Ok(n)) => (p, n),
                (Err(e), _) | (_, Err(e)) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(self.interval).await;
                    continue;
                }
            };

            // Resync interval as a safety net — shorter than other controllers
            // because scheduling latency directly impacts pod startup time
            let mut resync = tokio::time::interval(self.interval);
            resync.tick().await; // consume the immediate first tick

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = pod_watch.next() => {
                        match event {
                            Some(Ok(WatchEvent::Added(_, v) | WatchEvent::Modified(_, v))) => {
                                match serde_json::from_str::<Pod>(&v) {
                                    Ok(p) => self.on_pod_event(&queue, &mut seen, p),
                                    Err(e) => warn!("Cannot decode watched pod: {}", e),
                                }
                            }
                            Some(Ok(WatchEvent::Deleted(_, v))) => {
                                match serde_json::from_str::<Pod>(&v) {
                                    Ok(p) => self.on_pod_deleted(&queue, &mut seen, &p),
                                    Err(e) => warn!("Cannot decode deleted pod: {}", e),
                                }
                            }
                            Some(Err(e)) => {
                                warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    event = node_watch.next() => {
                        match event {
                            Some(Ok(WatchEvent::Added(_, v) | WatchEvent::Modified(_, v))) => {
                                match serde_json::from_str::<Node>(&v) {
                                    Ok(n) => self.on_node_event(&queue, &mut seen, n),
                                    Err(e) => warn!("Cannot decode watched node: {}", e),
                                }
                            }
                            Some(Ok(WatchEvent::Deleted(_, v))) => {
                                match serde_json::from_str::<Node>(&v) {
                                    Ok(n) => self.on_node_deleted(&queue, &mut seen, &n),
                                    Err(e) => warn!("Cannot decode deleted node: {}", e),
                                }
                            }
                            Some(Err(e)) => {
                                warn!("Node watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Node watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.resync(&queue, &mut seen).await;
                    }
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Event handlers (pkg/scheduler/eventhandlers.go)
    // -----------------------------------------------------------------------

    /// `addPod` / `updatePod` (eventhandlers.go:130-183): the first sighting
    /// of a key is an add, later ones are updates with the last-seen copy as
    /// `oldPod`. The pod informer lists only non-terminal pods
    /// (`newPodInformer`, scheduler.go:651-656), so a pod turning
    /// Succeeded/Failed is seen as a delete.
    fn on_pod_event(&self, queue: &PriorityQueue, seen: &mut SeenObjects, pod: Pod) {
        // Before anything is requeued on this event, so PreEnqueue sees a last
        // victim's deletion (see `async_preemption` module docs).
        self.preemption.observe_pod(&pod, false);
        if is_terminal_pod(&pod) {
            self.on_pod_deleted(queue, seen, &pod);
            return;
        }
        let key = pod_key(&pod);
        match seen.pods.insert(key, pod.clone()) {
            None => self.add_pod(queue, &pod),
            // The informer never fires UpdateFunc for an unchanged object
            // (resync period 0, options.go:336); the periodic relist here
            // must not either, or every assigned pod would emit a spurious
            // AssignedPodUpdate per tick.
            Some(old) if same_resource_version(&old, &pod) => {}
            Some(old) => self.update_pod(queue, &old, &pod),
        }
    }

    /// `deletePod` (eventhandlers.go:184-227).
    fn on_pod_deleted(&self, queue: &PriorityQueue, seen: &mut SeenObjects, pod: &Pod) {
        self.preemption.observe_pod(pod, true);
        if seen.pods.remove(&pod_key(pod)).is_none() {
            // Never seen (e.g. already terminal at first sight): nothing to
            // undo, except an assumed pod the watch never reported, which
            // would otherwise stay in the cache (ttl 0 never expires it).
            let _ = self.cache.remove_pod(pod);
            return;
        }
        if assigned_pod(pod) {
            self.delete_assigned_pod_from_cache(queue, pod);
        } else if self.responsible_for_pod(pod) {
            self.delete_pod_from_scheduling_queue(queue, pod, false);
        }
    }

    /// `addPod` (eventhandlers.go:130-148).
    fn add_pod(&self, queue: &PriorityQueue, pod: &Pod) {
        if assigned_pod(pod) {
            self.add_assigned_pod_to_cache(queue, pod);
        } else if self.responsible_for_pod(pod) {
            // `addPodToSchedulingQueue` (eventhandlers.go:244-253)
            let _timer = EventTimer::new(EVENT_UNSCHEDULED_POD_ADD);
            debug!(pod = %pod_key(pod), "Add event for unscheduled pod");
            queue.add(pod.clone());
        }
    }

    /// `updatePod` (eventhandlers.go:149-183).
    fn update_pod(&self, queue: &PriorityQueue, old_pod: &Pod, new_pod: &Pod) {
        if assigned_pod(old_pod) {
            self.update_assigned_pod_in_cache(queue, old_pod, new_pod);
        } else if assigned_pod(new_pod) {
            // This update means binding operation. We can treat it as adding
            // the pod to a cache.
            self.add_assigned_pod_to_cache(queue, new_pod);
            if self.responsible_for_pod(old_pod) {
                // Pod shouldn't be in the scheduling queue, but in unlikely
                // event that the pod has been bound by another component, it
                // should be removed from scheduling queue for correctness.
                self.delete_pod_from_scheduling_queue(queue, old_pod, true);
            }
        } else if self.responsible_for_pod(old_pod) {
            self.update_pod_in_scheduling_queue(queue, old_pod, new_pod);
        }
    }

    /// `updatePodInSchedulingQueue` (eventhandlers.go:297-340).
    fn update_pod_in_scheduling_queue(&self, queue: &PriorityQueue, old_pod: &Pod, new_pod: &Pod) {
        // Bypass update event that carries identical objects; otherwise, a
        // duplicated Pod may go through scheduling and cause unexpected
        // behavior (see #96071).
        if old_pod.metadata.resource_version == new_pod.metadata.resource_version {
            return;
        }
        // eventhandlers.go:321-328: the general label, plus one per more
        // specific event of this update.
        let _timer = EventTimer::new(EVENT_UNSCHEDULED_POD_UPDATE);
        let _timers: Vec<EventTimer> = pod_scheduling_properties_change(new_pod, old_pod)
            .into_iter()
            .filter(|evt| evt.label() != EVENT_UNSCHEDULED_POD_UPDATE.label())
            .map(EventTimer::new)
            .collect();
        self.sync_pod_with_dispatcher(new_pod);
        // An assumed pod is in its binding cycle, not in the queue: "we can't
        // update such pod in any structure directly" (:318-327).
        if self.cache.is_assumed_pod(new_pod).unwrap_or(false) {
            if new_pod.metadata.deletion_timestamp.is_some()
                && old_pod.metadata.deletion_timestamp.is_none()
            {
                self.handle_assumed_pod_deletion(queue, new_pod);
            }
            return;
        }
        debug!(pod = %pod_key(new_pod), "Update event for unscheduled pod");
        queue.update(Some(old_pod), new_pod);
        if has_nominated_node_name_changed(old_pod, new_pod) {
            // Nominated node changed in pod, so we need to treat it as if the
            // pod was deleted from the old nominated node, because the
            // scheduler treats such a pod as if it was already assigned when
            // scheduling lower or equal priority pods.
            let prio = pod_priority(old_pod);
            let pre_check = move |p: &Pod| pod_priority(p) <= prio;
            queue.move_all_to_active_or_backoff_queue(
                &EVENT_ASSIGNED_POD_DELETE,
                Some(Arc::new(old_pod.clone())),
                None,
                Some(&pre_check),
            );
        }
    }

    /// `handleAssumedPodDeletion` (eventhandlers.go:255-291): the deletion of
    /// an assumed pod starts. Its assumed resources are released at once,
    /// "PreBinding/Binding will continue, but is eventually expected to fail
    /// as the pod does not exist in the kube-apiserver anymore". A pod waiting
    /// in Permit is rejected instead (`RejectWaitingPod`): its binding cycle
    /// fails quickly and cleans itself up through `handleBindingCycleError`;
    /// otherwise it is forgotten here.
    fn handle_assumed_pod_deletion(&self, queue: &PriorityQueue, pod: &Pod) {
        // "We must operate on the pod from the scheduler's cache, not the one
        // from the event."
        let Ok(assumed) = self.cache.get_pod(pod) else {
            debug!(pod = %pod_key(pod), "Assumed pod was already forgotten");
            return;
        };
        // "This shouldn't happen, because we only accept for scheduling the
        // pods which specify a scheduler name that matches one of the
        // profiles."
        let profile = match self.profile_for(&assumed) {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, pod = %pod_key(pod), "Unable to get profile for pod");
                return;
            }
        };
        // "1. If the pod is waiting on WaitOnPermit, we reject it ...
        // 2. If the pod is no longer waiting (e.g., it's in PreBind or Bind),
        // we can't quickly reject it. We must explicitly remove it from the
        // cache here to free up its assumed resources."
        if !profile.framework.reject_waiting_pod(&assumed.metadata.uid) {
            if let Err(e) = self.cache.forget_pod(&assumed) {
                error!(error = %e, pod = %pod_key(pod), "Scheduler cache ForgetPod failed");
            }
        }
        queue.move_all_to_active_or_backoff_queue(
            &EVENT_ASSIGNED_POD_DELETE,
            Some(Arc::new(assumed)),
            None,
            None,
        );
    }

    /// `deletePodFromSchedulingQueue` (eventhandlers.go:346-377).
    fn delete_pod_from_scheduling_queue(&self, queue: &PriorityQueue, pod: &Pod, in_binding: bool) {
        let _timer = EventTimer::new(EVENT_UNSCHEDULED_POD_DELETE);
        debug!(pod = %pod_key(pod), "Delete event for unscheduled pod");
        queue.delete(pod);
        if in_binding {
            // Not really a pod removal operation, but a binding; the binding
            // process sends any necessary notifications.
            return;
        }
        if self.cache.is_assumed_pod(pod).unwrap_or(false) {
            // "Assumed pod is deleted. We should handle that differently,
            // because we can't delete such pod from any structure directly."
            self.handle_assumed_pod_deletion(queue, pod);
        } else if pod
            .status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_deref())
            .is_some_and(|n| !n.is_empty())
        {
            // When a pod that had nominated node is deleted, it can unblock
            // scheduling of other pods, because the lower or equal priority
            // pods treat such a pod as if it was assigned.
            let prio = pod_priority(pod);
            let pre_check = move |p: &Pod| pod_priority(p) <= prio;
            queue.move_all_to_active_or_backoff_queue(
                &EVENT_ASSIGNED_POD_DELETE,
                Some(Arc::new(pod.clone())),
                None,
                Some(&pre_check),
            );
        }
    }

    /// `addAssignedPodToCache` (eventhandlers.go:385-409), the queue half
    /// (the node snapshot is rebuilt from the lister every cycle).
    fn add_assigned_pod_to_cache(&self, queue: &PriorityQueue, pod: &Pod) {
        let _timer = EventTimer::new(EVENT_ASSIGNED_POD_ADD);
        debug!(pod = %pod_key(pod), "Add event for scheduled pod");
        if let Err(e) = self.cache.add_pod(pod) {
            error!(error = %e, pod = %pod_key(pod), "Scheduler cache AddPod failed");
        }
        queue.move_all_to_active_or_backoff_queue(
            &EVENT_ASSIGNED_POD_ADD,
            None,
            Some(Arc::new(pod.clone())),
            None,
        );
    }

    /// `updateAssignedPodInCache` (eventhandlers.go:412-453).
    fn update_assigned_pod_in_cache(&self, queue: &PriorityQueue, old_pod: &Pod, new_pod: &Pod) {
        let timer = EventTimer::new(EVENT_ASSIGNED_POD_UPDATE);
        self.sync_pod_with_dispatcher(new_pod);
        debug!(pod = %pod_key(old_pod), "Update event for scheduled pod");
        if let Err(e) = self.cache.update_pod(old_pod, new_pod) {
            error!(error = %e, pod = %pod_key(old_pod), "Scheduler cache UpdatePod failed");
        }
        let old: Arc<EventObject> = Arc::new(old_pod.clone());
        let new: Arc<EventObject> = Arc::new(new_pod.clone());
        let events = pod_scheduling_properties_change(new_pod, old_pod);
        // "Save the time it takes to update the pod in the cache."
        let updating = timer.start.elapsed();
        for evt in events {
            let start_moving = std::time::Instant::now();
            queue.move_all_to_active_or_backoff_queue(
                &evt,
                Some(Arc::clone(&old)),
                Some(Arc::clone(&new)),
                None,
            );
            observe_event_handling(&evt, (updating + start_moving.elapsed()).as_secs_f64());
        }
    }

    /// `deleteAssignedPodFromCache` (eventhandlers.go:455-467).
    fn delete_assigned_pod_from_cache(&self, queue: &PriorityQueue, pod: &Pod) {
        let _timer = EventTimer::new(EVENT_ASSIGNED_POD_DELETE);
        debug!(pod = %pod_key(pod), "Delete event for scheduled pod");
        if let Err(e) = self.cache.remove_pod(pod) {
            error!(error = %e, pod = %pod_key(pod), "Scheduler cache RemovePod failed");
        }
        queue.move_all_to_active_or_backoff_queue(
            &EVENT_ASSIGNED_POD_DELETE,
            Some(Arc::new(pod.clone())),
            None,
            None,
        );
    }

    /// `addNodeToCache` / `updateNodeInCache` (eventhandlers.go:53-98).
    /// `preCheckForNode` is nil with QueueingHints enabled
    /// (eventhandlers.go:727-736).
    fn on_node_event(&self, queue: &PriorityQueue, seen: &mut SeenObjects, node: Node) {
        let start = std::time::Instant::now();
        self.cache.add_node(&node);
        let name = node.metadata.name.clone();
        match seen.nodes.insert(name, node.clone()) {
            None => {
                let evt = ClusterEvent::new(EventResource::Node, ActionType::ADD);
                let _timer = EventTimer { evt, start };
                debug!(node = %node.metadata.name, "Add event for node");
                queue.move_all_to_active_or_backoff_queue(&evt, None, Some(Arc::new(node)), None);
            }
            Some(old_node) => {
                if old_node.metadata.resource_version == node.metadata.resource_version {
                    return;
                }
                debug!(node = %node.metadata.name, "Update event for node");
                let old: Arc<EventObject> = Arc::new(old_node.clone());
                let new: Arc<EventObject> = Arc::new(node.clone());
                // Only requeue unschedulable pods if the node became more schedulable.
                let events = node_scheduling_properties_change(&node, &old_node);
                // "Save the time it takes to update the node in the cache."
                let updating = start.elapsed();
                for evt in events {
                    let start_moving = std::time::Instant::now();
                    queue.move_all_to_active_or_backoff_queue(
                        &evt,
                        Some(Arc::clone(&old)),
                        Some(Arc::clone(&new)),
                        None,
                    );
                    observe_event_handling(&evt, (updating + start_moving.elapsed()).as_secs_f64());
                }
            }
        }
    }

    /// `deleteNodeFromCache` (eventhandlers.go:100-128).
    fn on_node_deleted(&self, queue: &PriorityQueue, seen: &mut SeenObjects, node: &Node) {
        if seen.nodes.remove(&node.metadata.name).is_none() {
            return;
        }
        let evt = ClusterEvent::new(EventResource::Node, ActionType::DELETE);
        let _timer = EventTimer::new(evt);
        debug!(node = %node.metadata.name, "Delete event for node");
        if let Err(e) = self.cache.remove_node(node) {
            error!(error = %e, "Scheduler cache RemoveNode failed");
        }
        queue.move_all_to_active_or_backoff_queue(&evt, Some(Arc::new(node.clone())), None, None);
    }

    /// Periodic relist (the reflector's resync, which upstream's informers
    /// also perform): replays adds/updates/deletes the watch may have missed,
    /// The queue's own ticker runs `flushUnschedulablePodsLeftover`.
    pub async fn resync(&self, queue: &PriorityQueue, seen: &mut SeenObjects) {
        match self.data.list_pods(self.storage_listers()).await {
            Ok(pods) => {
                let mut live: std::collections::HashSet<String> = std::collections::HashSet::new();
                for pod in pods {
                    if !is_terminal_pod(&pod) {
                        live.insert(pod_key(&pod));
                    }
                    self.on_pod_event(queue, seen, pod);
                }
                let gone: Vec<Pod> = seen
                    .pods
                    .iter()
                    .filter(|(k, _)| !live.contains(*k))
                    .map(|(_, p)| p.clone())
                    .collect();
                for pod in gone {
                    self.on_pod_deleted(queue, seen, &pod);
                }
            }
            Err(e) => error!("Failed to list pods for resync: {}", e),
        }
        match self.data.list_nodes(self.storage_listers()).await {
            Ok(nodes) => {
                let live: std::collections::HashSet<String> =
                    nodes.iter().map(|n| n.metadata.name.clone()).collect();
                for node in nodes {
                    self.on_node_event(queue, seen, node);
                }
                let gone: Vec<Node> = seen
                    .nodes
                    .iter()
                    .filter(|(k, _)| !live.contains(*k))
                    .map(|(_, n)| n.clone())
                    .collect();
                for node in gone {
                    self.on_node_deleted(queue, seen, &node);
                }
            }
            Err(e) => error!("Failed to list nodes for resync: {}", e),
        }
    }

    // -----------------------------------------------------------------------
    // Scheduling loop (pkg/scheduler/schedule_one.go)
    // -----------------------------------------------------------------------

    /// `Scheduler.Run` → `ScheduleOne` (schedule_one.go:65-139): pop one pod
    /// per cycle; on failure hand it to `handleSchedulingFailure`, which
    /// requeues it with the plugins that rejected it so the queue only
    /// re-evaluates it on events those plugins registered.
    async fn worker(&self, queue: Arc<PriorityQueue>) {
        while let Some(mut p_info) = queue.pop().await {
            // `start := time.Now()` (schedule_one.go:102).
            let start = std::time::Instant::now();
            let ns = p_info.pod.metadata.namespace.clone().unwrap_or_default();
            let key = format!("pods/{}/{}", ns, p_info.pod.metadata.name);
            match self.try_schedule_pod(&queue, &key).await {
                Ok(ScheduleOutcome::Done) => {
                    // `assume` (schedule_one.go:966-970) and the delete /
                    // assigned paths: a bound, gone or foreign pod is no
                    // longer nominated.
                    queue.delete_nominated_pod_if_exists(&p_info.pod);
                    queue.done(&p_info.pod.metadata.uid)
                }
                Ok(ScheduleOutcome::Assumed(mut assumed)) => {
                    // `SchedulingAlgorithmLatency.Observe` (schedule_one.go:194).
                    let m = crate::metrics::metrics();
                    m.scheduling_algorithm_latency
                        .observe(crate::metrics::since_in_seconds(start));
                    assumed.start = start;
                    // `Done` is called by the binding cycle itself
                    // (schedule_one.go:324), not here.
                    match self.weak_self.get().and_then(std::sync::Weak::upgrade) {
                        Some(this) => this.spawn_binding_cycle(&queue, p_info, *assumed),
                        None => {
                            // The scheduler is being dropped: bind inline.
                            if let Err(f) = self.binding_cycle(&assumed, Some(&queue)).await {
                                error!("Failed to bind pod {}: {}", key, f.error);
                                self.abort_assumed(&assumed).await;
                            }
                        }
                    }
                }
                Ok(ScheduleOutcome::Unschedulable(plugins, pending)) => {
                    // FitError: inject UnschedulablePlugins and PendingPlugins
                    // into the PodInfo (schedule_one.go:1064-1065).
                    p_info.unschedulable_plugins = plugins;
                    p_info.pending_plugins = pending;
                    // schedule_one.go:154 (deferred observe) and :1052
                    // (`PodUnschedulable`, the status is rejected).
                    let m = crate::metrics::metrics();
                    let secs = crate::metrics::since_in_seconds(start);
                    m.scheduling_algorithm_latency.observe(secs);
                    m.pod_unschedulable(&profile_name(&p_info.pod), secs);
                    self.handle_scheduling_failure(&queue, p_info).await;
                }
                Err(e) => {
                    debug!("Failed to schedule pod {}: {}", key, e);
                    // Not a FitError: no plugins → an error backoff.
                    p_info.unschedulable_plugins.clear();
                    // schedule_one.go:154 and :1054 (`PodScheduleError`).
                    let m = crate::metrics::metrics();
                    let secs = crate::metrics::since_in_seconds(start);
                    m.scheduling_algorithm_latency.observe(secs);
                    m.pod_schedule_error(&profile_name(&p_info.pod), secs);
                    self.handle_scheduling_failure(&queue, p_info).await;
                }
            }
        }
    }

    /// `handleSchedulingFailure` (schedule_one.go:1033-1113), the queue
    /// half: re-read the pod from the cache; a pod that is gone or got
    /// assigned meanwhile is only `Done`, otherwise it goes back through
    /// `AddUnschedulableIfNotPresent`. The FailedScheduling event and the
    /// nomination are already handled by `try_schedule_pod`.
    ///
    /// Deviation: upstream reads the informer cache, which can only miss.
    /// Our storage-mode read can fail transiently; that is not "gone", so
    /// the in-flight copy is requeued as an error (backoff) instead of being
    /// `Done`d out of every queue.
    async fn handle_scheduling_failure(&self, queue: &PriorityQueue, mut p_info: QueuedPodInfo) {
        let uid = p_info.pod.metadata.uid.clone();
        let ns = p_info.pod.metadata.namespace.clone().unwrap_or_default();
        let name = p_info.pod.metadata.name.clone();
        match self.data.cached_pod(&ns, &name).await {
            Ok(None) => {
                info!(pod = %format!("{ns}/{name}"), "Pod doesn't exist in informer cache");
                // AddUnschedulableIfNotPresent isn't called: Done explicitly.
                queue.done(&uid);
            }
            Ok(Some(cached)) if assigned_pod(&cached) => {
                info!(pod = %format!("{ns}/{name}"), node = %pod_node_name(&cached), "Pod has been assigned to node. Abort adding it back to queue.");
                queue.done(&uid);
            }
            Ok(Some(cached)) if cached.metadata.uid != uid => {
                debug!(pod = %format!("{ns}/{name}"), old_uid = %uid, new_uid = %cached.metadata.uid, "Pod was recreated while handling scheduling failure. Skip requeueing and status updates.");
                queue.done(&uid);
            }
            Ok(Some(cached)) => {
                p_info.pod = cached;
                if let Err(e) =
                    queue.add_unschedulable_if_not_present(p_info, queue.scheduling_cycle())
                {
                    error!(error = %e, "Error occurred");
                }
            }
            Err(e) => {
                warn!(pod = %format!("{ns}/{name}"), error = %e, "Transient error re-reading pod after scheduling failure; requeuing with backoff");
                // Not a fit error any more: no plugins → error backoff queue.
                p_info.unschedulable_plugins.clear();
                if let Err(e) =
                    queue.add_unschedulable_if_not_present(p_info, queue.scheduling_cycle())
                {
                    error!(error = %e, "Error occurred");
                }
            }
        }
    }

    /// `skipPodSchedule` (schedule_one.go:399-419): no cycle for a pod that is
    /// being deleted, or that was assumed after an update had re-queued it.
    async fn skip_pod_schedule(&self, pod: &Pod) -> bool {
        let ns = pod.metadata.namespace.as_deref().unwrap_or_default();
        let name = &pod.metadata.name;
        if pod.metadata.deletion_timestamp.is_some() {
            let message = format!("skip schedule deleting pod: {ns}/{name}");
            self.emit_pod_event(pod, EventType::Warning, "FailedScheduling", &message)
                .await;
            debug!(pod = %format!("{ns}/{name}"), "Skip schedule deleting pod");
            return true;
        }
        self.cache.is_assumed_pod(pod).unwrap_or_else(|e| {
            error!(error = %e, pod = %format!("{ns}/{name}"), "Failed to check whether pod is assumed");
            false
        })
    }

    /// Try to schedule a single pod by its queue key (pods/{ns}/{name}).
    /// K8s schedules one pod per cycle in scheduleOne().
    pub async fn try_schedule_pod(
        &self,
        queue: &Arc<PriorityQueue>,
        key: &str,
    ) -> kubernetes_rs_common::Result<ScheduleOutcome> {
        let parts: Vec<&str> = key.splitn(3, '/').collect();
        let (ns, name) = match parts.len() {
            3 => (parts[1], parts[2]),
            _ => return Ok(ScheduleOutcome::Done), // invalid key
        };

        let pod: Pod = match self.data.get_pod(ns, name).await {
            Ok(p) => p,
            // Gone → nothing to do; a transient read error is an error
            // outcome (backoff + retry), not a deletion.
            Err(kubernetes_rs_common::Error::NotFound(_)) => return Ok(ScheduleOutcome::Done),
            Err(e) => return Err(e),
        };

        // Check if pod needs scheduling
        let has_node = pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.as_deref())
            .is_some_and(|n| !n.is_empty());
        if has_node {
            return Ok(ScheduleOutcome::Done); // already scheduled
        }
        let is_pending = pod
            .status
            .as_ref()
            .map(|s| s.phase.is_none() || s.phase == Some(Phase::Pending))
            .unwrap_or(true);
        if !is_pending {
            return Ok(ScheduleOutcome::Done); // not pending
        }
        // `responsibleForPod` (eventhandlers.go:474-476): only pods naming one
        // of our profiles enter the queue.
        if !self.responsible_for_pod(&pod) {
            return Ok(ScheduleOutcome::Done); // wrong scheduler
        }
        // `frameworkForPod` (schedule_one.go:85-92): cannot fail after the
        // check above; upstream logs and drops the pod if it does.
        if let Err(e) = self.profile_for(&pod) {
            error!(error = %e, pod = key, "Error occurred");
            return Ok(ScheduleOutcome::Done);
        }
        if self.skip_pod_schedule(&pod).await {
            return Ok(ScheduleOutcome::Done);
        }

        // Get nodes and all pods for scheduling context
        let nodes: Vec<Node> = self.snapshot_nodes().await?;
        if nodes.is_empty() {
            // `ErrNoNodesAvailable` (scheduler.go:70): not a
            // FitError, so no plugins are recorded and the pod backs off.
            debug!(
                pod = key,
                "Unable to schedule pod; no nodes are registered to the cluster; waiting"
            );
            // `ScheduleResult{nominatingInfo: clearNominatedNode}`
            // (schedule_one.go:154-157).
            self.record_scheduling_failure(
                queue,
                &pod,
                true,
                "no nodes available to schedule pods",
                Some(NominatingInfo::override_node("")),
            )
            .await;
            return Ok(ScheduleOutcome::Unschedulable(
                Default::default(),
                Default::default(),
            ));
        }
        let priority_classes = self.load_priority_classes().await?;
        // Preemption needs these; a failure to list them must not stop
        // scheduling, so fall back to "no budgets" and log rather than bail.
        let pdbs = self.load_pod_disruption_budgets().await;
        let mut all_pods: Vec<Pod> = self.data.list_pods(self.storage_listers()).await?;
        // Stamp resolved priority onto every in-memory pod from its
        // priorityClassName. Controller-created pods (ReplicaSet, etc.) never
        // get spec.priority set — controllers write straight to storage,
        // bypassing api-server priority admission — so without this the
        // preemption victim selection and the nominated-pod space reservation
        // (both read spec.priority directly) treat every such pod as priority 0
        // and pick the wrong victims. Resolving here, in-memory, is what
        // admission would have done. NOT persisted: the api-server rejects spec
        // mutations on update.
        self.stamp_priorities(&mut all_pods, &priority_classes);
        // Overlay in-memory preemption nominations so the space reservation in
        // select_node sees a just-nominated preemptor before its /status write
        // propagates back through the informer (prevents the live-lock).
        self.apply_assumed_pods(&pod, &mut all_pods);
        self.apply_nominations(queue, &mut all_pods);

        // Same in-memory priority resolution for the candidate being scheduled.
        let mut pod = pod;
        if pod.spec.as_ref().and_then(|s| s.priority).is_none() {
            let resolved = self.get_pod_priority_sync(&pod, &priority_classes);
            if resolved != 0 {
                if let Some(ref mut spec) = pod.spec {
                    spec.priority = Some(resolved);
                }
            }
        }

        // Try to schedule
        // The cycle's state outlives a failed cycle: PostFilter's dry run
        // clones it per node.
        let mut cycle_state = new_cycle_state();
        let mut diagnosis = Diagnosis::default();
        let selected = self
            .select_node_in_state(
                &mut cycle_state,
                &pod,
                &nodes,
                &all_pods,
                &priority_classes,
                &mut diagnosis,
                Some(queue.scheduling_cycle()),
            )
            .await;
        if let Some(node) = selected {
            let async_binding = self.weak_self.get().is_some_and(|w| w.strong_count() > 0);
            let assumed = match self
                .assume_and_reserve(queue, pod, &node.metadata.name, cycle_state, async_binding)
                .await?
            {
                ReserveOutcome::Assumed(a) => *a,
                ReserveOutcome::Rejected(diag) => {
                    return Ok(ScheduleOutcome::Unschedulable(
                        diag.unschedulable_plugins,
                        diag.pending_plugins,
                    ));
                }
            };
            if async_binding {
                // The worker runs `bindingCycle` as a task and frees itself
                // for the next pod (schedule_one.go:123).
                return Ok(ScheduleOutcome::Assumed(Box::new(assumed)));
            }
            // Driven directly (no running scheduler): bind inline.
            if let Err(f) = self.binding_cycle(&assumed, None).await {
                error!("Failed to bind pod {}/{} to node: {}", ns, name, f.error);
                self.abort_assumed(&assumed).await;
                self.record_binding_failure(queue, &assumed, &f).await;
                // Return the error so the work queue retries with backoff
                // (handleBindingCycleError re-queues the pod upstream).
                return Err(f.error);
            }
        } else if let Some(msg) = diagnosis.scheduling_error.clone() {
            // `schedulePod` returned a non-FitError error: `ScheduleOne`
            // (schedule_one.go:161-164) logs "Error selecting node for pod"
            // and skips PostFilter/preemption; `handleSchedulingFailure`
            // records the error with reason SchedulerError (:1045-1068) and
            // requeues with backoff (no UnschedulablePlugins).
            error!("Error selecting node for pod {}/{}: {}", ns, name, msg);
            // `clearNominatedNode` (schedule_one.go:160-163).
            self.record_scheduling_failure(
                queue,
                &pod,
                false,
                &msg,
                Some(NominatingInfo::override_node("")),
            )
            .await;
            return Err(kubernetes_rs_common::Error::Internal(msg));
        } else {
            let (outcome, post_filter_msg) = self
                .post_filter_with_state(
                    Some(&cycle_state),
                    &pod,
                    &nodes,
                    &all_pods,
                    &priority_classes,
                    &pdbs,
                    &diagnosis,
                )
                .await;
            // `fitError.Diagnosis.PostFilterMsg = msg` (schedule_one.go:178-180).
            diagnosis.post_filter_msg = post_filter_msg;
            let msg = fit_error_message(nodes.len(), &diagnosis);
            // The result's `NominatingInfo`: nil keeps the nomination.
            let nominating_info = match &outcome {
                PostFilterOutcome::Preempt(node_name, victims) => {
                    info!(
                        "Preempting {} pod(s) on node {} for higher-priority pod {}/{}",
                        victims.len(),
                        node_name,
                        ns,
                        name
                    );
                    // `if ev.enableAsyncPreemption { prepareCandidateAsync .. }
                    // else { prepareCandidate .. }` (preemption.go:330-338).
                    // Async needs this scheduler as an `Arc` to hand to the
                    // task, which only `run` provides.
                    let async_self = async_preemption_enabled()
                        .then(|| self.weak_self.get().and_then(std::sync::Weak::upgrade))
                        .flatten();
                    if let Some(this) = async_self {
                        this.prepare_candidate_async(queue, &pod, node_name, victims);
                        Some(NominatingInfo::override_node(node_name))
                    } else if let Err(e) = self
                        .prepare_candidate(Some(queue), &pod, node_name, victims)
                        .await
                    {
                        // `prepareCandidate` (preemption.go:464-500): a failed
                        // eviction is an Error from PostFilter and nothing is
                        // nominated.
                        error!("Error preempting for pod {}/{}: {}", ns, name, e);
                        // An Error from `Preempt` replaces the message.
                        diagnosis.post_filter_msg = format!("preemption: {e}");
                        let msg = fit_error_message(nodes.len(), &diagnosis);
                        self.record_scheduling_failure(queue, &pod, true, &msg, None)
                            .await;
                        return Err(e);
                    } else {
                        Some(NominatingInfo::override_node(node_name))
                    }
                }
                PostFilterOutcome::Nominate(node_name) => {
                    Some(NominatingInfo::override_node(node_name))
                }
                // A PostFilter that found nothing to preempt clears the
                // nomination (`NewPostFilterResultWithNominatedNode("")`).
                PostFilterOutcome::ClearNomination => Some(NominatingInfo::override_node("")),
                // A pod that must wait or is ineligible keeps it.
                PostFilterOutcome::Wait => None,
            };
            self.record_scheduling_failure(queue, &pod, true, &msg, nominating_info)
                .await;
            // The pod stays unschedulable this cycle (PostFilter only
            // nominates); the victims' Pod/Delete events requeue it.
            return Ok(ScheduleOutcome::Unschedulable(
                diagnosis.unschedulable_plugins,
                diagnosis.pending_plugins,
            ));
        }

        Ok(ScheduleOutcome::Done)
    }

    /// Run one scheduling cycle — schedules all pending pods.
    ///
    /// Public for testing. The production bin path uses `run()` →
    /// `worker()` (watch + work-queue driven), not this direct method.
    pub async fn schedule_pending_pods(&self) -> kubernetes_rs_common::Result<()> {
        debug!("Looking for pending pods to schedule");

        // Get all pods
        let all_pods: Vec<Pod> = self.data.list_pods(self.storage_listers()).await?;

        // Filter pending pods without a node assignment that are assigned to this scheduler
        let pending_pods: Vec<Pod> = all_pods
            .iter()
            .filter(|p| {
                // Check if pod is pending and unscheduled
                // A pod is considered pending if:
                // 1. It has no node assignment, AND
                // 2. Either it has no status, OR phase is None, OR phase is Pending
                // A pod is unscheduled if node_name is None OR empty string.
                // Some K8s clients send "nodeName": "" in pod templates,
                // which deserializes to Some("") instead of None.
                let has_node = p
                    .spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_deref())
                    .is_some_and(|n| !n.is_empty());
                let is_pending = !has_node
                    && p.status
                        .as_ref()
                        .map(|s| s.phase.is_none() || s.phase == Some(Phase::Pending))
                        .unwrap_or(true);

                if !is_pending {
                    return false;
                }

                // `responsibleForPod` (eventhandlers.go:474-476): the pod's
                // schedulerName (default "default-scheduler") names a profile.
                self.responsible_for_pod(p)
            })
            .cloned()
            .collect();

        if pending_pods.is_empty() {
            debug!("No pending pods to schedule");
            return Ok(());
        }

        debug!("Found {} pending pods to schedule", pending_pods.len());

        // Get all nodes
        let nodes: Vec<Node> = self.snapshot_nodes().await?;

        if nodes.is_empty() {
            warn!("No nodes available for scheduling");
            return Ok(());
        }

        // Load all PriorityClasses for pod priority resolution
        let priority_classes = self.load_priority_classes().await?;
        // Preemption needs these; a failure to list them must not stop
        // scheduling, so fall back to "no budgets" and log rather than bail.
        let pdbs = self.load_pod_disruption_budgets().await;

        // Sort pending pods by priority (descending) — K8s scheduling queue
        // processes higher-priority pods first. Without this, lower-priority
        // replacement pods (from RS controller) can be scheduled before the
        // preemptor, consuming the resources that preemption freed and causing
        // a live-lock: preempt → replacement scheduled → preempt again → ...
        let mut pending_pods = pending_pods;
        pending_pods.sort_by(|a, b| {
            let a_pri = self.get_pod_priority_sync(a, &priority_classes);
            let b_pri = self.get_pod_priority_sync(b, &priority_classes);
            b_pri.cmp(&a_pri) // Descending: highest priority first
        });

        // Re-read all_pods before each scheduling decision. K8s re-evaluates
        // cluster state per-pod. Using stale pod data causes preemption to
        // fail for the second pod because evicted victims are still counted.
        let mut all_pods = all_pods;

        // Schedule each pod with a timeout to prevent one slow pod from
        // blocking all others. K8s processes pods concurrently in the
        // scheduling queue; we process sequentially but with a per-pod timeout.
        for mut pod in pending_pods {
            // Resolve priority in-memory if not explicitly set. Not persisted:
            // the api-server rejects spec mutations on update, and on-the-fly
            // resolution via get_pod_priority_sync (spec.priority, else the live
            // PriorityClass map) is sufficient for every consumer. See the same
            // note in try_schedule_pod.
            if pod.spec.as_ref().and_then(|s| s.priority).is_none() {
                let resolved = self.get_pod_priority_sync(&pod, &priority_classes);
                if resolved != 0 {
                    if let Some(ref mut spec) = pod.spec {
                        spec.priority = Some(resolved);
                    }
                }
            }
            // 5-second timeout per pod — if scheduling takes longer (e.g.,
            // complex preemption calculation), skip and retry next cycle.
            let schedule_result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let (selected, diag) = self
                    .select_node_diag(&pod, &nodes, &all_pods, &priority_classes)
                    .await;
                if let Some(node) = selected {
                    if let Err(e) = self
                        .bind_pod_to_node(pod.clone(), &node.metadata.name)
                        .await
                    {
                        error!("Failed to bind pod to node: {}", e);
                    }
                    return (true, diag);
                }
                (false, diag)
            })
            .await;

            let diagnosis: Diagnosis = match schedule_result {
                Ok((true, _)) => {
                    // Pod bound — re-read all_pods so next pod sees updated state
                    all_pods = self
                        .data
                        .list_pods(self.storage_listers())
                        .await
                        .unwrap_or_default();
                    continue;
                }
                Ok((false, d)) => d, // No node found, try preemption below
                Err(_) => {
                    warn!(
                        "Scheduling timed out for pod {}/{}, will retry",
                        pod.metadata.namespace.as_deref().unwrap_or(""),
                        pod.metadata.name
                    );
                    continue;
                }
            };

            {
                // No suitable node found, try preemption if pod has priority
                if let Some(preemption_result) = self
                    .try_preempt(
                        &pod,
                        &nodes,
                        &all_pods,
                        &priority_classes,
                        &pdbs,
                        &diagnosis,
                    )
                    .await
                {
                    let (node_name, pods_to_evict) = preemption_result;
                    info!(
                        "Preempting {} pods on node {} for high-priority pod {}",
                        pods_to_evict.len(),
                        node_name,
                        pod.metadata.name
                    );

                    // Evict lower-priority pods
                    if let Err(e) = self
                        .prepare_candidate(None, &pod, &node_name, &pods_to_evict)
                        .await
                    {
                        error!(
                            "Failed to preempt for pod {}/{}: {}",
                            pod.metadata.namespace.as_deref().unwrap_or("default"),
                            pod.metadata.name,
                            e
                        );
                    }

                    // After evicting victims, try to bind the preemptor immediately.
                    // K8s sets nominatedNodeName and waits for the next cycle, but in
                    // our architecture the RS controller may create replacement pods
                    // that steal the freed resources before the next scheduling cycle.
                    // To avoid this race, re-read cluster state and attempt binding now.
                    all_pods = self
                        .data
                        .list_pods(self.storage_listers())
                        .await
                        .unwrap_or_default();
                    let fresh_nodes: Vec<Node> = self.snapshot_nodes().await.unwrap_or_default();

                    // Re-read the pod for fresh state
                    let pod_ns = pod.metadata.namespace.as_deref().unwrap_or("default");
                    let pod_key =
                        kubernetes_rs_storage::build_key("pods", Some(pod_ns), &pod.metadata.name);
                    let fresh_pod = self.data.get_pod(pod_ns, &pod.metadata.name).await.ok();

                    if let Some(fresh_pod) = fresh_pod {
                        // Try to schedule directly to the nominated node first
                        if let Some(target_node) =
                            fresh_nodes.iter().find(|n| n.metadata.name == node_name)
                        {
                            let resource_score = self.calculate_resource_score_with_overhead(
                                target_node,
                                &fresh_pod,
                                &all_pods,
                            );
                            if resource_score > 0 {
                                // Resources are free — bind immediately
                                if let Err(e) = self.bind_pod_to_node(fresh_pod, &node_name).await {
                                    error!("Failed to bind preemptor to nominated node: {}", e);
                                    // Fall back to setting nominatedNodeName
                                    self.write_nominated_node_name(&pod, &pod_key, &node_name)
                                        .await;
                                } else {
                                    info!(
                                        "Immediately bound preemptor pod {} to node {}",
                                        pod.metadata.name, node_name
                                    );
                                }
                            } else {
                                // Resources not yet free (victims still running) — set nominatedNodeName
                                self.write_nominated_node_name(&pod, &pod_key, &node_name)
                                    .await;
                                info!(
                                    "Set nominatedNodeName={} on preempting pod {} (resources not yet free)",
                                    node_name, pod.metadata.name
                                );
                            }
                        } else {
                            // Node not found — set nominatedNodeName anyway
                            self.write_nominated_node_name(&pod, &pod_key, &node_name)
                                .await;
                        }
                    }

                    // Re-read all_pods after potential binding so next pod sees updated state
                    all_pods = self
                        .data
                        .list_pods(self.storage_listers())
                        .await
                        .unwrap_or_default();
                } else {
                    warn!(
                        "No suitable node found for pod {} (even with preemption)",
                        pod.metadata.name
                    );
                    // Set pod condition to Unschedulable so tests can observe it
                    let pod_ns = pod.metadata.namespace.as_deref().unwrap_or("default");
                    let sched_message = if diagnosis.is_empty() {
                        format!(
                            "0/{} nodes are available: no node matched the scheduling constraints",
                            nodes.len()
                        )
                    } else {
                        fit_error_message(nodes.len(), &diagnosis)
                    };
                    let pod_key =
                        kubernetes_rs_storage::build_key("pods", Some(pod_ns), &pod.metadata.name);
                    let condition = kubernetes_rs_common::resources::PodCondition {
                        condition_type: "PodScheduled".to_string(),
                        status: "False".to_string(),
                        reason: Some("Unschedulable".to_string()),
                        message: Some(sched_message.clone()),
                        last_probe_time: None,
                        last_transition_time: Some(chrono::Utc::now()),
                        // `CalculatePodConditionObservedGeneration`
                        // (pkg/api/v1/pod/util.go:533-546):
                        // PodObservedGenerationTracking is GA and locked on.
                        observed_generation: pod.metadata.generation,
                    };
                    match self.patch_through_api_cache(&pod, Some(condition.clone()), None) {
                        Some(queued) => log_status_patch_error(&pod, queued),
                        None => {
                            self.update_pod_status_with_retry(&pod_key, |p| {
                                if let Some(ref mut status) = p.status {
                                    let conditions = status.conditions.get_or_insert_with(Vec::new);
                                    conditions.retain(|c| c.condition_type != "PodScheduled");
                                    conditions.push(condition.clone());
                                }
                            })
                            .await;
                        }
                    }

                    // Emit FailedScheduling via the unified recorder — its
                    // correlator dedups + bumps `count` across scheduling cycles
                    // for a stuck pod (instead of flooding one event per cycle),
                    // matching upstream's `recorder.Eventf(pod, Warning,
                    // "FailedScheduling", …)`.
                    self.emit_pod_event(
                        &pod,
                        EventType::Warning,
                        "FailedScheduling",
                        &sched_message,
                    )
                    .await;
                }
            }
        }

        Ok(())
    }

    /// `select_node` plus the scheduling `Diagnosis` (upstream
    /// `framework.Diagnosis`) used to build the `FailedScheduling` message.
    async fn select_node_diag(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
    ) -> (Option<Node>, Diagnosis) {
        let (picked, _vols, diag) = self
            .select_node_diag_volumes(pod, nodes, all_pods, priority_classes, None)
            .await;
        (picked, diag)
    }

    /// `select_node_diag` that also returns the scheduling cycle's
    /// [`CycleState`], which Reserve/PreBind/Unreserve consume.
    async fn select_node_diag_volumes(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        cycle_count: Option<i64>,
    ) -> (Option<Node>, Option<CycleState>, Diagnosis) {
        let mut diag = Diagnosis::default();
        let picked = self
            .select_node_cycle(
                pod,
                nodes,
                all_pods,
                priority_classes,
                &mut diag,
                cycle_count,
            )
            .await;
        match picked {
            Some((node, state)) => (Some(node), Some(state), diag),
            None => (None, None, diag),
        }
    }

    /// `RunReservePluginsReserve` -> `RunPreBindPreFlights` ->
    /// `RunPreBindPlugins` -> Bind, in `schedulingCycle`/`bindingCycle` order
    /// (schedule_one.go:211 Reserve, :282 PreBindPreFlights, :327
    /// RunPreBindPlugins, :332 bind). Any failure runs
    /// `RunReservePluginsUnreserve` (:213 and `handleBindingCycleError` :368).
    ///
    /// Deviation: upstream runs the binding cycle in a goroutine
    /// (schedule_one.go:123); here it runs inline in the work-queue worker, so
    /// a pod waiting on its PV controller occupies a worker for up to
    /// BindTimeoutSeconds. Permit is not run (no Permit plugin objects yet).
    async fn assume_and_reserve(
        &self,
        queue: &PriorityQueue,
        pod: Pod,
        node_name: &str,
        cycle_state: CycleState,
        strict_assume: bool,
    ) -> kubernetes_rs_common::Result<ReserveOutcome> {
        let profile = self
            .profile_for(&pod)
            .map_err(kubernetes_rs_common::Error::Internal)?;
        let fw = &profile.framework;
        let handle = CycleHandle {
            data: &self.data,
            binder: &self.volume_binder,
            claims: &self.claim_tracker,
            slices: &self.resource_slice_cache,
            bind_timeout: profile.volume_bind_timeout,
            bind_poll: self.volume_bind_poll,
            volumes: self.storage_volumes.get().map(|v| v.as_ref()),
            listers: self.storage_listers(),
            recorder: self.recorder.as_ref(),
            api_cache: self.api_cache(),
        };

        // `assume` (schedule_one.go:955-975): record the pod on the node
        // before Reserve, so the next cycle already counts it. An error is
        // upstream's scheduling failure ("most probably a BUG in retrying
        // logic"; the pod is requeued). Deviation: a direct (inline) cycle
        // only logs it, because it never leaves a pod assumed.
        let assumed = Self::with_node(&pod, node_name);
        let assumed_ok = match self.cache.assume_pod(&assumed) {
            Ok(()) => true,
            Err(e) => {
                error!(error = %e, "Scheduler cache AssumePod failed");
                if strict_assume {
                    return Err(kubernetes_rs_common::Error::Internal(e));
                }
                false
            }
        };
        // "if "assumed" is a nominated pod, we should remove it from
        // internal cache" (:969-972).
        queue.delete_nominated_pod_if_exists(&pod);

        // Reserve (schedule_one.go:211); Unreserve and ForgetPod on a failure
        // (:213-216).
        let status = fw
            .run_reserve_plugins_reserve(&cycle_state, &pod, node_name, &handle)
            .await;
        if !status.is_success() {
            fw.run_reserve_plugins_unreserve(&cycle_state, &pod, node_name, &handle)
                .await;
            if assumed_ok {
                if let Err(e) = self.cache.forget_pod(&assumed) {
                    error!(error = %e, "Scheduler cache ForgetPod failed");
                }
            }
            // `handleSchedulingFailure` with `clearNominatedNode`
            // (schedule_one.go:213-231).
            let message = if status.is_rejected() {
                rejected_on_node_message(node_name, &status)
            } else {
                status.message()
            };
            self.record_scheduling_failure(
                queue,
                &pod,
                status.is_rejected(),
                &message,
                Some(NominatingInfo::override_node("")),
            )
            .await;
            return Err(kubernetes_rs_common::Error::Internal(status.message()));
        }

        // Run "permit" plugins (schedule_one.go:234-256). A Wait is not a
        // failure: the binding cycle blocks in WaitOnPermit. Anything else
        // that is not Success unreserves and forgets the pod; a rejection
        // becomes a FitError naming the plugin, any other status an error.
        let permit = fw
            .run_permit_plugins(&cycle_state, &pod, node_name, &handle)
            .await;
        if !permit.is_wait() && !permit.is_success() {
            fw.run_reserve_plugins_unreserve(&cycle_state, &pod, node_name, &handle)
                .await;
            if assumed_ok {
                if let Err(e) = self.cache.forget_pod(&assumed) {
                    error!(error = %e, "Scheduler cache ForgetPod failed");
                }
            }
            let message = if permit.is_rejected() {
                rejected_on_node_message(node_name, &permit)
            } else {
                permit.message()
            };
            self.record_scheduling_failure(
                queue,
                &pod,
                permit.is_rejected(),
                &message,
                Some(NominatingInfo::override_node("")),
            )
            .await;
            if permit.is_rejected() {
                let mut diag = Diagnosis::default();
                diag.set_node_code(node_name, permit.code());
                diag.add_plugin_status(&permit);
                return Ok(ReserveOutcome::Rejected(Box::new(diag)));
            }
            return Err(kubernetes_rs_common::Error::Internal(permit.message()));
        }
        Ok(ReserveOutcome::Assumed(Box::new(AssumedPod {
            pod,
            node_name: node_name.to_string(),
            cycle_state,
            start: std::time::Instant::now(),
        })))
    }

    fn with_node(pod: &Pod, node_name: &str) -> Pod {
        let mut p = pod.clone();
        if let Some(spec) = p.spec.as_mut() {
            spec.node_name = Some(node_name.to_string());
        }
        p
    }

    /// `bindingCycle` (schedule_one.go:269-343) from PreBindPreFlights on:
    /// WaitOnPermit, PreBind, then `bind` (`RunBindPlugins` +
    /// `finishBinding`), then PostBind. The caller unreserves and forgets on
    /// `Err` (`handleBindingCycleError`).
    ///
    /// `done` is the scheduling queue to call `Done` on once the pod is past
    /// Permit (:316-324: "Any failures after this point cannot lead to the Pod
    /// being considered unschedulable"); `None` for a cycle the caller marks
    /// done itself.
    async fn binding_cycle(
        &self,
        a: &AssumedPod,
        done: Option<&PriorityQueue>,
    ) -> Result<(), BindingFailure> {
        let (pod, node_name) = (&a.pod, a.node_name.as_str());
        let mut cycle_state = a.cycle_state.clone();
        let profile = self.profile_for(pod).map_err(BindingFailure::error)?;
        let fw = &profile.framework;
        let handle = CycleHandle {
            data: &self.data,
            binder: &self.volume_binder,
            claims: &self.claim_tracker,
            slices: &self.resource_slice_cache,
            bind_timeout: profile.volume_bind_timeout,
            bind_poll: self.volume_bind_poll,
            volumes: self.storage_volumes.get().map(|v| v.as_ref()),
            listers: self.storage_listers(),
            recorder: self.recorder.as_ref(),
            api_cache: self.api_cache(),
        };

        // PreBindPreFlights (:282) and PreBind (:327).
        // The PreFlights, and the nomination they trigger, run only under
        // `NominatedNodeNameForExpectation` (bindingCycle, schedule_one.go:281-299).
        if gate_enabled("NominatedNodeNameForExpectation") {
            let status = fw.run_pre_bind_pre_flights(&mut cycle_state, pod, node_name);
            // "Unschedulable status is not supported in PreBindPreFlight and
            // hence we regard it as an error."
            if status.code() == crate::fwk::Code::Error || status.is_rejected() {
                return Err(BindingFailure::error(status.message()));
            }
            // "Add NominatedNodeName to tell the external components (e.g.,
            // the cluster autoscaler) that the pod is about to be bound to the
            // node. We only do this when any of WaitOnPermit or PreBind will
            // work".
            if status.is_success() || fw.will_wait_on_permit(pod) {
                self.nominate_for_expectation(pod, node_name).await;
            }
        }

        // "Run "permit" plugins": WaitOnPermit (:302-315). A rejection is a
        // FitError naming the rejecting plugin; any other failure is returned
        // as is.
        let status = fw.wait_on_permit(pod).await;
        if !status.is_success() {
            let rejected = status.is_rejected();
            return Err(BindingFailure {
                error: kubernetes_rs_common::Error::Internal(status.message()),
                rejected,
                unschedulable_plugins: if rejected {
                    std::iter::once(status.plugin().to_string()).collect()
                } else {
                    Default::default()
                },
            });
        }

        // "We can call Done() here because we can free the cluster events
        // stored in the scheduling queue sooner" (:316-324).
        if let Some(queue) = done {
            queue.done(&pod.metadata.uid);
        }

        let status = fw
            .run_pre_bind_plugins(&cycle_state, pod, node_name, &handle)
            .await;
        if !status.is_success() {
            return Err(BindingFailure {
                error: kubernetes_rs_common::Error::Internal(status.message()),
                rejected: status.is_rejected(),
                unschedulable_plugins: Default::default(),
            });
        }

        // `bind` (schedule_one.go:978-990): `RunBindPlugins`, then
        // `finishBinding`. Anything but Success is a binding failure
        // (:332 `!status.IsSuccess()`), a Skip from every plugin included.
        // `bind` (schedule_one.go:978-990): "bound, err :=
        // sched.extendersBinding(...); if bound { return AsStatus(err) }".
        let status = match self.extenders_binding(pod, node_name).await {
            Some(Ok(())) => crate::fwk::Status::success(),
            Some(Err(e)) => crate::fwk::Status::from_error(e.to_string()),
            None => {
                fw.run_bind_plugins(&cycle_state, pod, node_name, &handle)
                    .await
            }
        };
        // `finishBinding` (schedule_one.go:1011) runs whatever the status;
        // it is a no-op once the pod was forgotten.
        if let Err(e) = self.cache.finish_binding(&Self::with_node(pod, node_name)) {
            error!(error = %e, "Scheduler cache FinishBinding failed");
        }
        if !status.is_success() {
            let msg = if status.is_skip() {
                "no Bind plugin bound the pod".to_string()
            } else {
                status.message()
            };
            return Err(BindingFailure {
                error: kubernetes_rs_common::Error::Internal(msg),
                rejected: status.is_rejected(),
                unschedulable_plugins: Default::default(),
            });
        }
        self.finish_binding(pod, node_name).await;
        // "Run "postbind" plugins" (:344).
        fw.run_post_bind_plugins(&cycle_state, pod, node_name, &handle)
            .await;
        Ok(())
    }

    /// The cleanup of `handleBindingCycleError` (schedule_one.go:349-368)
    /// before the failure handler: Unreserve, ForgetPod. Returns whether the
    /// pod was forgotten (so its resources were released).
    async fn abort_assumed(&self, a: &AssumedPod) -> bool {
        if let Ok(profile) = self.profile_for(&a.pod) {
            let handle = CycleHandle {
                data: &self.data,
                binder: &self.volume_binder,
                claims: &self.claim_tracker,
                slices: &self.resource_slice_cache,
                bind_timeout: profile.volume_bind_timeout,
                bind_poll: self.volume_bind_poll,
                volumes: self.storage_volumes.get().map(|v| v.as_ref()),
                listers: self.storage_listers(),
                recorder: self.recorder.as_ref(),
                api_cache: self.api_cache(),
            };
            profile
                .framework
                .run_reserve_plugins_unreserve(&a.cycle_state, &a.pod, &a.node_name, &handle)
                .await;
        }
        match self
            .cache
            .forget_pod(&Self::with_node(&a.pod, &a.node_name))
        {
            Ok(()) => true,
            Err(e) => {
                error!(error = %e, "scheduler cache ForgetPod failed");
                false
            }
        }
    }

    /// `go func() { bindingCycle ... handleBindingCycleError }()`
    /// (schedule_one.go:123-134). Reuses `weak_self` like the async
    /// preemption (`prepare_candidate_async`).
    pub fn spawn_binding_cycle(
        self: &Arc<Self>,
        queue: &Arc<PriorityQueue>,
        p_info: QueuedPodInfo,
        assumed: AssumedPod,
    ) {
        let this = Arc::clone(self);
        let queue = Arc::clone(queue);
        let guard = self.bindings.start();
        tokio::spawn(async move {
            let _guard = guard;
            // `Goroutines{binding}` Inc/Dec around the binding goroutine
            // (schedule_one.go:127-128).
            let _running = crate::metrics::RunningGoroutine::start(crate::metrics::BINDING);
            this.run_binding_task(&queue, p_info, assumed).await;
        });
    }

    async fn run_binding_task(
        &self,
        queue: &Arc<PriorityQueue>,
        p_info: QueuedPodInfo,
        assumed: AssumedPod,
    ) {
        // `Done` is called by the cycle itself once WaitOnPermit is past
        // (bindingCycle, schedule_one.go:316-324).
        let Err(failure) = self.binding_cycle(&assumed, Some(queue)).await else {
            // After a successful bind (schedule_one.go:338-342).
            let m = crate::metrics::metrics();
            m.pod_scheduled(
                &profile_name(&assumed.pod),
                crate::metrics::since_in_seconds(assumed.start),
            );
            m.pod_scheduling_attempts.observe(p_info.attempts as f64);
            if let Some(t) = p_info.initial_attempt_timestamp {
                m.pod_scheduling_sli_duration
                    .with_label_values(&[&attempts_label(p_info.attempts)])
                    .observe(t.elapsed().map(|d| d.as_secs_f64()).unwrap_or(0.0));
            }
            return;
        };
        self.handle_binding_cycle_error(queue, p_info, &assumed, failure)
            .await;
    }

    /// `handleBindingCycleError` (schedule_one.go:349-382).
    async fn handle_binding_cycle_error(
        &self,
        queue: &Arc<PriorityQueue>,
        mut p_info: QueuedPodInfo,
        assumed: &AssumedPod,
        failure: BindingFailure,
    ) {
        error!(
            "Failed to bind pod {} to node {}: {}",
            pod_key(&assumed.pod),
            assumed.node_name,
            failure.error
        );
        // `handleSchedulingFailure` (schedule_one.go:1050-1055): a rejected
        // status is `Unschedulable`, anything else a scheduler error.
        let secs = crate::metrics::since_in_seconds(assumed.start);
        let m = crate::metrics::metrics();
        if failure.rejected {
            m.pod_unschedulable(&profile_name(&assumed.pod), secs);
        } else {
            m.pod_schedule_error(&profile_name(&assumed.pod), secs);
        }
        let forgotten = self.abort_assumed(assumed).await;
        let assumed_pod = Self::with_node(&assumed.pod, &assumed.node_name);
        let uid = assumed.pod.metadata.uid.clone();
        // "Forget"ing an assumed Pod in the binding cycle "should be treated
        // as a PodDelete event, as the assumed Pod had occupied a certain
        // amount of resources in scheduler cache. Avoid moving the assumed
        // Pod itself as it's always Unschedulable. It's intentional to
        // "defer" this operation; otherwise MoveAllToActiveOrBackoffQueue()
        // would add this event to in-flight events and thus move the assumed
        // pod to backoffQ anyways".
        let mv = |pre_check: Option<&dyn Fn(&Pod) -> bool>| {
            queue.move_all_to_active_or_backoff_queue(
                &EVENT_ASSIGNED_POD_DELETE,
                Some(Arc::new(assumed_pod.clone())),
                None,
                pre_check,
            );
        };
        let not_self = move |p: &Pod| p.metadata.uid != uid;
        if forgotten && !failure.rejected {
            mv(None);
        }
        // `FailureHandler` (`handleSchedulingFailure`): only a WaitOnPermit
        // rejection is a FitError, which records its plugin; otherwise no
        // plugins are recorded and the pod backs off.
        self.record_binding_failure(queue, assumed, &failure).await;
        p_info.unschedulable_plugins = failure.unschedulable_plugins;
        self.handle_scheduling_failure(queue, p_info).await;
        if forgotten && failure.rejected {
            mv(Some(&not_self));
        }
    }

    /// `FailureHandler(.., status, clearNominatedNode, ..)` at the end of
    /// `handleBindingCycleError` (schedule_one.go:387).
    async fn record_binding_failure(
        &self,
        queue: &PriorityQueue,
        assumed: &AssumedPod,
        failure: &BindingFailure,
    ) {
        let mut message = match &failure.error {
            kubernetes_rs_common::Error::Internal(m) => m.clone(),
            e => e.to_string(),
        };
        // Only a WaitOnPermit rejection names plugins, and is a `FitError`.
        if !failure.unschedulable_plugins.is_empty() {
            let mut diagnosis = Diagnosis::default();
            diagnosis.add_node_reasons([message]);
            message = fit_error_message(1, &diagnosis);
        }
        self.record_scheduling_failure(
            queue,
            &assumed.pod,
            failure.rejected,
            &message,
            Some(NominatingInfo::override_node("")),
        )
        .await;
    }

    pub async fn select_node_inner(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        diag: &mut Diagnosis,
    ) -> Option<(Node, CycleState)> {
        self.select_node_cycle(pod, nodes, all_pods, priority_classes, diag, None)
            .await
    }

    /// `schedulePod` for one scheduling cycle. `cycle_count` is the queue's
    /// `SchedulingCycle()` (`sched.CurrentCycle()`); it drives the
    /// opportunistic batch (`OpportunisticBatching`, schedule_one.go:450-470,
    /// :512-516), which is skipped without one.
    pub async fn select_node_cycle(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        diag: &mut Diagnosis,
        cycle_count: Option<i64>,
    ) -> Option<(Node, CycleState)> {
        let mut cycle_state = new_cycle_state();
        let node = self
            .select_node_in_state(
                &mut cycle_state,
                pod,
                nodes,
                all_pods,
                priority_classes,
                diag,
                cycle_count,
            )
            .await?;
        Some((node, cycle_state))
    }

    /// [`Scheduler::select_node_cycle`] over a caller-owned [`CycleState`],
    /// which keeps the PreFilter results whether or not a node was found.
    #[allow(clippy::too_many_arguments)]
    pub async fn select_node_in_state(
        &self,
        cycle_state: &mut CycleState,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        _priority_classes: &HashMap<String, PriorityClass>,
        diag: &mut Diagnosis,
        cycle_count: Option<i64>,
    ) -> Option<Node> {
        // Advanced scheduling algorithm:
        // 1. Filter out unschedulable nodes
        // 2. Check taints and tolerations
        // 3. Check node selectors
        // 4. Check DRA device availability
        // 5. Check node affinity
        // 6. Calculate resource scores
        // 7. Select node with highest score

        // The pod's own framework (`frameworkForPod`): which plugins run at
        // each extension point for this profile (`NewFramework`, #3401).
        let fallback_profile;
        let profile = match self.profile_for(pod) {
            Ok(p) => p,
            Err(_) => {
                fallback_profile = crate::profile::Profile::named(DEFAULT_SCHEDULER_NAME);
                &fallback_profile
            }
        };
        let fw = &profile.framework;
        // `RunPreFilterPlugins` over the PreFilter plugin objects, ahead of
        // the PreFilters still inline below (`findNodesThatFitPod`,
        // schedule_one.go:482-502): a rejection ends the cycle with the
        // status' message, any other failure is a scheduling error, and the
        // plugins that restricted the nodes are recorded as unschedulable
        // plugins either way (`diagnosis.UnschedulablePlugins`).
        let handle = CycleHandle {
            data: &self.data,
            binder: &self.volume_binder,
            claims: &self.claim_tracker,
            slices: &self.resource_slice_cache,
            bind_timeout: profile.volume_bind_timeout,
            bind_poll: self.volume_bind_poll,
            volumes: self.storage_volumes.get().map(|v| v.as_ref()),
            listers: self.storage_listers(),
            recorder: self.recorder.as_ref(),
            api_cache: self.api_cache(),
        };
        let (pre_filter_result, pre_filter_status, plugins_with_nodes) = fw
            .run_pre_filter_plugins(cycle_state, pod, nodes, all_pods, &handle)
            .await;
        diag.unschedulable_plugins
            .extend(plugins_with_nodes.iter().cloned());
        if !pre_filter_status.is_success() {
            if !pre_filter_status.is_rejected() {
                diag.scheduling_error = Some(pre_filter_status.message());
                return None;
            }
            let msg = pre_filter_status.message();
            debug!(
                "Status after running PreFilter plugins for pod {}/{}: {}",
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                pod.metadata.name,
                msg
            );
            diag.pre_filter_msg = msg;
            // `SetAbsentNodesStatus` (schedule_one.go:495): every node gets the
            // PreFilter status so preemption handles them alike.
            diag.absent_nodes_code = Some(pre_filter_status.code());
            diag.add_plugin_status(&pre_filter_status);
            return None;
        }
        // `findNodesThatPassFilters` (schedule_one.go:624-708): visit the nodes
        // starting where the previous cycle left off (`nextStartNodeIndex`,
        // :544-548) and stop as soon as `numFeasibleNodesToFind` nodes pass
        // every filter.
        let num_all_nodes = nodes.len();
        if num_all_nodes == 0 {
            return None;
        }
        // schedule_one.go:634-636: without scoring and without extender
        // filters one feasible node is enough.
        let num_nodes_to_find = if self.has_extender_filters() || self.has_scoring(fw) {
            num_feasible_nodes_to_find(
                fw.percentage_of_nodes_to_score,
                self.profiles.percentage_of_nodes_to_score,
                num_all_nodes as i32,
            ) as usize
        } else {
            1
        };
        let start_index = self.next_start_node_index.load(Ordering::Relaxed);
        // `addGENominatedPods` (framework.go): the pods nominated to a node by
        // preemption, of greater or equal priority than this pod, that are
        // not yet bound there. The Filter plugins run with them added.
        let nominated_pods_for_node = |node_name: &str| -> Vec<&Pod> {
            crate::default_preemption::nominated_pods_for_node(pod, all_pods, node_name)
        };

        let mut feasible: Vec<NodeEval> = Vec::new();
        // `findNodesThatFitPod` (schedule_one.go:518-530): "NominatedNodeName"
        // set by a previous cycle's preemption is tried first, alone
        // (`evaluateNominatedNode`, :575-599); if it passes every filter it is
        // the only candidate and the search below (and its
        // `nextStartNodeIndex` update, :547-548) is skipped. A node missing
        // from the snapshot is an error that is only logged (:522-523).
        let nominated_name = pod
            .status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_deref())
            .filter(|n| !n.is_empty());
        // `GetNodeHint` (schedule_one.go:509-516): "We get the node hint even
        // if we have a nominated name for simplicity"; the hint is only
        // evaluated when there is no nominated node (`evaluateNominatedNode`,
        // :578-582).
        let batch_cycle = cycle_count.filter(|_| opportunistic_batching_enabled());
        let (node_hint, signature) = match batch_cycle {
            Some(cycle) => {
                let (hint, signature) = fw
                    .get_node_hint(pod, cycle_state, cycle, nodes, all_pods)
                    .await;
                (hint.unwrap_or_default(), signature)
            }
            None => (String::new(), None),
        };
        let first_eval = match nominated_name {
            Some(n) => n,
            None => node_hint.as_str(),
        };
        let nominated_idx = Some(first_eval)
            .filter(|n| !n.is_empty())
            .and_then(|n| nodes.iter().position(|x| x.metadata.name == n));
        let mut nominated_failed = false;
        // (node indexes to visit, stop after this many feasible, is the full search)
        let mut passes: Vec<(Vec<usize>, usize, bool)> = Vec::new();
        if let Some(idx) = nominated_idx {
            passes.push((vec![idx], 1, false));
        }
        // `findNodesThatFitPod` (schedule_one.go:549-562): a PreFilterResult
        // restricts the search to the named nodes that exist in the
        // snapshot; the others are absent, UnschedulableAndUnresolvable.
        let narrowed: Option<&std::collections::HashSet<String>> = pre_filter_result
            .as_ref()
            .and_then(|r| r.node_names.as_ref());
        passes.push((
            (0..num_all_nodes)
                .map(|i| (start_index + i) % num_all_nodes)
                .filter(|&ix| narrowed.is_none_or(|n| n.contains(&nodes[ix].metadata.name)))
                .collect(),
            num_nodes_to_find,
            true,
        ));
        for (order, to_find, full_search) in passes {
            feasible.clear();
            crate::in_tree::clear_pod_volumes_by_node(cycle_state);
            let mut processed_nodes;
            // `beginCheckNode` (schedule_one.go:683-690): the Filter extension
            // point is recorded once per `findNodesThatPassFilters` (one
            // pass here), not per node; an Error status is recorded when the
            // search aborts (:703-706).
            let begin_check_node = std::time::Instant::now();
            // `checkNode` (schedule_one.go:654-681): the Filter plugins that
            // are objects (`RunFilterPlugins`, framework.go:1033), with the
            // nominated pods added (`RunFilterPluginsWithNominatedPods`).
            // It touches no shared state, so it can run on any worker; the
            // outcome is recorded by the caller in the node's own slot.
            let cycle_state_ref: &CycleState = &*cycle_state;
            let check_node = |ix: usize| {
                let node = &nodes[ix];
                async move {
                    let status = fw
                        .run_filter_plugins_with_nominated_pods(
                            cycle_state_ref,
                            pod,
                            node,
                            all_pods,
                            nodes,
                            nominated_pods_for_node(&node.metadata.name),
                        )
                        .await;
                    if status.is_success() {
                        NodeFilterOutcome::Feasible
                    } else if status.is_rejected() {
                        NodeFilterOutcome::Rejected(status)
                    } else {
                        // schedule_one.go:664-668: an Error status aborts the
                        // whole search.
                        NodeFilterOutcome::Error(status.message())
                    }
                }
            };
            let (found, rejected, filter_error) = filter_nodes(
                &order,
                to_find,
                // Only the full search fans out (`Until(ctx, numAllNodes,
                // checkNode, metrics.Filter)`, :694); the nominated/hinted
                // node is a search over one node.
                if full_search {
                    fw.parallelizer()
                } else {
                    crate::parallelize::Parallelizer::new(1)
                },
                check_node,
            )
            .await;
            // schedule_one.go:709-715: `diagnosis.NodeToStatus.Set` and
            // `AddPluginStatus` for every recorded rejection, in node order.
            // `processedNodes` (:545-548) is the feasible nodes plus every
            // node with a recorded status.
            processed_nodes = found.len() + rejected.len();
            for (ix, status) in &rejected {
                record_node_status(diag, &nodes[*ix].metadata.name, status);
            }
            if let Some(e) = filter_error {
                // `errCh.ReceiveError()` (:703-706): the error replaces the
                // whole result; no feasible nodes.
                diag.scheduling_error = Some(e);
                fw.observe_extension_point(
                    crate::metrics::FILTER,
                    crate::fwk::Code::Error,
                    begin_check_node,
                );
                return None;
            }
            feasible.extend(found.into_iter().map(|ix| NodeEval { node: &nodes[ix] }));
            fw.observe_extension_point(
                crate::metrics::FILTER,
                crate::fwk::Code::Success,
                begin_check_node,
            );
            // `findNodesThatPassExtenders` (schedule_one.go:538, :596):
            // after the filter plugins, for the nominated node and for the
            // full search alike.
            if !feasible.is_empty() && !self.extenders.is_empty() {
                let before = feasible.len();
                match self
                    .find_nodes_that_pass_extenders(pod, std::mem::take(&mut feasible), diag)
                    .await
                {
                    Ok(f) => feasible = f,
                    Err(e) => {
                        diag.scheduling_error = Some(e);
                        return None;
                    }
                }
                // schedule_one.go:540-551: "we put fwk.ExtenderName to
                // pInfo.UnschedulablePlugins" when extenders removed nodes
                // from the full search.
                if full_search && feasible.len() != before {
                    diag.unschedulable_plugins.insert("Extender".to_string());
                }
            }
            if !full_search {
                if feasible.is_empty() {
                    nominated_failed = true;
                    continue;
                }
                break;
            }
            // schedule_one.go:545-548: `processedNodes` is the feasible nodes
            // plus every node with a recorded status, and the nominated node's
            // failed status stays in `diagnosis.NodeToStatus`; always advance,
            // so every node gets a chance to be searched across cycles.
            if let (true, Some(idx)) = (nominated_failed, nominated_idx) {
                if !order.iter().take(processed_nodes).any(|&ix| ix == idx) {
                    processed_nodes += 1;
                }
            }
            self.next_start_node_index.store(
                (start_index + processed_nodes) % num_all_nodes,
                Ordering::Relaxed,
            );
        }

        if feasible.is_empty() {
            if let Some(narrowed) = narrowed {
                // `SetAbsentNodesStatus` (schedule_one.go:561): the nodes the
                // PreFilterResult left out, other than a nominated node whose
                // own failure was recorded above.
                let mut plugins: Vec<&str> =
                    plugins_with_nodes.iter().map(String::as_str).collect();
                plugins.sort();
                let reason = format!("node(s) didn't satisfy plugin(s) [{}]", plugins.join(" "));
                let absent = nodes.iter().enumerate().filter(|(ix, n)| {
                    !narrowed.contains(&n.metadata.name)
                        && !(nominated_failed && nominated_idx == Some(*ix))
                });
                diag.add_node_reasons(absent.map(|_| reason.clone()));
            }
            debug!("No nodes satisfy the pod's constraints");
            return None;
        }

        // `schedulePod` (schedule_one.go:443-451): "When only one node after
        // predicate, just use it" - no Score plugin runs.
        let mut sorted_others: Option<crate::score::SortedNodeScores> = None;
        let chosen = if feasible.len() == 1 {
            0
        } else {
            // `prioritizeNodes` (schedule_one.go:791-824) -> `RunScorePlugins`
            // (framework.go:1273-1382), then `newSortedNodeScores(..).Pop()`
            // (schedule_one.go:465-466).
            let n = feasible.len();
            let mut randomizers = vec![0i64; n];
            let mut totals = if !fw.has_score_plugins() && self.extenders.is_empty() {
                // prioritizeNodes :802-811: every node scores 1.
                vec![1i64; n]
            } else {
                // `RunPreScorePlugins` and `RunScorePlugins` over the plugin
                // objects (TaintToleration, NodeAffinity); the plugins below
                // still score inline.
                let feasible_nodes: Vec<&Node> = feasible.iter().map(|e| e.node).collect();
                let status = fw
                    .run_pre_score_plugins(
                        cycle_state,
                        pod,
                        &feasible_nodes,
                        all_pods,
                        nodes,
                        &handle,
                    )
                    .await;
                if !status.is_success() {
                    diag.scheduling_error = Some(status.message());
                    return None;
                }
                let ran: Vec<crate::score::PluginScores> = match fw.run_score_plugins(
                    cycle_state,
                    pod,
                    &feasible_nodes,
                    all_pods,
                    nodes,
                ) {
                    Ok(r) => r,
                    Err(e) => {
                        diag.scheduling_error = Some(e);
                        return None;
                    }
                };
                match crate::score::total_scores(&ran, n, fw.parallelizer()) {
                    Ok(t) => t,
                    Err(e) => {
                        warn!("applying score defaultWeights on Score plugins: {}", e);
                        return None;
                    }
                }
            };
            // prioritizeNodes (schedule_one.go:826-880): each interested
            // extender scores the feasible nodes (in parallel upstream);
            // `score * weight * (MaxNodeScore / MaxExtenderPriority)` is added
            // to the node's total, and the node gets a random tie-breaker.
            if !self.extenders.is_empty() {
                let feasible_nodes: Vec<Node> = feasible.iter().map(|e| e.node.clone()).collect();
                let interested: Vec<&Arc<crate::extender::HttpExtender>> = self
                    .extenders
                    .iter()
                    .filter(|e| e.is_interested(pod))
                    .collect();
                // `metrics.Goroutines{PrioritizingExtender}` around each
                // extender's goroutine (schedule_one.go, `prioritizeNodes`).
                let results = futures::future::join_all(interested.iter().map(|e| {
                    let feasible_nodes = &feasible_nodes;
                    async move {
                        let _running = crate::metrics::RunningGoroutine::start(
                            crate::metrics::PRIORITIZING_EXTENDER,
                        );
                        e.prioritize(pod, feasible_nodes).await
                    }
                }))
                .await;
                let scale = crate::score::MAX_NODE_SCORE / crate::extender::MAX_EXTENDER_PRIORITY;
                for (ext, res) in interested.iter().zip(results) {
                    let (list, weight) = match res {
                        Ok(r) => r,
                        Err(e) => {
                            // "Prioritization errors from extender can be
                            // ignored, let k8s/other extenders determine the
                            // priorities".
                            debug!(
                                "Failed to run extender's priority function. No score given by this extender. extender={} error={}",
                                ext.name(),
                                e
                            );
                            continue;
                        }
                    };
                    for hp in list {
                        if let Some(i) = feasible
                            .iter()
                            .position(|e| e.node.metadata.name == hp.host)
                        {
                            totals[i] += hp.score * weight * scale;
                            randomizers[i] = random_offset(1 << 30) as i64 + 1;
                        }
                    }
                }
            }
            let mut sorted = crate::score::SortedNodeScores::with_randomizers(
                feasible
                    .iter()
                    .map(|e| e.node.metadata.name.clone())
                    .collect(),
                totals.clone(),
                randomizers,
            );
            let idx = sorted.pop_index()?;
            sorted_others = Some(sorted);
            debug!(
                "Selected node {} with score {} for pod {}",
                feasible[idx].node.metadata.name, totals[idx], pod.metadata.name
            );
            idx
        };
        let best_owned = feasible[chosen].node.metadata.name.clone();
        let best_node_name = &best_owned;
        // `StoreScheduleResults` (schedule_one.go:450, :469-471).
        if let Some(cycle) = batch_cycle {
            fw.store_schedule_results(signature, &node_hint, best_node_name, sorted_others, cycle);
        }

        // The cycle state (the VolumeBinding Filter's per-node result among
        // it) is carried to Reserve/PreBind/Unreserve.
        nodes
            .iter()
            .find(|n| &n.metadata.name == best_node_name)
            .cloned()
    }

    /// `updatePod` with `NominatingInfo{ModeOverride, node}` (schedule_one.go:
    /// 1135-1166): `status.nominatedNodeName` is written only when it differs.
    /// A failure is only logged ("not critical enough to stop binding
    /// cycles"; `update_pod_status_with_retry` logs it).
    async fn nominate_for_expectation(&self, pod: &Pod, node_name: &str) {
        let info = NominatingInfo::override_node(node_name);
        if let Some(queued) = self.patch_through_api_cache(pod, None, Some(info)) {
            log_status_patch_error(pod, queued);
            return;
        }
        let current = pod
            .status
            .as_ref()
            .and_then(|s| s.nominated_node_name.as_deref())
            .unwrap_or("");
        if current == node_name {
            return;
        }
        let key = format!(
            "{}/{}",
            pod.metadata.namespace.as_deref().unwrap_or("default"),
            pod.metadata.name
        );
        let node = node_name.to_string();
        self.update_pod_status_with_retry(&key, move |p| {
            p.status
                .get_or_insert_with(Default::default)
                .nominated_node_name = Some(node.clone());
        })
        .await;
    }

    /// `Framework.APICacher()`: `None` unless `SchedulerAsyncAPICalls` is on.
    fn api_cache(&self) -> Option<crate::api_cache::ApiCache> {
        self.api_dispatcher
            .as_ref()
            .map(|d| crate::api_cache::ApiCache::new(Arc::clone(d)))
    }

    /// The APICacher branch of `updatePod` (schedule_one.go:1136-1140) and
    /// `clearNominatedNodeName` (preemption.go:507-511): queue the status patch
    /// without waiting for it. `None` without an APICacher, where the caller
    /// writes the status itself. With one, an enqueue error is the caller's
    /// result: upstream returns it and never falls back to a direct patch.
    fn patch_through_api_cache(
        &self,
        pod: &Pod,
        condition: Option<kubernetes_rs_common::resources::PodCondition>,
        nominating_info: Option<NominatingInfo>,
    ) -> Option<Result<(), crate::call_queue::CallError>> {
        let api_cache = self.api_cache()?;
        Some(
            api_cache
                .patch_pod_status(pod, condition, nominating_info)
                .map(drop),
        )
    }

    /// `syncPodWithDispatcher` (eventhandlers.go:255-267): let a pending call
    /// see the updated pod. Upstream discards the synced copy too.
    fn sync_pod_with_dispatcher(&self, pod: &Pod) {
        if let Some(d) = &self.api_dispatcher {
            if let Err(e) = d.sync_object(pod) {
                error!(error = %e, pod = %pod_key(pod), "failed to sync pod with API dispatcher");
            }
        }
    }

    async fn bind_pod_to_node(
        &self,
        pod: Pod,
        node_name: &str,
    ) -> kubernetes_rs_common::Result<()> {
        let api_cache = self.api_cache();
        let bound_pod = bind_pod(&self.data, api_cache.as_ref(), pod, node_name).await?;
        self.finish_binding(&bound_pod, node_name).await;
        Ok(())
    }

    /// `finishBinding` (schedule_one.go:1005-1017): the Scheduled event after
    /// a successful bind.
    async fn finish_binding(&self, bound_pod: &Pod, node_name: &str) {
        // Emit the Scheduled event once on successful bind via the unified
        // recorder, regardless of which attempt succeeded — upstream's
        // default-scheduler always records `recorder.Eventf(pod, Normal,
        // "Scheduled", "Successfully assigned %v/%v to %v")` after bind. The
        // recorder routes it through the correlator and stores it at the stable
        // (object.reason.uid) key so it deduplicates against any other source.
        let ns = bound_pod.metadata.namespace.as_deref().unwrap_or("default");
        let message = format!(
            "Successfully assigned {}/{} to {}",
            ns, bound_pod.metadata.name, node_name
        );
        self.emit_pod_event(bound_pod, EventType::Normal, "Scheduled", &message)
            .await;
    }

    /// Try to preempt lower-priority pods to make room for a high-priority pod
    /// Returns Some((node_name, pods_to_evict)) if preemption is possible, None otherwise
    pub async fn try_preempt(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        pdbs: &[kubernetes_rs_common::resources::PodDisruptionBudget],
        diagnosis: &Diagnosis,
    ) -> Option<(String, Vec<Pod>)> {
        match self
            .post_filter(pod, nodes, all_pods, priority_classes, pdbs, diagnosis)
            .await
        {
            PostFilterOutcome::Preempt(node, victims) => Some((node, victims)),
            PostFilterOutcome::Nominate(_)
            | PostFilterOutcome::Wait
            | PostFilterOutcome::ClearNomination => None,
        }
    }

    /// `RunPostFilterPlugins` with DefaultPreemption (`Evaluator.Preempt`,
    /// preemption.go:268-342), reduced to what the caller needs: the victims, or
    /// what to do with the pod's `nominatedNodeName` when there are none.
    pub async fn post_filter(
        &self,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        pdbs: &[kubernetes_rs_common::resources::PodDisruptionBudget],
        diagnosis: &Diagnosis,
    ) -> PostFilterOutcome {
        self.post_filter_with_state(
            None,
            pod,
            nodes,
            all_pods,
            priority_classes,
            pdbs,
            diagnosis,
        )
        .await
        .0
    }

    /// [`Scheduler::post_filter`] with the failed cycle's `CycleState`
    /// (`RunPostFilterPlugins(ctx, state, pod, filteredNodeStatusMap)`,
    /// schedule_one.go:170): `SelectVictimsOnNode` works on a clone of it per
    /// node (`DryRunPreemption`), instead of running PreFilter again. After a
    /// rejected PreFilter, and with `None`, the dry run runs PreFilter itself;
    /// `None` also leaves out the PostFilter plugins that need the state.
    #[allow(clippy::too_many_arguments)]
    pub async fn post_filter_with_state(
        &self,
        cycle_state: Option<&CycleState>,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        pdbs: &[kubernetes_rs_common::resources::PodDisruptionBudget],
        diagnosis: &Diagnosis,
    ) -> (PostFilterOutcome, String) {
        // `RunPostFilterPlugins` (framework.go:1080-1125): the profile's
        // PostFilter plugins in order. Success, Error and
        // UnschedulableAndUnresolvable end the loop, Unschedulable goes on to
        // the next one. The deferred
        // `FrameworkExtensionPointDuration{PostFilter, status.Code(),
        // profileName}` only when `HasPostFilterPlugins`
        // (schedule_one.go:167-170).
        let start = std::time::Instant::now();
        let fallback_profile;
        let profile = match self.profile_for(pod) {
            Ok(p) => p,
            Err(_) => {
                fallback_profile = crate::profile::Profile::named(DEFAULT_SCHEDULER_NAME);
                &fallback_profile
            }
        };
        let plugins = profile.framework.plugins_at(ExtensionPoint::PostFilter);
        // `HasPostFilterPlugins` is false: `clearNominatedNode`
        // (schedule_one.go:170-173).
        if plugins.is_empty() {
            return (PostFilterOutcome::ClearNomination, String::new());
        }
        // The reasons of the plugins that returned Unschedulable; any other
        // status replaces them with its own (framework.go:1097-1122).
        let mut reasons: Vec<String> = Vec::new();
        // Without DefaultPreemption no plugin nominates, so the nomination
        // stays.
        let mut outcome = PostFilterOutcome::Wait;
        let mut code = crate::fwk::Code::Unschedulable;
        for name in plugins {
            let plugin_start =
                cycle_state.and_then(crate::framework_runtime::Framework::plugin_start);
            let observe = |status: crate::fwk::Code| {
                profile.framework.observe_plugin(
                    crate::metrics::POST_FILTER,
                    name,
                    status,
                    plugin_start,
                );
            };
            match name.as_str() {
                names::DEFAULT_PREEMPTION => {
                    let result = self
                        .default_preemption(
                            profile,
                            cycle_state,
                            pod,
                            nodes,
                            all_pods,
                            priority_classes,
                            pdbs,
                            diagnosis,
                        )
                        .await;
                    // `Evaluator.Preempt`'s status code (preemption.go:232-328):
                    // Success only with a nomination.
                    observe(match &result {
                        Ok((PostFilterOutcome::Preempt(..), _)) => crate::fwk::Code::Success,
                        Ok(_) => crate::fwk::Code::Unschedulable,
                        Err(_) => crate::fwk::Code::Error,
                    });
                    // `DefaultPreemption.PostFilter` prefixes a non-empty
                    // message (default_preemption.go:125-130).
                    let prefixed = |m: &str| format!("preemption: {m}");
                    match result {
                        Ok((o, msg)) => {
                            // A noop result keeps an earlier plugin's.
                            if !matches!(o, PostFilterOutcome::Wait) {
                                outcome = o;
                            }
                            if !matches!(outcome, PostFilterOutcome::Preempt(..)) {
                                reasons.push(prefixed(&msg));
                            }
                        }
                        // An Error status ends the chain (framework.go:1103-1109).
                        Err(e) => {
                            error!(
                                pod = %pod.metadata.name,
                                error = %e,
                                "Status after running PostFilter plugins for pod"
                            );
                            code = crate::fwk::Code::Error;
                            outcome = PostFilterOutcome::Wait;
                            reasons = vec![prefixed(&e)];
                            break;
                        }
                    }
                    if matches!(outcome, PostFilterOutcome::Preempt(..)) {
                        reasons.clear();
                        code = crate::fwk::Code::Success;
                        break;
                    }
                }
                other => {
                    let (Some(plugin), Some(state)) =
                        (profile.framework.post_filter_plugin(other), cycle_state)
                    else {
                        continue;
                    };
                    let (result, status) = plugin
                        .post_filter(state, pod, diagnosis, &self.cycle_handle(profile))
                        .await;
                    observe(status.code());
                    let result = result.and_then(PostFilterOutcome::from_result);
                    match status.code() {
                        // `IsRejected`: go on, keeping the last result that
                        // is not a noop.
                        crate::fwk::Code::Unschedulable | crate::fwk::Code::Pending => {
                            outcome = result.unwrap_or(outcome);
                            reasons.extend(status.reasons());
                        }
                        crate::fwk::Code::Success
                        | crate::fwk::Code::UnschedulableAndUnresolvable => {
                            outcome = result.unwrap_or(PostFilterOutcome::Wait);
                            code = status.code();
                            reasons = status.reasons();
                            break;
                        }
                        _ => {
                            error!(
                                pod = %pod.metadata.name,
                                status = ?status,
                                "Status after running PostFilter plugins for pod"
                            );
                            outcome = PostFilterOutcome::Wait;
                            code = crate::fwk::Code::Error;
                            reasons = status.reasons();
                            break;
                        }
                    }
                }
            }
        }
        profile
            .framework
            .observe_extension_point(crate::metrics::POST_FILTER, code, start);
        (outcome, reasons.join(", "))
    }

    /// The [`crate::fwk::Handle`] the plugin objects of `profile` run with.
    fn cycle_handle<'a>(&'a self, profile: &crate::profile::Profile) -> CycleHandle<'a, S> {
        CycleHandle {
            data: &self.data,
            binder: &self.volume_binder,
            claims: &self.claim_tracker,
            slices: &self.resource_slice_cache,
            bind_timeout: profile.volume_bind_timeout,
            bind_poll: self.volume_bind_poll,
            volumes: self.storage_volumes.get().map(|v| v.as_ref()),
            listers: self.storage_listers(),
            recorder: self.recorder.as_ref(),
            api_cache: self.api_cache(),
        }
    }

    /// `DefaultPreemption.PostFilter`: what `Evaluator.Preempt` returned, with
    /// its status message (empty on Success). `Err` is its Error status, which
    /// carries a nil result (preemption.go:316-319).
    #[allow(clippy::too_many_arguments)]
    async fn default_preemption(
        &self,
        profile: &crate::profile::Profile,
        cycle_state: Option<&CycleState>,
        pod: &Pod,
        nodes: &[Node],
        all_pods: &[Pod],
        priority_classes: &HashMap<String, PriorityClass>,
        pdbs: &[kubernetes_rs_common::resources::PodDisruptionBudget],
        diagnosis: &Diagnosis,
    ) -> Result<(PostFilterOutcome, String), String> {
        // `defer metrics.PreemptionAttempts.Inc()` in
        // `DefaultPreemption.PostFilter` (default_preemption.go:122-124): every
        // call counts, whatever the outcome.
        crate::metrics::metrics().preemption_attempts.inc();
        // If the pod's preemptionPolicy is "Never", skip preemption entirely.
        // Fall back to the PriorityClass's policy when the pod spec doesn't
        // carry one (mirrors the spec.priority backstop in the schedule
        // loops — admission normally copies the class policy onto the pod,
        // but pods written directly to storage may miss it).
        let preemption_policy = pod
            .spec
            .as_ref()
            .and_then(|s| s.preemption_policy.as_deref())
            .or_else(|| {
                pod.spec
                    .as_ref()
                    .and_then(|s| s.priority_class_name.as_deref())
                    .and_then(|name| priority_classes.get(name))
                    .and_then(|pc| pc.preemption_policy.as_deref())
            })
            .unwrap_or("PreemptLowerPriority");
        if preemption_policy == "Never" {
            debug!(
                "Pod {} has preemptionPolicy=Never, skipping preemption",
                pod.metadata.name
            );
            return Ok((
                PostFilterOutcome::Wait,
                "not eligible due to preemptionPolicy=Never.".to_string(),
            ));
        }

        // A pod that already preempted must wait for the room it made instead of
        // preempting a second set of victims somewhere else. Victims terminate
        // gracefully, so for up to their grace period the node still accounts for
        // them and the preemptor still doesn't fit; retrying without this gate
        // killed a medium-priority pod on the *other* node and broke
        // [sig-scheduling] SchedulerPreemption (#1130).
        // Upstream: PodEligibleToPreemptOthers
        // (pkg/scheduler/framework/plugins/defaultpreemption/default_preemption.go:317-341).
        // `nominatedNodeStatus := m.Get(pod.Status.NominatedNodeName)`
        // (preemption.go:283): the nominated node's status in the failed cycle.
        let nominated_node_code = diagnosis.node_code(
            pod.status
                .as_ref()
                .and_then(|s| s.nominated_node_name.as_deref())
                .unwrap_or_default(),
        );
        if !crate::advanced::pod_eligible_to_preempt_others(pod, all_pods, nominated_node_code) {
            debug!(
                "Pod {} already nominated to {:?} with a victim still terminating; not preempting again",
                pod.metadata.name,
                pod.status
                    .as_ref()
                    .and_then(|s| s.nominated_node_name.as_deref())
            );
            return Ok((
                PostFilterOutcome::Wait,
                "not eligible due to a terminating pod on the nominated node.".to_string(),
            ));
        }

        // Collect EVERY node preemption could use, then score them. Returning
        // the first feasible node made the victim depend on node iteration
        // order: with a low-priority victim on node-1 and a medium-priority one
        // on node-2 we preempted whichever came first, so
        // [sig-scheduling] SchedulerPreemption passed or failed by luck (#1130).
        // Upstream: pickOneNodeForPreemption
        // (pkg/scheduler/framework/preemption/preemption.go:651-730).
        // `findCandidates` (preemption.go:343-365): the nodes whose failure
        // (Unschedulable, not UnschedulableAndUnresolvable) removing pods may fix.
        let potential_nodes: Vec<&Node> = nodes
            .iter()
            .filter(|n| diagnosis.node_code(&n.metadata.name) == crate::fwk::Code::Unschedulable)
            .collect();

        // `GetOffsetAndNumCandidates` (default_preemption.go:191-193) then
        // `DryRunPreemption` (preemption.go:768-821): dry-run the potential
        // nodes from a random offset and stop once `candidatesNum` candidates
        // are found (at least one without PDB violations).
        let num_potential = potential_nodes.len();
        let candidates_num = calculate_num_candidates(
            num_potential as i32,
            profile.min_candidate_nodes_percentage,
            profile.min_candidate_nodes_absolute,
        ) as usize;
        let offset = if num_potential == 0 {
            0
        } else {
            match self.preemption_offset_override.load(Ordering::Relaxed) {
                usize::MAX => random_offset(num_potential),
                fixed => fixed % num_potential,
            }
        };
        let fw = &profile.framework;
        let handle = self.cycle_handle(profile);
        let mut non_violating: Vec<crate::advanced::PreemptionCandidate> = Vec::new();
        let mut violating: Vec<crate::advanced::PreemptionCandidate> = Vec::new();
        // `DryRunPreemption`'s node statuses and errors (preemption.go:768-821).
        let mut dry_run = Diagnosis::default();
        let mut errors: Vec<String> = Vec::new();
        for i in 0..num_potential {
            let node = potential_nodes[(offset + i) % num_potential];
            // `SelectVictimsOnNode` over the Filter plugin objects
            // (default_preemption.go:207-307), with the PDB-violating victims
            // reprieved first.
            let selected = crate::default_preemption::select_victims_on_node_with_state(
                fw,
                &handle,
                cycle_state,
                pod,
                node,
                all_pods,
                nodes,
                pdbs,
            )
            .await;
            let status = match selected {
                Ok(v) if v.victims.is_empty() => Err(crate::fwk::Status::from_error(format!(
                    "expected at least one victim pod on node {:?}",
                    node.metadata.name
                ))),
                other => other,
            };
            match status {
                Err(status) => {
                    if status.code() == crate::fwk::Code::Error {
                        errors.extend(status.reasons());
                    }
                    dry_run.add_node_reasons(status.reasons());
                    dry_run.set_node_code(&node.metadata.name, status.code());
                }
                Ok(crate::default_preemption::NodeVictims {
                    victims: pods_to_evict,
                    num_pdb_violations,
                }) => {
                    let c = crate::advanced::PreemptionCandidate {
                        num_pdb_violations,
                        node_name: node.metadata.name.clone(),
                        victims: pods_to_evict,
                    };
                    // candidateList.add: each list holds at most `candidatesNum`.
                    let list = if num_pdb_violations == 0 {
                        &mut non_violating
                    } else {
                        &mut violating
                    };
                    if list.len() < candidates_num {
                        list.push(c);
                    }
                    if !non_violating.is_empty()
                        && non_violating.len() + violating.len() >= candidates_num
                    {
                        break;
                    }
                }
            }
        }
        let mut candidates = non_violating;
        candidates.extend(violating);

        // No candidate from `findCandidates`: "preemption is not helpful for
        // scheduling" returns `NewPostFilterResultWithNominatedNode("")`
        // (preemption.go:299-313), so the pod's stale nomination is cleared.
        if candidates.is_empty() {
            // `utilerrors.NewAggregate(errs)` (preemption.go:295-298).
            errors.sort();
            errors.dedup();
            match errors.as_slice() {
                [] => {}
                [one] => return Err(one.clone()),
                many => return Err(format!("[{}]", many.join(", "))),
            }
            // The dry run's `FitError`: the nodes it did not try are
            // "not helpful" (preemption.go:299-313).
            let dry_run_nodes = dry_run.node_codes.len();
            dry_run.add_node_reasons(std::iter::repeat_n(
                "Preemption is not helpful for scheduling".to_string(),
                nodes.len().saturating_sub(dry_run_nodes),
            ));
            return Ok((
                PostFilterOutcome::ClearNomination,
                fit_error_message(nodes.len(), &dry_run),
            ));
        }

        // `callExtenders` (preemption.go:371-428), between `findCandidates`
        // and `SelectCandidate` (:268-340). An error is an Error status from
        // PostFilter: no preemption and the nomination stays (`ModeNoop`).
        let candidates = match self
            .call_extenders_for_preemption(pod, candidates, nodes, all_pods)
            .await
        {
            Ok(c) => c,
            Err(e) => {
                error!(error = %e, "Preemption failed in extender");
                return Err(e.to_string());
            }
        };

        // `SelectCandidate` returns nil once the extenders emptied the list:
        // `Preempt` returns `Unschedulable, "no candidate node for preemption"`
        // with a nil result, so the nomination stays (preemption.go:321-325).
        let no_candidate = || {
            (
                PostFilterOutcome::Wait,
                "no candidate node for preemption".to_string(),
            )
        };
        let Some(chosen) = crate::advanced::pick_one_node_for_preemption(&candidates) else {
            return Ok(no_candidate());
        };
        Ok(
            match candidates.into_iter().find(|c| c.node_name == chosen) {
                Some(c) => (
                    PostFilterOutcome::Preempt(c.node_name, c.victims),
                    String::new(),
                ),
                None => no_candidate(),
            },
        )
    }

    /// The rest of `handleSchedulingFailure` (schedule_one.go:1093-1112; the
    /// queue half is [`Scheduler::handle_scheduling_failure`]): nominate in
    /// the queue, record `FailedScheduling`, and `updatePod` (:1140-1180) the
    /// `PodScheduled` condition and `nominatedNodeName`. `rejected` is
    /// `status.IsRejected()`: `Unschedulable`, else `SchedulerError`.
    /// `nominating_info` `None` is `ModeNoop`.
    async fn record_scheduling_failure(
        &self,
        queue: &PriorityQueue,
        pod: &Pod,
        rejected: bool,
        message: &str,
        nominating_info: Option<NominatingInfo>,
    ) {
        queue.add_nominated_pod(pod, nominating_info.as_ref());
        self.emit_pod_event(pod, EventType::Warning, "FailedScheduling", message)
            .await;
        let condition = kubernetes_rs_common::resources::PodCondition {
            condition_type: "PodScheduled".to_string(),
            status: "False".to_string(),
            reason: Some(
                if rejected {
                    "Unschedulable"
                } else {
                    "SchedulerError"
                }
                .to_string(),
            ),
            message: Some(message.to_string()),
            last_probe_time: None,
            last_transition_time: None,
            // `CalculatePodConditionObservedGeneration`
            // (pkg/api/v1/pod/util.go:533-546):
            // PodObservedGenerationTracking is GA and locked on.
            observed_generation: pod.metadata.generation,
        };
        if let Some(queued) =
            self.patch_through_api_cache(pod, Some(condition.clone()), nominating_info.clone())
        {
            log_status_patch_error(pod, queued);
            return;
        }
        // `nnnNeedsUpdate` (:1153-1154) compares with the cycle's pod, not
        // with what the binding cycle may have written since.
        let nominating_info = nominating_info.filter(|i| {
            i.nominated_node_name
                != pod
                    .status
                    .as_ref()
                    .and_then(|s| s.nominated_node_name.as_deref())
                    .unwrap_or_default()
        });
        let mut status = pod.status.clone().unwrap_or_default();
        if !sync_status(&mut status, Some(&condition), nominating_info.as_ref()) {
            return;
        }
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        let pod_key = build_key("pods", Some(ns), &pod.metadata.name);
        self.update_pod_status_with_retry(&pod_key, |p| {
            sync_status(
                p.status.get_or_insert_with(Default::default),
                Some(&condition),
                nominating_info.as_ref(),
            );
        })
        .await;
    }

    /// `prepareCandidate` (preemption.go:464-500): evict the victims in
    /// parallel, at most `Parallelism` (`profile::Map::effective_parallelism`) at a time and giving up on
    /// the first error (`parallelize.Until` + `errCh.SendErrorWithCancel`),
    /// then clear the nomination of the lower-priority pods nominated to the
    /// node, which may no longer fit there (their requeue lets the scheduler
    /// place them sooner than waiting for the preemption to finish). A failure
    /// to clear nominations is not critical and only logged. Victims whose
    /// deletion already started need no API call.
    ///
    /// This is the synchronous form, used when `SchedulerAsyncPreemption` is
    /// off or the cycle is driven without [`Scheduler::run`]; the victims'
    /// deletion is awaited in the cycle. The default is
    /// [`Scheduler::prepare_candidate_async`].
    pub async fn prepare_candidate(
        &self,
        queue: Option<&PriorityQueue>,
        preemptor: &Pod,
        node_name: &str,
        victims: &[Pod],
    ) -> kubernetes_rs_common::Result<()> {
        use futures::TryStreamExt;
        futures::stream::iter(
            victims
                .iter()
                .filter(|v| v.metadata.deletion_timestamp.is_none())
                .map(Ok::<&Pod, kubernetes_rs_common::Error>),
        )
        .try_for_each_concurrent(self.profiles.effective_parallelism(), |victim| {
            self.preempt_pod(preemptor, node_name, victim)
        })
        .await?;

        // `metrics.PreemptionVictims.Observe(len(c.Victims().Pods))` after the
        // victims were evicted (preemption.go:487): all victims, including
        // those already terminating.
        crate::metrics::metrics()
            .preemption_victims
            .observe(victims.len() as f64);

        let Some(queue) = queue else {
            return Ok(());
        };
        // `prepareCandidate` logs the error and carries on
        // (preemption.go:494-497).
        self.clear_lower_priority_nominations(queue, preemptor, node_name)
            .await;
        Ok(())
    }

    /// `prepareCandidateAsync` (preemption.go:534-632, KEP-4832): hand the
    /// preemption to a task that outlives the scheduling cycle, and return.
    ///
    /// - Victims already terminating need no API call; with none left there is
    ///   nothing to do and nothing is marked.
    /// - The preemptor's UID is in `preempting` from before the task starts
    ///   until it ends; DefaultPreemption's PreEnqueue keeps the pod out of the
    ///   queue meanwhile ([`AsyncPreemption`]).
    /// - The task first clears the nomination of the lower-priority pods
    ///   nominated to the node, then evicts every victim but the last, at most
    ///   `Parallelism` (`profile::Map::effective_parallelism`) at a time and giving up on the first error,
    ///   then registers the last victim in `lastVictimsPendingPreemption` and
    ///   evicts it. The pod leaves `preempting` only after that last deletion
    ///   was issued, so its removal event is never ignored.
    /// - A failed eviction cancels the rest: the other in-flight ones are
    ///   dropped, and the last victim is only rejected if it is a waiting pod.
    /// - Any error while doing so requeues the preemptor with `Activate`.
    pub fn prepare_candidate_async(
        self: &Arc<Self>,
        queue: &Arc<PriorityQueue>,
        preemptor: &Pod,
        node_name: &str,
        victims: &[Pod],
    ) {
        // First statement of `prepareCandidateAsync` (preemption.go:535).
        crate::metrics::metrics()
            .preemption_victims
            .observe(victims.len() as f64);
        let victim_pods: Vec<Pod> = victims
            .iter()
            .filter(|v| v.metadata.deletion_timestamp.is_none())
            .cloned()
            .collect();
        if victim_pods.is_empty() {
            return;
        }
        let uid = crate::advanced::pod_key(preemptor);
        self.preemption.start(&uid);
        let this = Arc::clone(self);
        let queue = Arc::clone(queue);
        let preemptor = preemptor.clone();
        let node_name = node_name.to_string();
        tokio::spawn(async move {
            // The deferred calls of the goroutine (preemption.go:570-581): in
            // `Drop`, so that they also run when the task panics. Go evaluates
            // the arguments of a `defer` at the statement,
            // `SinceInSeconds(startTime)` included: the observed duration is
            // (deliberately, as upstream) the one at the start of the
            // goroutine, about zero, and `result` is still "success" even when
            // an eviction fails later.
            struct Deferred {
                queue: Arc<PriorityQueue>,
                preemptor: Pod,
                result: &'static str,
                duration: f64,
                failed: bool,
            }
            impl Drop for Deferred {
                fn drop(&mut self) {
                    if self.failed {
                        // When an API call isn't successful, the Pod may get
                        // stuck in the unschedulable pod pool in the worst
                        // case. So, move it to the activeQ.
                        self.queue.activate(std::slice::from_ref(&self.preemptor));
                    }
                    let m = crate::metrics::metrics();
                    m.preemption_goroutines_execution_total
                        .with_label_values(&[self.result])
                        .inc();
                    m.preemption_goroutines_duration
                        .with_label_values(&[self.result])
                        .observe(self.duration);
                }
            }
            let start_time = std::time::Instant::now();
            // Declared before `_finish`, so dropped after it: `Activate` is
            // gated while the pod is still in `preempting`.
            let mut deferred = Deferred {
                queue,
                preemptor,
                result: crate::metrics::GOROUTINE_RESULT_SUCCESS,
                duration: crate::metrics::since_in_seconds(start_time),
                failed: false,
            };
            // A panic must not leave the pod in `preempting` forever.
            struct Finish(Arc<AsyncPreemption>, String);
            impl Drop for Finish {
                fn drop(&mut self) {
                    self.0.finish(&self.1);
                }
            }
            let _finish = Finish(Arc::clone(&this.preemption), uid.clone());
            debug!(
                "Start the preemption asynchronously for {} on {} ({} victims to delete)",
                pod_key(&deferred.preemptor),
                node_name,
                victim_pods.len()
            );

            // Not critical, so the evictions still run; but the result is
            // an error (preemption.go:590-594).
            if !this
                .clear_lower_priority_nominations(&deferred.queue, &deferred.preemptor, &node_name)
                .await
            {
                deferred.failed = true;
            }

            let (last, rest) = victim_pods.split_last().expect("checked non-empty");
            // `errCh.SendErrorWithCancel`: the first failed eviction cancels
            // the goroutine's context, for the last victim too.
            let mut cancelled = false;
            if !rest.is_empty() {
                use futures::TryStreamExt;
                // We can evict all victims in parallel, but the last one.
                if let Err(e) = futures::stream::iter(rest.iter().map(Ok::<&Pod, _>))
                    .try_for_each_concurrent(this.profiles.effective_parallelism(), |victim| {
                        this.preempt_victim(&deferred.preemptor, &node_name, victim, false)
                    })
                    .await
                {
                    error!("Error occurred during async preemption: {}", e);
                    deferred.failed = true;
                    cancelled = true;
                }
            }

            this.preemption.set_last_victim(&uid, last);
            if let Err(e) = this
                .preempt_victim(&deferred.preemptor, &node_name, last, cancelled)
                .await
            {
                error!("Error occurred during async preemption: {}", e);
                deferred.failed = true;
            }

            this.preemption.finish(&uid);
            debug!(
                "Async Preemption finished completely for {} on {} (failed: {})",
                pod_key(&deferred.preemptor),
                node_name,
                deferred.failed
            );
        });
    }

    /// `PreemptPod` as `prepareCandidateAsync` calls it: the test observer
    /// ([`Scheduler::before_preempt_pod`]), then [`Scheduler::preempt_pod`].
    async fn preempt_victim(
        &self,
        preemptor: &Pod,
        node_name: &str,
        victim: &Pod,
        cancelled: bool,
    ) -> kubernetes_rs_common::Result<()> {
        let observer = self.before_preempt_pod.lock().unwrap().clone();
        if let Some(observe) = observer {
            observe(victim);
        }
        self.preempt_pod_in(preemptor, node_name, victim, cancelled)
            .await
    }

    /// The `getLowerPriorityNominatedPods` + `clearNominatedNodeName` half of
    /// `prepareCandidate` / `prepareCandidateAsync` (preemption.go:480-497,
    /// 504-527). `false` when clearing any of them failed; each error is logged
    /// and the rest are still cleared.
    async fn clear_lower_priority_nominations(
        &self,
        queue: &PriorityQueue,
        preemptor: &Pod,
        node_name: &str,
    ) -> bool {
        let mut cleared = true;
        for p in get_lower_priority_nominated_pods(queue, preemptor, node_name) {
            queue.add_nominated_pod(&p, Some(&NominatingInfo::override_node("")));
            // With the APICacher only an enqueue error is reported
            // (`PriorityQueue.PatchPodStatus`).
            if let Some(queued) =
                self.patch_through_api_cache(&p, None, Some(NominatingInfo::override_node("")))
            {
                cleared &= queued.is_ok();
                log_status_patch_error(&p, queued);
                continue;
            }
            // `if len(p.Status.NominatedNodeName) == 0 { continue }`
            if p.status
                .as_ref()
                .and_then(|s| s.nominated_node_name.as_deref())
                .is_none_or(str::is_empty)
            {
                continue;
            }
            let ns = p.metadata.namespace.as_deref().unwrap_or("default");
            let key = format!("{}/{}", ns, p.metadata.name);
            // A pod that is gone fails the patch too.
            if let Err(e) = self
                .try_update_pod_status_with_retry(&key, |pod| {
                    if let Some(ref mut status) = pod.status {
                        status.nominated_node_name = None;
                    }
                })
                .await
            {
                error!(error = %e, pod = %key, "scheduler: cannot clear nominatedNodeName");
                cleared = false;
            }
        }
        cleared
    }

    /// `PreemptPod` (preemption.go:177-219): stamp DisruptionTarget and delete
    /// the victim ([`Scheduler::evict_pod`]), then record the `Preempted` event
    /// on it. A victim that is already gone is not an error and gets no event.
    pub async fn preempt_pod(
        &self,
        preemptor: &Pod,
        node_name: &str,
        victim: &Pod,
    ) -> kubernetes_rs_common::Result<()> {
        self.preempt_pod_in(preemptor, node_name, victim, false)
            .await
    }

    /// [`Self::preempt_pod`] under the goroutine's context. Once that is
    /// `cancelled` the API calls fail; rejecting a waiting pod needs none.
    async fn preempt_pod_in(
        &self,
        preemptor: &Pod,
        node_name: &str,
        victim: &Pod,
        cancelled: bool,
    ) -> kubernetes_rs_common::Result<()> {
        // `PreemptPod` (preemption.go:178-185; `ev.Handler` is the
        // preemptor's framework): "If the victim is a
        // WaitingPod, send a reject message to the PermitPlugin. Otherwise we
        // should delete the victim."
        let waiting_pod = self
            .profile_for(preemptor)
            .ok()
            .and_then(|p| p.framework.get_waiting_pod(&victim.metadata.uid));
        if let Some(waiting_pod) = waiting_pod {
            waiting_pod.reject(
                crate::framework_runtime::names::DEFAULT_PREEMPTION,
                "preempted",
            );
            debug!(
                preemptor = %pod_key(preemptor),
                waiting_pod = %pod_key(victim),
                node = node_name,
                "Preemptor pod rejected a waiting pod"
            );
        } else if cancelled {
            return Err(kubernetes_rs_common::Error::Internal(
                "context canceled".to_string(),
            ));
        } else if !self.evict_pod(preemptor, victim).await? {
            return Ok(());
        }
        self.emit_pod_event_from(
            preemptor,
            victim,
            Some(preemptor),
            EventType::Normal,
            "Preempted",
            &format!(
                "Preempted by pod {} on node {}",
                preemptor.metadata.uid, node_name
            ),
        )
        .await;
        Ok(())
    }

    /// Evict a pod by setting its deletionTimestamp (graceful delete).
    /// The kubelet will detect the deletionTimestamp and handle graceful shutdown.
    ///
    /// The victim is identified by namespace AND name, like upstream
    /// `util.DeletePod` (`cs.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, ...)`,
    /// pkg/scheduler/util/utils.go:137-138). Matching on name alone evicted a
    /// same-named pod in every other namespace too (#2477).
    pub async fn evict_pod(
        &self,
        preemptor: &Pod,
        victim: &Pod,
    ) -> kubernetes_rs_common::Result<bool> {
        let pod_name = victim.metadata.name.as_str();
        let victim_ns = victim.metadata.namespace.as_deref().unwrap_or("default");
        let all_pods: Vec<Pod> = self.data.list_pods(self.storage_listers()).await?;

        for mut pod in all_pods {
            let pod_ns_matches =
                pod.metadata.namespace.as_deref().unwrap_or("default") == victim_ns;
            if pod.metadata.name == pod_name && pod_ns_matches {
                let pod_ns = victim_ns.to_string();

                // Set deletionTimestamp and add DisruptionTarget condition
                if pod.metadata.deletion_timestamp.is_none() {
                    pod.metadata.deletion_timestamp = Some(Utc::now());
                    // K8s uses the pod's termination grace period, not 0.
                    // See: pkg/scheduler/framework/preemption/preemption.go — DeletePod
                    pod.metadata.deletion_grace_period_seconds = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.termination_grace_period_seconds)
                        .or(Some(30));
                    // Update the status phase to indicate termination
                    if let Some(ref mut status) = pod.status {
                        status.phase = Some(kubernetes_rs_common::types::Phase::Failed);
                        status.reason = Some("Preempted".to_string());
                        status.message =
                            Some("Pod was preempted by a higher-priority pod".to_string());
                        // Add DisruptionTarget condition (K8s conformance requirement)
                        let disruption_condition =
                            crate::data_plane::preemption_disruption_condition(
                                crate::profile::pod_scheduler_name(preemptor),
                                victim,
                            );
                        let conditions = status.conditions.get_or_insert_with(Vec::new);
                        conditions.push(disruption_condition);
                    }
                    // Storage mode persists the whole pod (kubelet sees the
                    // deletionTimestamp); API mode stamps DisruptionTarget via
                    // /status then issues a real DELETE (the api-server rejects
                    // a PUT that sets deletionTimestamp). See
                    // DataPlane::evict_pod_for_preemption.
                    let grace = pod.metadata.deletion_grace_period_seconds.unwrap_or(30);
                    self.data
                        .evict_pod_for_preemption(&pod_ns, pod_name, &pod, grace)
                        .await?;
                    info!(
                        "Evicted pod {} for preemption (DisruptionTarget + termination, grace={}s)",
                        pod_name, grace
                    );
                }
                return Ok(true);
            }
        }

        warn!("Pod {}/{} not found for eviction", victim_ns, pod_name);
        Ok(false)
    }

    /// Load all PriorityClasses from storage into a HashMap for fast lookup
    /// List PodDisruptionBudgets for preemption victim selection.
    ///
    /// Never fatal: a listing failure degrades preemption to budget-blind
    /// (which is what it always did before #1797) rather than stopping the
    /// scheduling cycle outright.
    async fn load_pod_disruption_budgets(
        &self,
    ) -> Vec<kubernetes_rs_common::resources::PodDisruptionBudget> {
        match self.data.list_pod_disruption_budgets().await {
            Ok(pdbs) => pdbs,
            Err(e) => {
                warn!(
                    "Failed to list PodDisruptionBudgets ({}); preemption will not honour budgets this cycle",
                    e
                );
                Vec::new()
            }
        }
    }

    async fn load_priority_classes(
        &self,
    ) -> kubernetes_rs_common::Result<HashMap<String, PriorityClass>> {
        let priority_classes: Vec<PriorityClass> = self.data.list_priority_classes().await?;

        let mut map = HashMap::new();
        for pc in priority_classes {
            map.insert(pc.metadata.name.clone(), pc);
        }

        Ok(map)
    }

    /// Calculate resource score with pod overhead
    /// Pod overhead represents additional resources required beyond container requests
    fn calculate_resource_score_with_overhead(
        &self,
        node: &Node,
        pod: &Pod,
        all_pods: &[Pod],
    ) -> i32 {
        use crate::advanced::calculate_resource_score_with_pods;

        // Get base resource score accounting for existing pod usage
        let base_score = calculate_resource_score_with_pods(node, pod, all_pods);

        // If no overhead specified, return base score
        let overhead = match &pod.spec {
            Some(spec) => match &spec.overhead {
                Some(o) => o,
                None => return base_score,
            },
            None => return base_score,
        };

        // Parse overhead resources
        let mut cpu_overhead = 0i64;
        let mut memory_overhead = 0i64;

        if let Some(cpu) = overhead.get("cpu") {
            cpu_overhead = parse_resource_quantity(cpu, "cpu");
        }
        if let Some(memory) = overhead.get("memory") {
            memory_overhead = parse_resource_quantity(memory, "memory");
        }

        // Get node allocatable resources
        let allocatable = match &node.status {
            Some(status) => match &status.allocatable {
                Some(a) => a,
                None => return base_score,
            },
            None => return base_score,
        };

        let available_cpu = allocatable
            .get("cpu")
            .map(|s| parse_resource_quantity(s, "cpu"))
            .unwrap_or(0);
        let available_memory = allocatable
            .get("memory")
            .map(|s| parse_resource_quantity(s, "memory"))
            .unwrap_or(0);

        // Check if overhead alone would prevent scheduling
        if cpu_overhead > available_cpu || memory_overhead > available_memory {
            return 0; // Can't schedule
        }

        // Reduce the base score proportionally to overhead impact
        let cpu_overhead_ratio = if available_cpu > 0 {
            (cpu_overhead * 100 / available_cpu) as i32
        } else {
            0
        };
        let memory_overhead_ratio = if available_memory > 0 {
            (memory_overhead * 100 / available_memory) as i32
        } else {
            0
        };

        let overhead_penalty = (cpu_overhead_ratio + memory_overhead_ratio) / 2;

        // Return score minus overhead penalty (but not less than 0)
        (base_score - overhead_penalty).max(0)
    }

    /// Stamp `spec.priority` (in-memory) on every pod that lacks it, resolving
    /// from `priorityClassName` via the PriorityClass map. Downstream preemption
    /// and the nominated-pod space reservation read `spec.priority` directly, so
    /// controller-created pods (which never get it stamped by admission) must be
    /// resolved here or they all look like priority 0. Not persisted.
    fn stamp_priorities(
        &self,
        pods: &mut [Pod],
        priority_classes: &HashMap<String, PriorityClass>,
    ) {
        for pod in pods.iter_mut() {
            if pod.spec.as_ref().and_then(|s| s.priority).is_some() {
                continue;
            }
            let resolved = self.get_pod_priority_sync(pod, priority_classes);
            if resolved != 0 {
                if let Some(spec) = pod.spec.as_mut() {
                    spec.priority = Some(resolved);
                }
            }
        }
    }

    /// Get the priority value for a pod (synchronous version using pre-loaded PriorityClasses)
    /// If pod.spec.priority is set, use it directly
    /// Otherwise, look up the PriorityClass specified by pod.spec.priorityClassName
    /// If neither is set, return 0 (default priority)
    fn get_pod_priority_sync(
        &self,
        pod: &Pod,
        priority_classes: &HashMap<String, PriorityClass>,
    ) -> i32 {
        let spec = match pod.spec.as_ref() {
            Some(s) => s,
            None => return 0,
        };

        // If priority is explicitly set, use it
        if let Some(priority) = spec.priority {
            return priority;
        }

        // If priorityClassName is set, look it up
        if let Some(class_name) = &spec.priority_class_name {
            if let Some(priority_class) = priority_classes.get(class_name) {
                debug!(
                    "Resolved priority {} from PriorityClass {} for pod {}",
                    priority_class.value, class_name, pod.metadata.name
                );
                return priority_class.value;
            } else {
                warn!(
                    "PriorityClass {} not found for pod {}, using default priority 0",
                    class_name, pod.metadata.name
                );
                return 0;
            }
        }

        // No priority specified
        0
    }

    // DRA (Dynamic Resource Allocation) Integration Methods
}

/// Split a `/registry/pods/{ns}/{name}` storage key into `(ns, name)`. Tolerates
/// a missing namespace segment (defaults to `default`). The scheduler builds
/// these keys via `build_key("pods", Some(ns), name)`, so the format is stable.
/// `minFeasibleNodesToFind` (schedule_one.go:52-56): below this many nodes all
/// of them are examined.
const MIN_FEASIBLE_NODES_TO_FIND: i32 = 100;
/// `minFeasibleNodesPercentageToFind` (schedule_one.go:57-61).
const MIN_FEASIBLE_NODES_PERCENTAGE_TO_FIND: i32 = 5;

/// `Scheduler.numFeasibleNodesToFind` (schedule_one.go:710-738): the number of
/// feasible nodes after which the filter search stops. `profile_percentage` is
/// the profile's `percentageOfNodesToScore`, which overrides the global
/// `global_percentage` when set.
pub fn num_feasible_nodes_to_find(
    profile_percentage: Option<i32>,
    global_percentage: i32,
    num_all_nodes: i32,
) -> i32 {
    if num_all_nodes < MIN_FEASIBLE_NODES_TO_FIND {
        return num_all_nodes;
    }
    // Use the profile percentageOfNodesToScore if it's set; otherwise the
    // global one.
    let mut percentage = profile_percentage.unwrap_or(global_percentage);
    if percentage == 0 {
        percentage = 50 - num_all_nodes / 125;
        if percentage < MIN_FEASIBLE_NODES_PERCENTAGE_TO_FIND {
            percentage = MIN_FEASIBLE_NODES_PERCENTAGE_TO_FIND;
        }
    }
    let num_nodes = num_all_nodes * percentage / 100;
    if num_nodes < MIN_FEASIBLE_NODES_TO_FIND {
        return MIN_FEASIBLE_NODES_TO_FIND;
    }
    num_nodes
}

/// `calculateNumCandidates` (default_preemption.go:170-183): how many
/// preemption candidates the dry run must find, from
/// `minCandidateNodesPercentage` / `minCandidateNodesAbsolute`; never more than
/// `num_nodes`.
pub fn calculate_num_candidates(num_nodes: i32, min_percentage: i32, min_absolute: i32) -> i32 {
    let mut n = num_nodes * min_percentage / 100;
    if n < min_absolute {
        n = min_absolute;
    }
    if n > num_nodes {
        n = num_nodes;
    }
    n
}

/// `getOffsetRand` (default_preemption.go:185-189): a random offset in
/// `0..num_nodes` (`rand.Int31n`).
fn random_offset(num_nodes: usize) -> usize {
    use std::hash::BuildHasher;
    (std::collections::hash_map::RandomState::new().hash_one(0u8) as usize) % num_nodes
}

/// A node that passed every filter, with the per-plugin score inputs computed
/// while filtering.
/// What `checkNode` decided about one node.
enum NodeFilterOutcome {
    Feasible,
    Rejected(crate::fwk::Status),
    Error(String),
}

/// `Parallelizer().Until(ctx, numAllNodes, checkNode, metrics.Filter)` plus
/// the bookkeeping around it (schedule_one.go:643-707): visit `order` (node
/// indexes, starting where the last cycle left off), stop once `to_find`
/// nodes are feasible (`cancel(.. "found enough nodes")`) or a node errors
/// (`SendErrorWithCancel`).
///
/// Returns the feasible node indexes in the order the filters completed (at
/// most `to_find`: `feasibleNodes[length-1] = nodeInfo`, :671-680, so the slot
/// is claimed by the atomic counter, not by the visit position), the
/// rejections `(node index, status)` in visit order (`result[i]`), and the
/// first error. With one worker (or on a current-thread runtime) completion
/// order is visit order.
///
/// With a multi-threaded runtime the nodes fan out over the
/// [`Parallelizer`](crate::parallelize::Parallelizer)'s workers; a
/// current-thread runtime cannot block its only thread, so it visits the nodes
/// one by one (the sequential result is the parallel one with one worker).
async fn filter_nodes<F, Fut>(
    order: &[usize],
    to_find: usize,
    parallelizer: crate::parallelize::Parallelizer,
    check_node: F,
) -> (Vec<usize>, Vec<(usize, crate::fwk::Status)>, Option<String>)
where
    F: Fn(usize) -> Fut + Sync,
    Fut: std::future::Future<Output = NodeFilterOutcome>,
{
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::Mutex;
    // Slots indexed by position in `order` (`result[i]`, :654-658).
    let slots: Vec<Mutex<Option<NodeFilterOutcome>>> =
        (0..order.len()).map(|_| Mutex::new(None)).collect();
    // `feasibleNodes := make([]fwk.NodeInfo, numNodesToFind)` (:640): the
    // slot of a feasible node is its position in the atomic completion
    // sequence.
    let feasible: Vec<Mutex<Option<usize>>> = (0..to_find).map(|_| Mutex::new(None)).collect();
    let cancelled = AtomicBool::new(false);
    let feasible_len = AtomicUsize::new(0);
    let first_error: Mutex<Option<String>> = Mutex::new(None);
    let record = |i: usize, outcome: NodeFilterOutcome| {
        match outcome {
            NodeFilterOutcome::Feasible => {
                let len = feasible_len.fetch_add(1, Ordering::SeqCst) + 1;
                if len > to_find {
                    // "findNodesThatPassFilters has found enough nodes".
                    cancelled.store(true, Ordering::SeqCst);
                    feasible_len.fetch_sub(1, Ordering::SeqCst);
                } else {
                    *feasible[len - 1].lock().unwrap_or_else(|e| e.into_inner()) = Some(order[i]);
                    if len == to_find {
                        cancelled.store(true, Ordering::SeqCst);
                    }
                }
            }
            NodeFilterOutcome::Error(e) => {
                first_error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get_or_insert(e);
                cancelled.store(true, Ordering::SeqCst);
            }
            rejected => *slots[i].lock().unwrap_or_else(|e| e.into_inner()) = Some(rejected),
        }
    };
    let handle = tokio::runtime::Handle::try_current()
        .ok()
        .filter(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    match handle {
        Some(handle) if parallelizer.parallelism() > 1 => {
            // The workers are plain threads that drive each node's future to
            // completion; the calling runtime thread is told it may block.
            tokio::task::block_in_place(|| {
                parallelizer.until_cancellable(
                    order.len(),
                    crate::metrics::FILTER,
                    &cancelled,
                    |i| record(i, handle.block_on(check_node(order[i]))),
                );
            });
        }
        _ => {
            for (i, &ix) in order.iter().enumerate() {
                if cancelled.load(Ordering::SeqCst) {
                    break;
                }
                record(i, check_node(ix).await);
            }
        }
    }
    // `feasibleNodes = feasibleNodes[:feasibleNodesLen]` (:695).
    let found_len = feasible_len.load(Ordering::SeqCst);
    let found: Vec<usize> = feasible
        .into_iter()
        .take(found_len)
        .filter_map(|s| s.into_inner().unwrap_or_else(|e| e.into_inner()))
        .collect();
    let mut rejected = Vec::new();
    for (i, slot) in slots.into_iter().enumerate() {
        if let Some(NodeFilterOutcome::Rejected(s)) =
            slot.into_inner().unwrap_or_else(|e| e.into_inner())
        {
            rejected.push((order[i], s));
        }
    }
    let err = first_error.into_inner().unwrap_or_else(|e| e.into_inner());
    (found, rejected, err)
}

/// The per-rejection part of `findNodesThatPassFilters`
/// (schedule_one.go:709-715): `NodeToStatus.Set` + `AddPluginStatus`, plus the
/// reasons `Diagnosis` keeps for the FitError message.
fn record_node_status(diag: &mut Diagnosis, node: &str, status: &crate::fwk::Status) {
    diag.add_node_reasons(status.reasons());
    diag.add_plugin_status(status);
    diag.set_node_code(node, status.code());
}

/// A node that passed every filter, with the per-plugin score inputs computed
/// while filtering.
struct NodeEval<'a> {
    node: &'a Node,
}

/// The `FitError` of a rejection after Filter (schedule_one.go:221-229,
/// :303-313): one node, the rejecting plugin's reasons.
fn rejected_on_node_message(node_name: &str, status: &crate::fwk::Status) -> String {
    let mut diagnosis = Diagnosis::default();
    diagnosis.set_node_code(node_name, status.code());
    diagnosis.add_node_reasons(status.reasons());
    fit_error_message(1, &diagnosis)
}

/// The caller's log of a failed `updatePod` (`schedule_one.go`:
/// "Error updating pod").
fn log_status_patch_error(pod: &Pod, queued: Result<(), crate::call_queue::CallError>) {
    if let Err(e) = queued {
        error!(error = %e, pod = %pod_key(pod), "scheduler: failed to update pod status");
    }
}

fn parse_pod_storage_key(pod_key: &str) -> (&str, &str) {
    let rest = pod_key
        .strip_prefix("/registry/pods/")
        .unwrap_or(pod_key)
        .trim_end_matches('/');
    match rest.split_once('/') {
        Some((ns, name)) => (ns, name),
        None => ("default", rest),
    }
}

/// The binding itself (`DefaultBinder.Bind`, defaultbinder/default_binder.go):
/// set `spec.nodeName` and the PodScheduled condition through the data
/// plane. Returns the bound pod.
pub(crate) async fn bind_pod<S: Storage + Send + Sync + 'static>(
    data: &DataPlane<S>,
    api_cache: Option<&crate::api_cache::ApiCache>,
    mut pod: Pod,
    node_name: &str,
) -> kubernetes_rs_common::Result<Pod> {
    // K8s scheduler validates node_name is non-empty before binding.
    // An empty node_name means select_node returned a node with no name,
    // which should never happen but would leave the pod stuck Pending.
    if node_name.is_empty() {
        return Err(kubernetes_rs_common::Error::Internal(
            "cannot bind pod to empty node name".to_string(),
        ));
    }

    debug!(
        "Binding pod {}/{} to node {}",
        pod.metadata
            .namespace
            .as_ref()
            .unwrap_or(&"default".to_string()),
        pod.metadata.name,
        node_name
    );

    // Update pod spec with node name
    if let Some(ref mut spec) = pod.spec {
        spec.node_name = Some(node_name.to_string());
    }
    // "Clear nomination hint to prevent stale information affecting external
    // components" (registry/core/pod/storage/storage.go:246-249). The
    // api-server's binding does it in API mode; storage mode writes the pod
    // itself.
    if gate_enabled("ClearingNominatedNodeNameAfterBinding") {
        if let Some(status) = pod.status.as_mut() {
            status.nominated_node_name = None;
        }
    }

    // Update pod status with PodScheduled condition
    let scheduled_condition = kubernetes_rs_common::resources::PodCondition {
        condition_type: "PodScheduled".to_string(),
        status: "True".to_string(),
        last_probe_time: None,
        last_transition_time: Some(chrono::Utc::now()),
        reason: Some("Scheduled".to_string()),
        message: Some(format!("Successfully assigned to {}", node_name)),
        observed_generation: None,
    };

    if let Some(ref mut status) = pod.status {
        status.phase = Some(Phase::Pending);
        status.message = Some("Pod scheduled".to_string());
        // Add or update PodScheduled condition
        let conditions = status.conditions.get_or_insert_with(Vec::new);
        if let Some(existing) = conditions
            .iter_mut()
            .find(|c| c.condition_type == "PodScheduled")
        {
            *existing = scheduled_condition;
        } else {
            conditions.push(scheduled_condition);
        }
    } else {
        pod.status = Some(kubernetes_rs_common::resources::PodStatus {
            phase: Some(Phase::Pending),
            message: Some("Pod scheduled".to_string()),
            reason: None,
            host_ip: None,
            pod_ip: None,
            conditions: Some(vec![scheduled_condition]),
            container_statuses: None,
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            host_i_ps: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            ..Default::default()
        });
    }

    // Bind: storage mode writes the fully-mutated pod (spec.nodeName +
    // PodScheduled condition) in one update with a re-GET-on-conflict retry;
    // API mode POSTs the binding subresource (the only way to set the
    // immutable spec.nodeName) and PUTs the PodScheduled condition via the
    // status subresource. See `DataPlane::bind`.
    let ns = pod
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| "default".to_string());
    if let Some(api_cache) = api_cache {
        // `DefaultBinder.Bind` with an APICacher (default_binder.go:57-68):
        // queue the binding and wait for it. The binding subresource sets the
        // PodScheduled condition itself.
        let mut binding = kubernetes_rs_common::resources::Binding::new(
            pod.metadata.name.clone(),
            ns,
            kubernetes_rs_common::resources::binding::ObjectReference::new(node_name)
                .with_kind("Node"),
        );
        binding.metadata.uid = pod.metadata.uid.clone();
        let internal =
            |e: crate::call_queue::CallError| kubernetes_rs_common::Error::Internal(e.to_string());
        let on_finish = api_cache.bind_pod(binding).map_err(internal)?;
        crate::api_cache::ApiCache::wait_on_finish(api_cache.context(), on_finish)
            .await
            .map_err(internal)?;
    } else {
        data.bind(&ns, &pod, node_name).await?;
    }
    info!("Successfully bound pod to node {}", node_name);
    Ok(pod)
}

/// The scheduler's [`crate::fwk::Handle`]: the data plane's listers, and the
/// binder whose assume caches the volume listers feed.
struct CycleHandle<'a, S: Storage + Send + Sync + 'static> {
    data: &'a DataPlane<S>,
    binder: &'a std::sync::Mutex<crate::volume_assume::VolumeBinder>,
    claims: &'a crate::dra_allocated::ClaimTracker,
    slices: &'a crate::resource_slice_cache::ResourceSliceCache,
    /// `VolumeBindingArgs.BindTimeoutSeconds` and the poll interval of
    /// `BindPodVolumes`.
    bind_timeout: Duration,
    bind_poll: Duration,
    /// Storage mode's volume informers, once running.
    volumes: Option<&'a crate::data_plane::VolumeReflectors>,
    /// Storage mode's pod/node informers (`nodeLister`), once running.
    listers: Option<&'a crate::data_plane::StorageListers>,
    /// The scheduler's event recorder (`None` in API mode).
    recorder: Option<&'a EventRecorder<S>>,
    /// `Handle.APICacher()`, set under `SchedulerAsyncAPICalls`.
    api_cache: Option<crate::api_cache::ApiCache>,
}

impl<S: Storage + Send + Sync + 'static> CycleHandle<'_, S> {
    /// The binder's view of the cluster for a pod of namespace `ns`.
    fn binder_env(&self, pod: &Pod) -> crate::volume_bind::DataPlaneBinderEnv<'_, S> {
        crate::volume_bind::DataPlaneBinderEnv {
            binder: self.binder,
            data: self.data,
            volumes: self.volumes,
            listers: self.listers,
            namespace: pod
                .metadata
                .namespace
                .clone()
                .unwrap_or_else(|| "default".into()),
        }
    }
}

#[async_trait::async_trait]
impl<S: Storage + Send + Sync + 'static> crate::fwk::Handle for CycleHandle<'_, S> {
    async fn record_normal_event(&self, pod: &Pod, reason: &str, message: &str) {
        let component = crate::profile::pod_scheduler_name(pod);
        // `Eventf(pod, nil, v1.EventTypeNormal, reason, "Scheduling", msg)`
        // (dynamicresources.go).
        let action = "Scheduling";
        let regarding = pod_reference(pod);
        if let Some(recorder) = self.recorder {
            let details = kubernetes_rs_storage::EventDetails {
                action: Some(action.to_string()),
                reporting_component: Some(component.to_string()),
                reporting_instance: Some(reporting_instance(component)),
                related: None,
            };
            drop(recorder.event_with_details(
                &regarding,
                EventType::Normal,
                reason,
                message,
                &details,
            ));
        } else {
            self.data
                .emit_event_api(
                    component,
                    regarding,
                    None,
                    EventType::Normal,
                    reason,
                    Some(action),
                    message,
                    &reporting_instance(component),
                )
                .await;
        }
    }

    async fn update_resource_claim(
        &self,
        claim: &kubernetes_rs_common::resources::ResourceClaim,
    ) -> Result<kubernetes_rs_common::resources::ResourceClaim, crate::fwk::ClaimWriteError> {
        use crate::fwk::ClaimWriteError;
        let ns = claim.metadata.namespace.as_deref().unwrap_or("default");
        self.data
            .update_resource_claim(ns, &claim.metadata.name, claim)
            .await
            .map_err(|e| match e {
                kubernetes_rs_common::Error::Conflict(m) => ClaimWriteError::Conflict(m),
                e => ClaimWriteError::Other(e.to_string()),
            })
    }

    async fn update_resource_claim_status(
        &self,
        claim: &kubernetes_rs_common::resources::ResourceClaim,
    ) -> Result<kubernetes_rs_common::resources::ResourceClaim, crate::fwk::ClaimWriteError> {
        use crate::fwk::ClaimWriteError;
        let ns = claim.metadata.namespace.as_deref().unwrap_or("default");
        self.data
            .update_resource_claim_status(ns, &claim.metadata.name, claim)
            .await
            .map_err(|e| match e {
                kubernetes_rs_common::Error::Conflict(m) => ClaimWriteError::Conflict(m),
                e => ClaimWriteError::Other(e.to_string()),
            })
    }

    async fn bind_pod(&self, pod: &Pod, node_name: &str) -> Result<(), String> {
        bind_pod(self.data, self.api_cache.as_ref(), pod.clone(), node_name)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    async fn node_volume_limits_snapshot(
        &self,
    ) -> Result<crate::node_volume_limits::NodeVolumeLimitsSnapshot, String> {
        // `Filter` reads the informer caches, never the API (csi.go).
        if let Some(v) = self.volumes {
            return Ok(v.snapshot());
        }
        self.data
            .list_node_volume_limits_snapshot()
            .await
            .map_err(|e| e.to_string())
    }

    async fn resource_claim(
        &self,
        ns: &str,
        name: &str,
    ) -> Result<kubernetes_rs_common::resources::ResourceClaim, String> {
        self.data
            .get_resource_claim(ns, name)
            .await
            .map_err(|e| e.to_string())
    }

    async fn default_selector_inputs(
        &self,
        pod: &Pod,
    ) -> Result<crate::pod_topology_spread_score::DefaultSelectorInputs, String> {
        crate::pod_topology_spread_score::read_default_selector_inputs(self.data, pod)
            .await
            .map_err(|e| e.to_string())
    }

    fn volume_reserve(
        &self,
        state: &mut crate::volume_bind::VolumeBindingState,
        pod: &Pod,
        node_name: &str,
    ) -> Result<(), String> {
        let mut b = self.binder.lock().unwrap_or_else(|e| e.into_inner());
        crate::volume_bind::reserve(&mut b, state, pod, node_name)
    }

    async fn volume_pre_bind(
        &self,
        state: &mut crate::volume_bind::VolumeBindingState,
        pod: &Pod,
        node_name: &str,
    ) -> Result<(), String> {
        let env = self.binder_env(pod);
        crate::volume_bind::pre_bind(
            &env,
            state,
            pod,
            node_name,
            self.bind_timeout,
            self.bind_poll,
        )
        .await
    }

    fn volume_unreserve(
        &self,
        state: &crate::volume_bind::VolumeBindingState,
        pod: &Pod,
        node_name: &str,
    ) {
        crate::volume_bind::unreserve(&self.binder_env(pod), state, node_name);
    }

    async fn list_namespaces(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::Namespace>, String> {
        self.data.list_namespaces().await.map_err(|e| e.to_string())
    }

    fn claim_has_pending_allocation(&self, claim_uid: &str) -> bool {
        self.claims.claim_has_pending_allocation(claim_uid)
    }

    fn signal_claim_pending_allocation(
        &self,
        claim_uid: &str,
        claim: &kubernetes_rs_common::resources::ResourceClaim,
    ) {
        self.claims
            .signal_claim_pending_allocation(claim_uid, claim.clone());
    }

    fn remove_claim_pending_allocation(&self, claim_uid: &str) -> bool {
        self.claims.remove_claim_pending_allocation(claim_uid)
    }

    fn claims_pending_allocation(&self) -> Vec<kubernetes_rs_common::resources::ResourceClaim> {
        self.claims.pending_claims()
    }

    async fn device_class(
        &self,
        name: &str,
    ) -> Result<Option<kubernetes_rs_common::resources::dra::DeviceClass>, String> {
        match self.data.get_device_class(name).await {
            Ok(c) => Ok(Some(c)),
            Err(kubernetes_rs_common::Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    async fn resource_claims(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::ResourceClaim>, String> {
        self.data
            .list_resource_claims()
            .await
            .map_err(|e| e.to_string())
    }

    async fn list_all_allocated_devices(
        &self,
    ) -> Result<
        std::collections::HashSet<crate::dra_constraints::DeviceId>,
        crate::fwk::AllocatedDevicesError,
    > {
        // Scheduling starts after `WaitForCacheSync`; a cycle driven without
        // `start_informers` has no claim feed and lists instead.
        if self.claims.has_synced() {
            return self
                .claims
                .list_all_allocated_devices()
                .map_err(crate::fwk::AllocatedDevicesError::Concurrent);
        }
        let in_flight = self.claims.pending_claims();
        let claims = self
            .resource_claims()
            .await
            .map_err(crate::fwk::AllocatedDevicesError::List)?;
        Ok(crate::dra_allocated::list_all_allocated_devices(
            &claims, &in_flight,
        ))
    }

    fn assume_claim_after_api_call(&self, claim: &kubernetes_rs_common::resources::ResourceClaim) {
        // This can fail, but only for reasons that are okay (concurrent
        // delete or update).
        if let Err(e) = self.claims.assume_claim_after_api_call(claim) {
            tracing::debug!(error = %e, "Claim not stored in assume cache");
        }
    }

    fn assumed_claim_restore(&self, namespace: &str, name: &str) {
        self.claims.assumed_claim_restore(namespace, name);
    }

    async fn resource_slices(
        &self,
    ) -> Result<Vec<kubernetes_rs_common::resources::ResourceSlice>, String> {
        // `ListPatchedResourceSlices` reads the informer store; only a
        // scheduler whose informers were not started lists.
        if let Some(slices) = self.slices.list() {
            return Ok(slices);
        }
        let mut slices: Vec<kubernetes_rs_common::resources::ResourceSlice> = self
            .data
            .list_resource_slices()
            .await
            .map_err(|e| e.to_string())?;
        if kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::DRADeviceTaintRules,
        ) {
            let rules: Vec<kubernetes_rs_common::resources::devicetaintrule::DeviceTaintRule> =
                self.data
                    .list_device_taint_rules()
                    .await
                    .map_err(|e| e.to_string())?;
            for slice in &mut slices {
                if let Some(patched) =
                    crate::device_taint_rules::apply_device_taint_rules(slice, &rules)
                {
                    *slice = patched;
                }
            }
        }
        Ok(slices)
    }

    async fn volume_binding_snapshot(
        &self,
        ns: &str,
    ) -> Result<volume_binding::VolumeSnapshot, String> {
        let snap = self
            .data
            .volume_snapshot(self.volumes, ns)
            .await
            .map_err(|e| e.to_string())?;
        // Feed the assume caches (the informer feed upstream).
        self.binder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sync_namespace(ns, &snap);
        Ok(snap)
    }
}

/// `getLowerPriorityNominatedPods` (preemption.go:746-761): the pods nominated
/// to `node_name` with a lower priority than `pod`.
fn get_lower_priority_nominated_pods(
    queue: &PriorityQueue,
    pod: &Pod,
    node_name: &str,
) -> Vec<Pod> {
    let priority = pod.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);
    queue
        .nominated_pods_for_node(node_name)
        .into_iter()
        .filter(|p| p.spec.as_ref().and_then(|s| s.priority).unwrap_or(0) < priority)
        .collect()
}

/// What `RunPostFilterPlugins` leaves to do with the pod
/// (`PostFilterResult.NominatingInfo`, schedule_one.go:175-189).
#[derive(Debug, Clone)]
pub enum PostFilterOutcome {
    /// Evict these victims on this node and nominate it (`ModeOverride`, node).
    Preempt(String, Vec<Pod>),
    /// Nominate this node with nothing to evict: a plugin's `ModeOverride`
    /// result that is not DefaultPreemption's.
    Nominate(String),
    /// Nil result: the pod is not eligible or must wait for a preemption it
    /// already made; the nomination stays as it is (`ModeNoop`).
    Wait,
    /// `clearNominatedNode` (`ModeOverride`, ""): preemption cannot help, so
    /// the pod's `nominatedNodeName` is dropped.
    ClearNomination,
}

impl PostFilterOutcome {
    /// What a plugin's `PostFilterResult` asks for; `None` for `ModeNoop`.
    fn from_result(result: NominatingInfo) -> Option<Self> {
        match NominatingInfo::mode(Some(&result)) {
            NominatingMode::Noop => None,
            NominatingMode::Override if result.nominated_node_name.is_empty() => {
                Some(Self::ClearNomination)
            }
            NominatingMode::Override => Some(Self::Nominate(result.nominated_node_name)),
        }
    }
}

#[cfg(test)]
mod abort_on_drop_tests {
    use super::AbortOnDrop;

    /// The SIGUSR2 listener task ends with the `run` future that owns it
    /// (`ListenForSignal` stops on `ctx.Done()`, debugger.go:60-62).
    #[tokio::test]
    async fn dropping_the_guard_cancels_the_task() {
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            // Held until the task is aborted; the sender is dropped with it.
            let _tx = tx;
            std::future::pending::<()>().await;
        });
        let guard = AbortOnDrop(handle);
        drop(guard);
        // The task's sender is dropped on abort, which closes the channel.
        assert!(rx.await.is_err());
    }
}

/// `ref.GetReference` (client-go/tools/reference/ref.go:38-102) of a Pod, as
/// `recorderImpl.Eventf` takes it of its `regarding` and `related` objects.
fn pod_reference(pod: &Pod) -> ObjectReference {
    ObjectReference {
        kind: Some("Pod".to_string()),
        namespace: pod.metadata.namespace.clone(),
        name: Some(pod.metadata.name.clone()),
        uid: Some(pod.metadata.uid.clone()),
        api_version: Some("v1".to_string()),
        resource_version: pod.metadata.resource_version.clone(),
        field_path: None,
    }
}

/// The `action` argument of the scheduler's `Eventf` calls: `Scheduled` ->
/// "Binding" (schedule_one.go:1019), `FailedScheduling` -> "Scheduling"
/// (:402, :1113), `Preempted` -> "Preempting" (preemption.go:216).
fn event_action(reason: &str) -> Option<&'static str> {
    match reason {
        "Scheduled" => Some("Binding"),
        "FailedScheduling" => Some("Scheduling"),
        "Preempted" => Some("Preempting"),
        _ => None,
    }
}

/// `truncateMessage` (pkg/scheduler/schedule_one.go:1126): a note is at most
/// `NoteLengthLimit` bytes, or events.k8s.io/v1 rejects the event. The cut
/// stays on a character boundary.
fn truncate_message(message: &str) -> std::borrow::Cow<'_, str> {
    const MAX: usize = 1024;
    const SUFFIX: &str = " ...";
    if message.len() <= MAX {
        return message.into();
    }
    let mut end = MAX - SUFFIX.len();
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{SUFFIX}", &message[..end]).into()
}

/// `reportingInstance := reportingController + "-" + hostname`
/// (client-go/tools/events/event_broadcaster.go:166); `os.Hostname()` errors
/// give an empty hostname.
fn reporting_instance(component: &str) -> String {
    let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|h| h.trim().to_string())
        .unwrap_or_default();
    format!("{component}-{hostname}")
}

#[cfg(test)]
mod event_action_tests {
    use super::*;

    #[test]
    fn truncate_message_fits_the_note_limit() {
        assert_eq!(truncate_message("short"), "short");
        let long = "é".repeat(600);
        let got = truncate_message(&long);
        assert!(got.len() <= 1024 && got.ends_with(" ..."), "{}", got.len());
    }

    /// `Eventf` refers to its objects with `ref.GetReference` (client-go/
    /// tools/reference/ref.go), which keeps the `resourceVersion`; the API
    /// mode events must carry it as the storage mode ones do.
    #[tokio::test]
    async fn api_mode_events_refer_to_the_pods_resource_version() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut request = String::new();
            let mut buf = [0u8; 4096];
            // The body is the last thing sent: read up to its closing brace.
            while !(request.contains("\r\n\r\n{") && request.ends_with('}')) {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                request.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            let reply = "HTTP/1.1 201 Created\r\ncontent-type: application/json\r\n\
                         content-length: 2\r\n\r\n{}";
            sock.write_all(reply.as_bytes()).await.unwrap();
            tx.send(request).unwrap();
        });
        let client =
            kubernetes_rs_client::http::ApiClient::new(&format!("http://{addr}"), true, None)
                .unwrap();
        let scheduler = Scheduler::new_api_with_profiles(
            crate::data_plane::ApiBackend::new(Arc::new(client)),
            1,
            crate::profile::Map::new_map(vec![crate::profile::Profile::named("default-scheduler")])
                .unwrap(),
        );
        let pod = |name: &str, rv: &str| -> Pod {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "namespace": "ns", "uid": name, "resourceVersion": rv}
            }))
            .unwrap()
        };
        let (preemptor, victim) = (pod("preemptor", "41"), pod("victim", "42"));
        scheduler
            .emit_pod_event_from(
                &preemptor,
                &victim,
                Some(&preemptor),
                EventType::Normal,
                "Preempted",
                "m",
            )
            .await;
        let request = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("an event POST")
            .unwrap();
        let (_, body) = request.split_once("\r\n\r\n").unwrap();
        let event: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(event["regarding"]["resourceVersion"], "42", "{event}");
        assert_eq!(event["related"]["resourceVersion"], "41", "{event}");
    }

    /// `GetReference` copies the namespace; only the Event's own namespace
    /// falls back to `default` (`makeEvent`).
    #[test]
    fn pod_reference_keeps_an_absent_namespace() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p"}
        }))
        .unwrap();
        assert_eq!(pod_reference(&pod).namespace, None);
    }

    #[test]
    fn actions_match_upstream_eventf_calls() {
        assert_eq!(event_action("Scheduled"), Some("Binding"));
        assert_eq!(event_action("FailedScheduling"), Some("Scheduling"));
        assert_eq!(event_action("Preempted"), Some("Preempting"));
        assert_eq!(event_action("Other"), None);
        assert!(reporting_instance("default-scheduler").starts_with("default-scheduler-"));
    }
}
