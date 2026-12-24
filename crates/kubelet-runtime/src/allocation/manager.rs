//! The allocation manager's checkpointed-state half.
//!
//! Port of `pkg/kubelet/allocation/allocation_manager.go` (release-1.35):
//! `allocatedPodsStateFile`, `NewManager` / `newStateImpl` (:142-190),
//! `NewInMemoryManager`, `GetContainerResourceAllocation`,
//! `GetPodLevelResourceAllocation`, `UpdatePodFromAllocation` /
//! `updatePodFromAllocation`, `SetAllocatedResources` / `allocationFromPod`,
//! `RemovePod` and `RemoveOrphanedPods` (:421-560).
//!
//! The pending-resize queue and the resize flow: `PushPendingResize` /
//! `HasPendingResizes` / `RetryPendingResizes` / `Run` and
//! `handlePodResourcesResize` (:246-400, :563-648). These need injected
//! collaborators — the status manager, the event sink, the pod-sync trigger,
//! the active-pods provider, the UID lookup and a swap-behavior probe — so
//! the kubelet.rs wiring (which supplies the real ones) is a separate task.
//! Feature gates are read once at construction into [`Gates`] instead of
//! from the process-wide gate on each call, so tests can pick them;
//! production builds them with [`Gates::from_feature_gates`].

use crate::allocation::resize_metrics::{POD_DEFERRED_ACCEPTED_RESIZES, POD_INFEASIBLE_RESIZES};
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::{self, ResourceList};
use kubernetes_rs_common::resources::pod::ContainerResizePolicy;
use kubernetes_rs_common::resources::{Container, EventType, Pod};
use kubernetes_rs_common::types::ResourceRequirements as PodRR;

use super::resize_status::{conditions_lists_semantically_equal, ResizeConditionManager};
use super::state::{
    NoopStateCheckpoint, PodResourceInfo, ResourceRequirements, State, StateCheckpoint, StateError,
    StateMemory,
};
use crate::cri_runtime::runtime::is_restartable_init_container;
use crate::events::{self, EventSink};
use crate::lifecycle_predicate::{is_static_pod, PodAdmitAttributes, PodAdmitResult};
use crate::podcertificate::tokio_util_cancel::Token;

/// `allocatedPodsStateFile`.
pub const ALLOCATED_PODS_STATE_FILE: &str = "allocated_pods_state";

/// The feature gates the manager reads.
#[derive(Debug, Clone, Copy)]
pub struct Gates {
    /// `features.InPlacePodVerticalScaling` (GA in 1.35).
    pub in_place_pod_vertical_scaling: bool,
    /// `features.InPlacePodLevelResourcesVerticalScaling` (Alpha in 1.35).
    pub in_place_pod_level_resources_vertical_scaling: bool,
}

impl Gates {
    pub fn from_feature_gates() -> Self {
        use kubernetes_rs_common::feature_gates as fg;
        Self {
            in_place_pod_vertical_scaling: fg::gate_enabled("InPlacePodVerticalScaling")
                .unwrap_or(false),
            in_place_pod_level_resources_vertical_scaling: fg::enabled(
                fg::Feature::InPlacePodLevelResourcesVerticalScaling,
            ),
        }
    }
}

/// `v1.ResourceRequirements` to the state's canonical form (nil and empty
/// maps are equal, as under `apiequality.Semantic`).
pub fn to_state_resources(rr: &PodRR) -> ResourceRequirements {
    let canon =
        |m: &Option<std::collections::HashMap<String, String>>| -> BTreeMap<String, String> {
            m.iter()
                .flatten()
                .map(|(k, v)| {
                    let v = kubernetes_rs_common::quantity::Quantity::parse(v)
                        .map(|q| q.canonical_string())
                        .unwrap_or_else(|_| v.clone());
                    (k.clone(), v)
                })
                .collect()
        };
    ResourceRequirements {
        limits: canon(&rr.limits),
        requests: canon(&rr.requests),
        claims: rr
            .claims
            .iter()
            .flatten()
            .filter_map(|c| serde_json::to_value(c).ok())
            .collect(),
    }
}

fn from_state_resources(rr: &ResourceRequirements) -> PodRR {
    let map = |m: &BTreeMap<String, String>| {
        (!m.is_empty()).then(|| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
    };
    PodRR {
        limits: map(&rr.limits),
        requests: map(&rr.requests),
        claims: (!rr.claims.is_empty()).then(|| {
            rr.claims
                .iter()
                .filter_map(|c| serde_json::from_value(c.clone()).ok())
                .collect()
        }),
    }
}

fn container_state_resources(rr: &Option<PodRR>) -> ResourceRequirements {
    rr.as_ref().map(to_state_resources).unwrap_or_default()
}

/// `allocationFromPod`.
pub fn allocation_from_pod(pod: &Pod, gates: &Gates) -> PodResourceInfo {
    let mut alloc = PodResourceInfo::default();
    let spec = pod.spec.as_ref();
    if gates.in_place_pod_level_resources_vertical_scaling {
        if let Some(r) = spec.and_then(|s| s.resources.as_ref()) {
            alloc.pod_level_resources = Some(to_state_resources(r));
        }
    }
    for c in spec.map(|s| s.containers.as_slice()).unwrap_or_default() {
        alloc
            .container_resources
            .insert(c.name.clone(), container_state_resources(&c.resources));
    }
    for c in spec
        .and_then(|s| s.init_containers.as_deref())
        .unwrap_or_default()
    {
        if is_restartable_init_container(c) {
            alloc
                .container_resources
                .insert(c.name.clone(), container_state_resources(&c.resources));
        }
    }
    alloc
}

/// `updatePodFromAllocation`: the pod with its resources overwritten by the
/// allocation, and whether anything changed. Clones the pod only when needed.
pub fn update_pod_from_allocation(
    pod: &Pod,
    allocated: &PodResourceInfo,
    gates: &Gates,
) -> (Pod, bool) {
    let mut out: Option<Pod> = None;
    if gates.in_place_pod_level_resources_vertical_scaling {
        let cur = pod
            .spec
            .as_ref()
            .and_then(|s| s.resources.as_ref())
            .map(to_state_resources);
        if cur != allocated.pod_level_resources {
            let mut p = pod.clone();
            if let Some(s) = p.spec.as_mut() {
                s.resources = allocated
                    .pod_level_resources
                    .as_ref()
                    .map(from_state_resources);
            }
            out = Some(p);
        }
    }
    let Some(spec) = pod.spec.as_ref() else {
        return (out.unwrap_or_else(|| pod.clone()), false);
    };
    let differs = |name: &str, res: &Option<PodRR>| -> Option<PodRR> {
        let alloc = allocated.container_resources.get(name)?;
        (container_state_resources(res) != *alloc).then(|| from_state_resources(alloc))
    };
    // Compute the updates against the original spec, apply to the copy.
    let mut updates: Vec<(bool, usize, PodRR)> = Vec::new();
    for (i, c) in spec.containers.iter().enumerate() {
        if let Some(a) = differs(&c.name, &c.resources) {
            updates.push((false, i, a));
        }
    }
    for (i, c) in spec.init_containers.iter().flatten().enumerate() {
        if let Some(a) = differs(&c.name, &c.resources) {
            updates.push((true, i, a));
        }
    }
    if !updates.is_empty() {
        let p = out.get_or_insert_with(|| pod.clone());
        if let Some(s) = p.spec.as_mut() {
            for (init, i, a) in updates {
                if init {
                    if let Some(c) = s.init_containers.as_mut().and_then(|v| v.get_mut(i)) {
                        c.resources = Some(a);
                    }
                } else if let Some(c) = s.containers.get_mut(i) {
                    c.resources = Some(a);
                }
            }
        }
    }
    match out {
        Some(p) => (p, true),
        None => (pod.clone(), false),
    }
}

/// `lifecycle.PodAdmitHandler`.
pub trait PodAdmitHandler: Send + Sync {
    fn admit(&self, attrs: &PodAdmitAttributes<'_>) -> PodAdmitResult;
}

/// `cpumanager.PolicyStatic`.
pub const CPU_MANAGER_POLICY_STATIC: &str = "static";
/// `memorymanager.PolicyTypeStatic`.
pub const MEMORY_MANAGER_POLICY_STATIC: &str = "Static";
/// `v1.PodReasonInfeasible` / `v1.PodReasonDeferred`.
pub const POD_REASON_INFEASIBLE: &str = "Infeasible";
pub const POD_REASON_DEFERRED: &str = "Deferred";

/// `initialRetryDelay` (allocation_manager.go:60).
pub const INITIAL_RETRY_DELAY_SECS: u64 = 30;
/// `retryDelay`.
pub const RETRY_DELAY_SECS: u64 = 3 * 60;
/// `TriggerReasonPodResized`: metric label for the `pod_resized` retry.
pub const TRIGGER_REASON_POD_RESIZED: &str = "pod_resized";
/// `TriggerReasonPodUpdated`.
pub const TRIGGER_REASON_POD_UPDATED: &str = "pod_updated";
/// `TriggerReasonPodsAdded`.
pub const TRIGGER_REASON_PODS_ADDED: &str = "pods_added";
/// `TriggerReasonPodsRemoved`.
pub const TRIGGER_REASON_PODS_REMOVED: &str = "pods_removed";
/// `triggerReasonPeriodic`.
pub const TRIGGER_REASON_PERIODIC: &str = "periodic_retry";

/// `kubetypes.SwapBehavior` (types/constants.go:34-39).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SwapBehavior {
    /// No swap (or an unwired probe — see [`ResizeDeps`]).
    #[default]
    NoSwap,
    LimitedSwap,
}

/// Optional callbacks injected into [`ResizeDeps`].
type PodSyncFn = Option<Arc<dyn Fn(&Pod) + Send + Sync>>;
type PodByUidFn = Option<Arc<dyn Fn(&str) -> Option<Pod> + Send + Sync>>;
type SwapBehaviorFn = Option<Arc<dyn Fn(&Pod, &Container) -> SwapBehavior + Send + Sync>>;
type ActivePodsFn = Option<Arc<dyn Fn() -> Vec<Pod> + Send + Sync>>;
type SourcesReadyFn = Option<Arc<dyn Fn() -> bool + Send + Sync>>;

/// The injected collaborators `handlePodResourcesResize` and
/// `retryPendingResizes` drive. Everything is optional so that the manager can
/// be built in tests; the caller (kubelet) wires the real ones. A missing
/// dependency degrades the effect of the affected method (see each method's
/// docs) rather than panicking.
#[derive(Clone, Default)]
pub struct ResizeDeps {
    /// `statusManager` — required by `handlePodResourcesResize` and
    /// `sortPendingResizes` (via the pending-condition times).
    pub status_manager: Option<Arc<dyn ResizeConditionManager>>,
    /// `recorder` — a sink for resize events.
    pub recorder: Option<Arc<dyn EventSink>>,
    /// `triggerPodSync` — called after a successful resize or when the resize
    /// status changed, to flush the pod's status.
    pub trigger_pod_sync: PodSyncFn,
    /// `getActivePods` — required by `handlePodResourcesResize`.
    pub get_active_pods: ActivePodsFn,
    /// `getPodByUID` — required by the pending-resize queue methods.
    pub get_pod_by_uid: PodByUidFn,
    /// `sourcesReady.AllReady()` — when wired and false, the periodic retry
    /// skips the pass entirely.
    pub sources_ready: SourcesReadyFn,
    /// `runtime.GetContainerSwapBehavior(pod, container)`.
    pub swap_behavior: SwapBehaviorFn,
}

/// What `canResizePod` reads from `cm.NodeConfig` (`CPUManagerPolicy`,
/// `MemoryManagerPolicy`), `nodeAllocatableAbsolute` and the feature gates
/// `InPlacePodVerticalScalingExclusiveCPUs`,
/// `InPlacePodVerticalScalingExclusiveMemory` and `MemoryManager`.
#[derive(Debug, Clone, Default)]
pub struct ResizeConfig {
    pub cpu_manager_policy: String,
    pub memory_manager_policy: String,
    /// `nodeAllocatableAbsolute`.
    pub node_allocatable_absolute: ResourceList,
    pub in_place_pod_vertical_scaling_exclusive_cpus: bool,
    pub in_place_pod_vertical_scaling_exclusive_memory: bool,
    pub memory_manager: bool,
}

/// The state-backed part of upstream's `manager`, with `AddPod` and
/// `canAdmitPod` / `canResizePod`.
pub struct Manager {
    allocated: Arc<dyn State>,
    gates: Gates,
    /// `allocationMutex`: serialises `AddPod`.
    allocation_mutex: Mutex<()>,
    /// `admitHandlers`.
    admit_handlers: Vec<Arc<dyn PodAdmitHandler>>,
    resize: ResizeConfig,
    /// `podsWithPendingResizes`: the pending-resize queue, kept sorted at
    /// push time. Sorted via `sortPendingResizes`, which drops pods that
    /// disappear.
    pending_resizes: Mutex<Vec<String>>,
    /// Injected collaborators (see [`ResizeDeps`]).
    deps: Mutex<ResizeDeps>,
    /// Guards against two retries running at once (upstream serialises with
    /// `allocationMutex`, which we cannot hold across `.await`).
    retry_in_progress: AtomicBool,
    /// UIDs pushed (including duplicates of already-queued UIDs) while a
    /// retry pass is in flight. Upstream's `PushPendingResize` blocks on
    /// `allocationMutex` until `retryPendingResizes` is done, so a push can
    /// never vanish behind a pass; here the pass awaits without the lock, so
    /// those pushes are recorded and re-queued when the pass finishes.
    /// Always locked after `pending_resizes`.
    requeued_during_retry: Mutex<HashSet<String>>,
}

/// Clears `retry_in_progress` on drop, so a retry future that is cancelled
/// at an `.await` (task abort, `select!` branch dropped) does not wedge
/// every later retry. Rust-specific: Go has no future cancellation.
struct RetryGuard<'a>(&'a AtomicBool);

impl<'a> RetryGuard<'a> {
    fn acquire(flag: &'a AtomicBool) -> Option<Self> {
        (!flag.swap(true, AtomicOrdering::SeqCst)).then_some(Self(flag))
    }
}

impl Drop for RetryGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, AtomicOrdering::SeqCst);
    }
}

impl Manager {
    /// `features.InPlacePodVerticalScaling`, as read at construction.
    pub fn in_place_pod_vertical_scaling_enabled(&self) -> bool {
        self.gates.in_place_pod_vertical_scaling
    }

    /// `NewManager`'s state creation (`newStateImpl`): a no-op state without
    /// InPlacePodVerticalScaling, otherwise the checkpoint in
    /// `checkpoint_directory`. A checkpoint that cannot be initialised is a
    /// critical, non-recoverable failure upstream (`panic`), so it is here.
    pub fn new(checkpoint_directory: &Path, gates: Gates) -> Self {
        match Self::try_new(checkpoint_directory, gates) {
            Ok(m) => m,
            Err(e) => panic!(
                "Failed to initialize allocation checkpoint manager (checkpointPath {:?}): {e}",
                checkpoint_directory.join(ALLOCATED_PODS_STATE_FILE)
            ),
        }
    }

    /// [`Manager::new`] returning the checkpoint failure to the caller, so a
    /// kubelet constructor can fail startup with an error instead of a panic.
    pub fn try_new(checkpoint_directory: &Path, gates: Gates) -> Result<Self, String> {
        let allocated: Arc<dyn State> = if !gates.in_place_pod_vertical_scaling {
            Arc::new(NoopStateCheckpoint)
        } else {
            Arc::new(StateCheckpoint::new(
                checkpoint_directory,
                ALLOCATED_PODS_STATE_FILE,
            )?)
        };
        Ok(Self::with_state(allocated, gates))
    }

    fn with_state(allocated: Arc<dyn State>, gates: Gates) -> Self {
        Self {
            allocated,
            gates,
            allocation_mutex: Mutex::new(()),
            admit_handlers: Vec::new(),
            resize: ResizeConfig::default(),
            pending_resizes: Mutex::new(Vec::new()),
            deps: Mutex::new(ResizeDeps::default()),
            retry_in_progress: AtomicBool::new(false),
            requeued_during_retry: Mutex::new(HashSet::new()),
        }
    }

    /// `NewInMemoryManager`'s state: nothing persisted.
    pub fn new_in_memory(gates: Gates) -> Self {
        Self::with_state(Arc::new(StateMemory::new(None)), gates)
    }

    /// `AddPodAdmitHandlers`.
    pub fn add_pod_admit_handlers(&mut self, handlers: Vec<Arc<dyn PodAdmitHandler>>) {
        self.admit_handlers = handlers;
    }

    /// Sets the node configuration `canResizePod` reads.
    pub fn set_resize_config(&mut self, config: ResizeConfig) {
        self.resize = config;
    }

    /// Injects the collaborators `handlePodResourcesResize` and
    /// `retryPendingResizes` drive. Unwired fields degrade the affected
    /// method (see docs on each method).
    pub fn set_resize_dependencies(&mut self, deps: ResizeDeps) {
        *self.deps.lock().unwrap_or_else(|e| e.into_inner()) = deps;
    }

    /// `PushPendingResize` (:290-300): queue the pod for later reevaluation.
    /// Duplicates are dropped in place; the queue is re-sorted on every push.
    pub fn push_pending_resize(&self, uid: &str) {
        let mut guard = self
            .pending_resizes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.retry_in_progress.load(AtomicOrdering::SeqCst) {
            // Even when already queued: the in-flight pass may be about to
            // classify (and drop) this UID against the previous pod spec.
            self.requeued_during_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(uid.to_string());
        }
        if guard.iter().any(|u| u == uid) {
            return;
        }
        guard.push(uid.to_string());
        self.sort_pending_resizes(&mut guard);
    }

    /// `HasPendingResizes` (:412).
    pub fn has_pending_resizes(&self) -> bool {
        !self
            .pending_resizes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// The current pending-resize queue, in sorted order.
    ///
    /// `#[doc(hidden)]` test accessors: mirror upstream's private-field
    /// test access (`allocation_manager.go` tests read the field directly).
    #[doc(hidden)]
    pub fn pending_uids(&self) -> Vec<String> {
        self.pending_resizes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Drops every queued pending resize without re-sorting.
    ///
    /// Test-only, mirrors upstream's empty-queue test setups.
    #[doc(hidden)]
    pub fn clear_pending_resizes(&self) {
        *self
            .pending_resizes
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Vec::new();
    }

    /// `sortPendingResizes` (:302-365): resolve every queued UID against
    /// `get_pod_by_uid` (dropping unknown pods), sort the pods by
    /// increasing request growth, priority, QoS class and pending age, and
    /// write the remaining UIDs back. Without a `get_pod_by_uid` there is
    /// nothing to resolve against, so the queue is kept as-is.
    fn sort_pending_resizes(&self, uids: &mut Vec<String>) {
        let deps = self.deps.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(get_pod_by_uid) = deps.get_pod_by_uid.clone() else {
            return;
        };
        let mut pods: Vec<Pod> = Vec::new();
        for uid in uids.drain(..) {
            match get_pod_by_uid(&uid) {
                Some(pod) => pods.push(pod),
                None => {
                    tracing::debug!(pod_uid = %uid, "Pod not found; removing from pending resizes")
                }
            }
        }
        pods.sort_by(|first, second| {
            let first_increasing = self.is_resize_increasing_requests(first);
            let second_increasing = self.is_resize_increasing_requests(second);
            // Non-increasing requests first (these resizes are expected to always succeed).
            // Upstream returns Less whenever the first is non-increasing, even
            // when both are; that is not a total order (Rust's sort may panic
            // on it), so ties fall through to the remaining keys.
            if first_increasing != second_increasing {
                return first_increasing.cmp(&second_increasing);
            }
            // Second: higher PriorityClass first.
            let first_priority = first.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);
            let second_priority = second.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);
            if first_priority > second_priority {
                return std::cmp::Ordering::Less;
            }
            if second_priority > first_priority {
                return std::cmp::Ordering::Greater;
            }
            // Third: Guaranteed first.
            let first_qos = get_pod_qos(first);
            let second_qos = get_pod_qos(second);
            if first_qos == QoSClass::Guaranteed && second_qos != QoSClass::Guaranteed {
                return std::cmp::Ordering::Less;
            }
            if second_qos == QoSClass::Guaranteed && first_qos != QoSClass::Guaranteed {
                return std::cmp::Ordering::Greater;
            }
            // Last: the resize that has been pending longer sorts first.
            let first_last = self.pending_last_transition_time(deps.status_manager.as_ref(), first);
            let second_last =
                self.pending_last_transition_time(deps.status_manager.as_ref(), second);
            // Upstream returns 1 when neither precedes the other (equal
            // times); a correct comparator returns Equal there. UID is the
            // deterministic final tie-break.
            match (first_last, second_last) {
                (None, None) => first.metadata.uid.cmp(&second.metadata.uid),
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => a
                    .cmp(&b)
                    .then_with(|| first.metadata.uid.cmp(&second.metadata.uid)),
            }
        });
        *uids = pods.iter().map(|p| p.metadata.uid.clone()).collect();
    }

    /// The `pending` condition's `lastTransitionTime` for the pod — the
    /// ordering key of `sortPendingResizes`' final tie-break.
    fn pending_last_transition_time(
        &self,
        status_manager: Option<&Arc<dyn ResizeConditionManager>>,
        pod: &Pod,
    ) -> Option<chrono::DateTime<chrono::Utc>> {
        let status_manager = status_manager?;
        status_manager
            .get_pod_resize_conditions(&pod.metadata.uid)
            .into_iter()
            .find(|c| c.condition_type == super::resize_status::POD_RESIZE_PENDING)
            .and_then(|c| c.last_transition_time)
    }

    /// `isResizeIncreasingRequests` (:376-386): whether any resource requests
    /// grow relative to the allocation. Both sides go through
    /// [`get_resource_request`], so they are compared on the same basis.
    fn is_resize_increasing_requests(&self, pod: &Pod) -> bool {
        let (allocated_pod, updated) = self.update_pod_from_allocation(pod);
        if !updated {
            return false;
        }
        get_resource_request(pod, "memory") > get_resource_request(&allocated_pod, "memory")
            || get_resource_request(pod, "cpu") > get_resource_request(&allocated_pod, "cpu")
    }

    /// `IsInPlacePodVerticalScalingAllowed` (features_linux.go:29-36). The gate
    /// is read from [`Gates`] at construction; the static-pod check rejects
    /// static pods (annotation other than `api`, or absent).
    fn is_in_place_pod_vertical_scaling_allowed(&self, pod: &Pod) -> (bool, String, String) {
        if !self.gates.in_place_pod_vertical_scaling {
            return (
                false,
                "InPlacePodVerticalScaling is disabled".into(),
                "feature_gate_off".into(),
            );
        }
        if is_static_pod(pod) {
            return (
                false,
                "In-place resize of static-pods is not supported".into(),
                "static_pod".into(),
            );
        }
        (true, String::new(), String::new())
    }

    /// [`Manager::is_in_place_pod_vertical_scaling_allowed`] for the actuation
    /// code (`IsInPlacePodVerticalScalingAllowed`, features_linux.go:29-36).
    pub fn is_in_place_pod_vertical_scaling_allowed_for(
        &self,
        pod: &Pod,
    ) -> (bool, String, String) {
        self.is_in_place_pod_vertical_scaling_allowed(pod)
    }

    /// `IsInPlacePodLevelResourcesVerticalScalingAllowed` (features_linux.go:39-46).
    fn is_in_place_pod_level_resources_vertical_scaling_allowed(&self) -> (bool, String, String) {
        if !self.gates.in_place_pod_level_resources_vertical_scaling {
            return (
                false,
                "InPlacePodLevelResourcesVerticalScaling is disabled".into(),
                "plr_feature_gate_off".into(),
            );
        }
        (true, String::new(), String::new())
    }

    /// `disallowResizeForSwappableContainers` (:623-648): whether any container
    /// whose memory request changes requires a swap behavior change.
    fn disallow_resize_for_swappable_containers(
        &self,
        desired_pod: &Pod,
        allocated_pod: &Pod,
    ) -> (bool, String) {
        if desired_pod.spec.is_none() || allocated_pod.spec.is_none() {
            return (false, String::new());
        }
        let deps = self.deps.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut allocated_containers: std::collections::HashMap<String, Container> =
            std::collections::HashMap::new();
        if let Some(spec) = allocated_pod.spec.as_ref() {
            for c in spec
                .containers
                .iter()
                .chain(spec.init_containers.iter().flatten())
            {
                allocated_containers.insert(c.name.clone(), c.clone());
            }
        }
        let Some(spec) = desired_pod.spec.as_ref() else {
            return (false, String::new());
        };
        for desired_container in spec
            .containers
            .iter()
            .chain(spec.init_containers.iter().flatten())
        {
            let Some(allocated_container) = allocated_containers.get(&desired_container.name)
            else {
                continue;
            };
            let orig_mem_request = request_quantity(desired_container.resources.as_ref(), "memory");
            let new_mem_request =
                request_quantity(allocated_container.resources.as_ref(), "memory");
            if !orig_mem_request.value_eq(&new_mem_request)
                && !Self::restartable_memory_resize_policy(
                    allocated_container.resize_policy.as_ref(),
                )
            {
                let (a_behavior, b_behavior) = match deps.swap_behavior.as_ref() {
                    Some(probe) => (
                        probe(desired_pod, desired_container),
                        probe(allocated_pod, allocated_container),
                    ),
                    None => (SwapBehavior::NoSwap, SwapBehavior::NoSwap),
                };
                if a_behavior != SwapBehavior::NoSwap || b_behavior != SwapBehavior::NoSwap {
                    return (
                        true,
                        "In-place resize of containers with swap is not supported.".to_string(),
                    );
                }
            }
        }
        (false, String::new())
    }

    /// `restartableMemoryResizePolicy` (:629-633): the first memory resize
    /// policy decides; a missing policy is not restartable.
    fn restartable_memory_resize_policy(policies: Option<&Vec<ContainerResizePolicy>>) -> bool {
        for policy in policies.into_iter().flatten() {
            if policy.resource_name == "memory" {
                return policy.restart_policy == "RestartContainer";
            }
        }
        false
    }

    /// `handlePodResourcesResize` (:563-620): the single place that decides
    /// whether a pending resize can proceed. Returns `(resizeAllocated, err)`;
    /// `Err` is a genuine state/persistence failure (the pod stays queued).
    /// Missing configuration is surfaced as `Err` rather than silently
    /// succeeding.
    pub async fn handle_pod_resources_resize(&self, pod: &Pod) -> Result<bool, String> {
        let deps = self.deps.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let uid = pod.metadata.uid.as_str();
        let generation = pod.metadata.generation.unwrap_or(0);

        let status_manager = deps.status_manager.clone().ok_or_else(|| {
            "allocation manager is not configured: status_manager is required".to_string()
        })?;

        let (allocated_pod, updated) = self.update_pod_from_allocation(pod);
        if !updated {
            // Desired resources == allocated resources; clear any pending condition.
            status_manager.clear_pod_resize_pending_condition(uid);
            return Ok(false);
        }
        let (allowed, msg, reason) = self.is_in_place_pod_vertical_scaling_allowed(pod);
        if !allowed {
            infeasible(&reason);
            status_manager.set_pod_resize_pending_condition(
                uid,
                POD_REASON_INFEASIBLE,
                &msg,
                generation,
            );
            return Ok(false);
        }
        let (swap_disallowed, swap_msg) =
            self.disallow_resize_for_swappable_containers(pod, &allocated_pod);
        if swap_disallowed {
            infeasible("swap_limitation");
            status_manager.set_pod_resize_pending_condition(
                uid,
                POD_REASON_INFEASIBLE,
                &swap_msg,
                generation,
            );
            return Ok(false);
        }
        let desired_resources = pod
            .spec
            .as_ref()
            .and_then(|s| s.resources.as_ref())
            .map(to_state_resources);
        let allocated_resources = allocated_pod
            .spec
            .as_ref()
            .and_then(|s| s.resources.as_ref())
            .map(to_state_resources);
        if desired_resources != allocated_resources {
            let (allowed, msg, reason) =
                self.is_in_place_pod_level_resources_vertical_scaling_allowed();
            if !allowed {
                infeasible(&reason);
                status_manager.set_pod_resize_pending_condition(
                    uid,
                    POD_REASON_INFEASIBLE,
                    &msg,
                    generation,
                );
                return Ok(false);
            }
        }

        let get_active_pods = deps.get_active_pods.clone().ok_or_else(|| {
            "allocation manager is not configured: get_active_pods is required".to_string()
        })?;

        let allocated_pods = self.get_allocated_pods(&get_active_pods());
        let (fit, reason, message) = self.can_resize_pod(&allocated_pods, pod);
        if fit {
            if let Err(e) = self.set_allocated_resources(pod) {
                return Err(format!("SetAllocatedResources failed: {e}"));
            }
            status_manager.clear_pod_resize_pending_condition(uid);
            status_manager.clear_pod_resize_in_progress_condition(uid);
            status_manager.set_pod_resize_in_progress_condition(uid, "", "", generation);
            let msg = events::pod_resize_started_msg(pod, generation);
            if let Some(sink) = deps.recorder.clone() {
                events::emit_resize_event(
                    sink.as_ref(),
                    pod,
                    EventType::Normal,
                    events::RESIZE_STARTED,
                    &msg,
                )
                .await;
            }
            return Ok(true);
        }

        if !reason.is_empty()
            && status_manager.set_pod_resize_pending_condition(uid, &reason, &message, generation)
        {
            let event_reason = if reason == POD_REASON_INFEASIBLE {
                events::RESIZE_INFEASIBLE
            } else {
                events::RESIZE_DEFERRED
            };
            let msg = events::pod_resize_pending_msg(pod, &reason, &message, generation);
            if let Some(sink) = deps.recorder.clone() {
                events::emit_resize_event(
                    sink.as_ref(),
                    pod,
                    EventType::Warning,
                    event_reason,
                    &msg,
                )
                .await;
            }
        }
        Ok(false)
    }

    /// `retryPendingResizes` (:246-290): retry every queued resize. Returns
    /// the successfully-resized pods. Skipped entirely when the sources are
    /// not ready; unknown UIDs are dropped. UIDs pushed while a pass is in
    /// flight are preserved.
    pub async fn retry_pending_resizes(&self, trigger: &str) -> Vec<Pod> {
        let Some(_guard) = RetryGuard::acquire(&self.retry_in_progress) else {
            return Vec::new();
        };
        self.retry_pending_resizes_inner(trigger).await
    }

    async fn retry_pending_resizes_inner(&self, trigger: &str) -> Vec<Pod> {
        let deps = self.deps.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let sources_ready = deps.sources_ready.as_ref().map(|f| f()).unwrap_or(true);
        if !sources_ready {
            tracing::debug!("Skipping evaluation of pending resizes; sources are not ready");
            return Vec::new();
        }
        let Some(get_pod_by_uid) = deps.get_pod_by_uid.clone() else {
            tracing::warn!(
                "allocation manager: get_pod_by_uid is not configured; skipping pending resizes"
            );
            return Vec::new();
        };
        let Some(status_manager) = deps.status_manager.clone() else {
            tracing::warn!(
                "allocation manager: status_manager is not configured; skipping pending resizes"
            );
            return Vec::new();
        };

        // Snapshot and reset the requeue record under the queue lock, so a
        // push is either in the snapshot or in the record.
        let uids: Vec<String> = {
            let guard = self
                .pending_resizes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.requeued_during_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear();
            guard.clone()
        };

        let mut new_pending = Vec::new();
        let mut successful = Vec::new();
        for uid in &uids {
            let Some(pod) = get_pod_by_uid(uid) else {
                tracing::debug!(pod_uid = %uid, "Pod not found; removing from pending resizes");
                continue;
            };
            let old_status = status_manager.get_pod_resize_conditions(uid);
            let is_deferred = status_manager.is_pod_resize_deferred(uid);

            let resize_allocated = match self.handle_pod_resources_resize(&pod).await {
                Ok(allocated) => allocated,
                Err(e) => {
                    tracing::error!(pod_uid = %uid, error = %e, "Failed to handle pod resources resize");
                    new_pending.push(uid.clone());
                    continue;
                }
            };

            if status_manager.is_pod_resize_deferred(uid) {
                tracing::debug!(pod = %pod.metadata.name, "Pod resize is deferred; will reevaluate later");
                new_pending.push(uid.clone());
            } else if status_manager.is_pod_resize_infeasible(uid) {
                tracing::debug!(pod = %pod.metadata.name, "Pod resize is infeasible");
            } else {
                tracing::debug!(pod = %pod.metadata.name, "Pod resize successfully allocated");
                successful.push(pod.clone());
                if is_deferred {
                    POD_DEFERRED_ACCEPTED_RESIZES
                        .with_label_values(&[trigger])
                        .inc();
                }
            }

            let new_status = status_manager.get_pod_resize_conditions(uid);
            if resize_allocated || !conditions_lists_semantically_equal(&old_status, &new_status) {
                if let Some(trigger_pod_sync) = deps.trigger_pod_sync.clone() {
                    trigger_pod_sync(&pod);
                }
            }
        }

        let mut guard = self
            .pending_resizes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut final_pending = new_pending.clone();
        // Re-queue every UID pushed while this pass was in flight, including
        // ones already in the snapshot: this pass evaluated the old spec.
        let requeued = std::mem::take(
            &mut *self
                .requeued_during_retry
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        for uid in requeued {
            if !final_pending.contains(&uid) {
                final_pending.push(uid);
            }
        }
        self.sort_pending_resizes(&mut final_pending);
        *guard = final_pending;
        successful
    }

    /// `Run` (:190-200): periodically retries pending resizes. The ticker
    /// interval is `INITIAL_RETRY_DELAY_SECS` until the sources are ready and
    /// `RETRY_DELAY_SECS` afterwards — upstream resets the ticker each tick,
    /// so we do the same with a local period. Warnings are logged at debug
    /// level.
    pub async fn run(self: Arc<Self>, cancel: Token) {
        let mut period = std::time::Duration::from_secs(INITIAL_RETRY_DELAY_SECS);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(period) => {
                    for successful in self.retry_pending_resizes(TRIGGER_REASON_PERIODIC).await {
                        tracing::info!(pod = %successful.metadata.name, "Successfully retried resize after timeout");
                    }
                    let ready = {
                        let deps = self.deps.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        deps.sources_ready.as_ref().map(|f| f()).unwrap_or(true)
                    };
                    period = std::time::Duration::from_secs(if ready {
                        RETRY_DELAY_SECS
                    } else {
                        INITIAL_RETRY_DELAY_SECS
                    });
                }
            }
        }
    }

    /// `GetContainerResourceAllocation`.
    pub fn get_container_resource_allocation(
        &self,
        pod_uid: &str,
        container_name: &str,
    ) -> Option<PodRR> {
        self.allocated
            .get_container_resources(pod_uid, container_name)
            .map(|r| from_state_resources(&r))
    }

    /// `GetPodLevelResourceAllocation`: `Some(None)` is a known pod without
    /// pod-level resources.
    pub fn get_pod_level_resource_allocation(&self, pod_uid: &str) -> Option<Option<PodRR>> {
        self.allocated
            .get_pod_level_resources(pod_uid)
            .map(|o| o.as_ref().map(from_state_resources))
    }

    /// `UpdatePodFromAllocation`: the updated (or original) pod and whether an
    /// allocation was stored for it.
    pub fn update_pod_from_allocation(&self, pod: &Pod) -> (Pod, bool) {
        match self.allocated.get_pod_resource_info(&pod.metadata.uid) {
            None => (pod.clone(), false),
            Some(a) => update_pod_from_allocation(pod, &a, &self.gates),
        }
    }

    /// Whether an allocation is stored for the pod at all.
    pub fn has_allocation(&self, uid: &str) -> bool {
        self.allocated.get_pod_resource_info(uid).is_some()
    }

    /// `SetAllocatedResources`: checkpoints the resources allocated to a pod.
    pub fn set_allocated_resources(&self, pod: &Pod) -> Result<(), StateError> {
        self.allocated
            .set_pod_resource_info(&pod.metadata.uid, allocation_from_pod(pod, &self.gates))
    }

    /// `RemovePod`.
    pub fn remove_pod(&self, uid: &str) {
        if let Err(e) = self.allocated.remove_pod(uid) {
            tracing::error!(pod_uid = uid, error = %e, "Failed to remove pod from allocation state");
        }
    }

    /// `RemoveOrphanedPods`.
    pub fn remove_orphaned_pods(&self, remaining_pods: &HashSet<String>) {
        self.allocated.remove_orphaned_pods(remaining_pods);
    }

    /// `AddPod` (allocation_manager.go:527-551): tests pod admissibility
    /// against the allocated resources (the checkpoint is the source of truth
    /// for cpu and memory after a kubelet restart) and, when admitted,
    /// checkpoints the pod's resources. Returns `(admit, reason, message)`.
    pub fn add_pod(&self, active_pods: &[Pod], pod: &Pod) -> (bool, String, String) {
        let _guard = self
            .allocation_mutex
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let pod = if self.gates.in_place_pod_vertical_scaling {
            self.update_pod_from_allocation(pod).0
        } else {
            pod.clone()
        };
        let allocated_pods = self.get_allocated_pods(active_pods);
        let (ok, reason, message) = self.can_admit_pod(&allocated_pods, &pod);
        if ok && self.gates.in_place_pod_vertical_scaling {
            // Checkpoint the resource values at which the Pod has been admitted or resized.
            if let Err(e) = self.set_allocated_resources(&pod) {
                tracing::error!(pod = %pod.metadata.name, error = %e, "SetPodAllocation failed");
            }
        }
        (ok, reason, message)
    }

    /// `getAllocatedPods` (:752-763): the active pods with their allocated
    /// resources (unchanged without InPlacePodVerticalScaling).
    pub fn get_allocated_pods(&self, active_pods: &[Pod]) -> Vec<Pod> {
        if !self.gates.in_place_pod_vertical_scaling {
            return active_pods.to_vec();
        }
        active_pods
            .iter()
            .map(|p| self.update_pod_from_allocation(p).0)
            .collect()
    }

    /// `canAdmitPod` (:668-686): the pod is rejected when any admit handler
    /// rejects it. `allocated_pods` are the pods already admitted, with their
    /// allocated resources; the pod being evaluated is filtered out.
    pub fn can_admit_pod(&self, allocated_pods: &[Pod], pod: &Pod) -> (bool, String, String) {
        let others: Vec<Pod> = allocated_pods
            .iter()
            .filter(|p| p.metadata.uid != pod.metadata.uid)
            .cloned()
            .collect();
        let attrs = PodAdmitAttributes {
            pod,
            other_pods: &others,
        };
        for handler in &self.admit_handlers {
            let result = handler.admit(&attrs);
            if !result.admit {
                tracing::info!(
                    pod_uid = %pod.metadata.uid, pod = %pod.metadata.name,
                    reason = %result.reason, message = %result.message,
                    "Pod admission denied"
                );
                return (false, result.reason, result.message);
            }
        }
        (true, String::new(), String::new())
    }

    /// `canResizePod` (:688-735): whether the requested resize is currently
    /// feasible. `pod` holds the desired (pre-allocated) spec. Returns
    /// `(fits, reason, message)`.
    pub fn can_resize_pod(&self, allocated_pods: &[Pod], pod: &Pod) -> (bool, String, String) {
        if get_pod_qos(pod) == QoSClass::Guaranteed {
            if !self.resize.in_place_pod_vertical_scaling_exclusive_cpus
                && self.resize.cpu_manager_policy == CPU_MANAGER_POLICY_STATIC
                && self.guaranteed_pod_resource_resize_required(pod, "cpu")
            {
                let msg = format!(
                    "Resize is infeasible for Guaranteed Pods alongside CPU Manager policy \"{CPU_MANAGER_POLICY_STATIC}\""
                );
                tracing::debug!(pod = %pod.metadata.name, "{msg}");
                infeasible("guaranteed_pod_cpu_manager_static_policy");
                return (false, POD_REASON_INFEASIBLE.into(), msg);
            }
            if self.resize.memory_manager
                && !self.resize.in_place_pod_vertical_scaling_exclusive_memory
                && self.resize.memory_manager_policy == MEMORY_MANAGER_POLICY_STATIC
                && self.guaranteed_pod_resource_resize_required(pod, "memory")
            {
                let msg = format!(
                    "Resize is infeasible for Guaranteed Pods alongside Memory Manager policy \"{MEMORY_MANAGER_POLICY_STATIC}\""
                );
                tracing::debug!(pod = %pod.metadata.name, "{msg}");
                infeasible("guaranteed_pod_memory_manager_static_policy");
                return (false, POD_REASON_INFEASIBLE.into(), msg);
            }
        }

        let available = |name: &str, milli: bool| -> i128 {
            self.resize
                .node_allocatable_absolute
                .get(name)
                .map(|q| if milli { q.milli_value() } else { q.value() })
                .unwrap_or(0)
        };
        let cpu_available = available("cpu", true);
        let mem_available = available("memory", false);
        let cpu_requests = get_resource_request(pod, "cpu");
        let mem_requests = get_resource_request(pod, "memory");
        if cpu_requests > cpu_available || mem_requests > mem_available {
            let msg = if mem_requests > mem_available {
                format!("memory, requested: {mem_requests}, capacity: {mem_available}")
            } else {
                format!("cpu, requested: {cpu_requests}, capacity: {cpu_available}")
            };
            let msg = format!("Node didn't have enough capacity: {msg}");
            tracing::debug!(pod = %pod.metadata.name, "{msg}");
            infeasible("insufficient_node_allocatable");
            return (false, POD_REASON_INFEASIBLE.into(), msg);
        }

        let (ok, fail_reason, fail_message) = self.can_admit_pod(allocated_pods, pod);
        if !ok {
            tracing::debug!(
                pod = %pod.metadata.name, reason = %fail_reason, message = %fail_message,
                "Resize cannot be accommodated"
            );
            return (false, POD_REASON_DEFERRED.into(), fail_message);
        }
        (true, String::new(), String::new())
    }

    /// `guaranteedPodResourceResizeRequired` (:737-750): whether a resizable
    /// container's requested `resource_name` differs from its allocation. For
    /// Guaranteed pods requests equal limits, so requests are sufficient.
    fn guaranteed_pod_resource_resize_required(&self, pod: &Pod, resource_name: &str) -> bool {
        let Some(spec) = &pod.spec else {
            return false;
        };
        let init = spec.init_containers.iter().flatten().map(|c| (c, true));
        let regular = spec.containers.iter().map(|c| (c, false));
        for (container, is_init) in init.chain(regular) {
            if !is_resizable_container(container, is_init) {
                continue;
            }
            let requested = request_quantity(container.resources.as_ref(), resource_name);
            let allocated = self
                .get_container_resource_allocation(&pod.metadata.uid, &container.name)
                .map(|rr| request_quantity(Some(&rr), resource_name))
                .unwrap_or_else(zero_quantity);
            if !requested.value_eq(&allocated) {
                return true;
            }
        }
        false
    }
}

fn zero_quantity() -> Quantity {
    Quantity::from_value(0, kubernetes_rs_common::quantity::Format::DecimalSI)
}

/// `Resources.Requests[name]`, the zero Quantity when absent.
pub fn request_quantity(rr: Option<&PodRR>, name: &str) -> Quantity {
    rr.and_then(|r| r.requests.as_ref())
        .and_then(|m| m.get(name))
        .and_then(|v| Quantity::parse(v.trim()).ok())
        .unwrap_or_else(zero_quantity)
}

/// `metrics.PodInfeasibleResizes.WithLabelValues(reason).Inc()`.
fn infeasible(reason_detail: &str) {
    POD_INFEASIBLE_RESIZES
        .with_label_values(&[reason_detail])
        .inc();
}

/// `IsResizableContainer` (:765-773): regular containers and restartable
/// (sidecar) init containers.
pub fn is_resizable_container(container: &Container, is_init_container: bool) -> bool {
    if is_init_container {
        is_restartable_init_container(container)
    } else {
        true
    }
}

/// `GetResourceRequest` (pkg/api/v1/resource/helpers.go:63-76) over
/// `GetResourceRequestQuantity` (:32-61): pod requests without overhead
/// (pod-level resources replace the container-level ones when set), overhead
/// added when the total is non-zero; cpu in milli-units, everything else in
/// units; `pods` is always 1.
pub fn get_resource_request(pod: &Pod, resource_name: &str) -> i128 {
    if resource_name == "pods" {
        return 1;
    }
    let spec = pod.spec.as_ref();
    let pod_level = spec
        .and_then(|s| s.resources.as_ref())
        .filter(|_| {
            kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::PodLevelResources,
            )
        })
        .filter(|r| {
            r.requests
                .iter()
                .chain(r.limits.iter())
                .flat_map(|m| m.keys())
                .any(|k| quota::is_supported_pod_level_resource(k))
        });
    let requests = match pod_level {
        Some(r) => r
            .requests
            .as_ref()
            .map(quota::parse_resource_list)
            .unwrap_or_default()
            .into_iter()
            .filter(|(k, _)| quota::is_supported_pod_level_resource(k))
            .collect::<ResourceList>(),
        None => quota::aggregate_container_resources(pod, true),
    };
    let mut quantity = requests
        .get(resource_name)
        .cloned()
        .unwrap_or_else(zero_quantity);
    if let Some(overhead) = spec
        .and_then(|s| s.overhead.as_ref())
        .and_then(|o| o.get(resource_name))
        .and_then(|v| Quantity::parse(v.trim()).ok())
    {
        if !quantity.is_zero() {
            if let Some(sum) = quantity.add(&overhead) {
                quantity = sum;
            }
        }
    }
    if resource_name == "cpu" {
        quantity.milli_value()
    } else {
        quantity.value()
    }
}
