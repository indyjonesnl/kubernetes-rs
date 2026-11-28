//! The allocation manager's checkpointed-state half.
//!
//! Port of `pkg/kubelet/allocation/allocation_manager.go` (release-1.35):
//! `allocatedPodsStateFile`, `NewManager` / `newStateImpl` (:142-190),
//! `NewInMemoryManager`, `GetContainerResourceAllocation`,
//! `GetPodLevelResourceAllocation`, `UpdatePodFromAllocation` /
//! `updatePodFromAllocation`, `SetAllocatedResources` / `allocationFromPod`,
//! `RemovePod` and `RemoveOrphanedPods` (:421-560).
//!
//! The rest of upstream's manager (admit handlers, `AddPod`, the pending
//! resize queue and `handlePodResourcesResize`) and the kubelet.rs wiring are
//! separate tasks (kubelet-P1-09c, -09d). Feature gates are read once at
//! construction into [`Gates`] instead of from the process-wide gate on each
//! call, so tests can pick them; production builds them with
//! [`Gates::from_feature_gates`].

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use kubernetes_rs_common::qos::{get_pod_qos, QoSClass};
use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::{self, ResourceList};
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_common::types::ResourceRequirements as PodRR;

use super::state::{
    NoopStateCheckpoint, PodResourceInfo, ResourceRequirements, State, StateCheckpoint, StateError,
    StateMemory,
};
use crate::cri_runtime::runtime::is_restartable_init_container;
use crate::lifecycle_predicate::{PodAdmitAttributes, PodAdmitResult};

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
    allocation_mutex: std::sync::Mutex<()>,
    /// `admitHandlers`.
    admit_handlers: Vec<Arc<dyn PodAdmitHandler>>,
    resize: ResizeConfig,
}

impl Manager {
    /// `NewManager`'s state creation (`newStateImpl`): a no-op state without
    /// InPlacePodVerticalScaling, otherwise the checkpoint in
    /// `checkpoint_directory`. A checkpoint that cannot be initialised is a
    /// critical, non-recoverable failure upstream (`panic`), so it is here.
    pub fn new(checkpoint_directory: &Path, gates: Gates) -> Self {
        let allocated: Arc<dyn State> = if !gates.in_place_pod_vertical_scaling {
            Arc::new(NoopStateCheckpoint)
        } else {
            match StateCheckpoint::new(checkpoint_directory, ALLOCATED_PODS_STATE_FILE) {
                Ok(s) => Arc::new(s),
                Err(e) => panic!(
                    "Failed to initialize allocation checkpoint manager (checkpointPath {:?}): {e}",
                    checkpoint_directory.join(ALLOCATED_PODS_STATE_FILE)
                ),
            }
        };
        Self::with_state(allocated, gates)
    }

    fn with_state(allocated: Arc<dyn State>, gates: Gates) -> Self {
        Self {
            allocated,
            gates,
            allocation_mutex: std::sync::Mutex::new(()),
            admit_handlers: Vec::new(),
            resize: ResizeConfig::default(),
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
fn request_quantity(rr: Option<&PodRR>, name: &str) -> Quantity {
    rr.and_then(|r| r.requests.as_ref())
        .and_then(|m| m.get(name))
        .and_then(|v| Quantity::parse(v.trim()).ok())
        .unwrap_or_else(zero_quantity)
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
