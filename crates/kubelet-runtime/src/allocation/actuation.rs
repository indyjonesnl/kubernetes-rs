//! The actuation half of in-place pod resize: what the runtime manager does
//! with an accepted (allocated) resize.
//!
//! Port of `pkg/kubelet/kuberuntime/kuberuntime_manager.go` (release-1.35):
//! `containerResourcesFromRequirements` (:647), `computePodResizeAction`
//! (:681-783), `doPodResizeAction` (:785-1000, the container-level steps),
//! `validateMemoryResizeAction` (:1013-1076), `updatePodContainerResources`
//! (:1078-1135), `isContainerResourceResizeInProgress` (:2181-2205) and
//! `kuberuntime_container.go` `updateContainerResources` /
//! `setActuatedContainerResources` (:411-430).
//!
//! The actuated state (`actuatedState`, checkpointed as
//! `actuated_pods_state`) is what the runtime was last told, as opposed to
//! the allocated state the allocation manager keeps: allocated != actuated is
//! how an accepted-but-unapplied resize is recognised.
//!
//! Not ported here (see the PR body): the pod-level cgroup steps of
//! `doPodResizeAction` (the Rust kubelet has no `PodContainerManager`) and
//! pod-level resources (`InPlacePodLevelResourcesVerticalScaling`).

use crate::allocation::resize_metrics::POD_RESIZE_DURATION_MILLISECONDS;
use std::collections::{BTreeMap, HashMap, HashSet};

use async_trait::async_trait;
use kubernetes_rs_common::quantity::{Format, Quantity};
use kubernetes_rs_common::resources::pod::ContainerResizePolicy;
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_common::types::ResourceRequirements as PodRR;

use super::manager::is_resizable_container;
use super::state::{ResourceRequirements, State};

/// `actuatedPodsStateFile` (kuberuntime_manager.go).
pub const ACTUATED_PODS_STATE_FILE: &str = "actuated_pods_state";

/// `containerResources` (kuberuntime_manager.go:576-581): memory in bytes,
/// cpu in millicores. A missing quantity is zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContainerResources {
    pub memory_limit: i64,
    pub memory_request: i64,
    pub cpu_limit: i64,
    pub cpu_request: i64,
}

fn quantity_of(map: Option<&HashMap<String, String>>, name: &str) -> Option<Quantity> {
    map?.get(name).and_then(|v| Quantity::parse(v.trim()).ok())
}

fn state_quantity(map: &BTreeMap<String, String>, name: &str) -> Option<Quantity> {
    map.get(name).and_then(|v| Quantity::parse(v.trim()).ok())
}

fn value(q: Option<Quantity>) -> i64 {
    q.map(|q| q.value() as i64).unwrap_or(0)
}

fn milli(q: Option<Quantity>) -> i64 {
    q.map(|q| q.milli_value() as i64).unwrap_or(0)
}

/// `containerResourcesFromRequirements` without pod-level resources.
pub fn container_resources_from_requirements(rr: Option<&PodRR>) -> ContainerResources {
    let limits = rr.and_then(|r| r.limits.as_ref());
    let requests = rr.and_then(|r| r.requests.as_ref());
    ContainerResources {
        memory_limit: value(quantity_of(limits, "memory")),
        memory_request: value(quantity_of(requests, "memory")),
        cpu_limit: milli(quantity_of(limits, "cpu")),
        cpu_request: milli(quantity_of(requests, "cpu")),
    }
}

/// The same, from a stored (allocated / actuated) requirement.
pub fn container_resources_from_state(rr: &ResourceRequirements) -> ContainerResources {
    ContainerResources {
        memory_limit: value(state_quantity(&rr.limits, "memory")),
        memory_request: value(state_quantity(&rr.requests, "memory")),
        cpu_limit: milli(state_quantity(&rr.limits, "cpu")),
        cpu_request: milli(state_quantity(&rr.requests, "cpu")),
    }
}

/// A container's resources as the state stores them (canonical strings).
fn to_state(r: ContainerResources) -> ResourceRequirements {
    let q = |v: i64, f: Format, milli: bool| {
        if milli {
            Quantity::from_milli_value(v, f).canonical_string()
        } else {
            Quantity::from_value(v, f).canonical_string()
        }
    };
    let mut out = ResourceRequirements::default();
    for (name, value, f, m, limit) in [
        ("cpu", r.cpu_limit, Format::DecimalSI, true, true),
        ("memory", r.memory_limit, Format::BinarySI, false, true),
        ("cpu", r.cpu_request, Format::DecimalSI, true, false),
        ("memory", r.memory_request, Format::BinarySI, false, false),
    ] {
        // A zero quantity is "unset" (`IsZero`), as the runtime treats it.
        if value == 0 {
            continue;
        }
        let map = if limit {
            &mut out.limits
        } else {
            &mut out.requests
        };
        map.insert(name.to_string(), q(value, f, m));
    }
    out
}

/// The container's `Resources` as spec requirements, for the runtime call.
fn to_pod_rr(r: ContainerResources) -> PodRR {
    let s = to_state(r);
    let map = |m: BTreeMap<String, String>| {
        if m.is_empty() {
            None
        } else {
            Some(m.into_iter().collect::<HashMap<_, _>>())
        }
    };
    PodRR {
        limits: map(s.limits),
        requests: map(s.requests),
        claims: None,
    }
}

/// `containerToUpdateInfo` (:584-597).
#[derive(Debug, Clone)]
pub struct ContainerToUpdate {
    pub container: Container,
    pub desired: ContainerResources,
    /// Our view of the most recently configured resources; advanced as the
    /// updates succeed. Shared by the container's memory and cpu entries
    /// (`currentContainerResources: &currentResources` is a pointer upstream),
    /// so the cpu step sees the memory step's result.
    pub current: std::sync::Arc<std::sync::Mutex<ContainerResources>>,
    /// `kubeContainerID` (:555, :738): the runtime ID of the container the
    /// pod status reports, which `doPodResizeAction` hands to the runtime.
    pub container_id: Option<String>,
}

impl ContainerToUpdate {
    /// A copy of the current view.
    pub fn current(&self) -> ContainerResources {
        *self.current.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The resize half of `podActions`: `ContainersToUpdate` per resource.
#[derive(Debug, Clone, Default)]
pub struct ResizeActions {
    pub memory: Vec<ContainerToUpdate>,
    pub cpu: Vec<ContainerToUpdate>,
    /// Containers whose `RestartContainer` resize policy requires a restart
    /// (`ContainersToKill` + `ContainersToStart`).
    pub restart: Vec<String>,
}

impl ResizeActions {
    pub fn is_empty(&self) -> bool {
        self.memory.is_empty() && self.cpu.is_empty() && self.restart.is_empty()
    }
}

/// `computePodResizeAction` over every resizable running container
/// (:681-783). `allowed` is `IsInPlacePodVerticalScalingAllowed(pod)`.
///
/// `pod` is the allocated pod. `running` names the running containers
/// (`kubeContainerStatus.State == Running`).
pub fn compute_pod_resize_actions(
    pod: &Pod,
    allowed: bool,
    running: &HashSet<String>,
    container_ids: &HashMap<String, String>,
    actuated: &dyn State,
) -> ResizeActions {
    let mut changes = ResizeActions::default();
    if !allowed {
        return changes;
    }
    let Some(spec) = pod.spec.as_ref() else {
        return changes;
    };
    let uid = pod.metadata.uid.as_str();
    let containers = spec
        .init_containers
        .iter()
        .flatten()
        .map(|c| (c, true))
        .chain(spec.containers.iter().map(|c| (c, false)));
    for (container, is_init) in containers {
        if !is_resizable_container(container, is_init) || !running.contains(&container.name) {
            continue;
        }
        let actuated_resources = match actuated.get_container_resources(uid, &container.name) {
            Some(r) => container_resources_from_state(&r),
            None => {
                // Proceed with zero-value actuated resources: for NotRequired
                // an extra, idempotent UpdateContainerResources call.
                tracing::error!(pod = %pod.metadata.name, container = %container.name, "Missing actuated resource record");
                ContainerResources::default()
            }
        };
        let desired = container_resources_from_requirements(container.resources.as_ref());
        if desired == actuated_resources {
            continue;
        }

        // determineContainerResize
        let determine = |name: &str, desired: i64, current: i64| -> (bool, bool) {
            if desired == current {
                return (false, false);
            }
            for policy in container.resize_policy.iter().flatten() {
                let ContainerResizePolicy {
                    resource_name,
                    restart_policy,
                } = policy;
                if resource_name == name {
                    return (true, restart_policy == "RestartContainer");
                }
            }
            // If a resource policy isn't set, the implicit default is NotRequired.
            (true, false)
        };
        let (resize_mem_lim, restart_mem_lim) = determine(
            "memory",
            desired.memory_limit,
            actuated_resources.memory_limit,
        );
        let (resize_mem_req, restart_mem_req) = determine(
            "memory",
            desired.memory_request,
            actuated_resources.memory_request,
        );
        let (resize_cpu_lim, restart_cpu_lim) =
            determine("cpu", desired.cpu_limit, actuated_resources.cpu_limit);
        let (resize_cpu_req, restart_cpu_req) =
            determine("cpu", desired.cpu_request, actuated_resources.cpu_request);
        if restart_cpu_lim || restart_cpu_req || restart_mem_lim || restart_mem_req {
            changes.restart.push(container.name.clone());
            continue;
        }

        let info = ContainerToUpdate {
            container: container.clone(),
            desired,
            current: std::sync::Arc::new(std::sync::Mutex::new(actuated_resources)),
            container_id: container_ids.get(&container.name).cloned(),
        };
        // markContainerForUpdate: decreases are applied before increases
        // (a decrease is prepended, an increase appended).
        let mark = |list: &mut Vec<ContainerToUpdate>, desired: i64, current: i64| {
            if desired > current {
                list.push(info.clone());
            } else if desired < current {
                list.insert(0, info.clone());
            }
        };
        if resize_mem_lim {
            mark(
                &mut changes.memory,
                desired.memory_limit,
                actuated_resources.memory_limit,
            );
        } else if resize_mem_req {
            mark(
                &mut changes.memory,
                desired.memory_request,
                actuated_resources.memory_request,
            );
        }
        if resize_cpu_lim {
            mark(
                &mut changes.cpu,
                desired.cpu_limit,
                actuated_resources.cpu_limit,
            );
        } else if resize_cpu_req {
            mark(
                &mut changes.cpu,
                desired.cpu_request,
                actuated_resources.cpu_request,
            );
        }
    }
    changes
}

/// `isContainerResourceResizeInProgress` (:2181-2205): whether any running
/// resizable container's actuated cpu/memory differ from the allocated ones.
/// Non-running containers are ignored (they are sized correctly when
/// (re)started).
pub fn is_pod_resize_in_progress(
    allocated_pod: &Pod,
    running: &HashSet<String>,
    actuated: &dyn State,
) -> bool {
    let Some(spec) = allocated_pod.spec.as_ref() else {
        return false;
    };
    let containers = spec
        .init_containers
        .iter()
        .flatten()
        .map(|c| (c, true))
        .chain(spec.containers.iter().map(|c| (c, false)));
    for (container, is_init) in containers {
        if !is_resizable_container(container, is_init) || !running.contains(&container.name) {
            continue;
        }
        let actuated_resources = actuated
            .get_container_resources(&allocated_pod.metadata.uid, &container.name)
            .map(|r| container_resources_from_state(&r))
            .unwrap_or_default();
        if container_resources_from_requirements(container.resources.as_ref()) != actuated_resources
        {
            return true;
        }
    }
    false
}

/// `setActuatedContainerResources` (kuberuntime_container.go:421-430).
pub fn set_actuated_container_resources(
    actuated: &dyn State,
    pod_uid: &str,
    container: &Container,
) -> Result<(), super::state::StateError> {
    actuated.set_container_resources(
        pod_uid,
        &container.name,
        to_state(container_resources_from_requirements(
            container.resources.as_ref(),
        )),
    )
}

/// `UpdateActuatedPodLevelResources`' new-pod arm (:2141-2150): a pod with no
/// actuated record gets every container's resources recorded, so a resize
/// before the containers start is detected.
pub fn init_actuated_for_new_pod(actuated: &dyn State, pod: &Pod) {
    if actuated.get_pod_resource_info(&pod.metadata.uid).is_some() {
        return;
    }
    let Some(spec) = pod.spec.as_ref() else {
        return;
    };
    for c in spec
        .init_containers
        .iter()
        .flatten()
        .chain(&spec.containers)
    {
        if let Err(e) = set_actuated_container_resources(actuated, &pod.metadata.uid, c) {
            tracing::error!(pod = %pod.metadata.name, container = %c.name, error = %e, "Failed to set container actuated resources");
        }
    }
}

/// What `doPodResizeAction` needs from the runtime.
#[async_trait]
pub trait ContainerResizer: Send + Sync {
    /// `runtimeService.UpdateContainerResources` for the running container
    /// `container.name` of the pod, from `container.resources`.
    async fn update_container_resources(
        &self,
        pod: &Pod,
        container: &Container,
        container_id: Option<&str>,
    ) -> Result<(), String>;
    /// `killContainer` of a running container whose `RestartContainer` resize
    /// policy requires a restart; the caller starts it again.
    async fn kill_container_for_resize(
        &self,
        pod: &Pod,
        container_name: &str,
        container_id: Option<&str>,
    ) -> Result<(), String>;
    /// `PodCPUAndMemoryStats`: memory usage in bytes per container name.
    async fn container_memory_usage(&self, pod: &Pod) -> Result<HashMap<String, u64>, String>;
}

/// `validateMemoryResizeAction`, container-level (:1013-1076): a memory limit
/// must not be set below the container's current usage. The pod-level limit
/// check needs the pod cgroup config and is not ported.
async fn validate_memory_resize_action(
    resizer: &dyn ContainerResizer,
    pod: &Pod,
    actions: &ResizeActions,
) -> Result<(), String> {
    let mut decreasing: HashMap<&str, i64> = HashMap::new();
    for c in &actions.memory {
        let current = c.current();
        if c.desired.memory_limit != 0
            && (current.memory_limit == 0 || c.desired.memory_limit < current.memory_limit)
        {
            decreasing.insert(c.container.name.as_str(), c.desired.memory_limit);
        }
    }
    if decreasing.is_empty() {
        return Ok(());
    }
    let usage = resizer
        .container_memory_usage(pod)
        .await
        .map_err(|_| format!("unable to read memory usage for pod \"{}\"", pod_ref(pod)))?;
    let mut errs: Vec<String> = Vec::new();
    // Deterministic order (upstream follows the stats order).
    let mut names: Vec<&str> = decreasing.keys().copied().collect();
    names.sort();
    for name in names {
        let desired = decreasing[name];
        match usage.get(name) {
            None => errs.push(format!("missing container \"{name}\" memory usage")),
            Some(u) if *u >= desired as u64 => errs.push(format!(
                "attempting to set container \"{name}\" memory limit ({desired}) below current usage ({u})"
            )),
            Some(_) => {}
        }
    }
    if errs.is_empty() {
        return Ok(());
    }
    // utilerrors.NewAggregate: one error prints bare, several as `[a, b]`.
    let agg = if errs.len() == 1 {
        errs.remove(0)
    } else {
        format!("[{}]", errs.join(", "))
    };
    Err(format!("cannot decrease memory limits: {agg}"))
}

/// `format.Pod`: `name_namespace(uid)`.
fn pod_ref(pod: &Pod) -> String {
    format!(
        "{}_{}({})",
        pod.metadata.name,
        pod.metadata.namespace.as_deref().unwrap_or(""),
        pod.metadata.uid
    )
}

/// `updatePodContainerResources` (:1078-1135) for one resource.
async fn update_pod_container_resources(
    actuated: &dyn State,
    resizer: &dyn ContainerResizer,
    pod: &Pod,
    memory: bool,
    containers: &mut [ContainerToUpdate],
) -> Result<(), String> {
    for info in containers.iter_mut() {
        let mut container = info.container.clone();
        // Updating memory: the most recently configured cpu values; updating
        // cpu: the most recently configured memory values.
        let current = info.current();
        let mixed = if memory {
            ContainerResources {
                memory_limit: info.desired.memory_limit,
                memory_request: info.desired.memory_request,
                cpu_limit: current.cpu_limit,
                cpu_request: current.cpu_request,
            }
        } else {
            ContainerResources {
                cpu_limit: info.desired.cpu_limit,
                cpu_request: info.desired.cpu_request,
                memory_limit: current.memory_limit,
                memory_request: current.memory_request,
            }
        };
        container.resources = Some(to_pod_rr(mixed));
        // `updateContainerResources`: runtime first, the actuated record
        // only once the runtime accepted the values.
        resizer
            .update_container_resources(pod, &container, info.container_id.as_deref())
            .await?;
        set_actuated_container_resources(actuated, &pod.metadata.uid, &container)
            .map_err(|e| e.to_string())?;
        // The runtime accepted the values; it may lag in actuating them, so
        // advance our own view rather than reading the status back.
        let mut current = info.current.lock().unwrap_or_else(|e| e.into_inner());
        if memory {
            current.memory_limit = info.desired.memory_limit;
            current.memory_request = info.desired.memory_request;
        } else {
            current.cpu_limit = info.desired.cpu_limit;
            current.cpu_request = info.desired.cpu_request;
        }
    }
    Ok(())
}

/// `doPodResizeAction`'s container-level steps (:785-1000): validate memory
/// decreases, then resize memory and cpu (separately, since their ordering can
/// differ), each aborting on the first error so the next sync retries.
pub async fn do_pod_resize_action(
    actuated: &dyn State,
    resizer: &dyn ContainerResizer,
    pod: &Pod,
    actions: &mut ResizeActions,
) -> Result<(), String> {
    let start = std::time::Instant::now();
    let result = resize_containers(actuated, resizer, pod, actions).await;
    // The deferred observation of `doPodResizeAction`
    // (kuberuntime_manager.go:785-791).
    POD_RESIZE_DURATION_MILLISECONDS
        .with_label_values(&[if result.is_ok() { "true" } else { "false" }])
        .observe(start.elapsed().as_millis() as f64);
    result
}

async fn resize_containers(
    actuated: &dyn State,
    resizer: &dyn ContainerResizer,
    pod: &Pod,
    actions: &mut ResizeActions,
) -> Result<(), String> {
    validate_memory_resize_action(resizer, pod, actions).await?;
    if !actions.memory.is_empty() {
        let mut list = std::mem::take(&mut actions.memory);
        let r = update_pod_container_resources(actuated, resizer, pod, true, &mut list).await;
        actions.memory = list;
        r?;
    }
    if !actions.cpu.is_empty() {
        let mut list = std::mem::take(&mut actions.cpu);
        let r = update_pod_container_resources(actuated, resizer, pod, false, &mut list).await;
        actions.cpu = list;
        r?;
    }
    Ok(())
}
