//! Port of `Kubelet.convertToAPIContainerStatuses`
//! (pkg/kubelet/kubelet_pods.go:2259-2655, release-1.35) and
//! `resolveRecursiveReadOnly` (:2834): the API container statuses derived
//! from the runtime's per-container history, the previously reported
//! statuses and the kubelet's start-failure reason cache. Differentially
//! tested against the real Go in `conformance/oracle/containerstatus/`.
//!
//! Feature gates take their release-1.35 defaults:
//! `RestartAllContainersOnContainerExits` off (Alpha),
//! `ChangeContainerStatusOnKubeletRestart` off (Deprecated),
//! `InPlacePodVerticalScaling`, `SupplementalGroupsPolicy` and
//! `RecursiveReadOnlyMounts` on (GA), `ContainerStopSignals` off (Alpha). The
//! `podRestarting` / `RestartingAllContainers` branches are therefore not
//! ported.

use std::collections::HashMap;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::pod::{
    ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStateWaiting,
    ContainerStatus, ContainerUser, LinuxContainerUser, VolumeMountStatus,
};
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_common::types::ResourceRequirements;

use crate::cri_runtime::translate::{MIN_MILLI_CPU_LIMIT, MIN_SHARES};
use crate::lifecycle::{
    should_container_be_restarted, RuntimeContainerState, RuntimeContainerStatus,
};

const CONTAINER_CREATING: &str = "ContainerCreating";
const POD_INITIALIZING: &str = "PodInitializing";
/// `kubecontainer.ContainerReasonStatusUnknown` (container/runtime.go:296).
const CONTAINER_REASON_STATUS_UNKNOWN: &str = "ContainerStatusUnknown";

/// `kubecontainer.ContainerResources` (the resources the runtime applied).
#[derive(Debug, Clone, Default)]
pub struct RuntimeResources {
    pub cpu_request: Option<Quantity>,
    pub cpu_limit: Option<Quantity>,
    pub memory_request: Option<Quantity>,
    pub memory_limit: Option<Quantity>,
}

/// The `kubecontainer.Status` fields `convertToAPIContainerStatuses` reads.
/// Times are RFC3339 strings; `None` is Go's zero `time.Time`.
#[derive(Debug, Clone)]
pub struct RuntimeStatus {
    /// `ID.String()`: `<type>://<id>`.
    pub id: String,
    pub name: String,
    pub state: RuntimeContainerState,
    /// Creation time as unix nanoseconds (the sort key).
    pub created_at: i128,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub exit_code: i32,
    pub image: String,
    pub image_ref: String,
    pub restart_count: i32,
    pub reason: String,
    pub message: String,
    pub resources: Option<RuntimeResources>,
    pub user: Option<Option<LinuxContainerUser>>,
}

/// A start-failure reason (`kubecontainer.ReasonItem`: `{Err, Message}`).
#[derive(Debug, Clone)]
pub struct StartFailure {
    pub err: String,
    pub message: String,
}

fn empty_to_none(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

fn milli_of(list: Option<&HashMap<String, String>>, name: &str) -> i128 {
    list.and_then(|l| l.get(name))
        .and_then(|v| Quantity::parse(v).ok())
        .map(|q| q.milli_value())
        .unwrap_or(0)
}

/// `resolveRecursiveReadOnly` (:2834): whether the mount is recursively
/// read-only, or why its mode cannot be resolved.
fn resolve_recursive_read_only(
    m: &kubernetes_rs_common::resources::pod::VolumeMount,
    runtime_supports_rro: bool,
) -> Result<bool, String> {
    match m.recursive_read_only.as_deref() {
        None | Some("Disabled") => return Ok(false),
        _ => {}
    }
    if m.read_only != Some(true) {
        return Err(format!(
            "volume {:?} requested recursive read-only mode, but it is not read-only",
            m.name
        ));
    }
    if let Some(p) = m.mount_propagation.as_deref().filter(|p| *p != "None") {
        return Err(format!(
            "volume {:?} requested recursive read-only mode, but it is not compatible with propagation {p:?}",
            m.name
        ));
    }
    match m.recursive_read_only.as_deref() {
        Some("IfPossible") => Ok(runtime_supports_rro),
        Some("Enabled") if runtime_supports_rro => Ok(true),
        Some("Enabled") => Err(format!(
            "volume {:?} requested recursive read-only mode, but it is not supported by the runtime",
            m.name
        )),
        Some(other) => Err(format!("unknown recursive read-only mode {other:?}")),
        None => Ok(false),
    }
}

fn waiting(reason: &str) -> ContainerState {
    ContainerState {
        waiting: Some(ContainerStateWaiting {
            reason: Some(reason.to_string()),
            message: None,
        }),
        ..Default::default()
    }
}

/// `convertContainerStatus` (:2262-2335) for a status the runtime reported.
fn convert_container_status(cs: &RuntimeStatus, old: Option<&ContainerStatus>) -> ContainerStatus {
    let mut status = ContainerStatus {
        name: cs.name.clone(),
        ready: false,
        restart_count: cs.restart_count,
        state: None,
        last_state: None,
        image: Some(cs.image.clone()),
        // Converting the digested image ref to the public ImageID is
        // historically intentional (:2268-2271).
        image_id: Some(cs.image_ref.clone()),
        container_id: Some(cs.id.clone()),
        started: None,
        allocated_resources: None,
        allocated_resources_status: None,
        resources: None,
        user: None,
        volume_mounts: old.and_then(|o| o.volume_mounts.clone()), // immutable
        stop_signal: None,
    };
    let state = match cs.state {
        RuntimeContainerState::Running => ContainerState {
            running: Some(ContainerStateRunning {
                started_at: cs.started_at.clone(),
            }),
            ..Default::default()
        },
        // Created but not running is "waiting to be running".
        RuntimeContainerState::Created => ContainerState {
            waiting: Some(ContainerStateWaiting::default()),
            ..Default::default()
        },
        RuntimeContainerState::Exited => ContainerState {
            terminated: Some(ContainerStateTerminated {
                exit_code: cs.exit_code,
                signal: None,
                reason: empty_to_none(&cs.reason),
                message: empty_to_none(&cs.message),
                started_at: cs.started_at.clone(),
                finished_at: cs.finished_at.clone(),
                container_id: Some(cs.id.clone()),
            }),
            ..Default::default()
        },
        RuntimeContainerState::Unknown
            if old.is_some_and(|o| o.state.as_ref().is_some_and(|s| s.running.is_some())) =>
        {
            // The container was running and its status is gone: it terminated
            // (:2305-2325). The restart count is bumped by hand since the CRI
            // did not return a status.
            status.restart_count = old.map_or(0, |o| o.restart_count).wrapping_add(1);
            ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 137,
                    reason: Some(CONTAINER_REASON_STATUS_UNKNOWN.to_string()),
                    message: Some(
                        "The container could not be located when the pod was terminated"
                            .to_string(),
                    ),
                    ..Default::default()
                }),
                ..Default::default()
            }
        }
        // Collapses any unknown state to waiting (:2326-2335).
        RuntimeContainerState::Unknown => ContainerState {
            waiting: Some(ContainerStateWaiting::default()),
            ..Default::default()
        },
    };
    status.state = Some(state);
    status
}

/// `convertContainerStatusResources` (:2337-2402).
fn convert_container_status_resources(
    allocated: &Container,
    status: &ContainerStatus,
    cs: &RuntimeStatus,
    old: Option<&ContainerStatus>,
) -> Option<ResourceRequirements> {
    let mut resources = allocated.resources.clone().unwrap_or(ResourceRequirements {
        limits: None,
        requests: None,
        claims: None,
    });
    if cs.state != RuntimeContainerState::Running {
        // If the container isn't running, just use the allocated resources.
        return Some(resources);
    }
    let old_resources = old.and_then(|o| o.resources.as_ref());
    // preserveOldResourcesValue: keep the previously reported value for a
    // running container whose ID is unchanged.
    let preserve = |name: &str,
                    old_list: Option<&HashMap<String, String>>,
                    target: &mut HashMap<String, String>| {
        if old.is_some_and(|o| {
            o.state.as_ref().is_some_and(|s| s.running.is_some())
                && o.container_id == status.container_id
        }) {
            if let Some(v) = old_list.and_then(|l| l.get(name)) {
                target.insert(name.to_string(), v.clone());
            }
        }
    };
    let rt = cs.resources.as_ref();
    let alloc_limits_cpu = milli_of(resources.limits.as_ref(), "cpu");
    if let Some(limits) = resources.limits.as_mut() {
        match rt.and_then(|r| r.cpu_limit.as_ref()) {
            Some(cpu) => {
                // At or below the minimum effective limit on both sides:
                // keep the allocated value in the API.
                if cpu.milli_value() > MIN_MILLI_CPU_LIMIT as i128
                    || alloc_limits_cpu > MIN_MILLI_CPU_LIMIT as i128
                {
                    limits.insert("cpu".into(), cpu.canonical_string());
                }
            }
            None => preserve("cpu", old_resources.and_then(|r| r.limits.as_ref()), limits),
        }
        match rt.and_then(|r| r.memory_limit.as_ref()) {
            Some(mem) => {
                limits.insert("memory".into(), mem.canonical_string());
            }
            None => preserve(
                "memory",
                old_resources.and_then(|r| r.limits.as_ref()),
                limits,
            ),
        }
    }
    let alloc_requests_cpu = milli_of(resources.requests.as_ref(), "cpu");
    if let Some(requests) = resources.requests.as_mut() {
        match rt.and_then(|r| r.cpu_request.as_ref()) {
            Some(cpu) => {
                if cpu.milli_value() > MIN_SHARES as i128 || alloc_requests_cpu > MIN_SHARES as i128
                {
                    requests.insert("cpu".into(), cpu.canonical_string());
                }
            }
            None => preserve(
                "cpu",
                old_resources.and_then(|r| r.requests.as_ref()),
                requests,
            ),
        }
        match rt.and_then(|r| r.memory_request.as_ref()) {
            Some(mem) => {
                requests.insert("memory".into(), mem.canonical_string());
            }
            None => preserve(
                "memory",
                old_resources.and_then(|r| r.requests.as_ref()),
                requests,
            ),
        }
    }
    Some(resources)
}

/// Inputs of one `convertToAPIContainerStatuses` call that are not the
/// container list itself.
pub struct ConvertContext<'a> {
    pub pod: &'a Pod,
    /// `podStatus.ContainerStatuses`, in the runtime's order.
    pub runtime_statuses: &'a [RuntimeStatus],
    pub previous: &'a [ContainerStatus],
    /// `kl.reasonCache.Get(pod.UID, name)`.
    pub start_failure: &'a dyn Fn(&str) -> Option<StartFailure>,
    /// `kl.runtimeClassSupportsRecursiveReadOnlyMounts(pod)`.
    pub supports_rro: bool,
    /// The pod's ephemeral containers as `v1.Container`s (`GetContainerSpec`
    /// visits them after the init and regular containers).
    pub ephemeral: &'a [Container],
}

/// `convertToAPIContainerStatuses(pod, podStatus, previousStatus, containers,
/// hasInitContainers, isInitContainer, podRestarting=false)`.
pub fn convert_to_api_container_statuses(
    ctx: &ConvertContext<'_>,
    containers: &[Container],
    has_init_containers: bool,
    is_init_container: bool,
) -> Vec<ContainerStatus> {
    let pod = ctx.pod;
    let old_statuses: HashMap<&str, &ContainerStatus> =
        ctx.previous.iter().map(|s| (s.name.as_str(), s)).collect();

    // Set all container statuses to the default waiting state.
    let default_reason = if has_init_containers {
        POD_INITIALIZING
    } else {
        CONTAINER_CREATING
    };
    let mut statuses: HashMap<String, ContainerStatus> = HashMap::new();
    for container in containers {
        let mut status = ContainerStatus {
            name: container.name.clone(),
            ready: false,
            restart_count: 0,
            state: Some(waiting(default_reason)),
            last_state: None,
            image: Some(container.image.clone()),
            image_id: None,
            container_id: None,
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        // status.VolumeMounts cannot come from the runtime: the CRI does not
        // know the volume names (RecursiveReadOnlyMounts, GA).
        let mut vms = Vec::new();
        for vol in container.volume_mounts.iter().flatten() {
            let mut vs = VolumeMountStatus {
                name: vol.name.clone(),
                mount_path: vol.mount_path.clone(),
                read_only: (vol.read_only == Some(true)).then_some(true),
                recursive_read_only: None,
            };
            if vol.read_only == Some(true) {
                let mode = match resolve_recursive_read_only(vol, ctx.supports_rro) {
                    Ok(true) => "Enabled",
                    _ => "Disabled",
                };
                vs.recursive_read_only = Some(mode.to_string());
            }
            vms.push(vs);
        }
        if !vms.is_empty() {
            status.volume_mounts = Some(vms);
        }
        if let Some(old) = old_statuses.get(container.name.as_str()) {
            if old.state.as_ref().is_some_and(|s| s.terminated.is_some()) {
                status = (*old).clone();
            } else {
                // Apply some values from the old statuses as the defaults.
                status.restart_count = old.restart_count;
                status.last_state = old.last_state.clone();
            }
        }
        statuses.insert(container.name.clone(), status);
    }

    for container in containers {
        if ctx
            .runtime_statuses
            .iter()
            .any(|c| c.name == container.name)
        {
            continue;
        }
        // If the container was previously running and its status disappears,
        // infer that it terminated even without the exit code (:2203-2262).
        let Some(old) = old_statuses.get(container.name.as_str()) else {
            continue;
        };
        if old.state.as_ref().is_some_and(|s| s.terminated.is_some()) {
            continue;
        }
        if !old.state.as_ref().is_some_and(|s| s.running.is_some()) {
            continue;
        }
        let status = statuses.get_mut(&container.name).unwrap();
        let reason = status
            .state
            .as_ref()
            .and_then(|s| s.waiting.as_ref())
            .and_then(|w| w.reason.as_deref());
        let default = if has_init_containers {
            POD_INITIALIZING
        } else {
            CONTAINER_CREATING
        };
        if reason != Some(default) {
            // the status was written, don't override
            continue;
        }
        if status
            .last_state
            .as_ref()
            .is_some_and(|s| s.terminated.is_some())
        {
            continue;
        }
        // Show as stopped, not waiting, so the pod does not turn Pending.
        let mut last = status.last_state.take().unwrap_or_default();
        last.terminated = Some(ContainerStateTerminated {
            exit_code: 137,
            reason: Some(CONTAINER_REASON_STATUS_UNKNOWN.to_string()),
            message: Some(
                "The container could not be located when the pod was deleted.  The container used to be Running"
                    .to_string(),
            ),
            ..Default::default()
        });
        status.last_state = Some(last);
        // If the pod was not deleted, then it has been restarted.
        if pod.metadata.deletion_timestamp.is_none() {
            status.restart_count = status.restart_count.wrapping_add(1);
        }
    }

    // Make the latest container status come first (stable, like Go's
    // insertion sort for n <= 12).
    let mut sorted: Vec<&RuntimeStatus> = ctx.runtime_statuses.iter().collect();
    sorted.sort_by_key(|s| std::cmp::Reverse(s.created_at));
    let mut seen: HashMap<&str, u32> = HashMap::new();
    for cs in sorted {
        let name = cs.name.as_str();
        if !statuses.contains_key(name) {
            // This also ignores the infra container.
            continue;
        }
        let count = seen.get(name).copied().unwrap_or(0);
        if count >= 2 {
            continue;
        }
        let old = old_statuses.get(name).copied();
        let mut status = convert_container_status(cs, old);
        if cs.state == RuntimeContainerState::Running {
            if let Some(started) = old.and_then(|o| o.started) {
                status.started = Some(started);
            }
        }
        // InPlacePodVerticalScaling (GA): GetContainerSpec(pod, cName).
        if let Some(allocated) = container_spec(ctx, name) {
            status.resources = convert_container_status_resources(allocated, &status, cs, old);
            status.allocated_resources = allocated
                .resources
                .as_ref()
                .and_then(|r| r.requests.clone());
        }
        // SupplementalGroupsPolicy (GA).
        status.user = cs.user.as_ref().map(|u| ContainerUser { linux: u.clone() });
        if count == 0 {
            statuses.insert(name.to_string(), status);
        } else if let Some(s) = statuses.get_mut(name) {
            s.last_state = status.state;
        }
        seen.insert(name, count + 1);
    }

    // Handle the containers that failed to start: they are Waiting.
    let restart_view: Vec<RuntimeContainerStatus> = ctx
        .runtime_statuses
        .iter()
        .map(|s| RuntimeContainerStatus {
            name: s.name.clone(),
            state: s.state,
            exit_code: s.exit_code,
        })
        .collect();
    for container in containers {
        if is_init_container {
            // An init container that exited 0 is not restarted.
            if let Some(s) = ctx
                .runtime_statuses
                .iter()
                .find(|s| s.name == container.name)
            {
                if s.state == RuntimeContainerState::Exited && s.exit_code == 0 {
                    continue;
                }
            }
        }
        // If a container should be restarted in the next syncpod, it is Waiting.
        if !should_container_be_restarted(container, pod, &restart_view) {
            continue;
        }
        let Some(reason) = (ctx.start_failure)(&container.name) else {
            continue;
        };
        let status = statuses.get_mut(&container.name).unwrap();
        if status
            .state
            .as_ref()
            .is_some_and(|s| s.terminated.is_some())
        {
            status.last_state = status.state.clone();
        }
        status.state = Some(ContainerState {
            waiting: Some(ContainerStateWaiting {
                reason: Some(reason.err),
                message: Some(reason.message).filter(|m| !m.is_empty()),
            }),
            ..Default::default()
        });
    }

    // Deterministic order: init containers in spec order, the rest by name.
    if is_init_container {
        return pod
            .spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .into_iter()
            .flatten()
            .filter_map(|c| statuses.get(&c.name).cloned())
            .collect();
    }
    let mut out: Vec<ContainerStatus> = statuses.into_values().collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// `kubecontainer.GetContainerSpec`: init, regular, then ephemeral.
fn container_spec<'a>(ctx: &'a ConvertContext<'_>, name: &str) -> Option<&'a Container> {
    let spec = ctx.pod.spec.as_ref()?;
    spec.init_containers
        .iter()
        .flatten()
        .chain(spec.containers.iter())
        .chain(ctx.ephemeral.iter())
        .find(|c| c.name == name)
}
