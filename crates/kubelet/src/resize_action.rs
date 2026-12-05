//! Port of `computePodResizeAction`
//! (pkg/kubelet/kuberuntime/kuberuntime_manager.go:681, release-1.35): decides,
//! for one running container, whether an in-place resize needs a resource
//! update or a restart. Differentially tested against the real Go function in
//! `conformance/oracle/podresize/`.
//!
//! The actuated state (`m.actuatedState.GetContainerResources`) is passed in:
//! `None` is the "Missing actuated resource record" branch, which proceeds
//! with zero-value resources. `InPlacePodLevelResourcesVerticalScaling` is
//! Alpha and off in 1.35, so `containerResourcesFromRequirements` ignores the
//! pod-level resources.

use std::collections::{BTreeMap, HashMap};

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::ResourceRequirements;
use serde_json::{json, Value};

use crate::lifecycle_predicate::is_static_pod;

/// `containerResources` (kuberuntime_manager.go:543).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContainerResources {
    pub memory_limit: i64,
    pub memory_request: i64,
    pub cpu_limit: i64,
    pub cpu_request: i64,
}

/// `containerToUpdateInfo` (kuberuntime_manager.go:551), minus the container
/// spec pointer: the container is identified by name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerToUpdateInfo {
    pub name: String,
    pub container_id: String,
    pub desired: ContainerResources,
    pub current: ContainerResources,
}

/// `containerToKillInfo` (kuberuntime_manager.go:530).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerToKillInfo {
    pub name: String,
    pub message: String,
}

/// The resize-related part of `podActions` (kuberuntime_manager.go:579-603).
#[derive(Debug, Clone, Default)]
pub struct PodActions {
    pub init_containers_to_start: Vec<usize>,
    pub containers_to_start: Vec<usize>,
    pub containers_to_kill: BTreeMap<String, ContainerToKillInfo>,
    pub containers_to_update: HashMap<String, Vec<ContainerToUpdateInfo>>,
    pub update_pod_resources: bool,
}

fn resources_json(r: &ContainerResources) -> Value {
    json!({
        "memoryLimit": r.memory_limit,
        "memoryRequest": r.memory_request,
        "cpuLimit": r.cpu_limit,
        "cpuRequest": r.cpu_request,
    })
}

impl PodActions {
    /// JSON shape used by the oracle fixtures.
    pub fn to_json(&self) -> Value {
        let kill: serde_json::Map<String, Value> = self
            .containers_to_kill
            .iter()
            .map(|(id, k)| (id.clone(), json!({"name": k.name, "message": k.message})))
            .collect();
        let update: serde_json::Map<String, Value> = self
            .containers_to_update
            .iter()
            .map(|(r, infos)| {
                let infos: Vec<Value> = infos
                    .iter()
                    .map(|i| {
                        json!({
                            "name": i.name,
                            "id": i.container_id,
                            "desired": resources_json(&i.desired),
                            "current": resources_json(&i.current),
                        })
                    })
                    .collect();
                (r.clone(), Value::Array(infos))
            })
            .collect();
        json!({
            "update_pod_resources": self.update_pod_resources,
            "init_containers_to_start": self.init_containers_to_start,
            "containers_to_start": self.containers_to_start,
            "containers_to_kill": kill,
            "containers_to_update": update,
        })
    }
}

/// `resourceList.Memory().Value()` / `.Cpu().MilliValue()`: an absent or
/// unparseable entry is the zero quantity.
fn quantity(list: Option<&HashMap<String, String>>, name: &str) -> Option<Quantity> {
    list.and_then(|l| l.get(name))
        .and_then(|v| Quantity::parse(v).ok())
}

fn value(list: Option<&HashMap<String, String>>, name: &str) -> i64 {
    quantity(list, name).map_or(0, |q| q.value() as i64)
}

fn milli(list: Option<&HashMap<String, String>>, name: &str) -> i64 {
    quantity(list, name).map_or(0, |q| q.milli_value() as i64)
}

/// `containerResourcesFromRequirements` (kuberuntime_manager.go:647) with the
/// pod-level-resources gate off.
fn container_resources_from_requirements(req: &ResourceRequirements) -> ContainerResources {
    ContainerResources {
        memory_limit: value(req.limits.as_ref(), "memory"),
        memory_request: value(req.requests.as_ref(), "memory"),
        cpu_limit: milli(req.limits.as_ref(), "cpu"),
        cpu_request: milli(req.requests.as_ref(), "cpu"),
    }
}

/// `allocation.IsInPlacePodVerticalScalingAllowed` (features_linux.go:29) with
/// `InPlacePodVerticalScaling` GA (on) in 1.35.
fn in_place_pod_vertical_scaling_allowed(pod: &Pod) -> bool {
    !is_static_pod(pod)
}

/// `computePodResizeAction`. Returns `keepContainer`.
pub fn compute_pod_resize_action(
    pod: &Pod,
    container_idx: usize,
    is_restartable_init_container: bool,
    container_running: bool,
    container_id: &str,
    actuated: Option<&ResourceRequirements>,
    changes: &mut PodActions,
) -> bool {
    if !in_place_pod_vertical_scaling_allowed(pod) {
        return true;
    }
    let Some(spec) = pod.spec.as_ref() else {
        return true;
    };
    let container = if is_restartable_init_container {
        spec.init_containers
            .as_ref()
            .and_then(|c| c.get(container_idx))
    } else {
        spec.containers.get(container_idx)
    };
    let Some(container) = container else {
        return true;
    };

    // "Skip if runtime containerID doesn't match pod.Status containerID
    // (container is restarting)": only a Running container is resized.
    if !container_running {
        return true;
    }

    // Missing actuated record: proceed with the zero-value resources.
    let zero = ResourceRequirements {
        limits: None,
        requests: None,
        claims: None,
    };
    let desired_resources =
        container_resources_from_requirements(container.resources.as_ref().unwrap_or(&zero));
    let current_resources = container_resources_from_requirements(actuated.unwrap_or(&zero));

    if current_resources == desired_resources {
        // No resize required.
        return true;
    }

    let determine_container_resize = |r_name: &str, desired: i64, current: i64| -> (bool, bool) {
        if desired == current {
            return (false, false);
        }
        for policy in container.resize_policy.iter().flatten() {
            if policy.resource_name == r_name {
                return (true, policy.restart_policy == "RestartContainer");
            }
        }
        // If a resource policy isn't set, the implicit default is NotRequired.
        (true, false)
    };
    let mut mark_container_for_update = |r_name: &str, desired: i64, current: i64| {
        let info = ContainerToUpdateInfo {
            name: container.name.clone(),
            container_id: container_id.to_string(),
            desired: desired_resources,
            current: current_resources,
        };
        let list = changes
            .containers_to_update
            .entry(r_name.to_string())
            .or_default();
        // Order the container updates such that resource decreases are applied
        // before increases.
        if desired > current {
            list.push(info);
        } else if desired < current {
            list.insert(0, info);
        }
    };

    let (resize_mem_lim, restart_mem_lim) = determine_container_resize(
        "memory",
        desired_resources.memory_limit,
        current_resources.memory_limit,
    );
    let (resize_mem_req, restart_mem_req) = determine_container_resize(
        "memory",
        desired_resources.memory_request,
        current_resources.memory_request,
    );
    let (resize_cpu_lim, restart_cpu_lim) = determine_container_resize(
        "cpu",
        desired_resources.cpu_limit,
        current_resources.cpu_limit,
    );
    let (resize_cpu_req, restart_cpu_req) = determine_container_resize(
        "cpu",
        desired_resources.cpu_request,
        current_resources.cpu_request,
    );
    if restart_cpu_lim || restart_cpu_req || restart_mem_lim || restart_mem_req {
        // resize policy requires this container to restart
        changes.containers_to_kill.insert(
            container_id.to_string(),
            ContainerToKillInfo {
                name: container.name.clone(),
                message: format!("Container {} resize requires restart", container.name),
            },
        );
        if is_restartable_init_container {
            changes.init_containers_to_start.push(container_idx);
        } else {
            changes.containers_to_start.push(container_idx);
        }
        changes.update_pod_resources = true;
        return false;
    }
    if resize_mem_lim {
        mark_container_for_update(
            "memory",
            desired_resources.memory_limit,
            current_resources.memory_limit,
        );
    } else if resize_mem_req {
        mark_container_for_update(
            "memory",
            desired_resources.memory_request,
            current_resources.memory_request,
        );
    }
    if resize_cpu_lim {
        mark_container_for_update(
            "cpu",
            desired_resources.cpu_limit,
            current_resources.cpu_limit,
        );
    } else if resize_cpu_req {
        mark_container_for_update(
            "cpu",
            desired_resources.cpu_request,
            current_resources.cpu_request,
        );
    }
    true
}
