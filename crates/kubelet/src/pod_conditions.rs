//! Ports of `GenerateContainersReadyCondition`, `GeneratePodReadyCondition`
//! and `GeneratePodInitializedCondition` (pkg/kubelet/status/generate.go,
//! release-1.35). Differentially tested against the real Go functions in
//! `conformance/oracle/podconditions/`.
//!
//! `PodObservedGenerationTracking` is GA and locked on in 1.35, so
//! `podutil.CalculatePodConditionObservedGeneration` is the pod's generation
//! whenever an old status is passed (the kubelet always passes one). A zero
//! generation serialises as an absent field, so it is `None` here.
//! `RestartAllContainersOnContainerExits` is Alpha (off): its branch in the
//! initialized condition is not ported.

use kubernetes_rs_common::resources::{Container, ContainerStatus, Pod, PodCondition};
use kubernetes_rs_common::types::Phase;

use crate::cri_runtime::runtime::is_restartable_init_container;

const UNKNOWN_CONTAINER_STATUSES: &str = "UnknownContainerStatuses";
const POD_COMPLETED: &str = "PodCompleted";
const POD_FAILED: &str = "PodFailed";
const CONTAINERS_NOT_READY: &str = "ContainersNotReady";
const CONTAINERS_NOT_INITIALIZED: &str = "ContainersNotInitialized";
const READINESS_GATES_NOT_READY: &str = "ReadinessGatesNotReady";

fn condition(
    pod: &Pod,
    condition_type: &str,
    status: &str,
    reason: Option<&str>,
    message: Option<String>,
) -> PodCondition {
    let generation = pod.metadata.generation.unwrap_or(0);
    PodCondition {
        condition_type: condition_type.to_string(),
        status: status.to_string(),
        reason: reason.map(str::to_string),
        message: message.filter(|m| !m.is_empty()),
        last_probe_time: None,
        last_transition_time: None,
        observed_generation: (generation != 0).then_some(generation),
    }
}

/// Go's `%s` of a `[]string`: `[a b]`.
fn go_list(names: &[String]) -> String {
    format!("[{}]", names.join(" "))
}

fn status_of<'a>(statuses: &'a [ContainerStatus], name: &str) -> Option<&'a ContainerStatus> {
    statuses.iter().find(|s| s.name == name)
}

fn terminal_phase_condition(pod: &Pod, condition_type: &str, phase: &Phase) -> PodCondition {
    let reason = match phase {
        Phase::Failed => Some(POD_FAILED),
        Phase::Succeeded => Some(POD_COMPLETED),
        _ => None,
    };
    condition(pod, condition_type, "False", reason, None)
}

/// `GenerateContainersReadyCondition`. `container_statuses` is `None` where Go
/// has a nil slice.
pub fn generate_containers_ready_condition(
    pod: &Pod,
    container_statuses: Option<&[ContainerStatus]>,
    phase: &Phase,
) -> PodCondition {
    let Some(statuses) = container_statuses else {
        return condition(
            pod,
            "ContainersReady",
            "False",
            Some(UNKNOWN_CONTAINER_STATUSES),
            None,
        );
    };
    let empty: Vec<Container> = Vec::new();
    let (spec_init, spec_containers) = match pod.spec.as_ref() {
        Some(s) => (s.init_containers.as_ref().unwrap_or(&empty), &s.containers),
        None => (&empty, &empty),
    };
    let mut unknown = Vec::new();
    let mut unready = Vec::new();
    for c in spec_init
        .iter()
        .filter(|c| is_restartable_init_container(c))
    {
        match status_of(statuses, &c.name) {
            Some(s) if !s.ready => unready.push(c.name.clone()),
            Some(_) => {}
            None => unknown.push(c.name.clone()),
        }
    }
    for c in spec_containers {
        match status_of(statuses, &c.name) {
            Some(s) if !s.ready => unready.push(c.name.clone()),
            Some(_) => {}
            None => unknown.push(c.name.clone()),
        }
    }
    if (*phase == Phase::Succeeded && unknown.is_empty()) || *phase == Phase::Failed {
        return terminal_phase_condition(pod, "ContainersReady", phase);
    }
    let mut messages = Vec::new();
    if !unknown.is_empty() {
        messages.push(format!(
            "containers with unknown status: {}",
            go_list(&unknown)
        ));
    }
    if !unready.is_empty() {
        messages.push(format!(
            "containers with unready status: {}",
            go_list(&unready)
        ));
    }
    let message = messages.join(", ");
    if !message.is_empty() {
        return condition(
            pod,
            "ContainersReady",
            "False",
            Some(CONTAINERS_NOT_READY),
            Some(message),
        );
    }
    condition(pod, "ContainersReady", "True", None, None)
}

/// `GeneratePodReadyCondition`.
pub fn generate_pod_ready_condition(
    pod: &Pod,
    conditions: &[PodCondition],
    container_statuses: Option<&[ContainerStatus]>,
    phase: &Phase,
) -> PodCondition {
    let containers_ready = generate_containers_ready_condition(pod, container_statuses, phase);
    if containers_ready.status != "True" {
        return condition(
            pod,
            "Ready",
            &containers_ready.status,
            containers_ready.reason.as_deref(),
            containers_ready.message.clone(),
        );
    }
    let mut unready = Vec::new();
    let gates = pod
        .spec
        .as_ref()
        .and_then(|s| s.readiness_gates.as_ref())
        .map(Vec::as_slice)
        .unwrap_or_default();
    for rg in gates {
        match conditions
            .iter()
            .find(|c| c.condition_type == rg.condition_type)
        {
            None => unready.push(format!(
                "corresponding condition of pod readiness gate {:?} does not exist.",
                rg.condition_type
            )),
            Some(c) if c.status != "True" => unready.push(format!(
                "the status of pod readiness gate {:?} is not \"True\", but {}",
                rg.condition_type, c.status
            )),
            Some(_) => {}
        }
    }
    if !unready.is_empty() {
        return condition(
            pod,
            "Ready",
            "False",
            Some(READINESS_GATES_NOT_READY),
            Some(unready.join(", ")),
        );
    }
    condition(pod, "Ready", "True", None, None)
}

/// `isInitContainerInitialized`.
fn is_init_container_initialized(container: &Container, status: &ContainerStatus) -> bool {
    if is_restartable_init_container(container) {
        status.started == Some(true)
    } else {
        status.ready
    }
}

/// `kubecontainer.HasAnyRegularContainerStarted`.
fn has_any_regular_container_started(pod: &Pod, statuses: &[ContainerStatus]) -> bool {
    let Some(spec) = pod.spec.as_ref() else {
        return false;
    };
    statuses.iter().any(|s| {
        spec.containers.iter().any(|c| c.name == s.name)
            && s.state
                .as_ref()
                .is_some_and(|st| st.running.is_some() || st.terminated.is_some())
    })
}

/// `GeneratePodInitializedCondition`.
pub fn generate_pod_initialized_condition(
    pod: &Pod,
    container_statuses: Option<&[ContainerStatus]>,
    phase: &Phase,
) -> PodCondition {
    let empty: Vec<Container> = Vec::new();
    let init_containers = pod
        .spec
        .as_ref()
        .and_then(|s| s.init_containers.as_ref())
        .unwrap_or(&empty);
    if container_statuses.is_none() && !init_containers.is_empty() {
        return condition(
            pod,
            "Initialized",
            "False",
            Some(UNKNOWN_CONTAINER_STATUSES),
            None,
        );
    }
    let statuses = container_statuses.unwrap_or_default();
    let mut unknown = Vec::new();
    let mut incomplete = Vec::new();
    for c in init_containers {
        match status_of(statuses, &c.name) {
            None => unknown.push(c.name.clone()),
            Some(s) if !is_init_container_initialized(c, s) => incomplete.push(c.name.clone()),
            Some(_) => {}
        }
    }
    if *phase == Phase::Succeeded && unknown.is_empty() {
        return condition(pod, "Initialized", "True", Some(POD_COMPLETED), None);
    }
    if has_any_regular_container_started(pod, statuses) {
        return condition(pod, "Initialized", "True", None, None);
    }
    let mut messages = Vec::new();
    if !unknown.is_empty() {
        messages.push(format!(
            "containers with unknown status: {}",
            go_list(&unknown)
        ));
    }
    if !incomplete.is_empty() {
        messages.push(format!(
            "containers with incomplete status: {}",
            go_list(&incomplete)
        ));
    }
    let message = messages.join(", ");
    if !message.is_empty() {
        return condition(
            pod,
            "Initialized",
            "False",
            Some(CONTAINERS_NOT_INITIALIZED),
            Some(message),
        );
    }
    condition(pod, "Initialized", "True", None, None)
}
