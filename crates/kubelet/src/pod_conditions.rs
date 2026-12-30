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

pub(crate) fn terminal_phase_condition(
    pod: &Pod,
    condition_type: &str,
    phase: &Phase,
) -> PodCondition {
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

/// `GeneratePodReadyToStartContainersCondition` (status/generate.go:270-288):
/// True when no new sandbox is needed. It leads the kubelet-owned conditions
/// (kubelet_pods.go:1999-2012), replacing any carried one. The transition time
/// follows `updateLastTransitionTime` (status_manager.go:812).
pub fn set_pod_ready_to_start_containers(
    pod: &Pod,
    sandbox_changed: bool,
    conditions: &mut Vec<PodCondition>,
    now: chrono::DateTime<chrono::Utc>,
) {
    const TYPE: &str = "PodReadyToStartContainers";
    let status = if sandbox_changed { "False" } else { "True" };
    let mut generated = condition(pod, TYPE, status, None, None);
    generated.last_transition_time = pod
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .and_then(|cs| cs.iter().find(|c| c.condition_type == TYPE))
        .filter(|c| c.status == status)
        .and_then(|c| c.last_transition_time)
        .or(Some(now));
    conditions.retain(|c| c.condition_type != TYPE);
    conditions.insert(0, generated);
}

/// A status path with no sandbox observation carries forward the
/// `PodReadyToStartContainers` the pod already has rather than dropping a
/// kubelet-owned condition. Appends it to `out`.
pub fn carry_pod_ready_to_start_containers(existing: &[PodCondition], out: &mut Vec<PodCondition>) {
    if let Some(prev) = existing
        .iter()
        .find(|c| c.condition_type == "PodReadyToStartContainers")
    {
        out.push(prev.clone());
    }
}

/// The kubelet-owned conditions of one status write, regenerated from the
/// statuses and phase being written, as `generateAPIPodStatus` does on every
/// call. Nothing is carried over from the prior status except transition times
/// (`updateLastTransitionTime`, status_manager.go). A
/// `PodReadyToStartContainers` in `supplied` wins over the prior one: its
/// generator needs the runtime's sandbox state, which only the caller has.
/// `written` is the rest of the condition set this status carries: the
/// readiness gates are read from it (`s.Conditions` at
/// `GeneratePodReadyCondition`, kubelet_pods.go).
pub fn regenerate_kubelet_conditions(
    pod: &Pod,
    supplied: &[PodCondition],
    written: &[PodCondition],
    container_statuses: Option<&[ContainerStatus]>,
    init_container_statuses: Option<&[ContainerStatus]>,
    phase: &Phase,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<PodCondition> {
    let existing = pod
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .unwrap_or_default();
    // Others' conditions as they are about to be written; the kubelet-owned
    // ones of the prior status, for the sandbox carry-over.
    let basis: Vec<PodCondition> = written
        .iter()
        .filter(|c| !crate::pod_status::pod_condition_by_kubelet(&c.condition_type))
        .chain(
            existing
                .iter()
                .filter(|c| crate::pod_status::pod_condition_by_kubelet(&c.condition_type)),
        )
        .cloned()
        .collect();
    let mut out = generate_pod_conditions(
        pod,
        &basis,
        container_statuses,
        init_container_statuses,
        phase,
        now,
    );
    const SANDBOX: &str = "PodReadyToStartContainers";
    if let Some(c) = supplied.iter().find(|c| c.condition_type == SANDBOX) {
        out.retain(|c| c.condition_type != SANDBOX);
        out.insert(0, c.clone());
    }
    for c in out.iter_mut() {
        if let Some(prev) = existing
            .iter()
            .find(|p| p.condition_type == c.condition_type && p.status == c.status)
        {
            c.last_transition_time = prev.last_transition_time.or(c.last_transition_time);
        }
    }
    out
}

/// `generateAPIPodStatus` (pkg/kubelet/kubelet_pods.go:1992-1994) from
/// `allContainerStatuses := append(s.InitContainerStatuses, s.ContainerStatuses...)`
/// and `s.Conditions` (the Ready generator reads the readiness-gate conditions
/// out of it). `PodScheduled` is not generated by the kubelet upstream (the
/// scheduler owns it); kubernetes-rs still emits it `True` here, as before.
///
/// `last_transition_time` is `now`; callers run the result through
/// `merge_pod_conditions` which keeps the previous time when the status holds.
pub fn generate_pod_conditions(
    pod: &Pod,
    existing: &[PodCondition],
    container_statuses: Option<&[ContainerStatus]>,
    init_container_statuses: Option<&[ContainerStatus]>,
    phase: &Phase,
    now: chrono::DateTime<chrono::Utc>,
) -> Vec<PodCondition> {
    // append(s.InitContainerStatuses, s.ContainerStatuses...): a nil slice only
    // when both are nil.
    let all: Option<Vec<ContainerStatus>> = match (init_container_statuses, container_statuses) {
        (None, None) => None,
        (i, c) => Some(
            i.unwrap_or_default()
                .iter()
                .chain(c.unwrap_or_default())
                .cloned()
                .collect(),
        ),
    };
    let all = all.as_deref();
    let stamp = |mut c: PodCondition| {
        c.last_transition_time = Some(now);
        c
    };
    let mut out = Vec::with_capacity(5);
    carry_pod_ready_to_start_containers(existing, &mut out);
    out.extend([
        // kubelet_pods.go:1992-2000 appends Initialized, Ready, ContainersReady,
        // then PodScheduled.
        stamp(generate_pod_initialized_condition(pod, all, phase)),
        stamp(generate_pod_ready_condition(pod, existing, all, phase)),
        stamp(generate_containers_ready_condition(pod, all, phase)),
        stamp(condition(pod, "PodScheduled", "True", None, None)),
    ]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod(v: serde_json::Value) -> Pod {
        serde_json::from_value(json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "d", "generation": 3},
            "spec": v
        }))
        .unwrap()
    }

    /// `GeneratePodReadyCondition` reads the gates from the conditions being
    /// written, not from the prior status.
    #[test]
    fn readiness_gates_are_read_from_the_written_conditions() {
        let mut p = pod(json!({
            "containers": [{"name": "a", "image": "i"}],
            "readinessGates": [{"conditionType": "g"}]
        }));
        let gate = |status: &str| -> PodCondition {
            serde_json::from_value(json!({"type": "g", "status": status})).unwrap()
        };
        p.status = Some(serde_json::from_value(json!({"conditions": [gate("False")]})).unwrap());
        let c = regenerate_kubelet_conditions(
            &p,
            &[],
            &[gate("True")],
            Some(&[cs("a", true, true)]),
            None,
            &Phase::Running,
            chrono::Utc::now(),
        );
        assert_eq!(by_type(&c, "Ready").status, "True");
    }

    #[test]
    fn carries_an_existing_pod_ready_to_start_containers_condition_first() {
        // #5327: nothing regenerates it yet, so an existing one is kept, first.
        let p = pod(json!({"containers": [{"name": "a", "image": "i"}]}));
        let existing: PodCondition =
            serde_json::from_value(json!({"type": "PodReadyToStartContainers", "status": "True"}))
                .unwrap();
        let c = generate_pod_conditions(
            &p,
            &[existing],
            None,
            None,
            &Phase::Running,
            chrono::Utc::now(),
        );
        let types: Vec<&str> = c.iter().map(|c| c.condition_type.as_str()).collect();
        assert_eq!(
            types,
            vec![
                "PodReadyToStartContainers",
                "Initialized",
                "Ready",
                "ContainersReady",
                "PodScheduled"
            ]
        );
    }

    fn cs(name: &str, ready: bool, running: bool) -> ContainerStatus {
        serde_json::from_value(json!({
            "name": name, "ready": ready, "restartCount": 0, "image": "i", "imageID": "",
            "started": running,
            "state": if running { json!({"running": {}}) } else { json!({"waiting": {"reason": "ContainerCreating"}}) }
        }))
        .unwrap()
    }

    fn by_type<'a>(c: &'a [PodCondition], t: &str) -> &'a PodCondition {
        c.iter().find(|c| c.condition_type == t).unwrap()
    }

    fn run(
        p: &Pod,
        existing: &[PodCondition],
        regular: &[ContainerStatus],
        init: &[ContainerStatus],
    ) -> Vec<PodCondition> {
        generate_pod_conditions(
            p,
            existing,
            Some(regular),
            Some(init),
            &Phase::Running,
            chrono::Utc::now(),
        )
    }

    #[test]
    fn unready_container_holds_ready_and_containers_ready_false() {
        let p =
            pod(json!({"containers": [{"name": "a", "image": "i"}, {"name": "b", "image": "i"}]}));
        let c = run(&p, &[], &[cs("a", true, true), cs("b", false, true)], &[]);
        for t in ["ContainersReady", "Ready"] {
            let cond = by_type(&c, t);
            assert_eq!(cond.status, "False", "{t}");
            assert_eq!(cond.reason.as_deref(), Some("ContainersNotReady"), "{t}");
            assert_eq!(
                cond.message.as_deref(),
                Some("containers with unready status: [b]"),
                "{t}"
            );
        }
        assert_eq!(by_type(&c, "Initialized").status, "True");
        assert_eq!(by_type(&c, "PodScheduled").status, "True");
    }

    #[test]
    fn incomplete_init_container_holds_initialized_false_until_a_regular_one_started() {
        let p = pod(json!({
            "initContainers": [{"name": "i1", "image": "i"}],
            "containers": [{"name": "a", "image": "i"}]
        }));
        // Regular container not started: Initialized False.
        let c = run(&p, &[], &[cs("a", false, false)], &[cs("i1", false, false)]);
        let init = by_type(&c, "Initialized");
        assert_eq!(init.status, "False");
        assert_eq!(init.reason.as_deref(), Some("ContainersNotInitialized"));
        assert_eq!(
            init.message.as_deref(),
            Some("containers with incomplete status: [i1]")
        );
    }

    #[test]
    fn unsatisfied_readiness_gate_holds_ready_false_with_upstream_message() {
        let p = pod(json!({
            "containers": [{"name": "a", "image": "i"}],
            "readinessGates": [{"conditionType": "example.com/ready"}]
        }));
        let c = run(&p, &[], &[cs("a", true, true)], &[]);
        assert_eq!(by_type(&c, "ContainersReady").status, "True");
        let ready = by_type(&c, "Ready");
        assert_eq!(ready.status, "False");
        assert_eq!(ready.reason.as_deref(), Some("ReadinessGatesNotReady"));
        assert_eq!(
            ready.message.as_deref(),
            Some("corresponding condition of pod readiness gate \"example.com/ready\" does not exist.")
        );
        // Gate satisfied by an existing condition: Ready True.
        let gate: PodCondition =
            serde_json::from_value(json!({"type": "example.com/ready", "status": "True"})).unwrap();
        let c = run(&p, &[gate], &[cs("a", true, true)], &[]);
        assert_eq!(by_type(&c, "Ready").status, "True");
    }

    #[test]
    fn unready_restartable_init_container_holds_containers_ready_false() {
        let p = pod(json!({
            "initContainers": [{"name": "side", "image": "i", "restartPolicy": "Always"}],
            "containers": [{"name": "a", "image": "i"}]
        }));
        let c = run(&p, &[], &[cs("a", true, true)], &[cs("side", false, true)]);
        let cr = by_type(&c, "ContainersReady");
        assert_eq!(cr.status, "False");
        assert_eq!(
            cr.message.as_deref(),
            Some("containers with unready status: [side]")
        );
    }

    #[test]
    fn missing_statuses_are_unknown() {
        let p = pod(json!({"containers": [{"name": "a", "image": "i"}]}));
        let c = generate_pod_conditions(&p, &[], None, None, &Phase::Running, chrono::Utc::now());
        let cr = by_type(&c, "ContainersReady");
        assert_eq!(cr.status, "False");
        assert_eq!(cr.reason.as_deref(), Some("UnknownContainerStatuses"));
    }

    #[test]
    fn all_ready_is_all_true_and_carries_observed_generation() {
        let p = pod(json!({"containers": [{"name": "a", "image": "i"}]}));
        let c = run(&p, &[], &[cs("a", true, true)], &[]);
        for t in ["Initialized", "PodScheduled", "ContainersReady", "Ready"] {
            assert_eq!(by_type(&c, t).status, "True", "{t}");
        }
        assert_eq!(by_type(&c, "Ready").observed_generation, Some(3));
        assert!(by_type(&c, "Ready").last_transition_time.is_some());
    }
}
