//! `generateAPIPodStatus` — the single generator every pod-status write
//! flows through.
//!
//! Upstream: `pkg/kubelet/kubelet_pods.go` `(*Kubelet).generateAPIPodStatus`
//! (line 1889). The host-IP block at its tail lives in
//! `Kubelet::apply_host_ips_to_pod`; this module owns the remainder that is
//! pure: observedGeneration, the terminal-phase guard, and preservation of
//! conditions the kubelet does not own.
//!
//! Slice 1 of #3808: the two Running-transition sites in `kubelet.rs` are
//! migrated. Slice 2 (#3901): create-error, app-start-error and init-failure
//! writes too, plus reason/message preservation.

use crate::pod_conditions::terminal_phase_condition;
use kubernetes_rs_common::{
    podutil::update_pod_condition,
    resources::{pod::HostIP, ContainerStatus, Pod, PodCondition, PodIP, PodStatus},
    types::Phase,
};
use std::collections::HashMap;
use std::sync::Mutex;

/// `PodConditionsByKubelet` (pkg/kubelet/types/pod_status.go:26-33).
const POD_CONDITIONS_BY_KUBELET: &[&str] = &[
    "PodScheduled",
    "Ready",
    "Initialized",
    "ContainersReady",
    "PodResizeInProgress",
    "PodResizePending",
    // `PodReadyToStartContainersCondition` is GA and locked on in 1.35
    // (pod_status.go:41-45); `AllContainersRestarting` is gated on the alpha
    // `RestartAllContainersOnContainerExits`, which is off.
    "PodReadyToStartContainers",
];

/// `kubetypes.PodConditionByKubelet` (pod_status.go:36) with the 1.35 default
/// gates: `PodReadyToStartContainers` is kubelet-owned, `AllContainersRestarting`
/// is not.
pub fn pod_condition_by_kubelet(condition_type: &str) -> bool {
    POD_CONDITIONS_BY_KUBELET.contains(&condition_type)
}

/// `kubetypes.PodConditionSharedByKubelet` (pod_status.go:55-58).
fn pod_condition_shared_by_kubelet(condition_type: &str) -> bool {
    condition_type == "DisruptionTarget"
}

/// `isPodStatusByKubeletEqual` (status_manager.go:209-237): the conditions of
/// others are not compared.
pub fn is_pod_status_by_kubelet_equal(old: &PodStatus, new: &PodStatus) -> bool {
    let owned = |status: &PodStatus| {
        status
            .conditions
            .iter()
            .flatten()
            .filter(|c| {
                pod_condition_by_kubelet(&c.condition_type)
                    || pod_condition_shared_by_kubelet(&c.condition_type)
            })
            .map(|c| {
                let value = (c.status.clone(), c.message.clone(), c.reason.clone());
                (c.condition_type.clone(), value)
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    if owned(old) != owned(new) {
        return false;
    }
    let mut old = old.clone();
    old.conditions = new.conditions.clone();
    serde_json::to_value(&old).ok() == serde_json::to_value(new).ok()
}

/// `mergePodStatus` (status_manager.go:1240-1310): `new`, the kubelet's status
/// of `pod`, over `old`, the one the API holds.
pub fn merge_pod_status(
    pod: &Pod,
    old: &PodStatus,
    mut new: PodStatus,
    could_have_running_containers: bool,
) -> PodStatus {
    let terminal = |phase: &Option<Phase>| matches!(phase, Some(Phase::Failed | Phase::Succeeded));
    let transitioning = !terminal(&old.phase) && terminal(&new.phase);

    let mut conditions: Vec<PodCondition> = old
        .conditions
        .iter()
        .flatten()
        .filter(|c| !pod_condition_by_kubelet(&c.condition_type))
        .cloned()
        .collect();
    for mut c in new.conditions.take().unwrap_or_default() {
        if pod_condition_by_kubelet(&c.condition_type) {
            conditions.push(c);
        } else if pod_condition_shared_by_kubelet(&c.condition_type)
            && transitioning
            && !could_have_running_containers
        {
            // `updateLastTransitionTime` (:127-142).
            let previous = old
                .conditions
                .iter()
                .flatten()
                .find(|o| o.condition_type == c.condition_type && o.status == c.status);
            c.last_transition_time = match previous {
                Some(o) => o.last_transition_time,
                None => Some(chrono::Utc::now()),
            };
            match conditions
                .iter_mut()
                .find(|o| o.condition_type == c.condition_type)
            {
                Some(o) => *o = c,
                None => conditions.push(c),
            }
        }
    }
    new.conditions = Some(conditions);
    new.resource_claim_statuses = old.resource_claim_statuses.clone();
    new.extended_resource_claim_status = old.extended_resource_claim_status.clone();

    // No terminal phase while containers could still be running.
    if transitioning && could_have_running_containers {
        new.phase = old.phase.clone();
        new.reason = old.reason.clone();
        new.message = old.message.clone();
    }

    // "explicitly set ready conditions to false if the phase is terminal"
    let ready = new.conditions.iter().flatten().any(|c| {
        matches!(c.condition_type.as_str(), "Ready" | "ContainersReady") && c.status == "True"
    });
    if let Some(phase) = new.phase.clone().filter(|_| terminal(&new.phase) && ready) {
        for condition_type in ["ContainersReady", "Ready"] {
            let condition = terminal_phase_condition(pod, condition_type, &phase);
            update_pod_condition(&mut new, condition);
        }
    }
    new
}

/// `statusManager.podStatuses` (status_manager.go): the status last set for
/// each pod, by pod UID (a static pod's own, not its mirror's), whether or not
/// the API took it.
#[derive(Default)]
pub struct PodStatusCache(Mutex<HashMap<String, CachedPodStatus>>);

struct CachedPodStatus {
    status: PodStatus,
    is_static: bool,
}

impl PodStatusCache {
    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<String, CachedPodStatus>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set(&self, uid: &str, status: PodStatus, is_static: bool) {
        let entry = CachedPodStatus { status, is_static };
        self.entries().insert(uid.to_string(), entry);
    }

    /// `statusManager.GetPodStatus` (status_manager.go:418-423).
    pub fn get(&self, uid: &str) -> Option<PodStatus> {
        self.entries().get(uid).map(|e| e.status.clone())
    }

    pub fn remove(&self, uid: &str) {
        self.entries().remove(uid);
    }

    /// The UIDs of the pods of one kind with a cached status.
    pub fn uids(&self, is_static: bool) -> Vec<String> {
        self.entries()
            .iter()
            .filter(|(_, e)| e.is_static == is_static)
            .map(|(uid, _)| uid.clone())
            .collect()
    }

    /// `RemoveOrphanedStatuses` (status_manager.go:936-952) for the pods of one
    /// kind: the other kind's pod set comes from another source.
    pub fn remove_orphaned(&self, is_static: bool, keep: impl Fn(&str) -> bool) {
        self.entries()
            .retain(|uid, e| e.is_static != is_static || keep(uid));
    }
}

/// `PodResizePending` / `PodResizeInProgress`: owned by the allocation
/// manager's status half, not by the runtime-derived conditions.
fn is_resize_condition_type(condition_type: &str) -> bool {
    matches!(condition_type, "PodResizePending" | "PodResizeInProgress")
}

/// What the caller observed; the generator adds everything derived from the
/// pod's prior status.
pub struct ApiPodStatusInput {
    pub phase: Phase,
    pub message: Option<String>,
    pub reason: Option<String>,
    pub host_ip: Option<String>,
    pub host_ips: Option<Vec<HostIP>>,
    pub pod_ip: Option<String>,
    pub pod_ips: Option<Vec<PodIP>>,
    /// Kubelet-owned conditions already generated by the caller, read only by
    /// [`generate_api_pod_status_with_resize`]; [`generate_api_pod_status`]
    /// regenerates them and takes only `PodReadyToStartContainers` from here.
    /// `PodResizePending` / `PodResizeInProgress` are ignored here: they come
    /// from [`ApiPodStatusInput::resize_conditions`].
    pub conditions: Vec<PodCondition>,
    /// The status manager's resize conditions
    /// (`determinePodResizeStatus`, kubelet_pods.go:1874-1885), appended
    /// after the preserved non-kubelet conditions (:1963-1976). Empty when
    /// InPlacePodVerticalScaling is off or the pod is terminal.
    pub resize_conditions: Vec<PodCondition>,
    pub container_statuses: Option<Vec<ContainerStatus>>,
    pub init_container_statuses: Option<Vec<ContainerStatus>>,
    pub ephemeral_container_statuses: Option<Vec<ContainerStatus>>,
    pub qos_class: Option<String>,
    pub start_time: chrono::DateTime<chrono::Utc>,
    /// Result of the `PodSyncHandlers` `ShouldEvict` loop
    /// (kubelet_pods.go:1928-1936); `None` when no handler asked to evict.
    pub should_evict: Option<ShouldEvictResponse>,
}

/// `lifecycle.ShouldEvictResponse` (pkg/kubelet/lifecycle/interfaces.go:67),
/// the `Evict == true` arm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShouldEvictResponse {
    pub reason: String,
    pub message: String,
}

/// `activeDeadlineHandler.ShouldEvict` (pkg/kubelet/active_deadline.go:70) /
/// `pastActiveDeadline` (:79). `pod.status` stands in for the status
/// manager's cached status (`podStatusProvider.GetPodStatus`): this kubelet
/// has no separate cache, so the API status is the latest status. The
/// `recorder.Eventf` upstream emits is the caller's concern.
pub fn active_deadline_should_evict(
    pod: &Pod,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<ShouldEvictResponse> {
    let deadline = pod.spec.as_ref()?.active_deadline_seconds?;
    crate::kubelet::active_deadline_elapsed(pod.status.as_ref(), deadline, now)?;
    Some(ShouldEvictResponse {
        reason: crate::kubelet::ACTIVE_DEADLINE_REASON.to_string(),
        message: crate::kubelet::ACTIVE_DEADLINE_MESSAGE.to_string(),
    })
}

impl ApiPodStatusInput {
    /// Input for a phase transition that has no fresh runtime observation
    /// (liveness restart, kubelet-side failure): every observed field is the
    /// pod's last published value, so only `phase`/`reason`/`message` change.
    /// Stands in for upstream's `convertStatusToAPIStatus` over an unchanged
    /// runtime snapshot (kubelet_pods.go:1895-1904). `reason`/`message` of
    /// `None` fall through to the generator's preservation rule.
    pub fn from_prior(
        pod: &Pod,
        phase: Phase,
        reason: Option<String>,
        message: Option<String>,
        (host_ip, host_ips): (Option<String>, Option<Vec<HostIP>>),
        now: chrono::DateTime<chrono::Utc>,
    ) -> Self {
        let prior = pod.status.as_ref();
        Self {
            phase,
            message,
            reason,
            host_ip: prior.and_then(|s| s.host_ip.clone()).or(host_ip),
            host_ips: prior.and_then(|s| s.host_i_ps.clone()).or(host_ips),
            pod_ip: prior.and_then(|s| s.pod_ip.clone()),
            pod_ips: prior.and_then(|s| s.pod_i_ps.clone()),
            resize_conditions: Vec::new(),
            conditions: prior
                .and_then(|s| s.conditions.as_ref())
                .map(|cs| {
                    cs.iter()
                        .filter(|c| pod_condition_by_kubelet(&c.condition_type))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default(),
            container_statuses: prior.and_then(|s| s.container_statuses.clone()),
            init_container_statuses: prior.and_then(|s| s.init_container_statuses.clone()),
            ephemeral_container_statuses: prior
                .and_then(|s| s.ephemeral_container_statuses.clone()),
            qos_class: prior.and_then(|s| s.qos_class.clone()),
            start_time: prior.and_then(|s| s.start_time).unwrap_or(now),
            should_evict: None,
        }
    }
}

/// Port of the pure part of `generateAPIPodStatus`
/// (pkg/kubelet/kubelet_pods.go:1889). The host-IP block is applied by the
/// caller via `Kubelet::apply_host_ips_to_pod`.
pub fn generate_api_pod_status(pod: &Pod, input: ApiPodStatusInput) -> PodStatus {
    generate_api_pod_status_inner(pod, input, true)
}

/// `generateAPIPodStatus` with the status manager's resize conditions
/// (`determinePodResizeStatus`, kubelet_pods.go:1875) supplied by the caller.
pub fn generate_api_pod_status_with_resize(
    pod: &Pod,
    mut input: ApiPodStatusInput,
    resize_conditions: &[PodCondition],
    pod_is_terminal: bool,
) -> PodStatus {
    // `determinePodResizeStatus` returns no conditions for a terminal pod.
    if !pod_is_terminal {
        input.resize_conditions = resize_conditions.to_vec();
    }
    generate_api_pod_status_inner(pod, input, false)
}

/// `regenerate` false takes `input.conditions` as already generated.
fn generate_api_pod_status_inner(
    pod: &Pod,
    input: ApiPodStatusInput,
    regenerate: bool,
) -> PodStatus {
    let api_phase = pod.status.as_ref().and_then(|s| s.phase.clone());
    // `pod.Status` is the API pod's status. A static pod's is the file pod's,
    // which has none. Here the pod passed in is the stored mirror, and a
    // terminal phase inherited from it is not authoritative for the static pod
    // (TODO(#116484)): it must not be forced back onto it. The phase is
    // recomputed from runtime state, which can itself yield a terminal one
    // (#5403).
    let api_phase = if crate::lifecycle_predicate::is_static_pod(pod)
        && crate::lifecycle::phase_is_terminal(api_phase.as_ref())
    {
        None
    } else {
        api_phase
    };

    // Three-way merge (kubelet_pods.go:1906-1917): upstream merges the status
    // manager's cached status, the runtime-derived phase and the API status.
    // This kubelet has no status-manager cache, so oldPodStatus == pod.Status
    // and the two terminal arms collapse into one.
    let mut phase = Some(input.phase);
    if !crate::lifecycle::phase_is_terminal(phase.as_ref())
        && crate::lifecycle::phase_is_terminal(api_phase.as_ref())
    {
        phase = api_phase.clone();
    }

    // "preserve all conditions not owned by the kubelet"
    // (kubelet_pods.go:1957-1962), then the kubelet-owned ones.
    let mut conditions: Vec<PodCondition> = pod
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .map(|cs| {
            cs.iter()
                .filter(|c| !pod_condition_by_kubelet(&c.condition_type))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    // InPlacePodVerticalScaling (GA in 1.35), kubelet_pods.go:1969-1980:
    // `determinePodResizeStatus` returns the status manager's resize conditions,
    // or none for a terminal pod. "Clear the condition's observed generation"
    // when `CalculatePodConditionObservedGeneration` is 0 (the pod has no
    // generation, PodObservedGenerationTracking being GA and locked on).
    let generation = pod.metadata.generation.unwrap_or(0);
    for mut c in input.resize_conditions {
        if generation == 0 {
            c.observed_generation = None;
        }
        conditions.push(c);
    }
    // Disruption conditions are already kept above: `DisruptionTarget` is not
    // kubelet-owned, so the copy at kubelet_pods.go:1986-1990 (replace in place
    // or append) is the filter's pass-through.

    // "preserve the reason and message which is associated with the phase"
    // (kubelet_pods.go:1915-1926). Upstream's generated status never carries
    // a reason/message, so the old status' wins when the phase is unchanged.
    // Here a caller-supplied Some(..) plays the role of upstream's explicit
    // overrides (the ShouldEvict block, :1929-1935, and the status-manager
    // rejection paths): it is kept as-is.
    let (mut reason, mut message) = (input.reason, input.message);
    let old_phase = pod.status.as_ref().and_then(|s| s.phase.clone());
    if phase == old_phase {
        let old = pod.status.as_ref();
        if reason.is_none() {
            reason = old.and_then(|s| s.reason.clone()).filter(|r| !r.is_empty());
        }
        if message.is_none() {
            message = old
                .and_then(|s| s.message.clone())
                .filter(|m| !m.is_empty());
        }
    }

    // "check if an internal module has requested the pod is evicted and
    // override the reason and message" (kubelet_pods.go:1928-1936).
    if let Some(evict) = input.should_evict {
        phase = Some(Phase::Failed);
        reason = Some(evict.reason);
        message = Some(evict.message);
    }

    // "pods are not allowed to transition out of terminal phases"
    // (kubelet_pods.go:1938-1945): force back to the API server's phase.
    // Reason/message set above are deliberately left, as upstream does.
    if crate::lifecycle::phase_is_terminal(api_phase.as_ref()) && phase != api_phase {
        phase = api_phase;
    }

    // Kubelet-owned conditions, generated from the final phase. Each `status.Generate*Condition`
    // stamps ObservedGeneration (pkg/kubelet/status/generate.go:55-248).
    // PodScheduled is appended last by generateAPIPodStatus itself
    // (kubelet_pods.go:2012-2016); a caller-supplied one only donates its
    // lastTransitionTime, which upstream's status manager stamps later.
    let mut scheduled_time = None;
    let supplied = if regenerate {
        crate::pod_conditions::regenerate_kubelet_conditions(
            pod,
            &input.conditions,
            &conditions,
            input.container_statuses.as_deref(),
            input.init_container_statuses.as_deref(),
            phase.as_ref().unwrap_or(&Phase::Pending),
            chrono::Utc::now(),
        )
    } else {
        input.conditions
    };
    for mut c in supplied {
        if is_resize_condition_type(&c.condition_type) {
            continue;
        }
        if c.condition_type == "PodScheduled" {
            scheduled_time = c.last_transition_time;
            continue;
        }
        if generation != 0 {
            c.observed_generation = Some(generation);
        }
        conditions.push(c);
    }
    conditions.push(PodCondition {
        condition_type: "PodScheduled".to_string(),
        status: "True".to_string(),
        reason: None,
        message: None,
        last_probe_time: None,
        last_transition_time: scheduled_time,
        observed_generation: (generation != 0).then_some(generation),
    });

    // Fields this kubelet does not generate are carried over from the prior
    // status: upstream writes status via a patch (status_manager.go
    // patchPodStatus), so omitted fields survive; our write is a full update.
    let prior = pod.status.as_ref();

    PodStatus {
        phase,
        message,
        reason,
        resize: prior.and_then(|s| s.resize.clone()),
        allocated_resources: prior.and_then(|s| s.allocated_resources.clone()),
        resource_claim_statuses: prior.and_then(|s| s.resource_claim_statuses.clone()),
        nominated_node_name: prior.and_then(|s| s.nominated_node_name.clone()),
        resources: prior.and_then(|s| s.resources.clone()),
        extended_resource_claim_status: prior
            .and_then(|s| s.extended_resource_claim_status.clone()),
        host_ip: input.host_ip,
        host_i_ps: input.host_ips,
        pod_ip: input.pod_ip,
        pod_i_ps: input.pod_ips,
        conditions: Some(conditions),
        container_statuses: input.container_statuses,
        init_container_statuses: input.init_container_statuses,
        ephemeral_container_statuses: input.ephemeral_container_statuses,
        observed_generation: pod.metadata.generation,
        qos_class: input.qos_class,
        start_time: Some(input.start_time),
    }
}

/// The status `rejectPod` hands to `statusManager.SetPodStatus`
/// (pkg/kubelet/kubelet.go:2475-2482): a minimal Failed status with the QOS
/// class kept, `"Pod was rejected: " + message`, and `observedGeneration`
/// (`SetPodStatus`, status_manager.go:432-433). It is NOT produced by
/// `generateAPIPodStatus`. `mergePodStatus` (status_manager.go) keeps only the
/// conditions the kubelet does not own from the pod's prior status.
pub fn rejected_pod_status(pod: &Pod, reason: &str, message: &str) -> PodStatus {
    let conditions: Vec<PodCondition> = pod
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .map(|cs| {
            cs.iter()
                .filter(|c| !pod_condition_by_kubelet(&c.condition_type))
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    PodStatus {
        qos_class: Some(
            kubernetes_rs_common::qos::compute_pod_qos(pod)
                .as_str()
                .to_string(),
        ),
        phase: Some(Phase::Failed),
        reason: Some(reason.to_string()),
        message: Some(format!("Pod was rejected: {message}")),
        observed_generation: pod.metadata.generation,
        conditions: (!conditions.is_empty()).then_some(conditions),
        ..Default::default()
    }
}

pub const ACTIVE_DEADLINE_REASON: &str = "DeadlineExceeded";

pub const ACTIVE_DEADLINE_MESSAGE: &str =
    "Pod was active on the node longer than the specified deadline";

pub fn active_deadline_elapsed(
    status: Option<&PodStatus>,
    deadline_seconds: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<i64> {
    let start_time = status.and_then(|status| status.start_time)?;
    let elapsed = now.signed_duration_since(start_time).num_seconds();
    if elapsed >= deadline_seconds {
        Some(elapsed)
    } else {
        None
    }
}
