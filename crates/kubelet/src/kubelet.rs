use crate::cri_runtime::runtime::ProbeFailure;
use crate::cri_runtime::CriContainerRuntime;
use crate::eviction::{get_node_stats, EvictionManager, EvictionSignal};
use std::path::Path;

use crate::eviction_notifier::{
    cgroup_memory_stats, memory_cgroup_mount_point, memory_thresholds, root_memory_stats,
    CgroupNotifierFactory, MemoryStats, MemorySummary, MemoryThresholdNotifier, ThresholdNotifier,
    NOTIFIER_REFRESH_INTERVAL,
};
use crate::lifecycle::{phase_is_terminal, should_skip_phase_write};
use anyhow::Result;
use kubernetes_rs_common::{
    resources::{
        ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStateWaiting,
        ContainerStatus, Node, NodeAddress, NodeSpec, NodeStatus, ObjectReference, Pod,
        PodCondition, PodIP, PodStatus,
    },
    types::Phase,
};
use kubernetes_rs_storage::{build_key, build_prefix, Storage, StorageBackend, WatchEvent};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{atomic::Ordering, Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Pod worker state machine matching K8s pkg/kubelet/pod_workers.go.
///
/// K8s transitions:
/// - SyncPod: normal operation — create/update containers, retry on failure
/// - TerminatingPod: pod is being stopped (deletionTimestamp set OR evicted)
///   → stop containers, run preStop hooks, set Phase=Failed
/// - TerminatedPod: all containers stopped → delete pod from storage
///
/// IMPORTANT: Container creation errors do NOT trigger TerminatingPod.
/// The kubelet retries in SyncPod state. Only deletion and eviction trigger it.
/// K8s ref: pkg/kubelet/pod_workers.go:110-117, 260
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::enum_variant_names)]
pub enum PodWorkerState {
    /// Pod is expected to be started and running. Failures are retried.
    SyncPod,
    /// Pod is being torn down — deletion or eviction requested.
    TerminatingPod,
    /// All containers stopped, pod can be removed from storage.
    TerminatedPod,
}

/// Initial CrashLoopBackOff delay before the *second* restart of a container.
/// The first restart after a crash is immediate. Matches upstream
/// `pkg/kubelet/kubelet.go` `backOffPeriod = 10s`.
/// `nodeReadyGracePeriod` (pkg/kubelet/kubelet.go:157).
const NODE_READY_GRACE_PERIOD: Duration = Duration::from_secs(120);
const CRASHLOOP_BACKOFF_INITIAL: Duration = Duration::from_secs(10);
/// Default maximum CrashLoopBackOff delay: upstream `MaxCrashLoopBackOff` (5m),
/// overridable by `crashLoopBackOff.maxContainerRestartPeriod`.
const CRASHLOOP_BACKOFF_MAX: Duration = crate::config::MAX_CONTAINER_BACKOFF;
/// `reducedMaxCrashLoopBackOff` (pkg/kubelet/kubelet.go:167): max backoff when
/// the `ReduceDefaultCrashLoopBackOffDecay` gate is on.
const REDUCED_CRASHLOOP_BACKOFF_MAX: Duration = Duration::from_secs(60);
/// `reducedInitialCrashLoopBackOff` (pkg/kubelet/kubelet.go:174): initial
/// backoff when the `ReduceDefaultCrashLoopBackOffDecay` gate is on.
const REDUCED_CRASHLOOP_BACKOFF_INITIAL: Duration = Duration::from_secs(1);

/// Port of `newCrashLoopBackOff` (pkg/kubelet/kubelet.go:345-361), returning
/// `(boMax, boInitial)`. `configured` is
/// `kubeCfg.CrashLoopBackOff.MaxContainerRestartPeriod` after defaulting
/// (see `KubeletConfiguration::effective_max_container_restart_period_gated`);
/// it is only consulted when `KubeletCrashLoopBackOffMax` is enabled, exactly
/// as upstream.
pub fn new_crash_loop_backoff(configured: Option<Duration>) -> (Duration, Duration) {
    use kubernetes_rs_common::feature_gates::{enabled, Feature};
    let mut bo_max = CRASHLOOP_BACKOFF_MAX;
    let mut bo_initial = CRASHLOOP_BACKOFF_INITIAL;
    if enabled(Feature::ReduceDefaultCrashLoopBackOffDecay) {
        bo_max = REDUCED_CRASHLOOP_BACKOFF_MAX;
        bo_initial = REDUCED_CRASHLOOP_BACKOFF_INITIAL;
    }
    if enabled(Feature::KubeletCrashLoopBackOffMax) {
        // operator-invoked configuration always has precedence if valid
        if let Some(d) = configured {
            bo_max = d;
        }
        if bo_max < bo_initial {
            bo_initial = bo_max;
        }
    }
    (bo_max, bo_initial)
}

/// Defensive backoff for a terminal pod whose `finalize_terminated_pod_storage`
/// reported removal but left the object in storage (#1157). The per-pod worker
/// would otherwise re-enter `TerminatingPod` every reconcile and re-stop
/// containers forever. We back off the terminate retry (initial, doubling,
/// capped) and escalate the log so a storage-delete regression is loud.
pub const TERMINAL_FINALIZE_BACKOFF_INITIAL: Duration = Duration::from_secs(5);
/// Cap for the terminal-finalize retry backoff.
pub const TERMINAL_FINALIZE_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// Attempt count at which the still-present warning escalates to `error!`.
const TERMINAL_FINALIZE_ERROR_THRESHOLD: u32 = 3;

/// Per-attempt ceiling on `runtime.start_pod` (sandbox creation → image pull →
/// container start). On expiry the future is dropped, which cancels the
/// in-flight CRI call — and a cancelled `RunPodSandbox` leaves an orphaned
/// NOT_READY sandbox that keeps its name reserved in containerd, so every
/// subsequent retry fails permanently with "failed to reserve sandbox name …
/// is reserved for <id>" and the pod never starts (#1050). The old 30s value
/// was shorter than a *cold* `pause`/app image pull from a slow registry, so an
/// early pod could churn the full 300s e2e deadline (later pods succeeded once
/// the image cached), surfacing as flaky "Networking Granular Checks" failures.
/// Upstream imposes no such blanket cap — RunPodSandbox is bounded by the 2-min
/// `runtimeRequestTimeout` and image pulls run unbounded-with-progress. 4 min
/// comfortably covers a cold pull while still bounding a genuinely wedged call.
const POD_START_TIMEOUT: Duration = Duration::from_secs(240);
pub(crate) use crate::pod_status::ACTIVE_DEADLINE_MESSAGE;
pub use crate::pod_status::{active_deadline_elapsed, ACTIVE_DEADLINE_REASON};

/// Backoff delay before re-attempting termination of a terminal pod whose
/// storage delete isn't taking effect, given the failed-attempt `count` (1 =
/// first failure). Pure so it can be unit-tested without wall-clock state.
pub fn terminal_finalize_backoff(count: u32) -> Duration {
    let shifts = count.saturating_sub(1).min(6);
    TERMINAL_FINALIZE_BACKOFF_INITIAL
        .saturating_mul(2u32.pow(shifts))
        .min(TERMINAL_FINALIZE_BACKOFF_MAX)
}

/// Per-container CrashLoopBackOff state. This is the kubelet-owned source of
/// truth for `restartCount` and restart pacing, decoupled from sync frequency.
///
/// Without this, the old code incremented `restartCount` once per *sync that
/// observed a terminated container* and restarted with no wall-clock gate — so
/// the watch-driven sync hot loop (~30 Hz) drove `restartCount` to tens of
/// thousands instead of the handful the conformance suite expects. K8s ref:
/// The pod's `status.startTime`: set once (when the pod first becomes Running)
/// and preserved across every later status rebuild. Resetting it each sync
/// would zero out the activeDeadlineSeconds elapsed clock so the deadline is
/// never reached. Upstream stamps startTime once and never moves it.
pub fn preserved_start_time(
    prior: Option<chrono::DateTime<chrono::Utc>>,
    now: chrono::DateTime<chrono::Utc>,
) -> chrono::DateTime<chrono::Utc> {
    prior.unwrap_or(now)
}

fn init_container_completed_successfully(
    init_statuses: Option<&[ContainerStatus]>,
    container_name: &str,
) -> bool {
    init_statuses
        .and_then(|statuses| statuses.iter().find(|s| s.name == container_name))
        .map(|status| {
            matches!(
                &status.state,
                Some(ContainerState {
                    terminated: Some(ContainerStateTerminated { exit_code: 0, .. }),
                    ..
                })
            )
        })
        .unwrap_or(false)
}

/// Whether a restartable init container with a startup probe can hold back app
/// container start.
fn has_startup_gated_sidecar(pod: &Pod) -> bool {
    pod.spec
        .iter()
        .flat_map(|s| s.init_containers.iter().flatten())
        .any(|c| c.restart_policy.as_deref() == Some("Always") && c.startup_probe.is_some())
}

/// The `waiting.reason` an app container should report when it has not started
/// because `start_pod` errored before reaching the app containers.
///
/// Upstream `convertToAPIContainerStatuses` (kubelet_pods.go:2431-2433) uses
/// `PodInitializing` as the default waiting reason for EVERY container in a pod
/// that has init containers, until initialization is complete. So an app
/// container still blocked behind a running or failing init container must
/// report `PodInitializing`, not `ContainerCreating` — this is what the
/// NodeConformance spec "should not start app containers if init containers
/// fail on a RestartAlways pod" asserts for the app container `run1`.
///
/// Once every gating init container is satisfied (a plain init container has
/// terminated with exit 0; a restartable/sidecar init container has started),
/// a genuine app-container start error surfaces as `ContainerCreating`.
pub fn app_container_waiting_reason(
    pod: &Pod,
    init_statuses: Option<&[ContainerStatus]>,
) -> &'static str {
    let Some(spec) = pod.spec.as_ref() else {
        return "ContainerCreating";
    };
    let init = match spec.init_containers.as_ref() {
        Some(ic) if !ic.is_empty() => ic,
        _ => return "ContainerCreating",
    };
    // Restartable (sidecar) init containers never terminate; they gate app
    // start on being *started*, which without a startup probe is true as soon
    // as they run. Plain init containers gate until they terminate successfully
    // (exit 0). A still-running or failed plain init container therefore keeps
    // app containers PodInitializing.
    let all_init_done = init.iter().all(|c| {
        if c.restart_policy.as_deref() == Some("Always") {
            c.startup_probe.is_none()
                || init_statuses
                    .into_iter()
                    .flatten()
                    .any(|s| s.name == c.name && s.started == Some(true))
        } else {
            init_container_completed_successfully(init_statuses, &c.name)
        }
    });
    if all_init_done {
        "ContainerCreating"
    } else {
        "PodInitializing"
    }
}

pub fn init_container_failed_terminally(
    pod: &Pod,
    init_statuses: Option<&[ContainerStatus]>,
) -> bool {
    let restart_policy = pod
        .spec
        .as_ref()
        .and_then(|s| s.restart_policy.as_deref())
        .unwrap_or("Always");
    if restart_policy != "Never" {
        return false;
    }

    pod.spec
        .as_ref()
        .and_then(|s| s.init_containers.as_ref())
        .map(|init_containers| {
            init_containers.iter().any(|container| {
                container.restart_policy.as_deref() != Some("Always")
                    && init_statuses
                        .and_then(|statuses| statuses.iter().find(|s| s.name == container.name))
                        .is_some_and(|status| {
                            matches!(
                                &status.state,
                                Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if *exit_code != 0
                            )
                        })
            })
        })
        .unwrap_or(false)
}

/// The kubelet's [`PodStateProvider`](crate::volume_manager::populator::PodStateProvider)
/// (`podWorkers.ShouldPodContainersBeTerminating` / `ShouldPodRuntimeBeRemoved`,
/// `pkg/kubelet/pod_workers.go:685-707`).
///
/// Upstream answers from `podSyncStatuses`, which holds an entry for every pod
/// the workers know, running or not. `pod_states` only holds pods that left
/// `SyncPod`, so a pod without an entry is looked up in the pod manager: one
/// that is present is running (`SyncPod`) unless its object says otherwise; one
/// that is not is "unknown to the workers" and answers `podsSynced`, as upstream.
pub struct KubeletPodStateProvider {
    pub pod_states: Arc<Mutex<HashMap<String, PodWorkerState>>>,
    pub pods_synced: Arc<std::sync::atomic::AtomicBool>,
    pub pod_manager: Arc<dyn crate::podcertificate::PodManager>,
}

impl crate::volume_manager::populator::PodStateProvider for KubeletPodStateProvider {
    /// `status.IsTerminationStarted()` for a known pod, else `podsSynced`.
    fn should_pod_containers_be_terminating(&self, uid: &str) -> bool {
        let state = self.pod_states.lock().unwrap().get(uid).cloned();
        match state {
            Some(PodWorkerState::TerminatingPod | PodWorkerState::TerminatedPod) => true,
            Some(PodWorkerState::SyncPod) => false,
            None => match self.pod_manager.get_pod_by_uid(uid) {
                Some(pod) => {
                    pod.metadata.deletion_timestamp.is_some()
                        || terminal_phase_requires_termination(&pod)
                }
                None => self.pods_synced.load(Ordering::SeqCst),
            },
        }
    }

    /// `status.IsTerminated()` for a known pod, else `podsSynced`.
    fn should_pod_runtime_be_removed(&self, uid: &str) -> bool {
        let state = self.pod_states.lock().unwrap().get(uid).cloned();
        let pod = self.pod_manager.get_pod_by_uid(uid);
        if state.is_none() && pod.is_none() {
            return self.pods_synced.load(Ordering::SeqCst);
        }
        pod_runtime_removable(state.as_ref(), pod.as_deref())
    }
}

/// `convertToAPIContainerStatuses` (kubelet_pods.go): a container the runtime
/// no longer has (it reads as never created) keeps its old terminated status.
fn keep_terminated_statuses(statuses: &mut [ContainerStatus], old: Option<&PodStatus>) {
    let Some(old) = old.and_then(|s| s.container_statuses.as_ref()) else {
        return;
    };
    for status in statuses {
        let never_created = status
            .state
            .as_ref()
            .and_then(|s| s.waiting.as_ref())
            .and_then(|w| w.reason.as_deref())
            .is_some_and(|r| r == "ContainerCreating" || r == "PodInitializing");
        if !never_created {
            continue;
        }
        if let Some(kept) = old.iter().find(|o| {
            o.name == status.name && o.state.as_ref().is_some_and(|s| s.terminated.is_some())
        }) {
            *status = kept.clone();
        }
    }
}

/// The `becameTerminating` cases of `UpdatePod` an API pod can show
/// (pod_workers.go:869-881): deleted, or in a terminal phase, whatever its
/// `restartPolicy`.
fn becomes_terminating(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_some()
        || matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Succeeded | Phase::Failed)
        )
}

/// The part of `UpdatePod` (pod_workers.go:920-995) a pod update needs on
/// arrival, as the pod's worker is busy and cannot read the update itself: a
/// pod that became terminating cancels its running sync, and while it
/// terminates a shorter `deletionGracePeriodSeconds` shortens its period.
pub fn record_pod_update_grace(
    pod_states: &Mutex<HashMap<String, PodWorkerState>>,
    periods: &crate::lifecycle::PodGracePeriods,
    pod: &Pod,
) {
    if becomes_terminating(pod) {
        periods.request_termination(&pod.metadata.uid);
    }
    if pod.metadata.deletion_timestamp.is_some()
        && matches!(
            pod_states.lock().unwrap().get(&pod.metadata.uid),
            Some(PodWorkerState::TerminatingPod)
        )
    {
        periods.effective(pod, None);
    }
}

/// `podWorkers.ShouldPodRuntimeBeRemoved` (pod_workers.go:697-706): the worker
/// has terminated the pod. With the arguments of [`pod_content_removable`].
pub fn pod_runtime_removable(state: Option<&PodWorkerState>, pod: Option<&Pod>) -> bool {
    match state {
        Some(PodWorkerState::TerminatedPod) => true,
        Some(PodWorkerState::SyncPod | PodWorkerState::TerminatingPod) => false,
        None => pod.is_none_or(pod_volumes_released),
    }
}

/// `podWorkers.ShouldPodContentBeRemoved` (pod_workers.go:709-718): evicted,
/// or deleted and terminated; a pod no source knows has nothing to keep once
/// all sources are ready, which the caller checks. `state` is the pod's
/// `pod_states` entry, `pod` the object a source still holds.
pub fn pod_content_removable(state: Option<&PodWorkerState>, pod: Option<&Pod>) -> bool {
    let evicted_or_deleted = |p: &Pod| {
        p.metadata.deletion_timestamp.is_some()
            || p.status.as_ref().and_then(|s| s.reason.as_deref()) == Some("Evicted")
    };
    match state {
        Some(PodWorkerState::SyncPod | PodWorkerState::TerminatingPod) => false,
        Some(PodWorkerState::TerminatedPod) => pod.is_none_or(evicted_or_deleted),
        // `pod_states` drops a finished pod (and starts empty after a
        // restart) while upstream keeps its status as long as the pod is
        // configured, so the object answers: nothing runs and it is terminal.
        None => pod.is_none_or(|p| pod_volumes_released(p) && evicted_or_deleted(p)),
    }
}

/// The `podSyncStatuses[uid]` view for [`pod_content_removable`]. `pod_states`
/// only holds pods that left `SyncPod`, so a pod that a live worker last synced
/// (`worker_uids`: worker key -> UID) has no entry but is in `SyncPod`.
/// A `TerminatingPod` entry whose worker is gone (the object was deleted while
/// it was being killed) is left over: upstream drops the status of such a pod
/// (`removeTerminatedWorker`), so it is unknown.
pub fn known_pod_state(
    uid: &str,
    pod_states: &HashMap<String, PodWorkerState>,
    worker_uids: &HashMap<String, String>,
    live_workers: impl Fn(&str) -> bool,
) -> Option<PodWorkerState> {
    let live = worker_uids
        .iter()
        .any(|(key, synced)| synced == uid && live_workers(key));
    match pod_states.get(uid) {
        Some(PodWorkerState::TerminatedPod) => Some(PodWorkerState::TerminatedPod),
        state if live => Some(state.cloned().unwrap_or(PodWorkerState::SyncPod)),
        _ => None,
    }
}

/// How often the node Lease is renewed: `nodeLeaseRenewIntervalFraction`
/// (0.25) of its duration (pkg/kubelet/kubelet.go:1078-1079).
pub fn node_lease_renew_interval(duration_seconds: i32) -> Duration {
    Duration::from_secs_f64(f64::from(duration_seconds.max(1)) * 0.25)
}

/// The renewal half of `controller.newLease`
/// (component-helpers/apimachinery/lease/controller.go:269-297): the duration
/// is rewritten too, the configuration may have changed since creation.
pub fn renew_node_lease(
    lease: &mut kubernetes_rs_common::resources::Lease,
    duration_seconds: i32,
    now: chrono::DateTime<chrono::Utc>,
) {
    if let Some(spec) = lease.spec.as_mut() {
        spec.lease_duration_seconds = Some(duration_seconds);
        spec.renew_time = Some(now);
    }
}

/// Whether a pod still in the API no longer wants its volumes mounted: its
/// phase is terminal and no container is still running. Upstream's populator
/// drops a pod's volumes from the desired state once
/// `ShouldPodRuntimeBeRemoved` holds (`pod_workers.go:698`,
/// `desired_state_of_world_populator.go:221-233`), i.e. the pod worker has seen
/// every container exit.
pub fn pod_volumes_released(pod: &Pod) -> bool {
    let Some(status) = pod.status.as_ref() else {
        return false;
    };
    matches!(status.phase, Some(Phase::Succeeded | Phase::Failed))
        && !status
            .container_statuses
            .iter()
            .flatten()
            .chain(status.init_container_statuses.iter().flatten())
            .any(|c| {
                matches!(
                    c.state,
                    Some(ContainerState {
                        running: Some(ContainerStateRunning { .. }),
                        ..
                    })
                )
            })
}

fn deadline_exceeded_terminal(status: Option<&PodStatus>) -> bool {
    status.is_some_and(|status| {
        status.phase == Some(Phase::Failed)
            && status.reason.as_deref() == Some(ACTIVE_DEADLINE_REASON)
    })
}

/// Extract the longest `BackoffHint` from an anyhow::Error's source chain.
/// If no hint is found, returns the default backOffPeriod (10s) to match
/// K8s `podWorkers.completeWork` fallback.
pub(crate) fn backoff_from_error(err: &anyhow::Error) -> std::time::Duration {
    crate::lifecycle::BackoffHint::from_anyhow(err)
}

/// `NetworkNotReadyErrorMsg` (`pkg/kubelet/errors.go:23`).
const NETWORK_NOT_READY_ERROR_MSG: &str = "network is not ready";

/// `backOffOnTransientErrorPeriod` (`pkg/kubelet/pod_workers.go`).
const BACK_OFF_ON_TRANSIENT_ERROR_PERIOD: Duration = Duration::from_secs(1);

/// `workerBackOffPeriodJitterFactor` (`pkg/kubelet/pod_workers.go`).
const WORKER_BACK_OFF_PERIOD_JITTER_FACTOR: f64 = 0.5;

/// The delay `podWorkers.completeWork` (`pod_workers.go:1509-1533`) requeues a
/// failed sync with: a network that is not ready may soon be, so it is retried
/// after a short period; `random` is in `[0, 1)`.
pub fn sync_error_backoff(err: &anyhow::Error, random: f64) -> Duration {
    if is_network_not_ready(err) {
        return crate::node_status::jitter(
            BACK_OFF_ON_TRANSIENT_ERROR_PERIOD,
            WORKER_BACK_OFF_PERIOD_JITTER_FACTOR,
            random,
        );
    }
    Duration::from_secs(backoff_from_error(err).as_secs().max(10))
}

fn is_network_not_ready(err: &anyhow::Error) -> bool {
    err.to_string().contains(NETWORK_NOT_READY_ERROR_MSG)
}

/// Runtime container statuses as the API reports them. Readiness and startup of
/// a running container are the prober's, so they are kept from `stored` for the
/// same container; a stopped one is ready only as a completed init container.
fn observed_statuses(
    observed: Vec<ContainerStatus>,
    stored: Option<&[ContainerStatus]>,
    init: bool,
) -> Vec<ContainerStatus> {
    observed
        .into_iter()
        .map(|mut seen| {
            let running = matches!(
                seen.state,
                Some(ContainerState {
                    running: Some(_),
                    ..
                })
            );
            if running {
                let prior = stored.into_iter().flatten().find(|p| {
                    p.name == seen.name
                        && (p.container_id.is_none() || p.container_id == seen.container_id)
                });
                seen.ready = prior.is_some_and(|p| p.ready);
                seen.started = prior.and_then(|p| p.started);
            } else {
                seen.ready = init
                    && matches!(
                        &seen.state,
                        Some(ContainerState {
                            terminated: Some(t),
                            ..
                        }) if t.exit_code == 0
                    );
            }
            seen
        })
        .collect()
}

/// `should_skip_phase_write` for the pod found in storage. A static pod's
/// storage object is its mirror, and a terminal phase inherited from it is not
/// authoritative for the static pod (`getPhase`'s `podIsTerminal` branch and
/// status_manager.go:784 leave static pods out, TODO(#116484)). The phase is
/// recomputed from runtime state, which can itself yield a terminal one. So the
/// stored phase never blocks a write, a restart or a start (#5403).
fn should_skip_phase_write_for(pod: &Pod, current: Option<&Phase>, incoming: &Phase) -> bool {
    !crate::lifecycle_predicate::is_static_pod(pod) && should_skip_phase_write(current, incoming)
}

pub fn terminal_phase_requires_termination(pod: &Pod) -> bool {
    let is_terminal_phase = pod
        .status
        .as_ref()
        .and_then(|s| s.phase.as_ref())
        .map(|p| matches!(p, Phase::Succeeded | Phase::Failed))
        .unwrap_or(false);
    if !is_terminal_phase {
        return false;
    }

    let restart_policy = pod
        .spec
        .as_ref()
        .and_then(|s| s.restart_policy.as_deref())
        .unwrap_or("Always");

    restart_policy != "Always" || deadline_exceeded_terminal(pod.status.as_ref())
}

/// Set `status.allocatable` from `status.capacity`, the `Set Allocatable`
/// step of `MachineInfo` (pkg/kubelet/nodestatus/setters.go:292-316): drop an
/// extended resource capacity no longer lists, then copy every capacity entry
/// minus the node-allocatable reservation, clamped at zero.
///
/// `reservation` is the [`crate::reservation::node_allocatable_reservation`]
/// map (resource name → reserved quantity) for this status sync.
/// Returns whether allocatable changed.
pub fn sync_allocatable_with_capacity(
    status: &mut kubernetes_rs_common::resources::NodeStatus,
    reservation: &HashMap<String, kubernetes_rs_common::quantity::Quantity>,
) -> bool {
    let capacity = status.capacity.clone().unwrap_or_default();
    let allocatable = status.allocatable.get_or_insert_with(HashMap::new);
    let before = allocatable.clone();
    allocatable.retain(|k, _| {
        capacity.contains_key(k) || !kubernetes_rs_common::quota::is_extended_resource_name(k)
    });
    for (k, v) in capacity.iter() {
        let (k, v) = (k.clone(), v.clone());
        let mut value = match kubernetes_rs_common::quantity::Quantity::parse(&v) {
            Ok(q) => q,
            Err(_) => {
                // Unparseable entry: keep it verbatim rather than zero it out
                // (upstream would have rejected it at validation time).
                allocatable.insert(k, v);
                continue;
            }
        };
        if let Some(res) = reservation.get(&k) {
            match value.sub(res) {
                Some(sub) => value = sub,
                // `Quantity.Sub` upstream falls back to arbitrary precision;
                // ours cannot, so say that the reservation was not applied.
                None => error!(
                    resource = %k,
                    capacity = %v,
                    reserved = %res.canonical_string(),
                    "node allocatable reservation overflowed and was not applied"
                ),
            }
        }
        if value.is_negative() {
            value = kubernetes_rs_common::quantity::Quantity::from_value(0, value.format());
        }
        allocatable.insert(k, value.canonical_string());
    }
    // "for every huge page reservation, we need to remove it from allocatable
    // memory" (pkg/kubelet/nodestatus/setters.go:326-337). Runs AFTER the
    // reservation loop, on the already-reduced memory, as upstream does;
    // hugepage capacity entries stay in allocatable as upstream does.
    for (k, v) in capacity.iter() {
        if !k.starts_with("hugepages-") {
            continue;
        }
        let q = |s: &str| {
            kubernetes_rs_common::quantity::Quantity::parse(s).unwrap_or_else(|_| {
                kubernetes_rs_common::quantity::Quantity::from_value(
                    0,
                    kubernetes_rs_common::quantity::Format::DecimalSI,
                )
            })
        };
        let mem = q(allocatable.get("memory").map_or("0", String::as_str));
        let left = mem.sub(&q(v)).unwrap_or(mem);
        let left = if left.is_negative() {
            kubernetes_rs_common::quantity::Quantity::from_value(0, left.format())
        } else {
            left
        };
        allocatable.insert("memory".to_string(), left.canonical_string());
    }
    *allocatable != before
}

/// `evictionMonitoringPeriod` (kubelet.go:194).
const EVICTION_MONITORING_PERIOD: Duration = Duration::from_secs(10);
/// `podCleanupTimeout` and `podCleanupPollFreq` (eviction_manager.go:49-50).
const POD_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);
const POD_CLEANUP_POLL_FREQ: Duration = Duration::from_secs(1);

/// `pkg/kubelet/kuberuntime/kuberuntime_manager.go` `doBackOff` +
/// `client-go/util/flowcontrol.Backoff`.
#[derive(Clone)]
/// `lastStatusReportTime` and `delayAfterNodeStatusChange`
/// (pkg/kubelet/kubelet.go:1370-1375). `last_report == None` is the zero time
/// of a freshly started kubelet.
#[derive(Default)]
pub struct StatusReportState {
    last_report: Option<std::time::Instant>,
    delay_secs: f64,
}

pub struct RestartBackoff {
    /// Number of times the kubelet has actually (re)started the container.
    /// Reported verbatim as `restartCount`.
    restart_count: u32,
    /// Wall-clock instant of the most recent restart.
    last_restart: Instant,
    /// Current backoff delay; the container may not be restarted again until
    /// `last_restart + backoff`. Doubles each restart, capped at the max.
    backoff: Duration,
}

/// Pod `(status.hostIP, status.hostIPs)`; `(None, None)` when the host IPs
/// are unknown.
type HostIpFields = (
    Option<String>,
    Option<Vec<kubernetes_rs_common::resources::pod::HostIP>>,
);

/// `cm.CgroupV1DeprecatedWarning` (cm/container_manager.go:52).
const CGROUP_V1_DEPRECATED_WARNING: &str = "cgroup v1 detected. cgroup v1 support is deprecated and will be removed in a future release. Please migrate to cgroup v2. More information at https://git.k8s.io/enhancements/keps/sig-node/5573-remove-cgroup-v1";
/// `cm.CgroupV2KernelWarning` (cm/container_manager.go:57-58).
const CGROUP_V2_KERNEL_WARNING: &str = "cgroup v2 is being used on a kernel, which doesn't support root `cpu.stat`.Kubelet will continue, but may experience instability or wrong behavior";

/// `podWorkers`' per-pod wake channels, keyed by pod name.
pub type PodWorkerSenders = Arc<Mutex<HashMap<String, mpsc::Sender<()>>>>;

pub struct Kubelet {
    pub node_name: String,
    /// `Kubelet.hostname` (kubelet.go:1137): `nodeutil.GetHostname(
    /// --hostname-override)`, distinct from `nodeName`.
    pub hostname: String,
    pub storage: Arc<StorageBackend>,
    /// `kubeDeps.EventClient`: its own client with its own rate limiter
    /// (`eventRecordQPS`/`eventBurst`, server.go:685-700). Equal to `storage`
    /// unless [`Kubelet::with_event_storage`] was called.
    pub event_storage: Arc<StorageBackend>,
    /// `kubeDeps.HeartbeatClient`: never throttled (QPS -1) and with a request
    /// timeout (server.go:703-735), used for node status and lease updates.
    /// Equal to `storage` unless [`Kubelet::with_heartbeat_storage`] was called.
    pub heartbeat_storage: Arc<StorageBackend>,
    /// `kubelet.podCertificateManager` (`kubelet.go:1242-1245`): fed by
    /// `pod_cache.reconcile` as pods are added to / dropped from the node, and
    /// handed to the volume host. A `NoOpManager` unless the
    /// `PodCertificateRequest` gate is on (`kubelet.go:955-972`).
    pub pod_certificate_manager: Arc<dyn crate::podcertificate::Manager>,
    /// The `IssuingManager` behind `pod_certificate_manager`, whose `run` is
    /// spawned from [`Kubelet::run`] (`kubelet.go:967`).
    pub pod_certificate_issuing: Option<Arc<crate::podcertificate::IssuingManager<StorageBackend>>>,
    /// `kubelet.podManager` as the pod certificate manager reads it.
    pub pod_cache: Arc<crate::podcertificate::wiring::PodCache>,
    /// `kubelet.allocationManager` and the resize half of
    /// `kubelet.statusManager` (kubelet.go:693, :1239), with the pod-change
    /// hooks the sync loop feeds from `pod_cache`'s delta.
    pub resize: crate::allocation::wiring::ResizeLifecycle,
    pub runtime: Arc<CriContainerRuntime>,
    /// `containerRuntimeVersion` reported in NodeStatus, resolved once at startup
    /// from the CRI Version RPC (`<runtime_name>://<runtime_version>`), not a
    /// hardcoded literal. Falls back to `"unknown"` if the handshake fails.
    pub container_runtime_version: String,
    /// The machine-derived capacity/allocatable/identity inputs, computed
    /// once at startup. `status.capacity` is derived from it (and re-derived
    /// by `sync_allocatable_with_capacity` on every sync); failures are
    /// handled inside `NodeCapacityInfo::build` and recorded there.
    /// Upstream: the `machineInfoFunc` cache behind the `MachineInfo` setter
    /// (pkg/kubelet/nodestatus/setters.go:194-276).
    pub node_capacity_info: crate::machine_info::NodeCapacityInfo,
    /// `kl.maxPods` (`KubeletConfiguration.maxPods`, default 110).
    max_pods: i64,
    /// `kl.podsPerCore` (`KubeletConfiguration.podsPerCore`, 0 = no limit).
    pods_per_core: i64,
    /// `node.Status.Allocatable` as the CRI runtime and the volume manager read
    /// it for downward-API defaults; written after every status sync.
    pub node_allocatable: crate::machine_info::SharedAllocatable,
    /// `rebootEvent sync.Once` (nodestatus/setters.go:243-253).
    reboot_event_recorded: std::sync::atomic::AtomicBool,
    /// `lastNodeUnschedulable`: what the last node status sync saw.
    last_node_unschedulable: std::sync::atomic::AtomicBool,
    /// Runtime/network health fed by the CRI `Status` RPC; gates NodeReady.
    /// Upstream: `Kubelet.runtimeState` (pkg/kubelet/runtime.go).
    pub runtime_state: Arc<crate::runtime_state::RuntimeState>,
    /// `updatePodCIDRMux` (kubelet.go:1381).
    update_pod_cidr_mux: tokio::sync::Mutex<()>,
    /// `Kubelet.recorder` for `recordNodeStatusEvent` (kubelet_node_status.go:632).
    pub node_event_recorder: kubernetes_rs_storage::EventRecorder<StorageBackend>,
    /// `kubeDeps.Recorder` shared with the volume manager, the pod certificate
    /// manager and the resize lifecycle (see `with_event_storage`).
    pub event_recorder: Arc<crate::events::SharedEventRecorder<StorageBackend>>,
    pub sync_interval: Duration,
    /// Filesystem path used for `statvfs` when computing nodefs eviction stats.
    /// Also the `--root-dir` the allocation checkpoint lives under.
    pub eviction_root_dir: PathBuf,
    pub eviction_manager: Mutex<EvictionManager>,
    /// The shared `realImageGCManager` (`kubelet.imageManager`), set once the
    /// kubelet starts; the eviction manager's `imageGC`.
    pub image_gc_manager: std::sync::OnceLock<Arc<crate::image_gc::ImageGcManager>>,
    /// Per-pod worker state. K8s uses a goroutine per pod; we track state
    /// per-UID and dispatch in the sync loop.
    /// K8s ref: pkg/kubelet/pod_workers.go
    pub pod_states: Arc<Mutex<HashMap<String, PodWorkerState>>>,
    /// `podWorkers.podsSynced`: set once the first sync pass has listed every
    /// pod, after which a pod the workers do not know is one to tear down.
    pub pods_synced: Arc<std::sync::atomic::AtomicBool>,
    /// `kubelet.volumeManager` (`kubelet.go`): its populator fills the desired
    /// state of the world; the reconciler arrives with #1970, so inline
    /// mounting stays authoritative until then.
    pub volume_manager: Arc<crate::volume_manager::VolumeManager>,
    /// Per-pod sync lock, keyed by `"{namespace}/{name}"` (NOT UID).
    /// Prevents concurrent sync_pod calls for the same pod, and — because two
    /// incarnations of a recreated pod (e.g. a StatefulSet replacement) share
    /// the name but not the UID — also serializes the old incarnation's
    /// teardown against the new incarnation's stale-incarnation sweep and
    /// container creation (issue #1112).
    ///
    /// Upstream note: the Go kubelet has no single same-name barrier for
    /// regular pods — it gets the equivalent from per-UID pod workers
    /// (pkg/kubelet/pod_workers.go, UpdatePod/podWorkerLoop) whose
    /// termination state machine lets the new UID's worker create containers
    /// only after the old UID's worker has finished terminating; an explicit
    /// same-fullname barrier exists only for static pods (allowStaticPodStart,
    /// startedStaticPodsByFullname). Our name-keyed skip-and-retry is a
    /// kubernetes-rs-specific serialization achieving the same effect.
    pub pod_sync_locks: Arc<crate::sync_locks::SyncLocks>,
    /// Per-container CrashLoopBackOff state, keyed by
    /// `"{namespace}/{pod}/{container}"`. Source of truth for restartCount +
    /// restart pacing. See [`RestartBackoff`].
    pub restart_backoff: Mutex<HashMap<String, RestartBackoff>>,
    /// Terminal pods whose `finalize_terminated_pod_storage` reported removal
    /// but left the object in storage, keyed by the `/registry/...` pod key.
    /// Value is `(failed_attempts, last_attempt)` driving the retry backoff in
    /// [`terminal_finalize_backoff`] (#1157). Cleared once the object is gone.
    pub terminal_finalize_failures: Mutex<HashMap<String, (u32, Instant)>>,
    /// Track recently-deleted pod names (from watch events) so orphan cleanup
    /// can skip the grace period for pods that were explicitly deleted from storage.
    pub recently_deleted: Arc<Mutex<HashMap<String, Option<Pod>>>>,
    /// Per-pod worker signal channels. K8s uses one goroutine per pod.
    /// When a watch event arrives for a pod, we signal its channel to
    /// trigger an immediate reconciliation without a full sync_loop.
    pub pod_workers: PodWorkerSenders,
    /// `kl.syncLoopMonitor` (`kubelet.go:1435`): when the main loop last
    /// entered / left an iteration. Backs [`Kubelet::sync_loop_health_check`].
    pub sync_loop_monitor: crate::sync_loop_monitor::SyncLoopMonitor,
    /// Effective `crashLoopBackOff.maxContainerRestartPeriod` (default 5m).
    pub crash_loop_backoff_max: Duration,
    /// `boInitial` from `newCrashLoopBackOff` (10s, or 1s with
    /// `ReduceDefaultCrashLoopBackOffDecay`, clamped to the max).
    pub crash_loop_backoff_initial: Duration,
    /// Port the kubelet API server listens on (the `--port` flag).
    /// Advertised in the node's `status.daemonEndpoints.kubeletEndpoint.Port`
    /// so the api-server proxies log/exec/metrics requests to the right port.
    /// Every node uses the standard 10250 (each kubelet has its own network
    /// namespace, so there is no clash); the value stays configurable rather
    /// than hardcoded so a future shared-host topology can override it without
    /// the advertised port drifting from the bind port (the conformance
    /// framework hardcodes `<node>:10250`, so deviating breaks node-proxy).
    pub metrics_port: u16,
    /// Static pod manifest dir (upstream staticPodPath). None = disabled.
    pub pod_manifest_path: Option<PathBuf>,
    /// Last `PodSandboxChanged` per pod UID, for
    /// `PodReadyToStartContainers`.
    sandbox_changed: Mutex<HashMap<String, bool>>,
    /// `podSyncStatus.gracePeriod` of the pods in `pod_states`.
    pub grace_periods: Arc<crate::lifecycle::PodGracePeriods>,
    /// `KubeletConfiguration.nodeStatusUpdateFrequency`: how often the
    /// heartbeat loop computes and posts NodeStatus. Upstream
    /// `Kubelet.nodeStatusUpdateFrequency` (pkg/kubelet/kubelet.go:624),
    /// consumed by `wait.JitterUntil(kl.syncNodeStatus, ...)` (:1852).
    pub node_status_update_frequency: Duration,
    /// `KubeletConfiguration.kernelMemcgNotification` (default false).
    kernel_memcg_notification: bool,
    /// The eviction manager's `thresholdNotifiers` and
    /// `thresholdsLastUpdated`.
    threshold_notifiers: std::sync::OnceLock<Vec<Arc<MemoryThresholdNotifier>>>,
    thresholds_last_updated: Mutex<Option<std::time::Instant>>,
    /// `KubeletConfiguration.fileCheckFrequency`: how often the static pod
    /// manifest dir is re-read. Upstream passes
    /// `kubeCfg.FileCheckFrequency.Duration` as the `period` of
    /// `config.NewSourceFile` (pkg/kubelet/kubelet.go:384), whose
    /// `sourceFile.run` re-lists on `time.NewTicker(s.period)`
    /// (pkg/kubelet/config/file.go:93-104).
    pub file_check_frequency: Duration,
    /// `KubeletConfiguration.httpCheckFrequency`: period of the manifest-URL
    /// source (`config.NewSourceURL(..., kubeCfg.HTTPCheckFrequency.Duration,
    /// ...)`, pkg/kubelet/kubelet.go:390; `wait.Until` in http.go:60).
    pub http_check_frequency: Duration,
    /// `staticPodURL` source; `None` = not configured (kubelet.go:388).
    pub static_pod_url_source: Option<Arc<crate::static_pod_url::UrlSource>>,
    /// Last SET update of each static pod source (PodConfig keeps one pod set
    /// per source and merges them, pkg/kubelet/config/config.go).
    pub file_static_pods: Mutex<Vec<Pod>>,
    pub http_static_pods: Mutex<Vec<Pod>>,
    /// The URL source has delivered a pod set at least once (part of
    /// `sourcesReady.AllReady()`).
    static_pod_url_delivered: std::sync::atomic::AtomicBool,
    /// The same for the file source.
    static_pod_file_delivered: std::sync::atomic::AtomicBool,
    /// Worker key (full name) -> UID of the pod it last synced.
    worker_uids: Mutex<HashMap<String, String>>,
    /// `KubeletConfiguration.nodeStatusReportFrequency` (default 5m): how
    /// often an UNCHANGED node status is still written. Upstream
    /// `Kubelet.nodeStatusReportFrequency` (pkg/kubelet/kubelet.go:624).
    pub node_status_report_frequency: Duration,
    /// `KubeletConfiguration.nodeLeaseDurationSeconds` (default 40).
    pub node_lease_duration_seconds: i32,
    /// `ImageGCPolicy` built from `imageMinimumGCAge`, `imageMaximumGCAge` and
    /// `imageGC{High,Low}ThresholdPercent` (kubelet.go:509-515). `None` keeps
    /// image GC off (tests / callers that do not configure it).
    pub image_gc_policy: Option<crate::image_gc::ImageGcPolicy>,
    /// `kubecontainer.GCPolicy` of the container GC (`--minimum-container-ttl-duration`,
    /// `--maximum-dead-containers-per-container`, `--maximum-dead-containers`).
    pub container_gc_policy: crate::cri_runtime::runtime::ContainerGcPolicy,
    /// `containerLogMaxSize` / `MaxFiles` / `MaxWorkers` /
    /// `MonitorInterval` (kubelet.go:714-721). `None` keeps container log
    /// rotation off (tests / callers that do not configure it).
    pub container_log_config: Option<crate::container_log_manager::ContainerLogConfig>,
    /// `--system-reserved` / `--kube-reserved` (`NodeConfig.SystemReserved`,
    /// `NodeConfig.KubeReserved`), subtracted from allocatable by
    /// [`crate::reservation::node_allocatable_reservation`]. `None` reserves nothing.
    pub system_reserved: Option<HashMap<String, String>>,
    pub kube_reserved: Option<HashMap<String, String>>,
    /// `kl.containerLogManager`, built and started by [`Kubelet::run`].
    pub container_log_manager:
        std::sync::OnceLock<Arc<dyn crate::container_log_manager::ContainerLogManager>>,
    /// `KubeletConfiguration.volumeStatsAggPeriod` (v1beta1 default 1m): the
    /// period of the volume stats aggregation (`kubelet.go:705`).
    pub volume_stats_agg_period: Duration,
    /// `kubelet.resourceAnalyzer` (`kubelet.go:705`), created and started by
    /// [`Kubelet::run`] (`kubelet.go:1724`); read by the stats summary.
    pub resource_analyzer: std::sync::OnceLock<Arc<crate::server_stats::FsResourceAnalyzer>>,
    /// `nodeStatusMaxImages` (v1beta1 default 50, -1 = no cap).
    pub node_status_max_images: i32,
    /// `KubeletConfiguration.localStorageCapacityIsolation`.
    local_storage_capacity_isolation: bool,
    /// `lastStatusReportTime` + `delayAfterNodeStatusChange`
    /// (pkg/kubelet/kubelet.go:1374, :1370).
    pub status_report_state: Mutex<StatusReportState>,
    /// Current file-sourced static pods, keyed by (suffixed) pod name.
    /// Workers consult this before storage so static pods survive
    /// mirror-pod deletion.
    pub static_pods: Arc<Mutex<HashMap<String, Pod>>>,
    /// Sysctl admission allowlist (safe set + `--allowed-unsafe-sysctls`).
    /// A pod declaring a forbidden sysctl is rejected with reason
    /// `SysctlForbidden`. Upstream `pkg/kubelet/sysctl`.
    pub sysctl_allowlist: crate::sysctl::Allowlist,
    /// Whether the host can enforce AppArmor, read once at start
    /// (`apparmor.NewValidator`).
    pub apparmor_host: Result<(), String>,
    /// `nodeDeclaredFeatures`, discovered once at start behind the
    /// `NodeDeclaredFeatures` gate (kubelet.go:1022-1035).
    declared_features: Option<Vec<String>>,
    /// UIDs of the pods this process has admitted. Upstream runs the admit
    /// handlers when a pod is added (`HandlePodAdditions`), never on a later
    /// sync, so node pressure must not reject a pod that is already in.
    admitted_pods: std::sync::Mutex<std::collections::HashSet<String>>,
    /// UIDs `rejectPod` turned down: a rejected pod is not admitted again.
    rejected_pods: std::sync::Mutex<std::collections::HashSet<String>>,
    /// One admission at a time (`HandlePodAdditions`).
    admission_lock: tokio::sync::Mutex<()>,
    admission_metrics: crate::admission_metrics::AdmissionMetrics,
    /// `Kubelet.nodeIPs` (kubelet.go:1450): the parsed `--node-ip`, threaded
    /// from `RunKubelet` -> `createAndInitKubelet` -> `NewMainKubelet`
    /// (server.go:1216-1240, kubelet.go:428, 637).
    pub node_ips: Vec<std::net::IpAddr>,
    /// `Kubelet.externalCloudProvider` (kubelet.go:1327, 619):
    /// `cloudprovider.IsExternal(--cloud-provider)`.
    pub external_cloud_provider: bool,
    /// `Kubelet.nodeLabels` (options.go:110, kubelet_node_status.go:350-357):
    /// `--node-labels`; applied at registration, overwriting defaults.
    pub node_labels: HashMap<String, String>,
    /// `Kubelet.registerWithTaints` (types.go:883, kubelet_node_status.go:323-329):
    /// taints added to the node object on initial registration.
    pub register_with_taints: Vec<kubernetes_rs_common::resources::Taint>,
    /// `Kubelet.registerNode`: whether this kubelet creates its Node object.
    register_node: bool,
    /// `kl.providerID`: `spec.providerID` of the node at registration.
    provider_id: Option<String>,
    /// `Kubelet.nodeIPValidator` (kubelet_node_status.go:706-740); a field so
    /// tests can override it as kubelet_node_status_test.go does.
    pub node_ip_validator: Arc<dyn Fn(std::net::IpAddr) -> Result<(), String> + Send + Sync>,
    /// `status.addresses` of this node as last set by the `NodeAddress`
    /// setter: the stand-in for `kl.nodeLister.Get(kl.nodeName)`
    /// (kubelet_getters.go:289-294). `None` until the first status sync, when
    /// `getNodeAnyWay` falls back to `initialNode`.
    pub observed_addresses: Mutex<Option<Vec<NodeAddress>>>,
    /// `getHostIPsAnyWay()` published for the CRI runtime's downward-API env
    /// resolution; empty = host IP unknown.
    pub host_ips: Arc<Mutex<Vec<String>>>,
    /// Graceful node shutdown manager.
    ///
    /// Starts in `Kubelet::run` (before node registration, mirroring upstream's
    /// `initializeRuntimeDependentModules`) with the real
    /// `nodeshutdown::linux::new_manager`; until then it is the stub, whose
    /// `admit` admits everything and `shutdown_status` is a no-op — matching
    /// upstream's `managerStub` when the `GracefulNodeShutdown` gate is off or
    /// the configuration is empty (nodeshutdown_manager.go:66-80, :88-94).
    /// Public so tests can inject a fake.
    pub shutdown_manager: std::sync::Mutex<Arc<dyn crate::nodeshutdown::Manager>>,
    /// `KubeletConfiguration.shutdownGracePeriod` (`metav1.Duration`), verbatim.
    pub shutdown_grace_period_requested: Option<Duration>,
    /// `KubeletConfiguration.shutdownGracePeriodCriticalPods` (`metav1.Duration`).
    pub shutdown_grace_period_critical_pods: Option<Duration>,
    /// `KubeletConfiguration.shutdownGracePeriodByPodPriority`
    /// (`[]ShutdownGracePeriodByPodPriority`).
    pub shutdown_grace_period_by_pod_priority:
        Option<Vec<crate::config::ShutdownGracePeriodByPodPriority>>,
}

// Kubelet needs Send+Sync for Arc<Kubelet> in spawned tasks
// All fields are Send+Sync: Arc<StorageBackend>, Arc<CriContainerRuntime>, Mutex<EvictionManager>

/// Return true iff `a.status` and `b.status` are semantically equal.
///
/// Compares via canonical JSON to ignore field ordering and `None` vs
/// `Some(default)` differences. Used to gate terminal-pod status writes
/// in `sync_pod` so a Succeeded pod whose status hasn't actually changed
/// doesn't get republished every reconcile cycle. Without this gate, the
/// terminal-pod paths re-derive status from the runtime on every sync,
/// write it back blindly, and emit a MODIFIED watch event — every cycle.
/// Whether a pod's readiness should be gated on a readiness probe — i.e. the
/// pod must start NOT-ready and only flip Ready once a probe succeeds. This
/// covers regular containers AND restartable init containers (sidecars): a
/// sidecar's readiness probe gates pod readiness just like a regular
/// container's (upstream pkg/kubelet/status/generate.go). Missing this for
/// sidecars marks the pod Ready immediately, before the probe's
/// initialDelaySeconds (NodeConformance "readiness before initial delay", #1069).
pub fn spec_has_readiness_probe(spec: &kubernetes_rs_common::resources::pod::PodSpec) -> bool {
    if spec.containers.iter().any(|c| c.readiness_probe.is_some()) {
        return true;
    }
    spec.init_containers
        .as_ref()
        .map(|ics| {
            ics.iter().any(|c| {
                c.restart_policy.as_deref() == Some("Always") && c.readiness_probe.is_some()
            })
        })
        .unwrap_or(false)
}

/// Re-read the pod from storage for the per-cycle readiness block so that
/// restart_count/last_state and gate conditions patched via /status mid-cycle
/// are seen (the cycle-start `pod` is stale). Falls back to `fallback` on a
/// storage error. Extracted from the sync loop for #2387.
pub async fn load_readiness_pod<S: Storage>(
    storage: &S,
    namespace: &str,
    pod_name: &str,
    fallback: &Pod,
) -> Pod {
    let key = build_key("pods", Some(namespace), pod_name);
    storage
        .get::<Pod>(&key)
        .await
        .unwrap_or_else(|_| fallback.clone())
}

/// Returns `(containers_ready, ready)` for the per-cycle readiness block.
/// Restartable init containers (sidecars) count toward ContainersReady
/// (upstream pkg/kubelet/status/generate.go); plain init containers do not.
/// Readiness gates are ANDed into Ready only, evaluated on `readiness_pod`
/// (`GeneratePodReadyCondition`). Extracted from the sync loop for #2387.
pub fn evaluate_pod_readiness(
    readiness_pod: &Pod,
    container_statuses: &[ContainerStatus],
    init_container_statuses: Option<&[ContainerStatus]>,
) -> (bool, bool) {
    let init_sidecars_ready = match init_container_statuses {
        Some(init) => {
            let ics = readiness_pod
                .spec
                .as_ref()
                .and_then(|sp| sp.init_containers.as_ref());
            init.iter().all(|s| {
                let is_sidecar = ics
                    .and_then(|list| list.iter().find(|ic| ic.name == s.name))
                    .and_then(|ic| ic.restart_policy.as_deref())
                    == Some("Always");
                !is_sidecar || s.ready
            })
        }
        None => true,
    };
    let containers_ready = container_statuses.iter().all(|s| s.ready) && init_sidecars_ready;
    let ready = containers_ready && readiness_gates_satisfied(readiness_pod);
    (containers_ready, ready)
}

/// True when every condition named in `spec.readinessGates` is present in
/// `status.conditions` with status `"True"`. A pod with no readinessGates is
/// trivially satisfied. Mirrors upstream `GeneratePodReadyCondition`: the Ready
/// condition ANDs the gates on top of container readiness, so an unsatisfied
/// gate must hold `Ready=False` even when all containers are ready.
pub fn readiness_gates_satisfied(pod: &Pod) -> bool {
    pod.spec
        .as_ref()
        .and_then(|s| s.readiness_gates.as_ref())
        .map(|gates| {
            gates.iter().all(|gate| {
                pod.status
                    .as_ref()
                    .and_then(|st| st.conditions.as_ref())
                    .map(|conds| {
                        conds
                            .iter()
                            .any(|c| c.condition_type == gate.condition_type && c.status == "True")
                    })
                    .unwrap_or(false)
            })
        })
        .unwrap_or(true)
}

pub fn pod_status_equal(a: &Pod, b: &Pod) -> bool {
    serde_json::to_value(&a.status).ok() == serde_json::to_value(&b.status).ok()
}

/// Whether a terminating pod's grace period has run out. Since the api-server
/// follows `rest.BeforeDelete`, `deletionTimestamp` is the *deadline*
/// (`now + gracePeriod`), so the grace has elapsed once `now >= deletionTimestamp`.
/// Upstream: staging/src/k8s.io/apiserver/pkg/registry/rest/delete.go:163
/// (`requestedDeletionTimestamp := metav1.NewTime(metav1Now().Add(time.Second *
/// time.Duration(*options.GracePeriodSeconds)))`). The kill grace itself is
/// `pod.DeletionGracePeriodSeconds` (kuberuntime_container.go:1411).
pub fn terminating_grace_elapsed(
    deletion_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    now: chrono::DateTime<chrono::Utc>,
) -> bool {
    deletion_timestamp.map(|dt| now >= dt).unwrap_or(true)
}

/// What a terminal pod-status write publishes
/// ([`Kubelet::publish_terminal_status`]).
pub struct TerminalStatus {
    pub phase: Phase,
    pub message: Option<String>,
    /// Observed container statuses to publish as they are.
    pub container_statuses: Option<Vec<ContainerStatus>>,
    /// Re-read init container statuses from the runtime.
    pub refresh_init_containers: bool,
    /// Re-read container statuses from the runtime after the generated status
    /// is applied.
    pub refresh_containers: bool,
    /// Replaces the kubelet-owned conditions; `None` keeps the prior ones.
    pub kubelet_conditions: Option<Vec<PodCondition>>,
}

/// `base` / `max` / `factor` of `syncLoop`'s runtime-error back-off
/// (pkg/kubelet/kubelet.go:2515-2519).
pub const SYNC_LOOP_RUNTIME_ERROR_BACKOFF_BASE: Duration = Duration::from_millis(100);
pub const SYNC_LOOP_RUNTIME_ERROR_BACKOFF_MAX: Duration = Duration::from_secs(5);
pub const SYNC_LOOP_RUNTIME_ERROR_BACKOFF_FACTOR: u32 = 2;

impl Default for TerminalStatus {
    fn default() -> Self {
        Self {
            phase: Phase::Succeeded,
            message: None,
            container_statuses: None,
            refresh_init_containers: false,
            refresh_containers: false,
            kubelet_conditions: None,
        }
    }
}

/// The stored pod at `key`, only if it is the incarnation with `uid`.
///
/// The kubelet's pod workers are keyed by UID but the store is keyed by
/// namespace/name, so a worker finishing an OLD pod can find a NEW pod of the
/// same name at its key (the pattern of e2e `Get2NodesThatCanRunPod`: delete
/// `without-label` with grace 0, immediately create it again elsewhere).
/// Writing the old pod's terminal status onto that object made the new pod
/// `Succeeded` (#3816). Upstream: `statusManager.syncPod`
/// (pkg/kubelet/status/status_manager.go:1051-1060): "Pod was deleted and then
/// recreated, skipping status update".
pub async fn stored_pod_of<S: Storage + ?Sized>(storage: &S, key: &str, uid: &str) -> Option<Pod> {
    let p = storage.get::<Pod>(key).await.ok()?;
    if p.metadata.uid == uid {
        Some(p)
    } else {
        info!(
            "Pod {key} was deleted and then recreated (uid {uid} -> {}), skipping status update",
            p.metadata.uid
        );
        None
    }
}

/// Whether a pod with a different UID now holds `key`.
pub async fn pod_recreated<S: Storage + ?Sized>(storage: &S, key: &str, uid: &str) -> bool {
    storage
        .get::<Pod>(key)
        .await
        .is_ok_and(|p| p.metadata.uid != uid)
}

/// Decide whether a pod that has reached `TerminatedPod` should be removed
/// from storage, and remove it if so. Returns `Ok(true)` when the object was
/// deleted, `Ok(false)` when it was intentionally retained.
///
/// An explicitly-deleted pod (`deletionTimestamp` set) with no finalizers
/// MUST be removed: kubernetes-rs has no finalizer-driven tombstone GC, so the
/// kubelet deletes directly. Leaving it makes the next reconcile default back
/// to `SyncPod`, which re-detects `deletionTimestamp => needs_terminating` and
/// re-enters `TerminatingPod` indefinitely (a `pelagos stop` storm).
///
/// A naturally-terminated pod (no `deletionTimestamp`) is retained so
/// `kubectl get pod` keeps showing its terminal status. A pod with an
/// unresolved finalizer is retained so the finalizer owner can still observe
/// it. Extracted from `sync_pod` so the decision can be unit-tested against a
/// real `Storage` backend rather than a predicate recomputed in the test.
pub async fn finalize_terminated_pod_storage<S: Storage + ?Sized>(
    storage: &S,
    key: &str,
    has_deletion_timestamp: bool,
    has_finalizers: bool,
) -> Result<bool> {
    if has_deletion_timestamp && !has_finalizers {
        storage.delete(key).await?;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Graft the kubelet-owned fields of `desired` onto an existing Node object.
///
/// Only the labels the kubelet owns are refreshed; `spec` is left alone unless
/// the existing object has none. The kubelet does not own `spec`:
///
/// * `spec.podCIDR` / `podCIDRs` belong to kube-controller-manager's node-ipam.
///   Overwriting them with the kubelet's empty spec makes a strict api-server
///   reject the whole update (`node updates may not change podCIDR except from
///   "" to valid`), so the kubelet can never re-register after a restart.
/// * `spec.taints` and `spec.unschedulable` belong to the taint controllers and
///   to `kubectl taint` / `kubectl cordon`.
///
/// Upstream ref: pkg/kubelet/kubelet_node_status.go:110-130
/// (`tryRegisterWithAPIServer`) re-gets the node and reconciles only the CMAD
/// annotation, the default labels and extended resources — never the spec.
/// The status half of `tryRegisterWithAPIServer` for a Node that already
/// exists (kubelet_node_status.go:121-137): the existing status is kept, and
/// only `reconcileExtendedResource` -> `updateDefaultResources` (:229-244:
/// a nil capacity/allocatable takes the initial one) and
/// `reconcileHugePageResource` (:143-181: add or update the supported huge
/// page sizes, drop the unsupported ones) apply. Everything else, including
/// `nodeInfo` and its `bootID`, is left for the regular status sync, whose
/// `MachineInfo` setter compares against the previous value to detect a
/// reboot (setters.go:243-253). Zeroing extended resources needs the device
/// manager (`ShouldResetExtendedResourceCapacity`), which this kubelet lacks.
/// Returns whether `existing.status` changed.
pub fn reconcile_existing_node_status(existing: &mut Node, initial: &Node) -> bool {
    let canon = |v: &str| {
        kubernetes_rs_common::quantity::Quantity::parse(v)
            .map(|q| q.canonical_string())
            .unwrap_or_else(|_| v.to_string())
    };
    let initial_status = initial.status.clone().unwrap_or_default();
    let status = existing.status.get_or_insert_with(Default::default);
    let mut requires_update = false;
    if status.capacity.is_none() {
        if let Some(c) = &initial_status.capacity {
            status.capacity = Some(c.clone());
            requires_update = true;
        } else {
            status.capacity = Some(HashMap::new());
        }
    }
    if status.allocatable.is_none() {
        if let Some(a) = &initial_status.allocatable {
            status.allocatable = Some(a.clone());
            requires_update = true;
        } else {
            status.allocatable = Some(HashMap::new());
        }
    }
    let initial_capacity = initial_status.capacity.unwrap_or_default();
    let initial_allocatable = initial_status.allocatable.unwrap_or_default();
    let capacity = status.capacity.get_or_insert_with(HashMap::new);
    let allocatable = status.allocatable.get_or_insert_with(HashMap::new);
    for (name, init_cap) in initial_capacity
        .iter()
        .filter(|(k, _)| k.starts_with("hugepages-"))
    {
        let init_alloc = initial_allocatable.get(name).cloned().unwrap_or_default();
        if capacity.get(name).map(|c| canon(c)) != Some(canon(init_cap)) {
            capacity.insert(name.clone(), init_cap.clone());
            requires_update = true;
        }
        if allocatable.get(name).map(|a| canon(a)) != Some(canon(&init_alloc)) {
            allocatable.insert(name.clone(), init_alloc);
            requires_update = true;
        }
    }
    let unsupported: Vec<String> = capacity
        .keys()
        .filter(|k| k.starts_with("hugepages-") && !initial_capacity.contains_key(*k))
        .cloned()
        .collect();
    for k in unsupported {
        capacity.remove(&k);
        allocatable.remove(&k);
        requires_update = true;
    }
    requires_update
}

/// `reconcileExistingNode`'s label half: `updateDefaultLabels`
/// (`pkg/kubelet/kubelet_node_status.go:236-270`) touches only the kubelet's
/// default labels. Every other label belongs to someone else (CSI topology
/// labels from `nodeinfomanager.updateTopologyLabels`, node-role, `kubectl
/// label`, cloud-controller zone labels) and must survive a kubelet restart.
pub fn reconcile_existing_node(existing: &mut Node, desired: &Node) {
    update_default_labels(
        &desired.metadata.labels.clone().unwrap_or_default(),
        &mut existing.metadata.labels,
    );
    if existing.spec.is_none() {
        existing.spec = desired.spec.clone();
    }
}

/// The kubelet's service-account token signer for the storage-direct backends
/// (all-in-one), where no api-server TokenRequest round trip is available and
/// the kubelet falls back to signing in-process.
///
/// Upstream's kubelet never signs: `token.Manager.GetServiceAccountToken`
/// (`pkg/kubelet/token/token_manager.go`) calls `CreateToken`, and the
/// api-server signs with `--service-account-signing-key-file` under
/// `--service-account-issuer` / `--api-audiences`
/// (`pkg/kubeapiserver/options/authentication.go` `ToAuthenticationConfig`).
/// Until the storage-direct kubelet can reach the TokenRequest handler, the
/// closest faithful behaviour is to sign with the SAME key, issuer and
/// audiences the co-located api-server was configured with, so tokens the
/// kubelet mounts are accepted by it. `JWT_SECRET` matches the api-server's
/// own default when no signing key file is given.
pub fn service_account_token_manager(
    opts: &kubernetes_rs_common::auth::ServiceAccountOptions,
) -> Result<kubernetes_rs_common::auth::TokenManager> {
    let jwt_secret = std::env::var("JWT_SECRET")
        .unwrap_or_else(|_| "kubernetes-rs-secret-change-in-production".to_string());
    Ok(
        kubernetes_rs_common::auth::TokenManager::new_auto(jwt_secret.as_bytes())
            .with_service_account_options(opts)?,
    )
}

/// Fresh observations from a per-sync Running-branch readiness
/// re-evaluation, the input to [`Kubelet::running_branch_api_status`].
///
/// `now` is the wall clock used for `startTime` carry-over — the caller
/// passes `chrono::Utc::now()`, matching the runtime path.
pub struct RunningBranchInput {
    pub container_statuses: Vec<ContainerStatus>,
    pub init_container_statuses: Option<Vec<ContainerStatus>>,
    pub ephemeral_container_statuses: Option<Vec<ContainerStatus>>,
    pub containers_ready: bool,
    pub all_ready: bool,
    pub pod_ip: Option<String>,
    pub pod_ips: Option<Vec<PodIP>>,
    /// `determinePodResizeStatus` (kubelet_pods.go:1875): the resize
    /// conditions the allocation lifecycle currently holds for the pod.
    pub resize_conditions: Vec<PodCondition>,
    pub now: chrono::DateTime<chrono::Utc>,
}

/// What [`Kubelet::shutdown_callbacks`] hands the shutdown manager.
pub struct ShutdownCallbacks {
    pub get_pods_func: crate::nodeshutdown::ActivePodsFunc,
    pub kill_pod_func: crate::nodeshutdown::KillPodFunc,
    pub volume_manager: Arc<dyn crate::nodeshutdown::VolumeManager>,
}

/// A sync `EventRecorder` shim over the storage-backed recorder. Events are
/// recorded fire-and-forget (the recorder API is async).
struct StorageEventRecorder {
    recorder: kubernetes_rs_storage::EventRecorder<StorageBackend>,
    node_name: String,
    handle: Handle,
}

impl crate::nodeshutdown::EventRecorder for StorageEventRecorder {
    fn event(&self, object: &ObjectReference, event_type: &str, reason: &str, message: &str) {
        let recorder = self.recorder.clone();
        let node_name = self.node_name.clone();
        let object = object.clone();
        let reason = reason.to_string();
        let message = message.to_string();
        let event_type_name = event_type.to_string();
        self.handle.spawn(async move {
            let etype = match event_type_name.as_str() {
                "Warning" | "WarningEvent" => kubernetes_rs_common::resources::EventType::Warning,
                "Normal" | "NormalEvent" => kubernetes_rs_common::resources::EventType::Normal,
                _ => kubernetes_rs_common::resources::EventType::Normal,
            };
            let _ = crate::volume_plugins::util::node_expander::record_event(
                &recorder,
                &object,
                Some(node_name.as_str()),
                etype,
                &reason,
                &message,
            )
            .await;
        });
    }
}

impl Kubelet {
    /// Construct a Kubelet with upstream-default eviction config and
    /// `root_dir = /var/lib/kubelet`. Kept for library back-compat; the
    /// binary uses [`Kubelet::new_with_eviction`] to honor CLI flags.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        node_name: String,
        storage: Arc<StorageBackend>,
        sync_interval_secs: u64,
        volume_dir: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
    ) -> Result<Self> {
        Self::new_with_eviction(
            node_name,
            storage,
            sync_interval_secs,
            volume_dir,
            cluster_dns,
            cluster_domain,
            network,
            kubernetes_service_host,
            Self::scratch_root_dir(),
            EvictionManager::new(),
            10250,
            Vec::new(),
            Vec::new(),
            false,
            service_account_token_manager(&Default::default())?,
        )
        .await
    }

    /// A fresh, process-unique `--root-dir` for [`Kubelet::new`]. That
    /// constructor has no root-dir argument and is not used by the kubelet
    /// binary (which goes through [`Kubelet::new_with_eviction`] with the real
    /// `--root-dir`); the allocation manager checkpoints under the root, which
    /// must be writable, so it cannot default to `/var/lib/kubelet` here.
    fn scratch_root_dir() -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "kubernetes-rs-kubelet-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ))
    }

    /// Construct a Kubelet with an explicit eviction-root path (for statvfs)
    /// and a pre-configured `EvictionManager`. Used by the kubelet binary's
    /// main to honor `--root-dir`, `--eviction-hard`, etc.
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_eviction(
        node_name: String,
        storage: Arc<StorageBackend>,
        sync_interval_secs: u64,
        volume_dir: String,
        cluster_dns: String,
        cluster_domain: String,
        network: String,
        kubernetes_service_host: String,
        eviction_root_dir: PathBuf,
        eviction_manager: EvictionManager,
        metrics_port: u16,
        allowed_unsafe_sysctls: Vec<String>,
        node_ips: Vec<std::net::IpAddr>,
        external_cloud_provider: bool,
        token_manager: kubernetes_rs_common::auth::TokenManager,
    ) -> Result<Self> {
        let node_ip_validator: Arc<dyn Fn(std::net::IpAddr) -> Result<(), String> + Send + Sync> =
            Arc::new(crate::node_ip::validate_node_ip_on_host);
        let host_ips: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        // CRI runtime backend (containerd + crun). The endpoint and runtime
        // handler come from the standard kubelet env vars; pod networking is
        // owned entirely by containerd's CNI plugin (CNI is the only
        // pod-networking path). `allowed_unsafe_sysctls` IS wired: it builds
        // the sysctl admission allowlist below. Cluster DNS is applied via the
        // runtime.
        let _ = &network;
        let socket = kubernetes_rs_cri::stream::runtime_endpoint();
        let log_root = format!("{volume_dir}/pod-logs");

        // Machine-derived inputs, read once at startup (the `machineInfoFunc`
        // cache, `GetCachedMachineInfo`). The MachineInfo/VersionInfo/GoRuntime
        // setters apply them to the Node on every status sync. `max_pods` is the
        // `--max-pods` default and `pods_per_core` is `0` — the kubelet has no
        // config fields for either today (v1beta1/defaults.go:194-195).
        let node_capacity_info = crate::machine_info::NodeCapacityInfo::build(
            std::path::Path::new("/"),
            crate::machine_info::MAX_PODS_DEFAULT,
            0,
        );
        // The allocatable the CRI runtime and the volume manager default
        // downward-API limits from; refreshed on every node-status sync.
        let node_allocatable =
            crate::machine_info::shared_allocatable(node_capacity_info.allocatable.clone());

        // VolumeManager shares the kubelet's storage + the api-server JWT secret
        // (for projected service-account tokens), mirroring the bollard runtime.
        // Pod certificate manager (`kubelet.go:955-972`), built before the
        // volume host so the projected `podCertificate` source can reach it.
        let pod_cache = crate::podcertificate::wiring::PodCache::new();
        // `kubeDeps.Recorder` (`makeEventRecorder`, `server.go:565-581`): one
        // recorder every component below records through. It starts over the
        // API backend and `with_event_storage` points it at the event client.
        let event_recorder = crate::events::SharedEventRecorder::new(
            kubernetes_rs_storage::EventRecorder::new(storage.clone()),
        );
        let (pod_certificate_manager, pod_certificate_issuing) =
            crate::podcertificate::wiring::new_pod_certificate_manager(
                storage.clone(),
                pod_cache.clone(),
                event_recorder.clone(),
                &node_name,
            );
        let volumes =
            crate::volumes::VolumeManager::new_with_pod_certificate_manager_and_allocatable(
                volume_dir.clone(),
                Some(storage.clone()),
                token_manager,
                Some(pod_certificate_manager.clone()),
                node_allocatable.clone(),
            )
            .with_node_name(&node_name)
            .with_event_recorder(event_recorder.clone());
        let pod_states: Arc<Mutex<HashMap<String, PodWorkerState>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let pods_synced = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let volume_manager = Arc::new(crate::volume_manager::VolumeManager::new(
            storage.clone(),
            pod_cache.clone(),
            Arc::new(KubeletPodStateProvider {
                pod_states: pod_states.clone(),
                pods_synced: pods_synced.clone(),
                pod_manager: pod_cache.clone(),
            }),
            Arc::new(volumes.clone()),
            volumes.plugin_mgr.clone(),
        ));
        // From here `create_pod_volumes` is `WaitForAttachAndMount`: the
        // reconciler mounts, the runtime waits for it.
        volumes.set_volume_manager(&volume_manager);

        // The kubernetes Service host:port injected into pods as
        // KUBERNETES_SERVICE_* so in-cluster clients reach the api-server.
        let service_host = if kubernetes_service_host.is_empty() {
            "10.96.0.1".to_string()
        } else {
            kubernetes_service_host
        };
        let runtime_state = Arc::new(crate::runtime_state::RuntimeState::new(
            crate::runtime_state::MAX_WAIT_FOR_CONTAINER_RUNTIME,
        ));
        // `userns.MakeUserNsManager(klet, kubeCfg.UserNamespaces.IDsPerPod)`
        // (`kubelet.go:1108-1116`). The kubelet config carries no
        // `userNamespaces.idsPerPod` yet, so the default applies.
        let userns_manager = crate::userns::UsernsManager::make(
            Arc::new(crate::userns::KubeletUsernsHost {
                root_dir: volume_dir.clone(),
                runtime_state: runtime_state.clone(),
                max_pods: crate::machine_info::MAX_PODS_DEFAULT as usize,
            }),
            None,
            crate::userns::user_namespaces_support_enabled(),
        )
        .map_err(|e| anyhow::anyhow!("create user namespace manager: {e}"))?
        .map(Arc::new);
        // Shared with the runtime so it can translate a mirror pod's UID to the
        // static pod's (`podManager.TranslatePodUID`).
        let static_pods: Arc<Mutex<HashMap<String, Pod>>> = Arc::new(Mutex::new(HashMap::new()));
        let runtime = CriContainerRuntime::connect(&socket, log_root)
            .await
            .map_err(|e| anyhow::anyhow!("connecting to CRI runtime at {socket}: {e}"))?
            .with_memory_oom_group(crate::config::memory_oom_group(
                None,
                crate::swap_util::is_cgroup2_unified_mode(),
            ))
            .with_static_pods(static_pods.clone())
            .with_volumes(volumes)
            .with_userns_manager(userns_manager)
            .with_event_recorder(storage.clone())
            .with_service_host(service_host, "443")
            .with_cluster_dns(&cluster_dns, &cluster_domain)
            .with_node_name(&node_name)
            // Configurer.nodeIPs (dns.go): the kubelet's node InternalIP.
            // `dns.NewConfigurer(..., nodeIPs, ...)` (kubelet.go:1017): the
            // `--node-ip` flag value, not the computed addresses.
            .with_node_ips(node_ips.iter().map(|ip| ip.to_string()).collect())
            .with_host_ips(host_ips.clone())
            .with_shared_node_allocatable(node_allocatable.clone())
            // `kubeGenericRuntimeManager.{machineInfo,getSwapControllerAvailable,
            // memorySwapBehavior}`; the behavior defaults to NoSwap until
            // `with_memory_swap_behavior` applies `memorySwap.swapBehavior`.
            .with_swap_environment(crate::swap_util::SwapEnvironment {
                behavior: crate::swap_util::SwapBehavior::NoSwap,
                swap_controller_available: crate::swap_util::swap_controller_available(),
                cgroup2_unified: crate::swap_util::is_cgroup2_unified_mode(),
                memory_capacity: node_capacity_info
                    .machine_info
                    .as_ref()
                    .map_or(0, |m| m.memory_capacity),
                swap_capacity: node_capacity_info
                    .machine_info
                    .as_ref()
                    .map_or(0, |m| m.swap_capacity),
            });

        // Resolve the runtime identity once via the CRI Version RPC so
        // NodeStatus reports the runtime actually behind CONTAINER_RUNTIME_ENDPOINT
        // (e.g. containerd-rs://0.1.2) instead of a hardcoded literal.
        let container_runtime_version = match runtime.runtime_version_string().await {
            Ok(s) => {
                info!("CRI runtime: {s} (endpoint {socket})");
                s
            }
            Err(e) => {
                warn!(
                    "CRI Version RPC failed at {socket} ({e}); reporting containerRuntimeVersion as 'unknown'"
                );
                "unknown".to_string()
            }
        };

        // Log the resolved statvfs path once so operators can see which
        // mount we're measuring for eviction. Upstream cadvisor logs this
        // in `fs.go::GetFsInfoForPath`.
        crate::eviction::log_statvfs_path(&eviction_root_dir);

        let node_event_recorder = kubernetes_rs_storage::EventRecorder::new(storage.clone());
        let pod_workers: PodWorkerSenders = Arc::new(Mutex::new(HashMap::new()));
        let resize = crate::allocation::wiring::build_resize_lifecycle(
            crate::allocation::wiring::ResizeWiring {
                root_dir: eviction_root_dir.clone(),
                node_allocatable: node_allocatable.read().unwrap().clone(),
                pod_cache: pod_cache.clone(),
                storage: storage.clone(),
                event_recorder: Some(event_recorder.clone()),
                pod_workers: pod_workers.clone(),
                pods_synced: pods_synced.clone(),
            },
        )
        .map_err(|e| anyhow::anyhow!("initializing the allocation manager: {e}"))?;
        let grace_periods = runtime.grace_periods.clone();
        let kubelet = Self {
            hostname: node_name.clone(),
            node_name,
            event_storage: storage.clone(),
            heartbeat_storage: storage.clone(),
            storage,
            pod_certificate_manager,
            pod_certificate_issuing,
            pod_cache,
            resize,
            runtime: Arc::new(runtime),
            container_runtime_version,
            node_capacity_info,
            max_pods: crate::machine_info::MAX_PODS_DEFAULT,
            pods_per_core: 0,
            node_allocatable,
            reboot_event_recorded: std::sync::atomic::AtomicBool::new(false),
            last_node_unschedulable: std::sync::atomic::AtomicBool::new(false),
            update_pod_cidr_mux: tokio::sync::Mutex::new(()),
            runtime_state,
            node_event_recorder,
            event_recorder,
            sync_interval: Duration::from_secs(sync_interval_secs),
            eviction_root_dir,
            eviction_manager: Mutex::new(eviction_manager),
            image_gc_manager: std::sync::OnceLock::new(),
            pod_states,
            pods_synced,
            volume_manager,
            terminal_finalize_failures: Mutex::new(HashMap::new()),
            pod_sync_locks: Arc::new(crate::sync_locks::SyncLocks::new()),
            restart_backoff: Mutex::new(HashMap::new()),
            recently_deleted: Arc::new(Mutex::new(HashMap::new())),
            pod_workers,
            sync_loop_monitor: Default::default(),
            crash_loop_backoff_max: new_crash_loop_backoff(
                crate::config::KubeletConfiguration::default_max_container_restart_period(None),
            )
            .0,
            crash_loop_backoff_initial: new_crash_loop_backoff(
                crate::config::KubeletConfiguration::default_max_container_restart_period(None),
            )
            .1,
            metrics_port,
            pod_manifest_path: None,
            sandbox_changed: Default::default(),
            grace_periods,
            node_status_update_frequency: Duration::from_secs(10),
            kernel_memcg_notification: false,
            threshold_notifiers: Default::default(),
            thresholds_last_updated: Default::default(),
            file_check_frequency: Duration::from_secs(20),
            http_check_frequency: Duration::from_secs(20),
            static_pod_url_source: None,
            file_static_pods: Mutex::new(Vec::new()),
            http_static_pods: Mutex::new(Vec::new()),
            static_pod_url_delivered: Default::default(),
            static_pod_file_delivered: Default::default(),
            worker_uids: Default::default(),
            node_status_report_frequency: Duration::from_secs(300),
            node_lease_duration_seconds: 40,
            image_gc_policy: None,
            container_gc_policy: Default::default(),
            container_log_config: None,
            system_reserved: None,
            kube_reserved: None,
            container_log_manager: std::sync::OnceLock::new(),
            volume_stats_agg_period: Duration::from_secs(60),
            resource_analyzer: std::sync::OnceLock::new(),
            node_status_max_images: 50,
            local_storage_capacity_isolation: true,
            status_report_state: Mutex::new(StatusReportState::default()),
            static_pods,
            sysctl_allowlist: crate::sysctl::Allowlist::new(&allowed_unsafe_sysctls),
            apparmor_host: crate::apparmor::validate_host(std::path::Path::new("/sys")),
            declared_features: kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::NodeDeclaredFeatures,
            )
            .then(|| {
                kubernetes_rs_common::node_declared_features::discover_node_features(
                    crate::allocation::wiring::CPU_MANAGER_POLICY,
                )
            }),
            admitted_pods: Default::default(),
            rejected_pods: Default::default(),
            admission_lock: Default::default(),
            admission_metrics: Default::default(),
            node_ips,
            external_cloud_provider,
            node_labels: HashMap::new(),
            register_with_taints: Vec::new(),
            register_node: true,
            provider_id: None,
            node_ip_validator,
            observed_addresses: Mutex::new(None),
            host_ips,
            shutdown_manager: std::sync::Mutex::new(Arc::new(crate::nodeshutdown::ManagerStub)),
            shutdown_grace_period_requested: None,
            shutdown_grace_period_critical_pods: None,
            shutdown_grace_period_by_pod_priority: None,
        };
        kubelet.publish_host_ips();
        Ok(kubelet)
    }

    /// `metrics.RegisterCollectors(collectors.PodCertificateCollectorFor(m))`
    /// (`kubelet.go:969`): expose `kubelet_podcertificate_states` on
    /// `registry`. Upstream registers only alongside the `IssuingManager`, so a
    /// `NoOpManager` kubelet registers nothing.
    pub fn register_pod_certificate_metrics(&self, registry: &prometheus::Registry) {
        if self.pod_certificate_issuing.is_none() {
            return;
        }
        let collector = crate::podcertificate::wiring::PodCertificateCollector::new(
            self.pod_certificate_manager.clone(),
        );
        if let Err(e) = registry.register(Box::new(collector)) {
            warn!("registering kubelet_podcertificate_states: {e}");
        }
    }

    /// Enable static pods from a manifest directory (kubeadm staticPodPath).
    pub fn with_pod_manifest_path(mut self, path: Option<PathBuf>) -> Self {
        self.pod_manifest_path = path;
        self
    }

    /// Apply `KubeletConfiguration.nodeStatusUpdateFrequency` (with the
    /// upstream default of 10s when unset/zero, `defaults.go`).
    /// Route the kubelet's events through `storage` (`kubeDeps.EventClient`),
    /// a client with its own limiter (`eventRecordQPS`/`eventBurst`) so event
    /// traffic cannot starve, or be starved by, the API client.
    ///
    /// Must be called before the runtime is shared: it replaces the runtime's
    /// recorder in place.
    #[must_use]
    pub fn with_event_storage(mut self, storage: Option<Arc<StorageBackend>>) -> Self {
        let Some(storage) = storage else {
            return self;
        };
        self.node_event_recorder = kubernetes_rs_storage::EventRecorder::new(storage.clone());
        self.event_recorder
            .set(kubernetes_rs_storage::EventRecorder::new(storage.clone()));
        Arc::get_mut(&mut self.runtime)
            .expect("with_event_storage runs before the runtime is shared")
            .set_event_recorder(storage.clone());
        self.event_storage = storage;
        self
    }

    /// Send node status and lease updates through `storage`
    /// (`kubeDeps.HeartbeatClient`): never throttled, with a request timeout.
    #[must_use]
    pub fn with_heartbeat_storage(mut self, storage: Option<Arc<StorageBackend>>) -> Self {
        if let Some(storage) = storage {
            self.heartbeat_storage = storage;
        }
        self
    }

    pub fn with_node_status_update_frequency(mut self, d: Option<Duration>) -> Self {
        self.node_status_update_frequency = d
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(10));
        self
    }

    /// `KubeletConfiguration.nodeLeaseDurationSeconds`, already validated.
    #[must_use]
    pub fn with_node_lease_duration_seconds(mut self, seconds: i32) -> Self {
        self.node_lease_duration_seconds = seconds;
        self
    }

    /// `KubeletConfiguration.kernelMemcgNotification` /
    /// `--kernel-memcg-notification`.
    #[must_use]
    pub fn with_kernel_memcg_notification(mut self, enabled: bool) -> Self {
        self.kernel_memcg_notification = enabled;
        self
    }

    /// The notifier half of the eviction manager's `Start`
    /// (eviction_manager.go:187-207): a crossed memcg threshold synchronizes
    /// at once instead of at the next housekeeping pass.
    fn start_threshold_notifiers(self: &Arc<Self>) {
        if !self.kernel_memcg_notification {
            return;
        }
        let thresholds = memory_thresholds(&self.eviction_manager.lock().unwrap().thresholds);
        let crossed = Arc::new(tokio::sync::Notify::new());
        let mut notifiers = Vec::new();
        for threshold in thresholds {
            let crossed = Arc::clone(&crossed);
            let handler = Arc::new(move |message: String| {
                info!("{message}");
                crossed.notify_one();
            });
            match MemoryThresholdNotifier::new(
                threshold,
                &self.pods_cgroup_root(),
                Arc::new(CgroupNotifierFactory),
                handler,
            ) {
                Ok(notifier) => {
                    let notifier = Arc::new(notifier);
                    let started = Arc::clone(&notifier);
                    tokio::spawn(async move { started.start().await });
                    notifiers.push(notifier);
                }
                Err(err) => {
                    info!(%err, "Eviction manager: failed to create memory threshold notifier")
                }
            }
        }
        let _ = self.threshold_notifiers.set(notifiers);
        let kubelet = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                crossed.notified().await;
                kubelet.synchronize_eviction().await;
            }
        });
    }

    /// `ContainerManager.GetPodCgroupRoot`, empty without `cgroupsPerQOS`.
    fn pods_cgroup_root(&self) -> String {
        self.runtime
            .pod_cgroup_parent
            .as_ref()
            .and_then(|parent| parent.root())
            .unwrap_or_default()
    }

    /// The memory of the "pods" system container, `None` without that cgroup.
    fn pods_memory_stats(&self) -> Option<MemoryStats> {
        let root = self.pods_cgroup_root();
        if root.is_empty() {
            return None;
        }
        let mount = std::fs::read_to_string("/proc/self/mountinfo")
            .ok()
            .and_then(|m| memory_cgroup_mount_point(&m))
            .unwrap_or_else(|| "/sys/fs/cgroup".to_string());
        let dir = format!("{mount}{root}");
        Path::new(&dir)
            .is_dir()
            .then(|| cgroup_memory_stats(Path::new(&dir)))
    }

    /// Re-arm the notifiers every `notifierRefreshInterval`
    /// (eviction_manager.go:298-306).
    fn update_thresholds(&self, memory_capacity: u64) {
        let Some(notifiers) = self.threshold_notifiers.get() else {
            return;
        };
        {
            let mut last = self.thresholds_last_updated.lock().unwrap();
            if last.is_some_and(|t| t.elapsed() <= NOTIFIER_REFRESH_INTERVAL) {
                return;
            }
            *last = Some(std::time::Instant::now());
        }
        let node_memory = std::fs::read_to_string("/proc/self/mountinfo")
            .ok()
            .and_then(|m| memory_cgroup_mount_point(&m))
            .map(|dir| root_memory_stats(Path::new(&dir), memory_capacity));
        let summary = MemorySummary {
            node_memory,
            pods_container_memory: self.pods_memory_stats(),
        };
        for notifier in notifiers {
            if let Err(err) = notifier.update_threshold(&summary) {
                warn!(%err, "Eviction manager: failed to update threshold");
            }
        }
    }

    /// Apply `KubeletConfiguration.fileCheckFrequency` (20s when unset/zero,
    /// v1beta1/defaults.go).
    pub fn with_file_check_frequency(mut self, d: Option<Duration>) -> Self {
        self.file_check_frequency = d
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(20));
        self
    }

    /// `serverstats.NewResourceAnalyzer(ctx, klet, kubeCfg.VolumeStatsAggPeriod
    /// .Duration, kubeDeps.Recorder)` (`kubelet.go:705`): the analyzer ticking
    /// at the configured `volumeStatsAggPeriod`.
    pub fn new_resource_analyzer(&self) -> Arc<crate::server_stats::FsResourceAnalyzer> {
        crate::server_stats::FsResourceAnalyzer::new(
            Arc::new(crate::server_stats::KubeletStatsProvider {
                pod_manager: self.pod_cache.clone(),
                volume_manager: self.volume_manager.clone(),
            }),
            self.volume_stats_agg_period,
            Arc::new(crate::server_stats::StoragePodEvents {
                recorder: kubernetes_rs_storage::EventRecorder::new(self.event_storage.clone()),
                node_name: self.node_name.clone(),
            }),
        )
    }

    /// Apply `KubeletConfiguration.volumeStatsAggPeriod` (1m when unset/zero,
    /// v1beta1/defaults.go).
    pub fn with_volume_stats_agg_period(mut self, d: Option<Duration>) -> Self {
        self.volume_stats_agg_period = d
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(60));
        self
    }

    /// Apply `KubeletConfiguration.httpCheckFrequency` (20s when unset/zero,
    /// v1beta1/defaults.go).
    pub fn with_http_check_frequency(mut self, d: Option<Duration>) -> Self {
        self.http_check_frequency = d
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(20));
        self
    }

    /// Add the manifest-URL source (`staticPodURL` + `staticPodURLHeader`,
    /// pkg/kubelet/kubelet.go:366-391). Empty URL = none, as upstream's
    /// `kubeCfg.StaticPodURL != ""`.
    pub fn with_static_pod_url(
        mut self,
        url: Option<&str>,
        header: &std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<Self> {
        if let Some(url) = url.filter(|u| !u.is_empty()) {
            info!(url, "Adding pod URL with HTTP header");
            self.static_pod_url_source = Some(Arc::new(crate::static_pod_url::UrlSource::new(
                url,
                header,
                &self.node_name,
            )?));
        }
        Ok(self)
    }

    /// Period of the manifest-URL source poll in `run`.
    pub fn static_pod_url_poll_interval(&self) -> Duration {
        self.http_check_frequency
    }

    /// Period of the static-pod file source poll in `run`.
    pub fn static_pod_poll_interval(&self) -> Duration {
        self.file_check_frequency
    }

    /// One pass of the file source (`sourceFile.listConfig`,
    /// pkg/kubelet/config/file.go:121): re-read the manifest dir, project
    /// mirror pods into storage, and publish the result to the static-pod
    /// cache that `sync_loop` consumes.
    pub async fn poll_static_pods(&self) {
        let Some(dir) = &self.pod_manifest_path else {
            return;
        };
        let pods = crate::static_pods::load_static_pods(dir, &self.node_name);
        *self.file_static_pods.lock().unwrap() = pods;
        self.publish_static_pods().await;
        self.static_pod_file_delivered.store(true, Ordering::SeqCst);
    }

    /// One pass of the URL source (`sourceURL.run`, pkg/kubelet/config/http.go:63):
    /// a SET update replaces this source's pods; a failed fetch keeps the
    /// previous set. Returns whether a source is configured.
    pub async fn poll_static_pod_url(&self) -> bool {
        let Some(src) = &self.static_pod_url_source else {
            return false;
        };
        if let Some(pods) = src.run().await {
            *self.http_static_pods.lock().unwrap() = pods;
            self.publish_static_pods().await;
            self.static_pod_url_delivered.store(true, Ordering::SeqCst);
        }
        true
    }

    /// Merge the per-source pod sets, project mirror pods and publish the
    /// result to the cache `sync_loop` consumes.
    async fn publish_static_pods(&self) {
        let mut pods: Vec<Pod> = self.file_static_pods.lock().unwrap().clone();
        pods.extend(self.http_static_pods.lock().unwrap().iter().cloned());
        if let Err(e) =
            crate::static_pods::reconcile_mirror_pods(self.storage.as_ref(), &self.node_name, &pods)
                .await
        {
            warn!("static pods: mirror reconcile failed: {}", e);
        }
        // Keyed by the namespace-qualified full name (`GetPodFullName`,
        // pod_manager.go:174-192): two static pods of one name in different
        // namespaces are different pods.
        *self.static_pods.lock().unwrap() = pods
            .iter()
            .map(|p| (crate::static_pods::pod_full_name(p), p.clone()))
            .collect();
    }

    /// `podManager.TranslatePodUID` for `pod` (see
    /// [`crate::static_pods::translate_pod_uid`]): the UID the runtime records its
    /// containers under.
    pub fn translate_pod_uid<'a>(&self, pod: &'a Pod) -> std::borrow::Cow<'a, str> {
        crate::static_pods::translate_pod_uid(&self.static_pods.lock().unwrap(), pod)
    }

    /// Apply `crashLoopBackOff.maxContainerRestartPeriod` (already validated to
    /// [1s, 300s]; `None` keeps the 300s default). Ported from
    /// `newCrashLoopBackOff` (pkg/kubelet/kubelet.go:345-358).
    pub fn with_crash_loop_backoff_max(mut self, d: Option<Duration>) -> Self {
        if d.is_some() {
            let (m, i) = new_crash_loop_backoff(d);
            self.crash_loop_backoff_max = m;
            self.crash_loop_backoff_initial = i;
        }
        self
    }

    /// Apply `--node-labels` (options.go:110): labels applied at registration,
    /// overwriting the defaults (kubelet_node_status.go:350-357).
    pub fn with_node_labels(mut self, labels: HashMap<String, String>) -> Self {
        self.node_labels = labels;
        self
    }

    /// Apply `maxPods` and `podsPerCore` (`NewMainKubelet` stores them as
    /// `kl.maxPods` / `kl.podsPerCore`; the `MachineInfo` setter derives
    /// `status.capacity[pods]` from them, nodestatus/setters.go:228-241).
    /// Rebuilds the startup capacity from the machine so the first status
    /// sync and the shared allocatable already reflect the values; a pinned
    /// (`root: None`) capacity is left alone.
    pub fn with_max_pods(mut self, max_pods: i64, pods_per_core: i64) -> Self {
        self.max_pods = max_pods;
        self.pods_per_core = pods_per_core;
        if let Some(root) = self.node_capacity_info.root.clone() {
            self.node_capacity_info =
                crate::machine_info::NodeCapacityInfo::build(&root, max_pods, pods_per_core);
            *self.node_allocatable.write().unwrap() = self.node_capacity_info.allocatable.clone();
        }
        self
    }

    /// `localStorageCapacityIsolation` (types.go:894): off, no ephemeral
    /// storage is reported, required for readiness or enforced by eviction.
    pub fn with_local_storage_capacity_isolation(mut self, enabled: bool) -> Self {
        self.local_storage_capacity_isolation = enabled;
        self
    }

    /// `--provider-id` / `providerID`.
    pub fn with_provider_id(mut self, provider_id: Option<String>) -> Self {
        self.provider_id = provider_id;
        self
    }

    /// `RegisterWithTaints` (types.go:883): taints applied at registration.
    pub fn with_register_node(mut self, register_node: bool) -> Self {
        self.register_node = register_node;
        self
    }

    pub fn with_register_with_taints(
        mut self,
        taints: Vec<kubernetes_rs_common::resources::Taint>,
    ) -> Self {
        self.register_with_taints = taints;
        self
    }

    /// Enable image garbage collection with the policy `NewMainKubelet` builds
    /// from the KubeletConfiguration (kubelet.go:509-515).
    pub fn with_node_status_max_images(mut self, max: i32) -> Self {
        self.node_status_max_images = max;
        self
    }

    /// Apply `containerLogMaxSize`, `containerLogMaxFiles`,
    /// `containerLogMaxWorkers` and `containerLogMonitorInterval`
    /// (callers pass `effective_container_log_config()`).
    /// Apply `systemReserved` / `kubeReserved` to the node-allocatable reservation.
    pub fn with_node_reserved(
        mut self,
        system_reserved: Option<HashMap<String, String>>,
        kube_reserved: Option<HashMap<String, String>>,
    ) -> Self {
        self.system_reserved = system_reserved;
        self.kube_reserved = kube_reserved;
        self
    }

    pub fn with_container_log_config(
        mut self,
        cfg: crate::container_log_manager::ContainerLogConfig,
    ) -> Self {
        self.container_log_config = Some(cfg);
        self
    }

    /// Build the image pull manager from the effective config and give it to
    /// the runtime (`NewKubeGenericRuntimeManager`,
    /// kuberuntime_manager.go:316-345): the `NoopImagePullManager` (none)
    /// unless `KubeletEnsureSecretPulledImages` is on. Must be called right
    /// after construction, before the runtime handle is shared.
    pub async fn with_image_pull_manager(
        mut self,
        config: &crate::config::KubeletConfiguration,
    ) -> Result<Self> {
        // `NewImageManager` -> `throttleImagePulling(qps, burst)`
        // (`images/image_manager.go:88`), fed `RegistryPullQPS`/`RegistryBurst`
        // (`kubelet.go:783-784`).
        let throttle = crate::image_manager::image_pull_throttle::PullThrottle::new(
            config.effective_registry_pull_qps() as f32,
            config.effective_registry_burst(),
        )
        .map(Arc::new);
        Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time")
            .image_pull_throttle = throttle;
        let policy = config.effective_image_pull_credentials_verification_policy();
        if policy.is_none() {
            return Ok(self);
        }
        use crate::image_gc::ImageGcRuntime;
        // Only needed to recover pull intents; a full image list at every
        // start costs memory and time.
        let images = if crate::image_manager::image_pull_manager_core::has_image_pull_intents(
            &self.eviction_root_dir,
        ) {
            match crate::image_gc_cri::CriImageGcRuntime::new(self.runtime.cri_client())
                .list_images()
                .await
            {
                Ok(images) => images,
                Err(e) => {
                    warn!("failed to list images for the image pull manager: {e}");
                    Vec::new()
                }
            }
        } else {
            Vec::new()
        };
        let allowlist = config
            .preloaded_images_verification_allowlist
            .clone()
            .unwrap_or_default();
        let manager =
            crate::image_manager::image_pull_manager_core::new_main_kubelet_image_pull_manager(
                policy.as_deref(),
                &allowlist,
                &self.eviction_root_dir,
                config.max_parallel_image_pulls,
                config.effective_max_pods(),
                images,
            )
            .map_err(|e| anyhow::anyhow!("failed to create image pull manager: {e}"))?;
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        rt.image_pull_manager = manager.map(|m| m as Arc<_>);
        Ok(self)
    }

    pub fn with_container_gc_policy(
        mut self,
        policy: crate::cri_runtime::runtime::ContainerGcPolicy,
    ) -> Self {
        self.container_gc_policy = policy;
        self
    }

    pub fn with_image_gc_policy(mut self, policy: crate::image_gc::ImageGcPolicy) -> Self {
        self.image_gc_policy = Some(policy);
        self
    }

    /// Initial backoff from `newCrashLoopBackOff` (kubelet.go:345-361).
    pub fn crash_loop_backoff_initial(&self) -> Duration {
        self.crash_loop_backoff_initial
    }

    /// Apply `KubeletConfiguration.nodeStatusReportFrequency` (5m when
    /// unset/zero; callers pass `effective_node_status_report_frequency()`).
    pub fn with_node_status_report_frequency(mut self, d: Option<Duration>) -> Self {
        self.node_status_report_frequency = d
            .filter(|d| !d.is_zero())
            .unwrap_or(Duration::from_secs(300));
        self
    }

    /// `Kubelet.nodeIPValidator` override (defaults to `validateNodeIP`,
    /// kubelet_node_status.go:706-740).
    /// `Kubelet.hostname` = `nodeutil.GetHostname(--hostname-override)`
    /// (server.go:1208, kubelet.go:601). Callers resolve it with
    /// [`crate::node_ip::get_hostname`].
    pub fn with_hostname(mut self, hostname: &str) -> Self {
        self.hostname = hostname.to_string();
        self.publish_host_ips();
        self
    }

    /// Apply the graceful node shutdown configuration
    /// (`KubeletConfiguration.shutdownGracePeriod*`, `types.go:798-804`).
    /// Stored verbatim; the manager is built in [`Kubelet::start_shutdown_manager`].
    pub fn with_shutdown_grace_periods(
        mut self,
        requested: Option<Duration>,
        critical_pods: Option<Duration>,
        by_pod_priority: Option<Vec<crate::config::ShutdownGracePeriodByPodPriority>>,
    ) -> Self {
        self.shutdown_grace_period_requested = requested;
        self.shutdown_grace_period_critical_pods = critical_pods;
        self.shutdown_grace_period_by_pod_priority = by_pod_priority;
        self
    }

    pub fn with_node_ip_validator(
        mut self,
        validator: impl Fn(std::net::IpAddr) -> Result<(), String> + Send + Sync + 'static,
    ) -> Self {
        self.node_ip_validator = Arc::new(validator);
        self.publish_host_ips();
        self
    }

    /// Apply `KubeletConfiguration.runtimeRequestTimeout` (2m when unset/zero,
    /// v1beta1/defaults.go:188-189) to the CRI client. Must be called right
    /// after construction, before the runtime handle is shared.
    pub fn with_runtime_request_timeout(mut self, d: Option<Duration>) -> Self {
        let d = d
            .filter(|d| !d.is_zero())
            .unwrap_or(kubernetes_rs_cri::DEFAULT_RUNTIME_REQUEST_TIMEOUT);
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_runtime_request_timeout(d);
        *rt = updated;
        self
    }

    /// Apply `KubeletConfiguration.memorySwap.swapBehavior` ("", "NoSwap" or
    /// "LimitedSwap") to the container swap configuration
    /// (`kubeGenericRuntimeManager.memorySwapBehavior`). Must be called right
    /// after construction, before the runtime handle is shared.
    pub fn with_memory_swap_behavior(mut self, swap_behavior: &str) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        if let Some(env) = rt.swap_environment.as_mut() {
            env.behavior = crate::swap_util::SwapBehavior::from_config(swap_behavior);
        }
        self
    }

    /// Apply `memoryThrottlingFactor` and the reservations to the MemoryQoS
    /// configuration (`kubeGenericRuntimeManager.{memoryThrottlingFactor,
    /// getNodeAllocatable}`); a no-op unless the MemoryQoS gate is on. Must be
    /// called right after construction, before the runtime handle is shared.
    pub fn with_memory_qos(
        mut self,
        throttling_factor: f64,
        system_reserved: Option<&HashMap<String, String>>,
        kube_reserved: Option<&HashMap<String, String>>,
    ) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        rt.memory_qos =
            crate::memory_qos::MemoryQos::detect(throttling_factor, system_reserved, kube_reserved);
        self
    }

    /// `singleProcessOOMKill`. Call right after construction, like
    /// [`Self::with_resolv_conf`].
    pub fn with_single_process_oom_kill(mut self, single_process_oom_kill: Option<bool>) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let memory_oom_group = crate::config::memory_oom_group(
            single_process_oom_kill,
            crate::swap_util::is_cgroup2_unified_mode(),
        );
        let updated = rt.clone().with_memory_oom_group(memory_oom_group);
        *rt = updated;
        self
    }

    /// `podLogsDir`. Call right after construction, like
    /// [`Self::with_resolv_conf`].
    pub fn with_pod_logs_dir(mut self, pod_logs_dir: Option<&str>) -> Result<Self> {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_pod_logs_dir(pod_logs_dir)?;
        *rt = updated;
        Ok(self)
    }

    /// `cpuCFSQuota` / `cpuCFSQuotaPeriod`. Call right after construction,
    /// like [`Self::with_resolv_conf`].
    pub fn with_cpu_cfs(mut self, cpu_cfs: crate::cri_runtime::translate::CpuCfs) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_cpu_cfs(cpu_cfs);
        *rt = updated;
        self
    }

    /// `ContainerLogsDir`. Call right after construction, like
    /// [`Self::with_resolv_conf`].
    pub fn with_container_logs_dir(mut self, dir: &str) -> Result<Self> {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_container_logs_dir(dir)?;
        *rt = updated;
        Ok(self)
    }

    /// `--seccomp-default` / `seccompDefault`. Call right after construction,
    /// like [`Self::with_resolv_conf`].
    pub fn with_seccomp_default(mut self, seccomp_default: bool) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_seccomp_default(seccomp_default);
        *rt = updated;
        self
    }

    /// Set the host resolver file (`--resolv-conf`; empty disables the host
    /// base and falls back to localhost, `dns.go:431`).
    pub fn with_resolv_conf(mut self, path: &str) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_resolv_conf(path);
        *rt = updated;
        self
    }

    /// Apply `serializeImagePulls` / `maxParallelImagePulls` (see
    /// `CriContainerRuntime::with_image_pulls`). Must be called right after
    /// construction, before the runtime handle is shared.
    pub fn with_image_pulls(mut self, serialize: bool, max_parallel: Option<i32>) -> Self {
        let rt = Arc::get_mut(&mut self.runtime)
            .expect("runtime handle is unshared at construction time");
        let updated = rt.clone().with_image_pulls(serialize, max_parallel);
        *rt = updated;
        self
    }

    /// The CRI per-request timeout in effect (test/diagnostic accessor).
    pub fn runtime_request_timeout(&self) -> Duration {
        self.runtime.runtime_request_timeout()
    }

    /// Interval of the dedicated NodeStatus heartbeat in `run`.
    pub fn node_status_heartbeat_interval(&self) -> Duration {
        self.node_status_update_frequency
    }

    /// Test hook: every pod source has delivered (`podsSynced`), which the
    /// first `sync_loop` pass sets.
    pub fn set_pods_synced_for_test(&self) {
        self.pods_synced.store(true, Ordering::SeqCst);
    }

    /// Test hook: pretend the last report went out `ago` ago with no delay.
    pub fn set_last_status_report_for_test(&self, ago: Duration) {
        let mut st = self.status_report_state.lock().unwrap();
        st.last_report = std::time::Instant::now().checked_sub(ago);
        st.delay_secs = 0.0;
    }

    /// One period of the heartbeat loop with the upstream 4% jitter:
    /// `wait.JitterUntil(kl.syncNodeStatus, kl.nodeStatusUpdateFrequency,
    /// 0.04, true, ...)` (pkg/kubelet/kubelet.go:1852).
    fn jittered_node_status_interval(&self) -> Duration {
        crate::node_status::jitter(
            self.node_status_heartbeat_interval(),
            crate::node_status::NODE_STATUS_LOOP_JITTER_FACTOR,
            crate::node_status::rand_unit(),
        )
    }

    /// `SyncLoopHealthCheck` (`kubelet.go:3096-3107`): `resyncInterval` is the
    /// sync frequency; fails only once the loop has started and not entered an
    /// iteration for `max(2 * resyncInterval, 5m)`. Backs `/healthz/syncloop`.
    pub fn sync_loop_health_check(&self) -> Result<(), String> {
        self.sync_loop_monitor
            .health_check(std::time::Instant::now(), self.sync_interval)
    }

    /// Ensure the node-heartbeat Lease carries an `OwnerReference` back to its
    /// owning Node.
    ///
    /// The conformance test `[sig-node] NodeLease should have OwnerReferences set`
    /// (k8s.io/kubernetes/test/e2e/common/node/node_lease.go) asserts that every
    /// kubelet-managed Lease in `kube-node-lease` references its Node via a
    /// single owner reference with apiVersion `v1`, kind `Node`, the node's
    /// name, and the node's UID.
    ///
    /// Upstream kubelet's `pkg/kubelet/nodelease/controller.go` `setOwnerFunc`
    /// has the same self-heal semantics that this helper implements: if the
    /// stored Lease already carries a matching owner reference it is left
    /// alone, otherwise the field is overwritten with the single canonical
    /// reference. Returns `true` if the lease metadata was mutated.
    pub fn apply_node_lease_owner_ref(
        lease: &mut kubernetes_rs_common::resources::Lease,
        node_name: &str,
        node_uid: &str,
    ) -> bool {
        if node_uid.is_empty() {
            return false;
        }
        let matches_existing = lease
            .metadata
            .owner_references
            .as_ref()
            .and_then(|refs| refs.first())
            .map(|owner| {
                owner.api_version == "v1"
                    && owner.kind == "Node"
                    && owner.name == node_name
                    && owner.uid == node_uid
            })
            .unwrap_or(false);
        if matches_existing {
            return false;
        }
        let owner = kubernetes_rs_common::types::OwnerReference::new(
            "v1",
            "Node",
            node_name.to_string(),
            node_uid.to_string(),
        );
        lease.metadata.owner_references = Some(vec![owner]);
        true
    }

    /// The callbacks the graceful node shutdown manager runs on, built from
    /// this kubelet's pod workers, storage, CRI runtime and volume manager.
    /// Public so tests can drive them directly.
    pub fn shutdown_callbacks(
        &self,
        handle: Handle,
        recorder: Arc<dyn crate::nodeshutdown::EventRecorder>,
    ) -> ShutdownCallbacks {
        use crate::nodeshutdown::wiring;

        // `Kubelet.GetActivePods` (kubelet_pods.go:207).
        let get_pods_func: crate::nodeshutdown::ActivePodsFunc = {
            let pod_cache = self.pod_cache.clone();
            let node_name = self.node_name.clone();
            let pod_states = self.pod_states.clone();
            Arc::new(move || {
                let node_pods = crate::podcertificate::PodManager::get_pods(&*pod_cache)
                    .into_iter()
                    .filter(|p| {
                        p.spec.as_ref().and_then(|s| s.node_name.as_deref())
                            == Some(node_name.as_str())
                    })
                    .collect();
                wiring::filter_out_inactive_pods(node_pods, &pod_states)
            })
        };

        let stop_pod: wiring::StopPodFn = {
            let runtime = self.runtime.clone();
            Arc::new(move |pod: Pod, grace: i64| {
                let runtime = runtime.clone();
                Box::pin(async move {
                    runtime
                        .terminate_pod_for(&pod, grace)
                        .await
                        .map_err(|e| e.to_string())
                })
            })
        };
        let kill_pod_func = wiring::kill_pod_now(
            handle.clone(),
            self.storage.clone(),
            self.pod_states.clone(),
            self.grace_periods.clone(),
            self.pod_sync_locks.clone(),
            stop_pod,
            recorder,
        );

        let wait_for_unmount: wiring::WaitForUnmountFn = {
            let volume_manager = self.volume_manager.clone();
            Arc::new(move |pod: Arc<Pod>, timeout: Duration| {
                let volume_manager = volume_manager.clone();
                Box::pin(async move {
                    volume_manager
                        .wait_for_unmount_within(&pod, timeout)
                        .await
                        .map_err(|e| e.to_string())
                })
            })
        };
        let volume_manager: Arc<dyn crate::nodeshutdown::VolumeManager> =
            Arc::new(wiring::VolumeUnmountShim::new(handle, wait_for_unmount));

        ShutdownCallbacks {
            get_pods_func,
            kill_pod_func,
            volume_manager,
        }
    }

    /// Build and start the graceful node shutdown manager
    /// (`pkg/kubelet/kubelet.go:1092-1106` + `:1771`, `:1060`): mirrors upstream
    /// `initializeRuntimeDependentModules`, which runs after the runtime is up
    /// and before the node is registered. Failures are logged, not fatal —
    /// upstream logs and continues (`kubelet.go:1771`).
    ///
    /// `start` spawns the D-Bus watch loop; the manager is a stub when the
    /// `GracefulNodeShutdown` gate is off or the configuration is empty, which
    /// keeps this a no-op on such nodes (nodeshutdown_manager.go:66-122).
    pub fn start_shutdown_manager(self: &Arc<Self>) {
        let handle = Handle::current();
        let recorder = Arc::new(StorageEventRecorder {
            recorder: self.node_event_recorder.clone(),
            node_name: self.node_name.clone(),
            handle: handle.clone(),
        });
        let ShutdownCallbacks {
            get_pods_func,
            kill_pod_func,
            volume_manager,
        } = self.shutdown_callbacks(handle.clone(), recorder.clone());

        let weak = Arc::downgrade(self);
        let sync_handle = handle.clone();
        let sync_node_status_func: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if let Some(k) = weak.upgrade() {
                sync_handle.spawn(async move {
                    let _ = k.update_node_status().await;
                });
            }
        });

        let cfg = crate::nodeshutdown::Config {
            logger: Arc::new(crate::nodeshutdown::TracingLogger),
            volume_manager: volume_manager.clone(),
            recorder: recorder.clone(),
            node_ref: ObjectReference {
                api_version: Some("v1".to_string()),
                kind: Some("Node".to_string()),
                name: Some(self.node_name.clone()),
                namespace: Some(String::new()),
                ..Default::default()
            },
            get_pods_func,
            kill_pod_func,
            sync_node_status_func,
            shutdown_grace_period_requested: self
                .shutdown_grace_period_requested
                .unwrap_or(Duration::ZERO),
            shutdown_grace_period_critical_pods: self
                .shutdown_grace_period_critical_pods
                .unwrap_or(Duration::ZERO),
            shutdown_grace_period_by_pod_priority: self
                .shutdown_grace_period_by_pod_priority
                .clone()
                .unwrap_or_default(),
            state_directory: self.eviction_root_dir.clone(),
            clock: None,
        };

        let manager = crate::nodeshutdown::linux::new_manager(&cfg);
        *self.shutdown_manager.lock().unwrap() = manager.clone();

        if let Err(e) = manager.start() {
            warn!("Failed to start node shutdown manager: {e}");
        }
    }

    pub async fn run(self: &Arc<Self>) -> Result<()> {
        info!("Kubelet started for node: {}", self.node_name);
        // `kl.BirthCry()` (`cmd/kubelet/app/server.go`, `RunKubelet`).
        self.birth_cry().await;
        // `cgroupVersionCheck` only warns (kubelet.go:1826-1828).
        if let Err(err) = self
            .cgroup_version_check(
                crate::swap_util::is_cgroup2_unified_mode(),
                std::path::Path::new("/sys/fs/cgroup"),
            )
            .await
        {
            warn!(%err, "Warning: cgroup check");
        }

        // `watchdog.NewHealthChecker` + `healthChecker.Start(ctx)`
        // (`cmd/kubelet/app/server.go:606-612`): a misconfigured watchdog is
        // fatal; a disabled one is a no-op. `SetHealthCheckers(kl, ...)`
        // (`kubelet.go:1890-1892`) supplies the syncloop check; the container
        // manager contributes no extra checkers here. The kubelet runs for the
        // life of the process, so the stop future never resolves.
        let health_checker = std::sync::Arc::new(
            crate::watchdog::HealthChecker::new(std::sync::Arc::new(
                crate::watchdog::DefaultWatchdogClient,
            ))
            .map_err(|e| anyhow::anyhow!("create health checker: {e}"))?,
        );
        {
            let k = Arc::clone(self);
            health_checker.set_health_checkers(move || k.sync_loop_health_check(), Vec::new());
        }
        let _ = health_checker.start(std::future::pending::<()>());

        // `kl.dnsConfigurer.CheckLimitsForResolvConf` at syncLoop start
        // (`kubelet.go:2524-2526`).
        self.runtime.check_limits_for_resolv_conf().await;

        // `go allocationManager.Run(ctx)` (kubelet.go:1831-1833).
        if self.resize.manager.in_place_pod_vertical_scaling_enabled() {
            tokio::spawn(
                self.resize
                    .manager
                    .clone()
                    .run(crate::podcertificate::tokio_util_cancel::Token::new()),
            );
        }

        // `go podCertificateManager.Run(ctx)` (`kubelet.go:967`). The kubelet
        // runs for the life of the process, so the token is never cancelled.
        if let Some(issuing) = self.pod_certificate_issuing.clone() {
            tokio::spawn(issuing.run(crate::podcertificate::tokio_util_cancel::Token::new()));
        }

        // `go kl.volumeManager.Run(ctx, kl.sourcesReady)` (`kubelet.go`): the
        // sources are ready once the first sync pass has listed the pods.
        {
            let synced = self.pods_synced.clone();
            self.volume_manager
                .run(move || synced.load(Ordering::SeqCst));
        }

        // `klet.resourceAnalyzer = serverstats.NewResourceAnalyzer(ctx, klet,
        // kubeCfg.VolumeStatsAggPeriod.Duration, kubeDeps.Recorder)`
        // (`kubelet.go:705`) and `kl.resourceAnalyzer.Start(ctx)`
        // (`kubelet.go:1724`).
        {
            let analyzer = self.new_resource_analyzer();
            if self.resource_analyzer.set(analyzer.clone()).is_ok() {
                analyzer.start();
            }
        }

        // Check runtime state once before registering so the first Ready
        // report is honest (kubelet.go:1849-1851), then keep polling every
        // 5s (kubelet.go:1867).
        self.update_runtime_up().await;
        {
            let rt_self = Arc::clone(self);
            tokio::spawn(async move {
                let mut t = tokio::time::interval(Duration::from_secs(5));
                loop {
                    t.tick().await;
                    rt_self.update_runtime_up().await;
                }
            });
        }

        // `kl.shutdownManager.Start()` (`kubelet.go:1771`): the manager is
        // created and started here, after the runtime is up and before the
        // node is registered, mirroring `initializeRuntimeDependentModules`.
        // Failures are logged, not fatal.
        self.start_shutdown_manager();

        // Register the node
        self.register_node().await?;

        // `go kl.fastStatusUpdateOnce()` (kubelet.go:1855): push the first
        // Ready status without waiting for the next heartbeat.
        {
            let fast_self = Arc::clone(self);
            tokio::spawn(async move { fast_self.fast_status_update_once().await });
        }

        // Startup cleanup: immediately remove any containers from previous runs
        // that don't correspond to pods in etcd. K8s kubelet does a full
        // reconciliation at startup to ensure no stale containers remain.
        self.startup_cleanup().await;

        // Container GC — runs every 60 seconds to remove dead containers.
        // K8s ref: pkg/kubelet/kubelet.go — ContainerGCPeriod = 1 minute
        {
            let gc_self = Arc::clone(self);
            tokio::spawn(async move {
                // Wait before first GC run to let startup_cleanup finish
                // and pods populate in etcd
                tokio::time::sleep(Duration::from_secs(60)).await;
                let mut gc_timer = tokio::time::interval(Duration::from_secs(60));
                loop {
                    gc_timer.tick().await;
                    gc_self.container_gc().await;
                }
            });
        }

        // Image GC: `NewImageGCManager` (kubelet.go:897), `imageManager.Start`
        // (kubelet.go:1709) and the image half of `StartGarbageCollection`.
        if let Some(policy) = self.image_gc_policy.clone() {
            let cri = self.runtime.cri_client();
            match crate::image_gc::ImageGcManager::new(
                Arc::new(crate::image_gc_cri::CriImageGcRuntime::new(cri.clone())),
                Arc::new(crate::image_gc_cri::CriStatsProvider::new(cri)),
                // `imageGCHooks = append(imageGCHooks, imagePullManager.PruneUnknownRecords)`
                // (kuberuntime_manager.go:343).
                self.runtime
                    .image_pull_manager
                    .clone()
                    .into_iter()
                    .map(|pm| -> crate::image_gc::PostImageGcHook {
                        Box::new(move |images, until| pm.prune_unknown_records(images, until))
                    })
                    .collect(),
                Arc::new(crate::image_gc_cri::NodeEvents::new(
                    kubernetes_rs_storage::EventRecorder::new(self.event_storage.clone()),
                    &self.node_name,
                )),
                policy,
            ) {
                Ok(manager) => {
                    let manager = Arc::new(manager);
                    let _ = self.image_gc_manager.set(manager.clone());
                    tokio::spawn(manager.clone().run_detect_loop());
                    tokio::spawn(manager.clone().run_image_cache_loop());
                    tokio::spawn(manager.run_gc_loop());
                }
                Err(err) => anyhow::bail!("failed to initialize image manager: {err}"),
            }
        }

        // `NewContainerLogManager` (kubelet.go:714-725), then
        // `kl.containerLogManager.Start(ctx)` (kubelet.go:1759): started only
        // once the runtime is up, because it lists containers and asks the
        // runtime to reopen logs after rotation.
        if let Some(cfg) = self.container_log_config.clone() {
            let manager = crate::container_log_manager::new_container_log_manager(
                self.runtime.cri_client(),
                &cfg,
            )
            .map_err(|e| anyhow::anyhow!("failed to initialize container log manager: {e:#}"))?;
            if self.container_log_manager.set(manager.clone()).is_ok() {
                manager.start();
            }
        }

        // Channel for watch events to trigger immediate pod syncs
        let (watch_tx, mut watch_rx) = mpsc::channel::<String>(256);

        // Start a background watch on pod changes to react immediately
        // instead of waiting for the next poll cycle
        let storage_clone = self.storage.clone();
        let node_name = self.node_name.clone();
        let watch_tx_clone = watch_tx.clone();
        let recently_deleted_clone = self.recently_deleted.clone();
        // The pod watch is the kubelet's apiserver config source
        // (`NewSourceApiserver`, pkg/kubelet/config/apiserver.go:37): it feeds
        // the pod manager before the pod's worker is woken.
        let watch_pod_cache = self.pod_cache.clone();
        let watch_cert_manager = self.pod_certificate_manager.clone();
        let watch_pod_states = self.pod_states.clone();
        let watch_grace_periods = self.grace_periods.clone();
        tokio::spawn(async move {
            let prefix = build_prefix("pods", None);
            loop {
                match storage_clone.watch(&prefix).await {
                    Ok(mut stream) => {
                        use futures::StreamExt;
                        while let Some(event) = stream.next().await {
                            match event {
                                Ok(
                                    WatchEvent::Added(key, value)
                                    | WatchEvent::Modified(key, value),
                                ) => {
                                    // Typed parse first: one pass yields both the nodeName
                                    // check and the pod the pod manager keeps.
                                    if let Ok(typed) = serde_json::from_str::<Pod>(&value) {
                                        let on_node = typed
                                            .spec
                                            .as_ref()
                                            .and_then(|s| s.node_name.as_deref())
                                            == Some(node_name.as_str());
                                        if on_node {
                                            // The pod manager first: a sync
                                            // that starts after the request
                                            // reads the new pod from it.
                                            watch_pod_cache.handle_pod_update(
                                                typed.clone(),
                                                watch_cert_manager.as_ref(),
                                            );
                                            record_pod_update_grace(
                                                &watch_pod_states,
                                                &watch_grace_periods,
                                                &typed,
                                            );
                                            let _ = watch_tx_clone.try_send(key);
                                        }
                                    // Parse to check nodeName reliably (avoid string matching on JSON)
                                    } else if let Ok(pod) =
                                        serde_json::from_str::<serde_json::Value>(&value)
                                    {
                                        let assigned_node =
                                            pod.pointer("/spec/nodeName").and_then(|v| v.as_str());
                                        if assigned_node == Some(&node_name) {
                                            let _ = watch_tx_clone.try_send(key);
                                        }
                                    }
                                }
                                Ok(WatchEvent::Deleted(key, prev_value)) => {
                                    // Only trigger for pods that were on our node
                                    if let Ok(pod) =
                                        serde_json::from_str::<serde_json::Value>(&prev_value)
                                    {
                                        let assigned_node =
                                            pod.pointer("/spec/nodeName").and_then(|v| v.as_str());
                                        if assigned_node == Some(&node_name) {
                                            // `HandlePodRemoves`: the pod manager forgets the
                                            // pod, so its worker sees it gone on the wake below.
                                            if let Some(uid) = pod
                                                .pointer("/metadata/uid")
                                                .and_then(|v| v.as_str())
                                            {
                                                watch_pod_cache.handle_pod_remove(
                                                    uid,
                                                    watch_cert_manager.as_ref(),
                                                );
                                                // Gone from the source: an orphan is torn down.
                                                watch_grace_periods.request_termination(uid);
                                            }
                                            // Cache the pod spec so orphan cleanup can run preStop hooks
                                            if let Some(pod_name) = pod
                                                .pointer("/metadata/name")
                                                .and_then(|v| v.as_str())
                                            {
                                                // Keyed "<namespace>/<name>": bare
                                                // names repeat across namespaces.
                                                let pod_ns = pod
                                                    .pointer("/metadata/namespace")
                                                    .and_then(|v| v.as_str())
                                                    .unwrap_or("default");
                                                let cached_pod =
                                                    serde_json::from_value::<Pod>(pod.clone()).ok();
                                                recently_deleted_clone.lock().unwrap().insert(
                                                    format!("{pod_ns}/{pod_name}"),
                                                    cached_pod,
                                                );
                                            }
                                            let _ = watch_tx_clone.try_send(key);
                                        }
                                    }
                                }
                                Err(e) => {
                                    debug!("Pod watch error: {}", e);
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Failed to start pod watch: {}", e);
                    }
                }
                // Reconnect after a brief pause
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // Full sync interval is the safety net — runs less frequently
        // The watch-triggered syncs handle the fast path
        let full_sync_interval = Duration::from_secs(self.sync_interval.as_secs().max(1));
        let mut full_sync_timer = tokio::time::interval(full_sync_interval);
        // File source poll: first tick fires immediately ("Read path
        // immediately to speed up startup", file.go:96), then every
        // fileCheckFrequency.
        let mut static_pod_timer = tokio::time::interval(self.static_pod_poll_interval());
        // URL source poll (`wait.Until(run, httpCheckFrequency)`, http.go:60):
        // first pass immediately, then every httpCheckFrequency.
        let mut static_pod_url_timer = tokio::time::interval(self.static_pod_url_poll_interval());
        // File source watch (`startWatch`, file.go:116): inotify events on the
        // manifest dir trigger an immediate pass; the timer above stays as the
        // resync / fallback.
        let (static_pod_watch_tx, mut static_pod_watch_rx) =
            tokio::sync::mpsc::channel(crate::static_pod_watch::EVENT_BUFFER_LEN);
        if let Some(dir) = &self.pod_manifest_path {
            // NewSourceFile: "requires a path without trailing /"
            let dir = std::path::PathBuf::from(dir.to_string_lossy().trim_end_matches('/'));
            tokio::spawn(crate::static_pod_watch::start_watch(
                dir,
                static_pod_watch_tx.clone(),
            ));
        }
        drop(static_pod_watch_tx);

        // Lease-based heartbeat in a SEPARATE task.
        // K8s kubelet uses Lease objects (coordination.k8s.io/v1) for heartbeats
        // since v1.14. The Lease is in the kube-node-lease namespace and is a
        // separate object from the Node, so updates NEVER conflict with node
        // status updates (no CAS conflicts).
        //
        // The node controller checks the Lease renewTime to determine if
        // the node is healthy. This is lightweight (just one field update)
        // and reliable (no competing writers).
        //
        // K8s ref: pkg/kubelet/util/nodelease.go, pkg/kubelet/kubelet.go:235
        {
            let lease_storage = self.heartbeat_storage.clone();
            let lease_node_name = self.node_name.clone();
            let lease_duration = self.node_lease_duration_seconds;
            tokio::spawn(async move {
                let lease_key = format!("/registry/leases/kube-node-lease/{}", lease_node_name);
                let node_key = build_key("nodes", None, &lease_node_name);
                let mut lease_timer =
                    tokio::time::interval(node_lease_renew_interval(lease_duration));

                // Ensure kube-node-lease namespace exists
                let ns_key = "/registry/namespaces/kube-node-lease";
                if lease_storage
                    .get::<serde_json::Value>(ns_key)
                    .await
                    .is_err()
                {
                    let ns = serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": {"name": "kube-node-lease"}
                    });
                    let _ = lease_storage.create(ns_key, &ns).await;
                }

                // Look up and cache the Node UID for OwnerReferences. Conformance
                // test [sig-node] NodeLease "should have OwnerReferences set"
                // requires every kubelet-managed Lease to carry an ownerRef
                // back to its Node. K8s ref:
                // pkg/kubelet/nodelease/controller.go — setOwnerFunc fetches the
                // node once and stamps the OwnerReference onto every Lease the
                // kubelet creates or repairs.
                //
                // The node UID is immutable after registration, so caching it
                // avoids a storage lookup on every 10s heartbeat. Retry a few
                // times in case the node CREATE hasn't been observed yet (e.g.
                // an etcd compaction or eventual-consistency window).
                let mut cached_node_uid: Option<String> = None;
                for attempt in 0..5 {
                    match lease_storage
                        .get::<kubernetes_rs_common::resources::Node>(&node_key)
                        .await
                    {
                        Ok(node) if !node.metadata.uid.is_empty() => {
                            cached_node_uid = Some(node.metadata.uid);
                            break;
                        }
                        Ok(_) => {
                            tracing::warn!(
                                "Lease heartbeat: node {} has empty UID on attempt {}",
                                lease_node_name,
                                attempt
                            );
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Lease heartbeat: failed to read node {} for ownerRef (attempt {}): {}",
                                lease_node_name,
                                attempt,
                                e
                            );
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                if cached_node_uid.is_none() {
                    tracing::warn!(
                        "Lease heartbeat: starting without cached node UID for {}; \
                         ownerReferences will be populated lazily once the node is readable",
                        lease_node_name
                    );
                }

                loop {
                    lease_timer.tick().await;
                    let now = chrono::Utc::now();

                    // Lazy-load the node UID if it wasn't available at startup.
                    if cached_node_uid.is_none() {
                        if let Ok(node) = lease_storage
                            .get::<kubernetes_rs_common::resources::Node>(&node_key)
                            .await
                        {
                            if !node.metadata.uid.is_empty() {
                                cached_node_uid = Some(node.metadata.uid);
                            }
                        }
                    }

                    // Try to update existing lease
                    match lease_storage
                        .get::<kubernetes_rs_common::resources::Lease>(&lease_key)
                        .await
                    {
                        Ok(mut lease) => {
                            renew_node_lease(&mut lease, lease_duration, now);
                            // Backfill ownerReferences if the existing lease was
                            // written by an earlier kubelet that didn't set them.
                            // Upstream kubelet's setOwnerFunc has the same
                            // self-heal behaviour so a controller restart fixes
                            // pre-existing leases without manual intervention.
                            if let Some(uid) = cached_node_uid.as_deref() {
                                Self::apply_node_lease_owner_ref(&mut lease, &lease_node_name, uid);
                            }
                            match lease_storage.update(&lease_key, &lease).await {
                                Ok(_) => {
                                    tracing::debug!(
                                        "Lease heartbeat: renewed for node {}",
                                        lease_node_name
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Lease heartbeat: update failed for {}: {}",
                                        lease_node_name,
                                        e
                                    );
                                }
                            }
                        }
                        Err(_) => {
                            // Lease doesn't exist — create it
                            let mut lease = kubernetes_rs_common::resources::Lease::new(
                                lease_node_name.clone(),
                                "kube-node-lease",
                            )
                            .with_spec(
                                kubernetes_rs_common::resources::LeaseSpec {
                                    holder_identity: Some(lease_node_name.clone()),
                                    lease_duration_seconds: Some(lease_duration),
                                    acquire_time: Some(now),
                                    renew_time: Some(now),
                                    lease_transitions: Some(0),
                                    preferred_holder: None,
                                    strategy: None,
                                },
                            );
                            if let Some(uid) = cached_node_uid.as_deref() {
                                Self::apply_node_lease_owner_ref(&mut lease, &lease_node_name, uid);
                            }
                            match lease_storage.create(&lease_key, &lease).await {
                                Ok(_) => {
                                    tracing::debug!(
                                        "Lease heartbeat: created lease for node {}",
                                        lease_node_name
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        "Lease heartbeat: create failed for {}: {}",
                                        lease_node_name,
                                        e
                                    );
                                }
                            }
                        }
                    }
                }
            });
        }

        self.start_threshold_notifiers();

        // The eviction manager's control loop (eviction_manager.go:209-222),
        // on its own schedule, not the node status one.
        {
            let kubelet = Arc::clone(self);
            tokio::spawn(async move {
                loop {
                    let evicted = kubelet.synchronize_eviction().await;
                    if evicted.is_empty() {
                        tokio::time::sleep(EVICTION_MONITORING_PERIOD).await;
                    } else {
                        kubelet.wait_for_pods_cleanup(&evicted).await;
                    }
                }
            });
        }

        // `syncLoopMonitor`'s companion: `kl.syncNodeStatus` runs on its own
        // goroutine upstream (`go wait.JitterUntil(kl.syncNodeStatus, ...)`,
        // kubelet.go:1852), not inside `syncLoop`, so the heartbeat keeps
        // reporting (and can report NotReady) while the loop below is skipping
        // iterations on runtime errors.
        {
            let hb_self = Arc::clone(self);
            tokio::spawn(async move {
                loop {
                    if let Err(e) = hb_self.update_node_status().await {
                        error!("Error updating node status: {}", e);
                    }
                    tokio::time::sleep(hb_self.jittered_node_status_interval()).await;
                }
            });
        }

        let mut runtime_error_backoff = SYNC_LOOP_RUNTIME_ERROR_BACKOFF_BASE;
        loop {
            // syncLoop (kubelet.go:2529-2537): skip the iteration, with an
            // exponential back-off, while the runtime reports errors.
            if self
                .skip_sync_on_runtime_errors(&mut runtime_error_backoff)
                .await
            {
                continue;
            }
            // `kl.syncLoopMonitor.Store(kl.clock.Now())` (kubelet.go:2539),
            // on entry to and exit from every iteration.
            self.sync_loop_monitor.store(std::time::Instant::now());
            tokio::select! {
                // Watch-triggered: a specific pod changed, signal its per-pod worker
                Some(key) = watch_rx.recv() => {
                    // Extract pod name and namespace from key
                    // Key format: /registry/pods/{namespace}/{name}
                    let parts: Vec<&str> = key.split('/').collect();
                    let pod_name = parts.last().unwrap_or(&"").to_string();
                    if pod_name.is_empty() { continue; }
                    let namespace = if parts.len() >= 2 {
                        parts[parts.len() - 2].to_string()
                    } else {
                        "default".to_string()
                    };

                    // Signal the per-pod worker if one exists (workers are
                    // keyed by the namespace-qualified full name)
                    let has_worker = {
                        let workers = self.pod_workers.lock().unwrap();
                        let worker_key = crate::static_pods::full_name(&pod_name, &namespace);
                        if let Some(tx) = workers.get(&worker_key) {
                            let _ = tx.try_send(());
                            true
                        } else {
                            false
                        }
                    };

                    // If no worker exists, start one
                    if !has_worker {
                        self.ensure_pod_worker(&namespace, &pod_name).await;
                    }
                }
                // Static pod file source (NewSourceFile, kubelet.go:384)
                _ = static_pod_timer.tick() => {
                    self.poll_static_pods().await;
                    if self.pod_manifest_path.is_some() {
                        if let Err(e) = self.sync_loop().await {
                            error!("Error in static pod sync: {}", e);
                        }
                    }
                }
                // Static pod URL source (NewSourceURL, kubelet.go:390)
                _ = static_pod_url_timer.tick(), if self.static_pod_url_source.is_some() => {
                    if self.poll_static_pod_url().await {
                        if let Err(e) = self.sync_loop().await {
                            error!("Error in static pod sync: {}", e);
                        }
                    }
                }
                Some(ev) = static_pod_watch_rx.recv() => {
                    // consumeWatchEvent (file.go): coalesce a burst, then
                    // re-list (see static_pod_watch module docs).
                    tracing::debug!(file = %ev.file_name.display(), kind = ?ev.event_type, "static pod manifest event");
                    while static_pod_watch_rx.try_recv().is_ok() {}
                    self.poll_static_pods().await;
                    if let Err(e) = self.sync_loop().await {
                        error!("Error in static pod sync: {}", e);
                    }
                }
                // Periodic full sync as safety net
                _ = full_sync_timer.tick() => {
                    // Timeout sync_loop to prevent blocking heartbeat.
                    // sync_loop is fire-and-forget so it should return in
                    // <100ms, but storage.list can be slow under load.
                    match tokio::time::timeout(
                        Duration::from_secs(5),
                        self.sync_loop(),
                    ).await {
                        Ok(Ok(())) => {},
                        Ok(Err(e)) => error!("Error in periodic sync: {}", e),
                        Err(_) => warn!("sync_loop timed out after 5s"),
                    }
                }
            }
        }
    }

    /// The head of `syncLoop`'s `for` (kubelet.go:2529-2535): while
    /// `runtimeState.runtimeErrors()` is set, log, sleep `*backoff` and double
    /// it up to the cap. Returns true when the iteration must be skipped. On
    /// success the back-off resets (kubelet.go:2537).
    pub async fn skip_sync_on_runtime_errors(&self, backoff: &mut Duration) -> bool {
        if let Some(err) = self.runtime_state.runtime_errors() {
            error!("Skipping pod synchronization: {err}");
            tokio::time::sleep(*backoff).await;
            *backoff = (*backoff * SYNC_LOOP_RUNTIME_ERROR_BACKOFF_FACTOR)
                .min(SYNC_LOOP_RUNTIME_ERROR_BACKOFF_MAX);
            return true;
        }
        *backoff = SYNC_LOOP_RUNTIME_ERROR_BACKOFF_BASE;
        false
    }

    /// Port of `updateRuntimeUp` (pkg/kubelet/kubelet.go:3113): poll the CRI
    /// `Status` RPC and record RuntimeReady/NetworkReady in `runtime_state`.
    pub async fn update_runtime_up(&self) {
        let status = self
            .runtime
            .runtime_status()
            .await
            .map_err(|e| e.to_string());
        self.runtime_state.update_from_status(status);
    }

    /// Port of `fastStatusUpdateOnce` (kubelet.go:3238-3252): retry
    /// `fast_node_status_update` every 100ms until it completes or
    /// `nodeReadyGracePeriod` (kubelet.go:157) expires.
    async fn fast_status_update_once(&self) {
        let start = std::time::Instant::now();
        loop {
            if self
                .fast_node_status_update(start.elapsed() >= NODE_READY_GRACE_PERIOD)
                .await
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Port of `fastNodeStatusUpdate` (kubelet_node_status.go:371-440).
    /// Returns true (completed) when the node is already Ready, when the
    /// status was pushed, or on timeout; completion arms
    /// `containerRuntimeReadyExpected` (:376-382).
    pub async fn fast_node_status_update(&self, timeout: bool) -> bool {
        let completed = self.fast_node_status_update_inner(timeout).await;
        if completed {
            self.runtime_state.set_container_runtime_ready_expected();
        }
        completed
    }

    async fn fast_node_status_update_inner(&self, timeout: bool) -> bool {
        if timeout {
            error!("Node not becoming ready in time after startup");
            return true;
        }
        let key = build_key("nodes", None, &self.node_name);
        let original: Node = match self.storage.get(&key).await {
            Ok(n) => n,
            Err(e) => {
                error!("Error getting the current node from lister: {e}");
                return false;
            }
        };
        let Some(status) = original.status.as_ref() else {
            error!("Node does not have NodeReady condition");
            return false;
        };
        let conditions = status.conditions.clone().unwrap_or_default();
        let Some(ready) = conditions.iter().find(|c| c.condition_type == "Ready") else {
            error!("Node does not have NodeReady condition");
            return false;
        };
        if ready.status == "True" {
            return true;
        }
        // In addition to the regular sync, get the runtime status earlier.
        self.update_runtime_up().await;
        let mut computed = conditions;
        crate::runtime_state::set_ready_condition(
            &mut computed,
            status.capacity.as_ref(),
            self.ready_errors(),
            chrono::Utc::now(),
            self.local_storage_capacity_isolation,
        );
        if !computed
            .iter()
            .any(|c| c.condition_type == "Ready" && c.status == "True")
        {
            return false;
        }
        info!("Fast updating node status as it just became ready");
        // patchNodeStatus failure falls back to the regular sync upstream
        // (:428-436); update_node_status re-reads the node itself.
        if let Err(e) = self.update_node_status().await {
            error!("Error updating node status, will retry with syncNodeStatus: {e}");
        }
        true
    }

    /// `kubeletVolumeHost.SetKubeletError` (pkg/kubelet/volume_host.go:122):
    /// the CSI plugin's way to keep the node NotReady until it is initialized.
    pub fn set_kubelet_error(&self, err: Option<String>) {
        self.runtime_state.set_storage_state(err);
    }

    /// Errors gating NodeReady (setters.go:491 runtime + network + storage).
    pub fn ready_errors(&self) -> Vec<String> {
        let mut errs = [
            self.runtime_state.runtime_errors(),
            self.runtime_state.network_errors(),
            self.runtime_state.storage_errors(),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        // `nodestatus.ReadyCondition(..., shutdownManager.ShutdownStatus, ...)`
        // (kubelet_node_status.go:694).
        if let Err(e) = self.shutdown_manager.lock().unwrap().shutdown_status() {
            errs.push(e);
        }
        errs
    }

    /// The `MachineInfo`, `VersionInfo` and `GoRuntime` setters of
    /// `setNodeStatus` (nodestatus/setters.go:194-428), run on every sync and
    /// at registration. Returns the new boot ID when it changed.
    fn set_machine_derived_status(&self, node: &mut Node) -> Option<String> {
        let info = &self.node_capacity_info;
        let status = node.status.get_or_insert_with(Default::default);
        let rebooted = crate::machine_info::set_machine_info(
            status,
            info,
            self.max_pods,
            self.pods_per_core,
            self.local_storage_capacity_isolation,
        );
        let version = match &info.root {
            Some(root) => crate::machine_info::read_version_info(root),
            None => info.version_info.clone(),
        };
        if let Some(node_info) = status.node_info.as_mut() {
            crate::machine_info::set_version_info(
                node_info,
                &version,
                &self.container_runtime_version,
                "v1.35.0-kubernetes-rs",
                "v1.35.0-kubernetes-rs",
            );
            crate::machine_info::set_go_runtime(node_info);
        }
        let reservation = self.node_allocatable_reservation(status);
        sync_allocatable_with_capacity(status, &reservation);
        rebooted
    }

    /// Node-allocatable reservation for this status sync (`nodeAllocatableReservationFunc`,
    /// cm/node_container_manager_linux.go:278-297). Read once per sync; the
    /// eviction-manager lock is released before the status is modified.
    fn node_allocatable_reservation(
        &self,
        status: &kubernetes_rs_common::resources::NodeStatus,
    ) -> HashMap<String, kubernetes_rs_common::quantity::Quantity> {
        let capacity = status.capacity.clone().unwrap_or_default();
        let manager = self.eviction_manager.lock().unwrap();
        crate::reservation::node_allocatable_reservation(
            &manager.thresholds,
            &capacity,
            self.system_reserved.as_ref(),
            self.kube_reserved.as_ref(),
        )
    }

    /// The `PossibleMemoryBackedVolumesOnDisk` warning of
    /// `NewContainerManager` (`container_manager_linux.go:226-232`), for a
    /// node with swap on whose tmpfs lacks `noswap`.
    pub async fn record_memory_backed_volumes_on_disk(&self) {
        self.record_node_event(
            kubernetes_rs_common::resources::EventType::Warning,
            "PossibleMemoryBackedVolumesOnDisk",
            "The tmpfs noswap option is not supported. Memory-backed volumes (e.g. secrets, emptyDirs, etc.) \
             might be swapped to disk and should no longer be considered secure.",
        )
        .await;
    }

    /// `recordEvent` (`kubelet_node_status.go`): an event on this node.
    async fn record_node_event(
        &self,
        event_type: kubernetes_rs_common::resources::EventType,
        reason: &str,
        message: &str,
    ) {
        let node_ref = kubernetes_rs_common::resources::ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Node".to_string()),
            name: Some(self.node_name.clone()),
            namespace: Some(String::new()),
            ..Default::default()
        };
        crate::volume_plugins::util::node_expander::record_event(
            &self.node_event_recorder,
            &node_ref,
            Some(&self.node_name),
            event_type,
            reason,
            message,
        )
        .await;
    }

    /// `BirthCry` (`kubelet.go:3165-3168`).
    pub async fn birth_cry(&self) {
        self.record_node_event(
            kubernetes_rs_common::resources::EventType::Normal,
            "Starting",
            "Starting kubelet.",
        )
        .await;
    }

    /// `cgroupVersionCheck` (kubelet_linux.go:33-53): the `cgroup_version`
    /// metric, a node event on cgroup v1, and on v2 the root `cpu.stat`.
    pub async fn cgroup_version_check(
        &self,
        cgroup2: bool,
        cgroup_root: &std::path::Path,
    ) -> Result<(), &'static str> {
        crate::server_metrics::CGROUP_VERSION.set(if cgroup2 { 2.0 } else { 1.0 });
        if !cgroup2 {
            self.record_node_event(
                kubernetes_rs_common::resources::EventType::Warning,
                "CgroupV1",
                CGROUP_V1_DEPRECATED_WARNING,
            )
            .await;
            return Err(CGROUP_V1_DEPRECATED_WARNING);
        }
        // `os.IsNotExist`: any other stat error is not a missing file.
        if std::fs::metadata(cgroup_root.join("cpu.stat"))
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            return Err(CGROUP_V2_KERNEL_WARNING);
        }
        Ok(())
    }

    /// `recordNodeSchedulableEvent` (`kubelet_node_status.go:649-662`).
    async fn record_node_schedulable_event(&self, node: &Node) {
        let unschedulable = node
            .spec
            .as_ref()
            .and_then(|s| s.unschedulable)
            .unwrap_or(false);
        if self
            .last_node_unschedulable
            .swap(unschedulable, std::sync::atomic::Ordering::SeqCst)
            == unschedulable
        {
            return;
        }
        let event = if unschedulable {
            "NodeNotSchedulable"
        } else {
            "NodeSchedulable"
        };
        crate::runtime_state::record_node_status_event(
            &self.node_event_recorder,
            &self.node_name,
            event,
        )
        .await;
    }

    /// `rebootEvent.Do(recordEventFunc(Warning, NodeRebooted, ...))`
    /// (setters.go:243-253): at most one event per process.
    async fn record_node_rebooted(&self, boot_id: &str) {
        if self
            .reboot_event_recorded
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        self.record_node_event(
            kubernetes_rs_common::resources::EventType::Warning,
            "Rebooted",
            &format!(
                "Node {} has been rebooted, boot id: {boot_id}",
                self.node_name
            ),
        )
        .await;
    }

    /// `initialNode` (kubelet_node_status.go:301-364): the Node the kubelet
    /// registers with, ending in `setNodeStatus`. Also the fallback of
    /// `getNodeAnyWay` (kubelet_getters.go:301).
    fn initial_node(&self) -> Node {
        let mut node = Node::new(&self.node_name);

        // Set default node labels matching K8s kubelet initialNode()
        // See: pkg/kubelet/kubelet_node_status.go:initialNode()
        node.metadata.labels = Some(apply_node_labels(
            default_node_labels(&self.hostname),
            &self.node_labels,
        ));

        // Set node spec to mark it as schedulable
        node.spec = Some(NodeSpec {
            pod_cidr: None,
            pod_cidrs: None,
            // kubelet_node_status.go:364-366.
            provider_id: self.provider_id.clone(),
            unschedulable: Some(false),
            // initialNode (kubelet_node_status.go:323-333): an external cloud
            // provider's CCM removes this taint once it initialises the node.
            taints: build_registration_taints(
                self.external_cloud_provider,
                &self.register_with_taints,
            ),
            ..Default::default()
        });

        // Set node status. Capacity, allocatable and nodeInfo come from the
        // machine-info setters below (setNodeStatus), then the Ready
        // condition reads the resulting capacity.
        node.status = Some(NodeStatus {
            capacity: None,
            allocatable: None,
            conditions: None,
            // Filled by the NodeAddress setter below (setNodeStatus).
            addresses: None,
            node_info: None,
            images: None,
            volumes_in_use: None,
            volumes_attached: None,
            // Advertise the port the kubelet API server actually listens on
            // (the --port flag), so the api-server proxies log/exec/
            // metrics to the right port. Every node uses the standard 10250
            // (separate network namespaces, no clash); advertising the actual
            // bind port — rather than hardcoding 10250 — keeps the two in sync
            // if a future topology overrides it. The conformance framework
            // hardcodes <node>:10250, so the bind port must stay 10250.
            // See: pkg/kubelet/kubelet.go:505 — DaemonEndpoints{KubeletEndpoint{Port: kubeCfg.Port}}
            daemon_endpoints: Some(kubernetes_rs_common::resources::NodeDaemonEndpoints {
                kubelet_endpoint: Some(kubernetes_rs_common::resources::DaemonEndpoint {
                    port: self.metrics_port as i32,
                }),
            }),
            config: None,
            features: None,
            runtime_handlers: None,
            declared_features: self.declared_features.clone(),
            ..Default::default()
        });

        self.set_machine_derived_status(&mut node);
        if let Some(status) = node.status.as_mut() {
            let capacity = status.capacity.clone();
            let mut conditions = Vec::new();
            crate::runtime_state::set_ready_condition(
                &mut conditions,
                capacity.as_ref(),
                self.ready_errors(),
                chrono::Utc::now(),
                self.local_storage_capacity_isolation,
            );
            status.conditions = Some(conditions);
        }

        // initialNode ends with `kl.setNodeStatus(ctx, node)` (:361): run the
        // NodeAddress setter so the Node is created with its addresses and
        // (external provider) the provided-node-ip annotation.
        self.run_node_address_setter(&mut node);
        // setNodeStatus also runs the NodeFeatures and RuntimeHandlers setters
        // (kubelet_node_status.go:685-686).
        crate::node_status::set_runtime_handlers(&mut node, &self.runtime_state.runtime_handlers());
        crate::node_status::set_node_features(&mut node, self.runtime_state.runtime_features());
        node
    }

    pub async fn register_node(&self) -> Result<()> {
        // `if kl.registerNode { kl.registerWithAPIServer() }`
        // (kubelet_node_status.go:463).
        if !self.register_node {
            return Ok(());
        }
        info!("Registering node: {}", self.node_name);

        let node = self.initial_node();

        let key = build_key("nodes", None, &self.node_name);

        // Debug: log what we're trying to store
        let node_json = serde_json::to_string_pretty(&node)
            .unwrap_or_else(|_| "failed to serialize".to_string());
        debug!("Registering node with spec: {}", node_json);

        // Try to create, if it exists, update it. `create`/`update` carry the
        // node spec + labels; the node STATUS (addresses, capacity, Ready
        // condition) is written separately via update_status because a full
        // create/PUT strips `.status` through the api-server (storage mode is
        // unaffected — its update_status grafts the same status).
        match self.storage.create(&key, &node).await {
            Ok(_) => info!("Node registered successfully"),
            Err(kubernetes_rs_common::Error::AlreadyExists(_)) => {
                // Kubelet restart: the Node object already exists. Re-GET it to
                // carry its current resourceVersion + UID, then graft our
                // labels/spec onto the fresh object before updating. PUTting the
                // freshly-built `node` (no resourceVersion/UID) is rejected by a
                // strict vanilla api-server with a 409 precondition failure
                // (#1638). Mirrors upstream `tryRegisterWithApiServer`'s
                // "node already exists → reconcile onto the existing object" path
                // (pkg/kubelet/kubelet_node_status.go).
                let mut existing: Node = self.storage.get(&key).await?;
                reconcile_existing_node(&mut existing, &node);
                self.storage.update(&key, &existing).await?;
                info!("Node updated successfully");
                // Keep the existing status (tryRegisterWithAPIServer
                // :121-137); the next status sync refreshes it against the
                // previous values, which is what detects a reboot.
                let mut existing: Node = self.storage.get(&key).await?;
                if reconcile_existing_node_status(&mut existing, &node) {
                    self.storage.update_status(&key, &existing).await?;
                }
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }
        self.storage.update_status(&key, &node).await?;

        Ok(())
    }

    /// `net.LookupIP(node.Name)` (setters.go:170); the error is discarded
    /// (`addrs, _ = net.LookupIP(node.Name)`).
    pub fn lookup_node_ips(name: &str) -> Vec<std::net::IpAddr> {
        std::net::ToSocketAddrs::to_socket_addrs(&(name, 0u16))
            .map(|a| a.map(|s| s.ip()).collect())
            .unwrap_or_default()
    }

    /// `resolveAddressFunc` = `netutils.ResolveBindAddress`
    /// (apimachinery util/net/interface.go:468-483).
    fn resolve_node_ip(node_ip: Option<std::net::IpAddr>) -> Result<std::net::IpAddr, String> {
        crate::node_ip::net_interface::resolve_bind_address(node_ip).map_err(|e| e.to_string())
    }

    /// `kl.GetNode()` / `kl.getNodeAnyWay()` (kubelet_getters.go:289-306), as
    /// far as the node's addresses go: the last-observed node, else
    /// `initialNode` (kubelet_node_status.go:301-364), which runs
    /// `setNodeStatus` and with it the `NodeAddress` setter.
    fn get_node_addresses_any_way(&self) -> Vec<NodeAddress> {
        if let Some(observed) = self.observed_addresses.lock().unwrap().clone() {
            return observed;
        }
        let mut node = Node::new(&self.node_name);
        if let Err(e) = self.set_node_address(&mut node) {
            error!(
                "Failed to set some node status fields: {e} (node {})",
                self.node_name
            );
        }
        node.status.and_then(|s| s.addresses).unwrap_or_default()
    }

    /// `kl.getHostIPsAnyWay()` (kubelet_getters.go:318-326):
    /// `utilnode.GetNodeHostIPs(kl.getNodeAnyWay())`.
    pub fn get_host_ips_any_way(&self) -> Result<Vec<std::net::IpAddr>, String> {
        crate::node_ip::get_node_host_ips(&self.get_node_addresses_any_way())
    }

    /// Refresh the host-IP handle read by the CRI runtime.
    fn publish_host_ips(&self) {
        let ips = self
            .get_host_ips_any_way()
            .map(|ips| ips.iter().map(|ip| ip.to_string()).collect())
            .unwrap_or_default();
        *self.host_ips.lock().unwrap() = ips;
    }

    /// Pod `status.hostIP` / `status.hostIPs` from `getHostIPsAnyWay`
    /// (kubelet_pods.go:2005-2024): on error "Cannot get host IPs" is logged
    /// (V(4)) and both stay unset.
    pub fn host_ip_fields(&self) -> HostIpFields {
        match self.get_host_ips_any_way() {
            Ok(host_ips) => (
                Some(host_ips[0].to_string()),
                Some(
                    host_ips
                        .iter()
                        .map(|ip| kubernetes_rs_common::resources::pod::HostIP {
                            ip: ip.to_string(),
                        })
                        .collect(),
                ),
            ),
            Err(e) => {
                debug!("Cannot get host IPs: {e}");
                (None, None)
            }
        }
    }

    /// The host-IP block at the end of `generateAPIPodStatus`
    /// (kubelet_pods.go:2005-2040): sets HostIP/HostIPs, lets hostNetwork pods
    /// inherit the node IPs as PodIPs, and records `HostIPsIPFamilyMismatch`.
    async fn apply_host_ips_to_pod(&self, pod: &mut Pod) {
        let host_network = pod.spec.as_ref().and_then(|s| s.host_network) == Some(true);
        let Some(status) = pod.status.as_mut() else {
            return;
        };
        match self.get_host_ips_any_way() {
            Ok(host_ips) => {
                if let Some(msg) = crate::node_ip::apply_host_ips(host_network, status, &host_ips) {
                    self.runtime
                        .emit_event(
                            pod,
                            None,
                            "HostIPsIPFamilyMismatch",
                            kubernetes_rs_common::resources::EventType::Warning,
                            &msg,
                        )
                        .await;
                }
            }
            Err(e) => debug!("Cannot get host IPs: {e}"),
        }
    }

    /// `nodestatus.NodeAddress(kl.nodeIPs, kl.nodeIPValidator, kl.hostname,
    /// kl.externalCloudProvider, utilnet.ResolveBindAddress)` applied to
    /// `node` (kubelet_node_status.go:678).
    fn set_node_address(&self, node: &mut Node) -> Result<(), String> {
        crate::node_ip::set_node_address(
            node,
            &self.node_ips,
            &*self.node_ip_validator,
            &self.hostname,
            self.external_cloud_provider,
            &Self::lookup_node_ips,
            &Self::resolve_node_ip,
        )
    }

    /// One `setNodeStatus` pass of the NodeAddress setter
    /// (kubelet_node_status.go:661-670): an error is logged and the node is
    /// left as the setter left it. Afterwards the observed-node cache that
    /// backs `getHostIPsAnyWay` follows the node's addresses.
    fn run_node_address_setter(&self, node: &mut Node) {
        if let Err(e) = self.set_node_address(node) {
            error!(
                "Failed to set some node status fields: {e} (node {})",
                node.metadata.name
            );
        }
        *self.observed_addresses.lock().unwrap() = Some(
            node.status
                .as_ref()
                .and_then(|s| s.addresses.clone())
                .unwrap_or_default(),
        );
        self.publish_host_ips();
    }

    /// `updatePodCIDR` (pkg/kubelet/kubelet_network.go:30-50): hand `cidr` to
    /// the runtime when it differs from the last value, remembering it in the
    /// runtime state. Like upstream's `(bool, error)`, the flag says whether
    /// the pod CIDR changed and is `true` even when the runtime update fails
    /// ("it is better to be on the safe side to still return true here").
    pub async fn update_pod_cidr(&self, cidr: &str) -> (bool, Result<()>) {
        let _guard = self.update_pod_cidr_mux.lock().await;
        let current = self.runtime_state.pod_cidr();
        if current == cidr {
            return (false, Ok(()));
        }
        // kubelet -> generic runtime -> runtime shim -> network plugin.
        if let Err(e) = self.runtime.update_pod_cidr(cidr).await {
            return (true, Err(anyhow::anyhow!("failed to update pod CIDR: {e}")));
        }
        info!(original = %current, new = %cidr, "Updating Pod CIDR");
        self.runtime_state.set_pod_cidr(cidr);
        (true, Ok(()))
    }

    pub async fn update_node_status(&self) -> Result<()> {
        debug!("Updating node status");

        let key = build_key("nodes", None, &self.node_name);
        // `tryUpdateNodeStatus` reads and patches the node through the
        // heartbeat client (kubelet_node_status.go: `kl.heartbeatClient`).
        let mut node: Node = self.heartbeat_storage.get(&key).await?;

        // `updateNode` (kubelet_node_status.go:544-558): Pod CIDR could have
        // been updated before, so `spec.podCIDR` alone is not enough.
        let mut pod_cidr_changed = false;
        if let Some(cidrs) = node
            .spec
            .as_ref()
            .and_then(|s| s.pod_cidrs.as_ref())
            .filter(|c| !c.is_empty())
        {
            let (changed, result) = self.update_pod_cidr(&cidrs.join(",")).await;
            pod_cidr_changed = changed;
            if let Err(err) = result {
                error!(%err, "Error updating pod CIDR");
            }
        }
        // `originalNode` of tryUpdateNodeStatus: change detection compares
        // against it (kubelet_node_status.go:483-531).
        let original_node = node.clone();

        // One of upstream's `setNodeStatusFuncs`.
        self.record_node_schedulable_event(&node).await;

        // The pressure conditions report what the eviction manager's last
        // `synchronize` observed (`IsUnderMemoryPressure` and friends).
        {
            let eviction_manager = self.eviction_manager.lock().unwrap();
            let signals: Vec<EvictionSignal> = eviction_manager
                .last_pressure_signals
                .iter()
                .copied()
                .collect();
            eviction_manager.update_node_conditions(&mut node, &signals)?;
        }

        // Ensure default node labels are always set (K8s kubelet updateDefaultLabels)
        update_default_labels(
            &default_node_labels(&self.hostname),
            &mut node.metadata.labels,
        );

        // `nodestatus.MachineInfo`, `VersionInfo` and `GoRuntime` run on every
        // sync (kubelet_node_status.go:678-682), not only when fields are
        // missing: a restarted kubelet publishes its fresh machine values.
        if let Some(boot_id) = self.set_machine_derived_status(&mut node) {
            self.record_node_rebooted(&boot_id).await;
        }

        // setNodeStatus runs `nodestatus.NodeAddress` on EVERY sync
        // (kubelet_node_status.go:661-670, 678): it re-resolves the addresses,
        // maintains the provided-node-ip annotation and, with an external
        // cloud provider, leaves provider-set addresses alone.
        self.run_node_address_setter(&mut node);

        // `nodestatus.RuntimeHandlers` and `nodestatus.NodeFeatures`
        // (kubelet_node_status.go:685-686), from the CRI Status response.
        crate::node_status::set_runtime_handlers(&mut node, &self.runtime_state.runtime_handlers());
        crate::node_status::set_node_features(&mut node, self.runtime_state.runtime_features());

        // The end of `setNodeStatus` (kubelet_node_status.go:675-677).
        if let (Some(declared), Some(status)) = (&self.declared_features, node.status.as_mut()) {
            status.declared_features = Some(declared.clone());
        }

        // `nodestatus.Images(kl.nodeStatusMaxImages, kl.imageManager.GetImageList)`
        // (kubelet_node_status.go:683): publish the image cache.
        if let Some(mgr) = self.image_gc_manager.get() {
            if let Err(err) = crate::node_status::set_images(
                &mut node,
                self.node_status_max_images,
                mgr.get_image_list(),
            ) {
                warn!(%err, "Failed to set some node status fields");
            }
        }

        // Allocatable follows capacity on every sync, extended resources
        // included (nodestatus/setters.go MachineInfo, :292-316): capacity
        // minus the node-allocatable reservation, clamped at zero. The
        // reservation is the eviction manager's hard-threshold reservation
        // (cm/helpers.go hardEvictionReservation); `--system-reserved`/
        // `--kube-reserved` are not implemented yet. A client that adds an
        // extended resource to `status.capacity` relies on this to see it
        // become schedulable.
        if let Some(status) = node.status.as_mut() {
            let reservation = self.node_allocatable_reservation(status);
            sync_allocatable_with_capacity(status, &reservation);
            if let Some(a) = &status.allocatable {
                *self
                    .node_allocatable
                    .write()
                    .unwrap_or_else(|e| e.into_inner()) = a.clone();
            }
        }

        // Re-ensure the kubelet endpoint port on EVERY heartbeat, not only at
        // registration. `status.daemonEndpoints.kubeletEndpoint.Port` is read by
        // the e2e metrics grabber and the api-server log/exec/metrics proxy; it
        // was previously set only in register_node, so once a status
        // round-trip dropped it nothing re-added it (unlike capacity /
        // conditions / addresses, which are re-ensured above) — leaving it
        // null and producing "Invalid Kubelet port 0". Upstream's setNodeStatus
        // sets DaemonEndpoints on every sync; mirror that.
        if let Some(ref mut status) = node.status {
            let current_port = status
                .daemon_endpoints
                .as_ref()
                .and_then(|d| d.kubelet_endpoint.as_ref())
                .map(|e| e.port)
                .unwrap_or(0);
            if current_port != self.metrics_port as i32 {
                status.daemon_endpoints =
                    Some(kubernetes_rs_common::resources::NodeDaemonEndpoints {
                        kubelet_endpoint: Some(kubernetes_rs_common::resources::DaemonEndpoint {
                            port: self.metrics_port as i32,
                        }),
                    });
            }
        }

        // NodeReady is composed from runtime health, never asserted
        // (nodestatus.ReadyCondition, setters.go:469).
        let ready_errs = self.ready_errors();
        let mut ready_event = None;
        if let Some(ref mut status) = node.status {
            let capacity = status.capacity.clone();
            let conditions = status.conditions.get_or_insert_with(Vec::new);
            let was_ready = conditions
                .iter()
                .find(|c| c.condition_type == "Ready")
                .map(|c| c.status.clone());
            let update = crate::runtime_state::set_ready_condition(
                conditions,
                capacity.as_ref(),
                ready_errs,
                chrono::Utc::now(),
                self.local_storage_capacity_isolation,
            );
            if update.changed && was_ready.as_deref() != Some("True") {
                info!("Node Ready condition changed (was {was_ready:?})");
            }
            ready_event = update.event;
        }
        if let Some(event) = ready_event {
            // recordEventFunc (setters.go:540-548): NodeReady / NodeNotReady.
            crate::runtime_state::record_node_status_event(
                &self.node_event_recorder,
                &self.node_name,
                event,
            )
            .await;
        }

        // tryUpdateNodeStatus (kubelet_node_status.go:483-531): write only if
        // the status changed (heartbeat timestamps ignored) or
        // nodeStatusReportFrequency (+ delayAfterNodeStatusChange) elapsed.
        // The node-heartbeat Lease keeps the node Ready in between.
        // `changed := podCIDRChanged || nodeStatusHasChanged(..) ||
        // areRequiredLabelsNotPresent` (kubelet_node_status.go:581).
        let changed = pod_cidr_changed
            || crate::node_status::node_status_has_changed(
                original_node.status.as_ref(),
                node.status.as_ref(),
            )
            || original_node.metadata.labels != node.metadata.labels;
        let should_write = {
            let mut st = self.status_report_state.lock().unwrap();
            let expired = crate::node_status::is_update_status_period_expired(
                st.last_report,
                std::time::Instant::now(),
                self.node_status_report_frequency,
                st.delay_secs,
            );
            let should_write = changed || expired;
            if should_write {
                // Fresh random delay on change or first report; fixed
                // interval after a purely periodic one (:517-527).
                st.delay_secs = if changed || st.last_report.is_none() {
                    crate::node_status::calculate_delay_secs(
                        self.node_status_report_frequency,
                        crate::node_status::rand_unit(),
                    )
                } else {
                    0.0
                };
            }
            should_write
        };

        if should_write {
            // patchNodeStatus (kubelet_node_status.go:564-568) ->
            // nodeutil.PatchNodeStatus (component-helpers/node/util/status.go
            // :33-44): a strategic-merge PATCH of the /status subresource
            // carrying only the delta against `original_node`, not a full
            // status PUT. Direct (non-API) backends apply the delta onto the
            // current object (see Storage::patch_status_strategic_merge).
            let patch = crate::node_status::prepare_patch_for_node_status(&original_node, &node)
                .map_err(|e| anyhow::anyhow!("failed to patch status for node: {e}"))?;
            // strategicPatchObject builds the patch schema from the REST
            // scope's kind; a typed object read back from storage may carry
            // no TypeMeta, so name it here (no schema-less merge-key guess).
            node.type_meta = kubernetes_rs_common::types::TypeMeta {
                kind: "Node".to_string(),
                api_version: "v1".to_string(),
            };
            let _: Node = self
                .heartbeat_storage
                .patch_status_strategic_merge(&key, &patch, &node)
                .await?;
            self.status_report_state.lock().unwrap().last_report = Some(std::time::Instant::now());
        }

        Ok(())
    }

    /// `managerImpl.synchronize` (eviction_manager.go:248-446): one eviction
    /// pass over one stats snapshot, which also re-arms the memcg thresholds.
    /// Run by the control loop and by a crossed threshold.
    pub async fn synchronize_eviction(&self) -> Vec<Pod> {
        // Get current node resource statistics via upstream-parity statvfs.
        let node_stats = self.observe_node_stats().await;
        self.update_thresholds(node_stats.memory_total_bytes);
        self.eviction_manager
            .lock()
            .unwrap()
            .check_eviction_needed(&node_stats);

        // (eviction_manager.go:363-368): pods over their local storage limits
        // go first, whatever the node's pressure; after such an eviction the
        // node thresholds wait for the next pass.
        let evicted = self
            .local_storage_eviction(node_stats.imagefs.is_some())
            .await
            .unwrap_or_else(|e| {
                error!("Error handling local storage eviction: {}", e);
                Vec::new()
            });
        if !evicted.is_empty() {
            return evicted;
        }

        // Only thresholds met now evict; a condition held by the transition
        // period does not.
        let signals = self
            .eviction_manager
            .lock()
            .unwrap()
            .eviction_signals()
            .to_vec();
        if signals.is_empty() {
            return Vec::new();
        }
        match self.handle_eviction(&signals).await {
            Ok(pod) => pod.into_iter().collect(),
            Err(e) => {
                error!("Error handling eviction: {}", e);
                Vec::new()
            }
        }
    }

    /// `managerImpl.waitForPodsCleanup` (eviction_manager.go:448-470): poll
    /// every `podCleanupPollFreq` until every evicted pod is cleaned up, for at
    /// most `podCleanupTimeout`.
    pub async fn wait_for_pods_cleanup(&self, pods: &[Pod]) {
        let cleaned = async {
            loop {
                tokio::time::sleep(POD_CLEANUP_POLL_FREQ).await;
                let mut all = true;
                for pod in pods {
                    if !self.pod_cleaned_up(pod) {
                        all = false;
                        break;
                    }
                }
                if all {
                    return;
                }
            }
        };
        if tokio::time::timeout(POD_CLEANUP_TIMEOUT, cleaned)
            .await
            .is_err()
        {
            info!("Eviction manager: timed out waiting for pods to be cleaned up");
        }
    }

    /// `PodIsFinished` (kubelet_pods.go:1131): `podWorkers.ShouldPodBeFinished`
    /// (pod_workers.go:662-671). A pod without a worker status is finished
    /// once all pods are synced.
    fn pod_cleaned_up(&self, pod: &Pod) -> bool {
        let state = known_pod_state(
            &pod.metadata.uid,
            &self.pod_states.lock().unwrap(),
            &self.worker_uids.lock().unwrap(),
            |key| self.pod_workers.lock().unwrap().contains_key(key),
        );
        match state {
            Some(PodWorkerState::TerminatedPod) => true,
            Some(PodWorkerState::SyncPod | PodWorkerState::TerminatingPod) => false,
            None => self.pods_synced.load(Ordering::SeqCst),
        }
    }

    async fn sync_loop(self: &Arc<Self>) -> Result<()> {
        debug!("Running sync loop for node: {}", self.node_name);

        // Get all pods — used for both node-pod filtering and orphan cleanup
        let all_pods_prefix = build_prefix("pods", None);
        let all_pods: Vec<Pod> = self.storage.list(&all_pods_prefix).await?;

        // Static pods: the file source is polled on its own ticker
        // (`fileCheckFrequency`, see `poll_static_pods` / `run`); the sync
        // loop consumes the last published set.
        let static_pods: Vec<Pod> = self.static_pods.lock().unwrap().values().cloned().collect();

        let node_pods: Vec<Pod> =
            crate::static_pods::merge_node_pods(&all_pods, static_pods, &self.node_name);

        debug!("Found {} pods assigned to this node", node_pods.len());

        // HandlePodAdditions / HandlePodRemoves: TrackPod / ForgetPod for pods
        // that arrived on / left the node (kubelet.go:2729, :2948).
        self.pod_cache
            .reconcile(&node_pods, self.pod_certificate_manager.as_ref());
        // The allocation manager's side of `HandlePodAdditions` /
        // `HandlePodUpdates` / `HandlePodRemoves` (kubelet.go:2761-2830, :2973),
        // for every change the list above and the pod watch fed the cache.
        let delta = self.pod_cache.take_delta();
        for removed in &delta.removed {
            // A removal the watch missed.
            self.grace_periods
                .request_termination(&removed.metadata.uid);
            self.admitted_pods
                .lock()
                .unwrap()
                .remove(&removed.metadata.uid);
            self.rejected_pods
                .lock()
                .unwrap()
                .remove(&removed.metadata.uid);
        }
        self.resize.handle_delta(&delta).await;

        // Ensure per-pod workers exist for all assigned pods and signal them.
        // K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop (long-lived)
        for pod in &node_pods {
            let pod_name = &pod.metadata.name;
            let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
            // An update the watch missed.
            record_pod_update_grace(&self.pod_states, &self.grace_periods, pod);

            // Signal existing worker or create a new one. Workers are keyed
            // by the namespace-qualified full name (`GetPodFullName`), so
            // same-named pods of different namespaces get their own.
            let has_worker = {
                let workers = self.pod_workers.lock().unwrap();
                if let Some(tx) = workers.get(&crate::static_pods::pod_full_name(pod)) {
                    let _ = tx.try_send(());
                    true
                } else {
                    false
                }
            };

            if !has_worker {
                self.ensure_pod_worker(namespace, pod_name).await;
            }
        }

        // Clean up workers for pods that are no longer assigned to this node
        {
            let worker_names: Vec<String> =
                self.pod_workers.lock().unwrap().keys().cloned().collect();
            let pod_names: HashSet<String> = node_pods
                .iter()
                .map(crate::static_pods::pod_full_name)
                .collect();
            for name in worker_names {
                if !pod_names.contains(name.as_str()) {
                    // Pod no longer exists — remove worker (it will shut down on next recv)
                    self.pod_workers.lock().unwrap().remove(&name);
                }
            }
        }

        // Syncing is the per-pod workers' job alone (pod_workers.go
        // `podWorkerLoop`): the loop above has just signalled (or created) one
        // for every pod on the node. A second one-shot `sync_pod` task per pod
        // per pass duplicated every sync and serialized every pod to JSON for
        // the payload dump each time.
        // Pod sync tasks now run independently (fire-and-forget).
        // Error handling is in each spawned task above.
        // This matches K8s podWorkerLoop which runs independently per pod.

        // Clean up orphaned containers using the pod list we already fetched
        if let Err(e) = self
            .cleanup_orphaned_containers(&node_pods, &all_pods)
            .await
        {
            error!("Error cleaning up orphaned containers: {}", e);
        }

        // ...and the pod directories those containers left behind. Upstream
        // pairs the two in HandlePodCleanups, which calls
        // cleanupOrphanedPodDirs right after its container cleanup
        // (pkg/kubelet/kubelet_pods.go:1304). Running it on the sync loop rather
        // than at shutdown is what makes it survive a crash or a killed
        // teardown, which is when directories are most likely to be stranded.
        //
        // The live set is deliberately over-inclusive: a UID missing from it
        // would make a live pod look orphaned, so every pod we know about goes
        // in. A pod listed here that has no directory costs nothing.
        let live_pod_uids: std::collections::HashSet<String> = all_pods
            .iter()
            .chain(node_pods.iter())
            .map(|p| p.metadata.uid.clone())
            .filter(|uid| !uid.is_empty())
            .collect();
        // Volumes are unmounted by the volume manager's reconciler
        // (`unmountVolumes`, `unmountDetachDevices`), which refuses nothing
        // here: `cleanupOrphanedPodDirs` itself refuses to remove a pod
        // directory with a mounted volume (`kubelet_volumes.go:169`).
        self.runtime.cleanup_orphaned_pod_dirs(&live_pod_uids);
        // `probeManager.CleanupPods` (`kubelet_pods.go:1297`).
        self.runtime.retain_probe_states(&live_pod_uids);

        // `kl.allocationManager.RemoveOrphanedPods(allPodsByUID)` in
        // `HandlePodCleanups` (pkg/kubelet/kubelet_pods.go:1291), right after
        // `removeOrphanedPodStatuses`: drop the checkpointed allocation of
        // every UID that is no longer known (a pod deleted while the kubelet
        // was down), so it stops counting against admission and resize.
        self.resize.remove_orphans(&live_pod_uids);

        // `CleanupOrphanedPodUsernsAllocations(allPods, runningRuntimePods)`
        // (`kubelet_pods.go:1294-1297`).
        let uids: Vec<String> = live_pod_uids.iter().cloned().collect();
        self.runtime
            .cleanup_orphaned_userns_allocations(&uids)
            .await;

        // Garbage-collect terminal pods (Succeeded/Failed) from storage.
        // K8s has a terminated-pod-gc-threshold (default 12500) and the kubelet
        // periodically cleans up terminal pods. This prevents accumulation of
        // stale pod records that block namespace deletion.
        self.cleanup_terminal_pods(&node_pods).await;

        self.pods_synced.store(true, Ordering::SeqCst);

        Ok(())
    }

    /// Garbage-collect terminal pods (Succeeded/Failed) from storage.
    /// K8s has a terminated-pod-gc-threshold (default 12500) and the kubelet's
    /// In real K8s, the kubelet does NOT delete pods from the API server.
    /// Pod lifecycle is managed by the API server — pods are cleaned up by
    /// namespace deletion, GC (owner reference), or Job TTL controller.
    /// The kubelet only reports status changes.
    /// Previously this deleted Failed/Succeeded pods, which broke tests that
    /// need to observe terminal pod status (e.g., terminated reason check).
    async fn cleanup_terminal_pods(&self, _node_pods: &[Pod]) {
        // No-op: let the API server manage pod lifecycle.
    }

    /// Startup cleanup: remove all containers that don't correspond to pods
    /// in etcd. Runs once at kubelet startup before the main sync loop.
    /// K8s kubelet does this in syncLoopIteration → HandlePodCleanups.
    async fn startup_cleanup(&self) {
        info!("Running startup cleanup — removing stale containers from previous runs");

        // Get all pods from etcd
        let all_pods: Vec<Pod> = match self.storage.list("/registry/pods/").await {
            Ok(pods) => pods,
            Err(e) => {
                warn!("Failed to list pods for startup cleanup: {}", e);
                return;
            }
        };

        // (namespace, name) — a bare name would match a same-named pod in
        // another namespace and spare (or worse, remove) the wrong sandbox.
        let existing_pods: std::collections::HashSet<(String, String)> = all_pods
            .iter()
            .map(|p| {
                (
                    p.metadata.namespace.clone().unwrap_or_default(),
                    p.metadata.name.clone(),
                )
            })
            .collect();

        // Get all containers from Docker (including exited) so orphan cleanup
        // can remove stopped containers from deleted pods
        let running_pods = match self.runtime.list_all_pods().await {
            Ok(pods) => pods,
            Err(e) => {
                warn!("Failed to list pods for startup cleanup: {}", e);
                return;
            }
        };

        // Find orphans — present in the runtime but not in etcd
        let orphans: Vec<(String, String)> = running_pods
            .into_iter()
            .filter(|ns_name| !existing_pods.contains(ns_name))
            .collect();

        if orphans.is_empty() {
            info!("Startup cleanup: no stale containers found");
            return;
        }

        info!(
            "Startup cleanup: found {} stale containers, removing",
            orphans.len()
        );

        // Clean up in parallel (up to 10 concurrent) for fast startup
        let semaphore = Arc::new(tokio::sync::Semaphore::new(10));
        let mut handles = Vec::new();

        for (orphan_ns, orphan_name) in orphans {
            let runtime = self.runtime.clone();
            let sem = semaphore.clone();
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire().await;
                if let Err(e) = runtime.stop_and_remove_pod(&orphan_ns, &orphan_name).await {
                    warn!(
                        "Startup cleanup: failed to remove {}/{}: {}",
                        orphan_ns, orphan_name, e
                    );
                } else {
                    info!(
                        "Startup cleanup: removed stale container {}/{}",
                        orphan_ns, orphan_name
                    );
                }
            }));
        }

        for handle in handles {
            let _ = handle.await;
        }

        info!("Startup cleanup complete");
    }

    pub async fn cleanup_orphaned_containers(
        &self,
        _current_pods: &[Pod],
        all_existing_pods: &[Pod],
    ) -> Result<()> {
        debug!("Checking for orphaned containers");

        // Reuse the pod list already fetched by sync_loop to avoid a redundant etcd round-trip.
        // NOTE: Terminal+deleted pod container cleanup is handled by the container GC
        // (container_gc method), which runs independently every 60 seconds and removes
        // exited containers. This orphan cleanup only handles containers whose pods
        // have been fully removed from etcd.
        // Keyed on (namespace, name): a bare name matches same-named pods in
        // other namespaces, which either spares a real orphan or (worse, in the
        // cleanup below) kills a live pod.
        let existing_pods: std::collections::HashSet<(String, String)> = all_existing_pods
            .iter()
            .map(|p| {
                (
                    p.metadata.namespace.clone().unwrap_or_default(),
                    p.metadata.name.clone(),
                )
            })
            .collect();

        debug!("Found {} pods in etcd", existing_pods.len());

        // Get every pod the runtime knows (including exited) so orphan cleanup
        // removes stopped containers from deleted pods.
        let running_pods = self.runtime.list_all_pods().await?;
        debug!(
            "Found {} running pods in container runtime",
            running_pods.len()
        );

        // Check for orphaned pods — present in the container runtime but not
        // found in etcd.
        // K8s ref: pkg/kubelet/kubelet_pods.go:1270 — kills orphaned runtime
        // pods not in workingPods with a 1-second grace period.
        //
        // IMPORTANT: In a shared runtime, ALL kubelets see ALL containers.
        // We must not kill containers belonging to other nodes' pods.
        //
        // There is no separate "a pod worker still tracks this" check: pod_states
        // is keyed by pod UID, and an orphan is by definition absent from etcd, so
        // its UID is unknown here. (The previous check compared UID keys against
        // pod names and could never match.)
        for (running_ns, running_pod_name) in &running_pods {
            if existing_pods.contains(&(running_ns.clone(), running_pod_name.clone())) {
                continue; // Pod exists in etcd — not an orphan
            }
            let deleted_key = format!("{running_ns}/{running_pod_name}");
            // Fast path: if this pod was explicitly deleted (via watch event),
            // skip the grace period and clean up immediately.
            let cached_pod = self
                .recently_deleted
                .lock()
                .unwrap()
                .get(&deleted_key)
                .cloned()
                .flatten();
            let is_recently_deleted = cached_pod.is_some()
                || self
                    .recently_deleted
                    .lock()
                    .unwrap()
                    .contains_key(&deleted_key);
            if !is_recently_deleted {
                // Check container age — don't kill containers younger than 30s
                let container_age = self
                    .runtime
                    .get_container_age(running_ns, running_pod_name)
                    .await
                    .unwrap_or(std::time::Duration::from_secs(0));
                if container_age < std::time::Duration::from_secs(30) {
                    debug!(
                        "Skipping recently started orphan {} (age {:?})",
                        deleted_key, container_age
                    );
                    continue;
                }
            } else {
                // Remove from tracker — we're about to clean it up
                self.recently_deleted
                    .lock()
                    .unwrap()
                    .remove(deleted_key.as_str());
                info!(
                    "Fast-path cleanup for explicitly deleted pod {} — skipping grace period",
                    deleted_key
                );
            }
            // Re-check etcd before cleanup — a new pod with the same name may have
            // been created since we fetched the pod list at the start of sync_loop.
            // Without this check, we'd delete volumes that the new pod needs.
            let still_orphaned = {
                let fresh_pods: Vec<Pod> = self
                    .storage
                    .list("/registry/pods/")
                    .await
                    .unwrap_or_default();
                !fresh_pods.iter().any(|p| {
                    p.metadata.name == *running_pod_name
                        && p.metadata.namespace.as_deref().unwrap_or_default() == *running_ns
                })
            };
            if !still_orphaned {
                debug!(
                    "Pod {} was recreated in etcd — skipping cleanup",
                    deleted_key
                );
                continue;
            }

            info!(
                "Found orphaned pod {} - not in etcd, stopping and removing containers",
                deleted_key
            );
            // Stop orphaned containers. K8s HandlePodCleanups kills orphaned
            // runtime pods with a 1-second grace period. Container removal is
            // left to the container GC.
            // K8s ref: pkg/kubelet/kubelet_pods.go:1280
            if let Some(ref pod) = cached_pod {
                // If we have a cached pod spec, run preStop hooks
                // A removed pod the pod worker knows is killed with its own
                // effective grace period (pod_workers.go:925-931); the 1s
                // override is only for runtime pods unknown to it
                // (kubelet_pods.go:1415-1425), the branch below.
                let grace = self.grace_periods.effective(pod, None);
                match self.runtime.stop_pod_for(pod, grace).await {
                    Ok(()) => self.grace_periods.forget(&pod.metadata.uid),
                    Err(e) => warn!("Failed to stop orphaned pod {}: {}", deleted_key, e),
                }
            } else {
                // No cached spec — stop with 1s grace, no preStop hooks
                if let Err(e) = self
                    .runtime
                    .stop_pod_with_grace_period(running_ns, running_pod_name, 1)
                    .await
                {
                    warn!("Failed to stop orphaned pod {}: {}", deleted_key, e);
                }
            }
        }

        // Stale "created" containers and exited orphan containers are handled
        // by the container GC (garbage_collect_containers), which runs independently
        // every 60 seconds. K8s ref: pkg/kubelet/kuberuntime/kuberuntime_gc.go

        Ok(())
    }

    /// Container garbage collector — runs independently every 60 seconds.
    /// Matches K8s kuberuntime_gc.go behavior:
    /// 1. For deleted pods (not in etcd): remove ALL dead containers
    /// 2. For existing pods: keep at most 1 dead container per pod (for log access)
    /// 3. Remove orphaned pause containers (sandboxes) with no running app containers
    /// 4. Remove stale "created" containers that were never started
    ///
    /// K8s ref: pkg/kubelet/kuberuntime/kuberuntime_gc.go — GarbageCollect
    pub async fn container_gc(&self) {
        self.garbage_collect_containers(false).await;
    }

    /// `realContainerGC.DeleteAllUnusedContainers` (container_gc.go:85-88):
    /// the same policy with `evictNonDeletedPods`, so a pod whose runtime
    /// should be removed loses its dead containers and sandboxes too
    /// (kuberuntime_gc.go:236-244, :312-323). The eviction manager runs it
    /// under disk pressure.
    pub async fn delete_all_unused_containers(&self) {
        self.garbage_collect_containers(true).await;
    }

    async fn garbage_collect_containers(&self, evict_non_deleted_pods: bool) {
        // Snapshot before the pod list (see `pod_log_directories`).
        let log_dirs = self.runtime.pod_log_directories().unwrap_or_else(|e| {
            error!("Container GC: failed to read podLogsDirectory: {e}");
            Vec::new()
        });
        // `sourcesReady.AllReady()`: the sync loop has listed every pod and each
        // configured static pod source has delivered its set. Read before the
        // pods are collected, so a source that delivers meanwhile does not have
        // its pods taken for deleted ones.
        let all_sources_ready = self.pods_synced.load(Ordering::SeqCst)
            && (self.pod_manifest_path.is_none()
                || self.static_pod_file_delivered.load(Ordering::SeqCst))
            && (self.static_pod_url_source.is_none()
                || self.static_pod_url_delivered.load(Ordering::SeqCst));
        // The pod objects the sources hold, by UID. A failed list is NOT "no
        // pods exist" (#5560): nothing is evicted as removed then.
        let existing_pods: Option<HashMap<String, Pod>> =
            match self.storage.list::<Pod>("/registry/pods/").await {
                Ok(pods) => {
                    let mut by_uid: HashMap<String, Pod> = pods
                        .into_iter()
                        .map(|p| (p.metadata.uid.clone(), p))
                        .collect();
                    // Static pods are a source of their own (the file/URL sources).
                    by_uid.extend(
                        self.static_pods
                            .lock()
                            .unwrap()
                            .values()
                            .map(|p| (p.metadata.uid.clone(), p.clone())),
                    );
                    Some(by_uid)
                }
                Err(e) => {
                    warn!("Container GC: failed to list pods, not evicting removed pods: {e}");
                    None
                }
            };
        // `podStateProvider.ShouldPodContentBeRemoved`: a pod the workers do not
        // know is only removable once all sources are ready (`podsSynced`,
        // pod_workers.go:709-718).
        let worker_state = |uid: &str| {
            known_pod_state(
                uid,
                &self.pod_states.lock().unwrap(),
                &self.worker_uids.lock().unwrap(),
                |key| self.pod_workers.lock().unwrap().contains_key(key),
            )
        };
        let should_remove_content = |uid: &str| {
            let Some(pods) = existing_pods.as_ref() else {
                return false;
            };
            let state = worker_state(uid);
            (state.is_some() || all_sources_ready)
                && pod_content_removable(state.as_ref(), pods.get(uid))
        };
        // `ShouldPodRuntimeBeRemoved` (pod_workers.go:697-706), asked only for
        // `evictNonDeletedPods`.
        let should_remove_containers = |uid: &str| {
            if should_remove_content(uid) {
                return true;
            }
            let Some(pods) = existing_pods.as_ref().filter(|_| evict_non_deleted_pods) else {
                return false;
            };
            let state = worker_state(uid);
            (state.is_some() || all_sources_ready)
                && pod_runtime_removable(state.as_ref(), pods.get(uid))
        };

        match self
            .runtime
            .garbage_collect_containers(
                &self.container_gc_policy,
                all_sources_ready,
                should_remove_containers,
            )
            .await
        {
            Ok(removed) => {
                if removed > 0 {
                    info!("Container GC: removed {} dead/stale containers", removed);
                }
            }
            Err(e) => {
                error!("Container GC failed: {}", e);
                // `StartGarbageCollection` (`kubelet.go:1629-1631`).
                if !evict_non_deleted_pods {
                    self.record_node_event(
                        kubernetes_rs_common::resources::EventType::Warning,
                        "ContainerGCFailed",
                        &e.to_string(),
                    )
                    .await;
                }
            }
        }
        // `GarbageCollect` runs this whatever the two steps above returned.
        if all_sources_ready {
            self.runtime
                .evict_pod_logs_directories(&log_dirs, should_remove_content);
        }
        // `evictPodLogsDirectories` sweeps the symlinks whether or not all
        // sources are ready (kuberuntime_gc.go:354-397).
        self.runtime.remove_dead_container_log_symlinks().await;
    }

    /// Ensure a per-pod worker task exists for the given pod.
    /// K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop
    ///
    /// Each pod gets a persistent tokio task that:
    /// 1. Waits for a signal on its channel
    /// 2. Reads the latest pod state from storage
    /// 3. Calls sync_pod
    /// 4. Goes back to waiting
    ///
    /// The worker stays alive until the pod is deleted and cleaned up.
    /// This avoids the full sync_loop on every watch event.
    pub async fn ensure_pod_worker(self: &Arc<Self>, namespace: &str, pod_name: &str) {
        let (tx, mut rx) = mpsc::channel::<()>(4);

        // Signal immediately to sync now
        let _ = tx.try_send(());

        // The worker's identity is the namespace-qualified full name
        // (`GetPodFullName`, pod_manager.go:174-192), not the bare pod name:
        // two pods of one name in different namespaces are different pods.
        // (Upstream keys `podSyncStatuses` by UID; here the per-pod serialisation
        // is by namespace/name on purpose, see the sync lock in `sync_pod`:
        // a recreated pod must not run beside its old incarnation, #1112.)
        let worker_key = crate::static_pods::full_name(pod_name, namespace);
        {
            let mut workers = self.pod_workers.lock().unwrap();
            if let Some(existing_tx) = workers.get(&worker_key) {
                // Worker already exists — just signal it
                let _ = existing_tx.try_send(());
                return;
            }
            workers.insert(worker_key.clone(), tx);
        }

        let kubelet = Arc::clone(self);
        let name = pod_name.to_string();
        let namespace = namespace.to_string();
        let pod_workers = Arc::clone(&self.pod_workers);
        let node_name = self.node_name.clone();

        tokio::spawn(async move {
            // Per-pod worker loop — stays alive for the lifetime of the pod.
            // K8s ref: pkg/kubelet/pod_workers.go:1508-1534 completeWork —
            // on sync error the pod is requeued with backOffPeriod (10s),
            // not the regular resync interval.  Track the "backoff-until"
            // timestamp per worker so a failing sync does not spam the
            // storage or CRI on every 5s tick.
            let mut backoff_until: Option<tokio::time::Instant> = None;
            let mut requeue_after_backoff = false;

            loop {
                // Backoff guard (K8s pkg/kubelet/pod_workers.go:1512-1533):
                // if the last sync failed, wait at least backOffPeriod (10s)
                // before retrying.  A new explicit signal can still break
                // out of the backoff early.
                if let Some(until) = backoff_until {
                    let now = tokio::time::Instant::now();
                    if now < until {
                        let remaining = until - now;
                        // Wait out the backoff, but break early if a fresh
                        // signal arrives (controller update, eviction, etc.)
                        match tokio::time::timeout(remaining, rx.recv()).await {
                            Ok(Some(())) => {
                                // Real signal during backoff — drain extras and
                                // proceed to sync immediately
                                while rx.try_recv().is_ok() {}
                                backoff_until = None;
                                continue;
                            }
                            Ok(None) => {
                                debug!(
                                    "Pod worker for {} shutting down (channel closed during backoff)",
                                    name
                                );
                                break;
                            }
                            Err(_) => {
                                // Backoff elapsed — clear and fall through to
                                // the normal wait/sync path below
                                backoff_until = None;
                            }
                        }
                    }
                }

                // Wait for signal (or timeout for periodic re-check)
                let resync = if std::mem::take(&mut requeue_after_backoff) {
                    Duration::ZERO
                } else {
                    Duration::from_secs(5) // periodic fallback re-sync
                };
                let signaled = tokio::time::timeout(resync, rx.recv()).await;

                // If channel closed, pod worker is being removed
                if matches!(signaled, Ok(None)) {
                    debug!("Pod worker for {} shutting down (channel closed)", name);
                    break;
                }

                // Drain any additional queued signals
                while rx.try_recv().is_ok() {}

                // Before the pod is read, so no cancel is missed.
                let interrupt = kubelet.grace_periods.interruptible();

                // `podWorkers.UpdatePod` (pod_workers.go:755) hands the worker the
                // pod the pod manager holds (`UpdatePodOptions.Pod`, :82); it never lists the
                // API. The pod cache is kept current by the pod watch
                // (`handle_pod_update`) and the sync loop's list
                // (`reconcile`), and returns the shared `Arc<Pod>`.
                let pod: Option<Arc<Pod>> = {
                    // File-sourced static pods are authoritative: consult the
                    // cache first so a static pod keeps running even if its
                    // mirror was deleted from storage.
                    let cached = kubelet
                        .static_pods
                        .lock()
                        .unwrap()
                        .get(&worker_key)
                        .cloned();
                    if let Some(p) = cached {
                        Some(Arc::new(p))
                    } else if let Some(p) = kubelet
                        .pod_cache
                        .find_node_pod_by_name(&namespace, &name, &node_name)
                    {
                        Some(p)
                    } else {
                        // Not in the pod manager (yet, or any more): confirm
                        // against storage before concluding the pod is gone.
                        let prefix = build_prefix("pods", None);
                        match kubelet.storage.list::<Pod>(&prefix).await {
                            Ok(pods) => pods
                                .into_iter()
                                .find(|p| {
                                    p.metadata.name == name
                                        && p.metadata.namespace.as_deref().unwrap_or("default")
                                            == namespace
                                        && p.spec
                                            .as_ref()
                                            .and_then(|s| s.node_name.as_ref())
                                            .map(|n| n == &node_name)
                                            .unwrap_or(false)
                                })
                                .map(Arc::new),
                            Err(e) => {
                                debug!("Pod worker {}: storage error: {}", name, e);
                                continue;
                            }
                        }
                    }
                };

                match pod {
                    Some(pod) => {
                        // Use a longer timeout for pods being deleted — preStop hooks
                        // plus container stop grace period can exceed 30s.
                        // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:860
                        //   grace_period can be up to terminationGracePeriodSeconds (default 30s)
                        //   plus preStop hook execution time.
                        // K8s pod workers don't have a per-sync timeout — they
                        // K8s pod workers don't have a per-sync timeout.
                        // 120s is generous enough for container startup + probes.
                        let timeout_secs = 120u64;
                        let body = serde_json::to_vec(&*pod).unwrap_or_default().into();
                        let synced = tokio::time::timeout(
                            Duration::from_secs(timeout_secs),
                            kubernetes_rs_common::dump::with_payload(body, async {
                                // `podWorkers.UpdatePod` hands the worker the
                                // pod with its allocated resources (pod_workers.go:983).
                                let allocated = kubelet.resize.allocated_pod(&pod);
                                kubelet
                                    .sync_pod_until_terminating(&allocated, &interrupt)
                                    .await
                            }),
                        )
                        .await;
                        // A cancelled sync: the update that cancelled it has
                        // queued the next one (pod_workers.go:1318-1320).
                        let synced = match synced {
                            Ok(None) => {
                                debug!("Pod worker {}: sync cancelled, pod is terminating", name);
                                continue;
                            }
                            Ok(Some(result)) => Ok(result),
                            Err(elapsed) => Err(elapsed),
                        };
                        match synced {
                            Ok(Ok(())) => {
                                // Success — clear any prior backoff
                                backoff_until = None;
                            }
                            Ok(Err(e)) => {
                                let err_str = e.to_string();
                                if err_str.contains("Failed to create container")
                                    || err_str.contains("Failed to pull image")
                                    || err_str.contains("FailedToStart")
                                {
                                    let _ = kubelet.update_pod_status_error(&pod, &err_str).await;
                                }
                                // K8s ref: completeWork default case (lines 1512-1533):
                                //   backOffPeriod = 10s with jitter, capped at resyncInterval.
                                // Set `backoff_until` so the next loop iteration waits
                                // before retrying.  Use a backoffError-like mechanism: if
                                // the error carries a BackoffHint, honour it.
                                let backoff = sync_error_backoff(&e, rand::random());
                                backoff_until = Some(tokio::time::Instant::now() + backoff);
                                // The work queue hands the pod back as soon
                                // as this short back-off ends.
                                requeue_after_backoff = is_network_not_ready(&e);
                                debug!(
                                    "Pod worker {}: sync error — backing off for {:?}: {}",
                                    name, backoff, err_str
                                );
                            }
                            Err(_) => {
                                warn!("Pod worker {}: sync timed out", name);
                                // Timeout behaves like an error — backoff too
                                backoff_until =
                                    Some(tokio::time::Instant::now() + Duration::from_secs(10));
                            }
                        }
                    }
                    None => {
                        // Pod no longer exists for this node — stop the worker
                        debug!("Pod worker {}: pod not found, shutting down", name);
                        break;
                    }
                }
            }

            // Clean up worker entry
            pod_workers.lock().unwrap().remove(&worker_key);
            debug!("Pod worker for {} removed", worker_key);
        });
    }

    /// `sync_pod` as the pod worker runs it; `None` when it was cancelled.
    /// `interrupt` must have been registered before `pod` was read.
    pub async fn sync_pod_until_terminating(
        &self,
        pod: &Pod,
        interrupt: &crate::lifecycle::SyncInterrupt<'_>,
    ) -> Option<Result<()>> {
        let uid = pod.metadata.uid.as_str();
        // Only a `SyncPod` is cancelled here; a terminating one restarts on a
        // shorter grace period alone (`PodGracePeriods`).
        let syncing = !matches!(
            self.pod_states.lock().unwrap().get(uid),
            Some(PodWorkerState::TerminatingPod | PodWorkerState::TerminatedPod)
        ) && !becomes_terminating(pod);
        if !syncing {
            return Some(self.sync_pod(pod).await);
        }
        tokio::select! {
            biased;
            () = interrupt.requested(uid) => None,
            result = self.sync_pod(pod) => Some(result),
        }
    }

    /// The future is boxed, as are those of the other large calls: held by
    /// value they made each pod worker's task 256 KB and overflowed a 2 MiB
    /// tokio stack (#5781). Rust-specific: goroutine stacks grow.
    pub fn sync_pod<'a>(
        &'a self,
        pod: &'a Pod,
    ) -> impl std::future::Future<Output = Result<()>> + 'a {
        Box::pin(self.sync_pod_unboxed(pod))
    }

    async fn sync_pod_unboxed(&self, pod: &Pod) -> Result<()> {
        let pod_name = &pod.metadata.name;
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let pod_uid = &pod.metadata.uid;

        self.worker_uids.lock().unwrap().insert(
            crate::static_pods::full_name(pod_name, namespace),
            pod_uid.clone(),
        );

        // Per-pod sync lock: prevent concurrent sync_pod calls for the same pod.
        // K8s uses one goroutine per pod; without this, concurrent syncs create
        // Docker 409 "container name already in use" errors (1014 per run).
        //
        // Keyed by namespace/name, NOT UID: a recreated pod (same name, new
        // UID — the StatefulSet replacement pattern) must not sweep/create
        // containers while a queued sync of the OLD incarnation is still
        // running, or the swept container can be resurrected mid-start
        // (issue #1112). Same-name pods cannot legitimately coexist in
        // storage, so name-keyed skip-and-retry loses no real concurrency.
        let sync_lock_key = format!("{}/{}", namespace, pod_name);
        // Skip-and-retry: if another sync already holds this pod's key, bail (a
        // later reconcile retries). The guard releases the key on every return
        // path. See `crate::sync_locks` for the rationale + tests.
        let _sync_guard = match self.pod_sync_locks.try_acquire(sync_lock_key) {
            Some(guard) => guard,
            None => {
                debug!(
                    "Skipping sync for pod {}/{} (uid {}) — already syncing",
                    namespace, pod_name, pod_uid
                );
                return Ok(());
            }
        };

        debug!("Syncing pod: {}/{}", namespace, pod_name);
        // Under the lock: a skipped sync must not overwrite a newer
        // observation (upstream's one worker per pod reads the PLEG cache).
        self.observe_sandbox(pod).await;
        self.resize.init_actuated_if_new(pod);

        // Pod worker state machine dispatch.
        // K8s ref: pkg/kubelet/pod_workers.go — podWorkerLoop
        //
        // State transitions:
        // - SyncPod (default): normal operation — create/update containers
        // - TerminatingPod: pod is being stopped — stop containers, run preStop hooks
        //   Triggered by: deletionTimestamp set, phase Succeeded/Failed, eviction
        // - TerminatedPod: all containers stopped — update status, clean volumes
        //   Container REMOVAL is NOT done here — it's handled by the container GC.
        //
        // K8s ref: pkg/kubelet/pod_workers.go:110-117
        let current_state = {
            self.pod_states
                .lock()
                .unwrap()
                .get(pod_uid)
                .cloned()
                .unwrap_or(PodWorkerState::SyncPod)
        };

        // Determine if we need to transition to TerminatingPod.
        // Triggers:
        // 1. deletionTimestamp set (API delete, controller delete)
        // 2. Pod phase is terminal (Succeeded/Failed) AND restartPolicy prevents
        //    restart. With restartPolicy=Always, the kubelet restarts containers
        //    instead of terminating — the pod stays in SyncPod state.
        //    K8s ref: pkg/kubelet/pod_workers.go — completeSync checks isTerminal
        //    which is only true when the pod is finished (all containers exited
        //    and restartPolicy doesn't allow restart).
        let terminal_and_done = terminal_phase_requires_termination(pod);
        let needs_terminating = (pod.metadata.deletion_timestamp.is_some() || terminal_and_done)
            && matches!(current_state, PodWorkerState::SyncPod);
        // INVARIANT: a pod whose phase is terminal either transitions to
        // TerminatingPod here or dispatches into the Succeeded|Failed match
        // arm below — it never re-enters the start_pod/Pending paths, so the
        // Pending status writes in those paths don't need the
        // should_skip_phase_write guard; only write sites that re-read a
        // possibly-terminal fresh pod from storage carry it.

        if needs_terminating {
            // Backoff guard (#1157): if a prior terminate cycle reported a
            // finalize-removal but storage still has the object, don't re-stop
            // containers every reconcile. Skip until the backoff window elapses
            // — the failed-finalize path keeps extending it and escalating the
            // log, so a storage-delete regression is loud, not a silent loop.
            let key = build_key("pods", Some(namespace), pod_name);
            if let Some(remaining) = self.terminal_finalize_backoff_remaining(&key) {
                debug!(
                    "Pod {}/{}: delaying re-terminate for {:?} (previous finalize did not remove the object)",
                    namespace, pod_name, remaining
                );
                return Ok(());
            }
            self.pod_states
                .lock()
                .unwrap()
                .insert(pod_uid.clone(), PodWorkerState::TerminatingPod);
            // Fall through to TerminatingPod handling below
        }

        // Re-read state after potential transition
        let current_state = {
            self.pod_states
                .lock()
                .unwrap()
                .get(pod_uid)
                .cloned()
                .unwrap_or(PodWorkerState::SyncPod)
        };

        // === TerminatedPod: update status, clean up resources ===
        // K8s ref: pkg/kubelet/kubelet.go:2467 — SyncTerminatedPod
        // Container removal is NOT done here — left to the container GC.
        if matches!(current_state, PodWorkerState::TerminatedPod) {
            let key = build_key("pods", Some(namespace), pod_name);

            // Keep a gracefully-terminating pod visible (Terminating, NotReady)
            // until its containers actually stop or the grace period elapses.
            // stop_pod_for can return — or a concurrent sync can reach finalize —
            // while a sidecar is still draining; finalizing then removes the pod
            // from the API within ~2s of deletion, racing the readiness flip so
            // watchers never observe Ready=False ("mark readiness on pods to
            // false while pod is in progress of terminating"). Gate on the
            // container state (fast pods, whose containers stop in ~1s, are not
            // delayed) with a grace-period backstop for stuck containers.
            if pod.metadata.deletion_timestamp.is_some() {
                let grace = crate::lifecycle::set_termination_grace_period(pod, None);
                let grace_elapsed =
                    terminating_grace_elapsed(pod.metadata.deletion_timestamp, chrono::Utc::now());
                let containers_running = self.runtime.is_pod_running(pod).await.unwrap_or(false);
                if containers_running && !grace_elapsed {
                    debug!(
                        "Pod {}/{} terminating — keeping visible until containers stop ({}s grace)",
                        namespace, pod_name, grace
                    );
                    return Ok(());
                }
            }

            // "volumes are unmounted after the pod worker reports
            // ShouldPodRuntimeBeRemoved (which is satisfied before
            // syncTerminatedPod is invoked)": wait for the reconciler to unmount
            // them (`kubelet.go:2364`, `WaitForUnmount`). An error is retried
            // by the next sync, as upstream's pod worker retries.
            self.volume_manager.wait_for_unmount(pod).await?;

            // `kl.usernsManager.Release(pod.UID)` (`kubelet.go:2404`).
            self.runtime.release_userns(pod_uid);

            let has_finalizers = pod
                .metadata
                .finalizers
                .as_ref()
                .map(|f| !f.is_empty())
                .unwrap_or(false);
            if !has_finalizers {
                // Update status to terminal phase before removing from storage.
                // Terminal status via generateAPIPodStatus (pod_status.rs); the
                // closure refreshes init container statuses — set ready=true for
                // all completed init containers (when the pod reaches Succeeded,
                // all init containers must have completed).
                self.publish_terminal_pod_status(pod, true, |status| {
                    // Refresh init container statuses — set ready=true for
                    // all completed init containers. When the pod reaches
                    // Succeeded, all init containers must have completed.
                    if let Some(ref mut ics) = status.init_container_statuses {
                        for ic in ics.iter_mut() {
                            if let Some(ContainerState {
                                terminated: Some(ContainerStateTerminated { exit_code, .. }),
                                ..
                            }) = &ic.state
                            {
                                if *exit_code == 0 {
                                    ic.ready = true;
                                    ic.started = Some(true);
                                }
                            } else {
                                // Docker removed the container — mark as completed
                                ic.state = Some(ContainerState {
                                    terminated: Some(ContainerStateTerminated {
                                        exit_code: 0,
                                        reason: Some("Completed".to_string()),
                                        message: None,
                                        started_at: None,
                                        finished_at: None,
                                        container_id: None,
                                        signal: None,
                                    }),
                                    ..Default::default()
                                });
                                ic.ready = true;
                                ic.started = Some(true);
                            }
                        }
                    }
                })
                .await;
                // Now that containers are stopped and the terminal status is
                // persisted, decide whether the object stays or is removed. The
                // rule lives in `finalize_terminated_pod_storage` so it can be
                // unit-tested against real storage; see that helper for why an
                // explicitly-deleted, finalizer-free pod must be removed.
                // A same-named pod that replaced this incarnation is not ours to
                // remove (statusManager.syncPod's UID translation, and the UID
                // precondition on its delete).
                let finalize = if pod_recreated(self.storage.as_ref(), &key, pod_uid).await {
                    Ok(false)
                } else {
                    finalize_terminated_pod_storage(
                        self.storage.as_ref(),
                        &key,
                        pod.metadata.deletion_timestamp.is_some(),
                        has_finalizers,
                    )
                    .await
                };
                match finalize {
                    Ok(true) => {
                        // Defense in depth (#1157): a finalize that reports
                        // removal but leaves the object behind would make this
                        // worker re-enter TerminatingPod every reconcile and
                        // re-stop containers forever. Verify the delete took;
                        // if not, record a failure (drives the retry backoff at
                        // the needs_terminating gate) and escalate the log so a
                        // storage-delete regression is loud, not a silent loop.
                        if self.storage.get::<Pod>(&key).await.is_ok() {
                            let attempts = self.record_terminal_finalize_failure(&key);
                            if attempts >= TERMINAL_FINALIZE_ERROR_THRESHOLD {
                                error!(
                                    "Pod {}/{}: finalize reported removal but the object is still in storage after {} attempts — storage delete is not taking effect (regression of #1156?)",
                                    namespace, pod_name, attempts
                                );
                            } else {
                                warn!(
                                    "Pod {}/{}: finalize reported removal but the object is still in storage (attempt {}); backing off before retry",
                                    namespace, pod_name, attempts
                                );
                            }
                        } else {
                            self.clear_terminal_finalize_failure(&key);
                            debug!(
                                "Pod {}/{} removed from storage (deletionTimestamp set, no finalizers)",
                                namespace, pod_name
                            );
                        }
                    }
                    Ok(false) => {
                        debug!("Pod {}/{} marked terminal in storage", namespace, pod_name)
                    }
                    Err(e) => warn!(
                        "Pod {}/{}: failed to finalize storage state: {}",
                        namespace, pod_name, e
                    ),
                }
                // Pod is terminal — drop its CrashLoopBackOff state.
                self.forget_restart_backoff(namespace, pod_name);
            } else {
                // Pod has finalizers — update status to Failed but don't delete
                self.publish_terminal_pod_status(pod, false, |_| {}).await;
            }
            // Volumes are cleaned by stop_pod_for during TerminatingPod.
            // Remove pod worker state — K8s HandlePodCleanups removes finished workers
            self.pod_states.lock().unwrap().remove(pod_uid);
            self.grace_periods.forget(pod_uid);
            self.sandbox_changed.lock().unwrap().remove(pod_uid);
            return Ok(());
        }

        // === TerminatingPod: stop containers, transition to TerminatedPod ===
        // K8s ref: pkg/kubelet/kubelet.go:2398 — SyncTerminatingPod
        // Stops all containers (with preStop hooks), does NOT remove them.
        // Container removal is handled by the container GC.
        if matches!(current_state, PodWorkerState::TerminatingPod) {
            info!(
                "Pod {}/{} terminating — stopping containers",
                namespace, pod_name
            );

            // A pod in the process of terminating is no longer Ready, and its
            // liveness probes are disabled (see check_liveness, which short-
            // circuits on a deletionTimestamp). Persist Ready=False /
            // ContainersReady=False *before* the (blocking) container stop so
            // watchers observe the readiness flip while the pod drains during
            // its grace period — upstream marks a terminating pod NotReady
            // (status_manager + the prober disabling probes on termination).
            // Conformance: "should mark readiness on pods to false … while …
            // terminating" waits for this via an informer.
            {
                let key = build_key("pods", Some(namespace), pod_name);
                if let Some(mut p) = stored_pod_of(self.storage.as_ref(), &key, pod_uid).await {
                    let original = p.clone();
                    if let Some(ref mut status) = p.status {
                        status.conditions = Some(Self::merge_pod_conditions(
                            status.conditions.as_deref().unwrap_or(&[]),
                            Self::not_ready_pod_conditions(),
                        ));
                        if let Some(ref mut cs) = status.container_statuses {
                            for c in cs.iter_mut() {
                                c.ready = false;
                            }
                        }
                        if let Some(ref mut ics) = status.init_container_statuses {
                            for ic in ics.iter_mut() {
                                ic.ready = false;
                            }
                        }
                    }
                    if !pod_status_equal(&original, &p) {
                        let _ = self.storage.update_status(&key, &p).await;
                    }
                }
            }

            let grace_period = self.grace_periods.effective(pod, None);

            // Stop the pod containers, executing preStop lifecycle hooks.
            // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go:849
            //
            // `stop_pod_for` also REMOVES the pod sandbox, and with it the
            // exited containers and the CRI log files `kubectl logs` reads. A
            // pod that reached a terminal phase ON ITS OWN is still wanted for
            // that: `SyncTerminatingPod` kills what still runs (a sidecar) and
            // stops the sandbox, releasing its network, and leaves removal to
            // the GC.
            if pod.metadata.deletion_timestamp.is_some() {
                if let Err(e) = self.runtime.stop_pod_for(pod, grace_period).await {
                    warn!("Error stopping pod {}/{}: {}", namespace, pod_name, e);
                }
            } else {
                // The pod stays TerminatingPod on an error and is retried.
                self.runtime.kill_finished_pod(pod, grace_period).await?;
            }

            // Transition to TerminatedPod — containers are stopped.
            self.pod_states
                .lock()
                .unwrap()
                .insert(pod_uid.clone(), PodWorkerState::TerminatedPod);

            // Update pod status to terminal phase.
            // K8s kubelet NEVER deletes pods from the API server.
            self.publish_terminal_pod_status(pod, true, Self::fixup_init_container_ready)
                .await;
            debug!(
                "Pod {}/{} terminated (containers stopped, left for GC)",
                namespace, pod_name
            );
            return Ok(());
        }

        // Check activeDeadlineSeconds — terminate pod if it has been running too long
        if let Some(ref spec) = pod.spec {
            if let Some(deadline) = spec.active_deadline_seconds {
                if let Some(ref status) = pod.status {
                    // activeDeadlineHandler.ShouldEvict via generateAPIPodStatus
                    // (kubelet_pods.go:1928-1936; active_deadline.go:70).
                    if let Some(evict) =
                        crate::pod_status::active_deadline_should_evict(pod, chrono::Utc::now())
                    {
                        info!(
                            "Pod {}/{} exceeded activeDeadlineSeconds ({}s)",
                            namespace, pod_name, deadline
                        );
                        let key = build_key("pods", Some(namespace), pod_name);
                        let mut failed_pod = pod.clone();
                        let not_ready = |statuses: &Option<Vec<ContainerStatus>>| {
                            statuses.clone().map(|mut cs| {
                                for c in cs.iter_mut() {
                                    c.ready = false;
                                }
                                cs
                            })
                        };
                        failed_pod.status = Some(self.generate_api_pod_status(
                            pod,
                            crate::pod_status::ApiPodStatusInput {
                                resize_conditions: Vec::new(),
                                phase: Phase::Failed,
                                message: None,
                                reason: None,
                                host_ip: status.host_ip.clone(),
                                host_ips: status.host_i_ps.clone(),
                                pod_ip: status.pod_ip.clone(),
                                pod_ips: status.pod_i_ps.clone(),
                                conditions: Self::failed_pod_conditions(),
                                container_statuses: not_ready(&status.container_statuses),
                                init_container_statuses: not_ready(&status.init_container_statuses),
                                ephemeral_container_statuses:
                                    status.ephemeral_container_statuses.clone(),
                                qos_class: status.qos_class.clone(),
                                start_time: preserved_start_time(
                                    status.start_time,
                                    chrono::Utc::now(),
                                ),
                                should_evict: Some(evict),
                            },
                        ));
                        self.apply_host_ips_to_pod(&mut failed_pod).await;
                        let _ = self.storage.update_status(&key, &failed_pod).await;
                        // The same kill as for any pod that finished on its
                        // own: the dead containers stay for their logs.
                        let grace = self.grace_periods.effective(pod, None);
                        if let Err(e) = self.runtime.kill_finished_pod(pod, grace).await {
                            warn!("Error stopping pod {}/{}: {}", namespace, pod_name, e);
                        }
                        return Ok(());
                    }
                }
            }
        }

        // Check current runtime status with timeout to prevent sync loop blocking.
        // If the pod was already Running and the Docker check times out, assume it's
        // still running — defaulting to "not running" causes the readiness path to be
        // skipped entirely, leaving pods stuck in not-Ready state.
        let was_running = matches!(
            pod.status.as_ref().and_then(|s| s.phase.as_ref()),
            Some(Phase::Running)
        );
        let is_running = match tokio::time::timeout(
            std::time::Duration::from_secs(15),
            self.runtime.is_pod_running(pod),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                if was_running {
                    debug!(
                        "Timeout checking pod {}/{} runtime status, assuming still running",
                        namespace, pod_name
                    );
                    true
                } else {
                    warn!(
                        "Timeout checking pod {}/{} runtime status, assuming not running",
                        namespace, pod_name
                    );
                    false
                }
            }
        };

        // Get current phase from pod status
        let current_phase = pod
            .status
            .as_ref()
            .and_then(|s| s.phase.as_ref())
            .unwrap_or(&Phase::Pending);

        // #1560: while a pod's plain (non-sidecar) init containers are unfinished,
        // drive it through the init state machine and hold it Pending — regardless
        // of the phase already recorded or whether an init container is momentarily
        // running. Upstream `getPhase` reports Pending for such a pod and
        // `computePodActions` recomputes init progress every sync, independent of
        // phase. Without this, a pod that briefly shows a running init container
        // flips to Running (the `Pending if is_running` arm) and its failing init
        // container is never retried again. Cheap short-circuit for the common
        // (no-init) case so we don't add a CRI round-trip per sync.
        let has_plain_init = pod
            .spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .is_some_and(|ic| {
                ic.iter()
                    .any(|c| c.restart_policy.as_deref() != Some("Always"))
            });
        // A sidecar with a startup probe holds a Pending pod the same way until
        // the app containers exist (`computeInitContainerActions`).
        let sidecar_gate =
            matches!(current_phase, Phase::Pending) && has_startup_gated_sidecar(pod);
        let init_incomplete = (has_plain_init || sidecar_gate)
            && !matches!(current_phase, Phase::Succeeded | Phase::Failed)
            && self.runtime.has_sandbox(pod).await
            && (!self.runtime.compute_init_container_actions(pod).await.0
                || (sidecar_gate && !self.runtime.has_app_container(pod).await));
        let current_phase = if init_incomplete {
            &Phase::Pending
        } else {
            current_phase
        };
        let is_running = if init_incomplete { false } else { is_running };

        // `HandlePodAdditions` (kubelet.go:2747-2760): every pod that is not
        // terminating or terminal is admitted when first seen, running or not,
        // so a restarted kubelet re-admits what its predecessor started.
        if !phase_is_terminal(pod.status.as_ref().and_then(|s| s.phase.as_ref()))
            && pod.metadata.deletion_timestamp.is_none()
            && !self.admit_pod(pod).await
        {
            return Ok(());
        }

        // Stale-read guard: re-read the pod from storage to detect a concurrent
        // phase update (e.g., admission controller sets Phase::Failed between
        // the worker's read and now).  If the phase is terminal, refuse any
        // container-create or container-stop operations and let the next sync
        // cycle pick up the terminal state via `needs_terminating`.
        // K8s equivalent: generateAPIPodStatus forces terminal phases sticky
        // (pkg/kubelet/kubelet_pods.go:1934-1942).
        {
            let key = build_key("pods", Some(namespace), pod_name);
            if let Ok(fresh) = self.storage.get::<Pod>(&key).await {
                let fresh_phase = fresh.status.as_ref().and_then(|s| s.phase.as_ref());
                // A terminal phase inherited from a static pod's mirror is not
                // authoritative (TODO(#116484)): the phase is recomputed from
                // the runtime, so it is not a concurrent transition (#5403).
                if phase_is_terminal(fresh_phase)
                    && !phase_is_terminal(Some(current_phase))
                    && !crate::lifecycle_predicate::is_static_pod(pod)
                {
                    warn!(
                        "Pod {}/{} became terminal while syncing (was {:?}, storage now {:?}) — \
                         skipping container operations",
                        namespace, pod_name, current_phase, fresh_phase
                    );
                    return Ok(());
                }
            }
        }

        // "If the network plugin is not ready, only start the pod if it uses
        // the host network" (kubelet.go:2030-2034), after its status is set
        // (kubelet.go:2028). A terminal pod returns before this (:2012-2016).
        if !phase_is_terminal(Some(current_phase))
            && pod.spec.as_ref().and_then(|s| s.host_network) != Some(true)
        {
            if let Some(err) = self.runtime_state.network_errors() {
                if matches!(current_phase, Phase::Pending) && !is_running {
                    self.update_pod_status(pod, Phase::Pending, None, None)
                        .await?;
                }
                self.publish_observed_container_states(pod).await?;
                let message = format!("{NETWORK_NOT_READY_ERROR_MSG}: {err}");
                if let Err(e) = crate::events::emit_lifecycle_event(
                    &self.event_recorder.get(),
                    pod,
                    None,
                    crate::events::NETWORK_NOT_READY,
                    kubernetes_rs_common::resources::EventType::Warning,
                    &message,
                )
                .await
                {
                    debug!("Failed to record NetworkNotReady event: {e}");
                }
                anyhow::bail!(message);
            }
        }

        match current_phase {
            // If pod is Pending and has been scheduled to this node, start it
            Phase::Pending if !is_running => {
                // Containers can exit before any sync sees them running.
                // Boxed, as the other large calls of `sync_pod` are.
                if Box::pin(self.publish_if_already_terminated(pod)).await {
                    return Ok(());
                }

                // Don't overwrite error status — the test needs to observe it.
                // For ErrImagePull, skip retry for this sync cycle to prevent
                // blocking the sync loop with repeated pull failures.
                // K8s uses exponential backoff for image pulls.
                let already_has_error = pod
                    .status
                    .as_ref()
                    .and_then(|s| s.reason.as_deref())
                    .is_some_and(|r| {
                        r == "CreateContainerError"
                            || r == "CreateContainerConfigError"
                            || r == "ErrImagePull"
                            || r == "ErrImageNeverPull"
                            || r == "ImagePullBackOff"
                    });

                if !already_has_error {
                    let has_init_containers = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.init_containers.as_ref())
                        .is_some_and(|ic| {
                            ic.iter().any(|c| {
                                c.restart_policy.as_deref() != Some("Always")
                                    || c.startup_probe.is_some()
                            })
                        });

                    // For pods with init containers, use the state machine approach.
                    // K8s ref: pkg/kubelet/kuberuntime/kuberuntime_container.go — computeInitContainerActions
                    // Check if the pod sandbox has been created.
                    let sandbox_exists = self.runtime.has_sandbox(pod).await;

                    if has_init_containers && sandbox_exists {
                        // Pod sandbox exists — check init container progress
                        let (all_done, next_idx, should_retry) =
                            self.runtime.compute_init_container_actions(pod).await;

                        if all_done {
                            // All init containers done — start_pod will skip init and start app containers
                            info!(
                                "All init containers completed for pod {}/{}, starting app containers",
                                namespace, pod_name
                            );
                        } else if let Some(idx) = next_idx {
                            let init_containers =
                                pod.spec.as_ref().unwrap().init_containers.as_ref().unwrap();
                            let ic = &init_containers[idx];

                            if should_retry {
                                // Init container failed — update status and return.
                                // The next sync cycle will retry (with implicit backoff from sync interval).
                                debug!(
                                    "Init container {} failed for pod {}/{}, will retry next sync",
                                    ic.name, namespace, pod_name
                                );
                                // CrashLoopBackOff gate + monotonic restartCount for
                                // the failing init container, mirroring
                                // reconcile_container_restarts for app containers. The
                                // CRI attempt is reset by the remove/recreate, so the
                                // backoff map is the source of truth for the reported
                                // count — the "should not start app containers if init
                                // containers fail on a RestartAlways pod" spec asserts
                                // the init container's restartCount climbs to >= 3. The
                                // gate also spaces retries out (was a hot ~sync-interval
                                // loop with no backoff).
                                let bkey = format!("{}/{}/{}", namespace, pod_name, ic.name);
                                let now = Instant::now();
                                let (do_restart, init_restart_count) = {
                                    let mut map = self.restart_backoff.lock().unwrap();
                                    match map.get_mut(&bkey) {
                                        None => {
                                            map.insert(
                                                bkey.clone(),
                                                RestartBackoff {
                                                    restart_count: 1,
                                                    last_restart: now,
                                                    backoff: self.crash_loop_backoff_initial(),
                                                },
                                            );
                                            (true, 1)
                                        }
                                        Some(entry) => {
                                            if now.duration_since(entry.last_restart)
                                                >= entry.backoff
                                            {
                                                entry.restart_count += 1;
                                                entry.last_restart = now;
                                                entry.backoff = (entry.backoff * 2)
                                                    .min(self.crash_loop_backoff_max);
                                                (true, entry.restart_count)
                                            } else {
                                                (false, entry.restart_count)
                                            }
                                        }
                                    }
                                };
                                // `computeInitContainerActions` starts the failed
                                // init container again once the backoff window has
                                // elapsed; the failed instance stays behind.
                                if do_restart {
                                    let volume_paths = self
                                        .runtime
                                        .create_pod_volumes(pod)
                                        .await
                                        .unwrap_or_default();
                                    let pod_ip =
                                        pod.status.as_ref().and_then(|s| s.pod_ip.as_deref());
                                    if let Err(e) = Box::pin(self.start_resizable_container(
                                        pod,
                                        ic,
                                        &volume_paths,
                                        pod_ip,
                                    ))
                                    .await
                                    {
                                        warn!(
                                            "Failed to restart init container {} for {}/{}: {}",
                                            ic.name, namespace, pod_name, e
                                        );
                                    }
                                }
                                // Update status with CrashLoopBackOff AND make sure
                                // the PodInitialized=False condition + app-container
                                // Waiting/PodInitializing statuses are present.
                                //
                                // K8s conformance ("should not start app containers if
                                // init containers fail on a RestartAlways pod") asserts:
                                //   - pod.status.phase == Pending
                                //   - pod.conditions[Initialized].reason ==
                                //         "ContainersNotInitialized"
                                //   - pod.conditions[Initialized].message ==
                                //         "containers with incomplete status: [<names>]"
                                //   - every container_status.state.waiting.reason ==
                                //         "PodInitializing"
                                //
                                // start_pod's failure handler sets these on the first
                                // sync, but every subsequent retry that re-enters via
                                // should_retry must also assert them so a partial
                                // status overwrite from any concurrent writer can't
                                // strip the Initialized condition or leak an app
                                // container into a non-Waiting state.
                                // K8s ref: pkg/kubelet/status/generate.go —
                                //          GeneratePodInitializedCondition
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    let mut init_statuses =
                                        self.get_init_container_statuses(&p).await;
                                    // Overlay the monotonic count from the backoff map
                                    // onto the failing init container — the recreate
                                    // resets the CRI attempt to 0, so this is the only
                                    // record that survives across retries.
                                    if let Some(list) = init_statuses.as_mut() {
                                        if let Some(st) =
                                            list.iter_mut().find(|s| s.name == ic.name)
                                        {
                                            st.restart_count =
                                                st.restart_count.max(init_restart_count);
                                            // Report the crash as CrashLoopBackOff with the
                                            // prior termination moved into lastState — how
                                            // upstream surfaces a backing-off container. The
                                            // spec's watch waits for the init container's
                                            // LastTerminationState to be set before it checks
                                            // restartCount, so a plain Terminated status (no
                                            // lastState) would hang the test.
                                            if matches!(
                                                st.state,
                                                Some(ContainerState {
                                                    terminated: Some(
                                                        ContainerStateTerminated { .. }
                                                    ),
                                                    ..
                                                })
                                            ) {
                                                st.last_state = st.state.take();
                                                st.state = Some(ContainerState {
                                                    waiting: Some(ContainerStateWaiting {
                                                        reason: Some(
                                                            "CrashLoopBackOff".to_string(),
                                                        ),
                                                        message: Some(
                                                            "back-off restarting failed container"
                                                                .to_string(),
                                                        ),
                                                    }),
                                                    ..Default::default()
                                                });
                                                st.ready = false;
                                                st.started = Some(false);
                                            }
                                        }
                                    }
                                    let qos = Self::compute_qos_class(&p);
                                    p.status = Some(
                                        self.init_failure_status(
                                            &p,
                                            init_statuses,
                                            Phase::Pending,
                                            "PodInitializing",
                                            Some(qos),
                                        )
                                        .await,
                                    );
                                    let _ = self.storage.update_status(&key, &p).await;
                                }
                                return Ok(());
                            } else {
                                // Need to start this init container
                                info!(
                                    "Starting init container {} (index {}) for pod {}/{}",
                                    ic.name, idx, namespace, pod_name
                                );
                                // Ensure image is available before starting
                                let sandbox_cfg = self.runtime.pod_sandbox_config(pod).await.ok();
                                if let Err(e) = self
                                    .runtime
                                    .ensure_image(
                                        &ic.image,
                                        ic.image_pull_policy.as_deref(),
                                        Some((pod, ic.name.as_str())),
                                        sandbox_cfg.as_ref(),
                                    )
                                    .await
                                {
                                    warn!(
                                        "Failed to pull image for init container {}: {}",
                                        ic.name, e
                                    );
                                    return Ok(());
                                }
                                // Reuse what the volume manager provisions rather
                                // than re-deriving a path per plugin: a hostPath
                                // volume's path is the host path itself, not a
                                // dir under the pod dir (#1983). Upstream records
                                // the mounted path per volume and the runtime
                                // reads that record
                                // (`GetMountedVolumesForPod`,
                                // `pkg/kubelet/volumemanager/volume_manager.go:320`,
                                // consumed at `pkg/kubelet/kubelet_pods.go:643`).
                                // `create_pod_volumes` is idempotent, as in
                                // `reconcile_container_restarts`.
                                let volume_paths = self
                                    .runtime
                                    .create_pod_volumes(pod)
                                    .await
                                    .unwrap_or_default();
                                let pod_ip = pod.status.as_ref().and_then(|s| s.pod_ip.as_deref());
                                if let Err(e) = self
                                    .start_resizable_container(pod, ic, &volume_paths, pod_ip)
                                    .await
                                {
                                    warn!(
                                        "Failed to start init container {} for {}/{}: {}",
                                        ic.name, namespace, pod_name, e
                                    );
                                }
                                // Update status through the single generator
                                // (kubelet_pods.go:1889, host-IP block at
                                // :2005-2040): fresh init-container statuses +
                                // the PodInitializing reason, keeping the
                                // re-read pod's prior conditions/host-IP fields.
                                let init_statuses = self.get_init_container_statuses(pod).await;
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    self.init_start_pending_status(&mut p, init_statuses).await;
                                    let _ = self.storage.update_status(&key, &p).await;
                                }
                                return Ok(());
                            }
                        } else {
                            // No next init container and not all done. When a
                            // RestartNever init container failed, publish the
                            // terminal Failed status instead of silently
                            // returning with no conditions. Otherwise this is
                            // just the "wait for a running init" case.
                            let key = build_key("pods", Some(namespace), pod_name);
                            if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                let init_statuses = self.get_init_container_statuses(&p).await;
                                if init_container_failed_terminally(&p, init_statuses.as_deref()) {
                                    let qos = Self::compute_qos_class(&p);
                                    p.status = Some(
                                        self.init_failure_status(
                                            &p,
                                            init_statuses,
                                            Phase::Failed,
                                            "FailedToStart",
                                            Some(qos),
                                        )
                                        .await,
                                    );
                                    let _ = self.storage.update_status(&key, &p).await;
                                } else if has_startup_gated_sidecar(&p) {
                                    self.sync_starting_sidecar(&key, p).await;
                                }
                            }
                            return Ok(());
                        }
                    }

                    info!("Starting pod: {}/{}", namespace, pod_name);
                    let reason = if has_init_containers && !sandbox_exists {
                        "PodInitializing"
                    } else {
                        "ContainerCreating"
                    };
                    self.update_pod_status(pod, Phase::Pending, Some(reason), None)
                        .await?;
                } else {
                    debug!(
                        "Pod {}/{} already has CreateContainer(Config)Error, retrying without status reset",
                        namespace, pod_name
                    );
                }

                // Start the pod with a timeout generous enough for a cold image
                // pull — see POD_START_TIMEOUT (#1050). Too short a cap cancels
                // RunPodSandbox mid-pull and orphans the reserved sandbox name.
                match tokio::time::timeout(POD_START_TIMEOUT, self.start_pod_observed(pod)).await {
                    Err(_timeout) => {
                        warn!(
                            "Timeout starting pod {}/{}, will retry",
                            namespace, pod_name
                        );
                        return Ok(());
                    }
                    Ok(result) => match result {
                        Ok(_) => {
                            info!("Pod {}/{} started successfully", namespace, pod_name);

                            // Re-fetch the pod from etcd to get the latest resourceVersion.
                            // Between start_pod being called and now, the admission controller or
                            // another writer may have incremented the resourceVersion (e.g. injecting
                            // service account tokens). Using a stale resourceVersion causes an
                            // optimistic-concurrency conflict that silently leaves the pod in Pending,
                            // which causes sonobuoy-worker and similar clients to mis-detect that
                            // all containers have already finished.
                            let key = build_key("pods", Some(namespace), pod_name);
                            let fresh_pod: Pod = match self.storage.get(&key).await {
                                Ok(p) => p,
                                _ => pod.clone(),
                            };

                            // Terminal phases are sticky: if the pod already
                            // reached Succeeded/Failed in storage, don't write
                            // the Running status below. This subsumes the older
                            // SysctlForbidden-specific guard (start_pod may have
                            // rejected the pod during admission, e.g. an unsafe
                            // sysctl -> phase=Failed, reason=SysctlForbidden,
                            // without creating any containers) and also blocks a
                            // genuine Succeeded->Running flap that would let the
                            // job controller delete a completed pod (#1048).
                            // Upstream parity: kubelet_pods.go:1934-1942
                            // generateAPIPodStatus ("pods are not allowed to
                            // transition out of terminal phases").
                            if should_skip_phase_write_for(
                                &fresh_pod,
                                fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                                &Phase::Running,
                            ) {
                                debug!(
                                    "Pod {}/{} already terminal in storage ({:?}); not overwriting with Running",
                                    namespace,
                                    pod_name,
                                    fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                                );
                                return Ok(());
                            }

                            // `start_pod` stopped at a sidecar's startup probe:
                            // the pod stays Pending (`getPhase`).
                            if has_startup_gated_sidecar(&fresh_pod)
                                && !self.runtime.has_app_container(&fresh_pod).await
                            {
                                self.sync_starting_sidecar(&key, fresh_pod).await;
                                return Ok(());
                            }

                            // Get container statuses and pod IP
                            // Statuses are read AFTER the bounded IP wait (#2771):
                            // upstream generates the whole status at write time.
                            let (container_statuses, pod_ip) = crate::poll::observe_running_status(
                                || async { self.get_container_statuses(&fresh_pod).await.ok() },
                                || async { self.pod_ips(&fresh_pod).await },
                                std::time::Duration::from_secs(10),
                                std::time::Duration::from_millis(150),
                            )
                            .await;
                            let (pod_ip, pod_i_ps) = Self::pod_ip_fields(pod_ip);

                            // Write Running status using the fresh resourceVersion
                            let mut new_pod = fresh_pod;
                            let qos = Self::compute_qos_class(&new_pod);
                            let init_container_statuses =
                                self.get_init_container_statuses(&new_pod).await;

                            let conditions = Self::running_write_conditions(
                                &new_pod,
                                container_statuses.as_deref(),
                                init_container_statuses.as_deref(),
                            );

                            let ephemeral_container_statuses = self
                                .runtime
                                .get_ephemeral_container_statuses(&new_pod)
                                .await;

                            // generateAPIPodStatus (kubelet_pods.go:1889), see pod_status.rs.
                            let start_time = preserved_start_time(
                                new_pod.status.as_ref().and_then(|s| s.start_time),
                                chrono::Utc::now(),
                            );
                            let (host_ip, host_ips) = self.host_ip_fields();
                            new_pod.status = Some(self.generate_api_pod_status(
                                &new_pod,
                                crate::pod_status::ApiPodStatusInput {
                                    resize_conditions: Vec::new(),
                                    phase: Phase::Running,
                                    message: Some("All containers started".to_string()),
                                    reason: None,
                                    host_ip,
                                    host_ips,
                                    pod_ip,
                                    pod_ips: pod_i_ps,
                                    conditions,
                                    container_statuses,
                                    init_container_statuses,
                                    ephemeral_container_statuses,
                                    qos_class: Some(qos),
                                    start_time,
                                    should_evict: None,
                                },
                            ));
                            self.apply_host_ips_to_pod(&mut new_pod).await;

                            if let Err(e) = self.storage.update_status(&key, &new_pod).await {
                                // Retry with fresh read on conflict (K8s pattern)
                                if crate::lifecycle::is_status_write_conflict(&e) {
                                    if let Some(fresh_pod) = stored_pod_of(
                                        self.storage.as_ref(),
                                        &key,
                                        &pod.metadata.uid,
                                    )
                                    .await
                                    {
                                        // Terminal phases are sticky — don't
                                        // regress a Succeeded/Failed pod to
                                        // Running on the conflict retry.
                                        if should_skip_phase_write_for(
                                            &fresh_pod,
                                            fresh_pod
                                                .status
                                                .as_ref()
                                                .and_then(|s| s.phase.as_ref()),
                                            &Phase::Running,
                                        ) {
                                            return Ok(());
                                        }
                                        let mut retry_pod = fresh_pod;
                                        // Re-fetch ALL statuses for the retry — stale
                                        // init_container_statuses from an intermediate
                                        // write may have ready=false for completed inits.
                                        // K8s prober_manager.UpdatePodStatus always sets
                                        // ready=true for terminated init containers.
                                        let fresh_init_statuses =
                                            self.get_init_container_statuses(pod).await;
                                        let fresh_container_statuses =
                                            self.get_container_statuses(pod).await.ok();
                                        // Regenerate against the re-read object
                                        // (generateAPIPodStatus, kubelet_pods.go:1889), so
                                        // observedGeneration tracks the re-read generation —
                                        // a concurrent spec update is what bumped it and
                                        // caused this conflict (#1170).
                                        let mut input =
                                            crate::pod_status::ApiPodStatusInput::from_prior(
                                                &retry_pod,
                                                Phase::Running,
                                                None,
                                                Some("All containers ready".to_string()),
                                                self.host_ip_fields(),
                                                chrono::Utc::now(),
                                            );
                                        input.init_container_statuses = fresh_init_statuses;
                                        if fresh_container_statuses.is_some() {
                                            input.container_statuses = fresh_container_statuses;
                                        }
                                        retry_pod.status =
                                            Some(self.generate_api_pod_status(&retry_pod, input));
                                        self.apply_host_ips_to_pod(&mut retry_pod).await;
                                        if let Err(e2) =
                                            self.storage.update_status(&key, &retry_pod).await
                                        {
                                            warn!(
                                                "Failed to update pod {}/{} status to Running after retry: {}",
                                                namespace, pod_name, e2
                                            );
                                        }
                                    }
                                } else {
                                    warn!(
                                        "Failed to update pod {}/{} status to Running: {}",
                                        namespace, pod_name, e
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            let err_msg = e.to_string();

                            // `kubelet.go:2126-2131`: the node has no room to attach the
                            // pod's volumes, so the pod is rejected (`rejectPod`: a
                            // warning event, then Failed with "Pod was rejected: ...").
                            if let Some(limit) = crate::lifecycle::volume_attach_limit_error(&e) {
                                let reason =
                                    crate::volume_manager::VOLUME_ATTACHMENT_LIMIT_EXCEEDED_REASON;
                                let message = limit.to_string();
                                warn!("Pod {}/{} rejected: {}", namespace, pod_name, message);
                                self.reject_pod(pod, reason, &message).await;
                                return Ok(());
                            }

                            // K8s retries volume mounting when a volume source
                            // isn't ready yet (Secret/ConfigMap not created, or a
                            // PersistentVolumeClaim that doesn't exist / isn't
                            // bound — #1096). The pod stays Pending with containers
                            // in Waiting{ContainerCreating}; syncPod returns early
                            // without creating any containers and the pod worker
                            // retries on the next sync cycle.
                            // K8s ref: pkg/kubelet/kubelet.go:2204 — WaitForAttachAndMount
                            //          pkg/kubelet/kubelet_pods.go:2496 — defaultWaitingState
                            if crate::lifecycle::is_volume_wait_error(&e) {
                                warn!(
                                    "Pod {}/{} waiting for volume (will retry): {}",
                                    namespace, pod_name, err_msg
                                );
                                let key = build_key("pods", Some(namespace), pod_name);
                                if let Some(mut p) =
                                    stored_pod_of(self.storage.as_ref(), &key, &pod.metadata.uid)
                                        .await
                                {
                                    // Set container statuses to Waiting{ContainerCreating}
                                    let container_statuses: Vec<ContainerStatus> = p
                                        .spec
                                        .as_ref()
                                        .map(|s| {
                                            s.containers
                                                .iter()
                                                .map(|c| ContainerStatus {
                                                    name: c.name.clone(),
                                                    ready: false,
                                                    restart_count: 0,
                                                    state: Some(ContainerState {
                                                        waiting: Some(ContainerStateWaiting {
                                                            reason: Some(
                                                                "ContainerCreating".to_string(),
                                                            ),
                                                            message: None,
                                                        }),
                                                        ..Default::default()
                                                    }),
                                                    last_state: None,
                                                    image: Some(c.image.clone()),
                                                    image_id: None,
                                                    container_id: None,
                                                    started: Some(false),
                                                    allocated_resources: None,
                                                    allocated_resources_status: None,
                                                    resources: None,
                                                    user: None,
                                                    volume_mounts: None,
                                                    stop_signal: None,
                                                })
                                                .collect()
                                        })
                                        .unwrap_or_default();
                                    let original = p.clone();
                                    p.status =
                                        Some(self.volume_wait_pod_status(&p, container_statuses));
                                    self.apply_host_ips_to_pod(&mut p).await;
                                    if !pod_status_equal(&original, &p) {
                                        let _ = self.storage.update_status(&key, &p).await;
                                    }
                                }
                                return Ok(());
                            }

                            error!(
                                "Failed to start pod {}/{}: {}",
                                namespace, pod_name, err_msg
                            );

                            // Determine the error reason matching K8s container status reasons.
                            // Prefers typed downcast over substring sniffing — see upstream
                            // `pkg/kubelet/images/types.go` (sentinel errors) and
                            // `pkg/kubelet/kuberuntime/kuberuntime_container.go`.
                            let create_error_reason =
                                crate::lifecycle::reason_from_anyhow(&e).map(str::to_string);

                            if let Some(reason) = create_error_reason {
                                // Container creation/config error — pod stays Pending with
                                // container in Waiting state with appropriate reason.
                                let key = build_key("pods", Some(namespace), pod_name);
                                let fresh_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let mut new_pod = fresh_pod;

                                // Build container statuses with the failed container
                                let container_statuses: Option<Vec<ContainerStatus>> =
                                    new_pod.spec.as_ref().map(|spec| {
                                        spec.containers
                                            .iter()
                                            .map(|c| ContainerStatus {
                                                name: c.name.clone(),
                                                ready: false,
                                                restart_count: 0,
                                                state: Some(ContainerState {
                                                    waiting: Some(ContainerStateWaiting {
                                                        reason: Some(reason.clone()),
                                                        message: Some(err_msg.clone()),
                                                    }),
                                                    ..Default::default()
                                                }),
                                                last_state: None,
                                                image: Some(c.image.clone()),
                                                image_id: None,
                                                container_id: None,
                                                started: Some(false),
                                                allocated_resources: c
                                                    .resources
                                                    .as_ref()
                                                    .and_then(|r| r.requests.clone()),
                                                allocated_resources_status: None,
                                                resources: c.resources.clone(),
                                                user: None,
                                                volume_mounts: None,
                                                stop_signal: None,
                                            })
                                            .collect()
                                    });

                                // Get init container statuses — they may have run before the error
                                let init_container_statuses =
                                    self.get_init_container_statuses(&new_pod).await;

                                let qos = Self::compute_qos_class(&new_pod);
                                new_pod.status = Some(self.create_error_pod_status(
                                    &new_pod,
                                    reason,
                                    err_msg,
                                    container_statuses,
                                    init_container_statuses,
                                    qos,
                                ));
                                self.apply_host_ips_to_pod(&mut new_pod).await;

                                if let Err(e) = self.storage.update_status(&key, &new_pod).await {
                                    warn!(
                                        "Failed to update pod {}/{} status to container error: {}, retrying",
                                        namespace, pod_name, e
                                    );
                                    // CAS retry — re-read and apply status
                                    if let Ok(mut retry_pod) = self.storage.get::<Pod>(&key).await {
                                        retry_pod.status = new_pod.status.clone();
                                        let _ = self.storage.update_status(&key, &retry_pod).await;
                                    }
                                }
                            } else {
                                // Get init container statuses from Docker to capture
                                // actual exit codes for failed init containers
                                let key = build_key("pods", Some(namespace), pod_name);
                                let fresh_pod: Pod = match self.storage.get(&key).await {
                                    Ok(p) => p,
                                    _ => pod.clone(),
                                };
                                let init_container_statuses =
                                    self.get_init_container_statuses(&fresh_pod).await;
                                let qos = Self::compute_qos_class(&fresh_pod);
                                let mut new_pod = fresh_pod;

                                // We only reach start_pod (and thus this error handler)
                                // once every init container has completed — the init
                                // state machine above returns before start_pod is ever
                                // called while inits are pending/failing. So an
                                // unclassified error here is almost always an
                                // app-container / sandbox *creation* hiccup, NOT an init
                                // failure, and MUST NOT be reported as "Init container
                                // failed".
                                //
                                // Classify the error to decide the phase:
                                // - A genuinely terminal init failure (Never-policy init
                                //   container that exited non-zero) → Failed. Normally
                                //   surfaced by the state machine, kept here defensively.
                                // - A permanent host-port conflict → Failed: retrying
                                //   can never bind the port, so the pod is stuck.
                                //   K8s ref: pkg/kubelet/status/status_manager.go:629
                                // - Everything else (transient create/sandbox errors,
                                //   e.g. CRI contention) → stay Pending with containers
                                //   Waiting{ContainerCreating} and retry on the next sync
                                //   cycle. Upstream kubelet retries create errors in
                                //   syncPod regardless of restartPolicy; restartPolicy
                                //   Never only prevents restarting a container that has
                                //   already RUN and exited, not a creation hiccup.
                                //   K8s ref: pkg/kubelet/kubelet.go — syncPod retry;
                                //            pkg/kubelet/pod_workers.go — podWorkerLoop
                                let init_failed = init_container_failed_terminally(
                                    &new_pod,
                                    init_container_statuses.as_deref(),
                                );
                                let is_port_conflict = err_msg
                                    .contains("port is already allocated")
                                    || err_msg.contains("bind: address already in use");

                                if init_failed {
                                    new_pod.status = Some(
                                        self.init_failure_status(
                                            &new_pod,
                                            init_container_statuses,
                                            Phase::Failed,
                                            "FailedToStart",
                                            Some(qos),
                                        )
                                        .await,
                                    );
                                } else {
                                    self.apply_app_start_error_status(
                                        &mut new_pod,
                                        init_container_statuses,
                                        &err_msg,
                                        is_port_conflict,
                                        qos,
                                    )
                                    .await;
                                }

                                if let Err(e) = self.storage.update_status(&key, &new_pod).await {
                                    warn!(
                                        "Failed to update pod {}/{} status after start error: {}",
                                        namespace, pod_name, e
                                    );
                                }
                            }
                        }
                    }, // end inner match result
                } // end outer match timeout
            }
            // If pod is Pending but containers are already running, update to Running.
            // If a container has CreateContainerError/CreateContainerConfigError, retry starting it first.
            Phase::Pending if is_running => {
                // Check if any container is in CreateContainerError or CreateContainerConfigError
                let has_create_error = pod.status.as_ref()
                    .and_then(|s| s.container_statuses.as_ref())
                    .is_some_and(|statuses| {
                        statuses.iter().any(|cs| {
                            matches!(&cs.state, Some(ContainerState { waiting: Some(ContainerStateWaiting { reason: Some(r), .. }), .. }) if r == "CreateContainerError" || r == "CreateContainerConfigError")
                        })
                    });

                let should_update_running = if has_create_error {
                    // Retry starting — spec/annotations may have changed
                    debug!(
                        "Pod {}/{} has container creation error, retrying start",
                        namespace, pod_name
                    );
                    match self.start_pod_observed(pod).await {
                        Ok(_) => {
                            info!("Pod {}/{} retry succeeded", namespace, pod_name);
                            true // Now update to Running
                        }
                        Err(e) => {
                            debug!("Pod {}/{} retry still failing: {}", namespace, pod_name, e);
                            false // Stay in error state
                        }
                    }
                } else {
                    true // No error, proceed to Running
                };

                if should_update_running {
                    debug!(
                        "Pod {}/{} containers are running, updating status to Running",
                        namespace, pod_name
                    );

                    let key = build_key("pods", Some(namespace), pod_name);
                    let fresh_pod: Pod = match self.storage.get(&key).await {
                        Ok(p) => p,
                        _ => pod.clone(),
                    };

                    // Terminal phases are sticky — if a concurrent reconcile
                    // already set Succeeded/Failed in storage, don't regress to
                    // Running. Upstream parity: kubelet_pods.go:1934-1942
                    // generateAPIPodStatus ("pods are not allowed to
                    // transition out of terminal phases").
                    if should_skip_phase_write_for(
                        &fresh_pod,
                        fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                        &Phase::Running,
                    ) {
                        debug!(
                            "Pod {}/{} already terminal in storage ({:?}); not overwriting with Running",
                            namespace,
                            pod_name,
                            fresh_pod.status.as_ref().and_then(|s| s.phase.as_ref()),
                        );
                        return Ok(());
                    }

                    // Statuses are read AFTER the bounded IP wait (#2771).
                    let (container_statuses, pod_ip) = crate::poll::observe_running_status(
                        || async { self.get_container_statuses(&fresh_pod).await.ok() },
                        || async { self.pod_ips(&fresh_pod).await },
                        std::time::Duration::from_secs(10),
                        std::time::Duration::from_millis(150),
                    )
                    .await;
                    let (pod_ip, pod_i_ps) = Self::pod_ip_fields(pod_ip);

                    // Update status to Running
                    let mut new_pod = fresh_pod;
                    let qos = Self::compute_qos_class(&new_pod);
                    let init_container_statuses = self.get_init_container_statuses(&new_pod).await;

                    let conditions = Self::running_write_conditions(
                        &new_pod,
                        container_statuses.as_deref(),
                        init_container_statuses.as_deref(),
                    );

                    let ephemeral_container_statuses = self
                        .runtime
                        .get_ephemeral_container_statuses(&new_pod)
                        .await;

                    // generateAPIPodStatus (kubelet_pods.go:1889), see pod_status.rs.
                    let start_time = preserved_start_time(
                        new_pod.status.as_ref().and_then(|s| s.start_time),
                        chrono::Utc::now(),
                    );
                    let (host_ip, host_ips) = self.host_ip_fields();
                    new_pod.status = Some(self.generate_api_pod_status(
                        &new_pod,
                        crate::pod_status::ApiPodStatusInput {
                            resize_conditions: Vec::new(),
                            phase: Phase::Running,
                            message: Some("All containers started".to_string()),
                            reason: None,
                            host_ip,
                            host_ips,
                            pod_ip,
                            pod_ips: pod_i_ps,
                            conditions,
                            container_statuses,
                            init_container_statuses,
                            ephemeral_container_statuses,
                            qos_class: Some(qos),
                            start_time,
                            should_evict: None,
                        },
                    ));
                    self.apply_host_ips_to_pod(&mut new_pod).await;

                    // Use non-fatal update: if the write fails (e.g., concurrency conflict),
                    // the next sync will retry via the Pending+is_running path.
                    // Do NOT propagate the error — that causes update_pod_status_error to
                    // set the pod to Failed, which is unrecoverable.
                    if let Err(e) = self.storage.update_status(&key, &new_pod).await {
                        warn!(
                            "Failed to update pod {}/{} to Running (will retry): {}",
                            namespace, pod_name, e
                        );
                    }
                } // end if should_update_running
            }
            Phase::Running if is_running => {
                debug!("Pod {}/{} is running, checking health", namespace, pod_name);

                // In-place resize: the pod handed to `sync_pod` carries its
                // allocated resources; apply them to the running containers
                // and detect completion (kubelet.go:1987-1996, :2160-2172).
                // `SyncPod` returns when a kill fails
                // (kuberuntime_manager.go:1466-1475): nothing is killed or
                // started in this sync, only the status is published.
                let kill_failed = !self.sync_pod_resize(pod).await;

                // Refresh Secret/ConfigMap volumes so updates are reflected in running
                // pods: `ReprocessPod`, then the reconciler remounts (see below).
                self.volume_manager
                    .desired_state_of_world_populator
                    .reprocess_pod(&crate::volume_plugins::util::get_unique_pod_name(pod));

                // K8s computePodActions: check if any spec containers are MISSING from the
                // runtime and need to be (re)created. This happens when a container was never
                // started (e.g., after a StatefulSet PATCH recreates the pod) or was removed.
                if let Some(spec) = pod.spec.as_ref().filter(|_| !kill_failed) {
                    for container in &spec.containers {
                        if !self
                            .runtime
                            .container_exists(&pod.metadata.uid, &container.name)
                            .await
                        {
                            info!(
                                "Container {} missing for running pod {}/{}, creating",
                                container.name, namespace, pod_name
                            );
                            let empty_binds = std::collections::HashMap::new();
                            if let Err(e) = self
                                .start_resizable_container(
                                    pod,
                                    container,
                                    &empty_binds,
                                    pod.status.as_ref().and_then(|s| s.pod_ip.as_deref()),
                                )
                                .await
                            {
                                warn!(
                                    "Failed to create missing container {} for pod {}/{}: {}",
                                    container.name, namespace, pod_name, e
                                );
                            }
                        }
                    }
                }

                // Check if all spec containers have terminated (pause container may still be running).
                // This must happen before liveness probes, which may error on exited containers.
                {
                    let restart_policy = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.restart_policy.as_deref())
                        .unwrap_or("Always");

                    if restart_policy == "Never" || restart_policy == "OnFailure" {
                        if let Ok(container_statuses) = self.get_container_statuses(pod).await {
                            let all_terminated = !container_statuses.is_empty()
                                && container_statuses.iter().all(|cs| {
                                    matches!(
                                        cs.state,
                                        Some(ContainerState {
                                            terminated: Some(ContainerStateTerminated { .. }),
                                            ..
                                        })
                                    )
                                });

                            if all_terminated && restart_policy == "Never" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if exit_code != 0)
                                });
                                let terminal_phase = if any_failed {
                                    Phase::Failed
                                } else {
                                    Phase::Succeeded
                                };
                                let message = if any_failed {
                                    "Pod failed".to_string()
                                } else {
                                    "Pod completed successfully".to_string()
                                };

                                // Refresh init container statuses so completed init containers
                                // have ready=true in the final pod status.
                                // K8s ref: pkg/kubelet/prober/prober_manager.go — UpdatePodStatus
                                self.publish_terminal_status(
                                    pod,
                                    TerminalStatus {
                                        phase: terminal_phase,
                                        message: Some(message),
                                        container_statuses: Some(container_statuses),
                                        refresh_init_containers: true,
                                        ..Default::default()
                                    },
                                    |status| {
                                        // Update conditions — terminated pod is not Ready
                                        if let Some(ref mut conditions) = status.conditions {
                                            for c in conditions.iter_mut() {
                                                if c.condition_type == "Ready"
                                                    || c.condition_type == "ContainersReady"
                                                {
                                                    c.status = "False".to_string();
                                                    c.reason = Some("PodCompleted".to_string());
                                                }
                                            }
                                        }
                                    },
                                )
                                .await;
                                return Ok(());
                            }

                            if all_terminated && restart_policy == "OnFailure" {
                                let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if exit_code != 0)
                                });

                                if !any_failed {
                                    // All containers exited successfully.
                                    self.publish_terminal_status(
                                        pod,
                                        TerminalStatus {
                                            message: Some("Pod completed successfully".to_string()),
                                            container_statuses: Some(container_statuses),
                                            refresh_init_containers: true,
                                            kubelet_conditions: Some(
                                                Self::succeeded_pod_conditions(),
                                            ),
                                            ..Default::default()
                                        },
                                        |_| {},
                                    )
                                    .await;
                                    return Ok(());
                                }
                            }
                        }
                    }
                }

                // For restartPolicy=Always, detect exited containers and restart them.
                // Track restart counts and set CrashLoopBackOff when appropriate.
                // IMPORTANT: Use has_terminated_containers() instead of get_container_statuses()
                // to avoid running readiness probes here. Running probes twice per sync cycle
                // (once here and once in the readiness update below) causes the probe state
                // machine to advance twice, which can make intermittent probe results flip
                // the ready state from true to false within a single sync cycle.
                // Detect exited containers and restart them per restartPolicy,
                // paced by CrashLoopBackOff. restartCount is owned by the
                // per-container backoff map (incremented only on an actual
                // restart), NOT recomputed per sync observation.
                if !kill_failed {
                    self.reconcile_container_restarts(namespace, pod_name, pod, &HashSet::new())
                        .await;
                }

                // Start any ephemeral containers that aren't running yet.
                // Re-read the pod from storage to pick up ephemeral containers added
                // via PATCH since the last list() call.
                {
                    let key = build_key("pods", Some(namespace), pod_name);
                    let ec_pod: Pod = match self.storage.get(&key).await {
                        Ok(p) => p,
                        _ => pod.clone(),
                    };
                    if let Some(spec) = ec_pod.spec.as_ref().filter(|_| !kill_failed) {
                        if let Some(ecs) = &spec.ephemeral_containers {
                            let mut started_any = false;
                            for ec in ecs {
                                // Ephemeral containers are one-shot — never restart them.
                                // Skip if the container already exists in any state (running,
                                // exited, created). Only start truly new ephemeral containers.
                                if self
                                    .runtime
                                    .container_exists(&ec_pod.metadata.uid, &ec.name)
                                    .await
                                {
                                    continue;
                                }
                                info!(
                                    "Starting ephemeral container {} for pod {}/{}",
                                    ec.name, namespace, pod_name
                                );
                                // Convert EphemeralContainer to Container for start_container
                                let container = kubernetes_rs_common::resources::Container {
                                    name: ec.name.clone(),
                                    image: ec.image.clone(),
                                    command: ec.command.clone(),
                                    args: ec.args.clone(),
                                    env: ec.env.clone(),
                                    volume_mounts: ec.volume_mounts.clone(),
                                    resources: ec.resources.clone(),
                                    image_pull_policy: ec.image_pull_policy.clone(),
                                    security_context: ec.security_context.clone(),
                                    stdin: ec.stdin,
                                    tty: ec.tty,
                                    working_dir: ec.working_dir.clone(),
                                    ports: None,
                                    env_from: None,
                                    liveness_probe: None,
                                    readiness_probe: None,
                                    startup_probe: None,
                                    lifecycle: None,
                                    termination_message_path: ec.termination_message_path.clone(),
                                    termination_message_policy: ec
                                        .termination_message_policy
                                        .clone(),
                                    stdin_once: ec.stdin_once,
                                    restart_policy: None,
                                    resize_policy: None,
                                    volume_devices: None,
                                    ..Default::default()
                                };
                                let volume_paths = self
                                    .runtime
                                    .create_pod_volumes(&ec_pod)
                                    .await
                                    .unwrap_or_default();
                                if let Err(e) = self
                                    .runtime
                                    .start_container(
                                        &ec_pod,
                                        &container,
                                        &volume_paths,
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                {
                                    warn!("Failed to start ephemeral container {}: {}", ec.name, e);
                                } else {
                                    started_any = true;
                                }
                            }
                            // Update ephemeral container statuses after starting new ones
                            if started_any {
                                if let Ok(mut p) = self.storage.get::<Pod>(&key).await {
                                    let ec_statuses =
                                        self.runtime.get_ephemeral_container_statuses(&p).await;
                                    if let Some(ref mut status) = p.status {
                                        status.ephemeral_container_statuses = ec_statuses;
                                    }
                                    let _ = self.storage.update_status(&key, &p).await;
                                }
                            }
                        }
                    }
                }

                // Check liveness probes
                // check_liveness errors when the runtime cannot be queried: no
                // restart this sync, and the status update branch still runs.
                // The probers read the published status (`statusManager`); a
                // static pod's own object carries none.
                let mut probed = pod.clone();
                probed.status = load_readiness_pod(&*self.storage, namespace, pod_name, pod)
                    .await
                    .status;
                let liveness = match kill_failed {
                    true => Ok(Vec::new()),
                    false => self.runtime.check_liveness(&probed).await,
                };
                let failures = liveness.unwrap_or_else(|e| {
                    warn!(
                        "Liveness check of pod {}/{} failed: {}",
                        namespace, pod_name, e
                    );
                    Vec::new()
                });
                if !failures.is_empty() {
                    self.restart_probe_failed_containers(namespace, pod_name, pod, &failures)
                        .await;
                }
                // Resync projected/secret/configmap volumes (data may have changed).
                // Upstream's SyncPod calls `volumeManager.ReprocessPod`
                // (`volume_manager.go` `WaitForAttachAndMount`): the populator marks
                // the pod's volumes `RemountRequired` and the reconciler sets them up
                // again through the plugin.
                self.volume_manager
                    .desired_state_of_world_populator
                    .reprocess_pod(&crate::volume_plugins::util::get_unique_pod_name(pod));

                // Update container statuses with readiness info.
                // IMPORTANT: Read the fresh pod from storage so that
                // restart_count/last_state set during the restart path
                // above are preserved (the original `pod` variable is stale).
                let readiness_pod =
                    load_readiness_pod(&*self.storage, namespace, pod_name, pod).await;
                if let Ok(mut container_statuses) =
                    self.get_container_statuses(&readiness_pod).await
                {
                    // Gate each container's `ready` on its readiness probe
                    // (threshold + initialDelay tracked). Without this a
                    // running container is always ready, so a failing
                    // readiness probe never holds the pod not-ready. This
                    // is the single per-cycle readiness eval point (the
                    // restart path deliberately avoids probing — see the
                    // has_terminated_containers note above).
                    self.runtime
                        .apply_readiness(&readiness_pod, &mut container_statuses)
                        .await;
                    let mut init_container_statuses =
                        self.get_init_container_statuses(&readiness_pod).await;
                    if let Some(init_statuses) = init_container_statuses.as_mut() {
                        self.runtime
                            .apply_readiness(&readiness_pod, init_statuses)
                            .await;
                    }
                    // Gates/sidecars evaluated on `readiness_pod` (re-read
                    // above), NOT the cycle-start `pod`; see
                    // evaluate_pod_readiness (#2384, #2387).
                    let (containers_ready, all_ready) = evaluate_pod_readiness(
                        &readiness_pod,
                        &container_statuses,
                        init_container_statuses.as_deref(),
                    );

                    // Check if all containers have terminated (for Never/OnFailure restart policies)
                    let restart_policy = pod
                        .spec
                        .as_ref()
                        .and_then(|s| s.restart_policy.as_deref())
                        .unwrap_or("Always");

                    let all_terminated = !container_statuses.is_empty()
                        && container_statuses.iter().all(|cs| {
                            matches!(
                                cs.state,
                                Some(ContainerState {
                                    terminated: Some(ContainerStateTerminated { .. }),
                                    ..
                                })
                            )
                        });

                    if all_terminated && restart_policy == "Never" {
                        let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if exit_code != 0)
                                });
                        let terminal_phase = if any_failed {
                            Phase::Failed
                        } else {
                            Phase::Succeeded
                        };
                        let message = if any_failed {
                            "Pod failed".to_string()
                        } else {
                            "Pod completed successfully".to_string()
                        };

                        // Refresh init container statuses so completed init containers
                        // have ready=true in the final pod status.
                        // K8s ref: pkg/kubelet/prober/prober_manager.go — UpdatePodStatus
                        // Phase/message/statuses go through generateAPIPodStatus
                        // (kubelet_pods.go:1889-2020) and only the incarnation with
                        // the worker's UID is written (status_manager.go:1051-1060).
                        self.publish_terminal_status(
                            pod,
                            TerminalStatus {
                                phase: terminal_phase,
                                message: Some(message),
                                container_statuses: Some(container_statuses),
                                refresh_init_containers: true,
                                ..Default::default()
                            },
                            |status| {
                                // Update conditions — terminated pod is not Ready
                                if let Some(ref mut conditions) = status.conditions {
                                    for c in conditions.iter_mut() {
                                        if c.condition_type == "Ready"
                                            || c.condition_type == "ContainersReady"
                                        {
                                            c.status = "False".to_string();
                                            c.reason = Some("PodCompleted".to_string());
                                        }
                                    }
                                }
                            },
                        )
                        .await;
                        return Ok(());
                    }

                    if all_terminated && restart_policy == "OnFailure" {
                        let any_failed = container_statuses.iter().any(|cs| {
                                    matches!(cs.state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if exit_code != 0)
                                });

                        // A failed container is restarted on its own by
                        // `reconcile_container_restarts`; tearing the
                        // sandbox down would lose the dead containers.
                        if !any_failed {
                            // All containers exited 0 — transition to Succeeded
                            self.publish_terminal_status(
                                pod,
                                TerminalStatus {
                                    message: Some("Pod completed successfully".to_string()),
                                    container_statuses: Some(container_statuses),
                                    refresh_init_containers: true,
                                    kubelet_conditions: Some(Self::succeeded_pod_conditions()),
                                    ..Default::default()
                                },
                                |_| {},
                            )
                            .await;
                            return Ok(());
                        }
                    }

                    self.surface_crash_loop_back_off(&mut container_statuses, &readiness_pod);
                    if let Some(statuses) = init_container_statuses.as_mut() {
                        self.surface_crash_loop_back_off(statuses, &readiness_pod);
                    }

                    // Get pod IP (important for pods started by docker-compose)
                    let (pod_ip, pod_i_ps) = Self::pod_ip_fields(self.pod_ips(pod).await);

                    // Re-read pod from storage to get latest resourceVersion
                    // to avoid CAS conflicts when other controllers have
                    // updated the pod since we last read it.
                    let key = build_key("pods", Some(namespace), pod_name);
                    let mut new_pod: Pod = match self.storage.get::<Pod>(&key).await {
                        Ok(p) => p,
                        Err(_) => pod.clone(),
                    };
                    // Update ephemeral container statuses from Docker
                    let ephemeral_container_statuses = self
                        .runtime
                        .get_ephemeral_container_statuses(&new_pod)
                        .await;

                    // generateAPIPodStatus (kubelet_pods.go:1889): build
                    // the per-sync readiness status through the generator
                    // over the re-read pod.
                    if new_pod.status.is_some() {
                        // `determinePodResizeStatus(pod, podIsTerminal)`
                        // (kubelet_pods.go:1875, :1965): a Running pod
                        // is not terminal.
                        let resize_conditions = self
                            .resize
                            .resize_conditions_for_status(&new_pod.metadata.uid, false);
                        new_pod.status = Some(Self::running_branch_api_status(
                            &new_pod,
                            RunningBranchInput {
                                container_statuses,
                                init_container_statuses,
                                ephemeral_container_statuses,
                                containers_ready,
                                all_ready,
                                pod_ip,
                                pod_ips: pod_i_ps,
                                resize_conditions,
                                now: chrono::Utc::now(),
                            },
                        ));
                    }

                    // Skip update if status hasn't changed — avoids unnecessary
                    // resourceVersion bumps that cause CAS conflicts for kubectl replace.
                    // K8s kubelet uses status manager to diff before writing.
                    let old_status_json = serde_json::to_value(pod.status.as_ref()).ok();
                    let new_status_json = serde_json::to_value(new_pod.status.as_ref()).ok();
                    if old_status_json == new_status_json {
                        debug!(
                            "Pod {}/{} status unchanged, skipping update",
                            namespace, pod_name
                        );
                        return Ok(());
                    }

                    if let Err(e) = self.storage.update_status(&key, &new_pod).await {
                        // CAS conflict — re-read and retry once
                        debug!("Pod status update CAS conflict, retrying: {}", e);
                        if let Ok(mut fresh_pod) = self.storage.get::<Pod>(&key).await {
                            // observedGeneration MUST track the generation
                            // of the object we just re-read, not the stale
                            // value carried in new_pod / persisted earlier.
                            // A spec update that bumped generation is what
                            // caused this conflict; stamping the fresh
                            // generation here is how the kubelet converges
                            // observedGeneration under rapid parallel
                            // updates (#1170). Capture before the mut borrow.
                            let fresh_gen = fresh_pod.metadata.generation;
                            if let Some(ref mut status) = fresh_pod.status {
                                status.container_statuses = new_pod
                                    .status
                                    .as_ref()
                                    .and_then(|s| s.container_statuses.clone());
                                status.conditions =
                                    new_pod.status.as_ref().and_then(|s| s.conditions.clone());
                                status.message =
                                    new_pod.status.as_ref().and_then(|s| s.message.clone());
                                status.observed_generation = fresh_gen;
                                if let Some(ref new_status) = new_pod.status {
                                    if new_status.pod_ip.is_some() {
                                        status.pod_ip = new_status.pod_ip.clone();
                                        status.pod_i_ps = new_status.pod_i_ps.clone();
                                    }
                                }
                            }
                            if let Err(e2) = self.storage.update_status(&key, &fresh_pod).await {
                                warn!("Failed to update pod status after retry: {}", e2);
                            }
                        }
                    }
                }
            }
            Phase::Running if !is_running => {
                // Containers have stopped — decide based on restart policy
                let restart_policy = pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.restart_policy.as_deref())
                    .unwrap_or("Always");

                let container_statuses = self.get_container_statuses(pod).await.ok();
                let any_failed = container_statuses
                    .as_ref()
                    .map(|statuses| {
                        statuses.iter().any(|cs| {
                            matches!(cs.state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if exit_code != 0)
                        })
                    })
                    .unwrap_or(false);

                // Container-level restartPolicy / restartPolicyRules can restart
                // a container of an OnFailure or Never pod (`computePodActions`
                // via `ShouldContainerBeRestarted`), and keep an OnFailure pod
                // from restarting a container the rules say to leave.
                let restart_due =
                    restart_policy != "Always" && self.any_container_should_restart(pod).await;
                match restart_policy {
                    _ if restart_due => {
                        self.reconcile_container_restarts(
                            namespace,
                            pod_name,
                            pod,
                            &HashSet::new(),
                        )
                        .await;
                    }
                    "Always" => {
                        // Restart stopped containers individually, paced by
                        // per-container CrashLoopBackOff. restartCount is owned
                        // by the backoff map and advances ONLY on a real restart
                        // — never per sync observation (which previously inflated
                        // it to tens of thousands under the sync hot loop).
                        self.reconcile_container_restarts(
                            namespace,
                            pod_name,
                            pod,
                            &HashSet::new(),
                        )
                        .await;
                    }
                    "OnFailure" => {
                        if any_failed {
                            // Restart failed containers individually, paced by
                            // per-container CrashLoopBackOff (restartCount owned
                            // by the backoff map, advanced only on real restart).
                            self.reconcile_container_restarts(
                                namespace,
                                pod_name,
                                pod,
                                &HashSet::new(),
                            )
                            .await;
                        } else {
                            info!(
                                "Pod {}/{} completed successfully (restartPolicy=OnFailure)",
                                namespace, pod_name
                            );
                            self.publish_terminal_status(
                                pod,
                                TerminalStatus {
                                    message: Some("Pod completed successfully".to_string()),
                                    container_statuses: container_statuses.clone(),
                                    refresh_init_containers: true,
                                    kubelet_conditions: Some(Self::succeeded_pod_conditions()),
                                    ..Default::default()
                                },
                                Self::fixup_init_container_ready,
                            )
                            .await;
                        }
                    }
                    "Never" => {
                        let terminal_phase = if any_failed {
                            Phase::Failed
                        } else {
                            Phase::Succeeded
                        };
                        let message = if any_failed {
                            "Pod failed".to_string()
                        } else {
                            "Pod completed successfully".to_string()
                        };
                        info!(
                            "Pod {}/{} terminated (restartPolicy=Never, phase={:?})",
                            namespace, pod_name, terminal_phase
                        );
                        // A terminal pod is never Ready. `IsPodReady` (which
                        // the conformance suite checks) reads the Ready
                        // CONDITION, so set it False for BOTH terminal phases
                        // — not just Succeeded (the Failed case previously
                        // leaked the Running conditions with Ready=True).
                        let kubelet_conditions = if terminal_phase == Phase::Succeeded {
                            Self::succeeded_pod_conditions()
                        } else {
                            Self::failed_pod_conditions()
                        };
                        self.publish_terminal_status(
                            pod,
                            TerminalStatus {
                                phase: terminal_phase,
                                message: Some(message),
                                container_statuses: container_statuses.clone(),
                                refresh_init_containers: true,
                                kubelet_conditions: Some(kubelet_conditions),
                                ..Default::default()
                            },
                            Self::fixup_init_container_ready,
                        )
                        .await;
                    }
                    _ => {}
                }
            }
            Phase::Succeeded | Phase::Failed => {
                // Terminal phase is handled by the state machine above
                // (SyncPod → TerminatingPod → TerminatedPod).
                // This branch should not be reached for pods in SyncPod state
                // because needs_terminating transitions them first.
                debug!(
                    "Pod {}/{} reached terminal phase handler in SyncPod (should not happen)",
                    namespace, pod_name
                );
            }
            _ => {
                debug!(
                    "Pod {}/{} is in sync (phase: {:?}, running: {})",
                    namespace, pod_name, current_phase, is_running
                );
            }
        }

        Ok(())
    }

    /// The `kubecontainer.PodStatus.ContainerStatuses` fields
    /// `ShouldContainerBeRestarted` reads, for every regular container and
    /// restartable init container of `pod`. A container the runtime has never
    /// created has no entry (upstream: "never started, start it"); one that
    /// exited carries its exit code (a lookup failure reads as exit code 1, as
    /// the previous OnFailure gate did).
    async fn restart_statuses(&self, pod: &Pod) -> Vec<crate::lifecycle::RuntimeContainerStatus> {
        use crate::lifecycle::{RuntimeContainerState, RuntimeContainerStatus};
        let Some(spec) = pod.spec.as_ref() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let names = spec.containers.iter().map(|c| &c.name).chain(
            spec.init_containers
                .iter()
                .flatten()
                .filter(|ic| ic.restart_policy.as_deref() == Some("Always"))
                .map(|ic| &ic.name),
        );
        for name in names {
            let running = self
                .runtime
                .is_container_running(&pod.metadata.uid, name)
                .await
                .unwrap_or(true);
            if running {
                out.push(RuntimeContainerStatus {
                    name: name.clone(),
                    state: RuntimeContainerState::Running,
                    exit_code: 0,
                });
                continue;
            }
            if let Ok(code) = self
                .runtime
                .get_container_exit_code(&pod.metadata.uid, name)
                .await
            {
                out.push(RuntimeContainerStatus {
                    name: name.clone(),
                    state: RuntimeContainerState::Exited,
                    exit_code: code as i32,
                });
            }
        }
        out
    }

    /// Whether any container of `pod` is due a restart under
    /// `ShouldContainerBeRestarted` (init containers must have finished, as in
    /// `computePodActions`).
    async fn any_container_should_restart(&self, pod: &Pod) -> bool {
        let Some(spec) = pod.spec.as_ref() else {
            return false;
        };
        let (all_init_done, _, _) = self.runtime.compute_init_container_actions(pod).await;
        let statuses = self.restart_statuses(pod).await;
        spec.containers
            .iter()
            .filter(|_| all_init_done)
            .chain(
                spec.init_containers
                    .iter()
                    .flatten()
                    .filter(|ic| ic.restart_policy.as_deref() == Some("Always")),
            )
            .any(|c| {
                statuses.iter().any(|s| {
                    s.name == c.name && s.state == crate::lifecycle::RuntimeContainerState::Exited
                }) && crate::lifecycle::should_container_be_restarted(c, pod, &statuses)
            })
    }

    /// The liveness/startup half of `computePodActions`
    /// (kuberuntime_manager.go:1175-1232): kill each container that failed its
    /// probe, and restart it unless its restart policy is Never. The sandbox
    /// and the other containers are left alone.
    fn restart_probe_failed_containers<'a>(
        &'a self,
        namespace: &'a str,
        pod_name: &'a str,
        pod: &'a Pod,
        failures: &'a [ProbeFailure],
    ) -> impl std::future::Future<Output = ()> + 'a {
        Box::pin(async move {
            let Some(spec) = pod.spec.as_ref() else {
                return;
            };
            let mut restart = HashSet::new();
            for failure in failures {
                let name = &failure.container;
                let Some(container) = spec.containers.iter().find(|c| &c.name == name) else {
                    continue;
                };
                if !self.runtime.kill_probe_failed_container(pod, failure).await {
                    continue;
                }
                let will_restart = container
                    .restart_policy
                    .as_deref()
                    .or(spec.restart_policy.as_deref())
                    != Some("Never");
                let suffix = if will_restart {
                    ", will be restarted"
                } else {
                    ""
                };
                warn!("Container {name} of pod {namespace}/{pod_name} failed a probe{suffix}");
                if will_restart {
                    restart.insert(name.clone());
                }
            }
            if !restart.is_empty() {
                self.reconcile_container_restarts(namespace, pod_name, pod, &restart)
                    .await;
            }
        })
    }

    /// Detect terminated containers and restart them per the pod's
    /// `restartPolicy`, paced by per-container CrashLoopBackOff.
    ///
    /// `restartCount` is owned by [`RestartBackoff`] and advances **only on an
    /// actual restart** — not once per sync that happens to observe a
    /// terminated container, which is what previously drove the count to tens
    /// of thousands under the watch-driven sync hot loop. The first restart
    /// after a crash is immediate; each subsequent restart waits `backoff`
    /// (10s, doubling, capped at 5m) measured from the previous restart, so the
    /// observable `restartCount` advances slowly enough for clients to see each
    /// value. Volume binds are rebuilt via `create_pod_volumes` so a restarted
    /// container re-binds the SAME on-disk volumes (emptyDir data persists).
    ///
    /// K8s ref: `pkg/kubelet/kuberuntime/kuberuntime_manager.go`
    /// (computePodActions + doBackOff) and `client-go/util/flowcontrol.Backoff`.
    fn reconcile_container_restarts<'a>(
        &'a self,
        namespace: &'a str,
        pod_name: &'a str,
        pod: &'a Pod,
        killed: &'a HashSet<String>,
    ) -> impl std::future::Future<Output = ()> + 'a {
        Box::pin(self.reconcile_container_restarts_unboxed(namespace, pod_name, pod, killed))
    }

    async fn reconcile_container_restarts_unboxed(
        &self,
        namespace: &str,
        pod_name: &str,
        pod: &Pod,
        killed: &HashSet<String>,
    ) {
        // Never restart containers of a terminating pod: its containers are being
        // shut down on purpose, and restarting a sidecar mid-drain would keep the
        // pod alive past its grace period and prevent it from being finalized.
        if pod.metadata.deletion_timestamp.is_some() {
            return;
        }
        if !self.runtime.has_terminated_containers(pod).await {
            return;
        }
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        // `computePodActions` asks `ShouldContainerBeRestarted` per container
        // (pod restartPolicy, container restartPolicy and restartPolicyRules).
        let statuses = self.restart_statuses(pod).await;

        // NOTE: volume (re)projection is deferred to an actual restart below —
        // it must NOT run on every sync of a running pod. Re-projecting churns
        // the mounted files (write/chmod/chown), and a watcher like kube-proxy
        // exits on ANY change to its config file ("content ... was updated") →
        // CrashLoopBackOff. Upstream never re-projects a running pod's volumes
        // (they stay mounted; re-SetUp is a no-op via AtomicWriter); we rebuild
        // only when we're about to (re)start a container. `volume_paths` is
        // computed lazily on the first restart in this pass and reused.
        let mut volume_paths: Option<std::collections::HashMap<String, String>> = None;

        let now = Instant::now();

        // App containers must not be (re)started until every plain init
        // container has completed — a never-started app container reads as
        // "not running" here and would otherwise be started straight into a
        // pod whose init sequence is still failing. Upstream `computePodActions`
        // only adds app containers to the start set once init is complete
        // ("should not start app containers if init containers fail on a
        // RestartAlways pod"). Restartable init containers (sidecars) are exempt
        // — they run alongside init/app and are always eligible for restart.
        let (all_init_done, _, _) = self.runtime.compute_init_container_actions(pod).await;

        // Restart regular containers and restartable init containers (sidecars:
        // restartPolicy=Always) the same way. start_container handles both; the
        // backoff map keys on the (unique) container name. Plain init containers
        // run to completion and are not restarted here.
        let restartable_inits = spec
            .init_containers
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter(|ic| ic.restart_policy.as_deref() == Some("Always"));
        for c in spec
            .containers
            .iter()
            .filter(|_| all_init_done)
            .chain(restartable_inits)
        {
            if self
                .runtime
                .is_container_running(&pod.metadata.uid, &c.name)
                .await
                .unwrap_or(true)
            {
                continue; // still running — nothing to do
            }

            // kubecontainer.ShouldContainerBeRestarted (helpers.go:82-117): a
            // clean exit under OnFailure, a Never container, or a matching
            // restartPolicyRules Exit entry is terminal -- do not restart.
            // A container just killed for a failed probe or a resize is
            // restarted whatever it exited with (`computePodActions`).
            if !killed.contains(&c.name)
                && !crate::lifecycle::should_container_be_restarted(c, pod, &statuses)
            {
                continue;
            }

            // CrashLoopBackOff gate. The check-and-advance is atomic under the
            // lock, so even if two syncs race only one wins the restart.
            let bkey = format!("{}/{}/{}", namespace, pod_name, c.name);
            let do_restart = {
                let mut map = self.restart_backoff.lock().unwrap();
                match map.get_mut(&bkey) {
                    None => {
                        // First crash → restart immediately, seed the backoff.
                        map.insert(
                            bkey.clone(),
                            RestartBackoff {
                                restart_count: 1,
                                last_restart: now,
                                backoff: self.crash_loop_backoff_initial(),
                            },
                        );
                        true
                    }
                    Some(entry) => {
                        if now.duration_since(entry.last_restart) >= entry.backoff {
                            entry.restart_count += 1;
                            entry.last_restart = now;
                            entry.backoff = (entry.backoff * 2).min(self.crash_loop_backoff_max);
                            true
                        } else {
                            false // still within the backoff window
                        }
                    }
                }
            };

            if do_restart {
                // Rebuild volume bind paths now — only because we are actually
                // restarting a container (idempotent re-create; Memory-emptyDir
                // tmpfs and on-disk data persist as the same dir). Computed once
                // per reconcile pass and reused for any further restarts.
                if volume_paths.is_none() {
                    volume_paths = Some(
                        self.runtime
                            .create_pod_volumes(pod)
                            .await
                            .unwrap_or_default(),
                    );
                }
                let vp = volume_paths.as_ref().unwrap();
                let pod_ip = pod.status.as_ref().and_then(|s| s.pod_ip.as_deref());
                if let Err(e) = self.start_resizable_container(pod, c, vp, pod_ip).await {
                    debug!(
                        "Failed to restart container {} in pod {}/{}: {}",
                        c.name, namespace, pod_name, e
                    );
                } else {
                    info!(
                        "Restarted container {} in pod {}/{}",
                        c.name, namespace, pod_name
                    );
                }
            }
        }

        // Publish status: restartCount from the backoff map; any container still
        // Terminated here was NOT restarted this pass (backing off) → surface
        // Waiting/CrashLoopBackOff. Re-read the pod so we don't clobber a
        // concurrent writer.
        let key = build_key("pods", Some(namespace), pod_name);
        if let Ok(mut fresh_pod) = self.storage.get::<Pod>(&key).await {
            if let Ok(mut statuses) = self.get_container_statuses(&fresh_pod).await {
                self.overlay_restart_backoff(&mut statuses, &fresh_pod);
                self.surface_crash_loop_back_off(&mut statuses, &fresh_pod);
                // Restartable init containers (sidecars) carry their own
                // restart counts in init_container_statuses; overlay the backoff
                // map there too so a restarted sidecar reports its count.
                let mut init_statuses = self.get_init_container_statuses(&fresh_pod).await;
                if let Some(ref mut list) = init_statuses {
                    self.surface_crash_loop_back_off(list, &fresh_pod);
                    let map = self.restart_backoff.lock().unwrap();
                    for cs in list.iter_mut() {
                        if let Some(entry) =
                            map.get(&format!("{}/{}/{}", namespace, pod_name, cs.name))
                        {
                            cs.restart_count = cs.restart_count.max(entry.restart_count);
                        }
                    }
                }
                if let Some(ref mut s) = fresh_pod.status {
                    s.container_statuses = Some(statuses);
                    if init_statuses.is_some() {
                        s.init_container_statuses = init_statuses;
                    }
                }
                let _ = self.storage.update_status(&key, &fresh_pod).await;
            }
        }
    }

    /// Drop CrashLoopBackOff state for every container of a removed pod so the
    /// map does not grow without bound.
    fn forget_restart_backoff(&self, namespace: &str, pod_name: &str) {
        let prefix = format!("{}/{}/", namespace, pod_name);
        self.restart_backoff
            .lock()
            .unwrap()
            .retain(|k, _| !k.starts_with(&prefix));
    }

    /// Monotonicity safety net for `restartCount`. The primary source is now the
    /// CRI `metadata.attempt`, stamped at container (re)create from the prior
    /// persisted status (`cri_runtime::runtime::next_restart_attempt`, matching
    /// upstream `startContainer`). This overlay never LOWERS a count — it only
    /// raises it to the crash-loop [`RestartBackoff`] tally if that is somehow
    /// ahead — so a transient CRI read (e.g. mid sandbox recreation) can never
    /// regress a published count `1 → 0` (the container_probe NodeConformance
    /// spec). Applied everywhere statuses are published (#1514).
    fn overlay_restart_backoff(&self, statuses: &mut [ContainerStatus], pod: &Pod) {
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let pod_name = &pod.metadata.name;
        let map = self.restart_backoff.lock().unwrap();
        for cs in statuses.iter_mut() {
            if let Some(entry) = map.get(&format!("{}/{}/{}", namespace, pod_name, cs.name)) {
                cs.restart_count = cs.restart_count.max(entry.restart_count);
            }
        }
    }

    /// A terminated container that is backing off before its restart reads as
    /// `Waiting`/`CrashLoopBackOff` with the termination as `lastState`
    /// (`convertToAPIContainerStatuses`, kubelet_pods.go, for a container that
    /// `ShouldContainerBeRestarted`).
    fn surface_crash_loop_back_off(&self, statuses: &mut [ContainerStatus], pod: &Pod) {
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let map = self.restart_backoff.lock().unwrap();
        for cs in statuses.iter_mut() {
            let key = format!("{}/{}/{}", namespace, pod.metadata.name, cs.name);
            let Some(terminated) = cs.state.as_ref().and_then(|s| s.terminated.as_ref()) else {
                continue;
            };
            let exited = [crate::lifecycle::RuntimeContainerStatus {
                name: cs.name.clone(),
                state: crate::lifecycle::RuntimeContainerState::Exited,
                exit_code: terminated.exit_code,
            }];
            // An init container that exited 0 is not restarted
            // (kubelet_pods.go:2636-2643).
            let inits = spec
                .init_containers
                .iter()
                .flatten()
                .filter(|_| terminated.exit_code != 0);
            let restarts = spec.containers.iter().chain(inits).any(|c| {
                c.name == cs.name
                    && crate::lifecycle::should_container_be_restarted(c, pod, &exited)
            });
            if !map.contains_key(&key) || !restarts {
                continue;
            }
            cs.last_state = cs.state.take();
            cs.state = Some(ContainerState {
                waiting: Some(ContainerStateWaiting {
                    reason: Some("CrashLoopBackOff".to_string()),
                    message: Some("Back-off restarting failed container".to_string()),
                }),
                ..Default::default()
            });
            cs.ready = false;
            cs.started = Some(false);
        }
    }

    /// `ContainerRuntime::get_container_statuses` + the [`RestartBackoff`] overlay.
    /// All status-publish paths go through this so `restartCount` is monotonic
    /// and consistent regardless of CRI sandbox churn (#1514).
    async fn get_container_statuses(&self, pod: &Pod) -> Result<Vec<ContainerStatus>> {
        let mut statuses = self.runtime.get_container_statuses(pod).await?;
        self.overlay_restart_backoff(&mut statuses, pod);
        Ok(statuses)
    }

    /// Restartable-init (sidecar) variant — same backoff overlay (#1514).
    async fn get_init_container_statuses(&self, pod: &Pod) -> Option<Vec<ContainerStatus>> {
        let mut statuses = self.runtime.get_init_container_statuses(pod).await?;
        self.overlay_restart_backoff(&mut statuses, pod);
        Some(statuses)
    }

    /// The status `SyncPod` sets before it gives up on an unready network
    /// (kubelet.go:2028): the container and init container statuses observed in
    /// the runtime (`convertToAPIContainerStatuses`, kubelet_pods.go).
    async fn publish_observed_container_states(&self, pod: &Pod) -> Result<()> {
        let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
        let key = build_key("pods", Some(namespace), &pod.metadata.name);
        let containers = self.get_container_statuses(pod).await?;
        let init_containers = self.get_init_container_statuses(pod).await;
        let Some(mut fresh) = stored_pod_of(self.storage.as_ref(), &key, &pod.metadata.uid).await
        else {
            return Ok(());
        };
        let original = fresh.clone();
        let status = fresh.status.get_or_insert_with(|| PodStatus {
            phase: Some(Phase::Pending),
            ..Default::default()
        });
        let containers = observed_statuses(containers, status.container_statuses.as_deref(), false);
        if containers.iter().any(|c| !c.ready) {
            status.conditions = Some(Self::merge_pod_conditions(
                status.conditions.as_deref().unwrap_or(&[]),
                Self::not_ready_pod_conditions(),
            ));
        }
        status.container_statuses = Some(containers);
        if let Some(observed) = init_containers {
            status.init_container_statuses = Some(observed_statuses(
                observed,
                status.init_container_statuses.as_deref(),
                true,
            ));
        }
        if !pod_status_equal(&original, &fresh) {
            self.storage.update_status(&key, &fresh).await?;
        }
        Ok(())
    }

    /// Record one more failed terminal finalize for `key` (the object is still
    /// present after a reported removal) and return the new attempt count (#1157).
    fn record_terminal_finalize_failure(&self, key: &str) -> u32 {
        let mut m = self.terminal_finalize_failures.lock().unwrap();
        let entry = m.entry(key.to_string()).or_insert((0, Instant::now()));
        entry.0 += 1;
        entry.1 = Instant::now();
        entry.0
    }

    /// Forget any terminal-finalize failure record for `key` (the object is now
    /// gone, so the next delete starts fresh).
    fn clear_terminal_finalize_failure(&self, key: &str) {
        self.terminal_finalize_failures.lock().unwrap().remove(key);
    }

    /// `Some(remaining)` when `key` has a pending terminal-finalize backoff that
    /// has not yet elapsed — the caller should skip re-terminating this cycle.
    /// `None` when there is no record or the window has passed (retry now).
    fn terminal_finalize_backoff_remaining(&self, key: &str) -> Option<Duration> {
        let m = self.terminal_finalize_failures.lock().unwrap();
        let (count, last) = m.get(key)?;
        terminal_finalize_backoff(*count).checked_sub(last.elapsed())
    }

    /// Preserve `last_transition_time` from existing conditions whose
    /// type+status match the incoming ones. Without this every status
    /// sync re-stamps the time → pod_status_equal returns false → write
    /// → watch event → next sync repeats. Hot loop at ~30 Hz per pod.
    pub fn merge_pod_conditions(
        existing: &[PodCondition],
        mut incoming: Vec<PodCondition>,
    ) -> Vec<PodCondition> {
        for new in incoming.iter_mut() {
            if let Some(prev) = existing
                .iter()
                .find(|c| c.condition_type == new.condition_type && c.status == new.status)
            {
                new.last_transition_time = prev.last_transition_time;
            }
        }
        // Preserve existing conditions this writer doesn't manage — notably the
        // custom conditions a readinessGate refers to, supplied out-of-band via
        // the pod status subresource. Without this the kubelet clobbers them on
        // every status sync and the readinessGate can never be satisfied.
        for prev in existing {
            if !incoming
                .iter()
                .any(|c| c.condition_type == prev.condition_type)
            {
                incoming.push(prev.clone());
            }
        }
        incoming
    }

    fn incomplete_init_container_names(
        pod: &Pod,
        init_statuses: Option<&[ContainerStatus]>,
    ) -> Vec<String> {
        pod.spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .map(|init_containers| {
                init_containers
                    .iter()
                    .filter(|container| {
                        !init_container_completed_successfully(init_statuses, &container.name)
                    })
                    .map(|container| container.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn pod_initializing_container_statuses(pod: &Pod) -> Option<Vec<ContainerStatus>> {
        pod.spec.as_ref().map(|spec| {
            spec.containers
                .iter()
                .map(|container| ContainerStatus {
                    name: container.name.clone(),
                    ready: false,
                    restart_count: 0,
                    state: Some(ContainerState {
                        waiting: Some(ContainerStateWaiting {
                            reason: Some("PodInitializing".to_string()),
                            message: None,
                        }),
                        ..Default::default()
                    }),
                    last_state: None,
                    image: Some(container.image.clone()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: container
                        .resources
                        .as_ref()
                        .and_then(|r| r.requests.clone()),
                    allocated_resources_status: None,
                    resources: container.resources.clone(),
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                })
                .collect()
        })
    }

    /// Status for a pod waiting on a volume source: Pending with every app
    /// container `Waiting{ContainerCreating}` (`defaultWaitingState`,
    /// kubelet_pods.go:2496) and the not-ready conditions, generated through
    /// `generate_api_pod_status` (kubelet_pods.go:1889 generateAPIPodStatus)
    /// over the pod's last published runtime observations. The caller applies
    /// the host-IP block afterwards.
    pub fn volume_wait_pod_status(
        &self,
        pod: &Pod,
        container_statuses: Vec<ContainerStatus>,
    ) -> PodStatus {
        let mut input = crate::pod_status::ApiPodStatusInput::from_prior(
            pod,
            Phase::Pending,
            None,
            None,
            self.host_ip_fields(),
            chrono::Utc::now(),
        );
        input.conditions = Self::not_ready_pod_conditions();
        input.container_statuses = Some(container_statuses);
        self.generate_api_pod_status(pod, input)
    }

    /// Pending status for a container creation/config error (typed CRI
    /// reason), generated through `generate_api_pod_status`
    /// (pkg/kubelet/kubelet_pods.go:1889 generateAPIPodStatus). The caller
    /// applies the host-IP block afterwards.
    pub fn create_error_pod_status(
        &self,
        pod: &Pod,
        reason: String,
        err_msg: String,
        container_statuses: Option<Vec<ContainerStatus>>,
        init_container_statuses: Option<Vec<ContainerStatus>>,
        qos: String,
    ) -> PodStatus {
        let start_time = preserved_start_time(
            pod.status.as_ref().and_then(|s| s.start_time),
            chrono::Utc::now(),
        );
        let (host_ip, host_ips) = self.host_ip_fields();
        self.generate_api_pod_status(
            pod,
            crate::pod_status::ApiPodStatusInput {
                resize_conditions: Vec::new(),
                phase: Phase::Pending,
                message: Some(err_msg),
                reason: Some(reason),
                host_ip,
                host_ips,
                pod_ip: None,
                pod_ips: None,
                conditions: Vec::new(),
                container_statuses,
                init_container_statuses,
                ephemeral_container_statuses: None,
                qos_class: Some(qos),
                start_time,
                should_evict: None,
            },
        )
    }

    /// Status for an app-container start error (init not terminally failed),
    /// followed by the host-IP block of `generateAPIPodStatus`
    /// (kubelet_pods.go:2005-2040).
    pub async fn apply_app_start_error_status(
        &self,
        new_pod: &mut Pod,
        init_container_statuses: Option<Vec<ContainerStatus>>,
        err_msg: &str,
        is_port_conflict: bool,
        qos: String,
    ) {
        // App-container start error. Waiting{ContainerCreating}
        // carries the error message; phase is Failed only for a
        // permanent port conflict, otherwise Pending to retry.
        let phase = if is_port_conflict {
            Phase::Failed
        } else {
            Phase::Pending
        };
        let conditions = if is_port_conflict {
            Self::failed_pod_conditions()
        } else {
            Self::not_ready_pod_conditions()
        };
        // App containers blocked behind an incomplete
        // init container must report PodInitializing (not
        // ContainerCreating), and carry no init-error
        // message — the failure belongs on the init
        // container's status. Genuine app-container start
        // errors (init already done) keep ContainerCreating
        // + the error message. Mirrors upstream
        // convertToAPIContainerStatuses (kubelet_pods.go).
        let app_reason = app_container_waiting_reason(new_pod, init_container_statuses.as_deref());
        let app_message = if app_reason == "PodInitializing" {
            None
        } else {
            Some(err_msg.to_string())
        };
        let container_statuses: Option<Vec<ContainerStatus>> = new_pod.spec.as_ref().map(|spec| {
            spec.containers
                .iter()
                .map(|c| ContainerStatus {
                    name: c.name.clone(),
                    ready: false,
                    restart_count: 0,
                    state: Some(ContainerState {
                        waiting: Some(ContainerStateWaiting {
                            reason: Some(app_reason.to_string()),
                            message: app_message.clone(),
                        }),
                        ..Default::default()
                    }),
                    last_state: None,
                    image: Some(c.image.clone()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: c.resources.as_ref().and_then(|r| r.requests.clone()),
                    allocated_resources_status: None,
                    resources: c.resources.clone(),
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                })
                .collect()
        });
        // generateAPIPodStatus (kubelet_pods.go:1889), see pod_status.rs.
        let prior = new_pod.status.as_ref();
        let (host_ip, host_ips) = self.host_ip_fields();
        let input = crate::pod_status::ApiPodStatusInput {
            resize_conditions: Vec::new(),
            phase,
            message: Some(err_msg.to_string()),
            reason: Some("FailedToStart".to_string()),
            host_ip: prior.and_then(|s| s.host_ip.clone()).or(host_ip),
            host_ips: prior.and_then(|s| s.host_i_ps.clone()).or(host_ips),
            pod_ip: prior.and_then(|s| s.pod_ip.clone()),
            pod_ips: prior.and_then(|s| s.pod_i_ps.clone()),
            conditions,
            container_statuses,
            init_container_statuses,
            ephemeral_container_statuses: prior
                .and_then(|s| s.ephemeral_container_statuses.clone()),
            qos_class: Some(qos),
            start_time: preserved_start_time(prior.and_then(|s| s.start_time), chrono::Utc::now()),
            should_evict: None,
        };
        new_pod.status = Some(self.generate_api_pod_status(new_pod, input));
        self.apply_host_ips_to_pod(new_pod).await;
    }

    /// A Pending pod waiting on a sidecar's startup probe: run the probe
    /// workers, which upstream starts for every admitted pod
    /// (`probeManager.AddPod`), and publish the result (`UpdatePodStatus`).
    async fn sync_starting_sidecar(&self, key: &str, mut pod: Pod) {
        if let Err(e) = self.runtime.check_liveness(&pod).await {
            warn!("Liveness check of pod {} failed: {}", pod.metadata.name, e);
        }
        let mut statuses = self.get_init_container_statuses(&pod).await;
        if let Some(list) = statuses.as_mut() {
            self.runtime.apply_readiness(&pod, list).await;
        }
        let container_statuses = self.get_container_statuses(&pod).await.ok();
        self.init_start_pending_status(&mut pod, statuses.clone())
            .await;
        if let Some(mut status) = pod.status.take() {
            status.container_statuses = container_statuses;
            // `generateAPIPodStatus` regenerates the conditions on every write
            // (kubelet_pods.go:1992-2000).
            let conditions = crate::pod_conditions::generate_pod_conditions(
                &pod,
                status.conditions.as_deref().unwrap_or_default(),
                status.container_statuses.as_deref(),
                statuses.as_deref(),
                &Phase::Pending,
                chrono::Utc::now(),
            );
            status.conditions = Some(conditions);
            pod.status = Some(status);
        }
        let _ = self.storage.update_status(key, &pod).await;
    }

    /// Init-container start-path status write: the `Phase::Pending` +
    /// reason `PodInitializing` status this path used to publish in place
    /// (re-published init-container statuses + the `PodInitializing` reason,
    /// everything else carried over). Now built through the single generator
    /// (kubelet_pods.go:1889 generateAPIPodStatus) and followed by the host-IP
    /// block (kubelet_pods.go:2005-2040), so a hostNetwork pod's status inherits
    /// the node IPs as PodIPs too.
    ///
    /// The input pod is the fresh (re-read) pod; the generator's
    /// non-kubelet-condition preservation and host-IP/QoS/startTime carry-over
    /// read `pod.status`. The helper is a no-op when the pod has no status.
    pub async fn init_start_pending_status(
        &self,
        pod: &mut Pod,
        init_statuses: Option<Vec<ContainerStatus>>,
    ) {
        if pod.status.is_none() {
            return;
        }
        let mut input = crate::pod_status::ApiPodStatusInput::from_prior(
            pod,
            Phase::Pending,
            Some("PodInitializing".to_string()),
            None,
            self.host_ip_fields(),
            chrono::Utc::now(),
        );
        input.init_container_statuses = init_statuses;
        self.set_sandbox_condition(pod, &mut input);
        pod.status = Some(crate::pod_status::generate_api_pod_status(pod, input));
        self.apply_host_ips_to_pod(pod).await;
    }

    /// `build_init_failure_status` followed by the host-IP block of
    /// `generateAPIPodStatus` (kubelet_pods.go:2005-2040), so the init-failure
    /// write also carries hostNetwork PodIPs and records
    /// `HostIPsIPFamilyMismatch`.
    pub async fn init_failure_status(
        &self,
        pod: &Pod,
        init_statuses: Option<Vec<ContainerStatus>>,
        phase: Phase,
        reason: &str,
        qos: Option<String>,
    ) -> PodStatus {
        let status = Self::build_init_failure_status(
            pod,
            self.host_ip_fields(),
            init_statuses,
            phase,
            reason,
            qos,
        );
        let mut scratch = pod.clone();
        scratch.status = Some(status);
        self.apply_host_ips_to_pod(&mut scratch).await;
        scratch.status.unwrap_or_default()
    }

    pub fn build_init_failure_status(
        pod: &Pod,
        (host_ip, host_i_ps): HostIpFields,
        init_statuses: Option<Vec<ContainerStatus>>,
        phase: Phase,
        reason: &str,
        qos: Option<String>,
    ) -> PodStatus {
        let incomplete_inits = Self::incomplete_init_container_names(pod, init_statuses.as_deref());
        let message = if !incomplete_inits.is_empty() {
            format!(
                "containers with incomplete status: [{}]",
                incomplete_inits.join(" ")
            )
        } else {
            "Init container failed".to_string()
        };
        let prior_status = pod.status.as_ref();

        // generateAPIPodStatus (kubelet_pods.go:1889), see pod_status.rs.
        crate::pod_status::generate_api_pod_status(
            pod,
            crate::pod_status::ApiPodStatusInput {
                resize_conditions: Vec::new(),
                phase,
                message: Some(message),
                reason: Some(reason.to_string()),
                host_ip: prior_status
                    .and_then(|status| status.host_ip.clone())
                    .or(host_ip),
                host_ips: prior_status
                    .and_then(|status| status.host_i_ps.clone())
                    .or(host_i_ps),
                pod_ip: prior_status.and_then(|status| status.pod_ip.clone()),
                pod_ips: prior_status.and_then(|status| status.pod_i_ps.clone()),
                conditions: Self::init_failed_pod_conditions(&incomplete_inits),
                container_statuses: Self::pod_initializing_container_statuses(pod),
                init_container_statuses: init_statuses,
                ephemeral_container_statuses: prior_status
                    .and_then(|status| status.ephemeral_container_statuses.clone()),
                qos_class: qos.or_else(|| prior_status.and_then(|status| status.qos_class.clone())),
                start_time: preserved_start_time(
                    prior_status.and_then(|status| status.start_time),
                    chrono::Utc::now(),
                ),
                should_evict: None,
            },
        )
    }

    /// Build the standard pod conditions with ContainersReady and Ready set
    /// independently. ContainersReady reflects only container/sidecar readiness;
    /// Ready additionally requires every spec.readinessGates condition to be True
    /// (upstream GeneratePodReadyCondition). Initialized and PodScheduled are
    /// always True here (the pod has been admitted and its containers created).
    fn pod_readiness_conditions(containers_ready: bool, pod_ready: bool) -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        let bool_str = |b: bool| if b { "True" } else { "False" }.to_string();
        let not_ready_reason = |b: bool| {
            if b {
                (None, None)
            } else {
                (
                    Some("ContainersNotReady".to_string()),
                    Some("containers or readiness gates not ready".to_string()),
                )
            }
        };
        let (cr_reason, cr_msg) = not_ready_reason(containers_ready);
        let (rd_reason, rd_msg) = not_ready_reason(pod_ready);
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: bool_str(containers_ready),
                reason: cr_reason,
                message: cr_msg,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: bool_str(pod_ready),
                reason: rd_reason,
                message: rd_msg,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// The per-sync Running-branch API status (the readiness re-evaluation
    /// block in `sync_pod`'s `Phase::Running if is_running` arm), built
    /// through `generate_api_pod_status` (kubelet_pods.go:1889).
    ///
    /// Mirrors the semantics of the in-place mutation this replaces:
    /// - container, init and ephemeral statuses are the fresh observations;
    /// - the message always reflects the fresh readiness verdict;
    /// - pod-IP fields only overwrite the prior values when fresh IPs were
    ///   observed and differ (host-IP fields are left untouched);
    /// - `resize` / `allocatedResources` / `resourceClaimStatuses` /
    ///   `nominatedNodeName` carry over from the prior status (the generator
    ///   does this);
    /// - `observedGeneration` tracks the re-read object's generation.
    ///
    /// `pod` is the re-read (fresh) pod whose prior status backs the merge, so
    /// `pod.status` is the cache. Callers must not pass a pod without a status:
    /// the generator's non-kubelet-condition preservation and host-IP
    /// carry-over read `pod.status`.
    pub fn running_branch_api_status(pod: &Pod, input: RunningBranchInput) -> PodStatus {
        let RunningBranchInput {
            container_statuses,
            init_container_statuses,
            ephemeral_container_statuses,
            containers_ready,
            all_ready,
            pod_ip,
            pod_ips,
            resize_conditions,
            now,
        } = input;
        let prior = pod.status.as_ref();

        // Overwrite pod-IP fields only when fresh IPs were observed AND
        // differ from the prior values; otherwise carry the prior ones (this
        // is the exact condition of the in-place block this replaces).
        let ips_of = |v: &Option<Vec<PodIP>>| {
            v.as_ref()
                .map(|v| v.iter().map(|p| p.ip.clone()).collect::<Vec<_>>())
        };
        let prior_pod_ips = prior.and_then(|s| s.pod_i_ps.clone());
        let fresh_ips_differ = pod_ip.is_some() && ips_of(&prior_pod_ips) != ips_of(&pod_ips);
        let (input_pod_ip, input_pod_ips) = if fresh_ips_differ {
            (pod_ip.clone(), pod_ips.clone())
        } else {
            (prior.and_then(|s| s.pod_ip.clone()), prior_pod_ips.clone())
        };

        // Carry host-IP fields over verbatim (the host-IP block lives in
        // apply_host_ips_to_pod, which this block does not call).
        let host_ip = prior.and_then(|s| s.host_ip.clone());
        let host_ips = prior.and_then(|s| s.host_i_ps.clone());

        // Time preservation is applied to kubelet-owned conditions only — the
        // generator preserves non-kubelet conditions (e.g. DisruptionTarget)
        // from the prior status, so they must not be merged here or they would
        // be duplicated.
        let prior_kubelet_conditions: Vec<PodCondition> = prior
            .and_then(|s| s.conditions.as_ref())
            .map(|cs| {
                cs.iter()
                    .filter(|c| crate::pod_status::pod_condition_by_kubelet(&c.condition_type))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let mut incoming = Vec::new();
        crate::pod_conditions::carry_pod_ready_to_start_containers(
            &prior_kubelet_conditions,
            &mut incoming,
        );
        incoming.extend(Self::pod_readiness_conditions(containers_ready, all_ready));
        let conditions = Self::merge_pod_conditions(&prior_kubelet_conditions, incoming);

        // Deliberate divergence kept from the pre-migration Running branch:
        // the message is refreshed on every sync (upstream generateAPIPodStatus
        // copies the old Reason/Message when the phase is unchanged).
        let message = Some(
            if all_ready {
                "All containers ready"
            } else if containers_ready {
                "Waiting on pod readiness gates"
            } else {
                "Some containers not ready"
            }
            .to_string(),
        );

        crate::pod_status::generate_api_pod_status(
            pod,
            crate::pod_status::ApiPodStatusInput {
                phase: Phase::Running,
                message,
                reason: None,
                host_ip,
                host_ips,
                pod_ip: input_pod_ip,
                pod_ips: input_pod_ips,
                conditions,
                container_statuses: Some(container_statuses),
                init_container_statuses,
                ephemeral_container_statuses,
                qos_class: prior.and_then(|s| s.qos_class.clone()),
                start_time: preserved_start_time(prior.and_then(|s| s.start_time), now),
                should_evict: None,
                resize_conditions,
            },
        )
    }

    /// Conditions for the first Running status write, generated the way
    /// upstream's `generateAPIPodStatus` does (kubelet_pods.go:1992-1994) from
    /// the observed container statuses and the pod's existing conditions (the
    /// readiness-gate conditions live there). Containers with a readiness probe
    /// have not been probed yet, so they count as not ready here, as the
    /// prober manager reports them before the first result; the per-cycle sync
    /// then flips them. Replaces the hand-written all-True/not-ready sets.
    fn running_write_conditions(
        pod: &Pod,
        container_statuses: Option<&[ContainerStatus]>,
        init_container_statuses: Option<&[ContainerStatus]>,
    ) -> Vec<PodCondition> {
        let spec = pod.spec.as_ref();
        let unprobed = |statuses: Option<&[ContainerStatus]>, probed: &dyn Fn(&str) -> bool| {
            statuses.map(|list| {
                list.iter()
                    .cloned()
                    .map(|mut s| {
                        if probed(&s.name) {
                            s.ready = false;
                        }
                        s
                    })
                    .collect::<Vec<_>>()
            })
        };
        let regular = unprobed(container_statuses, &|n| {
            spec.is_some_and(|sp| {
                sp.containers
                    .iter()
                    .any(|c| c.name == n && c.readiness_probe.is_some())
            })
        });
        let init = unprobed(init_container_statuses, &|n| {
            spec.and_then(|sp| sp.init_containers.as_ref())
                .is_some_and(|ics| {
                    ics.iter().any(|c| {
                        c.name == n
                            && c.restart_policy.as_deref() == Some("Always")
                            && c.readiness_probe.is_some()
                    })
                })
        });
        let existing = pod
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_deref())
            .unwrap_or(&[]);
        crate::pod_conditions::generate_pod_conditions(
            pod,
            existing,
            regular.as_deref(),
            init.as_deref(),
            &Phase::Running,
            chrono::Utc::now(),
        )
    }

    fn not_ready_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some("Not all containers are ready".to_string()),
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some("Not all containers are ready".to_string()),
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// Fix up init container ready status per K8s prober_manager.go:377.
    /// For non-restartable init containers, if terminated with exit_code=0,
    /// set ready=true. This must run on EVERY status write, not just deletion.
    fn fixup_init_container_ready(status: &mut PodStatus) {
        if let Some(ref mut ics) = status.init_container_statuses {
            for ic in ics.iter_mut() {
                if let Some(ContainerState {
                    terminated: Some(ContainerStateTerminated { exit_code, .. }),
                    ..
                }) = &ic.state
                {
                    if *exit_code == 0 {
                        ic.ready = true;
                        ic.started = Some(true);
                    }
                }
            }
        }
    }

    /// Build conditions for a pod that has succeeded (all containers completed successfully).
    /// K8s ref: pkg/kubelet/status/generate.go — PodCompleted reason
    fn succeeded_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("PodCompleted".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// Conditions for a pod that has reached the terminal `Failed` phase
    /// (e.g. restartPolicy=Never with a non-zero container exit). Like the
    /// Succeeded set, `Ready` and `ContainersReady` MUST be `False` —
    /// `podutil.IsPodReady` (which the conformance suite checks) keys off the
    /// `Ready` condition, not the container `ready` field.
    fn failed_pod_conditions() -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("PodFailed".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("PodFailed".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// Build conditions for a pod whose init containers failed.
    pub fn init_failed_pod_conditions(incomplete_init_names: &[String]) -> Vec<PodCondition> {
        let now = Some(chrono::Utc::now());
        let msg = if !incomplete_init_names.is_empty() {
            format!(
                "containers with incomplete status: [{}]",
                incomplete_init_names.join(" ")
            )
        } else {
            "Init container failed".to_string()
        };
        vec![
            PodCondition {
                condition_type: "Initialized".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotInitialized".to_string()),
                message: Some(msg.clone()),
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "PodScheduled".to_string(),
                status: "True".to_string(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "ContainersReady".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some(msg.clone()),
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
            PodCondition {
                condition_type: "Ready".to_string(),
                status: "False".to_string(),
                reason: Some("ContainersNotReady".to_string()),
                message: Some(msg),
                last_probe_time: None,
                last_transition_time: now,
                observed_generation: None,
            },
        ]
    }

    /// The pod's `status.qosClass`, as upstream `generateAPIPodStatus` sets it
    /// (`apiPodStatus.QOSClass = v1qos.GetPodQOS(pod)`,
    /// `pkg/kubelet/kubelet_pods.go:2097`).
    ///
    /// Delegates to [`kubernetes_rs_common::qos::compute_pod_qos`], the one port
    /// of `ComputePodQOS`, so the class the kubelet publishes, the class the
    /// eviction manager ranks pods by, and the class the api-server wrote at
    /// create time are the same computation.
    fn compute_qos_class(pod: &Pod) -> String {
        kubernetes_rs_common::qos::compute_pod_qos(pod)
            .as_str()
            .to_string()
    }

    pub async fn update_pod_status(
        &self,
        pod: &Pod,
        phase: Phase,
        reason: Option<&str>,
        message: Option<&str>,
    ) -> Result<()> {
        self.update_pod_status_with_condition(pod, phase, reason, message, None)
            .await
    }

    /// [`Self::update_pod_status`] with a condition set on the generated
    /// status, as the status func of a `killPodFunc` does.
    async fn update_pod_status_with_condition(
        &self,
        pod: &Pod,
        phase: Phase,
        reason: Option<&str>,
        message: Option<&str>,
        condition: Option<PodCondition>,
    ) -> Result<()> {
        let key = build_key(
            "pods",
            pod.metadata.namespace.as_deref(),
            &pod.metadata.name,
        );

        // Read the fresh pod from storage so we preserve container_statuses,
        // init_container_statuses, conditions, pod_ip, start_time, etc.
        // Constructing a fresh PodStatus would WIPE those fields — destructive
        // when called on a failure path of a previously-Running pod.
        let mut new_pod = match self.storage.get::<Pod>(&key).await {
            Ok(p) => p,
            Err(_) => pod.clone(),
        };

        // Terminal pod phases are STICKY. If storage already reports the pod
        // as Succeeded/Failed, refuse to regress it to a non-terminal phase
        // (and never rewrite one terminal phase into the other). Without this
        // a Succeeded pod could flap back to Running; the job controller then
        // deletes that Running pod on job completion while its completion
        // index stays counted, dropping the index from the pod listing — the
        // Indexed Job conformance flake (#1048).
        // Upstream parity: pkg/kubelet/kubelet_pods.go:1934-1942
        // generateAPIPodStatus — "pods are not allowed to transition out of
        // terminal phases" forces the computed phase back to the API
        // server's terminal value ("Pod attempted illegal phase transition").
        let current_phase = new_pod.status.as_ref().and_then(|s| s.phase.clone());
        if should_skip_phase_write_for(&new_pod, current_phase.as_ref(), &phase) {
            debug!(
                "refusing to regress terminal phase of pod {}/{}: storage={:?} requested={:?} (upstream: generateAPIPodStatus illegal-phase-transition guard)",
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                pod.metadata.name,
                current_phase,
                phase,
            );
            return Ok(());
        }

        let original = new_pod.clone();

        // generateAPIPodStatus (kubelet_pods.go:1889), see pod_status.rs:
        // observed fields carry over, phase/reason/message are the override.
        let input = crate::pod_status::ApiPodStatusInput::from_prior(
            &new_pod,
            phase,
            reason.map(|s| s.to_string()),
            message.map(|s| s.to_string()),
            self.host_ip_fields(),
            chrono::Utc::now(),
        );
        let mut status = self.generate_api_pod_status(&new_pod, input);
        if let Some(mut condition) = condition {
            let observed = crate::nodeshutdown::calculate_pod_condition_observed_generation(
                &status,
                new_pod.metadata.generation.unwrap_or(0),
                &condition.condition_type,
            );
            condition.observed_generation = (observed != 0).then_some(observed);
            crate::nodeshutdown::update_pod_condition(&mut status, condition);
        }
        new_pod.status = Some(status);

        // The host-IP block of `generateAPIPodStatus`
        // (kubelet_pods.go:2005-2040): sets HostIP/HostIPs, lets hostNetwork
        // pods inherit the node IPs as PodIPs, and records
        // `HostIPsIPFamilyMismatch`. Done before the change-detection gate so
        // a host-IP-only delta still lands the status.
        self.apply_host_ips_to_pod(&mut new_pod).await;

        // Gate the write so a no-op call doesn't emit a MODIFIED watch event.
        if !pod_status_equal(&original, &new_pod) {
            self.storage.update_status(&key, &new_pod).await?;
        }

        Ok(())
    }

    /// Upstream takes the phase from the runtime's container statuses on every
    /// sync (`getPhase`, kubelet_pods.go:1654, from `generateAPIPodStatus`),
    /// whatever phase the API pod holds. Publishes `Succeeded`/`Failed` when
    /// every container has terminated for good, and says whether it did.
    async fn publish_if_already_terminated(&self, pod: &Pod) -> bool {
        let Ok(container_statuses) = self.get_container_statuses(pod).await else {
            return false;
        };
        let init_statuses = self
            .get_init_container_statuses(pod)
            .await
            .unwrap_or_default();
        // Until every init container has succeeded the pod is not
        // `Initialized` (`GeneratePodInitializedCondition`): the init path
        // below publishes those, failed or not.
        let uninitialized = pod
            .spec
            .iter()
            .flat_map(|s| s.init_containers.iter().flatten())
            .filter(|c| !crate::cri_runtime::runtime::is_restartable_init_container(c))
            .any(|c| !init_container_completed_successfully(Some(&init_statuses), &c.name));
        if uninitialized {
            return false;
        }
        let mut info = container_statuses.clone();
        info.extend(init_statuses);
        // Every app container has terminated if this is terminal, so the pod
        // has been initialized.
        let phase = crate::pod_phase::get_phase(pod, &info, false, true);
        let (message, kubelet_conditions) = match phase {
            Phase::Succeeded => (
                "Pod completed successfully",
                Self::succeeded_pod_conditions(),
            ),
            Phase::Failed => ("Pod failed", Self::failed_pod_conditions()),
            _ => return false,
        };
        self.publish_terminal_status(
            pod,
            TerminalStatus {
                phase,
                message: Some(message.to_string()),
                container_statuses: Some(container_statuses),
                refresh_init_containers: true,
                kubelet_conditions: Some(kubelet_conditions),
                ..Default::default()
            },
            Self::fixup_init_container_ready,
        )
        .await;
        true
    }

    /// Publish the terminal (Succeeded) phase of `pod` through
    /// `generate_api_pod_status`, for the terminating/terminated pod-worker
    /// paths. See [`Self::publish_terminal_status`].
    pub async fn publish_terminal_pod_status(
        &self,
        pod: &Pod,
        refresh_containers: bool,
        adjust: impl FnOnce(&mut PodStatus),
    ) {
        self.publish_terminal_status(
            pod,
            TerminalStatus {
                refresh_containers,
                ..Default::default()
            },
            adjust,
        )
        .await;
    }

    /// Publish a terminal phase of `pod` through `generate_api_pod_status`
    /// (upstream `syncTerminatingPod` / `syncTerminatedPod` and the pod
    /// worker's completion path publish the status `generateAPIPodStatus`
    /// produced, kubelet_pods.go:1889; kubelet.go:2398, :2467).
    ///
    /// Only the incarnation with `pod`'s UID is written (a recreated pod of the
    /// same name is skipped, status_manager.go:1051-1060). A stored terminal
    /// phase stays as it is (terminal guard, kubelet_pods.go:1938-1945).
    /// `adjust` is the site's fix-up of the generated status.
    pub async fn publish_terminal_status(
        &self,
        pod: &Pod,
        terminal: TerminalStatus,
        adjust: impl FnOnce(&mut PodStatus),
    ) {
        let key = build_key(
            "pods",
            pod.metadata.namespace.as_deref(),
            &pod.metadata.name,
        );
        let Some(mut p) = stored_pod_of(self.storage.as_ref(), &key, &pod.metadata.uid).await
        else {
            return;
        };
        let original = p.clone();
        // Upstream derives the phase from the runtime (`getPhase`), so an
        // already-terminal pod yields its own terminal phase and keeps its
        // reason/message (:1915-1926). The phase these paths computed stands
        // in for that only for a pod not yet terminal.
        let phase = match p.status.as_ref().and_then(|s| s.phase.clone()) {
            Some(t @ (Phase::Failed | Phase::Succeeded)) => t,
            _ => terminal.phase,
        };
        let init_container_statuses = if terminal.refresh_init_containers {
            self.get_init_container_statuses(&p).await
        } else {
            None
        };
        let input = crate::pod_status::ApiPodStatusInput::from_prior(
            &p,
            phase,
            None,
            terminal.message,
            self.host_ip_fields(),
            chrono::Utc::now(),
        );
        // The terminal write is the stopped/terminated pod's
        // (`generateAPIPodStatus(.., true)`, kubelet.go:2288, :2358).
        let mut status = self.generate_api_pod_status_for(&p, input, true);
        if let Some(cs) = terminal.container_statuses {
            status.container_statuses = Some(cs);
        }
        if init_container_statuses.is_some() {
            status.init_container_statuses = init_container_statuses;
        }
        if let Some(kubelet_conditions) = terminal.kubelet_conditions {
            // Replace the kubelet-owned conditions, keep the others
            // (kubelet_pods.go:1957-1962).
            let conditions = status.conditions.get_or_insert_with(Vec::new);
            conditions.retain(|c| !crate::pod_status::pod_condition_by_kubelet(&c.condition_type));
            conditions.extend(kubelet_conditions);
        }
        adjust(&mut status);
        p.status = Some(status);
        if terminal.refresh_containers {
            if let Ok(mut cs) = self.get_container_statuses(&p).await {
                keep_terminated_statuses(&mut cs, original.status.as_ref());
                if let Some(ref mut status) = p.status {
                    status.container_statuses = Some(cs);
                }
            }
        }
        // The host-IP block of `generateAPIPodStatus`
        // (kubelet_pods.go:2005-2040): sets HostIP/HostIPs, lets hostNetwork
        // pods inherit the node IPs as PodIPs, and records
        // `HostIPsIPFamilyMismatch`. Done before the change-detection gate so
        // a host-IP-only delta still lands the status.
        self.apply_host_ips_to_pod(&mut p).await;
        if !pod_status_equal(&original, &p) {
            let _ = self.storage.update_status(&key, &p).await;
        }
    }

    /// The running containers of `pod` (regular and init): their names, and
    /// each one's runtime container ID (`kubeContainerStatus.ID`).
    async fn running_containers(
        &self,
        pod: &Pod,
    ) -> (
        std::collections::HashSet<String>,
        std::collections::HashMap<String, String>,
    ) {
        let mut statuses = self.get_container_statuses(pod).await.unwrap_or_default();
        statuses.extend(
            self.get_init_container_statuses(pod)
                .await
                .unwrap_or_default(),
        );
        let mut names = std::collections::HashSet::new();
        let mut ids = std::collections::HashMap::new();
        for c in statuses
            .into_iter()
            .filter(|c| c.state.as_ref().is_some_and(|s| s.running.is_some()))
        {
            if let Some(id) = c.container_id.as_deref() {
                // `<runtime>://<id>` -> the bare CRI container ID.
                ids.insert(
                    c.name.clone(),
                    id.rsplit("://").next().unwrap_or(id).to_string(),
                );
            }
            names.insert(c.name);
        }
        (names, ids)
    }

    /// The resize half of `syncPod` for a pod with allocated resources; see
    /// [`crate::allocation::wiring::ResizeLifecycle::sync_pod_resize`].
    /// False when a container the resize restarts could not be killed.
    async fn sync_pod_resize(&self, allocated_pod: &Pod) -> bool {
        if !self.resize.enabled() {
            return true;
        }
        let (running, container_ids) = self.running_containers(allocated_pod).await;
        let Ok(restart) = self
            .resize
            .sync_pod_resize(allocated_pod, &running, &container_ids, &*self.runtime)
            .await
        else {
            return false;
        };
        let restart: HashSet<String> = restart.into_iter().collect();
        if restart.is_empty() {
            return true;
        }
        // `ContainersToStart`. Upstream keys its back-off on the container spec
        // hash (`GetStableKey`), so a resized container is not held back by the
        // crashes of its old size.
        let namespace = allocated_pod
            .metadata
            .namespace
            .as_deref()
            .unwrap_or("default");
        let name = &allocated_pod.metadata.name;
        for container in &restart {
            self.restart_backoff
                .lock()
                .unwrap()
                .remove(&format!("{namespace}/{name}/{container}"));
        }
        self.reconcile_container_restarts(namespace, name, allocated_pod, &restart)
            .await;
        true
    }

    /// `startContainer` (kuberuntime_container.go:265-269) for a container an
    /// in-place resize can act on: its resources are recorded as actuated
    /// first, and it is not created when that fails, or the stale record would
    /// restart it again.
    async fn start_resizable_container(
        &self,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::Container,
        volume_paths: &std::collections::HashMap<String, String>,
        pod_ip: Option<&str>,
    ) -> anyhow::Result<()> {
        if let Err(error) = self.resize.record_actuated(pod, container) {
            self.runtime
                .emit_event(
                    pod,
                    Some(&container.name),
                    crate::events::FAILED_CONTAINER,
                    kubernetes_rs_common::resources::EventType::Warning,
                    &format!("Error: {error}"),
                )
                .await;
            anyhow::bail!("failed to record actuated resources: {error}");
        }
        self.runtime
            .start_container(pod, container, volume_paths, None, None, pod_ip)
            .await
    }

    /// `generateAPIPodStatus` (kubelet_pods.go:1889): [`crate::pod_status::generate_api_pod_status`]
    /// with the status manager's resize conditions filled in
    /// (`determinePodResizeStatus`, :1874-1885), for a pod whose worker is not terminal.
    pub fn generate_api_pod_status(
        &self,
        pod: &Pod,
        input: crate::pod_status::ApiPodStatusInput,
    ) -> PodStatus {
        self.generate_api_pod_status_for(pod, input, false)
    }

    /// `generateAPIPodStatus(pod, podStatus, podIsTerminal)`
    /// (kubelet_pods.go:1889). `pod_is_terminal` is the pod worker's lifecycle
    /// state, NOT the resulting phase: `syncPod` and `syncTerminatingPod`
    /// pass `false` (kubelet.go:2001, :2210), `syncTerminatedPod` and the
    /// stopped-pod write of `syncTerminatingPod` pass `true` (:2288, :2358).
    /// It alone decides whether `determinePodResizeStatus` clears the resize
    /// conditions (:1965, :1875-1885), so a pod whose phase turned `Failed`
    /// (active deadline) keeps them until its worker terminates. The plain
    /// [`Self::generate_api_pod_status`] is the `false` case.
    pub fn generate_api_pod_status_for(
        &self,
        pod: &Pod,
        mut input: crate::pod_status::ApiPodStatusInput,
        pod_is_terminal: bool,
    ) -> PodStatus {
        input.resize_conditions = self
            .resize
            .resize_conditions_for_status(&pod.metadata.uid, pod_is_terminal);
        self.set_sandbox_condition(pod, &mut input);
        crate::pod_status::generate_api_pod_status(pod, input)
    }

    /// Generate `PodReadyToStartContainers` from the last observed sandbox
    /// state (kubelet_pods.go:1999-2000). With no observation yet, whatever
    /// the caller carried forward stands.
    fn set_sandbox_condition(&self, pod: &Pod, input: &mut crate::pod_status::ApiPodStatusInput) {
        let Some(changed) = self
            .sandbox_changed
            .lock()
            .unwrap()
            .get(&pod.metadata.uid)
            .copied()
        else {
            return;
        };
        crate::pod_conditions::set_pod_ready_to_start_containers(
            pod,
            changed,
            &mut input.conditions,
            chrono::Utc::now(),
        );
    }

    /// The runtime half of the pod status the PLEG cache holds upstream:
    /// observe `PodSandboxChanged` for this pod.
    async fn observe_sandbox(&self, pod: &Pod) {
        match self.runtime.sandbox_changed(pod).await {
            Ok(changed) => {
                self.sandbox_changed
                    .lock()
                    .unwrap()
                    .insert(pod.metadata.uid.clone(), changed);
            }
            Err(err) => debug!(%err, "getting the sandbox status of {}", pod.metadata.name),
        }
    }

    /// `runtime.start_pod`, then observe the sandbox it left behind (also on
    /// failure: an image pull fails with the sandbox already up).
    async fn start_pod_observed(&self, pod: &Pod) -> Result<()> {
        let result = self.runtime.start_pod(pod).await;
        self.observe_sandbox(pod).await;
        result
    }

    /// Admit `pod` once. `HandlePodAdditions` (kubelet.go:2730-2760) runs on
    /// the sync loop and takes the pods in creation order, one at a time, so
    /// every pod created before this one has its turn first. Returns whether
    /// the pod is admitted.
    pub async fn admit_pod(&self, pod: &Pod) -> bool {
        let _serial = self.admission_lock.lock().await;
        if !self.admission_decided(&pod.metadata.uid) {
            let key_of = |p: &Pod| (p.metadata.creation_timestamp, p.metadata.name.clone());
            let me = key_of(pod);
            let mut earlier = self.node_pods_to_admit().await;
            earlier.retain(|p| p.metadata.uid != pod.metadata.uid && key_of(p) < me);
            earlier.sort_by_key(key_of);
            for p in &earlier {
                self.admit_next(p).await;
            }
        }
        self.admit_next(pod).await
    }

    fn admission_decided(&self, uid: &str) -> bool {
        self.admitted_pods.lock().unwrap().contains(uid)
            || self.rejected_pods.lock().unwrap().contains(uid)
    }

    /// The pods of this node that are neither terminating nor terminal.
    async fn node_pods_to_admit(&self) -> Vec<Pod> {
        let mut pods: Vec<Pod> = self
            .storage
            .list(&build_prefix("pods", None))
            .await
            .unwrap_or_default();
        pods.retain(|p| {
            p.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(self.node_name.as_str())
                && p.metadata.deletion_timestamp.is_none()
                && !phase_is_terminal(p.status.as_ref().and_then(|s| s.phase.as_ref()))
        });
        pods
    }

    /// One pod's turn: the handlers in the order they are registered
    /// (kubelet.go:1060-1106), then `rejectPod` and the rejection metric.
    async fn admit_next(&self, pod: &Pod) -> bool {
        if self.admission_decided(&pod.metadata.uid) {
            return self
                .admitted_pods
                .lock()
                .unwrap()
                .contains(&pod.metadata.uid);
        }
        // The eviction manager's admit handler comes first.
        let mut result = self.eviction_manager.lock().unwrap().admit(pod);
        // `sysctl/allowlist.go::Admit`.
        if result.admit {
            if let Err(message) = self.sysctl_allowlist.admit(pod) {
                result = crate::lifecycle_predicate::PodAdmitResult {
                    admit: false,
                    reason: crate::sysctl::FORBIDDEN_REASON.to_string(),
                    message,
                };
            }
        }
        // The predicate admit handler, `allocationManager.AddPod` ->
        // `canAdmitPod` (allocation_manager.go:668, predicate.go:118).
        if result.admit {
            result = self.can_admit_pod(pod).await;
        }
        // The AppArmor handler follows the predicate one (kubelet.go:1065-1070).
        if result.admit {
            if let Err(message) = crate::apparmor::admit(pod, &self.apparmor_host) {
                result = crate::lifecycle_predicate::PodAdmitResult {
                    admit: false,
                    reason: crate::apparmor::NOT_ADMITTED_REASON.to_string(),
                    message,
                };
            }
        }
        // `NewPodFeaturesAdmitHandler`, after it (kubelet.go:1072).
        if result.admit {
            if let Err(message) = crate::pod_features::admit(pod) {
                result = crate::lifecycle_predicate::PodAdmitResult {
                    admit: false,
                    reason: crate::pod_features::NOT_ADMITTED_REASON.to_string(),
                    message,
                };
            }
        }
        // The declared features handler, behind its gate (kubelet.go:1074-1076).
        if result.admit {
            if let Some(declared) = &self.declared_features {
                if let Err(message) = crate::declared_features::admit(pod, declared) {
                    result = crate::lifecycle_predicate::PodAdmitResult {
                        admit: false,
                        reason: crate::declared_features::NOT_ADMITTED_REASON.to_string(),
                        message,
                    };
                }
            }
        }
        // The graceful node shutdown manager, registered last.
        if result.admit {
            let attrs = crate::nodeshutdown::PodAdmitAttributes {
                pod: Arc::new(pod.clone()),
                other_pods: Vec::new(),
            };
            let shutdown = self.shutdown_manager.lock().unwrap().admit(Some(&attrs));
            if !shutdown.admit {
                result = crate::lifecycle_predicate::PodAdmitResult {
                    admit: false,
                    reason: shutdown.reason,
                    message: shutdown.message,
                };
            }
        }
        if !result.admit {
            info!(
                "Pod {}/{} rejected: {} {}",
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                pod.metadata.name,
                result.reason,
                result.message
            );
            self.reject_pod(pod, &result.reason, &result.message).await;
            self.admission_metrics.record_rejection(&result.reason);
            self.rejected_pods
                .lock()
                .unwrap()
                .insert(pod.metadata.uid.clone());
            return false;
        }
        // `AddPod` checkpoints the resources only once every handler has
        // admitted the pod.
        self.resize.record_admitted(pod);
        self.admitted_pods
            .lock()
            .unwrap()
            .insert(pod.metadata.uid.clone());
        true
    }

    /// Expose `kubelet_admission_rejections_total` on `registry`.
    pub fn register_admission_metrics(&self, registry: &prometheus::Registry) {
        if let Err(e) = self.admission_metrics.register(registry) {
            warn!("registering kubelet_admission_rejections_total: {e}");
        }
    }

    pub fn admission_rejections(&self, reason: &str) -> u64 {
        self.admission_metrics.rejections(reason)
    }

    /// `canAdmitPod` (allocation_manager.go:668) with the predicate admit
    /// handler. `OtherPods` is `GetActivePods()` minus the pod itself: pods
    /// bound to this node that are not terminal or deleted. A Pending pod is
    /// only counted when it sorts before `pod` by creation time
    /// (`HandlePodAdditions` sorts `PodsByCreationTime`, kubelet.go:2720), since
    /// admission here is per pod and a later pod has not been admitted yet.
    /// `getNodeAnyWayFunc` reads the node from storage.
    pub async fn can_admit_pod(&self, pod: &Pod) -> crate::lifecycle_predicate::PodAdmitResult {
        // `OtherPods`: only pods already admitted hold resources
        // (allocation_manager.go `canAdmitPod`).
        let mut other = self.node_pods_to_admit().await;
        {
            let admitted = self.admitted_pods.lock().unwrap();
            other.retain(|p| {
                p.metadata.uid != pod.metadata.uid && admitted.contains(&p.metadata.uid)
            });
        }
        let node_key = build_key("nodes", None, &self.node_name);
        let storage = self.storage.clone();
        // `getNodeAnyWay` (kubelet_getters.go:301): `GetNode`, else `initialNode`.
        let node: Result<Node, String> = Ok(match storage.get::<Node>(&node_key).await {
            Ok(n) => n,
            Err(_) => self.initial_node(),
        });
        // The `admissionFailureHandler` is the critical-pod preemption handler
        // (predicate.go:97); the pods it selects are killed below. Its
        // `getPodsFunc` is `Kubelet.GetActivePods` (`shutdown_callbacks`),
        // called when preemption runs, not the `OtherPods` snapshot above.
        let handle = Handle::current();
        let recorder = Arc::new(StorageEventRecorder {
            recorder: self.node_event_recorder.clone(),
            node_name: self.node_name.clone(),
            handle: handle.clone(),
        });
        let mut callbacks: Option<ShutdownCallbacks> = None;
        let mut to_preempt: Vec<Pod> = Vec::new();
        let mut first_resource = String::new();
        let result = crate::lifecycle_predicate::admit_with_failure_handler(
            &crate::lifecycle_predicate::PodAdmitAttributes {
                pod,
                other_pods: &other,
            },
            |_use_cache| node.clone(),
            |admit_pod, reasons| {
                let o = crate::preemption::handle_admission_failure(
                    admit_pod,
                    || {
                        let cb = callbacks
                            .insert(self.shutdown_callbacks(handle.clone(), recorder.clone()));
                        (cb.get_pods_func)()
                            .into_iter()
                            .map(|p| (*p).clone())
                            .collect()
                    },
                    reasons,
                );
                to_preempt = o.to_preempt;
                first_resource = o.first_resource;
                (o.reasons, o.error)
            },
        );
        // `evictPodsToFreeRequests` (preemption.go:96-134): event, blocking
        // kill; a kill failure is logged and the next pod is tried.
        if let Some(cb) = callbacks.filter(|_| !to_preempt.is_empty()) {
            let kill_pod_func = cb.kill_pod_func;
            crate::preemption::evict_pods_to_free_requests(
                &to_preempt,
                &first_resource,
                |victim| {
                    let victim = victim.clone();
                    async move {
                        crate::volume_plugins::util::node_expander::record_event(
                            &self.node_event_recorder,
                            &crate::events::pod_object_reference(&victim),
                            Some(&self.node_name),
                            kubernetes_rs_common::resources::EventType::Warning,
                            crate::preemption::PREEMPT_CONTAINER,
                            crate::preemption::MESSAGE,
                        )
                        .await
                    }
                },
                |victim| {
                    let v = victim.clone();
                    let kill = kill_pod_func.clone();
                    async move {
                        tokio::task::spawn_blocking(move || {
                            let mut mutate = crate::preemption::preempted_status_mutator(&v);
                            kill(&v, true, None, &mut mutate)
                        })
                        .await
                        .map_err(|e| e.to_string())?
                        .map_err(|e| e.to_string())
                    }
                },
            )
            .await;
        }
        result
    }

    /// `rejectPod` (pkg/kubelet/kubelet.go:2475-2482): a Warning event with the
    /// rejection reason, then the minimal Failed status via
    /// `statusManager.SetPodStatus` (see [`crate::pod_status::rejected_pod_status`]).
    /// Only the incarnation with `pod`'s UID is written
    /// (status_manager.go:1051-1060).
    pub async fn reject_pod(&self, pod: &Pod, reason: &str, message: &str) {
        crate::volume_plugins::util::node_expander::record_event(
            &self.node_event_recorder,
            &crate::events::pod_object_reference(pod),
            Some(&self.node_name),
            kubernetes_rs_common::resources::EventType::Warning,
            reason,
            message,
        )
        .await;
        let key = build_key(
            "pods",
            pod.metadata.namespace.as_deref(),
            &pod.metadata.name,
        );
        let Some(mut p) = stored_pod_of(self.storage.as_ref(), &key, &pod.metadata.uid).await
        else {
            return;
        };
        let original = p.clone();
        p.status = Some(crate::pod_status::rejected_pod_status(&p, reason, message));
        if !pod_status_equal(&original, &p) {
            let _ = self.storage.update_status(&key, &p).await;
        }
    }

    /// The pod's IPs as `convertStatusToAPIStatus` reports them
    /// (kubelet_pods.go:2083-2098): the sandbox IPs ordered by the node IP's
    /// family preference (`sortPodIPs`), `None` when there are none yet.
    async fn pod_ips(&self, pod: &Pod) -> Option<Vec<String>> {
        let ips = self.runtime.get_pod_ips(pod).await.ok()?;
        let sorted = crate::node_ip::sort_pod_ips(&self.node_ips, &ips);
        (!sorted.is_empty()).then_some(sorted)
    }

    /// `PodIP` / `PodIPs` for a sorted IP list (`PodIP = PodIPs[0]`).
    fn pod_ip_fields(ips: Option<Vec<String>>) -> (Option<String>, Option<Vec<PodIP>>) {
        match ips {
            Some(ips) => (
                ips.first().cloned(),
                Some(ips.into_iter().map(|ip| PodIP { ip }).collect()),
            ),
            None => (None, None),
        }
    }

    async fn update_pod_status_error(&self, pod: &Pod, error: &str) -> Result<()> {
        self.update_pod_status(pod, Phase::Failed, Some("Error"), Some(error))
            .await
    }

    /// `makeSignalObservations` for the node: nodefs/memory/pids from the
    /// local filesystem plus the `imagefs.*` observation from the image GC
    /// manager's stats provider (CRI `ImageFsInfo`). The imagefs is only
    /// reported separately when it is on another device than the root dir
    /// (`HasDedicatedImageFs`); otherwise `imagefs.*` reads the nodefs numbers.
    async fn observe_node_stats(&self) -> crate::eviction::NodeStats {
        let mut stats = get_node_stats(&self.eviction_root_dir);
        // `makeSignalObservations` (helpers.go:859-868).
        stats.allocatable_memory = self.pods_memory_stats().and_then(|m| {
            let available = m.available_bytes?;
            Some((available, available + m.working_set_bytes?))
        });
        let Some(mgr) = self.image_gc_manager.get() else {
            return stats;
        };
        match mgr.image_fs_stats().await {
            Ok(fs) => {
                use std::os::unix::fs::MetadataExt;
                let root_dev = std::fs::metadata(&self.eviction_root_dir)
                    .ok()
                    .map(|m| m.dev());
                let dedicated = matches!((fs.device, root_dev), (Some(a), Some(b)) if a != b);
                if let (true, Some(avail), Some(total)) =
                    (dedicated, fs.available_bytes, fs.capacity_bytes)
                {
                    stats.imagefs = Some(crate::eviction::FsUsage {
                        available_bytes: avail,
                        total_bytes: total,
                        inodes_free: fs.inodes_free.unwrap_or(0),
                        inodes_total: fs.inodes.unwrap_or(0),
                    });
                }
            }
            Err(err) => debug!(%err, "Eviction manager: failed to get image filesystem stats"),
        }
        stats
    }

    /// `localStorageEviction` (pkg/kubelet/eviction/eviction_manager.go:508-532):
    /// evict every pod of this node over an emptyDir `sizeLimit` or an
    /// ephemeral-storage limit. Returns the evicted pods.
    async fn local_storage_eviction(&self, dedicated_image_fs: bool) -> Result<Vec<Pod>> {
        if !self.local_storage_capacity_isolation {
            return Ok(Vec::new());
        }
        let pods: Vec<Pod> = self.storage.list(&build_prefix("pods", None)).await?;
        let mut evicted = Vec::new();
        for pod in pods.iter().filter(|p| {
            p.spec.as_ref().and_then(|s| s.node_name.as_ref()) == Some(&self.node_name)
                && crate::eviction::is_local_storage_candidate(p)
        }) {
            // No statistics, no verdict: upstream skips a pod `statsFunc`
            // cannot answer for (:511-514).
            let containers = match self.runtime.container_disk_usage(pod).await {
                Ok(containers) => containers,
                Err(e) => {
                    debug!("container stats of pod {}: {e}", pod.metadata.name);
                    continue;
                }
            };
            let usage = crate::eviction::LocalStorageUsage {
                volumes: self
                    .resource_analyzer
                    .get()
                    .and_then(|a| a.get_pod_volume_stats(&pod.metadata.uid))
                    .into_iter()
                    .flat_map(|s| s.ephemeral_volumes)
                    .filter_map(|v| Some((v.name, v.used_bytes?)))
                    .collect(),
                containers,
                etc_hosts_bytes: self.runtime.etc_hosts_disk_usage(pod),
            };
            let Some(message) =
                crate::eviction::local_storage_eviction(pod, &usage, dedicated_image_fs)
            else {
                continue;
            };
            warn!("Evicting pod {}: {message}", pod.metadata.name);
            crate::volume_plugins::util::node_expander::record_event(
                &self.node_event_recorder,
                &crate::events::pod_object_reference(pod),
                Some(&self.node_name),
                kubernetes_rs_common::resources::EventType::Warning,
                "Evicted",
                &message,
            )
            .await;
            // `immediateEvictionGracePeriodSeconds` (:62).
            if let Err(e) = self.runtime.stop_pod_for(pod, 1).await {
                error!("Failed to stop evicted pod {}: {e}", pod.metadata.name);
            }
            self.update_pod_status(pod, Phase::Failed, Some("Evicted"), Some(&message))
                .await?;
            evicted.push(pod.clone());
        }
        Ok(evicted)
    }

    /// Handle pod eviction when node resources are exhausted
    async fn handle_eviction(&self, signals: &[EvictionSignal]) -> Result<Option<Pod>> {
        info!("Handling eviction for signals: {:?}", signals);

        // `byEvictionPriority` + `getReclaimableThreshold`: memory first, then
        // the first remaining signal; try node-level reclaim for it before
        // evicting end-user pods (`eviction_manager.go:376-392`).
        let Some(&signal) = signals
            .iter()
            .find(|s| {
                matches!(
                    s,
                    EvictionSignal::MemoryAvailable | EvictionSignal::AllocatableMemoryAvailable
                )
            })
            .or_else(|| signals.first())
        else {
            return Ok(None);
        };
        let resource = crate::eviction::starved_resource(signal);
        crate::volume_plugins::util::node_expander::record_event(
            &self.node_event_recorder,
            &kubernetes_rs_common::resources::ObjectReference {
                api_version: Some("v1".to_string()),
                kind: Some("Node".to_string()),
                name: Some(self.node_name.clone()),
                namespace: Some(String::new()),
                ..Default::default()
            },
            Some(&self.node_name),
            kubernetes_rs_common::resources::EventType::Warning,
            "EvictionThresholdMet",
            &format!("Attempting to reclaim {resource}"),
        )
        .await;
        let node_stats = {
            let stats = self.observe_node_stats().await;
            let funcs =
                crate::eviction::build_signal_to_node_reclaim_funcs(stats.imagefs.is_some(), false)
                    .remove(&signal)
                    .unwrap_or_default();
            let reclaimer = KubeletNodeReclaimer { kubelet: self };
            if crate::eviction::reclaim_node_level_resources(&funcs, &reclaimer, |s| {
                self.eviction_manager.lock().unwrap().no_thresholds_met(s)
            })
            .await
            {
                info!(
                    ?signal,
                    "Eviction manager: able to reduce resource pressure without evicting pods."
                );
                return Ok(None);
            }
            stats
        };

        // Get all pods assigned to this node
        let all_pods_prefix = build_prefix("pods", None);
        let all_pods: Vec<Pod> = self.storage.list(&all_pods_prefix).await?;

        let node_pods: Vec<Pod> = all_pods
            .into_iter()
            .filter(|p| {
                p.spec
                    .as_ref()
                    .and_then(|s| s.node_name.as_ref())
                    .map(|n| n == &self.node_name)
                    .unwrap_or(false)
            })
            // `ActivePodsFunc` is `GetActivePods`: `filterOutInactivePods`.
            .filter(|p| !crate::nodeshutdown::wiring::is_pod_inactive(p, &self.pod_states))
            .collect();

        let pod_stats = self.eviction_pod_stats(&node_pods).await;
        let dedicated_image_fs = node_stats.imagefs.is_some();
        let ranked = crate::eviction::rank_pods_for_eviction(
            &node_pods,
            &pod_stats,
            signal,
            dedicated_image_fs,
        );

        // "we kill at most a single pod during each eviction interval"
        // (eviction_manager.go:420-442).
        if let Some(pod) = ranked.into_iter().next() {
            // 1s for hard thresholds, MaxPodGracePeriodSeconds for soft.
            let (grace, (message, annotations)) = {
                let manager = self.eviction_manager.lock().unwrap();
                (
                    manager.grace_period_override(pod, &signal),
                    manager.eviction_message(
                        signal,
                        &node_stats,
                        pod,
                        pod_stats.get(&pod.metadata.uid),
                    ),
                )
            };
            warn!("Evicting pod {}: {message}", pod.metadata.name);
            crate::volume_plugins::util::node_expander::record_annotated_event(
                &self.node_event_recorder,
                &crate::events::pod_object_reference(pod),
                Some(&self.node_name),
                kubernetes_rs_common::resources::EventType::Warning,
                "Evicted",
                &message,
                annotations,
            )
            .await;
            // `evictPod` returns true when the kill fails too: the status is
            // set and no other pod is tried in this pass.
            if let Err(e) = self.runtime.stop_pod_for(pod, grace).await {
                error!("Failed to stop evicted pod {}: {e}", pod.metadata.name);
            }
            let disruption = PodCondition {
                condition_type: "DisruptionTarget".to_string(),
                observed_generation: pod.metadata.generation,
                status: "True".to_string(),
                reason: Some("TerminationByKubelet".to_string()),
                message: Some(message.clone()),
                last_probe_time: None,
                last_transition_time: None,
            };
            if let Err(e) = self
                .update_pod_status_with_condition(
                    pod,
                    Phase::Failed,
                    Some("Evicted"),
                    Some(&message),
                    Some(disruption),
                )
                .await
            {
                error!("Failed to update evicted pod status: {e}");
            }
            return Ok(Some(pod.clone()));
        }

        Ok(None)
    }

    /// The `statsFunc` of `synchronize`, keyed by pod UID. A pod with no
    /// measurement at all has no entry; a failed CRI call loses only what it
    /// would have reported.
    async fn eviction_pod_stats(&self, pods: &[Pod]) -> HashMap<String, crate::eviction::PodStats> {
        let sandboxes = self.runtime.sandbox_usage().await.unwrap_or_else(|e| {
            debug!("pod sandbox stats: {e}");
            Default::default()
        });
        let mut out = HashMap::new();
        for pod in pods {
            let containers = match self.runtime.container_disk_usage(pod).await {
                Ok(containers) => containers,
                Err(e) => {
                    debug!("container stats of pod {}: {e}", pod.metadata.name);
                    self.runtime.container_log_disk_usage(pod)
                }
            };
            let sandbox = sandboxes.get(&pod.metadata.uid).copied();
            let volumes: HashMap<_, _> = self
                .resource_analyzer
                .get()
                .and_then(|a| a.get_pod_volume_stats(&pod.metadata.uid))
                .into_iter()
                .flat_map(|s| s.ephemeral_volumes)
                .map(|v| {
                    let usage = crate::eviction::VolumeUsage {
                        used_bytes: v.used_bytes.unwrap_or(0),
                        inodes_used: v.inodes_used.unwrap_or(0),
                    };
                    (v.name, usage)
                })
                .collect();
            if sandbox.is_none()
                && volumes.is_empty()
                && containers.iter().all(|c| !c.reported && c.log_inodes == 0)
            {
                continue;
            }
            let (memory, processes) = sandbox.unwrap_or_default();
            let stats = crate::eviction::PodStats {
                memory_reported: crate::eviction::pod_memory_reported(memory, &containers),
                memory_working_set_bytes: memory.unwrap_or_else(|| {
                    containers
                        .iter()
                        .filter_map(|c| c.memory_working_set_bytes)
                        .sum()
                }),
                process_count: processes.unwrap_or(0),
                containers,
                volumes,
            };
            out.insert(pod.metadata.uid.clone(), stats);
        }
        out
    }
}

pub use crate::managed_hosts::build_managed_hosts_content;

/// The default labels `initialNode` sets (kubelet_node_status.go:304-313;
/// `v1.LabelHostname` plus os/arch and the deprecated beta os/arch).
/// `initialNode` label-finalization (kubelet_node_status.go:350-357): apply
/// `--node-labels` over the defaults; a label that overwrites a default is
/// logged. Extracted as a free function for testability.
pub fn apply_node_labels(
    default_labels: HashMap<String, String>,
    node_labels: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut labels = default_labels;
    for (k, v) in node_labels {
        if labels.contains_key(k) {
            tracing::info!("the node label will overwrite default setting");
        }
        labels.insert(k.clone(), v.clone());
    }
    labels
}

/// `initialNode` taint-finalization (kubelet_node_status.go:323-333): the
/// `registerWithTaints` taints followed by the external-cloud-provider taint
/// (only when `external_cloud_provider` is set). Returns `None` when the
/// result is empty, as upstream leaves `Spec.Taints` unset.
pub fn build_registration_taints(
    external_cloud_provider: bool,
    register_with_taints: &[kubernetes_rs_common::resources::Taint],
) -> Option<Vec<kubernetes_rs_common::resources::Taint>> {
    let mut taints = register_with_taints.to_vec();
    if external_cloud_provider {
        taints.push(kubernetes_rs_common::resources::Taint {
            key: crate::node_ip::TAINT_EXTERNAL_CLOUD_PROVIDER.to_string(),
            value: Some("true".to_string()),
            effect: "NoSchedule".to_string(),
            time_added: None,
        });
    }
    if taints.is_empty() {
        None
    } else {
        Some(taints)
    }
}

pub fn default_node_labels(hostname: &str) -> HashMap<String, String> {
    HashMap::from([
        ("kubernetes.io/hostname".to_string(), hostname.to_string()),
        ("kubernetes.io/os".to_string(), "linux".to_string()),
        ("kubernetes.io/arch".to_string(), "amd64".to_string()),
        ("beta.kubernetes.io/os".to_string(), "linux".to_string()),
        ("beta.kubernetes.io/arch".to_string(), "amd64".to_string()),
    ])
}

/// `Kubelet.updateDefaultLabels` (pkg/kubelet/kubelet_node_status.go:230-267).
pub fn update_default_labels(
    initial: &HashMap<String, String>,
    existing: &mut Option<HashMap<String, String>>,
) -> bool {
    const DEFAULT_LABELS: [&str; 12] = [
        "kubernetes.io/hostname",
        "topology.kubernetes.io/zone",
        "topology.kubernetes.io/region",
        "failure-domain.beta.kubernetes.io/zone",
        "failure-domain.beta.kubernetes.io/region",
        "node.kubernetes.io/instance-type",
        "beta.kubernetes.io/instance-type",
        "kubernetes.io/os",
        "kubernetes.io/arch",
        "node.kubernetes.io/windows-build",
        "beta.kubernetes.io/os",
        "beta.kubernetes.io/arch",
    ];
    let labels = existing.get_or_insert_with(HashMap::new);
    let mut needs_update = false;
    for label in DEFAULT_LABELS {
        let Some(want) = initial.get(label) else {
            continue;
        };
        if labels.get(label).map(String::as_str).unwrap_or("") != want.as_str() {
            labels.insert(label.to_string(), want.clone());
            needs_update = true;
        }
        if labels.get(label).is_some_and(|v| v.is_empty()) {
            labels.remove(label);
        }
    }
    needs_update
}

/// The eviction manager's `imageGC` / `containerGC` (`eviction_manager.go`
/// `managerImpl.imageGC`, `.containerGC`) bound to this kubelet.
struct KubeletNodeReclaimer<'a> {
    kubelet: &'a Kubelet,
}

#[async_trait::async_trait]
impl crate::eviction::NodeReclaimer for KubeletNodeReclaimer<'_> {
    async fn delete_all_unused_containers(&self) -> Result<()> {
        self.kubelet.delete_all_unused_containers().await;
        Ok(())
    }

    async fn delete_unused_images(&self) -> Result<()> {
        match self.kubelet.image_gc_manager.get() {
            Some(mgr) => mgr.delete_unused_images().await,
            None => Ok(()),
        }
    }

    async fn observe(&self) -> crate::eviction::NodeStats {
        self.kubelet.observe_node_stats().await
    }
}
