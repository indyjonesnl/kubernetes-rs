//! CRI-backed container runtime — the lifecycle type that replaces the bollard
//! runtime.
//!
//! It is stateless about pod→id mappings: like the upstream kubelet, it
//! discovers sandboxes and containers by querying the runtime with the
//! `io.kubernetes.*` labels [`translate`] stamps on them, so it reconciles
//! correctly across restarts without an in-memory index.
//!
//! Covered: pod bring-up with init containers and host-side volume provisioning
//! (`start_pod` + an attached [`VolumeManager`](crate::volumes::VolumeManager)),
//! container/init/ephemeral status, status/introspection, metrics, gc, in-place
//! resize, single-attempt probes plus the full liveness/startup threshold state
//! machine (`check_liveness`), init-action decisions, image pulls with policy,
//! per-container start, lifecycle events, and teardown. This is now the
//! kubelet's runtime backend (the bollard `ContainerRuntime` handle was
//! replaced). Remaining: pod DNS config, unsafe-sysctl plumbing, and moving pod
//! networking fully to containerd-CNI — tracked in the migration issue.

use crate::eviction::ContainerDiskUsage;
use crate::lifecycle::set_termination_grace_period;
use crate::reason_cache::{ReasonCache, ReasonItem};
use crate::server_metrics_endpoints::{observe_probe, ProbeResult, ProbeType};
use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use kubernetes_rs_common::resources::pod::HTTPHeader;
use kubernetes_rs_common::resources::pod::{
    Container, ContainerState, ContainerStateRunning, ContainerStateTerminated,
    ContainerStateWaiting, ContainerStatus, Pod, PodSpec, Probe,
};
use kubernetes_rs_common::resources::{ConfigMap, Secret};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_cri::{v1, CriClient, CriError};
use kubernetes_rs_storage::Storage;
use tracing::{debug, warn};

use super::{image_volume_metrics, probe, probe_http, status, translate};

/// The runtime's stats of one `ListPodStats` listing
/// ([`CriContainerRuntime::list_pod_stats`]).
#[derive(Debug)]
pub struct RuntimePodStats {
    containers: Vec<v1::ContainerStats>,
    /// Memory working set and process count of each sandbox, by pod UID.
    pub sandboxes: std::collections::HashMap<String, (Option<u64>, Option<u64>)>,
}

/// If `err` is containerd's "sandbox name already reserved" `RunPodSandbox`
/// failure, return the id of the orphaned sandbox currently holding the
/// reservation. A cancelled RunPodSandbox (e.g. a pod-start timeout mid
/// image-pull, #1050) leaves such an orphan in NOT_READY state still holding
/// the name; removing it by the id containerd reports lets the retry succeed
/// instead of the pod wedging forever (#1600). Matches the containerd message
/// `… name "<name>" is reserved for "<sandbox-id>"`.
pub fn reserved_sandbox_id(err: &CriError) -> Option<String> {
    let CriError::Rpc { source, .. } = err else {
        return None;
    };
    let msg = source.message();
    const MARKER: &str = "is reserved for \"";
    let start = msg.rfind(MARKER)? + MARKER.len();
    let rest = &msg[start..];
    rest.find('"').map(|end| rest[..end].to_string())
}

/// A minimal shutdown window for avoiding unnecessary SIGKILLs
/// (`minimumGracePeriodInSeconds`, kuberuntime_manager.go:84).
const MINIMUM_GRACE_PERIOD_SECONDS: i64 = 2;

fn is_cri_not_found(e: &CriError) -> bool {
    matches!(e, CriError::Rpc { source, .. } if source.code() == tonic::Code::NotFound)
}

/// The Kubernetes container name of a CRI container.
fn container_spec_name(c: &v1::Container) -> Option<String> {
    c.labels
        .get(translate::labels::CONTAINER_NAME)
        .or_else(|| c.metadata.as_ref().map(|m| &m.name))
        .cloned()
}

/// `types.HasRestartableInitContainer`.
fn pod_has_restartable_init_container(pod: &Pod) -> bool {
    pod.spec
        .as_ref()
        .and_then(|s| s.init_containers.as_ref())
        .is_some_and(|ics| ics.iter().any(is_restartable_init_container))
}

/// `terminationOrdering` (kuberuntime_termination_order.go): sidecars
/// (restartable init containers) terminate after the main containers, and
/// each after the sidecar declared after it, for as long as the grace period
/// allows.
struct TerminationOrdering {
    terminated: std::collections::HashMap<String, tokio::sync::watch::Sender<bool>>,
    prereqs: std::collections::HashMap<String, Vec<tokio::sync::watch::Receiver<bool>>>,
}

/// `PodSandboxChanged` (pkg/kubelet/kuberuntime/util/util.go:30-69): whether a
/// new sandbox must be created, the attempt of the sandbox to use, and the id
/// of the latest sandbox, which is empty when there is none or its network
/// namespace is the wrong one. `statuses` is ordered newest first.
pub fn pod_sandbox_changed(pod: &Pod, statuses: &[v1::PodSandboxStatus]) -> (bool, u32, String) {
    let Some(latest) = statuses.first() else {
        return (true, 0, String::new());
    };
    let attempt = latest.metadata.as_ref().map_or(0, |m| m.attempt);
    let recreate = (true, attempt + 1, latest.id.clone());
    let ready = v1::PodSandboxState::SandboxReady as i32;
    if statuses.iter().filter(|s| s.state == ready).count() > 1 || latest.state != ready {
        return recreate;
    }
    let host_network = pod
        .spec
        .as_ref()
        .is_some_and(|s| s.host_network == Some(true));
    let wanted = if host_network {
        v1::NamespaceMode::Node
    } else {
        v1::NamespaceMode::Pod
    };
    let network = latest
        .linux
        .as_ref()
        .and_then(|l| l.namespaces.as_ref())
        .and_then(|n| n.options.as_ref())
        .map_or(v1::NamespaceMode::Pod as i32, |o| o.network);
    if network != wanted as i32 {
        return (true, attempt + 1, String::new());
    }
    if !host_network && latest.network.as_ref().is_some_and(|n| n.ip.is_empty()) {
        return recreate;
    }
    (false, attempt, latest.id.clone())
}

impl TerminationOrdering {
    /// `newTerminationOrdering`: a container that is not running has its
    /// channel pre-closed so nothing waits on it.
    fn new(pod: &Pod, running: &[String]) -> Self {
        let mut to = Self {
            terminated: Default::default(),
            prereqs: Default::default(),
        };
        let channel = |name: &str| {
            let (tx, rx) = tokio::sync::watch::channel(!running.iter().any(|r| r == name));
            (tx, rx)
        };
        let Some(spec) = pod.spec.as_ref() else {
            return to;
        };
        let mut main_channels = Vec::new();
        for c in &spec.containers {
            let (tx, rx) = channel(&c.name);
            to.terminated.insert(c.name.clone(), tx);
            main_channels.push(rx);
        }
        let mut previous_sidecar: Option<String> = None;
        for ic in spec.init_containers.iter().flatten().rev() {
            let (tx, rx) = channel(&ic.name);
            to.terminated.insert(ic.name.clone(), tx);
            drop(rx);
            if is_restartable_init_container(ic) {
                let mut waits = main_channels.clone();
                if let Some(prev) = previous_sidecar.as_ref() {
                    if let Some(tx) = to.terminated.get(prev) {
                        waits.push(tx.subscribe());
                    }
                }
                to.prereqs.insert(ic.name.clone(), waits);
                previous_sidecar = Some(ic.name.clone());
            }
        }
        to
    }

    /// `waitForTurn`: whole seconds spent waiting, at most `grace_period`.
    async fn wait_for_turn(&self, name: &str, grace_period: i64) -> i64 {
        if grace_period <= 0 {
            return 0;
        }
        let start = tokio::time::Instant::now();
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(grace_period as u64);
        for rx in self.prereqs.get(name).into_iter().flatten() {
            let mut rx = rx.clone();
            if tokio::time::timeout_at(deadline, rx.wait_for(|done| *done))
                .await
                .is_err()
            {
                break;
            }
        }
        start.elapsed().as_secs() as i64
    }

    /// `containerTerminated`.
    fn container_terminated(&self, name: &str) {
        if let Some(tx) = self.terminated.get(name) {
            tx.send_replace(true);
        }
    }
}

/// The runtime-derived container statuses read after a pod's containers were
/// stopped (`stoppedPodStatus.ContainerStatuses`, `kubelet.go:2243`).
#[derive(Debug, Clone, Default)]
pub struct TerminatedPodStatuses {
    pub container_statuses: Vec<ContainerStatus>,
    pub init_container_statuses: Option<Vec<ContainerStatus>>,
    pub ephemeral_container_statuses: Option<Vec<ContainerStatus>>,
}

/// Marks a failed `CreateContainer` (upstream `ErrCreateContainer` with the
/// gRPC status message as `msg`, `kuberuntime_container.go:277-282`).
/// `Display` and `Debug` are those of the underlying CRI error, so the error
/// text and the gRPC status code stay visible to callers.
struct CreateContainerFailed {
    msg: String,
    source: CriError,
}

impl std::fmt::Display for CreateContainerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.source, f)
    }
}

impl std::fmt::Debug for CreateContainerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.source, f)
    }
}

impl std::error::Error for CreateContainerFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// A failed `StartContainer` RPC (`ErrRunContainer`,
/// `kuberuntime_container.go:297-303`). Reads as the CRI error it wraps.
struct RunContainerFailed(CriError);

impl std::fmt::Display for RunContainerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::fmt::Debug for RunContainerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::error::Error for RunContainerFailed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// `err.Error()` of `startContainer`'s error: the `code` label of
/// `started_containers_errors_total`. A failure this does not recognise
/// happened while preparing the container config.
fn start_error_code(err: &anyhow::Error) -> &'static str {
    if err.downcast_ref::<CreateContainerFailed>().is_some() {
        "CreateContainerError"
    } else if err.downcast_ref::<RunContainerFailed>().is_some() {
        "RunContainerError"
    } else if err.to_string().starts_with("PostStartHookError:") {
        "PostStartHookError"
    } else {
        crate::lifecycle::reason_from_anyhow(err).unwrap_or("CreateContainerConfigError")
    }
}

/// The status message of a failed RPC (`s.Message()`).
fn rpc_message(e: &CriError) -> String {
    match e {
        CriError::Rpc { source, .. } => source.message().to_string(),
        other => format!("{other:#}"),
    }
}

/// The error and message `startContainer` returns for a failed start, as the
/// reason cache stores them.
fn start_failure_reason(err: &anyhow::Error) -> ReasonItem {
    let message = if let Some(c) = err.downcast_ref::<CreateContainerFailed>() {
        c.msg.clone()
    } else if let Some(r) = err.downcast_ref::<RunContainerFailed>() {
        rpc_message(&r.0)
    } else {
        let text = err.to_string();
        ["CreateContainerConfigError: ", "PostStartHookError: "]
            .iter()
            .find_map(|prefix| text.strip_prefix(prefix))
            .map(str::to_string)
            .unwrap_or(text)
    };
    ReasonItem {
        reason: start_error_code(err),
        message,
    }
}

/// Builds `future` on a stack frame of its own and boxes it, so that the
/// caller's poll frame holds only the pointer. A debug build keeps every
/// temporary of an `async fn` in one frame, and `Box::pin(f())` still builds the
/// future in the caller's (#5781).
#[inline(never)]
fn boxed<F: std::future::Future>(future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(future())
}

/// `PodIP` and `PodIPs` of a status whose IPs are `ips`, primary first
/// (`convertStatusToAPIStatus`, kubelet_pods.go:2102-2108).
fn set_pod_ips(st: &mut kubernetes_rs_common::resources::pod::PodStatus, ips: Vec<String>) {
    st.pod_ip = ips.first().cloned();
    st.pod_i_ps = (!ips.is_empty()).then(|| {
        ips.into_iter()
            .map(|ip| kubernetes_rs_common::resources::pod::PodIP { ip })
            .collect()
    });
}

/// The kill message of `computePodActions`
/// (kuberuntime_manager.go:1299-1320) and, for sidecars,
/// `computeInitContainerActions` (kuberuntime_container.go:1141,1184).
fn probe_kill_message(pod: &Pod, failure: &ProbeFailure) -> String {
    let ProbeFailure {
        container: name,
        probe,
        ..
    } = failure;
    let spec = pod.spec.as_ref();
    let Some(container) = spec.and_then(|s| s.containers.iter().find(|c| &c.name == name)) else {
        return format!("Init container {name} failed {probe} probe");
    };
    let restart_policy = container
        .restart_policy
        .as_deref()
        .or(spec.and_then(|s| s.restart_policy.as_deref()));
    let suffix = if restart_policy != Some("Never") {
        ", will be restarted"
    } else {
        ""
    };
    format!("Container {name} failed {probe} probe{suffix}")
}

/// `probe.Result` and output of one attempt (pkg/probe/probe.go). `Unknown`
/// is the `Err` of the prober.
enum ProbeOutcome {
    Success,
    Warning(String),
    Failure(String),
}

impl ProbeOutcome {
    /// A warning counts as success.
    fn passed(&self) -> bool {
        !matches!(self, ProbeOutcome::Failure(_))
    }
}

/// `maxReadLength` (pkg/probe/exec/exec.go).
const MAX_EXEC_PROBE_OUTPUT: usize = 10 * 1024;

/// `grpcProber.Probe` (pkg/probe/grpc/grpc.go): dial `grpc.health.v1` and
/// expect `SERVING`. Every error is a failure.
async fn grpc_probe(addr: String, service: String, timeout: std::time::Duration) -> ProbeOutcome {
    let limit = kubernetes_rs_common::go_duration::format_go_duration(timeout.as_nanos() as i64);
    let deadline = tokio::time::Instant::now() + timeout;
    let connect = async {
        let dialer = tower::service_fn(|uri: tonic::transport::Uri| async move {
            let authority = uri.authority().map_or("", |a| a.as_str());
            super::probe_dialer::dial(authority)
                .await
                .map(hyper_util::rt::TokioIo::new)
        });
        tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .map_err(|e| e.to_string())?
            .connect_with_connector(dialer)
            .await
            .map_err(|e| e.to_string())
    };
    let channel = match tokio::time::timeout_at(deadline, connect).await {
        Ok(Ok(channel)) => channel,
        Ok(Err(e)) => {
            return ProbeOutcome::Failure(format!(
                "error: failed to connect service at {addr:?}: {e}"
            ))
        }
        Err(_elapsed) => {
            return ProbeOutcome::Failure(format!(
                "timeout: failed to connect service {addr:?} within {limit}: \
                 context deadline exceeded"
            ))
        }
    };
    let mut client = tonic_health::pb::health_client::HealthClient::new(channel);
    let check = client.check(tonic_health::pb::HealthCheckRequest { service });
    let timed_out = || {
        ProbeOutcome::Failure(format!(
            "timeout: health rpc did not complete within {limit}"
        ))
    };
    match tokio::time::timeout_at(deadline, check).await {
        Ok(Ok(resp)) => {
            let resp = resp.into_inner();
            if grpc_status_healthy(resp.status) {
                ProbeOutcome::Success
            } else {
                ProbeOutcome::Failure(format!(
                    "service unhealthy (responded with {:?})",
                    resp.status().as_str_name()
                ))
            }
        }
        Ok(Err(status)) => match status.code() {
            tonic::Code::Unimplemented => ProbeOutcome::Failure(format!(
                "error: this server does not implement the grpc health protocol \
                 (grpc.health.v1.Health): {}",
                status.message()
            )),
            tonic::Code::DeadlineExceeded => timed_out(),
            _ => ProbeOutcome::Failure(format!("error: health rpc probe failed: {status}")),
        },
        Err(_elapsed) => timed_out(),
    }
}

/// A regular container that failed its startup or liveness probe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeFailure {
    pub container: String,
    /// The CRI id of the instance that failed the probe.
    pub container_id: String,
    /// [`set_termination_grace_period`] for the failed probe.
    pub grace_period_seconds: i64,
    /// The probe that failed: `liveness` or `startup`.
    pub probe: &'static str,
}

/// A pod whose probe results changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbedPod {
    pub namespace: String,
    pub name: String,
}

/// Per-probe threshold-tracking state for the liveness/startup probe state
/// machine. Mirrors the bollard runtime's `ProbeState`.
#[derive(Default)]
pub struct ProbeState {
    pub consecutive_failures: i32,
    pub consecutive_successes: i32,
    /// Last time this probe was evaluated; honors `periodSeconds` so counters
    /// advance at most once per period regardless of reconcile-loop frequency.
    pub last_eval: Option<chrono::DateTime<Utc>>,
    /// Level-triggered readiness latch (readiness probes only): held between
    /// evaluations, flipped only when a success/failure threshold is crossed.
    /// Starts `false` — a container is not ready until its readiness probe
    /// first passes.
    pub ready: bool,
    /// The results manager holds a result for `container_id`: its initial value
    /// or a crossed threshold. A container that predates the kubelet gets no
    /// initial value (`doProbe`).
    pub observed: bool,
    /// The CRI container id this state belongs to (upstream `worker.containerID`,
    /// pkg/kubelet/prober/worker.go `doProbe`): a different id means a new
    /// container incarnation, so every counter and latch restarts from scratch.
    pub container_id: String,
    /// Startup probe latch (startup probes only): set once the probe has
    /// succeeded for this container incarnation, after which startup probing
    /// stops and liveness/readiness are enabled (`c.Started` in `doProbe`).
    pub started: bool,
    /// Upstream `worker.onHold`: the startup or liveness probe reached its
    /// failure threshold, so this incarnation is not probed again. The
    /// `Failure` result stands, and the kill is asked for on every sync
    /// (`computePodActions` reading `livenessManager`/`startupManager`) until
    /// the container stops or a new id shows up.
    pub on_hold: bool,
}

/// `maxProbeRetries` (pkg/kubelet/prober/prober.go): attempts per probe period
/// while the prober itself returns an error.
const MAX_PROBE_RETRIES: usize = 3;

/// A registered probe worker (`prober.worker`).
#[derive(Default)]
struct ProbeWorker {
    /// Probes of this worker executing now.
    probing: usize,
    /// `worker.stop()` was called: `run()` leaves its loop after the current
    /// `doProbe`.
    stopped: bool,
    /// A pending `manualTriggerCh` send: the next run ignores the period.
    triggered: bool,
    /// The periodic task of `worker.run`, woken by `manualTriggerCh` and
    /// `stopCh`. `None` until [`CriContainerRuntime::start_probe_workers`]:
    /// the callers of `check_liveness` and `apply_readiness` then probe.
    wake: Option<Arc<tokio::sync::Notify>>,
}

type ProbeStates = Arc<Mutex<std::collections::HashMap<String, ProbeState>>>;
type ProbeWorkers = Arc<Mutex<std::collections::HashMap<String, ProbeWorker>>>;

/// One `doProbe` of a worker. When it ends on a stopped worker, the deferred
/// cleanup of `run()` (prober/worker.go) happens: the cached result and then
/// the registration are removed.
struct Probing {
    key: String,
    states: ProbeStates,
    workers: ProbeWorkers,
}

impl Drop for Probing {
    fn drop(&mut self) {
        // Lock order: states, then workers.
        let mut states = self.states.lock().unwrap();
        let mut workers = self.workers.lock().unwrap();
        let Some(worker) = workers.get_mut(&self.key) else {
            return;
        };
        worker.probing = worker.probing.saturating_sub(1);
        if worker.stopped && worker.probing == 0 {
            states.remove(&self.key);
            workers.remove(&self.key);
        }
    }
}

/// `ProbeState` for `key`. A `container_id` other than the recorded one drops
/// the results and `onHold` (`doProbe`: "if w.containerID != c.ContainerID").
/// The worker's `lastResult`/`resultRun`, the consecutive counts here, carry
/// over to the new container as upstream.
fn probe_state_for<'a>(
    states: &'a mut std::collections::HashMap<String, ProbeState>,
    key: String,
    container_id: &str,
) -> &'a mut ProbeState {
    let st = states.entry(key).or_default();
    if st.container_id != container_id {
        *st = ProbeState {
            container_id: container_id.to_string(),
            consecutive_failures: st.consecutive_failures,
            consecutive_successes: st.consecutive_successes,
            ..Default::default()
        };
    }
    st
}

/// The container a probe worker sees: the one in the pod's published status
/// (`statusManager.GetPodStatus` in `worker.doProbe`), which may lag the runtime.
struct ProbeTarget {
    id: String,
    running: bool,
    /// The published `started` (`c.Started` in `doProbe`).
    started: bool,
    /// `state.running.startedAt`; `None` when the status has no start time
    /// (upstream's zero time: any `initialDelaySeconds` elapsed).
    started_at: Option<chrono::DateTime<Utc>>,
}

/// `podutil.GetContainerStatus` over the app then the init container statuses of
/// the published status. `None` while there is no container id to probe, or once
/// the pod is terminal (`worker.doProbe`).
fn probe_target(pod: &Pod, container_name: &str) -> Option<ProbeTarget> {
    let status = pod.status.as_ref()?;
    if matches!(status.phase, Some(Phase::Failed | Phase::Succeeded)) {
        return None;
    }
    let st = [&status.container_statuses, &status.init_container_statuses]
        .into_iter()
        .flatten()
        .flatten()
        .find(|s| {
            s.name == container_name && s.container_id.as_deref().is_some_and(|id| !id.is_empty())
        })?;
    let running = match &st.state {
        Some(ContainerState {
            running: Some(running),
            ..
        }) => Some(running),
        _ => None,
    };
    Some(ProbeTarget {
        id: cri_container_id(st.container_id.as_deref()?).to_string(),
        running: running.is_some(),
        started: st.started == Some(true),
        started_at: running.and_then(parse_started_at),
    })
}

/// The `Started` the pod's published status has for this container instance.
fn published_started(pod: &Pod, container_name: &str, id: &str) -> bool {
    let Some(status) = pod.status.as_ref() else {
        return false;
    };
    [&status.container_statuses, &status.init_container_statuses]
        .into_iter()
        .flatten()
        .flatten()
        .any(|s| {
            s.name == container_name
                && s.started == Some(true)
                && s.container_id.as_deref().map(cri_container_id) == Some(id)
        })
}

fn parse_started_at(running: &ContainerStateRunning) -> Option<chrono::DateTime<Utc>> {
    let at = running.started_at.as_deref()?;
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// `status.PodIP`, which `runProbe` (prober.go) passes to the network probers
/// as published: empty while the status has none.
fn published_pod_ip(pod: &Pod) -> String {
    pod.status
        .as_ref()
        .and_then(|s| s.pod_ip.clone())
        .unwrap_or_default()
}

/// Go's `net.Dial` reaches the local system for an empty host (`":port"`).
fn dial_host(host: &str) -> &str {
    if host.is_empty() {
        "localhost"
    } else {
        host
    }
}

/// The regular or init container `name`, and whether it is a non-restartable
/// init container (`GetContainerByIndex`, `IsRestartableInitContainer`).
fn spec_container<'a>(spec: &'a PodSpec, name: &str) -> Option<(&'a Container, bool)> {
    if let Some(c) = spec.containers.iter().find(|c| c.name == name) {
        return Some((c, false));
    }
    spec.init_containers
        .iter()
        .flatten()
        .find(|c| c.name == name)
        .map(|c| (c, c.restart_policy.as_deref() != Some("Always")))
}

/// `doProbe`: every probe worker of a terminal pod exits.
fn probe_workers_exited(pod: &Pod) -> bool {
    matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_ref()),
        Some(Phase::Failed | Phase::Succeeded)
    )
}

const PROBE_TYPES: [&str; 3] = ["startup", "readiness", "liveness"];

fn all_containers(pod: &Pod) -> impl Iterator<Item = &Container> {
    pod.spec.iter().flat_map(|s| {
        s.containers
            .iter()
            .chain(s.init_containers.iter().flatten())
    })
}

/// The runtime's id in a `<runtime>://<id>` `containerID`.
fn cri_container_id(container_id: &str) -> &str {
    container_id
        .split_once("://")
        .map_or(container_id, |(_, id)| id)
}

/// Advance a readiness probe's threshold state machine by one observation and
/// return the resulting readiness. Becomes ready after `success_threshold`
/// consecutive successes; not-ready after `failure_threshold` consecutive
/// failures; otherwise holds the prior readiness (level-triggered, matching the
/// upstream prober worker).
pub fn readiness_after_observation(
    st: &mut ProbeState,
    healthy: bool,
    success_threshold: i32,
    failure_threshold: i32,
) -> bool {
    if healthy {
        st.consecutive_successes += 1;
        st.consecutive_failures = 0;
        if st.consecutive_successes >= success_threshold.max(1) {
            st.ready = true;
            st.observed = true;
        }
    } else {
        st.consecutive_failures += 1;
        st.consecutive_successes = 0;
        if st.consecutive_failures >= failure_threshold.max(1) {
            st.ready = false;
            st.observed = true;
        }
    }
    st.ready
}

/// Errors from the CRI-backed runtime.
#[derive(Debug, thiserror::Error)]
pub enum CriRuntimeError {
    #[error(transparent)]
    Cri(#[from] CriError),

    #[error("init container {name} failed with exit code {exit_code}")]
    InitContainerFailed { name: String, exit_code: i32 },

    #[error("timed out waiting for init container {name} to complete")]
    InitContainerTimeout { name: String },

    #[error("provisioning volumes for pod {pod}: {source}")]
    Volumes {
        pod: String,
        #[source]
        source: anyhow::Error,
    },

    /// `killPodWithSyncResult` / `SyncTerminatingPod` failure: the pod is not
    /// known to be stopped, so termination must be retried.
    #[error("failed to kill pod {pod_uid}: {message}")]
    KillPod { pod_uid: String, message: String },

    #[error("no running container {container} for pod uid {pod_uid} to resize")]
    ResizeTargetNotFound { pod_uid: String, container: String },

    /// A prober error that is not a runtime call's (`runProbe`, prober.go).
    #[error("probe: {0}")]
    Probe(String),

    #[error("pod sandbox status is nil")]
    NilSandboxStatus,
}

type Result<T> = std::result::Result<T, CriRuntimeError>;

/// Status for a spec container the runtime has not created yet.
pub fn waiting_status(name: &str) -> ContainerStatus {
    ContainerStatus {
        name: name.to_string(),
        ready: false,
        restart_count: 0,
        state: Some(ContainerState {
            waiting: Some(ContainerStateWaiting {
                reason: Some("ContainerCreating".to_string()),
                message: None,
            }),
            ..Default::default()
        }),
        last_state: None,
        image: None,
        image_id: None,
        container_id: None,
        started: Some(false),
        allocated_resources: None,
        allocated_resources_status: None,
        resources: None,
        user: None,
        volume_mounts: None,
        stop_signal: None,
    }
}

/// Find a container's spec by name across the pod's regular and init containers
/// (used to resolve its `terminationMessagePolicy`). Ephemeral containers carry
/// a distinct type and always use the default `File` policy here.
pub fn find_container<'a>(pod: &'a Pod, name: &str) -> Option<&'a Container> {
    let spec = pod.spec.as_ref()?;
    spec.containers
        .iter()
        .chain(spec.init_containers.iter().flatten())
        .find(|c| c.name == name)
}

fn has_init_containers(pod: &Pod) -> bool {
    pod.spec
        .as_ref()
        .and_then(|s| s.init_containers.as_ref())
        .is_some_and(|ic| !ic.is_empty())
}

/// [`find_container`], or an ephemeral container as the `v1.Container` upstream
/// converts it to. It has no restart policy of its own, so only the name
/// matters to the restart decision.
fn started_container<'a>(pod: &'a Pod, name: &str) -> Option<Cow<'a, Container>> {
    if let Some(container) = find_container(pod, name) {
        return Some(Cow::Borrowed(container));
    }
    pod.spec
        .as_ref()?
        .ephemeral_containers
        .iter()
        .flatten()
        .find(|c| c.name == name)
        .map(|c| {
            Cow::Owned(Container {
                name: c.name.clone(),
                ..Default::default()
            })
        })
}

/// The runtime state behind an API status; `None` for a container the runtime
/// never created.
fn runtime_status_of(status: &ContainerStatus) -> Option<crate::lifecycle::RuntimeContainerStatus> {
    use crate::lifecycle::RuntimeContainerState;
    let state = status.state.as_ref()?;
    let (state, exit_code) = if state.running.is_some() {
        (RuntimeContainerState::Running, 0)
    } else if let Some(terminated) = &state.terminated {
        (RuntimeContainerState::Exited, terminated.exit_code)
    } else {
        status.container_id.as_ref()?;
        (RuntimeContainerState::Created, 0)
    };
    Some(crate::lifecycle::RuntimeContainerStatus {
        name: status.name.clone(),
        state,
        exit_code,
    })
}

/// Newest first, the order upstream keeps a pod's container statuses in
/// (`containerStatusByCreated`, kuberuntime/helpers.go:63-67), so that the
/// first one of a name is the current instance
/// (`FindContainerStatusByName`, container/runtime.go:426) and the rest are
/// the dead ones a restart leaves behind.
fn sort_newest_first(containers: &mut [v1::Container]) {
    containers.sort_by_key(|c| std::cmp::Reverse(c.created_at));
}

/// The pod's containers by kubernetes name, each list newest first.
fn containers_by_name(
    mut containers: Vec<v1::Container>,
) -> std::collections::HashMap<String, Vec<v1::Container>> {
    sort_newest_first(&mut containers);
    let mut by_name: std::collections::HashMap<String, Vec<v1::Container>> = Default::default();
    for c in containers {
        if let Some(name) = container_spec_name(&c) {
            by_name.entry(name).or_default().push(c);
        }
    }
    by_name
}

/// `calcRestartCountByLogDir` (kuberuntime_container.go:142-176): one more
/// than the highest `<n>.log[.*]` in a container's log directory, for when the
/// runtime has no record of the container any more.
fn calc_restart_count_by_log_dir(dir: &Path) -> u32 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| !e.path().is_dir())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let (count, rest) = name.split_once(".log")?;
            (rest.is_empty() || rest.starts_with('.'))
                .then(|| count.parse::<u32>().ok())
                .flatten()
        })
        .map(|n| n.saturating_add(1))
        .max()
        .unwrap_or(0)
}

/// `removeContainer` (kuberuntime_container.go:1364-1380): the logs go first,
/// so a container whose logs could not be removed is retried later.
async fn remove_container_and_logs(
    cri: &mut CriClient,
    id: &str,
    container_logs_dir: Option<&Path>,
) -> anyhow::Result<()> {
    crate::container_log_manager::remove_container_logs(cri, id).await?;
    if let Some(dir) = container_logs_dir {
        remove_legacy_log_symlink(cri, id, dir).await?;
    }
    cri.remove_container(id).await?;
    Ok(())
}

/// The rest of `removeContainerLog` (kuberuntime_container.go:1392-1408): the
/// symlink is named from the labels of the container's status.
async fn remove_legacy_log_symlink(
    cri: &mut CriClient,
    id: &str,
    dir: &Path,
) -> anyhow::Result<()> {
    let status = cri
        .container_status(id, false)
        .await?
        .status
        .ok_or_else(|| anyhow::anyhow!("container status is nil for {id:?}"))?;
    let label = |key| status.labels.get(key).map_or("", String::as_str);
    let symlink = crate::legacy_logs::legacy_log_symlink(
        dir,
        id,
        label(translate::labels::CONTAINER_NAME),
        label(translate::labels::POD_NAME),
        label(translate::labels::POD_NAMESPACE),
    );
    match std::fs::remove_file(&symlink) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(anyhow::anyhow!(
            "failed to remove container {id:?} log legacy symbolic link {symlink:?}: {e}"
        )),
        _ => Ok(()),
    }
}

/// The status this container reported on the previous sync, across both the
/// regular and init status lists. Upstream's `oldStatuses` map, built from the
/// pod's current API status (`kubelet_pods.go:2461-2470`).
fn old_container_status<'a>(pod: &'a Pod, name: &str) -> Option<&'a ContainerStatus> {
    let status = pod.status.as_ref()?;
    status
        .container_statuses
        .iter()
        .flatten()
        .chain(status.init_container_statuses.iter().flatten())
        .find(|cs| cs.name == name)
}

pub fn is_restartable_init_container(container: &Container) -> bool {
    container.restart_policy.as_deref() == Some("Always")
}

/// CRI filter selecting the one container to resize.
///
/// Two labels, both required. `CONTAINER_NAME` carries the BARE container name
/// — that is what `translate.rs:1208` stamps on the container at create time,
/// so a `<pod>_<container>` composite matches nothing. `POD_UID` scopes it to
/// the owning pod: the bare name alone matches every container called `c1` on
/// the node, and the conformance suite runs identically-named containers in
/// concurrent namespaces (`statuses_for` filters the same way).
pub fn resize_container_filter(pod_uid: &str, container_name: &str) -> v1::ContainerFilter {
    v1::ContainerFilter {
        label_selector: std::collections::HashMap::from([
            (
                translate::labels::CONTAINER_NAME.to_string(),
                container_name.to_string(),
            ),
            (translate::labels::POD_UID.to_string(), pod_uid.to_string()),
        ]),
        ..Default::default()
    }
}

/// The container a resize acts on: the newest RUNNING instance. Exited
/// instances of the same pod UID and container name (restarts) are never a
/// target; updating one would be accepted by the runtime and leave the live
/// container untouched.
pub fn select_resize_target(containers: Vec<v1::Container>) -> Option<v1::Container> {
    let running = v1::ContainerState::ContainerRunning as i32;
    containers
        .into_iter()
        .filter(|c| c.state == running)
        .max_by_key(|c| c.created_at)
}

/// True if the prior status shows a container that actually ran at least once
/// (as opposed to a pre-start `Waiting`/`PodInitializing` placeholder). Mirrors
/// upstream's `containerStatus != nil` guard — its runtime-derived `podStatus`
/// only carries a status once the container exists in the runtime.
fn container_has_run(cs: &ContainerStatus) -> bool {
    cs.restart_count > 0
        || cs.container_id.is_some()
        || matches!(
            cs.state,
            Some(ContainerState {
                running: Some(ContainerStateRunning { .. }),
                ..
            }) | Some(ContainerState {
                terminated: Some(ContainerStateTerminated { .. }),
                ..
            })
        )
}

/// Compute the CRI `attempt` (= restartCount) to stamp on a container about to
/// be (re)created, matching upstream `startContainer`
/// (`pkg/kubelet/kuberuntime/kuberuntime_container.go:224-227`):
///
/// ```text
/// restartCount := 0
/// containerStatus := podStatus.FindContainerStatusByName(container.Name)
/// if containerStatus != nil {
///     restartCount = containerStatus.RestartCount + 1
/// }
/// ```
///
/// Upstream reads its runtime-derived `podStatus`; we read the persisted API
/// pod status instead, because it is the only record of the prior count that
/// survives the CRI runtime removing the exited container — and, on a
/// liveness/startup-probe restart, tearing down the whole pod sandbox. Reading
/// `metadata.attempt` back off surviving CRI containers (what this used to do)
/// resets to 0 across that teardown, producing the non-monotonic `1 → 0`
/// NodeConformance failure ("should have monotonically increasing restart
/// count").
pub fn next_restart_attempt(pod: &Pod, container_name: &str) -> u32 {
    let Some(status) = pod.status.as_ref() else {
        return 0;
    };
    status
        .container_statuses
        .iter()
        .flatten()
        .chain(status.init_container_statuses.iter().flatten())
        .find(|cs| cs.name == container_name)
        .filter(|cs| container_has_run(cs))
        // `uint32(containerStatus.RestartCount + 1)`, as Go converts it
        // (kuberuntime_container.go).
        .map(|cs| cs.restart_count.wrapping_add(1) as u32)
        .unwrap_or(0)
}

fn is_https_to_http_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(source) = current {
        let message = source.to_string();
        if message.contains("server gave HTTP response to HTTPS client")
            || message.contains("InvalidContentType")
        {
            return true;
        }
        current = source.source();
    }
    false
}

/// What `start_pod` does with one init container.
enum InitStep {
    Done,
    /// Still running from an earlier try.
    Wait(String),
    /// Create the next instance, after stopping `kill`.
    Start {
        kill: Option<String>,
    },
    /// Failed and not to be restarted.
    Failed(i32),
}

/// Bytes and file count of everything in `<pod log directory>/<container>`: logs,
/// rotations and termination messages (`fileMetricsByDir`,
/// host_stats_provider.go:117-133).
fn container_log_usage(log_dir: &Path, container: &str) -> (u64, u64) {
    let Ok(entries) = std::fs::read_dir(log_dir.join(container)) else {
        return (0, 0);
    };
    entries
        .flatten()
        .filter_map(|e| e.metadata().ok())
        .filter(|m| !m.is_dir())
        .fold((0, 0), |(bytes, files), m| (bytes + m.len(), files + 1))
}

/// Read the tail of a container log file for the `FallbackToLogsOnError` path,
/// stripping CRI log framing the same way upstream's `readLastStringFromContainerLogs`
/// does (pkg/kubelet/kuberuntime/kuberuntime_container.go:591-594):
/// ```go
/// value := int64(kubecontainer.MaxContainerTerminationMessageLogLines)
/// buf, _ := circbuf.NewBuffer(kubecontainer.MaxContainerTerminationMessageLogLength)
/// if err := m.ReadLogs(ctx, path, "", &v1.PodLogOptions{TailLines: &value}, buf, buf); err != nil {
///     return fmt.Sprintf("Error on reading termination message from logs: %v", err)
/// }
/// return buf.String()
/// ```
/// Upstream `MaxContainerTerminationMessageLogLines = 80`,
/// `MaxContainerTerminationMessageLogLength = 2048`
/// (`pkg/kubelet/container/runtime.go:800-802`).
///
/// Returns `None` if the log is absent or produces no output after CRI-framing
/// is stripped.
pub fn read_log_tail(log_path: &str) -> Option<String> {
    let opts = kubernetes_rs_cri::stream::LogReadOptions {
        tail_lines: Some(status::MAX_TERMINATION_MESSAGE_LOG_LINES),
        limit_bytes: Some(status::MAX_TERMINATION_MESSAGE_LOG_LENGTH as i64),
        timestamps: false,
        since_unix: None,
    };
    let bytes = kubernetes_rs_cri::stream::read_log_file(std::path::Path::new(log_path), &opts)
        .ok()
        .filter(|b| !b.is_empty())?;
    let text = String::from_utf8_lossy(&bytes).into_owned();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// A `PodSandboxFilter` selecting one pod's sandboxes by UID, optionally
/// narrowed to a sandbox state.
///
/// The UID is the only unique key: pod names repeat freely across namespaces
/// (the conformance suite runs `netserver-0` in every concurrent
/// `pod-network-test-*` namespace), and a name-only selector makes one pod
/// adopt another's sandbox — both then share a netns, report the same podIP,
/// and the second container dies with `bind: address already in use`.
///
/// K8s ref: pkg/kubelet/kuberuntime/kuberuntime_sandbox.go:339
/// (`getSandboxIDByPodUID`) —
/// `LabelSelector: map[string]string{types.KubernetesPodUIDLabel: string(podUID)}`.
pub fn sandbox_filter_by_uid(pod_uid: &str, state: Option<i32>) -> v1::PodSandboxFilter {
    v1::PodSandboxFilter {
        label_selector: std::collections::HashMap::from([(
            translate::labels::POD_UID.to_string(),
            pod_uid.to_string(),
        )]),
        state: state.map(|state| v1::PodSandboxStateValue { state }),
        ..Default::default()
    }
}

/// `podSandboxByCreated` (pkg/kubelet/kuberuntime/helpers.go:52-61), as
fn id_and_attempt(sandbox: v1::PodSandbox) -> (String, u32) {
    let attempt = sandbox.metadata.map_or(0, |m| m.attempt);
    (sandbox.id, attempt)
}

/// `generatePodSandboxConfig(pod, attempt)` (`kuberuntime_sandbox.go:89`).
fn set_sandbox_attempt(config: &mut v1::PodSandboxConfig, attempt: u32) {
    if let Some(metadata) = config.metadata.as_mut() {
        metadata.attempt = attempt;
    }
}

/// `getSandboxIDByPodUID` sorts a pod's sandboxes: the highest attempt first,
/// or the latest creation time when either has no metadata. Equal attempts,
/// which upstream leaves unordered, go by creation time.
fn sort_sandboxes_newest_first(sandboxes: &mut [v1::PodSandbox]) {
    sandboxes.sort_by(|a, b| {
        let by_attempt = match (&a.metadata, &b.metadata) {
            (Some(a), Some(b)) => b.attempt.cmp(&a.attempt),
            _ => std::cmp::Ordering::Equal,
        };
        by_attempt.then_with(|| b.created_at.cmp(&a.created_at))
    });
}

/// A `PodSandboxFilter` selecting sandboxes by `(namespace, name)`, for callers
/// that only have what the runtime reports and no UID (orphan cleanup). Still
/// namespace-scoped: without the namespace label, removing `srv` in one
/// namespace would tear down `srv` in every other namespace.
pub fn sandbox_filter_by_namespaced_name(
    namespace: &str,
    pod_name: &str,
    state: Option<i32>,
) -> v1::PodSandboxFilter {
    v1::PodSandboxFilter {
        label_selector: std::collections::HashMap::from([
            (
                translate::labels::POD_NAMESPACE.to_string(),
                namespace.to_string(),
            ),
            (
                translate::labels::POD_NAME.to_string(),
                pod_name.to_string(),
            ),
        ]),
        state: state.map(|state| v1::PodSandboxStateValue { state }),
        ..Default::default()
    }
}

/// `computeInitContainerActions`' kill message (kuberuntime_container.go).
const UNKNOWN_INIT_CONTAINER_MESSAGE: &str =
    "Init container is in \"unknown\" state, try killing it before restart";

/// Drives a CRI v1 runtime (containerd → crun) for the kubelet.
#[derive(Clone)]
pub struct CriContainerRuntime {
    pub cri: CriClient,
    /// The kubelet's current static pods by (suffixed) name. A static pod's
    /// containers and sandbox are labelled with the static pod's own UID, but the
    /// pod the API shows, and every status/log/exec path reads back, is its
    /// *mirror* pod, which has a different, API-server-assigned UID. This is the
    /// `podManager` the runtime consults for `TranslatePodUID`
    /// ([`Self::pod_uid`]). `None` (tests): no translation.
    pub static_pods: Option<Arc<Mutex<std::collections::HashMap<String, Pod>>>>,
    /// Runtime class passed to `RunPodSandbox` (e.g. `crun`); empty = default.
    /// Root under which per-pod log directories are created.
    pub log_root: String,
    /// `kubelet.ContainerLogsDir`, where the legacy log symlinks go. `None`
    /// creates none.
    container_logs_dir: Option<PathBuf>,
    /// Provisions host-side pod volumes. `None` keeps `start_pod` volume-less
    /// (used by socket-only smoke tests); the kubelet always wires one in.
    pub volumes: Option<crate::volumes::VolumeManager>,
    /// `kubelet.serviceLister`; `None` without an API to read Services from.
    services: Option<super::service_lister::ServiceLister>,
    /// Threshold-tracking state for liveness/startup probes, keyed
    /// `<pod>/<container>/<liveness|startup>`. `Arc` so clones share it.
    pub probe_states: Arc<Mutex<std::collections::HashMap<String, ProbeState>>>,
    /// `manager.workers` (prober_manager.go): the keys, as in `probe_states`,
    /// of the probe workers that exist. A worker's results go with it.
    probe_workers: ProbeWorkers,
    /// The results managers' `Updates()` (`results_manager.go`): the pods
    /// whose probe results changed. Set once probe workers run their own tasks.
    probe_updates: Arc<std::sync::OnceLock<tokio::sync::mpsc::UnboundedSender<ProbedPod>>>,
    /// The published pods the worker tasks probe, by UID
    /// (`statusManager.GetPodStatus` in `doProbe`).
    probe_pods: Arc<Mutex<std::collections::HashMap<String, Pod>>>,
    /// `kubelet.reasonCache`: why containers failed to start. `Arc` so clones
    /// share it.
    reason_cache: Arc<ReasonCache>,
    /// `manager.start` of the prober manager (prober_manager.go).
    prober_start: chrono::DateTime<Utc>,
    /// `NewDefaultDockerKeyring()` (`kuberuntime_manager.go:348`): node-level
    /// docker config credentials for image pulls. `Arc` so clones share the cache.
    pub node_keyring: Arc<crate::credentialprovider::NodeKeyring>,
    /// Records Kubernetes lifecycle events. `None` disables event emission.
    pub event_recorder:
        Option<kubernetes_rs_storage::EventRecorder<kubernetes_rs_storage::StorageBackend>>,
    /// `KUBERNETES_SERVICE_HOST_OVERRIDE`, a kubernetes-rs-only setting for
    /// hosts whose pods cannot reach the ClusterIP: host and port injected
    /// into every container as `KUBERNETES_SERVICE_*` instead of those of the
    /// `default/kubernetes` Service. Empty (the default) means the Service.
    pub service_host: String,
    pub service_port: String,
    /// Cluster DNS server IPs (`--cluster-dns`) and domain (`--cluster-domain`)
    /// used to build the pod-sandbox `DnsConfig` for `ClusterFirst*` pods. Empty
    /// `cluster_dns` => pods inherit the node's resolv.conf.
    pub cluster_dns: Vec<String>,
    pub cluster_domain: String,
    /// Host resolver file (`--resolv-conf`, upstream default `/etc/resolv.conf`)
    /// used as the base of every pod's DNS config (`dns.go` `ResolverConfig`).
    pub resolv_conf: String,
    /// `kubeGenericRuntimeManager.seccompDefault`: `RuntimeDefault` for a
    /// container with no seccomp profile.
    seccomp_default: bool,
    /// `!singleProcessOOMKill` on cgroup v2: containers are created and resized
    /// with `memory.oom.group`.
    memory_oom_group: bool,
    /// `cpuCFSQuota` / `cpuCFSQuotaPeriod`.
    cpu_cfs: translate::CpuCfs,
    /// Node name, the `nodeRef` of upstream's DNS `Configurer` (node events).
    pub node_name: String,
    /// Node IPs (upstream `Configurer.nodeIPs`) used for the localhost
    /// nameserver fallback when `--resolv-conf` is empty (`dns.go:431-447`).
    pub node_ips: Vec<String>,
    /// The node's host IPs (`kl.getHostIPsAnyWay()`, kubelet_getters.go:
    /// 318-326), shared with the kubelet which refreshes it with every
    /// `NodeAddress` setter run. Empty = host IP unknown.
    pub host_ips: Arc<std::sync::Mutex<Vec<String>>>,
    /// Node allocatable (`cpu`/`memory`/`ephemeral-storage`/`hugepages-*`),
    /// used to default unset resourceFieldRef LIMITS into downward-API env
    /// (upstream `MergeContainerResourceLimits`). Empty leaves such vars unset.
    pub node_allocatable: crate::machine_info::SharedAllocatable,
    /// `imageManager.backOff` + `prevPullErrMsg` (`image_manager.go`), shared
    /// across clones so every pod sync sees the same back-off state.
    pub pull_back_off: Arc<crate::image_manager::PullBackOff>,
    /// `kubeGenericRuntimeManager.runtimeName` (kuberuntime_manager.go:303): the
    /// CRI `Version` RPC's `runtime_name`, the `<type>` of every reported
    /// container id (`containerd://<id>`). Upstream reads it once while building
    /// the manager; here the first status mapping resolves it. `Arc` so clones
    /// share the value.
    pub runtime_name: Arc<tokio::sync::OnceCell<String>>,
    /// `imageManager.imagePullManager` (`image_manager.go`): credential
    /// verification for already-present images
    /// (`KubeletEnsureSecretPulledImages`). `None` is upstream's
    /// `NoopImagePullManager` with the gate off: a present image is used
    /// without checking who may access it.
    pub image_pull_manager:
        Option<Arc<dyn crate::image_manager::image_pull_manager_core::ImagePullManager>>,
    /// Inputs of `configureContainerSwapResources` (`memorySwapBehavior`,
    /// swap controller availability, machine memory/swap capacity). `None`
    /// configures no swap resources.
    pub swap_environment: Option<crate::swap_util::SwapEnvironment>,
    /// MemoryQoS inputs (`memoryThrottlingFactor`, `getNodeAllocatable`).
    /// `None` sets no `memory.min` / `memory.high`.
    pub memory_qos: Option<crate::memory_qos::MemoryQos>,
    /// The deprecated `ChangeContainerStatusOnKubeletRestart` gate: nothing
    /// published before a restart stands in for a probe result.
    change_container_status_on_restart: bool,
    /// Pod cgroup placement (`runtimeHelper.GetPodCgroupParent`). `None` leaves
    /// `LinuxPodSandboxConfig.cgroup_parent` empty, as with `cgroupsPerQOS=false`.
    pub pod_cgroup_parent: Option<translate::PodCgroupParent>,
    /// `imageManager.puller` (`image_manager.go:90-95`): serial by default
    /// (`serializeImagePulls` defaults to true), shared across clones so the
    /// limit holds across every pod sync.
    pub image_puller: crate::image_manager::image_puller::ImagePuller,
    /// `imageManager.podPullingTimeRecorder`.
    pull_time_recorder: Option<std::sync::Arc<dyn crate::image_manager::PodPullingTimeRecorder>>,
    /// `throttleImagePulling` (`images/helpers.go:32`): token bucket guarding
    /// `PullImage`; `None` when `registryPullQPS` is 0.
    pub image_pull_throttle: Option<Arc<crate::image_manager::image_pull_throttle::PullThrottle>>,
    /// `Kubelet.usernsManager` (`kubelet.go:1113`). `None` when the
    /// `UserNamespacesSupport` gate is off (`MakeUserNsManager` returns a
    /// manager that does nothing then).
    userns_manager: Option<Arc<crate::userns::UsernsManager>>,
    /// The container manager's side of `GenerateRunContainerOptions`. Set once
    /// the kubelet has one, on a runtime that is already shared.
    pub container_resources:
        Arc<std::sync::OnceLock<Arc<dyn super::container_resources::ContainerResources>>>,
    /// The termination grace periods of the pod workers
    /// (`podSyncStatus.gracePeriod`), shared with the kubelet: a kill running
    /// here starts over when its pod's period is shortened.
    pub grace_periods: Arc<crate::lifecycle::PodGracePeriods>,
}

/// The `kubecontainer.ImageService` of one pull: binds the image spec,
/// sandbox config and memoised credentials to the runtime's pull path.
struct PullService<'a> {
    rt: &'a CriContainerRuntime,
    cri: &'a mut CriClient,
    spec: v1::ImageSpec,
    pod: Option<&'a Pod>,
    sandbox_cfg: Option<&'a v1::PodSandboxConfig>,
    creds_cell: &'a PullCredsCell,
}

impl crate::image_manager::image_puller::ImageService for PullService<'_> {
    type Creds = crate::credentialprovider::TrackedAuthConfig;

    async fn pull_image(
        &mut self,
    ) -> anyhow::Result<(String, Option<crate::credentialprovider::TrackedAuthConfig>)> {
        self.rt
            .pull_image(
                self.cri,
                self.spec.clone(),
                self.pod,
                self.sandbox_cfg,
                self.creds_cell,
            )
            .await
    }

    /// `puller.go:58-61`: best-effort `GetImageSize` (an `ImageStatus`).
    async fn get_image_size(&mut self) -> u64 {
        self.cri
            .image_status_spec(self.spec.clone(), false)
            .await
            .ok()
            .flatten()
            .map_or(0, |i| i.size)
    }
}

/// The metric variables of one `EnsureImageExists` call, recorded on drop.
struct EnsureImageRequest<'a> {
    pull_policy: &'a str,
    present_locally: Option<bool>,
    pull_required: Option<bool>,
}

impl Drop for EnsureImageRequest<'_> {
    fn drop(&mut self) {
        crate::image_manager::image_pull_metrics::record_ensure_image_request(
            self.pull_policy,
            self.present_locally,
            self.pull_required,
        );
    }
}

/// Memoised pull credentials of one `EnsureImageExists` call (`sync.OnceValues`).
type PullCredsCell = tokio::sync::OnceCell<
    std::result::Result<Vec<crate::credentialprovider::TrackedAuthConfig>, String>,
>;

/// `kubecontainer.GCPolicy` (`pkg/kubelet/container/container_gc.go:27-38`).
/// `Default` is the kubelet flags' defaults (`options.go:138-143`:
/// `--minimum-container-ttl-duration=0`, `--maximum-dead-containers-per-container=1`,
/// `--maximum-dead-containers=-1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContainerGcPolicy {
    /// Minimum age at which a container can be garbage collected, zero for no limit.
    pub min_age: std::time::Duration,
    /// Max number of dead containers any single pod (UID, container name) pair
    /// is allowed to have, less than zero for no limit.
    pub max_per_pod_container: i64,
    /// Max number of total dead containers, less than zero for no limit.
    pub max_containers: i64,
}

impl Default for ContainerGcPolicy {
    fn default() -> Self {
        Self {
            min_age: std::time::Duration::ZERO,
            max_per_pod_container: 1,
            max_containers: -1,
        }
    }
}

/// `containerGCInfo` (kuberuntime_gc.go:57-67).
struct ContainerGcInfo {
    id: String,
    name: String,
    /// Creation time, nanoseconds since the epoch.
    create_time: i64,
    /// The container is in UNKNOWN state: GC tries to stop it before removal.
    unknown: bool,
}

/// `sandboxGCInfo` (kuberuntime_gc.go:70-77).
struct SandboxGcInfo {
    id: String,
    create_time: i64,
    /// The sandbox is ready or still has containers.
    active: bool,
}

impl CriContainerRuntime {
    /// Connect to the CRI runtime at `socket`. `log_root` is the base dir for per-pod container logs.
    pub async fn connect(socket: impl AsRef<Path>, log_root: impl Into<String>) -> Result<Self> {
        let cri = CriClient::connect(socket).await?;
        // `metrics.Register` (`metrics.go:1300-1304`), gated on ImageVolume.
        image_volume_metrics::register_image_volume_metrics();
        crate::image_manager::image_pull_metrics::register_image_manager_metrics();
        crate::started_metrics::register_started_metrics();
        Ok(Self {
            cri,
            static_pods: None,
            log_root: log_root.into(),
            container_logs_dir: None,
            services: None,
            volumes: None,
            probe_states: Arc::new(Mutex::new(std::collections::HashMap::new())),
            probe_workers: ProbeWorkers::default(),
            probe_updates: Default::default(),
            probe_pods: Default::default(),
            reason_cache: Default::default(),
            prober_start: Utc::now(),
            node_keyring: Arc::new(crate::credentialprovider::NodeKeyring::default()),
            event_recorder: None,
            service_host: String::new(),
            service_port: "443".to_string(),
            cluster_dns: Vec::new(),
            cluster_domain: "cluster.local".to_string(),
            resolv_conf: "/etc/resolv.conf".to_string(),
            seccomp_default: false,
            memory_oom_group: false,
            cpu_cfs: Default::default(),
            node_name: String::new(),
            node_ips: Vec::new(),
            host_ips: Arc::new(std::sync::Mutex::new(Vec::new())),
            node_allocatable: crate::machine_info::shared_allocatable(Default::default()),
            pull_back_off: Arc::new(crate::image_manager::PullBackOff::default()),
            runtime_name: Arc::new(tokio::sync::OnceCell::new()),
            image_pull_manager: None,
            image_puller: crate::image_manager::image_puller::ImagePuller::new(true, None),
            pull_time_recorder: None,
            swap_environment: None,
            memory_qos: None,
            change_container_status_on_restart: kubernetes_rs_common::feature_gates::gate_enabled(
                "ChangeContainerStatusOnKubeletRestart",
            )
            .unwrap_or(false),
            pod_cgroup_parent: None,
            image_pull_throttle: None,
            userns_manager: None,
            container_resources: Arc::default(),
            grace_periods: Arc::default(),
        })
    }

    /// Share the kubelet's static-pod map so [`Self::pod_uid`] can translate a
    /// mirror pod's UID to its static pod's.
    pub fn with_static_pods(
        mut self,
        static_pods: Arc<Mutex<std::collections::HashMap<String, Pod>>>,
    ) -> Self {
        self.static_pods = Some(static_pods);
        self
    }

    /// The UID the runtime knows `pod` by: `podManager.TranslatePodUID`
    /// (`pkg/kubelet/pod/pod_manager.go:266-278`; the
    /// `translationByUID` table it reads is filled by `updatePodsInternal`,
    /// :174-208).
    /// The runtime records containers under the UID of the pod the kubelet
    /// *runs*, which for a static pod is the config-source pod; the mirror in the
    /// API (what status, logs, exec and probes are asked about) has its own UID.
    /// A mirror is translated only when it is the mirror of the current static
    /// pod of that name (`IsMirrorPodOf`, pod_manager.go:306); any other pod keeps
    /// its own UID.
    pub fn pod_uid<'a>(&self, pod: &'a Pod) -> std::borrow::Cow<'a, str> {
        match &self.static_pods {
            Some(static_pods) => {
                crate::static_pods::translate_pod_uid(&static_pods.lock().unwrap(), pod)
            }
            None => std::borrow::Cow::Borrowed(pod.metadata.uid.as_str()),
        }
    }

    /// Select the puller from `serializeImagePulls` / `maxParallelImagePulls`
    /// (`NewImageManager`, `image_manager.go:90-95`). Call before the runtime
    /// handle is shared.
    pub fn with_image_pulls(mut self, serialize: bool, max_parallel: Option<i32>) -> Self {
        self.image_puller =
            crate::image_manager::image_puller::ImagePuller::new(serialize, max_parallel);
        self
    }

    /// The image is present already: "stop recording if it is still in
    /// progress, as the image has already been pulled by another pod"
    /// (`image_manager.go:247-263`).
    fn stop_recording_pull(&self, event_ctx: Option<(&Pod, &str)>) {
        if let (Some(recorder), Some((pod, _))) = (&self.pull_time_recorder, event_ctx) {
            recorder.record_image_finished_pulling(&self.pod_uid(pod));
        }
    }

    /// Report each pod's image pulls to `recorder`.
    #[must_use]
    pub fn with_pull_time_recorder(
        mut self,
        recorder: std::sync::Arc<dyn crate::image_manager::PodPullingTimeRecorder>,
    ) -> Self {
        self.pull_time_recorder = Some(recorder);
        self
    }

    /// Set the swap configuration applied to every container's CRI resources.
    #[must_use]
    pub fn with_swap_environment(mut self, env: crate::swap_util::SwapEnvironment) -> Self {
        self.swap_environment = Some(env);
        self
    }

    /// Attach the user namespace manager (`klet.usernsManager`).
    #[must_use]
    pub fn with_userns_manager(mut self, m: Option<Arc<crate::userns::UsernsManager>>) -> Self {
        self.userns_manager = m;
        self
    }

    /// `GetOrCreateUserNamespaceMappings(pod, runtimeHandler)` as called from
    /// `NamespacesForPod` (`kuberuntime/util/util.go:104-131`): the runtime
    /// handler comes from the pod's RuntimeClass, and a failure fails the
    /// sandbox. `None` without a manager (gate off), leaving `userns_options`
    /// unset.
    pub async fn sandbox_user_namespace(
        &self,
        pod: &Pod,
    ) -> anyhow::Result<Option<v1::UserNamespace>> {
        let host_users = pod.spec.as_ref().and_then(|s| s.host_users);
        let Some(m) = self.userns_manager.as_ref() else {
            // A nil manager (gate off) still validates spec.hostUsers
            // (`GetOrCreateUserNamespaceMappings`, `userns_manager.go:406-425`).
            return crate::userns::disabled_user_namespace_mappings(host_users)
                .map_err(|e| anyhow::anyhow!(e));
        };
        let handler = self.sandbox_runtime_handler(pod).await?;
        m.get_or_create_user_namespace_mappings(
            Some((self.pod_uid(pod).as_ref(), host_users)),
            &handler,
        )
        .map_err(|e| anyhow::anyhow!(e))
    }

    /// Fill the sandbox config's `userns_options` (`generatePodSandboxLinuxConfig`
    /// -> `NamespacesForPod`).
    async fn apply_sandbox_user_namespace(
        &self,
        pod: &Pod,
        cfg: &mut v1::PodSandboxConfig,
    ) -> anyhow::Result<()> {
        let userns = self.sandbox_user_namespace(pod).await?;
        translate::set_sandbox_user_namespace(cfg, userns);
        Ok(())
    }

    /// `usernsManager.Release(podUID)` (`kubelet.go:2404`, `SyncTerminatedPod`).
    pub fn release_userns(&self, pod_uid: &str) {
        if let Some(m) = self.userns_manager.as_ref() {
            m.release(pod_uid);
        }
    }

    /// `usernsManager.CleanupOrphanedPodUsernsAllocations(allPods, runningPods)`
    /// (`kubelet_pods.go:1295`); errors are logged, as upstream does.
    pub async fn cleanup_orphaned_userns_allocations(&self, pods: &[String]) {
        let Some(m) = self.userns_manager.as_ref() else {
            return;
        };
        let mut cri = self.cri.clone();
        let running: Vec<String> = match cri.list_pod_sandbox(None).await {
            Ok(sbs) => sbs
                .iter()
                .filter_map(|sb| sb.labels.get(translate::labels::POD_UID).cloned())
                .collect(),
            Err(e) => {
                warn!("Error listing containers: {e}");
                return;
            }
        };
        if let Err(e) = m.cleanup_orphaned_pod_userns_allocations(pods, &running) {
            warn!("Failed cleaning up orphaned pod user namespaces allocations: {e}");
        }
    }

    /// A clone of the CRI client (its channels are shared) for components that
    /// speak to the runtime directly, such as the image GC manager.
    pub fn cri_client(&self) -> CriClient {
        self.cri.clone()
    }

    /// The runtime name from the CRI `Version` RPC, fetched once and cached
    /// (`kubeGenericRuntimeManager.runtimeName`).
    async fn runtime_name(&self) -> Result<&str> {
        self.runtime_name
            .get_or_try_init(|| async {
                let mut cri = self.cri.clone();
                Ok(cri.version().await?.runtime_name)
            })
            .await
            .map(String::as_str)
    }

    /// Query the CRI runtime's identity (Version RPC) and format it as the
    /// k8s `containerRuntimeVersion` string `<runtime_name>://<runtime_version>`
    /// (e.g. `containerd-rs://0.1.2`). Reflects whichever runtime the configured
    /// `CONTAINER_RUNTIME_ENDPOINT` actually points at, rather than a hardcoded
    /// literal.
    pub async fn runtime_version_string(&self) -> Result<String> {
        let mut cri = self.cri.clone();
        let v = cri.version().await?;
        Ok(format_runtime_version(&v))
    }

    /// CRI v1 `Status` RPC (kuberuntime_manager.go:424 `Status`): the runtime's
    /// `RuntimeReady`/`NetworkReady` conditions feeding the node's Ready state.
    pub async fn runtime_status(&self) -> Result<v1::StatusResponse> {
        let mut cri = self.cri.clone();
        Ok(cri.runtime_status(false).await?)
    }

    /// `kubeGenericRuntimeManager.UpdatePodCIDR`
    /// (kuberuntime_manager.go:2114-2127): hand the pod CIDR to the runtime
    /// through `UpdateRuntimeConfig`.
    pub async fn update_pod_cidr(&self, pod_cidr: &str) -> Result<()> {
        let mut cri = self.cri.clone();
        cri.update_runtime_config(v1::RuntimeConfig {
            network_config: Some(v1::NetworkConfig {
                pod_cidr: pod_cidr.to_string(),
            }),
        })
        .await?;
        Ok(())
    }

    /// Apply `KubeletConfiguration.runtimeRequestTimeout` to every CRI call
    /// (upstream `NewRemoteRuntimeService(endpoint, kubeCfg.RuntimeRequestTimeout...)`,
    /// pkg/kubelet/kubelet.go:408/411). Unset/zero keeps the 2m default.
    #[must_use]
    pub fn with_runtime_request_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.cri = self.cri.with_request_timeout(timeout);
        self
    }

    /// The per-request CRI timeout currently in effect.
    pub fn runtime_request_timeout(&self) -> std::time::Duration {
        self.cri.request_timeout()
    }

    /// Override the `kubernetes` Service host:port injected as KUBERNETES_SERVICE_*
    /// env into pods. An empty host overrides nothing.
    #[must_use]
    pub fn with_service_host(mut self, host: impl Into<String>, port: impl Into<String>) -> Self {
        self.service_host = host.into();
        self.service_port = port.into();
        self
    }

    /// Set the node allocatable used to default unset resourceFieldRef LIMITS
    /// into downward-API env (e.g. `limits.cpu` → node allocatable cpu).
    #[must_use]
    pub fn with_node_allocatable(
        mut self,
        allocatable: std::collections::HashMap<String, String>,
    ) -> Self {
        self.node_allocatable = crate::machine_info::shared_allocatable(allocatable);
        self
    }

    /// Like [`Self::with_node_allocatable`], but reads `handle` on every use;
    /// the kubelet refreshes it on each node-status sync (upstream reads
    /// `node.Status.Allocatable` per call, kubelet_resources.go:43-47).
    #[must_use]
    pub fn with_shared_node_allocatable(
        mut self,
        handle: crate::machine_info::SharedAllocatable,
    ) -> Self {
        self.node_allocatable = handle;
        self
    }

    /// Set the cluster DNS servers + domain used to populate `ClusterFirst*`
    /// pods' sandbox `DnsConfig`. `cluster_dns` is the raw `--cluster-dns` value
    /// (comma- or whitespace-separated IPs); empty leaves pods on node DNS. An
    /// empty `cluster_domain` adds no cluster search domains.
    #[must_use]
    pub fn with_cluster_dns(mut self, cluster_dns: &str, cluster_domain: &str) -> Self {
        self.cluster_dns = cluster_dns
            .split([',', ' '])
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        self.cluster_domain = cluster_domain.to_string();
        self
    }

    /// `podLogsDir`: move the pod log root and create it, mode 0750
    /// (`initializeModules`, kubelet.go:1588-1590). Unset or empty keeps the
    /// root given to [`Self::connect`].
    pub fn with_pod_logs_dir(mut self, pod_logs_dir: Option<&str>) -> anyhow::Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        let Some(dir) = pod_logs_dir.filter(|d| !d.is_empty()) else {
            return Ok(self);
        };
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o750)
            .create(dir)
            .map_err(|e| anyhow::anyhow!("error creating pod logs root directory {dir:?}: {e}"))?;
        self.log_root = dir.to_string();
        Ok(self)
    }

    /// Create the legacy container log directory (`initializeModules`,
    /// kubelet.go:1693-1698) and symlink every started container's log there.
    pub fn with_container_logs_dir(mut self, dir: &str) -> anyhow::Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o755)
            .create(dir)
            .map_err(|e| anyhow::anyhow!("failed to create directory {dir:?}: {e}"))?;
        self.container_logs_dir = Some(PathBuf::from(dir));
        Ok(self)
    }

    /// `startContainer`'s legacy symlink (kuberuntime_container.go:302-317).
    /// Only for a log that is there: a dangling link would just be swept.
    fn create_legacy_log_symlink(
        &self,
        container_id: &str,
        container_name: &str,
        sandbox_cfg: &v1::PodSandboxConfig,
        container_log: &Path,
    ) {
        let (Some(dir), Some(sandbox)) = (&self.container_logs_dir, &sandbox_cfg.metadata) else {
            return;
        };
        if matches!(std::fs::metadata(container_log), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            return;
        }
        let symlink = crate::legacy_logs::legacy_log_symlink(
            dir,
            container_id,
            container_name,
            &sandbox.name,
            &sandbox.namespace,
        );
        if let Err(e) = std::os::unix::fs::symlink(container_log, &symlink) {
            warn!(
                "Failed to create legacy symbolic link {symlink:?} to {container_log:?} \
                 of container {container_id}: {e}"
            );
        }
    }

    /// The dead-symlink half of `evictPodLogsDirectories`
    /// (kuberuntime_gc.go:354-397). Unlike the directory half it does not wait
    /// for all pod sources.
    pub async fn remove_dead_container_log_symlinks(&self) {
        if let Some(dir) = &self.container_logs_dir {
            crate::legacy_logs::remove_dead_log_symlinks(&mut self.cri.clone(), dir).await;
        }
    }

    /// `--seccomp-default` / `seccompDefault`.
    #[must_use]
    pub fn with_seccomp_default(mut self, seccomp_default: bool) -> Self {
        self.seccomp_default = seccomp_default;
        self
    }

    /// See [`crate::config::memory_oom_group`].
    #[must_use]
    pub fn with_memory_oom_group(mut self, memory_oom_group: bool) -> Self {
        self.memory_oom_group = memory_oom_group;
        self
    }

    /// Override the `ChangeContainerStatusOnKubeletRestart` gate.
    #[must_use]
    pub fn with_change_container_status_on_restart(mut self, change: bool) -> Self {
        self.change_container_status_on_restart = change;
        self
    }

    /// `--cpu-cfs-quota` and `--cpu-cfs-quota-period`.
    #[must_use]
    pub fn with_cpu_cfs(mut self, cpu_cfs: translate::CpuCfs) -> Self {
        self.cpu_cfs = cpu_cfs;
        self
    }

    /// Override the host resolver file used as the DNS base (`--resolv-conf`).
    #[must_use]
    pub fn with_resolv_conf(mut self, path: &str) -> Self {
        self.resolv_conf = path.to_string();
        self
    }

    /// Set the sandbox `cgroup_parent` placement from the kubelet cgroup flags
    /// (`cgroupRoot`, `cgroupsPerQOS`, `cgroupDriver`).
    pub fn with_cgroup_config(
        mut self,
        cgroup_root: &str,
        cgroups_per_qos: bool,
        cgroup_driver: &str,
    ) -> std::result::Result<Self, String> {
        self.pod_cgroup_parent =
            translate::PodCgroupParent::new(cgroup_root, cgroups_per_qos, cgroup_driver)?;
        Ok(self)
    }

    /// Set the node name used as the involved object of node-scoped DNS events.
    #[must_use]
    pub fn with_node_name(mut self, name: &str) -> Self {
        self.node_name = name.to_string();
        self
    }

    /// Set the node IPs (`Configurer.nodeIPs`) for the DNS localhost fallback.
    #[must_use]
    pub fn with_node_ips(mut self, ips: Vec<String>) -> Self {
        self.node_ips = ips;
        self
    }

    /// Share the kubelet's host-IP handle (`getHostIPsAnyWay`) used to
    /// resolve downward-API `status.hostIP(s)` at container-create time.
    #[must_use]
    pub fn with_host_ips(mut self, host_ips: Arc<std::sync::Mutex<Vec<String>>>) -> Self {
        self.host_ips = host_ips;
        self
    }

    /// Upstream `Configurer.GetPodDNS`: host resolv.conf base + policy/dnsConfig,
    /// recording the `MissingClusterDNS` / `DNSConfigForming` events it raises.
    pub async fn pod_dns(&self, pod: &Pod) -> anyhow::Result<v1::DnsConfig> {
        let host = translate::read_host_dns_config(&self.resolv_conf)
            .map_err(|e| anyhow::anyhow!("reading {}: {e}", self.resolv_conf))?;
        let (dns, events) = translate::get_pod_dns_with_events(
            pod,
            &self.cluster_dns,
            &self.cluster_domain,
            &host,
            &self.resolv_conf,
            &self.node_ips,
        );
        for ev in events {
            match ev.target {
                translate::DnsEventTarget::Pod => {
                    self.emit_event(
                        pod,
                        None,
                        ev.reason,
                        kubernetes_rs_common::resources::EventType::Warning,
                        &ev.message,
                    )
                    .await
                }
                translate::DnsEventTarget::Node => {
                    self.emit_node_event(ev.reason, &ev.message).await
                }
            }
        }
        Ok(dns)
    }

    /// Record a Warning event against this node (upstream `Configurer.nodeRef`:
    /// kind Node, name = uid = node name).
    async fn emit_node_event(&self, reason: &str, message: &str) {
        let Some(recorder) = &self.event_recorder else {
            return;
        };
        let involved = kubernetes_rs_common::resources::ObjectReference {
            kind: Some("Node".to_string()),
            namespace: None,
            name: Some(self.node_name.clone()),
            uid: Some(self.node_name.clone()),
            api_version: Some("v1".to_string()),
            resource_version: None,
            field_path: None,
        };
        let source = kubernetes_rs_common::resources::EventSource {
            component: crate::events::KUBELET_COMPONENT.to_string(),
            host: Some(self.node_name.clone()).filter(|n| !n.is_empty()),
        };
        let _ = recorder
            .event(
                &involved,
                &source,
                kubernetes_rs_common::resources::EventType::Warning,
                reason,
                message,
            )
            .await;
    }

    /// Upstream `kl.dnsConfigurer.CheckLimitsForResolvConf` (`dns.go:178`),
    /// invoked once at sync-loop start when `--resolv-conf` is non-empty
    /// (`kubelet.go:2524`).
    pub async fn check_limits_for_resolv_conf(&self) {
        if self.resolv_conf.is_empty() {
            return;
        }
        if let Some(msg) =
            translate::check_limits_for_resolv_conf(&self.resolv_conf, &self.cluster_domain)
        {
            tracing::warn!("CheckLimitsForResolvConf: {msg}");
            self.emit_node_event("CheckLimitsForResolvConf", &msg).await;
        }
    }

    /// Attach a [`VolumeManager`](crate::volumes::VolumeManager) so `start_pod`
    /// provisions host-side pod volumes and mounts them into containers.
    #[must_use]
    pub fn with_volumes(mut self, volumes: crate::volumes::VolumeManager) -> Self {
        // The Service informer `NewMainKubelet` starts when it has a client.
        if let (Some(storage), Ok(rt)) = (
            volumes.storage.clone(),
            tokio::runtime::Handle::try_current(),
        ) {
            let services = super::service_lister::ServiceLister::default();
            let lister = services.clone();
            rt.spawn(async move { lister.run(storage).await });
            self.services = Some(services);
        }
        self.volumes = Some(volumes);
        self
    }

    /// Replace the node-level docker keyring (default: `NewDefaultDockerKeyring`),
    /// e.g. with fixed search paths.
    #[must_use]
    /// The `getServiceAccount` / `getServiceAccountToken` pair the credential
    /// provider plugins are registered with (`kubelet.go:751-766`,
    /// `kuberuntime_manager.go:310`). `None` without volumes or storage:
    /// upstream's standalone kubelet cannot read service accounts either.
    pub fn credential_provider_service_accounts(
        &self,
    ) -> Option<(
        crate::credentialprovider_plugin::GetServiceAccountFn,
        crate::credentialprovider_plugin::GetServiceAccountTokenFn,
    )> {
        let volumes = self.volumes.as_ref()?;
        let storage = volumes.storage.clone()?;
        let get_service_account: crate::credentialprovider_plugin::GetServiceAccountFn =
            Arc::new(move |namespace, name| {
                let storage = storage.clone();
                Box::pin(async move {
                    use kubernetes_rs_storage::Storage;
                    let key = kubernetes_rs_storage::build_key(
                        "serviceaccounts",
                        Some(&namespace),
                        &name,
                    );
                    let sa: kubernetes_rs_common::resources::ServiceAccount =
                        storage.get(&key).await?;
                    Ok(crate::credentialprovider_plugin::ServiceAccountData {
                        uid: sa.metadata.uid,
                        annotations: sa
                            .metadata
                            .annotations
                            .unwrap_or_default()
                            .into_iter()
                            .collect(),
                    })
                })
            });
        Some((
            get_service_account,
            crate::credentialprovider_plugin::token_manager_source(
                volumes.sa_token_manager.clone(),
            ),
        ))
    }

    pub fn with_node_keyring(mut self, keyring: crate::credentialprovider::NodeKeyring) -> Self {
        self.node_keyring = Arc::new(keyring);
        self
    }

    /// Emit Kubernetes lifecycle events through `storage`.
    #[must_use]
    pub fn with_event_recorder(
        mut self,
        storage: Arc<kubernetes_rs_storage::StorageBackend>,
    ) -> Self {
        self.event_recorder = Some(kubernetes_rs_storage::EventRecorder::new(storage).queued());
        self
    }

    /// Replace the event recorder in place (see `Kubelet::with_event_storage`).
    pub fn set_event_recorder(&mut self, storage: Arc<kubernetes_rs_storage::StorageBackend>) {
        self.event_recorder = Some(kubernetes_rs_storage::EventRecorder::new(storage).queued());
    }

    /// Emit a pod/container lifecycle event. No-op without an event recorder.
    pub async fn emit_event(
        &self,
        pod: &Pod,
        container_name: Option<&str>,
        reason: &str,
        event_type: kubernetes_rs_common::resources::EventType,
        message: &str,
    ) {
        let Some(recorder) = &self.event_recorder else {
            return;
        };
        let _ = crate::events::emit_lifecycle_event(
            recorder,
            pod,
            container_name,
            reason,
            event_type,
            message,
        )
        .await;
    }

    /// [`Self::emit_event`] for a container on the termination path: queued,
    /// so that the kill never waits for the API server.
    fn queue_container_event(
        &self,
        pod: &Pod,
        container_name: &str,
        reason: &str,
        event_type: kubernetes_rs_common::resources::EventType,
        message: &str,
    ) {
        if let Some(recorder) = &self.event_recorder {
            crate::events::queue_lifecycle_event(
                recorder,
                pod,
                Some(container_name),
                reason,
                event_type,
                message,
            );
        }
    }

    async fn emit_warning(&self, pod: &Pod, reason: &str, message: &str) {
        let warning = kubernetes_rs_common::resources::EventType::Warning;
        self.emit_event(pod, None, reason, warning, message).await;
    }

    /// `FailedKillPod` for a failed kill (kubelet.go:2224-2227).
    async fn record_kill_failure<T>(&self, pod: &Pod, result: Result<T>) -> Result<T> {
        if let Err(e) = &result {
            let message = format!("error killing pod: {e}");
            self.emit_warning(pod, "FailedKillPod", &message).await;
        }
        result
    }

    /// Provision a pod's host-side volumes, returning the volume-name →
    /// host-path map. Empty when no VolumeManager is attached.
    pub async fn create_pod_volumes(
        &self,
        pod: &Pod,
    ) -> Result<std::collections::HashMap<String, String>> {
        match self.volumes.as_ref() {
            Some(vm) => {
                vm.create_pod_volumes(pod)
                    .await
                    .map_err(|source| CriRuntimeError::Volumes {
                        pod: pod.metadata.name.clone(),
                        source,
                    })
            }
            None => Ok(std::collections::HashMap::new()),
        }
    }

    /// Extra supplemental groups the pod's mounted volumes contribute, from the
    /// `pv.beta.kubernetes.io/gid` annotation on each PVC-bound PV. Filtered and
    /// de-duplicated per upstream `getExtraSupplementalGID`; empty when no
    /// VolumeManager is attached. Appended to the sandbox + container security
    /// contexts so a pod can read a volume whose files are owned by that GID —
    /// the runtime-helper half of upstream `GetExtraSupplementalGroupsForPod`.
    async fn pod_extra_supplemental_groups(&self, pod: &Pod) -> Vec<i64> {
        match self.volumes.as_ref() {
            Some(vm) => translate::extra_supplemental_gids(&vm.volume_gids(pod).await, pod),
            None => Vec::new(),
        }
    }

    /// `generatePodSandboxConfig` as the pull path needs it (log dir + DNS):
    /// `PodSandboxConfig` rides on `PullImage` (`EnsureImageExists`'s
    /// `podSandboxConfig`, `images/image_manager.go:160`).
    pub async fn pod_sandbox_config(&self, pod: &Pod) -> anyhow::Result<v1::PodSandboxConfig> {
        let mut cfg = translate::sandbox_config_with_cgroup_parent(
            pod,
            &self.log_dir_for(pod),
            self.pod_cgroup_parent.as_ref(),
        )
        .map_err(|e| anyhow::anyhow!("sandbox cgroup parent for pod {}: {e}", pod.metadata.name))?;
        cfg.dns_config = Some(self.pod_dns(pod).await?);
        self.configure_sandbox_hostname(pod, &mut cfg)?;
        self.configure_sandbox_resources(pod, &mut cfg);
        self.apply_sandbox_user_namespace(pod, &mut cfg).await?;
        Ok(cfg)
    }

    /// Ensure an image is present, honoring the pull policy. `Never` requires it
    /// to already exist; `Always` always pulls; `IfNotPresent` (default) pulls
    /// only when absent.
    pub async fn ensure_image(
        &self,
        image: &str,
        pull_policy: Option<&str>,
        event_ctx: Option<(&Pod, &str)>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
    ) -> anyhow::Result<()> {
        self.ensure_image_ref(image, pull_policy, event_ctx, sandbox_cfg)
            .await
            .map(|_| ())
    }

    /// [`Self::ensure_image`] returning the image reference upstream's
    /// `EnsureImageExists` returns (`images/image_manager.go:194`): the
    /// `ImageStatus` image id when the image is already present, else the
    /// `PullImageResponse.image_ref`. An image volume's `Mount.image.image` is
    /// this value (`kuberuntime_manager.go:1840`).
    pub fn ensure_image_ref<'a>(
        &'a self,
        image: &'a str,
        pull_policy: Option<&'a str>,
        event_ctx: Option<(&'a Pod, &'a str)>,
        sandbox_cfg: Option<&'a v1::PodSandboxConfig>,
    ) -> impl std::future::Future<Output = anyhow::Result<String>> + 'a {
        Box::pin(self.ensure_image_ref_unboxed(image, pull_policy, event_ctx, sandbox_cfg))
    }

    async fn ensure_image_ref_unboxed(
        &self,
        image: &str,
        pull_policy: Option<&str>,
        event_ctx: Option<(&Pod, &str)>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
    ) -> anyhow::Result<String> {
        use crate::image_manager::{self as im, ImageErrorKind, ImageManagerError};
        use kubernetes_rs_common::resources::EventType;
        let policy = pull_policy.unwrap_or("IfNotPresent");
        // The deferred `recordEnsureImageRequest` (`image_manager.go:171-173`).
        let mut request = EnsureImageRequest {
            pull_policy: policy,
            present_locally: None,
            pull_required: None,
        };
        let mut cri = self.cri.clone();
        // `makeLookupPullCredentialsFunc` (`image_manager.go:278`): the lookup
        // runs at most once, and no earlier than needed.
        let creds_cell = PullCredsCell::new();
        // `logIt` (`image_manager.go:131-137`): an event only when the caller
        // has an object reference; otherwise upstream just logs.
        let log_it = |etype: EventType, reason: &'static str, msg: String| async move {
            match event_ctx {
                Some((p, c)) => {
                    let container = (!c.is_empty()).then_some(c);
                    boxed(|| self.emit_event(p, container, reason, etype, &msg)).await;
                }
                None => tracing::info!(image, reason, "{msg}"),
            }
        };
        // `applyDefaultImageTag` (`image_manager.go:168-174`).
        let tagged = match im::apply_default_image_tag(image) {
            Ok(t) => t,
            Err(e) => {
                let message = im::failed_default_tag_message(image, &e);
                log_it(EventType::Warning, "InspectFailed", message.clone()).await;
                return Err(ImageManagerError {
                    kind: ImageErrorKind::InvalidImageName,
                    message,
                }
                .into());
            }
        };
        // `EnsureImageExists` (`images/image_manager.go:194`): the pod runtime
        // handler goes in the ImageSpec of both ImageStatus and PullImage.
        let handler = boxed(|| self.pod_runtime_handler(event_ctx.map(|(p, _)| p))).await?;
        // `EnsureImageExists` (`images/image_manager.go:185-192`): the pod's
        // annotations ride in the ImageSpec of ImageStatus and PullImage
        // (`toRuntimeAPIImageSpec`, `kuberuntime/convert.go:63-81`).
        let annotations = event_ctx
            .and_then(|(p, _)| p.metadata.annotations.clone())
            .unwrap_or_default();
        let spec = kubernetes_rs_cri::to_runtime_api_image_spec(&tagged, &handler, &annotations);

        // `imagePullPrecheck` (`image_manager.go:108-129`).
        if policy != "Always" {
            let present = match boxed(|| cri.image_status_spec(spec.clone(), false)).await {
                Ok(p) => p,
                Err(e) => {
                    // The Go code formats the (empty) imageRef, not the image.
                    let message = im::failed_to_inspect_message("", &pull_err_message(e));
                    log_it(EventType::Warning, "InspectFailed", message.clone()).await;
                    return Err(ImageManagerError {
                        kind: ImageErrorKind::ImageInspect,
                        message,
                    }
                    .into());
                }
            };
            // `imagePullPrecheck`'s `imageFound`.
            let present = present.filter(|p| !p.id.is_empty());
            request.present_locally = Some(present.is_some());
            if let Some(present) = present {
                request.pull_required = Some(false);
                let Some(pm) = self.image_pull_manager.clone() else {
                    // `EnsureImageExists` with `KubeletEnsureSecretPulledImages`
                    // off (`image_manager.go:241-249`).
                    log_it(
                        EventType::Normal,
                        "Pulled",
                        im::already_present_message(image),
                    )
                    .await;
                    self.stop_recording_pull(event_ctx);
                    return Ok(present.id);
                };
                // `MustAttemptImagePull` (`image_manager.go:251-262`): the
                // present image is used only when this pod's credentials may
                // access it.
                request.pull_required = None;
                let must_pull = boxed(|| {
                    self.must_attempt_image_pull(
                        &*pm,
                        image,
                        &tagged,
                        &present.id,
                        event_ctx,
                        sandbox_cfg,
                        &creds_cell,
                    )
                })
                .await?;
                request.pull_required = Some(must_pull);
                if !must_pull {
                    log_it(
                        EventType::Normal,
                        "Pulled",
                        format!(
                            "Container image {image:?} already present on machine and can be accessed by the pod"
                        ),
                    )
                    .await;
                    self.stop_recording_pull(event_ctx);
                    return Ok(present.id);
                }
            }
            // With `Never` and no image, the precheck itself fails and
            // `pull_required` stays unknown.
            if request.present_locally == Some(true) {
                request.pull_required = Some(true);
            }
            if policy == "Never" {
                // `imageNotPresentOnNeverPolicyError` (`image_manager.go:155`).
                log_it(
                    EventType::Warning,
                    "ErrImageNeverPull",
                    im::never_pull_message(image),
                )
                .await;
                // The typed error lets the kubelet report `ErrImageNeverPull`
                // via reason_from_anyhow.
                return Err(anyhow::Error::new(crate::lifecycle::ImageNeverPullError {
                    image: image.to_string(),
                }));
            }
        }
        request.pull_required = Some(true);
        // `pullImage` (`image_manager.go:323-336`): record the intent to pull
        // before anything else, and the outcome on the way out.
        if let Some(pm) = &self.image_pull_manager {
            if let Err(e) = pm.record_pull_intent(image) {
                return Err(anyhow::anyhow!(
                    "Failed to record image pull intent for container image {image:?}: {e}"
                ));
            }
        }
        let result = boxed(|| {
            self.pull_with_back_off(
                &mut cri,
                image,
                spec,
                event_ctx,
                sandbox_cfg,
                &creds_cell,
                &log_it,
            )
        })
        .await;
        if let Some(pm) = &self.image_pull_manager {
            match &result {
                Ok((image_ref, creds)) => pm.record_image_pulled(
                    image,
                    image_ref,
                    Some(&im::tracked_to_image_pull_creds(creds.as_ref())),
                ),
                Err(_) => pm.record_image_pull_failed(image),
            }
        }
        result.map(|(image_ref, _)| image_ref)
    }

    /// The tail of `pullImage` (`image_manager.go:332-359`): back-off check,
    /// pull, back-off bookkeeping. Returns the image ref and the credential the
    /// pull succeeded with (`None`: anonymous).
    #[allow(
        clippy::too_many_arguments,
        reason = "mirrors pullImage's parameter list"
    )]
    async fn pull_with_back_off<F, Fut>(
        &self,
        cri: &mut CriClient,
        image: &str,
        spec: v1::ImageSpec,
        event_ctx: Option<(&Pod, &str)>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
        creds_cell: &PullCredsCell,
        log_it: &F,
    ) -> anyhow::Result<(String, Option<crate::credentialprovider::TrackedAuthConfig>)>
    where
        F: Fn(kubernetes_rs_common::resources::EventType, &'static str, String) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        use crate::image_manager::{self as im, ImageErrorKind, ImageManagerError};
        use kubernetes_rs_common::resources::EventType;
        // `pullImage` (`image_manager.go:332-353`): the back-off is keyed
        // `<podUID>_<image>`; without an object reference upstream has no pod
        // either (`podUID` is empty for image volumes' callers).
        // (A mirror pod is keyed by its static pod's UID, [`Self::pod_uid`].)
        let pod_uid = event_ctx.map(|(p, _)| self.pod_uid(p));
        let back_off_key = im::back_off_key(pod_uid.as_deref().unwrap_or_default(), image);
        if let im::BackOffCheck::BackOff {
            event_message,
            message,
        } = self
            .pull_back_off
            .check(&back_off_key, image, std::time::Instant::now())
        {
            log_it(EventType::Normal, im::BACK_OFF_PULL_IMAGE, event_message).await;
            return Err(ImageManagerError {
                kind: ImageErrorKind::ImagePullBackOff,
                message,
            }
            .into());
        }
        if let (Some(recorder), Some(uid)) = (&self.pull_time_recorder, pod_uid.as_deref()) {
            recorder.record_image_started_pulling(uid);
        }
        // `pullImage` (`image_manager.go:300-359`).
        log_it(
            EventType::Normal,
            "Pulling",
            format!("Pulling image {image:?}"),
        )
        .await;
        let started = std::time::Instant::now();
        // `m.puller.pullImage` (`image_manager.go:358`).
        let mut service = PullService {
            rt: self,
            cri,
            spec,
            pod: event_ctx.map(|(p, _)| p),
            sandbox_cfg,
            creds_cell,
        };
        let pulled = boxed(|| self.image_puller.pull_image(&mut service)).await;
        if let Some(e) = pulled.err {
            log_it(
                EventType::Warning,
                "Failed",
                format!("Failed to pull image {image:?}: {e}"),
            )
            .await;
            let (message, kind) = im::eval_cri_pull_err(image, &e.to_string());
            self.pull_back_off.record_failure(
                &back_off_key,
                kind,
                &message,
                std::time::Instant::now(),
            );
            return Err(ImageManagerError { kind, message }.into());
        }
        let (image_ref, used_creds, size) =
            (pulled.image_ref, pulled.credentials_used, pulled.image_size);
        // `image_manager.go:371`: only a successful pull ends the session.
        if let (Some(recorder), Some(uid)) = (&self.pull_time_recorder, pod_uid.as_deref()) {
            recorder.record_image_finished_pulling(uid);
        }
        // `m.backOff.GC()` (`image_manager.go:378`).
        self.pull_back_off.record_success(std::time::Instant::now());
        // `ImagePullDuration`, including the time waiting in the puller's queue.
        crate::image_manager::image_pull_metrics::IMAGE_PULL_DURATION_SECONDS
            .with_label_values(
                &[crate::image_manager::image_pull_metrics::image_size_bucket(
                    size,
                )],
            )
            .observe((started.elapsed().as_millis() as f64) / 1000.0);
        let took = im::go_duration_string(pulled.pull_duration);
        let took_incl_waiting = im::go_duration_string(started.elapsed());
        log_it(
            EventType::Normal,
            "Pulled",
            format!(
                "Successfully pulled image {image:?} in {took} ({took_incl_waiting} including waiting). Image size: {size} bytes."
            ),
        )
        .await;
        Ok((image_ref, used_creds))
    }

    /// Port of `getPullSecretsForPod` (`kubelet_pods.go:1070-1095`): the
    /// pod's `imagePullSecrets` that can be read; unreadable ones emit
    /// `FailedToRetrieveImagePullSecret`.
    async fn get_pull_secrets_for_pod(&self, pod: &Pod) -> Vec<Secret> {
        let refs = pod
            .spec
            .as_ref()
            .and_then(|s| s.image_pull_secrets.as_deref())
            .unwrap_or_default();
        let storage = self.volumes.as_ref().and_then(|v| v.storage.as_ref());
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        let (mut secrets, mut failed) = (Vec::new(), Vec::new());
        for r in refs {
            // API validation permitted entries with empty names; ignored.
            let name = r.name.as_str();
            if name.is_empty() {
                continue;
            };
            let key = kubernetes_rs_storage::build_key("secrets", Some(ns), name);
            match storage {
                Some(st) => match st.get::<Secret>(&key).await {
                    Ok(s) => secrets.push(s),
                    Err(_) => failed.push(name.to_string()),
                },
                None => failed.push(name.to_string()),
            }
        }
        if !failed.is_empty() {
            self.emit_event(
                pod,
                None,
                "FailedToRetrieveImagePullSecret",
                kubernetes_rs_common::resources::EventType::Warning,
                &format!(
                    "Unable to retrieve some image pull secrets ({}); attempting to pull the image may not succeed.",
                    failed.join(", ")
                ),
            )
            .await;
        }
        secrets
    }

    /// Port of `imageManager.makeLookupPullCredentialsFunc` +
    /// `kubeGenericRuntimeManager.PullImage` (`kuberuntime_image.go:33-71`):
    /// with no matching credentials pull anonymously, otherwise try each in
    /// order and aggregate the failures.
    async fn pull_image(
        &self,
        cri: &mut CriClient,
        spec: v1::ImageSpec,
        pod: Option<&Pod>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
        creds_cell: &PullCredsCell,
    ) -> anyhow::Result<(String, Option<crate::credentialprovider::TrackedAuthConfig>)> {
        // Credentials are resolved first: `EnsureImageExists` calls
        // `lookupPullCredentials` (`image_manager.go:276`) before
        // `puller.pullImage` (`:358`), and only then reaches the throttle.
        let creds = self
            .pull_credentials(creds_cell, pod, sandbox_cfg, &spec.image)
            .await?
            .clone();
        // `throttledImageService.PullImage` (`images/helpers.go:47-52`) wraps
        // the runtime manager's `PullImage`, which loops over all credentials
        // itself (`kuberuntime_image.go:50-68`): one token per logical pull,
        // not per credential attempt.
        if let Some(t) = &self.image_pull_throttle {
            if !t.try_accept() {
                anyhow::bail!("pull QPS exceeded");
            }
        }
        if creds.is_empty() {
            return cri
                .pull_image_spec(spec, sandbox_cfg.cloned())
                .await
                .map(|r| (r, None))
                .map_err(|e| anyhow::anyhow!("{}", pull_err_message(e)));
        }
        let mut errs = Vec::new();
        for c in creds {
            let auth = v1::AuthConfig {
                username: c.auth.username.clone(),
                password: c.auth.password.clone(),
                ..Default::default()
            };
            match cri
                .pull_image_spec_with_auth(spec.clone(), Some(auth), sandbox_cfg.cloned())
                .await
            {
                Ok(r) => return Ok((r, Some(c))),
                Err(e) => errs.push(pull_err_message(e)),
            }
        }
        // `utilerrors.NewAggregate`: a lone error is its own message.
        match errs.as_slice() {
            [one] => Err(anyhow::anyhow!("{one}")),
            _ => Err(anyhow::anyhow!("[{}]", errs.join(", "))),
        }
    }

    /// `lookupPullCredentials` (`image_manager.go:278-316`), memoised in `cell`
    /// like `sync.OnceValues`.
    async fn pull_credentials<'c>(
        &self,
        cell: &'c PullCredsCell,
        pod: Option<&Pod>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
        image: &str,
    ) -> anyhow::Result<&'c Vec<crate::credentialprovider::TrackedAuthConfig>> {
        let r = cell
            .get_or_init(|| async {
                let secrets = match pod {
                    Some(p) => self.get_pull_secrets_for_pod(p).await,
                    None => Vec::new(),
                };
                // `NewExternalCredentialProviderDockerKeyring` reads the
                // process-wide registry of providers registered at startup.
                // The pod is named by its sandbox metadata
                // (`makeLookupPullCredentialsFunc`, `image_manager.go:289-305`).
                let metadata = sandbox_cfg.and_then(|c| c.metadata.clone()).unwrap_or_default();
                let external =
                    crate::credentialprovider_plugin::new_external_credential_provider_docker_keyring(
                        &crate::credentialprovider_plugin::PodInfo {
                            namespace: metadata.namespace,
                            name: metadata.name,
                            uid: metadata.uid,
                            service_account_name: pod
                                .and_then(|p| p.spec.as_ref())
                                .and_then(|s| s.service_account_name.clone())
                                .unwrap_or_default(),
                        },
                    );
                crate::credentialprovider::lookup_pull_credentials_tracked(
                    &secrets,
                    &self.node_keyring,
                    &external,
                    image,
                )
                .await
                .map_err(|e| e.to_string())
            })
            .await;
        r.as_ref().map_err(|e| anyhow::anyhow!("{e}"))
    }

    /// The `MustAttemptImagePull` call of `EnsureImageExists`
    /// (`image_manager.go:251-262`). The manager's credential callback is
    /// synchronous, so the (async, memoised) lookup is driven from it with
    /// `block_in_place`; on a current-thread runtime, where that is not
    /// possible, the lookup is done up front instead.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the arguments of EnsureImageExists"
    )]
    async fn must_attempt_image_pull(
        &self,
        pm: &dyn crate::image_manager::image_pull_manager_core::ImagePullManager,
        requested_image: &str,
        tagged_image: &str,
        image_ref: &str,
        event_ctx: Option<(&Pod, &str)>,
        sandbox_cfg: Option<&v1::PodSandboxConfig>,
        creds_cell: &PullCredsCell,
    ) -> anyhow::Result<bool> {
        let pod = event_ctx.map(|(p, _)| p);
        let handle = tokio::runtime::Handle::current();
        let multi = handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread;
        if !multi {
            // Result is memoised; an error resurfaces in the callback.
            let _ = self
                .pull_credentials(creds_cell, pod, sandbox_cfg, tagged_image)
                .await;
        }
        let get_pod_credentials = || {
            let creds = if multi {
                tokio::task::block_in_place(|| {
                    handle.block_on(self.pull_credentials(
                        creds_cell,
                        pod,
                        sandbox_cfg,
                        tagged_image,
                    ))
                })
            } else {
                match creds_cell.get() {
                    Some(Ok(c)) => Ok(c),
                    Some(Err(e)) => Err(anyhow::anyhow!("{e}")),
                    None => Err(anyhow::anyhow!("pull credentials were not looked up")),
                }
            }
            .map_err(|e| crate::image_manager::image_pull_manager::Error(e.to_string()))?;
            Ok(crate::image_manager::pod_credentials_from_tracked(creds))
        };
        pm.must_attempt_image_pull(requested_image, image_ref, &get_pod_credentials)
            .map_err(|e| anyhow::anyhow!("{}", e.0))
    }

    /// Port of `getImageVolumes` (`kuberuntime_manager.go:1813-1850`): pull
    /// every `image` volume of the pod once, honoring each volume's
    /// `pullPolicy`, keeping a per-volume result so that a container which
    /// does not mount a failed volume still starts
    /// ([`to_kube_container_image_volumes`] fails late, per container). Empty
    /// when the `ImageVolume` gate is off (`:1815-1817`). Errors only when the
    /// pod runtime handler cannot be resolved (`:1819-1823`).
    pub(crate) async fn get_image_volumes(
        &self,
        pod: &Pod,
        sandbox_cfg: &v1::PodSandboxConfig,
    ) -> anyhow::Result<ImageVolumePulls> {
        use kubernetes_rs_common::feature_gates::{enabled, Feature};
        let mut res = ImageVolumePulls::new();
        if !enabled(Feature::ImageVolume) {
            return Ok(res);
        }
        let handler = self.pod_runtime_handler(Some(pod)).await?;
        let volumes = pod
            .spec
            .as_ref()
            .and_then(|s| s.volumes.as_deref())
            .unwrap_or_default();
        for volume in volumes {
            let Some(image) = volume.image.as_ref() else {
                continue;
            };
            let reference = image.reference.clone().unwrap_or_default();
            match self
                .ensure_image_ref(
                    &reference,
                    image.pull_policy.as_deref(),
                    Some((pod, "")),
                    Some(sandbox_cfg),
                )
                .await
            {
                Ok(image_ref) => {
                    res.insert(
                        volume.name.clone(),
                        Ok(v1::ImageSpec {
                            image: image_ref,
                            user_specified_image: reference,
                            runtime_handler: handler.clone(),
                            annotations: pod.metadata.annotations.clone().unwrap_or_default(),
                        }),
                    );
                }
                Err(e) => {
                    warn!("Failed to ensure image for volume {}: {e:#}", volume.name);
                    res.insert(volume.name.clone(), Err(Arc::new(e)));
                }
            }
        }
        Ok(res)
    }

    /// Runtime handler for the pod's `RunPodSandbox`
    /// (`CreatePodSandbox`, `pkg/kubelet/kuberuntime/kuberuntime_sandbox.go:56-68`):
    /// `runtimeHandler := ""`, then, `if m.runtimeClassManager != nil`,
    /// `LookupRuntimeHandler(pod.Spec.RuntimeClassName)`, where a lookup
    /// failure fails the sandbox. No runtimeClassName resolves to `""`
    /// (`runtimeclass_manager.go:61-65`); there is no node-level default
    /// handler (the former `CONTAINER_RUNTIME_HANDLER` fallback is removed,
    /// #3263; configure the CRI default runtime or use a RuntimeClass).
    pub async fn sandbox_runtime_handler(&self, pod: &Pod) -> anyhow::Result<String> {
        let Some(storage) = self.volumes.as_ref().and_then(|v| v.storage.as_ref()) else {
            return Ok(String::new());
        };
        let class = pod
            .spec
            .as_ref()
            .and_then(|s| s.runtime_class_name.as_deref());
        super::host_policy::lookup_runtime_handler(storage.as_ref(), class)
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to create sandbox for pod \"{}/{}\": {e}",
                    pod.metadata.namespace.as_deref().unwrap_or_default(),
                    pod.metadata.name
                )
            })
    }

    /// `getPodRuntimeHandler` (`kuberuntime_container.go:177-190`): the runtime
    /// handler passed to image RPCs. Empty unless `RuntimeClassInImageCriApi`.
    pub async fn pod_runtime_handler(&self, pod: Option<&Pod>) -> anyhow::Result<String> {
        use kubernetes_rs_common::feature_gates::{enabled, Feature};
        if !enabled(Feature::RuntimeClassInImageCriApi) {
            return Ok(String::new());
        }
        let class = pod
            .and_then(|p| p.spec.as_ref())
            .and_then(|s| s.runtime_class_name.as_deref())
            .filter(|c| !c.is_empty());
        let (Some(class), Some(storage)) = (
            class,
            self.volumes.as_ref().and_then(|v| v.storage.as_ref()),
        ) else {
            return Ok(String::new());
        };
        super::host_policy::lookup_runtime_handler(storage.as_ref(), Some(class))
            .await
            .map_err(|e| {
                anyhow::anyhow!("Failed to lookup runtimeHandler for runtimeClassName {class}: {e}")
            })
    }

    /// Create and start a single container in the pod's existing sandbox. Used
    /// by the kubelet for init-container sequencing, restarts, and ephemeral
    /// containers. `netns_path`/`hosts_file_path`/`pod_ip` are bollard-era
    /// networking hints that containerd-CNI handles itself — ignored here.
    pub fn start_container<'a>(
        &'a self,
        pod: &'a Pod,
        container: &'a Container,
        volume_paths: &'a std::collections::HashMap<String, String>,
        netns_path: Option<&'a str>,
        hosts_file_path: Option<&'a str>,
        pod_ip: Option<&'a str>,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + 'a {
        Box::pin(self.start_container_unboxed(
            pod,
            container,
            volume_paths,
            netns_path,
            hosts_file_path,
            pod_ip,
        ))
    }

    async fn start_container_unboxed(
        &self,
        pod: &Pod,
        container: &Container,
        volume_paths: &std::collections::HashMap<String, String>,
        _netns_path: Option<&str>,
        _hosts_file_path: Option<&str>,
        _pod_ip: Option<&str>,
    ) -> anyhow::Result<()> {
        let (sandbox_id, attempt) = boxed(|| self.latest_sandbox(pod))
            .await?
            .ok_or_else(|| anyhow::anyhow!("no sandbox for pod {}", pod.metadata.name))?;
        let log_dir = self.log_dir_for(pod);
        let mut sandbox_cfg = translate::sandbox_config_with_cgroup_parent(
            pod,
            &log_dir,
            self.pod_cgroup_parent.as_ref(),
        )
        .map_err(|e| anyhow::anyhow!("sandbox cgroup parent for pod {}: {e}", pod.metadata.name))?;
        set_sandbox_attempt(&mut sandbox_cfg, attempt);
        sandbox_cfg.dns_config = Some(boxed(|| self.pod_dns(pod)).await?);
        self.configure_sandbox_hostname(pod, &mut sandbox_cfg)?;
        self.configure_sandbox_resources(pod, &mut sandbox_cfg);
        boxed(|| self.apply_sandbox_user_namespace(pod, &mut sandbox_cfg)).await?;
        let mut cri = self.cri.clone();
        let image_volume_pulls = boxed(|| self.get_image_volumes(pod, &sandbox_cfg)).await?;
        boxed(|| self.prune_init_containers_before_start(pod)).await;
        boxed(|| {
            self.create_and_start_container(
                &mut cri,
                pod,
                container,
                &sandbox_id,
                &sandbox_cfg,
                volume_paths,
                &image_volume_pulls,
            )
        })
        .await?;
        Ok(())
    }

    /// The runtime's half of `ListPodStats`: every container's and sandbox's
    /// stats, listed once. A failed call fails the listing
    /// (`listPodStatsPartiallyFromCRI`, pkg/kubelet/stats/cri_stats_provider.go).
    /// The sandbox stats stand in for the pod memory and process counts
    /// upstream reads from cAdvisor (not ported, #5539), so a failed call fails
    /// the listing as `getCadvisorContainerInfo` does. A runtime without
    /// `ListPodSandboxStats` reports none (`listPodStats`): memory is then the
    /// sum over the containers (`addPodCPUMemoryStats`) and there is no process
    /// count.
    pub async fn list_pod_stats(&self) -> Result<RuntimePodStats> {
        let mut cri = self.cri.clone();
        let containers = cri.list_container_stats(Some(Default::default())).await?;
        let sandboxes = match cri.list_pod_sandbox_stats(None).await {
            Ok(stats) => stats,
            Err(kubernetes_rs_cri::CriError::Rpc { source, .. })
                if source.code() == tonic::Code::Unimplemented =>
            {
                Vec::new()
            }
            Err(err) => return Err(err.into()),
        };
        let sandboxes = sandboxes
            .into_iter()
            .filter_map(|s| {
                let uid = s.attributes?.metadata?.uid;
                let linux = s.linux?;
                let memory = linux.memory.and_then(|m| m.working_set_bytes);
                let processes = linux.process.and_then(|p| p.process_count);
                Some((uid, (memory.map(|v| v.value), processes.map(|v| v.value))))
            })
            .collect();
        Ok(RuntimePodStats {
            containers,
            sandboxes,
        })
    }

    /// The disk and memory usage of each of `pod`'s containers in `stats`.
    pub fn container_disk_usage(
        &self,
        pod: &Pod,
        stats: &RuntimePodStats,
    ) -> Vec<ContainerDiskUsage> {
        let containers = stats.containers.iter().filter(|s| {
            s.attributes.as_ref().is_some_and(|a| {
                a.labels.get(translate::labels::POD_UID) == Some(&pod.metadata.uid)
            })
        });
        self.disk_usage_of(pod, &containers.collect::<Vec<_>>())
    }

    fn disk_usage_of(&self, pod: &Pod, stats: &[&v1::ContainerStats]) -> Vec<ContainerDiskUsage> {
        let log_dir = self.log_dir_for(pod);
        let names = pod.spec.iter().flat_map(|s| {
            let init = s.init_containers.iter().flatten().map(|c| &c.name);
            let app = s.containers.iter().map(|c| &c.name);
            let ephemeral = s.ephemeral_containers.iter().flatten().map(|c| &c.name);
            init.chain(app).chain(ephemeral)
        });
        names
            .map(|name| {
                let reported: Vec<_> = stats
                    .iter()
                    .filter(|s| {
                        s.attributes.as_ref().is_some_and(|a| {
                            a.labels.get(translate::labels::CONTAINER_NAME) == Some(name)
                        })
                    })
                    .collect();
                let layers = || reported.iter().filter_map(|s| s.writable_layer.as_ref());
                let working_sets: Vec<u64> = reported
                    .iter()
                    .filter_map(|s| s.memory.as_ref()?.working_set_bytes.as_ref())
                    .map(|v| v.value)
                    .collect();
                let (log_bytes, log_inodes) = container_log_usage(Path::new(&log_dir), name);
                ContainerDiskUsage {
                    name: name.clone(),
                    rootfs_bytes: layers()
                        .filter_map(|l| l.used_bytes.as_ref())
                        .map(|v| v.value)
                        .sum(),
                    rootfs_inodes: layers()
                        .filter_map(|l| l.inodes_used.as_ref())
                        .map(|v| v.value)
                        .sum(),
                    log_bytes,
                    log_inodes,
                    memory_working_set_bytes: (!working_sets.is_empty())
                        .then(|| working_sets.iter().sum()),
                    reported: !reported.is_empty(),
                }
            })
            .collect()
    }

    /// Bytes the managed hosts file of `pod` takes on disk, 0 when the pod has
    /// none (`getPodEtcHostsStats`, pkg/kubelet/stats/host_stats_provider.go).
    pub fn etc_hosts_disk_usage(&self, pod: &Pod) -> u64 {
        use std::os::unix::fs::MetadataExt;
        self.etc_hosts_path(pod)
            .and_then(|path| std::fs::metadata(path).ok())
            .map_or(0, |m| m.blocks().saturating_mul(512))
    }

    /// `getEtcHostsPath(kl.getPodDir(uid))` (kubelet_pods.go:461, :670):
    /// `<root-dir>/pods/<uid>/etc-hosts`, removed with the pod directory.
    /// `None` without a volume manager, which holds the root directory.
    fn etc_hosts_path(&self, pod: &Pod) -> Option<std::path::PathBuf> {
        let root = &self.volumes.as_ref()?.volumes_base_path;
        Some(crate::pod_dirs::get_pod_dir(root, &self.pod_uid(pod)).join("etc-hosts"))
    }

    /// Per-pod log directory: `<log_root>/<namespace>_<name>_<uid>`.
    fn log_dir_for(&self, pod: &Pod) -> String {
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");
        format!(
            "{}/{}_{}_{}",
            self.log_root,
            ns,
            pod.metadata.name,
            self.pod_uid(pod)
        )
    }

    /// `pruneInitContainersBeforeStart` (kuberuntime_container.go:954-987):
    /// only the newest dead instance of each init container is kept.
    async fn prune_init_containers_before_start(&self, pod: &Pod) {
        let inits = pod.spec.as_ref().and_then(|s| s.init_containers.as_ref());
        for init in inits.into_iter().flatten() {
            let instances = match self.containers_named(&self.pod_uid(pod), &init.name).await {
                Ok(instances) => instances,
                Err(e) => {
                    warn!("failed to list init container {}: {e}", init.name);
                    continue;
                }
            };
            let mut cri = self.cri.clone();
            let dead = instances.iter().filter(|c| {
                c.state == v1::ContainerState::ContainerExited as i32
                    || c.state == v1::ContainerState::ContainerUnknown as i32
            });
            for c in dead.skip(1) {
                if let Err(e) =
                    remove_container_and_logs(&mut cri, &c.id, self.container_logs_dir.as_deref())
                        .await
                {
                    warn!("failed to remove pod init container {}: {e}", init.name);
                }
            }
        }
    }

    /// Host path of a container's termination-message file. Lives next to the
    /// container logs in the per-pod dir; the same path is bind-mounted into the
    /// container at its `terminationMessagePath` on create and read back on exit
    /// (#442). Derivable identically on the create and status paths, so no extra
    /// plumbing is needed.
    fn termination_log_host_path(&self, pod: &Pod, container_name: &str, attempt: u32) -> String {
        format!(
            "{}/{}/{}{}",
            self.log_dir_for(pod),
            container_name,
            attempt,
            crate::container_log_manager::TERMINATION_LOG_SUFFIX
        )
    }

    /// Apply upstream `getTerminationMessage` semantics to a just-mapped
    /// container status: for a terminated container, read its termination-message
    /// file (and, for `FallbackToLogsOnError`, the log tail) and override the
    /// runtime-supplied message. No-op for non-terminated states. #442.
    fn apply_termination_message(
        &self,
        pod: &Pod,
        name: &str,
        cri_status: &v1::ContainerStatus,
        status: &mut ContainerStatus,
    ) {
        let Some(ContainerState {
            terminated:
                Some(ContainerStateTerminated {
                    exit_code,
                    reason,
                    message,
                    ..
                }),
            ..
        }) = status.state.as_mut()
        else {
            return;
        };

        let policy = find_container(pod, name)
            .and_then(|c| c.termination_message_policy.clone())
            .unwrap_or_else(|| "File".to_string());

        let attempt = cri_status.metadata.as_ref().map_or(0, |m| m.attempt);
        let host_path = self.termination_log_host_path(pod, name, attempt);
        let file_read = std::fs::read_to_string(&host_path).ok();

        let log_path = if cri_status.log_path.is_empty() {
            format!(
                "{}/{}",
                self.log_dir_for(pod),
                translate::container_log_path(name, attempt)
            )
        } else {
            cri_status.log_path.clone()
        };
        let exit = *exit_code;
        let reason = reason.clone();
        let resolved = status::resolve_termination_message(
            file_read,
            &policy,
            exit,
            reason.as_deref(),
            || read_log_tail(&log_path),
        );
        if let Some(m) = resolved {
            *message = Some(m);
        }
        if let Some(m) = message.as_mut() {
            status::cap_termination_message(m, pod);
        }
    }

    /// `startSpec.getTargetID` (kuberuntime_container.go:130-140): the newest
    /// instance of an ephemeral container's `targetContainerName`, which must
    /// exist.
    async fn target_container_id(
        &self,
        pod: &Pod,
        container_name: &str,
    ) -> anyhow::Result<Option<String>> {
        let Some(target) = pod
            .spec
            .as_ref()
            .and_then(|s| s.ephemeral_containers.as_ref())
            .and_then(|ecs| ecs.iter().find(|ec| ec.name == container_name))
            .and_then(|ec| ec.target_container_name.as_deref())
            .filter(|t| !t.is_empty())
        else {
            return Ok(None);
        };
        let newest = self.newest_container(&self.pod_uid(pod), target).await?;
        newest
            .map(|c| Some(c.id))
            .ok_or_else(|| anyhow::anyhow!("unable to find target container {target}"))
    }

    /// Create and start one container from its translated config, returning its
    /// id. Pulls the image on behalf of the sandbox first.
    #[allow(clippy::too_many_arguments)]
    async fn create_and_start_container(
        &self,
        cri: &mut CriClient,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        sandbox_id: &str,
        sandbox_cfg: &v1::PodSandboxConfig,
        host_paths: &std::collections::HashMap<String, String>,
        image_volume_pulls: &ImageVolumePulls,
    ) -> anyhow::Result<String> {
        // `toKubeContainerImageVolumes` (`kuberuntime_manager.go:1652`): "We
        // fail late here to populate the ErrImagePull and ImagePullBackOff
        // correctly to the end user." Before the container's own image pull,
        // as `startContainer` follows it.
        for msg in
            image_volume_metrics::image_volume_pull_failure_events(image_volume_pulls, container)
        {
            // `recordContainerEvent(... FailedToCreateContainer, "Error: %v", s.Message())`
            // (`kuberuntime_manager.go:1792-1800`).
            boxed(|| {
                self.emit_event(
                    pod,
                    Some(&container.name),
                    crate::events::FAILED_CONTAINER,
                    kubernetes_rs_common::resources::EventType::Warning,
                    &msg,
                )
            })
            .await;
        }
        // `metrics.StartedContainersTotal` (`kuberuntime_manager.go:1678`):
        // counted before the image volumes are looked at.
        let container_type = crate::started_metrics::container_type(pod, &container.name);
        crate::started_metrics::STARTED_CONTAINERS_TOTAL
            .with_label_values(&[container_type])
            .inc();
        let count_error = |e: &anyhow::Error| {
            crate::started_metrics::STARTED_CONTAINERS_ERRORS_TOTAL
                .with_label_values(&[container_type, start_error_code(e)])
                .inc();
        };
        // An image volume that fails here returns before `startContainer`, so
        // it is not a start error (`:1685-1688`).
        let image_volumes = to_kube_container_image_volumes(image_volume_pulls, container)?;
        let res = boxed(|| {
            self.start_container_with_image_volumes(
                cri,
                pod,
                container,
                sandbox_id,
                sandbox_cfg,
                host_paths,
                &image_volumes,
            )
        })
        .await
        // `StartedContainersErrorsTotal` (`:1696`).
        .inspect_err(count_error);
        // `incrementImageVolumeMetrics(err, msg, ...)` (`:1659`).
        let (is_create_err, msg) = match &res {
            Err(e) => match e.downcast_ref::<CreateContainerFailed>() {
                Some(c) => (true, c.msg.clone()),
                None => (false, String::new()),
            },
            Ok(_) => (false, String::new()),
        };
        image_volume_metrics::increment_image_volume_metrics(
            is_create_err,
            &msg,
            container,
            &image_volumes,
        );
        // `reasonCache.Update` (reason_cache.go, kubelet.go:2161).
        let uid = self.pod_uid(pod);
        match &res {
            Err(e) => self
                .reason_cache
                .add(&uid, &container.name, start_failure_reason(e)),
            Ok(_) => self.reason_cache.remove(&uid, &container.name),
        }
        res
    }

    /// `startContainer` after the image volumes are resolved.
    #[allow(clippy::too_many_arguments)]
    async fn start_container_with_image_volumes(
        &self,
        cri: &mut CriClient,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        sandbox_id: &str,
        sandbox_cfg: &v1::PodSandboxConfig,
        host_paths: &std::collections::HashMap<String, String>,
        image_volumes: &std::collections::HashMap<String, v1::ImageSpec>,
    ) -> anyhow::Result<String> {
        // Honor the image pull policy (also surfaces ErrImageNeverPull).
        boxed(|| {
            self.ensure_image(
                &container.image,
                container.image_pull_policy.as_deref(),
                Some((pod, &container.name)),
                Some(sandbox_cfg),
            )
        })
        .await?;
        let (config_maps, secrets) = boxed(|| self.resolve_env_sources(pod, container))
            .await
            .map_err(|msg| {
                anyhow::anyhow!(
                    "CreateContainerConfigError: container {}: {msg}",
                    container.name
                )
            })?;
        // Fail container creation if a non-optional configMap/secret keyRef is
        // unresolvable, mirroring upstream's CreateContainerConfigError rather
        // than silently launching the container with the var missing.
        translate::validate_env_key_refs(pod, container, &config_maps, &secrets)
            .map_err(|msg| anyhow::anyhow!("env for container {}: {msg}", container.name))?;

        // Downward-API `status.podIP`/`hostIP`(`s`) env is resolved at
        // container-create time, on a local copy of the pod: our sync loop only
        // writes the status after the containers start.
        let mut eff_pod = pod.clone();
        let pod = {
            // `podStatus.IPs` (kubelet.go:2001-2011) is rebuilt from the
            // runtime, never from the API status: a pod with its own network
            // has its sandbox's IPs (kuberuntime_manager.go:1620-1627), a host
            // network pod has none from the runtime.
            let host_network = pod.spec.as_ref().and_then(|s| s.host_network) == Some(true);
            let node_ips: Vec<_> = self
                .node_ips
                .iter()
                .filter_map(|ip| crate::node_ip::parse_ip_sloppy(ip))
                .collect();
            let runtime_ips = if host_network {
                Vec::new()
            } else {
                let sandbox_ips = boxed(|| self.get_pod_ips(pod)).await?;
                crate::node_ip::sort_pod_ips(&node_ips, &sandbox_ips)
            };
            let st = eff_pod.status.get_or_insert_with(Default::default);
            set_pod_ips(st, runtime_ips);
            // The host block of `generateAPIPodStatus` (kubelet_pods.go:2018-2052):
            // `getHostIPsAnyWay`'s IPs, which a host network pod also takes as
            // its pod IPs. When they are unknown nothing is applied.
            let host_ips: Vec<_> = self
                .host_ips
                .lock()
                .unwrap()
                .iter()
                .filter_map(|ip| crate::node_ip::parse_ip_sloppy(ip))
                .collect();
            // The mismatch event is recorded by the status path.
            let _ = crate::node_ip::apply_host_ips(host_network, st, &host_ips);
            // `podFieldSelectorRuntimeValue` sorts them again (:1005-1006).
            let pod_ips: Vec<String> = st.pod_i_ps.iter().flatten().map(|p| p.ip.clone()).collect();
            set_pod_ips(st, crate::node_ip::sort_pod_ips(&node_ips, &pod_ips));
            &eff_pod
        };

        let allocatable_snapshot = self
            .node_allocatable
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let node_allocatable = if allocatable_snapshot.is_empty() {
            None
        } else {
            Some(&allocatable_snapshot)
        };
        let target_id = boxed(|| self.target_container_id(pod, &container.name)).await?;
        // Container config is fallible for the same reason upstream's
        // `generateContainerConfig`/`makeMounts` are: a `subPathExpr` that
        // cannot be expanded, or that resolves to an absolute path or one
        // containing `..`, must stop container creation
        // (`pkg/kubelet/kubelet_pods.go:308-325`). The `CreateContainerConfigError:`
        // prefix is what `lifecycle::container_reason_from_error_message` turns
        // into the container's `waiting.reason` — the field the upstream
        // conformance specs assert on.
        let mount_attrs = match self.volumes.as_ref() {
            Some(vm) => {
                // #2801: rebuild any missing record (restart / no
                // create_pod_volumes in this process) first.
                boxed(|| vm.reconstruct_mount_attributes(pod)).await;
                vm.mount_attributes(pod, container)
            }
            None => std::collections::HashMap::new(),
        };
        // `runtimeClassSupportsRecursiveReadOnlyMounts` (`kubelet_pods.go:2800`)
        // from the CRI Status `runtime_handlers`; an RPC failure is "no
        // support", as for a runtime that cannot list handlers.
        let wants_rro = container
            .volume_mounts
            .iter()
            .flatten()
            .any(|m| m.recursive_read_only.is_some());
        let supports_rro = if !wants_rro {
            false
        } else {
            // `kl.runtimeClassManager.LookupRuntimeHandler(pod.Spec.RuntimeClassName)`
            // (`kubelet_pods.go:2804`); no manager (no storage) or a failed
            // lookup is "no support" (`:2802`, `:2806`).
            let handler = match self.volumes.as_ref().and_then(|v| v.storage.as_ref()) {
                Some(storage) => super::host_policy::lookup_runtime_handler(
                    storage.as_ref(),
                    pod.spec
                        .as_ref()
                        .and_then(|s| s.runtime_class_name.as_deref()),
                )
                .await
                .ok(),
                None => None,
            };
            match (handler, boxed(|| self.runtime_status()).await) {
                (Some(h), Ok(st)) => {
                    translate::runtime_handler_supports_rro(&h, &st.runtime_handlers)
                }
                _ => false,
            }
        };
        let service_env = boxed(|| self.service_env(pod)).await.map_err(|msg| {
            anyhow::anyhow!(
                "CreateContainerConfigError: container {}: {msg}",
                container.name
            )
        })?;
        let translate_config = || {
            translate::container_config_with_mounts(
                pod,
                container,
                &container.image,
                host_paths,
                &config_maps,
                &secrets,
                node_allocatable,
                &mount_attrs,
                supports_rro,
                image_volumes,
                self.swap_environment.as_ref(),
                &service_env,
            )
        };
        // A `fileKeyRef` opens a file the pod's containers wrote, which may
        // block (a FIFO). Upstream blocks that pod's goroutine only, so keep
        // the other tasks off this worker.
        let reads_env_files = container.env.iter().flatten().any(|e| {
            e.value_from
                .as_ref()
                .is_some_and(|v| v.file_key_ref.is_some())
        });
        let multi_thread = tokio::runtime::Handle::current().runtime_flavor()
            == tokio::runtime::RuntimeFlavor::MultiThread;
        let cfg = if reads_env_files && multi_thread {
            tokio::task::block_in_place(translate_config)
        } else {
            translate_config()
        };
        let mut cfg = cfg.map_err(|msg| {
            anyhow::anyhow!(
                "CreateContainerConfigError: container {}: {msg}",
                container.name
            )
        })?;
        // `GenerateRunContainerOptions` (kuberuntime_container.go:345-348): an
        // error is `ErrCreateContainerConfig`.
        if let Some(resources) = self.container_resources.get() {
            let options = boxed(|| resources.get_resources(pod, container))
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "CreateContainerConfigError: container {}: {e}",
                        container.name
                    )
                })?;
            if let Some(options) = options {
                super::container_resources::apply_run_container_options(
                    &mut cfg, container, options,
                );
            }
        }
        // `determineEffectiveSecurityContext` sets the container's
        // `NamespaceOptions` from `NamespacesForPod` (security_context.go:60-64).
        translate::set_container_namespaces(&mut cfg, pod, target_id.as_deref());
        // It carries the same user namespace as the sandbox; the runtime rejects
        // a container whose userns config differs (#5552). An error is
        // `ErrCreateContainerConfig`, like the rest of the config build.
        let userns = boxed(|| self.sandbox_user_namespace(pod))
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "CreateContainerConfigError: container {}: {e}",
                    container.name
                )
            })?;
        translate::set_container_user_namespace(&mut cfg, userns);
        if self.seccomp_default {
            translate::apply_seccomp_default(&mut cfg);
        }
        // `getImageUser` + `verifyRunAsNonRoot` (`generateContainerConfig`,
        // kuberuntime_container.go:350-358), then the image-user fallback for
        // `RunAsUser`/`RunAsUsername` (`security_context.go:51-57`). Errors here
        // are `ErrCreateContainerConfig`, like the rest of the config build.
        let image = boxed(|| cri.image_status(&container.image, false))
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "CreateContainerConfigError: container {}: {e}",
                    container.name
                )
            })?;
        let (image_uid, image_username) = translate::image_user(image.as_ref());
        translate::verify_run_as_non_root(pod, container, image_uid, &image_username).map_err(
            |msg| {
                anyhow::anyhow!(
                    "CreateContainerConfigError: container {}: {msg}",
                    container.name
                )
            },
        )?;
        if let Some(sc) = cfg.linux.as_mut().and_then(|l| l.security_context.as_mut()) {
            translate::apply_image_user(sc, image_uid, &image_username);
        }
        // Append volume-derived supplemental groups (PV `pv.beta.kubernetes.io/
        // gid` annotations) to the container SC, after fsGroup + the pod's
        // supplementalGroups — upstream `determineEffectiveSecurityContext`
        // appends `GetExtraSupplementalGroupsForPod` last. Without this a
        // non-root pod cannot read a volume whose files are owned by that GID.
        let extra_groups = boxed(|| self.pod_extra_supplemental_groups(pod)).await;
        if !extra_groups.is_empty() {
            if let Some(sc) = cfg.linux.as_mut().and_then(|l| l.security_context.as_mut()) {
                sc.supplemental_groups.extend(extra_groups);
            }
        }

        // Set `attempt` (= restartCount) in the container metadata, matching
        // upstream `startContainer` (pkg/kubelet/kuberuntime/
        // kuberuntime_container.go:223-243):
        // ```go
        // restartCount := 0
        // containerStatus := podStatus.FindContainerStatusByName(container.Name)
        // if containerStatus != nil {
        //     restartCount = containerStatus.RestartCount + 1
        // }
        // ```
        // Without this, `translate::container_config` always stamps `attempt=0`,
        // so `map_container_status` always reports `restartCount=0` after a
        // restart — the monotonic-restart-count NodeConformance failure.
        //
        // We derive the next attempt from the persisted API pod status (the
        // durable equivalent of upstream's `podStatus.FindContainerStatusByName`)
        // — see `next_restart_attempt`. A CRI query cannot serve here: the
        // exited container (and, on a probe restart, the whole sandbox) is torn
        // down before this runs, so `metadata.attempt` would reset to 0.
        // `startContainer` (kuberuntime_container.go:224-245): the newest
        // instance's count plus one, or what the log directory says when the
        // runtime has none. The persisted status is kept as a floor: a sandbox
        // teardown takes the instances with it.
        let container_log_dir = format!("{}/{}", self.log_dir_for(pod), container.name);
        let uid = self.pod_uid(pod);
        let attempt = match boxed(|| self.newest_container(&uid, &container.name)).await? {
            Some(newest) => newest.metadata.map_or(0, |m| m.attempt) + 1,
            None => calc_restart_count_by_log_dir(Path::new(&container_log_dir)),
        }
        .max(next_restart_attempt(pod, &container.name));
        if let Some(meta) = cfg.metadata.as_mut() {
            meta.attempt = attempt;
        }
        cfg.log_path = translate::container_log_path(&container.name, attempt);
        std::fs::create_dir_all(&container_log_dir)
            .map_err(|e| anyhow::anyhow!("create container log directory: {e}"))?;

        // Bind-mount a per-container host file at the container's
        // terminationMessagePath so it can write a termination message that the
        // kubelet reads back on exit (#442). Best-effort: if the host file can't
        // be created we omit the mount, leaving behaviour unchanged. The file
        // must exist before create so the runtime bind-mounts a file (not a new
        // dir) — matching upstream makeMounts, which Creates+Chmods it first.
        let term_host = self.termination_log_host_path(pod, &container.name, attempt);
        if let Some(parent) = Path::new(&term_host).parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match crate::runtime::setup_termination_message_file(&term_host) {
            Ok(()) => {
                let container_path = container
                    .termination_message_path
                    .clone()
                    .unwrap_or_else(|| "/dev/termination-log".to_string());
                cfg.mounts.push(v1::Mount {
                    container_path,
                    host_path: term_host,
                    readonly: false,
                    // `selinuxRelabel := selinux.GetEnabled()`
                    // (kuberuntime_container.go:525-529).
                    selinux_relabel: crate::go_selinux::get_enabled(),
                    ..Default::default()
                });
            }
            Err(e) => warn!(
                "container {}: termination-log setup failed, message unavailable: {e}",
                container.name
            ),
        }
        // Managed /etc/hosts (#1024): the CRI/containerd path otherwise gets
        // containerd's default hosts file, which omits `spec.hostAliases`.
        // Generate the kubelet-managed file and bind-mount it at /etc/hosts so
        // hostAliases (and the pod's own FQDN entry) are present — matching
        // upstream `makeMounts`. hostNetwork pods start from the node's
        // /etc/hosts and then get the aliases appended.
        // If the container mounts its own /etc/hosts (a volumeMount at that
        // path), the user's mount wins — upstream `makeMounts` skips the managed
        // hosts file in that case (the KubeletManagedEtcHosts spec asserts such
        // a container's /etc/hosts is NOT kubelet-managed).
        let container_mounts_etc_hosts = container
            .volume_mounts
            .iter()
            .flatten()
            .any(|m| Path::new(&m.mount_path) == Path::new("/etc/hosts"));
        if let Some(hosts_path) = self
            .etc_hosts_path(pod)
            .filter(|_| !container_mounts_etc_hosts)
        {
            // A failure is `ErrCreateContainerConfig`: `makeMounts` returns it
            // to `startContainer`.
            // The sandbox's IPs, not the API status's, which lags behind a new
            // sandbox (`kuberuntime_manager.go:1520-1627`), after `sortPodIPs`
            // as in `podStatus.IPs` (kubelet.go:2005-2008).
            let node_ips: Vec<_> = self
                .node_ips
                .iter()
                .filter_map(|ip| crate::node_ip::parse_ip_sloppy(ip))
                .collect();
            let pod_ips = boxed(|| self.get_pod_ips(pod)).await?;
            let pod_ips = crate::node_ip::sort_pod_ips(&node_ips, &pod_ips);
            let mount = crate::managed_hosts::ensure_hosts_file(
                &hosts_path,
                Path::new("/etc/hosts"),
                pod,
                &pod_ips,
                &self.cluster_domain,
            )
            .map_err(|e| {
                anyhow::anyhow!(
                    "CreateContainerConfigError: container {}: {e}",
                    container.name
                )
            })?;
            if mount {
                cfg.mounts.push(v1::Mount {
                    container_path: "/etc/hosts".to_string(),
                    host_path: hosts_path.to_string_lossy().into_owned(),
                    readonly: false,
                    // kubelet_pods.go:469 sets SELinuxRelabel: true; makeMounts
                    // ANDs it with selinux.GetEnabled() (:484).
                    selinux_relabel: crate::go_selinux::relabel_if_enabled(
                        true,
                        crate::go_selinux::get_enabled(),
                    ),
                    ..Default::default()
                });
            }
        }

        if let Some(resources) = cfg.linux.as_mut().and_then(|l| l.resources.as_mut()) {
            translate::apply_container_cpu_cfs(resources, pod, container, self.cpu_cfs);
            self.configure_cgroup_unified(resources, container);
        }

        // Create each subPath directory before the runtime bind-mounts it.
        //
        // Upstream does this in `makeMounts` (`pkg/kubelet/kubelet_pods.go:338-358`):
        // "Create the sub path now because if it's auto-created later when
        // referenced, it may have an incorrect ownership and mode." Without it a
        // subPath into an emptyDir — whose subdirectory does not exist yet — is a
        // hard mount failure rather than a working mount.
        //
        // Upstream creates it with the *volume root's* mode and via
        // `SafeMakeDir`, which refuses to escape the volume. We reproduce the
        // mode and a containment check; the full `PrepareSafeSubpath` bind-mount
        // dance (which also defends against symlink races) is not ported here.
        create_sub_path_dirs(&container.name, host_paths, &cfg);
        translate::set_mount_id_mappings(&mut cfg);

        let container_log = Path::new(&sandbox_cfg.log_directory).join(&cfg.log_path);
        let container_id = boxed(|| cri.create_container(sandbox_id, cfg, sandbox_cfg.clone()))
            .await
            .map_err(|e| {
                // `ErrCreateContainer` with `s.Message()` (`:277-282`); the
                // error text itself is unchanged.
                let msg = rpc_message(&e);
                anyhow::Error::new(CreateContainerFailed { msg, source: e })
            })?;
        // Emit Created event after the container is created — mirrors upstream
        // `startContainer` in `pkg/kubelet/kuberuntime/kuberuntime_container.go:290`:
        //   m.recordContainerEvent(…, events.CreatedContainer, "Container created")
        // This event is a Normal-type lifecycle marker visible in `kubectl describe pod`.
        let created_message = format!("Created container {}", container.name);
        boxed(|| {
            self.emit_event(
                pod,
                Some(&container.name),
                crate::events::CREATED_CONTAINER,
                kubernetes_rs_common::resources::EventType::Normal,
                &created_message,
            )
        })
        .await;
        boxed(|| cri.start_container(&container_id))
            .await
            .map_err(RunContainerFailed)?;
        // Emit Started event after the container successfully starts — mirrors upstream
        // `startContainer` in `pkg/kubelet/kuberuntime/kuberuntime_container.go:298`:
        //   m.recordContainerEvent(…, events.StartedContainer, "Container started")
        // Conformance tests (e.g. sysctl.go WaitForErrorEventOrSuccess) watch for
        // this event to detect successful pod start; without it they time out.
        let started_message = format!("Started container {}", container.name);
        boxed(|| {
            self.emit_event(
                pod,
                Some(&container.name),
                crate::events::STARTED_CONTAINER,
                kubernetes_rs_common::resources::EventType::Normal,
                &started_message,
            )
        })
        .await;
        self.create_legacy_log_symlink(&container_id, &container.name, sandbox_cfg, &container_log);

        // postStart lifecycle hook: runs immediately after the container starts
        // (upstream kuberuntime `startContainer`, Step 4). A *successful* hook
        // just returns; a *failed* hook kills the container and fails the start
        // (see `fail_post_start_hook`), matching upstream
        // `kuberuntime_container.go:319-335`.
        if let Some(ps) = container
            .lifecycle
            .as_ref()
            .and_then(|lc| lc.post_start.as_ref())
        {
            if let Err(e) =
                boxed(|| self.run_lifecycle_handler(pod, container, &container_id, ps)).await
            {
                return Err(
                    boxed(|| self.fail_post_start_hook(pod, container, &container_id, e)).await,
                );
            }
        }
        Ok(container_id)
    }

    /// Handle a failed postStart lifecycle hook, mirroring upstream
    /// `startContainer` (`pkg/kubelet/kuberuntime/kuberuntime_container.go:319-335`):
    ///
    /// 1. record a `FailedPostStartHook` **Warning** event with a *generic*
    ///    message (`"PostStartHook failed"`) — upstream deliberately keeps the
    ///    handler error out of the event so a hook can't leak Secret data into
    ///    the event stream;
    /// 2. `killContainer` (best-effort), preStop hook included, so it does not
    ///    keep running after its postStart contract was violated;
    /// 3. return `PostStartHookError` so `create_and_start_container` fails and
    ///    the pod worker restarts the container per its restart policy
    ///    (upstream returns `ErrPostStartHook`).
    pub async fn fail_post_start_hook(
        &self,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        container_id: &str,
        err: anyhow::Error,
    ) -> anyhow::Error {
        warn!("container {}: postStart hook failed: {err}", container.name);
        self.queue_container_event(
            pod,
            &container.name,
            crate::events::FAILED_POST_START_HOOK,
            kubernetes_rs_common::resources::EventType::Warning,
            "PostStartHook failed",
        );
        // gracePeriodOverride is nil upstream.
        let grace = set_termination_grace_period(pod, None);
        let running = v1::Container {
            id: container_id.to_string(),
            state: v1::ContainerState::ContainerRunning as i32,
            metadata: Some(v1::ContainerMetadata {
                name: container.name.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let kill = boxed(|| self.kill_container(pod, &running, "FailedPostStartHook", grace, None));
        if let Err(kill_err) = kill.await {
            warn!(
                "container {}: failed to kill after postStart failure: {kill_err}",
                container.name
            );
        }
        anyhow::anyhow!(
            "PostStartHookError: container {} postStart hook failed: {err}",
            container.name
        )
    }

    /// Fetch the ConfigMap/Secret objects a container's env references —
    /// `configMapKeyRef`/`secretKeyRef` (`valueFrom`) and `configMapRef`/
    /// `secretRef` (`envFrom`) — keyed by name, so [`translate`] can resolve
    /// them without storage access. Mirrors the upstream kubelet's configMap/
    /// secret managers feeding `makeEnvironmentVariables`. A source that does
    /// not exist is absent from the maps (`validate_env_key_refs` decides
    /// whether it was optional); any other error fails the container, optional
    /// or not. Storage-less smoke runs return empty maps.
    async fn resolve_env_sources(
        &self,
        pod: &Pod,
        container: &Container,
    ) -> std::result::Result<
        (
            std::collections::HashMap<String, ConfigMap>,
            std::collections::HashMap<String, Secret>,
        ),
        kubernetes_rs_common::Error,
    > {
        let mut config_maps = std::collections::HashMap::new();
        let mut secrets = std::collections::HashMap::new();
        let Some(storage) = self.volumes.as_ref().and_then(|v| v.storage.as_ref()) else {
            return Ok((config_maps, secrets));
        };
        let ns = pod.metadata.namespace.as_deref().unwrap_or("default");

        // Collect the ConfigMap/Secret names referenced by both `valueFrom`
        // keyrefs and `envFrom` bulk sources, then fetch each once.
        let mut cm_names: Vec<&str> = Vec::new();
        let mut secret_names: Vec<&str> = Vec::new();
        for e in container.env.iter().flatten() {
            if let Some(src) = e.value_from.as_ref() {
                if let Some(cmr) = src.config_map_key_ref.as_ref() {
                    cm_names.push(&cmr.name);
                }
                if let Some(skr) = src.secret_key_ref.as_ref() {
                    secret_names.push(&skr.name);
                }
            }
        }
        for ef in container.env_from.iter().flatten() {
            if let Some(cmr) = ef.config_map_ref.as_ref() {
                cm_names.push(&cmr.name);
            }
            if let Some(skr) = ef.secret_ref.as_ref() {
                secret_names.push(&skr.name);
            }
        }

        for name in cm_names {
            if !config_maps.contains_key(name) {
                let key = kubernetes_rs_storage::build_key("configmaps", Some(ns), name);
                match storage.get::<ConfigMap>(&key).await {
                    Ok(cm) => {
                        config_maps.insert(name.to_string(), cm);
                    }
                    Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        for name in secret_names {
            if !secrets.contains_key(name) {
                let key = kubernetes_rs_storage::build_key("secrets", Some(ns), name);
                match storage.get::<Secret>(&key).await {
                    Ok(s) => {
                        secrets.insert(name.to_string(), s);
                    }
                    Err(kubernetes_rs_common::Error::NotFound(_)) => {}
                    Err(e) => return Err(e),
                }
            }
        }

        Ok((config_maps, secrets))
    }

    /// `serviceHasSynced`: true without an API, as upstream's.
    pub fn services_have_synced(&self) -> bool {
        self.services.as_ref().is_none_or(|s| s.has_synced())
    }

    /// The service variables of `makeEnvironmentVariables`, behind its gate: a
    /// pod that is not static waits for the Services to have been read once,
    /// with service links or without.
    async fn service_env(&self, pod: &Pod) -> std::result::Result<Vec<(String, String)>, String> {
        if !crate::lifecycle_predicate::is_static_pod(pod) && !self.services_have_synced() {
            return Err(
                "services have not yet been read at least once, cannot construct envvars"
                    .to_string(),
            );
        }
        let enabled = pod
            .spec
            .as_ref()
            .and_then(|s| s.enable_service_links)
            .unwrap_or(true);
        Ok(self.service_env_var_map(pod.metadata.namespace.as_deref(), enabled))
    }

    /// `getServiceEnvVarMap` (`kubelet_pods.go:690-742`): the variables of the
    /// master Service, `default/kubernetes`, and with `enable_service_links`
    /// those of the Services in the pod's namespace, one of which replaces the
    /// master Service of the same name. Only Services with a cluster IP count.
    fn service_env_var_map(
        &self,
        namespace: Option<&str>,
        enable_service_links: bool,
    ) -> Vec<(String, String)> {
        let ns = namespace.unwrap_or("default");
        let overridden = !self.service_host.is_empty();
        let list = |ns: &str| {
            let mut services = self.services.as_ref().map_or_else(Vec::new, |s| s.list(ns));
            services.retain(|s| {
                let ip = s.spec.cluster_ip.as_deref().unwrap_or_default();
                !ip.is_empty() && ip != "None"
            });
            services
        };
        let is_master = |ns: &str, name: &str| ns == "default" && name == "kubernetes";
        let mut services = std::collections::BTreeMap::new();
        if !overridden {
            for service in list("default") {
                if is_master("default", &service.metadata.name) {
                    services.insert(service.metadata.name.clone(), service);
                }
            }
        }
        if enable_service_links {
            for service in list(ns) {
                if !is_master(ns, &service.metadata.name) {
                    services.insert(service.metadata.name.clone(), service);
                }
            }
        }
        let replaced = services.contains_key("kubernetes");
        let mut env = translate::service_link_env_vars(&services.into_values().collect::<Vec<_>>());
        if overridden && !replaced {
            env.extend(service_env_vars(&self.service_host, &self.service_port));
        }
        env
    }

    /// Poll a container until it exits, returning its exit code. Errors with
    /// `InitContainerTimeout` if it does not finish within ~30s.
    async fn wait_for_exit(
        &self,
        cri: &mut CriClient,
        container_id: &str,
        name: &str,
    ) -> Result<i32> {
        let exited = v1::ContainerState::ContainerExited as i32;
        for _ in 0..300 {
            let status = cri.container_status(container_id, false).await?;
            if let Some(s) = status.status {
                if s.state == exited {
                    return Ok(s.exit_code);
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        Err(CriRuntimeError::InitContainerTimeout {
            name: name.to_string(),
        })
    }

    /// Bring a pod up: run the sandbox, run init containers to completion in
    /// order (failing the start on a non-zero exit), then create and start the
    /// app containers.
    ///
    /// Probes and volume provisioning are handled by the kubelet around this
    /// call.
    pub fn start_pod<'a>(
        &'a self,
        pod: &'a Pod,
    ) -> impl std::future::Future<Output = anyhow::Result<()>> + 'a {
        Box::pin(async move {
            // `metrics.StartedUserNamespacedPodsErrorsTotal`, deferred over
            // the rest of `SyncPod` (kuberuntime_manager.go:1539-1551).
            let mut userns = false;
            let result = self.start_pod_unboxed(pod, &mut userns).await;
            if userns && result.is_err() {
                crate::started_metrics::STARTED_USER_NAMESPACED_PODS_ERRORS_TOTAL.inc();
            }
            result
        })
    }

    /// `createPodSandbox` (kuberuntime_sandbox.go:39-87): the sandbox config,
    /// the pod log directory, the runtime handler and `RunPodSandbox`. `ready`
    /// is a sandbox to keep instead of running one; its config is still needed
    /// to create containers in it. `attempt` numbers the sandbox.
    async fn create_pod_sandbox(
        &self,
        pod: &Pod,
        ready: Option<String>,
        attempt: u32,
    ) -> anyhow::Result<(v1::PodSandboxConfig, String)> {
        let log_dir = self.log_dir_for(pod);
        std::fs::create_dir_all(&log_dir)?;

        let mut sandbox_cfg = translate::sandbox_config_with_cgroup_parent(
            pod,
            &log_dir,
            self.pod_cgroup_parent.as_ref(),
        )
        .map_err(|e| anyhow::anyhow!("sandbox cgroup parent for pod {}: {e}", pod.metadata.name))?;
        set_sandbox_attempt(&mut sandbox_cfg, attempt);
        sandbox_cfg.dns_config = Some(self.pod_dns(pod).await?);
        self.configure_sandbox_hostname(pod, &mut sandbox_cfg)?;
        self.configure_sandbox_resources(pod, &mut sandbox_cfg);
        self.apply_sandbox_user_namespace(pod, &mut sandbox_cfg)
            .await?;
        // Append volume-derived supplemental groups to the sandbox SC too
        // (upstream `generatePodSandboxLinuxConfig` also applies them), so the
        // pod's namespace/group set is consistent across sandbox and containers.
        let extra_groups = self.pod_extra_supplemental_groups(pod).await;
        if !extra_groups.is_empty() {
            if let Some(sc) = sandbox_cfg
                .linux
                .as_mut()
                .and_then(|l| l.security_context.as_mut())
            {
                sc.supplemental_groups.extend(extra_groups);
            }
        }
        if let Some(existing) = ready {
            return Ok((sandbox_cfg, existing));
        }
        let handler = self.sandbox_runtime_handler(pod).await?;
        let mut cri = self.cri.clone();
        let id = match Box::pin(cri.run_pod_sandbox(sandbox_cfg.clone(), &handler)).await {
            Ok(id) => id,
            Err(e) => {
                // A cancelled prior RunPodSandbox (e.g. a pod-start
                // timeout mid image-pull, #1050) can leave an orphaned
                // NOT_READY sandbox that keeps the name reserved, which
                // the label-filtered stop_and_remove_pod above can miss
                // (the reservation predates a fully-listable sandbox).
                // containerd names the holder in the error — remove it
                // by id and retry once so the pod can't wedge forever
                // even if a pull outlasts the timeout (#1600).
                if let Some(orphan) = reserved_sandbox_id(&e) {
                    warn!(
                        "RunPodSandbox for {} hit reserved name held by {}; removing orphan and retrying",
                        pod.metadata.name, orphan
                    );
                    let _ = cri.stop_pod_sandbox(&orphan).await;
                    let _ = cri.remove_pod_sandbox(&orphan).await;
                    Box::pin(cri.run_pod_sandbox(sandbox_cfg.clone(), &handler)).await?
                } else {
                    return Err(e.into());
                }
            }
        };
        Ok((sandbox_cfg, id))
    }

    /// The status of the sandbox just run has to be readable before anything
    /// starts in it (`SyncPod`, kuberuntime_manager.go:1604-1619).
    async fn check_new_sandbox_status(&self, pod: &Pod, sandbox_id: &str) -> anyhow::Result<()> {
        let mut cri = self.cri.clone();
        let response = match cri.pod_sandbox_status(sandbox_id, false).await {
            Ok(response) => response,
            Err(e) => {
                let message = format!("Unable to get pod sandbox status: {e}");
                self.emit_warning(pod, "FailedPodSandBoxStatus", &message)
                    .await;
                return Err(e.into());
            }
        };
        if response.status.is_none() {
            anyhow::bail!("pod sandbox status is nil");
        }
        Ok(())
    }

    /// `userns` is set once a user namespaced pod is counted as started.
    async fn start_pod_unboxed(&self, pod: &Pod, userns: &mut bool) -> anyhow::Result<()> {
        let Some(spec) = pod.spec.as_ref() else {
            return Ok(());
        };

        // Provision host-side volumes once for the pod (emptyDir/hostPath/
        // configMap/secret/projected/downwardAPI), yielding the volume-name →
        // host-path map the container translation mounts.
        let host_paths = match boxed(|| self.create_pod_volumes(pod)).await {
            Ok(host_paths) => host_paths,
            Err(e) => {
                // `WaitForAttachAndMount` in `SyncPod` (kubelet.go:2124-2135).
                let message = format!("Unable to attach or mount volumes: {e}");
                boxed(|| self.emit_warning(pod, "FailedMount", &message)).await;
                return Err(e.into());
            }
        };

        // `computePodActions` (kuberuntime_manager.go): `PodSandboxChanged`
        // over every sandbox of the pod decides whether the latest is kept
        // (start_pod is retried by the reconcile loop) and numbers a new one.
        let statuses = boxed(|| self.sandbox_statuses(pod)).await?;
        let (creating, attempt, latest_id) = pod_sandbox_changed(pod, &statuses);
        let ready = (!creating).then(|| latest_id.clone());
        // App containers this sync leaves alone: under `OnFailure` the ones
        // that succeeded in the sandbox being replaced.
        let mut succeeded = std::collections::HashSet::new();
        if creating && !statuses.is_empty() {
            succeeded = boxed(|| self.succeeded_run_once_containers(pod)).await?;
            // A `Never` pod with containers, or an initialized one with
            // nothing left to start, is killed and gets no new sandbox.
            let never = spec.restart_policy.as_deref() == Some("Never");
            let finished = (never && boxed(|| self.has_any_container(pod)).await?)
                || (!succeeded.is_empty()
                    && spec.containers.iter().all(|c| succeeded.contains(&c.name)));
            // `podContainerChanges.SandboxID != ""`
            // (kuberuntime_manager.go).
            if !finished && !latest_id.is_empty() {
                boxed(|| {
                    self.emit_event(
                        pod,
                        None,
                        "SandboxChanged",
                        kubernetes_rs_common::resources::EventType::Normal,
                        "Pod sandbox changed, it will be killed and re-created.",
                    )
                })
                .await;
            }
            // `killPodWithSyncResult`, with the pod's grace period; a failed
            // kill ends the sync.
            let grace = self.grace_periods.effective(pod, None);
            let filter = sandbox_filter_by_uid(&self.pod_uid(pod), None);
            let sandboxes = self.cri.clone().list_pod_sandbox(Some(filter)).await?;
            boxed(|| self.kill_containers_and_sandboxes(pod, &sandboxes, grace)).await?;
            if finished {
                return Ok(());
            }
            // The stopped sandboxes and the app containers are left to GC.
            boxed(|| self.purge_init_containers(pod)).await;
        }
        // `metrics.StartedPodsTotal` (`kuberuntime_manager.go:1532`).
        if creating {
            crate::started_metrics::STARTED_PODS_TOTAL.inc();
            // `:1533-1535`.
            *userns = spec.host_users == Some(false)
                && kubernetes_rs_common::feature_gates::enabled(
                    kubernetes_rs_common::feature_gates::Feature::UserNamespacesSupport,
                );
            if *userns {
                crate::started_metrics::STARTED_USER_NAMESPACED_PODS_TOTAL.inc();
            }
        }
        let (sandbox_cfg, sandbox_id) =
            match boxed(|| self.create_pod_sandbox(pod, ready, attempt)).await {
                Ok(created) => created,
                Err(e) => {
                    // Any failure of `createPodSandbox`, from the sandbox config to
                    // the RPC (kuberuntime_manager.go:1578-1600).
                    // A terminating pod's is left out of the user namespace
                    // errors too: upstream returns with no sync result failed.
                    *userns &= !self
                        .grace_periods
                        .is_termination_requested(&pod.metadata.uid);
                    // The pod may have been deleted while its sandbox was being
                    // created, which is not an error: no count and no event
                    // (`podStateProvider.IsPodTerminationRequested`, `:1585-1590`).
                    if creating
                        && !self
                            .grace_periods
                            .is_termination_requested(&pod.metadata.uid)
                    {
                        crate::started_metrics::STARTED_PODS_ERRORS_TOTAL.inc();
                        let message = format!("Failed to create pod sandbox: {e}");
                        boxed(|| self.emit_warning(pod, "FailedCreatePodSandBox", &message)).await;
                    }
                    return Err(e);
                }
            };
        if creating {
            boxed(|| self.check_new_sandbox_status(pod, &sandbox_id)).await?;
        }

        let mut cri = self.cri.clone();

        // `getImageVolumes` (`kuberuntime_manager.go:1622`): once per sync,
        // after the sandbox exists and before any container starts.
        let image_volume_pulls = boxed(|| self.get_image_volumes(pod, &sandbox_cfg)).await?;

        // Plain init containers run sequentially to completion before app
        // containers. Restartable init containers (sidecars) start here too,
        // but they do not gate app startup and are not waited to completion.
        // `SyncPod` prunes before it starts anything
        // (kuberuntime_manager.go:1505-1508).
        boxed(|| self.prune_init_containers_before_start(pod)).await;
        if let Some(init_containers) = spec.init_containers.as_ref() {
            // A new sandbox restarts from the first init container
            // (`computePodActions`, `InitContainersToStart = []int{0}`,
            // kuberuntime_manager.go), whatever records the purge left.
            let (initialized, steps) = if creating {
                let steps = init_containers
                    .iter()
                    .map(|_| InitStep::Start { kill: None })
                    .collect();
                (false, steps)
            } else {
                (
                    boxed(|| self.app_initialized(pod)).await?,
                    boxed(|| self.init_steps(pod, init_containers)).await?,
                )
            };
            for (container, step) in init_containers.iter().zip(steps) {
                let id = match step {
                    // Nothing after a sidecar starts before its startup probe
                    // has succeeded; a later sync comes back here.
                    InitStep::Done
                        if !initialized && self.sidecar_blocks(pod, container).await? =>
                    {
                        return Ok(())
                    }
                    InitStep::Done => continue,
                    InitStep::Failed(exit_code) => {
                        return Err(CriRuntimeError::InitContainerFailed {
                            name: container.name.clone(),
                            exit_code,
                        }
                        .into());
                    }
                    InitStep::Wait(id) => id,
                    InitStep::Start { kill } => {
                        if let Some(id) = kill {
                            boxed(|| {
                                self.kill_unknown_container(
                                    pod,
                                    &container.name,
                                    id,
                                    UNKNOWN_INIT_CONTAINER_MESSAGE,
                                )
                            })
                            .await
                            .map_err(anyhow::Error::msg)?;
                        }
                        boxed(|| {
                            self.create_and_start_container(
                                &mut cri,
                                pod,
                                container,
                                &sandbox_id,
                                &sandbox_cfg,
                                &host_paths,
                                &image_volume_pulls,
                            )
                        })
                        .await?
                    }
                };
                if is_restartable_init_container(container) {
                    if !initialized && !self.is_container_started(pod, container, &id) {
                        return Ok(());
                    }
                    continue;
                }
                let exit_code =
                    boxed(|| self.wait_for_exit(&mut cri, &id, &container.name)).await?;
                if exit_code != 0 {
                    return Err(CriRuntimeError::InitContainerFailed {
                        name: container.name.clone(),
                        exit_code,
                    }
                    .into());
                }
            }
        }

        for container in &spec.containers {
            if succeeded.contains(&container.name) {
                continue;
            }
            if !creating
                && !boxed(|| self.starts_in_kept_sandbox(pod, container, &sandbox_id)).await?
            {
                continue;
            }
            boxed(|| {
                self.create_and_start_container(
                    &mut cri,
                    pod,
                    container,
                    &sandbox_id,
                    &sandbox_cfg,
                    &host_paths,
                    &image_volume_pulls,
                )
            })
            .await?;
        }
        Ok(())
    }

    /// Whether a sync of the kept sandbox starts app `container`. One the
    /// sandbox already holds is skipped, whatever its state: `start_pod` is
    /// retried and restarting it is the reconcile loop's job. One that only an
    /// old sandbox holds is started as `computePodActions` decides
    /// (`ShouldContainerBeRestarted`, kuberuntime_manager.go).
    async fn starts_in_kept_sandbox(
        &self,
        pod: &Pod,
        container: &Container,
        sandbox_id: &str,
    ) -> Result<bool> {
        use crate::lifecycle::RuntimeContainerState as State;
        let uid = self.pod_uid(pod);
        let Some(found) = self.newest_container(&uid, &container.name).await? else {
            return Ok(true);
        };
        if found.pod_sandbox_id == sandbox_id {
            return Ok(false);
        }
        let mut exit_code = 0;
        let state = match v1::ContainerState::try_from(found.state) {
            Ok(v1::ContainerState::ContainerCreated) => State::Created,
            Ok(v1::ContainerState::ContainerRunning) => State::Running,
            Ok(v1::ContainerState::ContainerExited) => {
                let status = self.cri.clone().container_status(&found.id, false).await?;
                exit_code = status.status.map_or(-1, |s| s.exit_code);
                State::Exited
            }
            _ => State::Unknown,
        };
        let status = crate::lifecycle::RuntimeContainerStatus {
            name: container.name.clone(),
            state,
            exit_code,
        };
        Ok(crate::lifecycle::should_container_be_restarted(
            container,
            pod,
            &[status],
        ))
    }

    /// `purgeInitContainers` (kuberuntime_container.go:991-1012): every
    /// instance of every init container goes before a new sandbox runs them
    /// again. A failed removal is logged and skipped.
    async fn purge_init_containers(&self, pod: &Pod) {
        let inits = pod.spec.as_ref().and_then(|s| s.init_containers.as_ref());
        for init in inits.into_iter().flatten() {
            let instances = match self.containers_named(&self.pod_uid(pod), &init.name).await {
                Ok(instances) => instances,
                Err(e) => {
                    warn!("failed to list init container {}: {e}", init.name);
                    continue;
                }
            };
            let mut cri = self.cri.clone();
            for c in instances {
                if let Err(e) =
                    remove_container_and_logs(&mut cri, &c.id, self.container_logs_dir.as_deref())
                        .await
                {
                    warn!("failed to remove pod init container {}: {e}", init.name);
                }
            }
        }
    }

    /// `computeInitContainerActions` (kuberuntime_container.go:1043) for
    /// `start_pod`, which may find instances from an earlier try on a kept
    /// sandbox. One step per init container, in spec order.
    async fn init_steps(&self, pod: &Pod, inits: &[Container]) -> Result<Vec<InitStep>> {
        let uid = self.pod_uid(pod);
        let initialized = self.app_initialized(pod).await?;
        let mut newest = Vec::with_capacity(inits.len());
        for init in inits {
            newest.push(self.newest_container(&uid, &init.name).await?);
        }
        // Earlier init containers than the last one seen have completed,
        // even if the runtime has since removed them.
        let last_seen = newest.iter().rposition(Option::is_some).unwrap_or(0);

        let mut steps = Vec::with_capacity(inits.len());
        for (i, (init, found)) in inits.iter().zip(newest).enumerate() {
            let sidecar = is_restartable_init_container(init);
            if !sidecar && (initialized || i < last_seen) {
                steps.push(InitStep::Done);
                continue;
            }
            let Some(found) = found else {
                steps.push(InitStep::Start { kill: None });
                continue;
            };
            let policy = init
                .restart_policy
                .as_deref()
                .or_else(|| pod.spec.as_ref()?.restart_policy.as_deref());
            steps.push(match v1::ContainerState::try_from(found.state) {
                Ok(v1::ContainerState::ContainerCreated) => InitStep::Start { kill: None },
                Ok(v1::ContainerState::ContainerRunning) if sidecar => InitStep::Done,
                Ok(v1::ContainerState::ContainerRunning) => InitStep::Wait(found.id),
                // An exited sidecar is the reconcile loop's to restart, with
                // its back-off.
                Ok(v1::ContainerState::ContainerExited) if sidecar => InitStep::Done,
                Ok(v1::ContainerState::ContainerExited) => {
                    let status = self.cri.clone().container_status(&found.id, false).await?;
                    let exit_code = status.status.map_or(-1, |s| s.exit_code);
                    let exited = [crate::lifecycle::RuntimeContainerStatus {
                        name: init.name.clone(),
                        state: crate::lifecycle::RuntimeContainerState::Exited,
                        exit_code,
                    }];
                    if exit_code == 0 {
                        InitStep::Done
                    } else if crate::lifecycle::should_container_be_restarted(init, pod, &exited) {
                        InitStep::Start { kill: None }
                    } else {
                        InitStep::Failed(exit_code)
                    }
                }
                _ if !sidecar && policy == Some("Never") => InitStep::Failed(-1),
                _ => InitStep::Start {
                    kill: Some(found.id),
                },
            });
        }
        Ok(steps)
    }

    /// A created or running app container means initialization is over
    /// (`podHasInitialized`, kuberuntime_container.go).
    pub async fn app_initialized(&self, pod: &Pod) -> Result<bool> {
        let uid = self.pod_uid(pod);
        for app in pod.spec.iter().flat_map(|s| &s.containers) {
            let running = self
                .newest_container(&uid, &app.name)
                .await?
                .is_some_and(|c| {
                    c.state == v1::ContainerState::ContainerCreated as i32
                        || c.state == v1::ContainerState::ContainerRunning as i32
                });
            if running {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the pod's latest sandbox holds any app container, in any state.
    /// The records an old sandbox left for GC do not count.
    pub async fn has_app_container(&self, pod: &Pod) -> bool {
        let Ok(Some(sandbox_id)) = self.sandbox_id_for_pod(pod).await else {
            return false;
        };
        let uid = self.pod_uid(pod);
        for app in pod.spec.iter().flat_map(|s| &s.containers) {
            if self
                .newest_container(&uid, &app.name)
                .await
                .is_ok_and(|c| c.is_some_and(|c| c.pod_sandbox_id == sandbox_id))
            {
                return true;
            }
        }
        false
    }

    /// `isContainerStarted` (prober_manager.go) for a running instance: the
    /// startup probe's result, else the published `Started`, which keeps it
    /// across a kubelet restart (not with
    /// `ChangeContainerStatusOnKubeletRestart`); true without a startup probe.
    fn is_container_started(&self, pod: &Pod, container: &Container, id: &str) -> bool {
        if container.startup_probe.is_none() {
            return true;
        }
        let key = self.probe_key(pod, &container.name, "startup");
        let result = self
            .probe_states
            .lock()
            .unwrap()
            .get(&key)
            .filter(|s| s.container_id == id && (s.started || s.on_hold))
            .map(|s| s.started);
        result.unwrap_or_else(|| {
            !self.change_container_status_on_restart && published_started(pod, &container.name, id)
        })
    }

    /// A sidecar with a startup probe that has not succeeded for its newest
    /// instance, running or dead, holds back what follows.
    async fn sidecar_blocks(&self, pod: &Pod, container: &Container) -> Result<bool> {
        if !is_restartable_init_container(container) || container.startup_probe.is_none() {
            return Ok(false);
        }
        Ok(self
            .newest_container(&self.pod_uid(pod), &container.name)
            .await?
            .is_some_and(|c| !self.is_container_started(pod, container, &c.id)))
    }

    /// Find the sandbox id for a pod, if one exists. Keyed on the pod UID, so a
    /// same-named pod in another namespace can never match.
    pub async fn sandbox_id_for_pod(&self, pod: &Pod) -> Result<Option<String>> {
        Ok(self.latest_sandbox(pod).await?.map(|(id, _)| id))
    }

    /// The id and attempt of the pod's latest sandbox.
    async fn latest_sandbox(&self, pod: &Pod) -> Result<Option<(String, u32)>> {
        let filter = sandbox_filter_by_uid(&self.pod_uid(pod), None);
        let mut cri = self.cri.clone();
        let mut sandboxes = cri.list_pod_sandbox(Some(filter)).await?;
        sort_sandboxes_newest_first(&mut sandboxes);
        Ok(sandboxes.into_iter().next().map(id_and_attempt))
    }

    /// Find the sandbox id for a `(namespace, name)` pair. For callers that
    /// only have what the runtime reports (orphan cleanup) and therefore no
    /// UID; still namespace-scoped so it can't reach into another namespace.
    pub async fn sandbox_id_for_namespaced(
        &self,
        namespace: &str,
        pod_name: &str,
    ) -> Result<Option<String>> {
        let filter = sandbox_filter_by_namespaced_name(namespace, pod_name, None);
        let mut cri = self.cri.clone();
        let mut sandboxes = cri.list_pod_sandbox(Some(filter)).await?;
        sort_sandboxes_newest_first(&mut sandboxes);
        Ok(sandboxes.into_iter().next().map(|s| s.id))
    }

    /// The statuses of the pod's sandboxes, newest first (`GetPodStatus`,
    /// kuberuntime_manager.go). One removed since the list is left out.
    async fn sandbox_statuses(&self, pod: &Pod) -> Result<Vec<v1::PodSandboxStatus>> {
        let filter = sandbox_filter_by_uid(&self.pod_uid(pod), None);
        let mut cri = self.cri.clone();
        let mut sandboxes = cri.list_pod_sandbox(Some(filter)).await?;
        sort_sandboxes_newest_first(&mut sandboxes);
        let mut statuses = Vec::with_capacity(sandboxes.len());
        for sandbox in &sandboxes {
            match cri.pod_sandbox_status(&sandbox.id, false).await {
                Ok(response) => {
                    statuses.push(response.status.ok_or(CriRuntimeError::NilSandboxStatus)?)
                }
                Err(e) if is_cri_not_found(&e) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(statuses)
    }

    /// Whether the pod needs a new sandbox.
    pub async fn sandbox_changed(&self, pod: &Pod) -> Result<bool> {
        let statuses = self.sandbox_statuses(pod).await?;
        Ok(pod_sandbox_changed(pod, &statuses).0)
    }

    /// The app containers that succeeded and, under `OnFailure` (the pod's
    /// policy or their own), are not to run again in a new sandbox
    /// (`computePodActions`, `containerSucceeded`, kuberuntime_manager.go).
    async fn succeeded_run_once_containers(
        &self,
        pod: &Pod,
    ) -> Result<std::collections::HashSet<String>> {
        let uid = self.pod_uid(pod);
        let mut succeeded = std::collections::HashSet::new();
        for container in pod.spec.iter().flat_map(|s| &s.containers) {
            let policy = container
                .restart_policy
                .as_deref()
                .or_else(|| pod.spec.as_ref()?.restart_policy.as_deref());
            if policy != Some("OnFailure") {
                continue;
            }
            let Some(found) = self.newest_container(&uid, &container.name).await? else {
                continue;
            };
            if found.state != v1::ContainerState::ContainerExited as i32 {
                continue;
            }
            let status = self.cri.clone().container_status(&found.id, false).await?;
            if status.status.is_some_and(|s| s.exit_code == 0) {
                succeeded.insert(container.name.clone());
            }
        }
        Ok(succeeded)
    }

    /// Whether the runtime holds any container of the pod, in any state.
    async fn has_any_container(&self, pod: &Pod) -> Result<bool> {
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([(
                translate::labels::POD_UID.to_string(),
                self.pod_uid(pod).into_owned(),
            )]),
            ..Default::default()
        };
        let containers = self.cri.clone().list_containers(Some(filter)).await?;
        Ok(!containers.is_empty())
    }

    /// True when at least one of the pod's containers is in the RUNNING state.
    pub async fn is_pod_running(&self, pod: &Pod) -> Result<bool> {
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([(
                translate::labels::POD_UID.to_string(),
                self.pod_uid(pod).into_owned(),
            )]),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let containers = cri.list_containers(Some(filter)).await?;
        let running = v1::ContainerState::ContainerRunning as i32;
        Ok(containers.iter().any(|c| c.state == running))
    }

    /// `(namespace, name)` of every pod with a READY sandbox on this runtime.
    ///
    /// Namespace-qualified: the bare name is ambiguous (the conformance suite
    /// runs identically-named pods in concurrent namespaces), and orphan
    /// cleanup compares this list against what the apiserver holds — an
    /// ambiguous key there either spares a real orphan or kills a live pod.
    pub async fn list_running_pods(&self) -> Result<Vec<(String, String)>> {
        let filter = v1::PodSandboxFilter {
            state: Some(v1::PodSandboxStateValue {
                state: v1::PodSandboxState::SandboxReady as i32,
            }),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let sandboxes = cri.list_pod_sandbox(Some(filter)).await?;
        Ok(sandboxes
            .into_iter()
            .filter_map(|s| s.metadata.map(|m| (m.namespace, m.name)))
            .collect())
    }

    /// The pods running on the runtime, as `Kubelet.GetRunningPods` gives
    /// them: `kubeGenericRuntimeManager.GetPods` with `all` false
    /// (kuberuntime_manager.go), ready sandboxes and running containers
    /// grouped by pod UID, newest sandbox first, converted by
    /// `kubecontainer.Pod.ToAPIPod` (container/runtime.go).
    pub async fn get_running_pods(&self) -> Result<Vec<Pod>> {
        let mut cri = self.cri.clone();
        let sandboxes = cri
            .list_pod_sandbox(Some(v1::PodSandboxFilter {
                state: Some(v1::PodSandboxStateValue {
                    state: v1::PodSandboxState::SandboxReady as i32,
                }),
                ..Default::default()
            }))
            .await?;
        let containers = cri
            .list_containers(Some(v1::ContainerFilter {
                state: Some(v1::ContainerStateValue {
                    state: v1::ContainerState::ContainerRunning as i32,
                }),
                ..Default::default()
            }))
            .await?;

        let api_pod = |uid: &str, name: &str, namespace: &str| Pod {
            type_meta: Default::default(),
            metadata: kubernetes_rs_common::types::ObjectMeta {
                name: name.to_string(),
                namespace: Some(namespace.to_string()),
                uid: uid.to_string(),
                ..Default::default()
            },
            spec: Some(PodSpec::default()),
            status: None,
        };
        let mut pods: std::collections::HashMap<String, (i64, Pod)> = Default::default();
        for s in sandboxes {
            let Some(m) = s.metadata else { continue };
            let entry = pods
                .entry(m.uid.clone())
                .or_insert_with(|| (0, api_pod(&m.uid, &m.name, &m.namespace)));
            entry.0 = s.created_at;
        }
        for c in containers {
            // `toKubeContainer` refuses a container without an image.
            let (Some(m), Some(image)) = (c.metadata, c.image) else {
                continue;
            };
            let label = |key: &str| c.labels.get(key).map_or("", String::as_str);
            let uid = label(translate::labels::POD_UID);
            let (_, pod) = pods.entry(uid.to_string()).or_insert_with(|| {
                let name = label(translate::labels::POD_NAME);
                let namespace = label(translate::labels::POD_NAMESPACE);
                (0, api_pod(uid, name, namespace))
            });
            if let Some(spec) = pod.spec.as_mut() {
                spec.containers.push(Container {
                    name: m.name,
                    image: image.image,
                    ..Default::default()
                });
            }
        }
        let mut pods: Vec<(i64, Pod)> = pods.into_values().collect();
        pods.sort_by_key(|(created_at, _)| std::cmp::Reverse(*created_at));
        Ok(pods.into_iter().map(|(_, pod)| pod).collect())
    }

    /// Statuses for a given set of container names, in order. Names the runtime
    /// has not created yet are reported as `Waiting / ContainerCreating` so the
    /// result always has one entry per name.
    async fn statuses_for(&self, pod: &Pod, names: &[String]) -> Result<Vec<ContainerStatus>> {
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([(
                translate::labels::POD_UID.to_string(),
                self.pod_uid(pod).into_owned(),
            )]),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let containers = cri.list_containers(Some(filter)).await?;

        let by_name = containers_by_name(containers);
        let runtime_name = self.runtime_name().await?;
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let Some(instances) = by_name.get(name) else {
                out.push(waiting_status(name));
                continue;
            };
            let mut mapped = self
                .instance_status(&mut cri, pod, name, &instances[0].id, runtime_name)
                .await?;
            // `convertToAPIContainerStatuses` (kubelet_pods.go): the instance
            // before the newest is the `lastState`.
            if let Some(dead) = instances.get(1) {
                mapped.last_state = self
                    .instance_status(&mut cri, pod, name, &dead.id, runtime_name)
                    .await?
                    .state;
            }
            out.push(mapped);
        }
        Ok(out)
    }

    /// The API status of one runtime instance of container `name`.
    async fn instance_status(
        &self,
        cri: &mut CriClient,
        pod: &Pod,
        name: &str,
        id: &str,
        runtime_name: &str,
    ) -> Result<ContainerStatus> {
        let Some(full) = cri.container_status(id, false).await?.status else {
            return Ok(waiting_status(name));
        };
        // The allocated spec container and the previously-reported status feed
        // `status.resources`/`status.allocatedResources`, exactly as upstream's
        // `convertToAPIContainerStatuses` pairs `GetContainerSpec(pod, cName)`
        // and `oldStatuses` with the runtime status (kubelet_pods.go:2600-2605).
        let allocated = find_container(pod, name);
        let old = old_container_status(pod, name);
        let mut mapped = status::map_container_status(&full, runtime_name, allocated, old);
        self.apply_termination_message(pod, name, &full, &mut mapped);
        mapped.name = name.to_string();
        Ok(mapped)
    }

    /// The instances of container `name` of the pod, newest first.
    async fn containers_named(&self, pod_uid: &str, name: &str) -> Result<Vec<v1::Container>> {
        let mut cri = self.cri.clone();
        let filter = resize_container_filter(pod_uid, name);
        let mut containers = cri.list_containers(Some(filter)).await?;
        sort_newest_first(&mut containers);
        Ok(containers)
    }

    /// `podStatus.FindContainerStatusByName`.
    async fn newest_container(&self, pod_uid: &str, name: &str) -> Result<Option<v1::Container>> {
        Ok(self
            .containers_named(pod_uid, name)
            .await?
            .into_iter()
            .next())
    }

    /// Statuses for every container in `pod.spec.containers`, in spec order.
    pub async fn get_container_statuses(&self, pod: &Pod) -> Result<Vec<ContainerStatus>> {
        let Some(spec) = pod.spec.as_ref() else {
            return Ok(Vec::new());
        };
        let names: Vec<String> = spec.containers.iter().map(|c| c.name.clone()).collect();
        let mut statuses = self.statuses_for(pod, &names).await?;
        // Upstream `convertToAPIContainerStatuses` (kubelet_pods.go:2431-2433)
        // uses `PodInitializing` as the default waiting reason for ALL of a
        // pod's containers — app containers included — when the pod has init
        // containers. #1550 applied this to init statuses only; a not-yet-started
        // app container (blocked behind a still-running/failing init container)
        // must likewise report `PodInitializing`, not `ContainerCreating`
        // ("should not start app containers if init containers fail on a
        // RestartAlways pod" asserts this for the app container `run1`).
        if has_init_containers(pod) {
            fix_not_started_init_waiting_reason(&mut statuses);
        }
        self.apply_start_failures(pod, &mut statuses);
        self.update_probed_statuses(pod, &mut statuses);
        Ok(statuses)
    }

    /// The containers that failed to start and are to be started again are
    /// `Waiting` with the cached reason
    /// (`convertToAPIContainerStatuses`, kubelet_pods.go:2630-2668).
    pub fn apply_start_failures(&self, pod: &Pod, statuses: &mut [ContainerStatus]) {
        let uid = self.pod_uid(pod);
        let runtime: Vec<_> = statuses.iter().filter_map(runtime_status_of).collect();
        for status in statuses {
            let Some(container) = started_container(pod, &status.name) else {
                continue;
            };
            let container = container.as_ref();
            let terminated = status.state.as_ref().and_then(|s| s.terminated.as_ref());
            // An init container that exited 0 is not restarted. Upstream gates
            // this on `isInitContainer` alone (kubelet_pods.go:2632-2637), so
            // a sidecar that exited 0 keeps its terminated state too.
            let init_done = terminated.is_some_and(|t| t.exit_code == 0)
                && pod
                    .spec
                    .as_ref()
                    .and_then(|s| s.init_containers.as_ref())
                    .is_some_and(|inits| inits.iter().any(|c| c.name == container.name));
            if init_done
                || !crate::lifecycle::should_container_be_restarted(container, pod, &runtime)
            {
                continue;
            }
            let Some(item) = self.reason_cache.get(&uid, &container.name) else {
                continue;
            };
            if status
                .state
                .as_ref()
                .is_some_and(|s| s.terminated.is_some())
            {
                status.last_state = status.state.take();
            }
            status.state = Some(ContainerState {
                waiting: Some(ContainerStateWaiting {
                    reason: Some(item.reason.to_string()),
                    message: Some(item.message),
                }),
                ..Default::default()
            });
            status.ready = false;
            status.started = Some(false);
        }
    }

    /// Statuses for the pod's init containers, in spec order. `None` if the pod
    /// has no init containers. Errors are swallowed to `None` to match the
    /// bollard runtime's contract.
    pub async fn get_init_container_statuses(&self, pod: &Pod) -> Option<Vec<ContainerStatus>> {
        self.try_get_init_container_statuses(pod)
            .await
            .ok()
            .flatten()
    }

    /// [`Self::get_init_container_statuses`] that tells "no init containers"
    /// (`Ok(None)`) from a runtime failure (`Err`).
    pub async fn try_get_init_container_statuses(
        &self,
        pod: &Pod,
    ) -> Result<Option<Vec<ContainerStatus>>> {
        let Some(init) = pod.spec.as_ref().and_then(|s| s.init_containers.as_ref()) else {
            return Ok(None);
        };
        if init.is_empty() {
            return Ok(None);
        }
        let names: Vec<String> = init.iter().map(|c| c.name.clone()).collect();
        let mut statuses = self.statuses_for(pod, &names).await?;
        // A successfully-terminated plain init container is Ready=true (upstream
        // prober_manager); statuses_for derives ready from RUNNING only, so a
        // completed init container would otherwise report ready=false and fail
        // the "init container should be in Ready status" NodeConformance spec.
        for st in &mut statuses {
            let restartable = init
                .iter()
                .find(|c| c.name == st.name)
                .and_then(|c| c.restart_policy.as_deref())
                == Some("Always");
            st.ready = init_container_ready(&st.state, restartable, st.ready);
        }
        // Init containers that have not been started yet (not in the CRI) are
        // synthesised by `statuses_for` as `Waiting{"ContainerCreating"}`.
        // Upstream always uses `PodInitializing` as the default for containers
        // in a pod that has init containers (kubelet_pods.go:2431-2433). Fix
        // that up so the NC test "[sig-node] InitContainer [NodeConformance]
        // should not start app containers if init containers fail on a
        // RestartAlways pod" gets the expected `waiting.reason`.
        fix_not_started_init_waiting_reason(&mut statuses);
        self.update_probed_statuses(pod, &mut statuses);
        self.apply_start_failures(pod, &mut statuses);
        Ok(Some(statuses))
    }

    /// Statuses for the pod's ephemeral containers, in spec order. `None` if the
    /// pod has none.
    pub async fn get_ephemeral_container_statuses(
        &self,
        pod: &Pod,
    ) -> Option<Vec<ContainerStatus>> {
        self.try_get_ephemeral_container_statuses(pod)
            .await
            .ok()
            .flatten()
    }

    /// [`Self::get_ephemeral_container_statuses`] that tells "no ephemeral
    /// containers" (`Ok(None)`) from a runtime failure (`Err`).
    pub async fn try_get_ephemeral_container_statuses(
        &self,
        pod: &Pod,
    ) -> Result<Option<Vec<ContainerStatus>>> {
        let Some(ecs) = pod
            .spec
            .as_ref()
            .and_then(|s| s.ephemeral_containers.as_ref())
        else {
            return Ok(None);
        };
        if ecs.is_empty() {
            return Ok(None);
        }
        let names: Vec<String> = ecs.iter().map(|c| c.name.clone()).collect();
        let mut statuses = self.statuses_for(pod, &names).await?;
        // The ephemeral conversion is given `hasInitContainers` too
        // (kubelet_pods.go:2141-2147, :2446-2448), and the start failures
        // (:2630-2668).
        if has_init_containers(pod) {
            fix_not_started_init_waiting_reason(&mut statuses);
        }
        self.apply_start_failures(pod, &mut statuses);
        Ok(Some(statuses))
    }

    /// Decide init-container progress: `(all_init_done, next_index_to_start,
    /// should_retry)`. Mirrors the bollard runtime — observes each init
    /// container's runtime state and defers to the shared
    /// [`decide_next_init_action`](crate::runtime::decide_next_init_action).
    pub async fn compute_init_container_actions(&self, pod: &Pod) -> (bool, Option<usize>, bool) {
        let init_containers = match pod.spec.as_ref().and_then(|s| s.init_containers.as_ref()) {
            Some(ics) if !ics.is_empty() => ics,
            _ => return (true, None, false), // no init containers = all done
        };

        // Index runtime containers for this pod by kubernetes container name.
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([(
                translate::labels::POD_UID.to_string(),
                self.pod_uid(pod).into_owned(),
            )]),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let containers =
            containers_by_name(cri.list_containers(Some(filter)).await.unwrap_or_default());
        let running = v1::ContainerState::ContainerRunning as i32;
        let exited = v1::ContainerState::ContainerExited as i32;

        let initialized = self.app_initialized(pod).await.unwrap_or(false);
        let mut observed = Vec::with_capacity(init_containers.len());
        for ic in init_containers {
            let newest = containers.get(&ic.name).and_then(|c| c.first());
            if !initialized && is_restartable_init_container(ic) && ic.startup_probe.is_some() {
                use crate::runtime::InitContainerObserved as Observed;
                observed.push(match newest {
                    Some(c) if self.is_container_started(pod, ic, &c.id) => Observed::Running,
                    Some(c) if c.state == running => Observed::SidecarStarting,
                    Some(c) if c.state == exited => Observed::SidecarExited,
                    _ => Observed::SidecarPending,
                });
                continue;
            }
            let obs = match newest {
                None => crate::runtime::InitContainerObserved::NotStarted,
                Some(c) if c.state == running => crate::runtime::InitContainerObserved::Running,
                Some(c) if c.state == exited => {
                    // Fetch the exit code from full status.
                    let code = cri
                        .container_status(&c.id, false)
                        .await
                        .ok()
                        .and_then(|s| s.status)
                        .map(|s| s.exit_code)
                        .unwrap_or(-1);
                    crate::runtime::InitContainerObserved::Exited(code)
                }
                Some(_) => crate::runtime::InitContainerObserved::NotStarted,
            };
            observed.push(obs);
        }

        let action = crate::runtime::decide_next_init_action(pod, &observed);
        (action.all_init_done, action.next_index, action.should_retry)
    }

    /// `(namespace, name)` of every pod that has a sandbox on this runtime,
    /// regardless of state (ready or not).
    pub async fn list_all_pods(&self) -> Result<Vec<(String, String)>> {
        let mut cri = self.cri.clone();
        let sandboxes = cri.list_pod_sandbox(None).await?;
        Ok(sandboxes
            .into_iter()
            .filter_map(|s| s.metadata.map(|m| (m.namespace, m.name)))
            .collect())
    }

    /// Every IP of the pod's sandbox, primary first then the CRI's additional
    /// IPs: `determinePodSandboxIPs`
    /// (pkg/kubelet/kuberuntime/kuberuntime_sandbox.go:305-335). An unparseable
    /// IP yields none at all, as upstream returns nil there.
    pub async fn get_pod_ips(&self, pod: &Pod) -> Result<Vec<String>> {
        let Some(sandbox_id) = self.sandbox_id_for_pod(pod).await? else {
            return Ok(Vec::new());
        };
        let mut cri = self.cri.clone();
        let status = cri.pod_sandbox_status(&sandbox_id, false).await?;
        // "Only get pod IP from latest sandbox", and only while it is ready
        // (`GetPodStatus`, kuberuntime_manager.go:2027-2031).
        let ready = v1::PodSandboxState::SandboxReady as i32;
        let Some(network) = status
            .status
            .filter(|s| s.state == ready)
            .and_then(|s| s.network)
        else {
            return Ok(Vec::new());
        };
        let mut ips = Vec::new();
        if !network.ip.is_empty() {
            ips.push(network.ip);
        }
        ips.extend(network.additional_ips.into_iter().map(|i| i.ip));
        if ips
            .iter()
            .any(|ip| crate::node_ip::parse_ip_sloppy(ip).is_none())
        {
            return Ok(Vec::new());
        }
        Ok(ips)
    }

    /// The pod's primary IP, read from its sandbox network status. `None` if the
    /// pod has no sandbox or no IP yet (e.g. CNI not done). Host-network pods
    /// report the node IP.
    pub async fn get_pod_ip(&self, pod: &Pod) -> Result<Option<String>> {
        Ok(self.get_pod_ips(pod).await?.into_iter().next())
    }

    /// Whether the newest instance of container `container_name` of the pod
    /// (`FindContainerStatusByName`) is RUNNING. Older instances are not looked
    /// at.
    pub async fn is_container_running(&self, pod_uid: &str, container_name: &str) -> Result<bool> {
        // A pod is synced by its one worker, so an instance seen here as created
        // is not one being started: its start never happened.
        let running = v1::ContainerState::ContainerRunning as i32;
        Ok(self
            .newest_container(pod_uid, container_name)
            .await?
            .is_some_and(|c| c.state == running))
    }

    /// Whether the newest instance of the container was created but never
    /// started (`ContainerStateCreated`).
    pub async fn is_container_created(&self, pod_uid: &str, container_name: &str) -> Result<bool> {
        let created = v1::ContainerState::ContainerCreated as i32;
        Ok(self
            .newest_container(pod_uid, container_name)
            .await?
            .is_some_and(|c| c.state == created))
    }

    /// True if the pod's sandbox exists on this runtime (the `pause`-equivalent
    /// PodSandbox has been created), regardless of container state.
    pub async fn has_sandbox(&self, pod: &Pod) -> bool {
        self.sandbox_id_for_pod(pod).await.ok().flatten().is_some()
    }

    /// `prober.probe` (pkg/kubelet/prober/prober.go:82-122): only a prober
    /// error is retried, and what the last attempt did not pass cleanly is
    /// recorded as an `Unhealthy` or `ProbeWarning` event.
    pub async fn probe(
        &self,
        probe_type: ProbeType,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        container_id: &str,
        probe: &kubernetes_rs_common::resources::pod::Probe,
    ) -> Result<bool> {
        // `runProbeWithRetries`: every attempt runs against the worker's
        // container id.
        let mut result = self.run_probe(pod, container, container_id, probe).await;
        for _ in 1..MAX_PROBE_RETRIES {
            if result.is_ok() {
                break;
            }
            result = self.run_probe(pod, container, container_id, probe).await;
        }
        let kind = probe_type.as_str();
        let event = match &result {
            Ok(ProbeOutcome::Success) => None,
            Ok(ProbeOutcome::Warning(output)) => Some((
                crate::events::CONTAINER_PROBE_WARNING,
                format!("{kind} probe warning: {output}"),
            )),
            Ok(ProbeOutcome::Failure(output)) => Some((
                crate::events::CONTAINER_UNHEALTHY,
                format!("{kind} probe failed: {output}"),
            )),
            Err(e) => {
                // The prober's own error text, without our variant prefix.
                let e = match e {
                    CriRuntimeError::Probe(message) => message.clone(),
                    other => other.to_string(),
                };
                Some((
                    crate::events::CONTAINER_UNHEALTHY,
                    format!("{kind} probe errored and resulted in unknown state: {e}"),
                ))
            }
        };
        if let Some((reason, message)) = event {
            let warning = kubernetes_rs_common::resources::EventType::Warning;
            self.emit_event(pod, Some(&container.name), reason, warning, &message)
                .await;
        }
        result.map(|outcome| outcome.passed())
    }

    /// `probe_container` plus the metric half of `worker.doProbe`
    /// (pkg/kubelet/prober/worker.go:355-365): a prober error is thrown away
    /// without a metric, otherwise `ProberResults` (and `ProberDuration` unless
    /// the probe failed) are observed.
    async fn probe_observed(
        &self,
        probe_type: ProbeType,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        container_id: &str,
        probe: &kubernetes_rs_common::resources::pod::Probe,
    ) -> Result<bool> {
        let start = std::time::Instant::now();
        let result = self
            .probe(probe_type, pod, container, container_id, probe)
            .await;
        if let Ok(ok) = &result {
            observe_probe(
                probe_type,
                if *ok {
                    ProbeResult::Successful
                } else {
                    ProbeResult::Failed
                },
                &container.name,
                &pod.metadata.name,
                pod.metadata.namespace.as_deref().unwrap_or_default(),
                &self.pod_uid(pod),
                start,
            );
        }
        result
    }

    /// Execute a single probe attempt against a container, returning whether it
    /// succeeded. The kubelet drives the surrounding state machine (delay,
    /// period, thresholds); this performs one attempt:
    ///
    /// - `exec`: run the command via CRI `ExecSync`; success = exit 0.
    /// - `tcpSocket`: TCP connect to the (host or pod IP):port from the node.
    /// - `httpGet`: HTTP(S) GET to the (host or pod IP):port/path; success =
    ///   status < 400 (k8s treats 2xx/3xx as healthy).
    /// - `grpc`: dial `grpc.health.v1` Health/Check at (pod IP):port; success =
    ///   `SERVING`. Unreachable / NOT_SERVING / errored = failure.
    ///
    /// A probe with no action configured is treated as success (nothing to check).
    /// No events are recorded; [`Self::probe`] does that.
    pub async fn probe_container(
        &self,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        container_id: &str,
        probe: &kubernetes_rs_common::resources::pod::Probe,
    ) -> Result<bool> {
        let outcome = self.run_probe(pod, container, container_id, probe).await?;
        Ok(outcome.passed())
    }

    /// `prober.runProbe` (pkg/kubelet/prober/prober.go:141-200): the result and
    /// output of one attempt.
    async fn run_probe(
        &self,
        pod: &Pod,
        container: &kubernetes_rs_common::resources::pod::Container,
        container_id: &str,
        probe: &kubernetes_rs_common::resources::pod::Probe,
    ) -> Result<ProbeOutcome> {
        let timeout =
            std::time::Duration::from_secs(probe.timeout_seconds.unwrap_or(1).max(1) as u64);

        if let Some(exec) = probe.exec.as_ref() {
            if exec.command.is_empty() {
                return Ok(ProbeOutcome::Success);
            }
            let mut cri = self.cri.clone();
            // `ExpandContainerCommandOnlyStatic` (`runProbe`, prober.go):
            // `$(VAR)` from the container's literal env values.
            let env: std::collections::HashMap<String, String> = container
                .env
                .iter()
                .flatten()
                .map(|e| (e.name.clone(), e.value.clone().unwrap_or_default()))
                .collect();
            let command: Vec<String> = exec
                .command
                .iter()
                .map(|c| translate::expand(c, &env))
                .collect();
            let cmd: Vec<&str> = command.iter().map(String::as_str).collect();
            // Enforce timeoutSeconds node-side: a CRI runtime may not honor
            // ExecSyncRequest.timeout, so bound the call ourselves. A command
            // that outruns the timeout fails the probe (→ restart), matching the
            // kubelet exec prober — the in-container process is left to the
            // runtime to reap.
            let timeout_secs = probe.timeout_seconds.unwrap_or(1).max(1) as i64;
            // `ErrCommandTimedOut` (cri-client remote_runtime.go:535), which
            // pkg/probe/exec/exec.go reports as a failure, not an error.
            let timed_out = || {
                ProbeOutcome::Failure(format!(
                    "command timed out: {:?} timed out after {timeout_secs}s",
                    cmd.join(" ")
                ))
            };
            let outcome = match tokio::time::timeout(
                timeout,
                cri.exec_sync(container_id, &cmd, timeout_secs),
            )
            .await
            {
                Ok(Ok(resp)) if exec_probe_passed(Some(resp.exit_code)) => ProbeOutcome::Success,
                // `RunInContainer` returns stdout then stderr.
                Ok(Ok(resp)) => {
                    let mut output = resp.stdout;
                    output.extend(resp.stderr);
                    output.truncate(MAX_EXEC_PROBE_OUTPUT);
                    ProbeOutcome::Failure(String::from_utf8_lossy(&output).into_owned())
                }
                // A runtime that enforced the timeout itself.
                Ok(Err(CriError::Rpc { source, .. }))
                    if source.code() == tonic::Code::DeadlineExceeded =>
                {
                    timed_out()
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_elapsed) => timed_out(),
            };
            return Ok(outcome);
        }

        if let Some(tcp) = probe.tcp_socket.as_ref() {
            // An unresolvable port is a prober error, not a failure.
            let port = probe::resolve_container_port(container, &tcp.port)
                .map_err(CriRuntimeError::Probe)?;
            let host = match tcp.host.clone().filter(|h| !h.is_empty()) {
                Some(h) => h,
                None => published_pod_ip(pod),
            };
            let addr = probe::join_host_port(dial_host(&host), port);
            let connect = super::probe_dialer::dial(&addr);
            return Ok(match tokio::time::timeout(timeout, connect).await {
                Ok(Ok(_)) => ProbeOutcome::Success,
                Ok(Err(e)) => ProbeOutcome::Failure(format!("dial tcp {addr}: {e}")),
                Err(_elapsed) => ProbeOutcome::Failure(format!("dial tcp {addr}: i/o timeout")),
            });
        }

        if let Some(http) = probe.http_get.as_ref() {
            let port = probe::resolve_container_port(container, &http.port)
                .map_err(CriRuntimeError::Probe)?;
            let host = match http.host.clone().filter(|h| !h.is_empty()) {
                Some(h) => h,
                None => published_pod_ip(pod),
            };
            let scheme = if http
                .scheme
                .as_deref()
                .unwrap_or("HTTP")
                .eq_ignore_ascii_case("HTTPS")
            {
                "https"
            } else {
                "http"
            };
            let path = http.path.as_deref().unwrap_or("/");
            let url = probe::http_url(scheme, dial_host(&host), port, path);

            // `NewRequestForHTTPGetAction` failing is a prober error.
            let url = url::Url::parse(&url)
                .map_err(|e| CriRuntimeError::Probe(format!("parse {url:?}: {e}")))?;
            let target = url.to_string();
            let request = probe_http::get(
                url,
                probe::join_host_port(&host, port),
                http.http_headers.as_deref().unwrap_or_default(),
            );
            // `DoHTTPProbe` (pkg/probe/http/http.go): transport errors are
            // failures, not errors.
            return Ok(match tokio::time::timeout(timeout, request).await {
                Ok(Ok(resp)) if (200..300).contains(&resp.status) => ProbeOutcome::Success,
                Ok(Ok(resp)) if (300..400).contains(&resp.status) => ProbeOutcome::Warning(
                    format!("Probe terminated redirects, Response body: {}", resp.body),
                ),
                Ok(Ok(resp)) => ProbeOutcome::Failure(format!(
                    "HTTP probe failed with statuscode: {}",
                    resp.status
                )),
                Ok(Err(e)) => ProbeOutcome::Failure(format!("Get {target:?}: {e}")),
                Err(_elapsed) => ProbeOutcome::Failure(format!(
                    "Get {target:?}: context deadline exceeded \
                     (Client.Timeout exceeded while awaiting headers)"
                )),
            });
        }

        if let Some(grpc) = probe.grpc.as_ref() {
            let Some(port) = probe::resolve_port(container, &grpc.port) else {
                return Err(CriRuntimeError::Probe("grpc port not found".into()));
            };
            let addr = probe::join_host_port(dial_host(&published_pod_ip(pod)), port);
            let service = grpc.service.clone().unwrap_or_default();
            return Ok(grpc_probe(addr, service, timeout).await);
        }

        // No probe action configured.
        Ok(ProbeOutcome::Success)
    }

    /// `handlerRunner.Run` (pkg/kubelet/lifecycle/handlers.go): an exec handler
    /// runs via CRI `ExecSync` inside `container_id`, an httpGet is sent from
    /// the node to the handler host or the pod IP, a sleep sleeps; anything
    /// else, `tcpSocket` included, is an invalid handler.
    ///
    /// A hook has no deadline of its own: exec passes timeout 0 and the
    /// lifecycle `http.Client` sets no `Timeout` (kubelet.go:591-596). preStop
    /// is bounded by the grace period in [`Self::execute_pre_stop_hook`].
    pub async fn run_lifecycle_handler(
        &self,
        pod: &Pod,
        container: &Container,
        container_id: &str,
        handler: &kubernetes_rs_common::resources::pod::LifecycleHandler,
    ) -> anyhow::Result<()> {
        if let Some(exec) = handler.exec.as_ref() {
            if exec.command.is_empty() {
                return Ok(());
            }
            let cmd: Vec<&str> = exec.command.iter().map(String::as_str).collect();
            let mut cri = self.cri.clone();
            let resp = cri.exec_sync(container_id, &cmd, 0).await.map_err(|e| {
                anyhow::anyhow!("exec lifecycle handler {:?} failed: {e}", exec.command)
            })?;
            if resp.exit_code != 0 {
                anyhow::bail!(
                    "exec lifecycle handler {:?} exited {}",
                    exec.command,
                    resp.exit_code
                );
            }
            return Ok(());
        }

        if let Some(http) = handler.http_get.as_ref() {
            let port = probe::resolve_container_port(container, &http.port)
                .map_err(|e| anyhow::anyhow!("httpGet lifecycle handler: {e}"))?;
            let host = match http.host.clone() {
                Some(h) if !h.is_empty() => h,
                _ => self
                    .get_pod_ip(pod)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("httpGet lifecycle handler: no pod IP"))?,
            };
            let scheme = if http
                .scheme
                .as_deref()
                .unwrap_or("HTTP")
                .eq_ignore_ascii_case("HTTPS")
            {
                "https"
            } else {
                "http"
            };
            let path = http.path.as_deref().unwrap_or("/");
            let authority = probe::join_host_port(&host, port);
            let mut headers = http.http_headers.clone().unwrap_or_default();
            let send = |scheme: &str, headers: Vec<HTTPHeader>| {
                let url = url::Url::parse(&probe::http_url(scheme, &host, port, path));
                let authority = authority.clone();
                async move {
                    let request = probe_http::lifecycle_get(url?, authority, &headers);
                    request.await
                }
            };
            let Err(err) = send(scheme, headers.clone()).await else {
                return Ok(());
            };
            // `isHTTPResponseError`: retry in plaintext, without credentials.
            if scheme == "https" && is_https_to_http_error(err.as_ref()) {
                headers.retain(|h| !h.name.eq_ignore_ascii_case("Authorization"));
                if send("http", headers).await.is_ok() {
                    kubernetes_rs_kubelet_core::server_metrics::LIFECYCLE_HANDLER_HTTP_FALLBACKS
                        .inc();
                    self.emit_warning(
                        pod,
                        "LifecycleHTTPFallback",
                        &format!(
                            "request to HTTPS lifecycle hook {authority} got HTTP response, \
                             retry with HTTP succeeded"
                        ),
                    )
                    .await;
                    return Ok(());
                }
            }
            anyhow::bail!("httpGet lifecycle handler failed: {err}");
        }

        if let Some(sleep) = handler.sleep.as_ref() {
            if sleep.seconds > 0 {
                tokio::time::sleep(std::time::Duration::from_secs(sleep.seconds as u64)).await;
            }
            return Ok(());
        }

        anyhow::bail!("invalid handler: {handler:?}")
    }

    /// Stop the workers of every pod that is gone (`CleanupPods`,
    /// prober_manager.go) and drop its probe state.
    pub fn retain_probe_states(&self, live_pod_uids: &std::collections::HashSet<String>) {
        let gone = |key: &&String| {
            !key.split_once('/')
                .is_some_and(|(uid, _)| live_pod_uids.contains(uid))
        };
        let keys: std::collections::HashSet<String> = {
            let states = self.probe_states.lock().unwrap();
            let workers = self.probe_workers.lock().unwrap();
            states
                .keys()
                .chain(workers.keys())
                .filter(gone)
                .cloned()
                .collect()
        };
        self.stop_keys(keys);
        self.probe_pods
            .lock()
            .unwrap()
            .retain(|uid, _| live_pod_uids.contains(uid));
    }

    /// Run every probe worker on its own `periodSeconds` ticker from now on
    /// (`go w.run(ctx)` in `AddPod`, prober_manager.go). The receiver gets
    /// each pod the kubelet has to sync for a changed result
    /// (`handleProbeSync`, kubelet.go).
    pub fn start_probe_workers(&self) -> tokio::sync::mpsc::UnboundedReceiver<ProbedPod> {
        let (updates, receiver) = tokio::sync::mpsc::unbounded_channel();
        // The workers report to the first caller only.
        let _ = self.probe_updates.set(updates);
        receiver
    }

    /// The published status the worker tasks of `pod` read.
    fn observe_probe_pod(&self, pod: &Pod) {
        let started = self.probe_updates.get().is_some();
        let probed = all_containers(pod).any(|c| {
            c.startup_probe.is_some() || c.readiness_probe.is_some() || c.liveness_probe.is_some()
        });
        if started && probed && pod.status.is_some() {
            self.probe_pods
                .lock()
                .unwrap()
                .insert(self.pod_uid(pod).into_owned(), pod.clone());
        }
    }

    /// `probeManager.AddPod` (prober_manager.go), which `SyncPod` calls
    /// (kubelet.go): a worker for each probe of the containers and restartable
    /// init containers.
    pub fn add_probe_workers(&self, pod: &Pod) {
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        self.observe_probe_pod(pod);
        let tasks =
            self.probe_updates.get().is_some() && tokio::runtime::Handle::try_current().is_ok();
        let restartable = spec
            .init_containers
            .iter()
            .flatten()
            .filter(|c| c.restart_policy.as_deref() == Some("Always"));
        let mut workers = self.probe_workers.lock().unwrap();
        for c in spec.containers.iter().chain(restartable) {
            for (probe, probe_type) in [
                (&c.startup_probe, "startup"),
                (&c.readiness_probe, "readiness"),
                (&c.liveness_probe, "liveness"),
            ] {
                let Some(probe) = probe else {
                    continue;
                };
                let key = self.probe_key(pod, &c.name, probe_type);
                // An existing worker, stopping or not, is kept.
                let worker = workers.entry(key.clone()).or_default();
                if tasks && worker.wake.is_none() && !worker.stopped {
                    let wake = Arc::new(tokio::sync::Notify::new());
                    worker.wake = Some(wake.clone());
                    let period = probe.period_seconds.unwrap_or(10).max(1) as u64;
                    tokio::spawn(self.clone().run_probe_worker(
                        key,
                        self.pod_uid(pod).into_owned(),
                        c.name.clone(),
                        probe_type,
                        std::time::Duration::from_secs(period),
                        wake,
                    ));
                }
            }
        }
    }

    /// `worker.run` (prober/worker.go): a probe every `period` until the
    /// worker is stopped; a manual trigger probes at once and restarts the
    /// period.
    async fn run_probe_worker(
        self,
        key: String,
        pod_uid: String,
        container_name: String,
        probe_type: &'static str,
        period: std::time::Duration,
        wake: Arc<tokio::sync::Notify>,
    ) {
        let alive = || {
            self.probe_workers
                .lock()
                .unwrap()
                .get(&key)
                .is_some_and(|w| {
                    !w.stopped && w.wake.as_ref().is_some_and(|n| Arc::ptr_eq(n, &wake))
                })
        };
        // Probes of a restarted kubelet are spread over one period.
        if (Utc::now() - self.prober_start)
            .to_std()
            .is_ok_and(|up| period > up)
        {
            tokio::time::sleep(period.mul_f64(rand::random::<f64>())).await;
        }
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The first tick of an interval is immediate.
        ticker.tick().await;
        while alive() {
            if let Some(w) = self.probe_workers.lock().unwrap().get_mut(&key) {
                w.triggered = false;
            }
            let pod = self.probe_pods.lock().unwrap().get(&pod_uid).cloned();
            if let Some(pod) = pod {
                self.exit_probe_workers(&pod);
                let found = pod
                    .spec
                    .as_ref()
                    .and_then(|s| spec_container(s, &container_name));
                if let Some((container, _)) = found {
                    let probe = match probe_type {
                        "startup" => &container.startup_probe,
                        "readiness" => &container.readiness_probe,
                        _ => &container.liveness_probe,
                    };
                    let target = probe_target(&pod, &container_name).filter(|t| t.running);
                    if let (Some(probe), Some(target), true) = (probe, target, alive()) {
                        self.do_probe(&pod, container, probe_type, probe, &target, true)
                            .await;
                    }
                }
            }
            tokio::select! {
                _ = ticker.tick() => {}
                _ = wake.notified() => ticker.reset(),
            }
        }
    }

    /// Whether the worker `key` probes by itself.
    fn has_probe_task(&self, key: &str) -> bool {
        self.probe_workers
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|w| w.wake.is_some())
    }

    /// `probeManager.StopLivenessAndStartup`: the regular containers only.
    fn stop_liveness_and_startup(&self, pod: &Pod) {
        let containers = pod.spec.iter().flat_map(|s| &s.containers);
        self.stop_workers(pod, containers, &["liveness", "startup"]);
    }

    /// `probeManager.RemovePod`.
    fn remove_probe_workers(&self, pod: &Pod) {
        self.stop_workers(pod, all_containers(pod), &PROBE_TYPES);
    }

    /// The exits `doProbe` (prober/worker.go) takes that a status can see: a
    /// terminal pod ends every worker, a deletion the startup and liveness ones.
    fn exit_probe_workers(&self, pod: &Pod) {
        if probe_workers_exited(pod) {
            self.remove_probe_workers(pod);
        } else if pod.metadata.deletion_timestamp.is_some() {
            // `doProbe` reaches this only for a running container.
            let running = all_containers(pod)
                .filter(|c| probe_target(pod, &c.name).is_some_and(|t| t.running));
            self.stop_workers(pod, running, &["liveness", "startup"]);
        }
    }

    fn stop_workers<'a>(
        &self,
        pod: &Pod,
        containers: impl Iterator<Item = &'a Container>,
        probe_types: &[&str],
    ) {
        self.stop_keys(
            containers.flat_map(|c| probe_types.iter().map(|t| self.probe_key(pod, &c.name, t))),
        );
    }

    /// `worker.stop()` (prober/worker.go) only signals. An idle worker leaves
    /// `run()` at once; a probing one after its `doProbe`, see [`Probing`].
    /// Until then it stays registered and its cached result stands. The exit
    /// removes both, for `StopLivenessAndStartup`, `RemovePod`, `CleanupPods`
    /// and the `doProbe` exits alike.
    fn stop_keys(&self, keys: impl IntoIterator<Item = String>) {
        let keys: Vec<String> = keys.into_iter().collect();
        let mut states = self.probe_states.lock().unwrap();
        let mut workers = self.probe_workers.lock().unwrap();
        for key in &keys {
            if let Some(wake) = workers.get(key).and_then(|w| w.wake.as_ref()) {
                wake.notify_one();
            }
            match workers.get_mut(key) {
                Some(worker) if worker.probing > 0 => worker.stopped = true,
                _ => {
                    states.remove(key);
                    workers.remove(key);
                }
            }
        }
    }

    /// Begin a `doProbe` of the worker `key`. `None` once it is stopped: no
    /// further probe is started.
    fn probing(&self, key: &str) -> Option<Probing> {
        if let Some(worker) = self.probe_workers.lock().unwrap().get_mut(key) {
            // A worker is one goroutine: its probes do not overlap.
            if worker.stopped || worker.probing > 0 {
                return None;
            }
            worker.probing += 1;
        }
        Some(Probing {
            key: key.to_string(),
            states: self.probe_states.clone(),
            workers: self.probe_workers.clone(),
        })
    }

    fn has_probe_worker(&self, pod: &Pod, container_name: &str, probe_type: &str) -> bool {
        let key = self.probe_key(pod, container_name, probe_type);
        self.probe_workers.lock().unwrap().contains_key(&key)
    }

    /// `probeKey{podUID, containerName, probeType}` (prober_manager.go).
    fn probe_key(&self, pod: &Pod, container_name: &str, probe_type: &str) -> String {
        format!("{}/{container_name}/{probe_type}", self.pod_uid(pod))
    }

    /// Run the startup/liveness probes of a pod, returning the regular
    /// containers to be killed. The caller kills those containers only
    /// ([`Self::kill_probe_failed_container`]), as `computePodActions` does
    /// (kuberuntime_manager.go:1197-1232). Restartable init containers
    /// (sidecars) are killed here. Liveness is disabled while the pod is
    /// terminating.
    ///
    /// `pod.status` must be the published status: the probes run against the
    /// containers it names, as upstream's probe workers do.
    pub async fn check_liveness(&self, pod: &Pod) -> Result<Vec<ProbeFailure>> {
        self.observe_probe_pod(pod);
        self.exit_probe_workers(pod);
        // `doProbe`: no probe of a terminal pod, and no startup or liveness
        // probe of one being deleted.
        if probe_workers_exited(pod) || pod.metadata.deletion_timestamp.is_some() {
            return Ok(Vec::new());
        }
        let Some(spec) = pod.spec.as_ref() else {
            return Ok(Vec::new());
        };

        let restartable = spec
            .init_containers
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter(|ic| ic.restart_policy.as_deref() == Some("Always"));
        for container in spec.containers.iter().chain(restartable.clone()) {
            if let Some(target) = probe_target(pod, &container.name).filter(|t| t.running) {
                self.probe_liveness_target(pod, container, &target).await;
            }
        }

        // A runtime error on one container must not stop the others' kills.
        let mut failures = Vec::new();
        let mut failed = None;
        for container in &spec.containers {
            match self.probe_kill(pod, container).await {
                Ok(failure) => failures.extend(failure),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        for container in restartable {
            match self.probe_kill(pod, container).await {
                Ok(Some(failure)) => {
                    warn!(
                        "restarting sidecar {} after failed startup/liveness probe",
                        container.name
                    );
                    self.kill_probe_failed_container(pod, &failure).await;
                }
                Ok(None) => {}
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        match failed {
            // The `Failure` results stand, so a skipped kill is asked for again.
            Some(e) if failures.is_empty() => Err(e),
            _ => Ok(failures),
        }
    }

    /// `killContainer` for a container that failed a probe: preStop hook and
    /// all, within the probe's grace period. `false` when the probed instance is
    /// no longer the running one (nothing was killed) or the kill failed.
    pub async fn kill_probe_failed_container(&self, pod: &Pod, failure: &ProbeFailure) -> bool {
        let newest = self
            .newest_container(&self.pod_uid(pod), &failure.container)
            .await;
        let Ok(Some(c)) = newest else {
            return false;
        };
        if c.id != failure.container_id || c.state != v1::ContainerState::ContainerRunning as i32 {
            return false;
        }
        let message = probe_kill_message(pod, failure);
        if let Err(e) = self
            .kill_container(pod, &c, &message, failure.grace_period_seconds, None)
            .await
        {
            warn!("{e}");
            return false;
        }
        true
    }

    /// The kill of a `RestartContainer` resize (`computePodResizeAction`,
    /// kuberuntime_manager.go:756-771): `killContainer` with its preStop hook
    /// and the pod's grace period. A container that is already gone or no
    /// longer running needs no kill.
    pub async fn kill_container_for_resize(
        &self,
        pod: &Pod,
        container_name: &str,
        container_id: Option<&str>,
    ) -> std::result::Result<(), String> {
        let newest = self
            .newest_container(&self.pod_uid(pod), container_name)
            .await
            .map_err(|e| e.to_string())?;
        let Some(c) = newest.filter(|c| {
            c.state == v1::ContainerState::ContainerRunning as i32
                && container_id.is_none_or(|id| c.id == id)
        }) else {
            return Ok(());
        };
        let message = format!("Container {container_name} resize requires restart");
        let grace = set_termination_grace_period(pod, None);
        self.kill_container(pod, &c, &message, grace, None).await
    }

    /// The probe half of `computePodActions` (kuberuntime_manager.go): the
    /// runtime's current instance of the container is killed if it is running and
    /// a `Failure` result is stored for its id.
    async fn probe_kill(&self, pod: &Pod, container: &Container) -> Result<Option<ProbeFailure>> {
        let failed: Vec<(String, i64, &'static str)> = {
            let states = self.probe_states.lock().unwrap();
            [
                ("liveness", &container.liveness_probe),
                ("startup", &container.startup_probe),
            ]
            .into_iter()
            .filter_map(|(kind, probe)| {
                let probe = probe.as_ref()?;
                let st = states.get(&self.probe_key(pod, &container.name, kind))?;
                let grace = set_termination_grace_period(pod, Some(probe));
                st.on_hold.then(|| (st.container_id.clone(), grace, kind))
            })
            .collect()
        };
        if failed.is_empty() {
            return Ok(None);
        }
        let Some(current) = self
            .newest_container(&self.pod_uid(pod), &container.name)
            .await?
            .filter(|c| c.state == v1::ContainerState::ContainerRunning as i32)
        else {
            return Ok(None);
        };
        Ok(failed.into_iter().find(|(id, ..)| *id == current.id).map(
            |(container_id, grace_period_seconds, probe)| ProbeFailure {
                container: container.name.clone(),
                container_id,
                grace_period_seconds,
                probe,
            },
        ))
    }

    /// One period of a running container's startup and liveness probe workers
    /// ([`Self::do_probe`]).
    async fn probe_liveness_target(&self, pod: &Pod, container: &Container, target: &ProbeTarget) {
        for (probe, probe_type) in [
            (&container.startup_probe, "startup"),
            (&container.liveness_probe, "liveness"),
        ] {
            let key = self.probe_key(pod, &container.name, probe_type);
            if let Some(probe) = probe.as_ref().filter(|_| !self.has_probe_task(&key)) {
                self.do_probe(pod, container, probe_type, probe, target, false)
                    .await;
            }
        }
    }

    /// `worker.doProbe` (pkg/kubelet/prober/worker.go) for a running container
    /// of the published status, in its order. The callers skip a terminal pod;
    /// a missing container id gives no `target`; `triggered` is a `manualTriggerCh` run.
    async fn do_probe(
        &self,
        pod: &Pod,
        container: &Container,
        probe_type: &str,
        probe: &Probe,
        target: &ProbeTarget,
        triggered: bool,
    ) {
        let key = self.probe_key(pod, &container.name, probe_type);
        {
            let mut states = self.probe_states.lock().unwrap();
            let new_container = states.get(&key).is_none_or(|s| s.container_id != target.id);
            let st = probe_state_for(&mut states, key.clone(), &target.id);
            if new_container {
                // With `ChangeContainerStatusOnKubeletRestart` every new
                // worker starts from its initial value (worker.go `doProbe`).
                let keep = !self.change_container_status_on_restart;
                // A sidecar already started before a kubelet restart.
                if keep
                    && probe_type == "startup"
                    && is_restartable_init_container(container)
                    && target.started
                {
                    st.started = true;
                    st.observed = true;
                }
                // `initialValue`: Unknown (startup), Failure (readiness),
                // Success (liveness, nothing to record). A container that
                // predates the kubelet gets none.
                let before_restart =
                    keep && target.started_at.is_some_and(|t| self.before_restart(t));
                if !before_restart {
                    st.observed = true;
                    st.started = false;
                }
            }
            if st.on_hold {
                return;
            }
            let delay = probe.initial_delay_seconds.unwrap_or(0) as i64;
            if delay > 0
                && target
                    .started_at
                    .is_some_and(|t| (Utc::now() - t).num_seconds() < delay)
            {
                return;
            }
            // `c.Started`: startup probing stops once it is published, the
            // other probes are disabled until then.
            if target.started == (probe_type == "startup") {
                return;
            }
            // A startup success holds the worker for this container.
            if probe_type == "startup" && st.started {
                return;
            }
            let period = probe.period_seconds.unwrap_or(10).max(1) as i64;
            let now = Utc::now();
            let due = triggered
                || st
                    .last_eval
                    .is_none_or(|t| (now - t).num_seconds() >= period);
            if !due {
                return;
            }
            st.last_eval = Some(now);
        }

        let Some(_worker) = self.probing(&key) else {
            return;
        };
        let kind = match probe_type {
            "startup" => ProbeType::Startup,
            "liveness" => ProbeType::Liveness,
            _ => ProbeType::Readiness,
        };
        // A prober error throws the result away.
        let Ok(ok) = self
            .probe_observed(kind, pod, container, &target.id, probe)
            .await
        else {
            return;
        };
        let success_threshold = probe.success_threshold.unwrap_or(1);
        let failure_threshold = probe.failure_threshold.unwrap_or(3);
        let mut states = self.probe_states.lock().unwrap();
        let st = probe_state_for(&mut states, key, &target.id);
        let result = |s: &ProbeState| (s.observed, s.ready, s.started, s.on_hold);
        let before = result(st);
        if probe_type == "readiness" {
            readiness_after_observation(st, ok, success_threshold, failure_threshold);
        } else if ok {
            st.consecutive_successes += 1;
            st.consecutive_failures = 0;
            if probe_type == "startup" && st.consecutive_successes >= success_threshold {
                st.started = true;
                st.observed = true;
                // `onHold` for a startup result: `resultRun = 0`.
                st.consecutive_successes = 0;
            }
        } else {
            st.consecutive_failures += 1;
            st.consecutive_successes = 0;
            if st.consecutive_failures >= failure_threshold {
                warn!(
                    "{probe_type} probe failed {} times (threshold {failure_threshold}) for {}",
                    st.consecutive_failures, container.name
                );
                st.consecutive_failures = 0;
                st.observed = true;
                st.on_hold = true;
            } else {
                debug!(
                    "{probe_type} probe failed for {} ({}/{failure_threshold})",
                    container.name, st.consecutive_failures
                );
            }
        }
        // `Set` reports changes only, and the kubelet acts on a liveness
        // result only when it is a failure (`syncLoopIteration`).
        let changed = result(st) != before && (probe_type != "liveness" || st.on_hold);
        drop(states);
        if let Some(updates) = self.probe_updates.get().filter(|_| changed) {
            let _ = updates.send(ProbedPod {
                namespace: pod
                    .metadata
                    .namespace
                    .clone()
                    .unwrap_or_else(|| "default".to_string()),
                name: pod.metadata.name.clone(),
            });
        }
    }

    /// Whether a container started at `at` predates the prober manager
    /// (`kubeletRestartGracePeriod`).
    fn before_restart(&self, at: chrono::DateTime<Utc>) -> bool {
        at < self.prober_start - chrono::Duration::seconds(10)
    }

    /// Set `started`/`ready` on each container status from its startup and
    /// readiness probes (upstream `prober.manager.UpdatePodStatus`,
    /// pkg/kubelet/prober/prober_manager.go): a container with a startup probe
    /// is not started — and so not ready — until the probe has succeeded; the
    /// readiness probe only runs after that. `pod.status` is the published
    /// status the probe runs against, `statuses` the new one. Containers without probes keep
    /// their running-based readiness. Readiness never restarts — it only gates
    /// the `ready` flag the api-server rolls up into ContainersReady/Ready.
    pub async fn apply_readiness(&self, pod: &Pod, statuses: &mut [ContainerStatus]) {
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        self.observe_probe_pod(pod);
        self.exit_probe_workers(pod);
        for st in statuses.iter_mut() {
            let Some((container, plain_init)) = spec_container(spec, &st.name) else {
                continue;
            };
            // The readiness worker probes the published container; the result is
            // then stamped on the new status.
            if let Some(probe) = container
                .readiness_probe
                .as_ref()
                .filter(|_| !plain_init && self.has_probe_worker(pod, &container.name, "readiness"))
                .filter(|_| {
                    !self.has_probe_task(&self.probe_key(pod, &container.name, "readiness"))
                })
            {
                if let Some(target) = probe_target(pod, &container.name).filter(|t| t.running) {
                    self.evaluate_container_readiness(pod, container, probe, &target)
                        .await;
                }
            }
            self.apply_stored_probe_results(pod, container, plain_init, st);
        }
    }

    /// [`Self::apply_readiness_results`] for the statuses read from the
    /// runtime: the containers with a startup or readiness probe, without the
    /// manual probe trigger, which belongs to the status being published.
    fn update_probed_statuses(&self, pod: &Pod, statuses: &mut [ContainerStatus]) {
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        for st in statuses.iter_mut() {
            if let Some((container, plain_init)) = spec_container(spec, &st.name) {
                if container.startup_probe.is_some() || container.readiness_probe.is_some() {
                    self.apply_stored_probe_results(pod, container, plain_init, st);
                }
            }
        }
    }

    /// The prober manager's `UpdatePodStatus` (prober_manager.go), which
    /// `generateAPIPodStatus` runs on every status. Reads the stored results
    /// only; [`Self::apply_readiness`] probes.
    pub fn apply_readiness_results(&self, pod: &Pod, statuses: &mut [ContainerStatus]) {
        let Some(spec) = pod.spec.as_ref() else {
            return;
        };
        self.observe_probe_pod(pod);
        self.exit_probe_workers(pod);
        for st in statuses.iter_mut() {
            if let Some((container, plain_init)) = spec_container(spec, &st.name) {
                self.apply_stored_probe_results(pod, container, plain_init, st);
                if !plain_init {
                    self.trigger_readiness_probe(pod, container, st);
                }
            }
        }
    }

    /// `UpdatePodStatus` (prober_manager.go): a started, running container
    /// without a successful readiness result has its worker run at once
    /// (`manualTriggerCh`, capacity 1), which also restarts its period. Without
    /// a tokio runtime the next [`Self::apply_readiness`] runs it.
    fn trigger_readiness_probe(&self, pod: &Pod, container: &Container, st: &ContainerStatus) {
        let Some(probe) = container.readiness_probe.clone() else {
            return;
        };
        let Some(running) = st.state.as_ref().and_then(|s| s.running.as_ref()) else {
            return;
        };
        let Some(id) = st.container_id.as_deref().map(cri_container_id) else {
            return;
        };
        if st.started != Some(true) {
            return;
        }
        let key = self.probe_key(pod, &container.name, "readiness");
        if self
            .probe_states
            .lock()
            .unwrap()
            .get(&key)
            .is_some_and(|s| s.container_id == id && s.ready)
        {
            return;
        }
        match self.probe_workers.lock().unwrap().get_mut(&key) {
            Some(worker) if !worker.stopped => {
                worker.triggered = true;
                if let Some(wake) = &worker.wake {
                    wake.notify_one();
                    return;
                }
                // The probe in flight runs it when it returns.
                if worker.probing > 0 {
                    return;
                }
            }
            _ => return,
        }
        let Ok(tokio) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let target = ProbeTarget {
            id: id.to_string(),
            running: true,
            started: true,
            started_at: parse_started_at(running),
        };
        let (runtime, pod, container) = (self.clone(), pod.clone(), container.clone());
        tokio.spawn(async move {
            runtime
                .evaluate_container_readiness(&pod, &container, &probe, &target)
                .await;
        });
    }

    /// `UpdatePodStatus` for one regular or init container status: `started`
    /// (`isContainerStarted`) and `ready`, from the results stored for its
    /// container id. With `ChangeContainerStatusOnKubeletRestart` neither the
    /// published `Started` nor the pod's `Ready` condition stands in for one.
    fn apply_stored_probe_results(
        &self,
        pod: &Pod,
        container: &Container,
        plain_init: bool,
        st: &mut ContainerStatus,
    ) {
        // `containerStatus.State.Running != nil`, with or without a `StartedAt`.
        let running = st.state.as_ref().and_then(|s| s.running.as_ref());
        let id = st.container_id.as_deref().map(cri_container_id);
        let states = self.probe_states.lock().unwrap();
        let stored = |probe: &str| {
            states
                .get(&self.probe_key(pod, &container.name, probe))
                .filter(|s| Some(s.container_id.as_str()) == id)
        };
        // `convertToAPIContainerStatuses` (kubelet_pods.go) keeps the old
        // `Started` of a running container, which `isContainerStarted` takes
        // when there is no startup result.
        let published_started = || {
            !self.change_container_status_on_restart
                && pod.status.as_ref().is_some_and(|s| {
                    [&s.container_statuses, &s.init_container_statuses]
                        .into_iter()
                        .flatten()
                        .flatten()
                        .any(|old| old.name == st.name && old.started == Some(true))
                })
        };
        let started = running.is_some()
            && match stored("startup").filter(|s| s.observed) {
                Some(result) => result.started,
                None => {
                    published_started() || !self.has_probe_worker(pod, &container.name, "startup")
                }
            };
        st.started = Some(started);

        if plain_init {
            st.ready = matches!(
                &st.state,
                Some(ContainerState {
                    terminated: Some(t),
                    ..
                }) if t.exit_code == 0
            );
            return;
        }
        if !started {
            st.ready = false;
            return;
        }
        let result = stored("readiness");
        if result.is_some_and(|s| s.ready) {
            st.ready = true;
            return;
        }
        let has_probe = container.readiness_probe.is_some();
        // No readiness worker: ready.
        let mut ready = !self.has_probe_worker(pod, &container.name, "readiness");
        // `setReadyStateOnKubeletRestart`: a container that was running before
        // this prober manager started (`kubeletRestartGracePeriod`).
        let before_restart = !self.change_container_status_on_restart
            && running
                .and_then(parse_started_at)
                .is_some_and(|t| self.before_restart(t));
        if before_restart {
            ready |= !result.is_some_and(|s| s.observed);
            let pod_ready = pod
                .status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .is_some_and(|c| {
                    c.iter()
                        .any(|c| c.condition_type == "Ready" && c.status == "True")
                });
            if has_probe && !pod_ready {
                ready = false;
            }
        }
        st.ready = ready;
    }

    /// The readiness worker's turn: one [`Self::readiness_worker_run`], then
    /// the run queued on `manualTriggerCh` while it probed (`worker.run`'s
    /// `select`, prober/worker.go). Returns the readiness latch.
    async fn evaluate_container_readiness(
        &self,
        pod: &Pod,
        container: &Container,
        probe: &Probe,
        target: &ProbeTarget,
    ) -> bool {
        let key = self.probe_key(pod, &container.name, "readiness");
        loop {
            let ready = self
                .readiness_worker_run(pod, container, probe, target)
                .await;
            let queued = self
                .probe_workers
                .lock()
                .unwrap()
                .get(&key)
                .is_some_and(|w| w.triggered && !w.stopped && w.probing == 0);
            if !queued {
                return ready;
            }
        }
    }

    /// One [`Self::do_probe`] of the readiness worker, taking a pending manual
    /// trigger, and the latch after it.
    async fn readiness_worker_run(
        &self,
        pod: &Pod,
        container: &Container,
        probe: &Probe,
        target: &ProbeTarget,
    ) -> bool {
        let key = self.probe_key(pod, &container.name, "readiness");
        // A manual trigger waits for a probe in flight, else this run takes it.
        let triggered = self
            .probe_workers
            .lock()
            .unwrap()
            .get_mut(&key)
            .filter(|w| w.probing == 0)
            .is_some_and(|w| std::mem::take(&mut w.triggered));
        self.do_probe(pod, container, "readiness", probe, target, triggered)
            .await;
        self.probe_states
            .lock()
            .unwrap()
            .get(&key)
            .is_some_and(|s| s.ready)
    }

    /// Exit code of the (most recent) container named `container_name`, or 0 if
    /// no such container is known to the runtime.
    pub async fn get_container_exit_code(
        &self,
        pod_uid: &str,
        container_name: &str,
    ) -> Result<i64> {
        let Some(container) = self.newest_container(pod_uid, container_name).await? else {
            return Ok(0);
        };
        let mut cri = self.cri.clone();
        let status = cri.container_status(&container.id, false).await?;
        Ok(status.status.map(|s| i64::from(s.exit_code)).unwrap_or(0))
    }

    /// Update a container's cgroup limits in place (in-place pod resize). Matches
    /// the container by name; no-op if it is not found.
    /// The cgroup v2 `unified` entries of `generateLinuxContainerResources`:
    /// MemoryQoS and `memory.oom.group`.
    fn configure_cgroup_unified(
        &self,
        resources: &mut v1::LinuxContainerResources,
        container: &Container,
    ) {
        if let Some(qos) = self.memory_qos {
            qos.configure(resources, container);
        }
        // `calculateLinuxResources` (kuberuntime_container_linux.go:313-321).
        if self.memory_oom_group {
            resources
                .unified
                .insert("memory.oom.group".to_string(), "1".to_string());
        }
    }

    /// `generatePodSandboxConfig`'s hostname (kuberuntime_sandbox.go:101-112):
    /// none with `hostNetwork`, the FQDN with `setHostnameAsFQDN`.
    fn configure_sandbox_hostname(
        &self,
        pod: &Pod,
        config: &mut v1::PodSandboxConfig,
    ) -> anyhow::Result<()> {
        let spec = pod.spec.as_ref();
        if spec.and_then(|s| s.host_network) == Some(true) {
            return Ok(());
        }
        let (hostname, domain) =
            crate::managed_hosts::pod_host_name_and_domain(pod, &self.cluster_domain)
                .map_err(anyhow::Error::msg)?;
        config.hostname = crate::managed_hosts::nodename_for_kernel(
            &hostname,
            &domain,
            spec.and_then(|s| s.set_hostname_as_fqdn),
        )
        .map_err(anyhow::Error::msg)?;
        Ok(())
    }

    /// The CFS settings and `memory.oom.group` for the sandbox and its
    /// overhead, which upstream computes with the containers'
    /// `calculateLinuxResources`.
    fn configure_sandbox_resources(&self, pod: &Pod, config: &mut v1::PodSandboxConfig) {
        translate::apply_sandbox_cpu_cfs(config, pod, self.cpu_cfs);
        let Some(linux) = config.linux.as_mut().filter(|_| self.memory_oom_group) else {
            return;
        };
        // An absent overhead stays empty (`convertOverheadToLinuxResources`).
        for resources in [linux.resources.as_mut(), linux.overhead.as_mut()]
            .into_iter()
            .flatten()
            .filter(|r| **r != Default::default())
        {
            resources
                .unified
                .insert("memory.oom.group".to_string(), "1".to_string());
        }
    }

    /// Apply `container`'s spec resources to the running container's cgroups.
    ///
    /// The values come from [`translate::generate_linux_container_resources`] — the
    /// same helper the create path uses — so a resize can never disagree with a
    /// create about how a milliCPU value maps to shares/quota.
    pub async fn update_container_resources(
        &self,
        pod: &Pod,
        container: &Container,
        container_id: Option<&str>,
    ) -> Result<()> {
        let Some(mut resources) = translate::generate_linux_container_resources(
            pod,
            container,
            self.swap_environment.as_ref(),
        ) else {
            return Ok(());
        };
        // `generateContainerResources` enforces MemoryQoS on a resize too
        // (kuberuntime_container_linux.go:250-260).
        translate::apply_container_cpu_cfs(&mut resources, pod, container, self.cpu_cfs);
        self.configure_cgroup_unified(&mut resources, container);
        // The exact container of the kubelet's runtime status
        // (`kubeContainerStatus.ID`, passed through `doPodResizeAction`).
        if let Some(id) = container_id {
            let mut cri = self.cri.clone();
            cri.update_container_resources(id, resources).await?;
            return Ok(());
        }
        let container_name = container.name.as_str();
        let mut cri = self.cri.clone();
        let filter = resize_container_filter(&pod.metadata.uid, container_name);
        // A miss used to `return Ok(())`, so a resize that resolved to no
        // container reported success and the caller logged "Updated container
        // ... (resize)" over a no-op. Surface it instead.
        // Several instances share a pod UID and container name after
        // restarts; upstream resizes the exact container of the runtime
        // status (`kubeContainerStatus.ID`, kuberuntime_manager.go
        // doPodResizeAction), the newest one that is running.
        let found = cri.list_containers(Some(filter)).await?;
        let Some(running) = select_resize_target(found) else {
            return Err(CriRuntimeError::ResizeTargetNotFound {
                pod_uid: pod.metadata.uid.clone(),
                container: container_name.to_string(),
            });
        };
        cri.update_container_resources(&running.id, resources)
            .await?;
        Ok(())
    }

    /// `PodCPUAndMemoryStats` memory half: `memory.usageBytes` per container
    /// name of the pod, from the runtime's container stats.
    pub async fn container_memory_usage(
        &self,
        pod: &Pod,
    ) -> Result<std::collections::HashMap<String, u64>> {
        let Some(sandbox_id) = self.sandbox_id_for_pod(pod).await? else {
            return Ok(Default::default());
        };
        let filter = v1::ContainerStatsFilter {
            pod_sandbox_id: sandbox_id,
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let mut out = std::collections::HashMap::new();
        for s in cri.list_container_stats(Some(filter)).await? {
            let name = s
                .attributes
                .as_ref()
                .and_then(|a| a.metadata.as_ref().map(|m| m.name.clone()))
                .unwrap_or_default();
            if let Some(usage) = s.memory.and_then(|m| m.usage_bytes.map(|v| v.value)) {
                out.insert(name, usage);
            }
        }
        Ok(out)
    }

    /// Whether any container named `container_name` exists on the runtime,
    /// regardless of state.
    /// Whether a container with the given name exists for the given pod, in any
    /// state. Scoped by pod UID **and** container name to match the CRI labels we
    /// actually write (`io.kubernetes.pod.uid` + `io.kubernetes.container.name`,
    /// the upstream convention). The container name label is the bare
    /// `container.name` (e.g. `kube-flannel`), shared across every pod of a
    /// DaemonSet — so without the UID scope this would either never match (when
    /// the caller passes a `pod_pod_name_container`-style key) or match the wrong
    /// pod's container. Both break `computePodActions`, which then recreates a
    /// container that already exists and collides with containerd's reserved name.
    pub async fn container_exists(&self, pod_uid: &str, container_name: &str) -> bool {
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([
                (translate::labels::POD_UID.to_string(), pod_uid.to_string()),
                (
                    translate::labels::CONTAINER_NAME.to_string(),
                    container_name.to_string(),
                ),
            ]),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        cri.list_containers(Some(filter))
            .await
            .map(|c| !c.is_empty())
            .unwrap_or(false)
    }

    /// Whether the current instance of any of the pod's containers is one that
    /// may be due a restart: exited, unknown, or created and never started.
    pub async fn has_terminated_containers(&self, pod: &Pod) -> bool {
        let filter = v1::ContainerFilter {
            label_selector: std::collections::HashMap::from([(
                translate::labels::POD_UID.to_string(),
                self.pod_uid(pod).into_owned(),
            )]),
            ..Default::default()
        };
        let mut cri = self.cri.clone();
        let exited = v1::ContainerState::ContainerExited as i32;
        // One in the unknown or created state is restarted too.
        let unknown = v1::ContainerState::ContainerUnknown as i32;
        let created = v1::ContainerState::ContainerCreated as i32;
        cri.list_containers(Some(filter))
            .await
            .map(|cs| {
                containers_by_name(cs)
                    .values()
                    .any(|instances| [exited, unknown, created].contains(&instances[0].state))
            })
            .unwrap_or(false)
    }

    /// `containerGC.GarbageCollect` (`pkg/kubelet/kuberuntime/kuberuntime_gc.go:411-430`):
    /// `evictContainers`, then `evictSandboxes`; the third step is
    /// [`Self::evict_pod_logs_directories`].
    ///
    /// `should_remove_content` is `podStateProvider.ShouldPodContentBeRemoved`
    /// by pod UID. `all_sources_ready` is `sourcesReady.AllReady()`: without it
    /// no unit is evicted whole (:236-244). Returns the number of containers
    /// and sandboxes removed.
    pub async fn garbage_collect_containers(
        &self,
        policy: &ContainerGcPolicy,
        all_sources_ready: bool,
        should_remove_content: impl Fn(&str) -> bool,
    ) -> Result<usize> {
        let mut cri = self.cri.clone();
        let mut removed = self
            .evict_containers(&mut cri, policy, all_sources_ready, &should_remove_content)
            .await?;
        removed += self
            .evict_sandboxes(&mut cri, &should_remove_content)
            .await?;
        Ok(removed)
    }

    /// The names now under the pod log root. Take this BEFORE listing the
    /// pods that [`Self::evict_pod_logs_directories`] is judged by: a pod that arrives in
    /// between has its directory outside the snapshot, so it cannot be taken
    /// for a deleted one.
    pub fn pod_log_directories(&self) -> std::io::Result<Vec<std::ffi::OsString>> {
        match std::fs::read_dir(&self.log_root) {
            Ok(entries) => entries.map(|e| e.map(|e| e.file_name())).collect(),
            // Created with the first pod's log directory.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// `containerGC.evictPodLogsDirectories` (kuberuntime_gc.go:328-348): remove
    /// the log directory of every pod whose content should be removed
    /// (`podStateProvider.ShouldPodContentBeRemoved`, by UID). The caller runs
    /// it only when all pod sources are ready; the dead symlinks are swept by
    /// [`Self::remove_dead_container_log_symlinks`].
    pub fn evict_pod_logs_directories(
        &self,
        directories: &[std::ffi::OsString],
        should_remove: impl Fn(&str) -> bool,
    ) {
        for name in directories {
            // `parsePodUIDFromLogsDirectory` (helpers.go:225-228): the last
            // `_` part of `<namespace>_<name>_<uid>`, or a bare `<uid>`.
            let lossy = name.to_string_lossy();
            let uid = lossy.rsplit('_').next().unwrap_or_default();
            if !should_remove(uid) {
                continue;
            }
            tracing::debug!("Removing pod logs of pod {uid}");
            let path = Path::new(&self.log_root).join(name);
            // `os.RemoveAll`: a file or symlink goes too.
            let removed = std::fs::symlink_metadata(&path).and_then(|m| {
                if m.is_dir() {
                    std::fs::remove_dir_all(&path)
                } else {
                    std::fs::remove_file(&path)
                }
            });
            if let Err(e) = removed {
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::error!("Failed to remove pod logs directory {path:?}: {e}");
                }
            }
        }
    }

    /// `evictableContainers` + `evictContainers` (kuberuntime_gc.go:192-278).
    async fn evict_containers(
        &self,
        cri: &mut CriClient,
        policy: &ContainerGcPolicy,
        all_sources_ready: bool,
        should_remove_content: &impl Fn(&str) -> bool,
    ) -> Result<usize> {
        use std::collections::HashMap;
        let logs_dir = self.container_logs_dir.as_deref();
        // evictableContainers (:192-227): every container that is not running
        // and was created more than `MinAge` ago (so CREATED, EXITED and UNKNOWN
        // ones), grouped by (pod UID, container name).
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let newest_gc_time =
            now.saturating_sub(policy.min_age.as_nanos().min(i64::MAX as u128) as i64);
        let mut units: HashMap<(String, String), Vec<ContainerGcInfo>> = HashMap::new();
        for c in cri.list_containers(None).await? {
            if c.state == v1::ContainerState::ContainerRunning as i32 {
                continue;
            }
            if newest_gc_time < c.created_at {
                continue;
            }
            let uid = c
                .labels
                .get(crate::labels::POD_UID_LABEL)
                .cloned()
                .unwrap_or_default();
            let name = c
                .metadata
                .as_ref()
                .map(|m| m.name.clone())
                .unwrap_or_default();
            units
                .entry((uid, name.clone()))
                .or_default()
                .push(ContainerGcInfo {
                    id: c.id,
                    name,
                    create_time: c.created_at,
                    unknown: c.state == v1::ContainerState::ContainerUnknown as i32,
                });
        }

        let mut removed = 0;
        // Remove deleted pod containers if all sources are ready (:236-244).
        if all_sources_ready {
            let deleted: Vec<(String, String)> = units
                .keys()
                .filter(|(uid, _)| should_remove_content(uid))
                .cloned()
                .collect();
            for key in deleted {
                if let Some(unit) = units.remove(&key) {
                    let n = unit.len();
                    removed += self.remove_oldest_n(cri, unit, n, logs_dir).await.1;
                    // Remove all.
                }
            }
        }

        // Enforce max containers per evict unit (:247-249).
        if policy.max_per_pod_container >= 0 {
            removed += self
                .enforce_max_containers_per_evict_unit(
                    cri,
                    &mut units,
                    policy.max_per_pod_container as usize,
                    logs_dir,
                )
                .await;
        }

        // Enforce max total number of containers (:252-275).
        let num_containers = |u: &HashMap<(String, String), Vec<ContainerGcInfo>>| -> usize {
            u.values().map(Vec::len).sum()
        };
        if policy.max_containers >= 0 && num_containers(&units) > policy.max_containers as usize {
            let max = policy.max_containers as usize;
            // Leave an equal number of containers per evict unit (min: 1).
            let per_unit = (max / units.len()).max(1);
            removed += self
                .enforce_max_containers_per_evict_unit(cri, &mut units, per_unit, logs_dir)
                .await;

            // If we still need to evict, evict oldest first.
            let total = num_containers(&units);
            if total > max {
                let flattened: Vec<ContainerGcInfo> = units.into_values().flatten().collect();
                removed += self
                    .remove_oldest_n(cri, flattened, total - max, logs_dir)
                    .await
                    .1;
            }
        }
        Ok(removed)
    }

    /// `enforceMaxContainersPerEvictUnit` (kuberuntime_gc.go:136-145).
    async fn enforce_max_containers_per_evict_unit(
        &self,
        cri: &mut CriClient,
        units: &mut std::collections::HashMap<(String, String), Vec<ContainerGcInfo>>,
        max_containers: usize,
        logs_dir: Option<&Path>,
    ) -> usize {
        let mut removed = 0;
        for unit in units.values_mut() {
            if unit.len() > max_containers {
                let to_remove = unit.len() - max_containers;
                let (kept, n) = self
                    .remove_oldest_n(cri, std::mem::take(unit), to_remove, logs_dir)
                    .await;
                *unit = kept;
                removed += n;
            }
        }
        removed
    }

    /// `removeOldestN` (kuberuntime_gc.go:148-170): remove the oldest `to_remove`
    /// containers and return the rest (newest first) with the number removed.
    /// A container in UNKNOWN state may still be running, so it is killed
    /// first (`killContainer`); one that cannot be stopped is left in place.
    async fn remove_oldest_n(
        &self,
        cri: &mut CriClient,
        mut containers: Vec<ContainerGcInfo>,
        to_remove: usize,
        logs_dir: Option<&Path>,
    ) -> (Vec<ContainerGcInfo>, usize) {
        // Remove from oldest to newest (last to first).
        let num_to_keep = containers.len().saturating_sub(to_remove);
        if num_to_keep > 0 {
            containers.sort_by_key(|c| std::cmp::Reverse(c.create_time)); // newest first
        }
        let mut removed = 0;
        for c in containers.iter().skip(num_to_keep).rev() {
            if c.unknown {
                if let Err(e) = self.kill_container_for_gc(&c.id).await {
                    tracing::warn!(
                        container = %c.name,
                        id = %c.id,
                        "container GC: failed to stop a container in unknown state: {e}"
                    );
                    continue;
                }
            }
            match remove_container_and_logs(cri, &c.id, logs_dir).await {
                Ok(()) => removed += 1,
                Err(e) => {
                    tracing::warn!(id = %c.id, "container GC: failed to remove container: {e}")
                }
            }
        }
        // "Assume we removed the containers so that we're not too aggressive."
        containers.truncate(num_to_keep);
        (containers, removed)
    }

    /// `evictSandboxes` (kuberuntime_gc.go:281-326): group sandboxes by pod UID; a
    /// sandbox is *active* when it is `SANDBOX_READY` or still holds a container,
    /// and `removeOldestNSandboxes` (:197-212) only ever removes inactive ones: a
    /// deleted pod loses all of its inactive sandboxes, a pod that still exists
    /// keeps its newest one. Like upstream this step has no `allSourcesReady`
    /// parameter: the provider answers false for a pod it does not know yet.
    ///
    /// Stopping the runtime pods of deleted pods is not GC's job (that is
    /// `HandlePodCleanups`, see `Kubelet::cleanup_orphaned_containers`), so a live
    /// sandbox is never touched here.
    async fn evict_sandboxes(
        &self,
        cri: &mut CriClient,
        should_remove_content: &impl Fn(&str) -> bool,
    ) -> Result<usize> {
        use std::collections::{HashMap, HashSet};
        let containers = cri.list_containers(None).await?;
        let sandboxes = cri.list_pod_sandbox(None).await?;
        // The PodSandboxId of every container.
        let sandbox_ids: HashSet<&str> = containers
            .iter()
            .map(|c| c.pod_sandbox_id.as_str())
            .collect();

        let mut by_pod: HashMap<String, Vec<SandboxGcInfo>> = HashMap::new();
        for sb in &sandboxes {
            let Some(uid) = sb.metadata.as_ref().map(|m| m.uid.clone()) else {
                continue;
            };
            by_pod.entry(uid).or_default().push(SandboxGcInfo {
                id: sb.id.clone(),
                create_time: sb.created_at,
                // Set ready sandboxes and sandboxes that still have containers
                // to be active.
                active: sb.state == v1::PodSandboxState::SandboxReady as i32
                    || sandbox_ids.contains(sb.id.as_str()),
            });
        }
        let mut removed = 0;
        for (uid, mut group) in by_pod {
            // "Remove all evictable sandboxes if the pod has been removed.
            // Note that the latest dead sandbox is also removed if there is
            // already an active one." / "Keep latest one if the pod still
            // exists." (:314-323)
            let to_remove = if should_remove_content(&uid) {
                group.len()
            } else {
                group.len() - 1
            };
            // removeOldestNSandboxes: newest first, drop from the oldest end,
            // skipping the active ones.
            let num_to_keep = group.len() - to_remove;
            if num_to_keep > 0 {
                group.sort_by_key(|sb| std::cmp::Reverse(sb.create_time));
            }
            for sb in group.iter().skip(num_to_keep).rev() {
                if !sb.active && Self::remove_sandbox(cri, &sb.id).await {
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }

    /// `containerGC.removeSandbox` (kuberuntime_gc.go:174-190): "In normal cases,
    /// kubelet should've already called StopPodSandbox before GC kicks in. To
    /// guard against the rare cases where this is not true, try stopping the
    /// sandbox before removing it."
    async fn remove_sandbox(cri: &mut CriClient, sandbox_id: &str) -> bool {
        if let Err(e) = cri.stop_pod_sandbox(sandbox_id).await {
            tracing::warn!(sandbox = %sandbox_id, "container GC: failed to stop sandbox before removing: {e}");
            return false;
        }
        match cri.remove_pod_sandbox(sandbox_id).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(sandbox = %sandbox_id, "container GC: failed to remove sandbox: {e}");
                false
            }
        }
    }

    /// Age of a pod's sandbox (time since it was created). Zero if the pod has
    /// no sandbox or the runtime reports no creation time.
    pub async fn get_container_age(
        &self,
        namespace: &str,
        pod_name: &str,
    ) -> Result<std::time::Duration> {
        let Some(sandbox_id) = self.sandbox_id_for_namespaced(namespace, pod_name).await? else {
            return Ok(std::time::Duration::ZERO);
        };
        let mut cri = self.cri.clone();
        let status = cri.pod_sandbox_status(&sandbox_id, false).await?;
        let created_at = status.status.map(|s| s.created_at).unwrap_or(0);
        if created_at <= 0 {
            return Ok(std::time::Duration::ZERO);
        }
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let age_nanos = (now - created_at).max(0) as u64;
        Ok(std::time::Duration::from_nanos(age_nanos))
    }

    /// Gracefully stop a pod: stop each of its containers with `grace_period_seconds`,
    /// then stop and remove every sandbox of the pod UID. No-op if the pod has
    /// no sandbox. See [`Self::terminate_pod_for`] for the failure semantics.
    pub async fn stop_pod_for(&self, pod: &Pod, grace_period_seconds: i64) -> Result<()> {
        self.terminate_pod_for(pod, grace_period_seconds)
            .await
            .map(|_| ())
    }

    /// `killPodWithSyncResult` + the post-kill read of `SyncTerminatingPod`
    /// (`kuberuntime_manager.go:1925-1944`, `kubelet.go:2243-2273`).
    ///
    /// * every container of every sandbox with this pod UID is stopped; a
    ///   failed `StopContainer` is collected, not dropped
    ///   (`killContainersWithSyncResult`), and the remaining containers are
    ///   still attempted;
    /// * every sandbox is stopped (a pod can hold a stale sandbox next to a
    ///   newer one), `NotFound` tolerated as upstream does;
    /// * any failure returns `Err` and leaves the sandboxes in place, so the
    ///   caller retries and the pod is never reported terminated;
    /// * the runtime is then read again: a container still running after a
    ///   "successful" kill is a CRI violation and an error
    ///   (`detected running containers after a successful KillPod`);
    /// * only then are the sandboxes removed (upstream leaves that to GC; a
    ///   deleted pod's are removed here), after the statuses were captured,
    ///   since removal deletes the containers the statuses come from.
    ///
    /// Returns the runtime-derived statuses (`stoppedPodStatus`), or `None`
    /// when the pod had no sandbox.
    pub async fn terminate_pod_for(
        &self,
        pod: &Pod,
        grace_period_seconds: i64,
    ) -> Result<Option<TerminatedPodStatuses>> {
        // `SyncTerminatingPod` (kubelet.go), before `killPod`.
        self.stop_liveness_and_startup(pod);
        let mut cri = self.cri.clone();
        let sandboxes = cri
            .list_pod_sandbox(Some(sandbox_filter_by_uid(&self.pod_uid(pod), None)))
            .await?;
        if sandboxes.is_empty() {
            return Ok(None);
        }
        let killed = self
            .kill_pod_sandboxes(pod, &sandboxes, grace_period_seconds)
            .await;
        let statuses = self.record_kill_failure(pod, killed).await?;
        for sandbox in &sandboxes {
            cri.remove_pod_sandbox(&sandbox.id).await?;
        }
        Ok(Some(statuses))
    }

    /// `killPod` of a pod that finished on its own (`SyncTerminatingPod`,
    /// kubelet.go:2225): kill what still runs and stop the sandboxes. Nothing
    /// is removed: "the sandbox will be removed in GarbageCollect"
    /// (kuberuntime_manager.go:1933), so the dead containers and their logs
    /// stay. A pod with no ready sandbox and no running container has been
    /// killed already and is left alone (the caller comes back every resync).
    pub async fn kill_finished_pod(&self, pod: &Pod, grace_period_seconds: i64) -> Result<()> {
        let mut cri = self.cri.clone();
        let sandboxes = cri
            .list_pod_sandbox(Some(sandbox_filter_by_uid(&self.pod_uid(pod), None)))
            .await?;
        let ready = v1::PodSandboxState::SandboxReady as i32;
        if sandboxes.iter().any(|s| s.state == ready) || self.is_pod_running(pod).await? {
            let killed = self
                .kill_pod_sandboxes(pod, &sandboxes, grace_period_seconds)
                .await;
            self.record_kill_failure(pod, killed).await?;
        }
        Ok(())
    }

    /// `killPodWithSyncResult` (kuberuntime_manager.go): kill every running
    /// container of `sandboxes`, then stop the sandboxes.
    async fn kill_containers_and_sandboxes(
        &self,
        pod: &Pod,
        sandboxes: &[v1::PodSandbox],
        grace_period_seconds: i64,
    ) -> Result<()> {
        let mut cri = self.cri.clone();
        let mut containers: Vec<v1::Container> = Vec::new();
        for sandbox in sandboxes {
            // Only running containers are killed: upstream builds the pod to
            // kill from `getKubeletContainers(ctx, false)` (CONTAINER_RUNNING;
            // `ConvertPodStatusToRunningPod`), and a runtime may reject a stop
            // of an exited container with something other than NotFound.
            let filter = v1::ContainerFilter {
                pod_sandbox_id: sandbox.id.clone(),
                state: Some(v1::ContainerStateValue {
                    state: v1::ContainerState::ContainerRunning as i32,
                }),
                ..Default::default()
            };
            containers.extend(cri.list_containers(Some(filter)).await?);
        }

        // `killContainersWithSyncResult` (kuberuntime_container.go:912-948):
        // one kill per container, all at once, each result collected. A
        // sequential loop let early containers spend the whole kill budget
        // before later ones were even attempted.
        let ordering = pod_has_restartable_init_container(pod).then(|| {
            let running: Vec<String> = containers
                .iter()
                .filter(|c| c.state == v1::ContainerState::ContainerRunning as i32)
                .filter_map(container_spec_name)
                .collect();
            TerminationOrdering::new(pod, &running)
        });
        let results = futures::future::join_all(
            containers
                .iter()
                .map(|c| self.kill_container(pod, c, "", grace_period_seconds, ordering.as_ref())),
        )
        .await;
        let mut errors: Vec<String> = results.into_iter().filter_map(|r| r.err()).collect();
        for sandbox in sandboxes {
            if let Err(e) = cri.stop_pod_sandbox(&sandbox.id).await {
                if !is_cri_not_found(&e) {
                    errors.push(format!("failed to stop sandbox {}: {e}", sandbox.id));
                }
            }
        }
        if !errors.is_empty() {
            return Err(CriRuntimeError::KillPod {
                pod_uid: self.pod_uid(pod).into_owned(),
                message: errors.join("; "),
            });
        }
        Ok(())
    }

    /// The kill itself: every running container of `sandboxes`, then the
    /// sandboxes, then the statuses the runtime is left with. It starts over
    /// when the pod's grace period is shortened meanwhile. The removal of the
    /// sandboxes is not part of it, so is never cancelled.
    async fn kill_pod_sandboxes(
        &self,
        pod: &Pod,
        sandboxes: &[v1::PodSandbox],
        grace_period_seconds: i64,
    ) -> Result<TerminatedPodStatuses> {
        self.grace_periods
            .restart_when_shortened(&pod.metadata.uid, grace_period_seconds, |grace| {
                self.kill_pod_sandboxes_once(pod, sandboxes, grace)
            })
            .await
    }

    async fn kill_pod_sandboxes_once(
        &self,
        pod: &Pod,
        sandboxes: &[v1::PodSandbox],
        grace_period_seconds: i64,
    ) -> Result<TerminatedPodStatuses> {
        self.kill_containers_and_sandboxes(pod, sandboxes, grace_period_seconds)
            .await?;

        // `SyncTerminatingPod`: `RemovePod` once the kill succeeded.
        self.remove_probe_workers(pod);

        // Every group is read fallibly: a runtime error must not read as
        // "no statuses" and leave stale `Running` states behind.
        let mut statuses = TerminatedPodStatuses {
            container_statuses: self.get_container_statuses(pod).await?,
            init_container_statuses: self.try_get_init_container_statuses(pod).await?,
            ephemeral_container_statuses: self.try_get_ephemeral_container_statuses(pod).await?,
        };
        // These are written as they are, so `UpdatePodStatus` runs here.
        self.apply_readiness_results(pod, &mut statuses.container_statuses);
        if let Some(init) = statuses.init_container_statuses.as_mut() {
            self.apply_readiness_results(pod, init);
        }
        let running: Vec<&str> = statuses
            .container_statuses
            .iter()
            .chain(statuses.init_container_statuses.iter().flatten())
            .chain(statuses.ephemeral_container_statuses.iter().flatten())
            .filter(|s| s.state.as_ref().is_some_and(|st| st.running.is_some()))
            .map(|s| s.name.as_str())
            .collect();
        if !running.is_empty() {
            return Err(CriRuntimeError::KillPod {
                pod_uid: self.pod_uid(pod).into_owned(),
                message: format!(
                    "detected running containers after a successful KillPod, CRI violation: {running:?}"
                ),
            });
        }

        Ok(statuses)
    }

    /// `killContainer` (kuberuntime_container.go:844-909) for one container,
    /// `grace_period` playing `gracePeriodOverride`:
    ///
    /// 0. `Killing` is recorded with `message`, or `Stopping container <name>`
    ///    when the caller has none;
    /// 1. the preStop hook runs bounded by the grace period, and the time it
    ///    took is subtracted from it (`executePreStopHook`);
    /// 2. a sidecar waits for its dependents within what is left
    ///    (`terminationOrdering.waitForTurn`);
    /// 3. the stop gets at least `minimumGracePeriodInSeconds` (2);
    /// 4. `NotFound` from `StopContainer` is success: the container went away
    ///    between the list and the stop.
    async fn kill_container(
        &self,
        pod: &Pod,
        c: &v1::Container,
        message: &str,
        grace_period: i64,
        ordering: Option<&TerminationOrdering>,
    ) -> std::result::Result<(), String> {
        let name = container_spec_name(c);
        if let Some(name) = name.as_deref() {
            self.record_killing(pod, name, message);
        }
        let mut grace = grace_period;
        if c.state == v1::ContainerState::ContainerRunning as i32 {
            if let Some(spec_c) = name.as_deref().and_then(|n| find_container(pod, n)) {
                if let Some(pre) = spec_c
                    .lifecycle
                    .as_ref()
                    .and_then(|lc| lc.pre_stop.as_ref())
                    .filter(|_| grace > 0)
                {
                    grace -= self
                        .execute_pre_stop_hook(pod, spec_c, &c.id, pre, grace)
                        .await;
                }
            }
        }
        if let (Some(ordering), Some(name)) = (ordering, name.as_deref()) {
            if grace > 0 {
                grace -= ordering.wait_for_turn(name, grace).await;
            }
        }
        let grace = grace.max(MINIMUM_GRACE_PERIOD_SECONDS);

        let mut cri = self.cri.clone();
        match cri.stop_container(&c.id, grace).await {
            Ok(_) => {}
            Err(e) if is_cri_not_found(&e) => {}
            Err(e) => return Err(format!("failed to stop container {}: {e}", c.id)),
        }
        if let (Some(ordering), Some(name)) = (ordering, name.as_deref()) {
            ordering.container_terminated(name);
        }
        Ok(())
    }

    /// The kill of a container in the unknown state, which may still be
    /// running (`computePodActions`, `computeInitContainerActions`,
    /// `removeOldestN`).
    async fn kill_unknown_container(
        &self,
        pod: &Pod,
        name: &str,
        id: String,
        message: &str,
    ) -> std::result::Result<(), String> {
        // Running, so that the preStop hook runs as in `killContainer`.
        let unknown = v1::Container {
            id,
            state: v1::ContainerState::ContainerRunning as i32,
            metadata: Some(v1::ContainerMetadata {
                name: name.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let grace = set_termination_grace_period(pod, None);
        self.kill_container(pod, &unknown, message, grace, None)
            .await
    }

    /// Kill the newest instance of app or sidecar container `name` when it is
    /// in the unknown state, before it is restarted
    /// (`computePodActions`, kuberuntime_manager.go).
    pub async fn kill_container_in_unknown_state(
        &self,
        pod: &Pod,
        name: &str,
    ) -> std::result::Result<(), String> {
        let newest = self
            .newest_container(&self.pod_uid(pod), name)
            .await
            .map_err(|e| e.to_string())?;
        match newest {
            Some(c) if c.state == v1::ContainerState::ContainerUnknown as i32 => {
                let message = "Container is in \"unknown\" state, try killing it before restart";
                self.kill_unknown_container(pod, name, c.id, message).await
            }
            _ => Ok(()),
        }
    }

    /// Whether the newest instance of container `name` is in the unknown state.
    pub async fn is_container_unknown(&self, pod_uid: &str, name: &str) -> Result<bool> {
        Ok(self
            .newest_container(pod_uid, name)
            .await?
            .is_some_and(|c| c.state == v1::ContainerState::ContainerUnknown as i32))
    }

    /// `killContainer` without a pod, as container GC calls it: the pod and
    /// container are restored from the container's labels and annotations
    /// (`restoreSpecsFromContainerLabels`, kuberuntime_container.go).
    async fn kill_container_for_gc(&self, id: &str) -> std::result::Result<(), String> {
        let filter = v1::ContainerFilter {
            id: id.to_string(),
            ..Default::default()
        };
        let found = self
            .cri
            .clone()
            .list_containers(Some(filter))
            .await
            .map_err(|e| e.to_string())?;
        let Some(container) = found.first() else {
            return Ok(());
        };
        let label = |key: &str| container.labels.get(key).map_or("", String::as_str);
        let pod = crate::labels::restore_pod_from_containers(
            label(translate::labels::POD_NAMESPACE),
            label(translate::labels::POD_NAME),
            label(translate::labels::POD_UID),
            std::slice::from_ref(container),
        )
        .map_err(|e| e.to_string())?;
        let name = label(translate::labels::CONTAINER_NAME);
        let message = "Container is in unknown state, try killing it before removal";
        self.kill_unknown_container(&pod, name, id.to_string(), message)
            .await
    }

    /// The `Killing` event of `killContainer`, recorded before the preStop
    /// hook (`recordContainerEvent`).
    fn record_killing(&self, pod: &Pod, name: &str, message: &str) {
        let message = if message.is_empty() {
            format!("Stopping container {name}")
        } else {
            message.to_string()
        };
        self.queue_container_event(
            pod,
            name,
            crate::events::KILLING_CONTAINER,
            kubernetes_rs_common::resources::EventType::Normal,
            &message,
        );
    }

    /// `executePreStopHook` (kuberuntime_container.go:764-791): run the hook,
    /// wait for it for at most `grace_period` seconds and return the whole
    /// seconds waited. A failing or overrunning hook never blocks the stop.
    async fn execute_pre_stop_hook(
        &self,
        pod: &Pod,
        spec_c: &Container,
        container_id: &str,
        handler: &kubernetes_rs_common::resources::pod::LifecycleHandler,
        grace_period: i64,
    ) -> i64 {
        let start = std::time::Instant::now();
        let budget = std::time::Duration::from_secs(grace_period.max(0) as u64);
        let (runtime, pod, spec_c, handler, id) = (
            self.clone(),
            pod.clone(),
            spec_c.clone(),
            handler.clone(),
            container_id.to_string(),
        );
        let name = spec_c.name.clone();
        // A task, not a bounded future: upstream's goroutine outlives the
        // grace wait and still records a later failure.
        let hook = tokio::spawn(async move {
            if let Err(e) = runtime
                .run_lifecycle_handler(&pod, &spec_c, &id, &handler)
                .await
            {
                warn!("container {}: preStop hook failed: {e}", spec_c.name);
                // The error stays out of the event so it cannot leak Secret
                // data (kuberuntime_container.go:775-777).
                runtime.queue_container_event(
                    &pod,
                    &spec_c.name,
                    crate::events::FAILED_PRE_STOP_HOOK,
                    kubernetes_rs_common::resources::EventType::Warning,
                    "PreStopHook failed",
                );
            }
        });
        if tokio::time::timeout(budget, hook).await.is_err() {
            warn!("container {name}: preStop hook not completed in grace period {grace_period}s");
        }
        start.elapsed().as_secs() as i64
    }

    /// Kill the runtime pods of this name whose spec is gone (`killPod` with no
    /// `v1.Pod`): each running container is killed with `grace_period_seconds`
    /// by `killContainer`, preStop hook included, from the specs its
    /// annotations restore; the sandboxes are then stopped and removed. No-op
    /// if there is no sandbox. A failed kill leaves that pod's sandboxes for
    /// the next pass.
    ///
    /// A runtime pod is one UID (`GetPods`, kuberuntime_manager.go), so the
    /// pods that held this name are restored and killed independently.
    pub async fn stop_pod_with_grace_period(
        &self,
        namespace: &str,
        pod_name: &str,
        grace_period_seconds: i64,
    ) -> Result<()> {
        let mut cri = self.cri.clone();
        let filter = sandbox_filter_by_namespaced_name(namespace, pod_name, None);
        let mut pods: std::collections::HashMap<String, Vec<v1::PodSandbox>> = Default::default();
        for sandbox in cri.list_pod_sandbox(Some(filter)).await? {
            let uid = sandbox.metadata.as_ref().map(|m| m.uid.clone());
            pods.entry(uid.unwrap_or_default())
                .or_default()
                .push(sandbox);
        }
        futures::future::join_all(pods.iter().map(|(uid, sandboxes)| {
            self.kill_runtime_pod(namespace, pod_name, uid, sandboxes, grace_period_seconds)
        }))
        .await
        .into_iter()
        .collect()
    }

    /// One runtime pod of [`Self::stop_pod_with_grace_period`].
    async fn kill_runtime_pod(
        &self,
        namespace: &str,
        pod_name: &str,
        uid: &str,
        sandboxes: &[v1::PodSandbox],
        grace_period_seconds: i64,
    ) -> Result<()> {
        let mut cri = self.cri.clone();
        let mut running = Vec::new();
        for sandbox in sandboxes {
            // The specs come from the containers being killed, never from a
            // dead instance (`killContainer` restores by the container's ID).
            let filter = v1::ContainerFilter {
                pod_sandbox_id: sandbox.id.clone(),
                state: Some(v1::ContainerStateValue {
                    state: v1::ContainerState::ContainerRunning as i32,
                }),
                ..Default::default()
            };
            running.extend(cri.list_containers(Some(filter)).await?);
        }
        let pod = crate::labels::restore_pod_from_containers(namespace, pod_name, uid, &running)
            .map_err(|e| CriRuntimeError::KillPod {
                pod_uid: uid.to_string(),
                message: format!("failed to restore the pod from its containers: {e}"),
            })?;
        self.kill_containers_and_sandboxes(&pod, sandboxes, grace_period_seconds)
            .await?;
        for sandbox in sandboxes {
            cri.remove_pod_sandbox(&sandbox.id).await?;
        }
        Ok(())
    }

    // ---- Volume management (delegates to the attached VolumeManager) -------

    /// Reap the on-disk directories of pods that are gone. No-op when no
    /// [`VolumeManager`](crate::volumes::VolumeManager) is attached.
    pub fn cleanup_orphaned_pod_dirs(&self, live_pod_uids: &std::collections::HashSet<String>) {
        if let Some(volumes) = self.volumes.as_ref() {
            volumes.cleanup_orphaned_pod_dirs(live_pod_uids);
        }
    }

    /// Stop and remove every sandbox for `(namespace, name)`; removing a
    /// sandbox tears down its containers. Removes all matches (a pod can have a
    /// stale sandbox alongside a new one), so it is also a no-op when none
    /// exist.
    ///
    /// Namespace-scoped: a name-only selector here removed the sandboxes of
    /// same-named pods in *other* namespaces.
    pub async fn stop_and_remove_pod(&self, namespace: &str, pod_name: &str) -> Result<()> {
        let filter = sandbox_filter_by_namespaced_name(namespace, pod_name, None);
        self.stop_and_remove_matching(filter).await
    }

    /// Stop and remove every sandbox belonging to this exact pod (by UID).
    pub async fn stop_and_remove_pod_for(&self, pod: &Pod) -> Result<()> {
        let filter = sandbox_filter_by_uid(&self.pod_uid(pod), None);
        self.stop_and_remove_matching(filter).await
    }

    async fn stop_and_remove_matching(&self, filter: v1::PodSandboxFilter) -> Result<()> {
        let mut cri = self.cri.clone();
        for sb in cri.list_pod_sandbox(Some(filter)).await? {
            let _ = cri.stop_pod_sandbox(&sb.id).await;
            cri.remove_pod_sandbox(&sb.id).await?;
        }
        Ok(())
    }
}

/// The standard `kubernetes` master-Service env vars, in upstream order
/// (`pkg/kubelet/envvars/envvars.go` `FromServices` + `makeLinkVariables`).
///
/// The default Service is a single TCP port named `https`, so upstream emits
/// the `KUBERNETES_SERVICE_PORT_HTTPS` alias for it. The docker-link var names
/// embed the *actual* Service port and protocol (`KUBERNETES_PORT_<port>_TCP`),
/// never a hardcoded value, so a non-443 api-server gets correct names.
pub fn service_env_vars(host: &str, port: &str) -> Vec<(String, String)> {
    let tcp = format!("tcp://{host}:{port}");
    // Docker-link prefix mirrors makeLinkVariables' "%s_PORT_%d_%s": the actual
    // port and (TCP) protocol, so a non-443 api-server gets the right names.
    let pp = format!("KUBERNETES_PORT_{port}_TCP");
    vec![
        ("KUBERNETES_SERVICE_HOST".to_string(), host.to_string()),
        ("KUBERNETES_SERVICE_PORT".to_string(), port.to_string()),
        (
            "KUBERNETES_SERVICE_PORT_HTTPS".to_string(),
            port.to_string(),
        ),
        ("KUBERNETES_PORT".to_string(), tcp.clone()),
        (pp.clone(), tcp),
        (format!("{pp}_PROTO"), "tcp".to_string()),
        (format!("{pp}_PORT"), port.to_string()),
        (format!("{pp}_ADDR"), host.to_string()),
    ]
}

/// Format a CRI `VersionResponse` as the k8s `containerRuntimeVersion`
/// (`<runtime_name>://<runtime_version>`).
pub fn format_runtime_version(v: &v1::VersionResponse) -> String {
    format!("{}://{}", v.runtime_name, v.runtime_version)
}

/// Replace `Waiting { reason: "ContainerCreating" }` with
/// `Waiting { reason: "PodInitializing" }` for init container statuses.
///
/// Upstream `kubelet_pods.go convertToAPIContainerStatuses` (release-1.35,
/// line 2431-2433) sets the default waiting reason for **all** containers to
/// `PodInitializing` when the pod has init containers:
///
/// ```go
/// defaultWaitingState := v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: ContainerCreating}}
/// if hasInitContainers {
///     defaultWaitingState = v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: PodInitializing}}
/// }
/// ```
///
/// Containers **not yet reached** (because an earlier init container has not
/// succeeded) are never submitted to the CRI and therefore arrive here from
/// `statuses_for` with the synthesised `ContainerCreating` reason.  That
/// reason is wrong for them — the NC test "[sig-node] InitContainer
/// [NodeConformance] should not start app containers if init containers fail
/// on a RestartAlways pod" asserts `waiting.reason == "PodInitializing"` for
/// the second init container while the first is still failing/retrying.
///
/// The same replacement also covers the brief `ContainerCreated` CRI state
/// (a container that has been created but not yet started), which upstream
/// maps to `Waiting{}` with an *empty* reason rather than `ContainerCreating`.
pub fn fix_not_started_init_waiting_reason(statuses: &mut [ContainerStatus]) {
    for st in statuses {
        if let Some(ContainerState {
            waiting: Some(ContainerStateWaiting { reason, .. }),
            ..
        }) = &mut st.state
        {
            if reason.as_deref() == Some("ContainerCreating") {
                *reason = Some("PodInitializing".to_string());
            }
        }
    }
}

/// Readiness of an init container's status, per upstream prober_manager. A
/// plain (non-restartable) init container is Ready only once it has terminated
/// successfully (exit 0). A restartable init (sidecar) keeps its existing
/// running/probe-based readiness (`prior`).
pub fn init_container_ready(
    state: &Option<ContainerState>,
    restartable: bool,
    prior: bool,
) -> bool {
    if restartable {
        return prior;
    }
    matches!(state, Some(ContainerState { terminated: Some(ContainerStateTerminated { exit_code, .. }), .. }) if *exit_code == 0)
}

/// Map a `grpc.health.v1` ServingStatus code to probe success. Per the kubelet
/// grpc prober, only SERVING is healthy; NOT_SERVING / UNKNOWN / SERVICE_UNKNOWN
/// and an unreachable/errored server all fail.
pub fn grpc_status_healthy(status: i32) -> bool {
    status == tonic_health::pb::health_check_response::ServingStatus::Serving as i32
}

/// An exec probe passes iff the command completed with exit code 0 within
/// timeoutSeconds. `None` (the call timed out) fails — the command outran its
/// timeout, which the kubelet exec prober treats as a probe failure.
pub fn exec_probe_passed(exit_code: Option<i32>) -> bool {
    exit_code == Some(0)
}

/// `imageVolumePulls` (`kuberuntime_manager.go:1769`): the pull result of each
/// image volume by volume name. `imageVolumePullResult` is `{spec, err, msg}`;
/// the Rust `Result` carries the same, with the message in the error.
pub type ImageVolumePulls =
    std::collections::HashMap<String, std::result::Result<v1::ImageSpec, Arc<anyhow::Error>>>;

/// The error text upstream sees from `remoteImageService.PullImage`/`ImageStatus`:
/// the gRPC status message without the code (`cri-client/pkg/remote_image.go:208-211`).
fn pull_err_message(e: kubernetes_rs_cri::CriError) -> String {
    match e {
        kubernetes_rs_cri::CriError::Rpc { source, .. } => source.message().to_string(),
        other => other.to_string(),
    }
}

/// Port of `toKubeContainerImageVolumes` (`kuberuntime_manager.go:1778-1810`):
/// the image volumes of one container's `volumeMounts`. A volume the
/// container does not mount is left out; if any mounted volume failed to
/// pull, the container fails with the last such error.
///
/// Not ported: the `FailedToCreateContainer` event and `SyncResult.Fail`
/// (`:1792-1800`, `:1804-1806`): the returned error reaches the kubelet's
/// container-start failure path, which records the waiting reason.
pub fn to_kube_container_image_volumes(
    pulls: &ImageVolumePulls,
    container: &Container,
) -> anyhow::Result<std::collections::HashMap<String, v1::ImageSpec>> {
    let mut image_volumes = std::collections::HashMap::new();
    if pulls.is_empty() {
        return Ok(image_volumes);
    }
    let mut last_err: Option<anyhow::Error> = None;
    for vm in container.volume_mounts.iter().flatten() {
        match pulls.get(&vm.name) {
            None => continue,
            Some(Err(e)) => {
                // `anyhow::Error` is not `Clone`: rebuild it, keeping the typed
                // `ErrImageNeverPull` the kubelet maps to a waiting reason.
                last_err = Some(
                    if let Some(never) = e.downcast_ref::<crate::lifecycle::ImageNeverPullError>() {
                        anyhow::Error::new(never.clone())
                    } else if let Some(img) =
                        e.downcast_ref::<crate::image_manager::ImageManagerError>()
                    {
                        anyhow::Error::new(img.clone())
                    } else {
                        anyhow::anyhow!("{e:#}")
                    },
                );
            }
            Some(Ok(spec)) => {
                image_volumes.insert(vm.name.clone(), spec.clone());
            }
        }
    }
    match last_err {
        Some(e) => Err(e),
        None => Ok(image_volumes),
    }
}

/// Create the host-side directory for every subPath mount in `cfg` before the
/// runtime bind-mounts it.
///
/// Port of the subPath branch of upstream `makeMounts`
/// (`pkg/kubelet/kubelet_pods.go:338-358`). A subPath mount's `host_path` is
/// `join(volume_root, sub_path)`; when that directory does not exist yet — the
/// normal case for an emptyDir — the bind-mount fails outright, so upstream
/// creates it first, deliberately with the **volume root's** mode so an fsGroup
/// pod does not end up with a `0750` directory it cannot write.
///
/// Any mount whose `host_path` is exactly a volume root has no subPath and is
/// skipped. The `starts_with` check is the containment guard corresponding to
/// upstream's "make extra care not to escape the volume" (`SafeMakeDir`);
/// `..` has already been rejected during resolution.
pub fn create_sub_path_dirs(
    container_name: &str,
    host_paths: &std::collections::HashMap<String, String>,
    cfg: &v1::ContainerConfig,
) {
    use std::os::unix::fs::PermissionsExt;

    for mount in &cfg.mounts {
        let Some(root) = host_paths
            .values()
            .filter(|root| {
                // An image volume's `GetPath` is empty (`image.go:83`): it is
                // no volume root, and every absolute path would match it.
                !root.is_empty()
                    && mount.host_path.len() > root.len()
                    && mount.host_path.starts_with(*root)
                    && mount.host_path.as_bytes()[root.len()] == b'/'
            })
            // Longest matching root wins, so nested volume roots resolve to the
            // most specific one.
            .max_by_key(|root| root.len())
        else {
            continue;
        };

        if Path::new(&mount.host_path).exists() {
            continue;
        }

        // Inherit the volume root's mode, as upstream's `GetMode(volumePath)` does.
        let perm = std::fs::metadata(root).map(|m| m.permissions().mode() & 0o7777);
        if let Err(e) = std::fs::create_dir_all(&mount.host_path) {
            warn!(
                "container {container_name}: failed to create subPath directory {}: {e}",
                mount.host_path
            );
            continue;
        }
        if let Ok(mode) = perm {
            if let Err(e) =
                std::fs::set_permissions(&mount.host_path, std::fs::Permissions::from_mode(mode))
            {
                warn!(
                    "container {container_name}: failed to set mode {mode:o} on subPath directory {}: {e}",
                    mount.host_path
                );
            }
        }
    }
}

#[async_trait::async_trait]
impl crate::allocation::actuation::ContainerResizer for CriContainerRuntime {
    async fn update_container_resources(
        &self,
        pod: &Pod,
        container: &Container,
        container_id: Option<&str>,
    ) -> std::result::Result<(), String> {
        CriContainerRuntime::update_container_resources(self, pod, container, container_id)
            .await
            .map_err(|e| e.to_string())
    }

    async fn kill_container_for_resize(
        &self,
        pod: &Pod,
        container_name: &str,
        container_id: Option<&str>,
    ) -> std::result::Result<(), String> {
        CriContainerRuntime::kill_container_for_resize(self, pod, container_name, container_id)
            .await
    }

    async fn container_memory_usage(
        &self,
        pod: &Pod,
    ) -> std::result::Result<std::collections::HashMap<String, u64>, String> {
        CriContainerRuntime::container_memory_usage(self, pod)
            .await
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod termination_ordering_tests {
    use super::*;

    fn pod_with_sidecars() -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {
                "initContainers": [
                    {"name": "side-a", "image": "i", "restartPolicy": "Always"},
                    {"name": "side-b", "image": "i", "restartPolicy": "Always"}
                ],
                "containers": [{"name": "main", "image": "i"}]
            }
        }))
        .unwrap()
    }

    fn running(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn sidecars_wait_for_main_then_for_the_later_sidecar() {
        // newTerminationOrdering: side-b (declared last) waits for `main`;
        // side-a waits for `main` and for side-b.
        let to = std::sync::Arc::new(TerminationOrdering::new(
            &pod_with_sidecars(),
            &running(&["main", "side-a", "side-b"]),
        ));
        let waiting_b = {
            let to = to.clone();
            tokio::spawn(async move { to.wait_for_turn("side-b", 60).await })
        };
        let waiting_a = {
            let to = to.clone();
            tokio::spawn(async move { to.wait_for_turn("side-a", 60).await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting_b.is_finished() && !waiting_a.is_finished());

        to.container_terminated("main");
        waiting_b.await.unwrap();
        tokio::task::yield_now().await;
        assert!(!waiting_a.is_finished(), "side-a still waits for side-b");
        to.container_terminated("side-b");
        waiting_a.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_container_that_is_not_running_never_blocks_a_sidecar() {
        let to = TerminationOrdering::new(&pod_with_sidecars(), &running(&["side-a", "side-b"]));
        // `main` is not running: pre-closed, so side-b does not wait for it.
        assert_eq!(to.wait_for_turn("side-b", 60).await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_ends_when_the_grace_period_does() {
        let to = TerminationOrdering::new(&pod_with_sidecars(), &running(&["main", "side-b"]));
        // `main` never terminates: side-b gives up after the grace period.
        assert_eq!(to.wait_for_turn("side-b", 3).await, 3);
        // No grace period, no wait.
        assert_eq!(to.wait_for_turn("side-b", 0).await, 0);
    }
}
