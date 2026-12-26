//! `PodStartupLatencyTracker`: the key moments of a pod's startup, for the
//! startup latency SLI.
//!
//! Upstream: `pkg/kubelet/util/pod_startup_latency_tracker.go` (release-1.35).
//! `RecordInitContainerStarted` / `RecordInitContainerFinished` have no caller
//! upstream in 1.35 either.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex, Once, PoisonError};

use chrono::{DateTime, TimeDelta, Utc};
use kubernetes_rs_common::observability::register_tracked;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_kubelet_runtime::image_manager::PodPullingTimeRecorder;
use prometheus::{Gauge, HistogramOpts, HistogramVec, Opts};

/// `podStartupDurationBuckets` (pkg/kubelet/metrics/metrics.go:190).
const POD_STARTUP_DURATION_BUCKETS: &[f64] = &[
    0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 20.0, 30.0, 45.0, 60.0, 120.0, 180.0, 240.0,
    300.0, 360.0, 480.0, 600.0, 900.0, 1200.0, 1800.0, 2700.0, 3600.0,
];

/// `PodStartSLIDuration`, `PodStartTotalDuration` and
/// `FirstNetworkPodStartSLIDuration` (metrics.go:262-311).
#[derive(Clone)]
pub struct PodStartupMetrics {
    pub sli_duration: HistogramVec,
    pub total_duration: HistogramVec,
    pub first_network_pod_sli_duration: Gauge,
}

impl Default for PodStartupMetrics {
    fn default() -> Self {
        let histogram = |name: &str, help: &str| {
            HistogramVec::new(
                HistogramOpts::new(name, help)
                    .subsystem("kubelet")
                    .buckets(POD_STARTUP_DURATION_BUCKETS.to_vec()),
                &[],
            )
            .expect("static metric opts are valid")
        };
        Self {
            sli_duration: histogram(
                "pod_start_sli_duration_seconds",
                "[ALPHA] Duration in seconds to start a pod, excluding time to pull images and run init containers, measured from pod creation timestamp to when all its containers are reported as started and observed via watch",
            ),
            total_duration: histogram(
                "pod_start_total_duration_seconds",
                "[ALPHA] Duration in seconds to start a pod since creation, including time to pull images and run init containers, measured from pod creation timestamp to when all its containers are reported as started and observed via watch",
            ),
            first_network_pod_sli_duration: Gauge::with_opts(
                Opts::new(
                    "first_network_pod_start_sli_duration_seconds",
                    "[INTERNAL] Duration in seconds to start the first network pod, excluding time to pull images and run init containers, measured from pod creation timestamp to when all its containers are reported as started and observed via watch",
                )
                .subsystem("kubelet"),
            )
            .expect("static metric opts are valid"),
        }
    }
}

/// The package-level metric vars.
static METRICS: LazyLock<PodStartupMetrics> = LazyLock::new(PodStartupMetrics::default);
static REGISTER: Once = Once::new();

/// An image pull that has finished.
#[derive(Debug, Clone, Copy)]
pub struct ImagePullSession {
    pub start: DateTime<Utc>,
    pub end: Option<DateTime<Utc>>,
}

#[derive(Default)]
struct PerPodState {
    image_pull_sessions: Vec<ImagePullSession>,
    /// Starts of the pulls still running, oldest first.
    image_pull_sessions_starts: VecDeque<DateTime<Utc>>,
    total_init_container_runtime: TimeDelta,
    current_init_container_start: Option<DateTime<Utc>>,
    /// First time the pod's status showed all containers running.
    observed_running_time: Option<DateTime<Utc>>,
    metric_recorded: bool,
}

#[derive(Default)]
struct State {
    pods: HashMap<String, PerPodState>,
    /// Pods excluded from the SLI as unschedulable; never re-added.
    excluded_pods: HashSet<String>,
    first_network_pod_seen: bool,
}

type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub struct PodStartupLatencyTracker {
    state: Mutex<State>,
    clock: Clock,
    metrics: PodStartupMetrics,
}

impl Default for PodStartupLatencyTracker {
    /// `NewPodStartupLatencyTracker`, on the registered metrics.
    fn default() -> Self {
        REGISTER.call_once(|| {
            let registry = prometheus::default_registry();
            let _ = register_tracked(registry, &METRICS.sli_duration);
            let _ = register_tracked(registry, &METRICS.total_duration);
            let _ = register_tracked(registry, &METRICS.first_network_pod_sli_duration);
        });
        Self::new(METRICS.clone(), Arc::new(Utc::now))
    }
}

impl PodStartupLatencyTracker {
    pub fn new(metrics: PodStartupMetrics, clock: Clock) -> Self {
        Self {
            state: Mutex::default(),
            clock,
            metrics,
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One pod from the cluster-wide watch: observed if the apiserver source
    /// would deliver it to this kubelet. Returns whether it did.
    ///
    /// `NewSourceApiserver` (pkg/kubelet/config/apiserver.go) lists and watches
    /// with the field selector `spec.nodeName=<node>`, so upstream never
    /// observes an unbound pod. There is no static-pod check here:
    /// `podStorage.merge` (config/config.go:246-251) sets the source
    /// annotation to `api` before `IsStaticPod`, so a mirror pod is observed
    /// like any other, and static pods' own sources do not come through here.
    pub fn observe_api_source_pod(&self, pod: &Pod, node_name: &str, when: DateTime<Utc>) -> bool {
        let on_node = pod.spec.as_ref().and_then(|s| s.node_name.as_deref()) == Some(node_name);
        if on_node {
            self.observed_pod_on_watch(pod, when);
        }
        on_node
    }

    /// `ObservedPodOnWatch`: the apiserver source delivered `pod` at `when`.
    pub fn observed_pod_on_watch(&self, pod: &Pod, when: DateTime<Utc>) {
        let mut guard = self.state();
        let state = &mut *guard;
        let uid = pod.metadata.uid.as_str();
        let status = pod.status.as_ref();

        // A terminal pod's startup no longer needs tracking.
        if matches!(
            status.and_then(|s| s.phase.as_ref()),
            Some(Phase::Failed | Phase::Succeeded)
        ) {
            state.pods.remove(uid);
            return;
        }

        if !state.pods.contains_key(uid) {
            if state.excluded_pods.contains(uid) {
                return;
            }
            // A pod with a start time was running before we saw it.
            if status.and_then(|s| s.start_time).is_none() {
                if is_pod_unschedulable(pod) {
                    state.excluded_pods.insert(uid.to_string());
                } else {
                    state.pods.insert(uid.to_string(), PerPodState::default());
                }
            }
            return;
        }

        if is_pod_unschedulable(pod) {
            state.pods.remove(uid);
            state.excluded_pods.insert(uid.to_string());
            return;
        }

        let Some(pod_state) = state.pods.get_mut(uid) else {
            return;
        };
        if pod_state.observed_running_time.is_none()
            || pod_state.metric_recorded
            || !has_pod_started_slo(pod)
        {
            return;
        }

        let starting = when - pod.metadata.creation_timestamp.unwrap_or(when);
        let pulling = calculate_image_pulling_time(&pod_state.image_pull_sessions);
        let init = pod_state.total_init_container_runtime;
        let slo = starting - pulling - init;
        let stateful = is_stateful_pod(pod);
        tracing::info!(
            pod = %format!("{}/{}", pod.metadata.namespace.as_deref().unwrap_or("default"), pod.metadata.name),
            pod_start_slo_duration = seconds(slo),
            pod_start_e2e_duration = seconds(starting),
            total_images_pulling_time = seconds(pulling),
            total_init_container_runtime = seconds(init),
            is_stateful_pod = stateful,
            "Observed pod startup duration"
        );

        self.metrics
            .total_duration
            .with_label_values(&[] as &[&str])
            .observe(seconds(starting));
        if !stateful {
            self.metrics
                .sli_duration
                .with_label_values(&[] as &[&str])
                .observe(seconds(slo));
            // The first pod with its own network shows CNI plugin problems.
            let host_network = pod.spec.as_ref().and_then(|s| s.host_network) == Some(true);
            if !host_network && !state.first_network_pod_seen {
                self.metrics
                    .first_network_pod_sli_duration
                    .set(seconds(slo));
                state.first_network_pod_seen = true;
            }
        }
        pod_state.metric_recorded = true;
    }

    pub fn record_init_container_started(&self, uid: &str, started_at: DateTime<Utc>) {
        if let Some(pod) = self.state().pods.get_mut(uid) {
            pod.current_init_container_start = Some(started_at);
        }
    }

    pub fn record_init_container_finished(&self, uid: &str, finished_at: DateTime<Utc>) {
        if let Some(pod) = self.state().pods.get_mut(uid) {
            if let Some(start) = pod.current_init_container_start.take() {
                let duration = finished_at - start;
                if duration > TimeDelta::zero() {
                    pod.total_init_container_runtime += duration;
                }
            }
        }
    }

    /// `RecordStatusUpdated`: `pod` is the object a status write returned.
    pub fn record_status_updated(&self, pod: &Pod) {
        let mut state = self.state();
        let Some(pod_state) = state.pods.get_mut(&pod.metadata.uid) else {
            return;
        };
        if pod_state.metric_recorded || pod_state.observed_running_time.is_some() {
            return;
        }
        if has_pod_started_slo(pod) {
            pod_state.observed_running_time = Some((self.clock)());
        }
    }

    /// `DeletePodStartupState`.
    pub fn delete_pod_startup_state(&self, uid: &str) {
        let mut state = self.state();
        state.pods.remove(uid);
        state.excluded_pods.remove(uid);
    }

    /// The number of pods being tracked (test/diagnostic accessor).
    pub fn tracked_pods(&self) -> usize {
        self.state().pods.len()
    }
}

impl PodPullingTimeRecorder for PodStartupLatencyTracker {
    fn record_image_started_pulling(&self, uid: &str) {
        let now = (self.clock)();
        if let Some(pod) = self.state().pods.get_mut(uid) {
            pod.image_pull_sessions_starts.push_back(now);
        }
    }

    /// Completes the oldest running pull, if there is one.
    fn record_image_finished_pulling(&self, uid: &str) {
        let now = (self.clock)();
        if let Some(pod) = self.state().pods.get_mut(uid) {
            if let Some(start) = pod.image_pull_sessions_starts.pop_front() {
                pod.image_pull_sessions.push(ImagePullSession {
                    start,
                    end: Some(now),
                });
            }
        }
    }
}

fn seconds(duration: TimeDelta) -> f64 {
    duration
        .num_nanoseconds()
        .map_or(duration.num_seconds() as f64, |n| n as f64 / 1e9)
}

/// `calculateImagePullingTime`: the time spent pulling, overlaps counted once.
pub fn calculate_image_pulling_time(sessions: &[ImagePullSession]) -> TimeDelta {
    let mut total = TimeDelta::zero();
    let mut current_end: Option<DateTime<Utc>> = None;
    for session in sessions {
        let Some(end) = session.end else {
            continue;
        };
        match current_end {
            Some(covered) if session.start <= covered => {
                if end > covered {
                    total += end - covered;
                    current_end = Some(end);
                }
            }
            _ => {
                total += end - session.start;
                current_end = Some(end);
            }
        }
    }
    total
}

/// `hasPodStartedSLO`: each container is running.
fn has_pod_started_slo(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.container_statuses.as_deref())
        .unwrap_or_default()
        .iter()
        .all(|cs| {
            cs.state
                .as_ref()
                .and_then(|s| s.running.as_ref())
                .is_some_and(|r| r.started_at.is_some())
        })
}

/// `isStatefulPod`: mounts a volume that is not one of the ephemeral sources.
pub fn is_stateful_pod(pod: &Pod) -> bool {
    pod.spec
        .as_ref()
        .and_then(|s| s.volumes.as_deref())
        .unwrap_or_default()
        .iter()
        .any(|v| {
            v.secret.is_none()
                && v.config_map.is_none()
                && v.downward_api.is_none()
                && v.empty_dir.is_none()
                && v.projected.is_none()
        })
}

/// `isPodUnschedulable`: `PodScheduled` is `False`.
fn is_pod_unschedulable(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_deref())
        .unwrap_or_default()
        .iter()
        .any(|c| c.condition_type == "PodScheduled" && c.status == "False")
}
