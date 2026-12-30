//! Out of Resource (OOR) Handling
//!
//! Implements kubelet eviction logic for managing node resource exhaustion.
//! When the node runs low on memory or disk space, the kubelet must evict pods
//! to prevent node failure and maintain system stability.
//!
//! Key concepts:
//! - **Eviction Signals**: Memory pressure, disk pressure, PID pressure
//! - **Eviction Thresholds**: Soft and hard thresholds for triggering eviction
//! - **QoS-based Eviction**: Pods are evicted in priority order (BestEffort → Burstable → Guaranteed)
//! - **Resource Usage Ordering**: Within a QoS class, evict based on resource consumption
//!
//! ## Upstream parity references
//!
//! This module mirrors the logic in upstream Kubernetes at:
//! - `pkg/kubelet/eviction/eviction_manager.go::synchronize` — transition-period gate.
//! - `pkg/kubelet/eviction/helpers.go::thresholdsFirstObservedAt`, `nodeConditions`.
//! - `cmd/kubelet/app/options/options.go` — `--eviction-hard`, `--eviction-soft`,
//!   `--eviction-minimum-reclaim`, `--eviction-pressure-transition-period` flags.
//! - `google/cadvisor/fs/fs.go::GetFsInfoForPath` — filesystem stats via `statfs`.

use crate::lifecycle_predicate::PodAdmitResult;
use crate::pidlimit::RlimitStats;
use anyhow::{anyhow, Result};
use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::qos::get_pod_qos;
use kubernetes_rs_common::quantity::{Format, Quantity};
use kubernetes_rs_common::quota::{pod_limits, pod_requests};
use kubernetes_rs_common::resources::{Node, NodeCondition, Pod, Taint};
use kubernetes_rs_common::taints::{comparison_operators_enabled, toleration_tolerates_taint};
use kubernetes_rs_common::types::Phase;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime};

use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, Opts};
use tracing::{debug, info, warn};

/// `scheduling.SystemCriticalPriority` = 2 * HighestUserDefinablePriority.
/// Ported from `pkg/apis/scheduling/types.go:32`.
pub const SYSTEM_CRITICAL_PRIORITY: i32 = 2_000_000_000;

/// Mirrors `kubelettypes.IsCriticalPod`
/// (`pkg/kubelet/types/pod_update.go:160-173`): a static pod (config source
/// annotation present and != "api", `IsStaticPod` :144), a mirror pod
/// (`IsMirrorPod` :136) or a pod with priority >= SystemCriticalPriority
/// (`IsCriticalPodBasedOnPriority` :188) is critical.
pub fn is_critical_pod(pod: &Pod) -> bool {
    let ann = pod.metadata.annotations.as_ref();
    if ann
        .and_then(|a| a.get("kubernetes.io/config.source"))
        .is_some_and(|src| src != "api")
    {
        return true;
    }
    if ann.is_some_and(|a| a.contains_key("kubernetes.io/config.mirror")) {
        return true;
    }
    pod.spec
        .as_ref()
        .and_then(|s| s.priority)
        .is_some_and(|p| p >= SYSTEM_CRITICAL_PRIORITY)
}

/// Eviction signals that can trigger pod eviction
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EvictionSignal {
    /// Available memory below threshold
    MemoryAvailable,
    /// Memory left to the pods cgroup below threshold
    /// (`SignalAllocatableMemoryAvailable`, api/types.go:54)
    AllocatableMemoryAvailable,
    /// Available disk space below threshold (nodefs)
    NodeFsAvailable,
    /// Available inodes below threshold (nodefs)
    NodeFsInodesFree,
    /// Available disk space below threshold (imagefs)
    ImageFsAvailable,
    /// Available inodes below threshold (imagefs)
    ImageFsInodesFree,
    /// Available PIDs below threshold
    PidAvailable,
}

impl EvictionSignal {
    /// Parse the upstream signal name (e.g. `memory.available`).
    pub fn from_upstream_name(name: &str) -> Option<Self> {
        match name {
            "memory.available" => Some(Self::MemoryAvailable),
            "allocatableMemory.available" => Some(Self::AllocatableMemoryAvailable),
            "nodefs.available" => Some(Self::NodeFsAvailable),
            "nodefs.inodesFree" => Some(Self::NodeFsInodesFree),
            "imagefs.available" => Some(Self::ImageFsAvailable),
            "imagefs.inodesFree" => Some(Self::ImageFsInodesFree),
            "pid.available" => Some(Self::PidAvailable),
            _ => None,
        }
    }

    /// The upstream `evictionapi.Signal` string.
    pub fn upstream_name(self) -> &'static str {
        match self {
            Self::MemoryAvailable => "memory.available",
            Self::AllocatableMemoryAvailable => "allocatableMemory.available",
            Self::NodeFsAvailable => "nodefs.available",
            Self::NodeFsInodesFree => "nodefs.inodesFree",
            Self::ImageFsAvailable => "imagefs.available",
            Self::ImageFsInodesFree => "imagefs.inodesFree",
            Self::PidAvailable => "pid.available",
        }
    }
}

/// Eviction threshold configuration
#[derive(Debug, Clone)]
pub struct EvictionThreshold {
    /// The signal to monitor
    pub signal: EvictionSignal,
    /// Hard threshold (immediate eviction)
    pub hard: Option<EvictionValue>,
    /// Soft threshold (eviction after grace period)
    pub soft: Option<EvictionValue>,
    /// Grace period for soft thresholds
    pub grace_period: Option<Duration>,
}

/// Eviction threshold value (percentage or absolute)
#[derive(Debug, Clone)]
pub enum EvictionValue {
    /// Percentage threshold (e.g., 10.0 means evict when less than 10% available)
    Percentage(f64),
    /// Absolute threshold, the parsed `resource.Quantity` verbatim
    /// (`ThresholdValue.Quantity`, eviction/api/types.go): `0.1Ki` is 102.4.
    Absolute(Quantity),
}

impl EvictionValue {
    /// An absolute threshold of a whole number of bytes (or inodes, or PIDs).
    pub fn bytes(n: u64) -> Self {
        let n = i64::try_from(n).unwrap_or(i64::MAX);
        Self::Absolute(Quantity::from_value(n, Format::BinarySI))
    }

    /// `evictionapi.GetThresholdQuantity` (eviction/api/types.go): an explicit
    /// quantity verbatim, else `int64(float64(capacity) * float64(fraction))`.
    pub fn threshold_quantity(&self, capacity: i64) -> Quantity {
        match self {
            Self::Absolute(quantity) => *quantity,
            Self::Percentage(pct) => {
                // `parsePercentage` (eviction/helpers.go) rounds to float32 and
                // divides by 100 in float32; we store the whole percent.
                let fraction = f64::from(*pct as f32 / 100.0_f32);
                let bytes = (capacity as f64 * fraction) as i64;
                Quantity::from_value(bytes, Format::BinarySI)
            }
        }
    }
}

/// Quantities compare by value (`Quantity.Cmp`), not by representation.
impl PartialEq for EvictionValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Percentage(a), Self::Percentage(b)) => a == b,
            (Self::Absolute(a), Self::Absolute(b)) => a.cmp_value(b) == std::cmp::Ordering::Equal,
            _ => false,
        }
    }
}

/// QoS class for pod eviction priority.
///
/// Re-exported from [`kubernetes_rs_common::qos`], the single port of upstream
/// `ComputePodQOS` — eviction ordering must use the same class the api-server
/// published and the kubelet posts back in `status.qosClass`.
pub use kubernetes_rs_common::qos::QoSClass;

/// `metrics.Evictions` and `metrics.EvictionStatsAge`
/// (`pkg/kubelet/metrics/metrics.go`), ALPHA, on the default registry from
/// their first use.
static EVICTIONS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let counter = IntCounterVec::new(
        Opts::new(
            "kubelet_evictions",
            "[ALPHA] Cumulative number of pod evictions by eviction signal",
        ),
        &["eviction_signal"],
    )
    .expect("static metric opts are valid");
    let _ = prometheus::default_registry().register(Box::new(counter.clone()));
    counter
});

static EVICTION_STATS_AGE: LazyLock<HistogramVec> = LazyLock::new(|| {
    let histogram = HistogramVec::new(
        HistogramOpts::new(
            "kubelet_eviction_stats_age_seconds",
            "[ALPHA] Time between when stats are collected, and when pod is evicted based on \
             those stats by eviction signal",
        ),
        &["eviction_signal"],
    )
    .expect("static metric opts are valid");
    let _ = prometheus::default_registry().register(Box::new(histogram.clone()));
    histogram
});

/// `metrics.Evictions.WithLabelValues(signal).Inc()`.
pub fn record_eviction(signal: &str) {
    EVICTIONS.with_label_values(&[signal]).inc();
}

/// When each signal's statistics were collected (`signalObservation.time`,
/// helpers.go). A signal without an entry has the zero time.
pub type ObservationTimes = HashMap<EvictionSignal, SystemTime>;

/// `metrics.EvictionStatsAge.WithLabelValues(signal).Observe(
/// metrics.SinceInSeconds(timeObserved))` (eviction_manager.go:416).
pub fn observe_eviction_stats_age(signal: EvictionSignal, observed_at: SystemTime) {
    let age = observed_at.elapsed().unwrap_or_default();
    EVICTION_STATS_AGE
        .with_label_values(&[signal.upstream_name()])
        .observe(age.as_secs_f64());
}

/// Resource statistics for a node. As in `makeSignalObservations`
/// (helpers.go), an observation exists only with both of its values.
#[derive(Debug, Clone)]
pub struct NodeStats {
    /// `(available, capacity)` memory in bytes (`memory.available`).
    pub memory: Option<(u64, u64)>,
    /// The node filesystem (`nodefs.*`).
    pub nodefs: Option<FsUsage>,
    /// `(pid.available, capacity)` from the node rlimit, `None` without both a
    /// task limit and a task count. Signed: the count can exceed the limit.
    pub pid: Option<(i64, i64)>,
    /// The runtime's image filesystem (`Summary.Node.Runtime.ImageFs`),
    /// whether or not it is dedicated (helpers.go:886-902). Without a runtime
    /// report it is `None` and the `imagefs.*` signals are not observed.
    pub imagefs: Option<FsUsage>,
    /// `(available, capacity)` of the pods cgroup (the "pods" system
    /// container, helpers.go:859-868), `None` when it has no memory limit.
    pub allocatable_memory: Option<(u64, u64)>,
}

/// One filesystem's two observations, each `(available, capacity)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FsUsage {
    pub bytes: Option<(u64, u64)>,
    pub inodes: Option<(u64, u64)>,
}

impl FsUsage {
    /// Pair the fields of a `statsapi.FsStats`: `AvailableBytes` with
    /// `CapacityBytes`, `InodesFree` with `Inodes`.
    pub fn new(
        available_bytes: Option<u64>,
        capacity_bytes: Option<u64>,
        inodes_free: Option<u64>,
        inodes: Option<u64>,
    ) -> Self {
        Self {
            bytes: available_bytes.zip(capacity_bytes),
            inodes: inodes_free.zip(inodes),
        }
    }
}

/// What the eviction manager's `statsFunc` knows about a pod
/// (`statsapi.PodStats`, the fields eviction reads).
#[derive(Debug, Clone, Default)]
pub struct PodStats {
    /// The pod's memory working set.
    pub memory_working_set_bytes: u64,
    /// `podStats.Memory != nil`: the working set above was reported, so its 0
    /// is a measurement.
    pub memory_reported: bool,
    pub process_count: u64,
    pub containers: Vec<ContainerDiskUsage>,
    /// Usage per ephemeral (not PVC backed) volume name.
    pub volumes: HashMap<String, VolumeUsage>,
}

/// `podStats.Memory != nil`: the sandbox reports memory, or the runtime reports
/// stats for a container. `makeContainerStats` gives every such container a
/// `Memory`, with or without a CRI memory reading (cri_stats_provider.go:750),
/// and `addPodCPUMemoryStats` sums those into the pod's (`:656-673`).
pub fn pod_memory_reported(sandbox_memory: Option<u64>, containers: &[ContainerDiskUsage]) -> bool {
    sandbox_memory.is_some() || containers.iter().any(|c| c.reported)
}

/// One volume's `FsStats`.
#[derive(Debug, Clone, Copy, Default)]
pub struct VolumeUsage {
    pub used_bytes: u64,
    pub inodes_used: u64,
}

/// Upstream default for `--eviction-pressure-transition-period`.
pub const DEFAULT_TRANSITION_PERIOD: Duration = Duration::from_secs(5 * 60);

/// Resolve the eviction pressure transition period.
///
/// Upstream feeds `kubeCfg.EvictionPressureTransitionPeriod.Duration` into
/// `eviction.Config.PressureTransitionPeriod` (pkg/kubelet/kubelet.go:527).
/// The config-file value is the base (default 5m when unset/zero,
/// pkg/kubelet/apis/config/v1beta1/defaults.go:236-237) and an explicit
/// `--eviction-pressure-transition-period` flag wins over it
/// (cmd/kubelet/app/server.go `kubeletConfigFlagPrecedence`).
pub fn resolve_transition_period(
    flag: Option<&str>,
    config: Option<&crate::config::KubeletConfiguration>,
) -> anyhow::Result<Duration> {
    if let Some(raw) = flag {
        return parse_duration(raw).ok_or_else(|| {
            anyhow::anyhow!("invalid --eviction-pressure-transition-period: '{}'", raw)
        });
    }
    Ok(config
        .map(|c| c.effective_eviction_pressure_transition_period())
        .unwrap_or(DEFAULT_TRANSITION_PERIOD))
}

/// Upstream `immediateEvictionGracePeriodSeconds` (eviction_manager.go:62).
pub const IMMEDIATE_EVICTION_GRACE_PERIOD_SECONDS: i64 = 1;

/// Minimum interval between repeat "still under pressure" log lines.
const PRESSURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Eviction manager for handling out-of-resource situations
pub struct EvictionManager {
    /// Eviction thresholds configuration
    pub thresholds: Vec<EvictionThreshold>,
    /// Last time soft thresholds were exceeded (for grace period tracking)
    pub soft_threshold_exceeded: HashMap<EvictionSignal, Instant>,
    /// Last time each hard signal was observed exceeded. Used to enforce
    /// the `EvictionPressureTransitionPeriod`: a signal stays in the active
    /// set until `transition_period` has elapsed since this timestamp.
    /// Mirrors upstream `lastObservations` in `eviction_manager.go`.
    pub last_observed_at: HashMap<EvictionSignal, Instant>,
    /// `--eviction-pressure-transition-period`
    pub transition_period: Duration,
    /// `--eviction-max-pod-grace-period` (upstream `Config.MaxPodGracePeriodSeconds`,
    /// kubelet.go:528). Cap on the kill grace period for soft thresholds.
    pub max_pod_grace_period_seconds: i64,
    /// Signals currently active because of a hard threshold (upstream
    /// `isHardEvictionThreshold`: grace period 0).
    pub hard_pressure_signals: HashSet<EvictionSignal>,
    /// `MinReclaim` per signal (`--eviction-minimum-reclaim`).
    pub minimum_reclaim: HashMap<EvictionSignal, EvictionValue>,
    /// Upstream `m.thresholdsMet` as `(signal, is_hard)`: the thresholds met
    /// with their grace period on the last pass. They stay met until
    /// `MinReclaim` is satisfied too.
    thresholds_met: HashSet<(EvictionSignal, bool)>,
    /// Signals of `thresholds_met` that may drive eviction this pass.
    eviction_signals: Vec<EvictionSignal>,
    /// `lastObservations`: each signal observed in the previous pass, with
    /// its collection time.
    last_observations: HashMap<EvictionSignal, Option<SystemTime>>,
    /// The previously reported set of active hard-pressure signals.
    pub last_pressure_signals: HashSet<EvictionSignal>,
    /// When `last_pressure_signals` last transitioned.
    pub last_pressure_change: Option<Instant>,
    /// Last time we emitted a "still under pressure" info! line.
    pub last_pressure_log: Option<Instant>,
}

/// `eviction.Reason` (helpers.go:44).
const EVICTION_REASON: &str = "Evicted";

/// Default upstream-equivalent thresholds.
/// Matches upstream `cmd/kubelet/app/options/options.go` defaults:
/// `memory.available<100Mi`, `nodefs.available<10%`, `nodefs.inodesFree<5%`,
/// `imagefs.available<15%`, `imagefs.inodesFree<5%`.
fn default_thresholds() -> Vec<EvictionThreshold> {
    vec![
        EvictionThreshold {
            signal: EvictionSignal::MemoryAvailable,
            hard: Some(EvictionValue::bytes(100 * 1024 * 1024)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::NodeFsAvailable,
            hard: Some(EvictionValue::Percentage(10.0)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::NodeFsInodesFree,
            hard: Some(EvictionValue::Percentage(5.0)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::ImageFsAvailable,
            hard: Some(EvictionValue::Percentage(15.0)),
            soft: None,
            grace_period: None,
        },
        EvictionThreshold {
            signal: EvictionSignal::ImageFsInodesFree,
            hard: Some(EvictionValue::Percentage(5.0)),
            soft: None,
            grace_period: None,
        },
    ]
}

impl EvictionManager {
    /// Create a new eviction manager with upstream-default thresholds.
    pub fn new() -> Self {
        Self::with_config(default_thresholds(), DEFAULT_TRANSITION_PERIOD)
    }

    /// Create with the given thresholds and transition period.
    ///
    /// An empty `thresholds` vec disables the eviction subsystem entirely:
    /// `check_eviction_needed` will return an empty signal set and emit no
    /// node-condition mutations beyond clearing existing pressure conditions.
    pub fn with_config(thresholds: Vec<EvictionThreshold>, transition_period: Duration) -> Self {
        Self {
            thresholds,
            soft_threshold_exceeded: HashMap::new(),
            last_observed_at: HashMap::new(),
            transition_period,
            max_pod_grace_period_seconds: 0,
            hard_pressure_signals: HashSet::new(),
            minimum_reclaim: HashMap::new(),
            thresholds_met: HashSet::new(),
            eviction_signals: Vec::new(),
            last_observations: HashMap::new(),
            last_pressure_signals: HashSet::new(),
            last_pressure_change: None,
            last_pressure_log: None,
        }
    }

    /// Set `MaxPodGracePeriodSeconds` (`--eviction-max-pod-grace-period`).
    pub fn with_max_pod_grace_period(mut self, seconds: i32) -> Self {
        self.max_pod_grace_period_seconds = i64::from(seconds);
        self
    }

    /// `addAllocatableThresholds` (helpers.go:161-184): when
    /// `--enforce-node-allocatable` lists `pods`, the hard `memory.available`
    /// threshold and its `MinReclaim` also apply to the pods cgroup. Call
    /// after [`Self::with_minimum_reclaim`].
    pub fn with_allocatable_thresholds(mut self, enforce_node_allocatable: &[String]) -> Self {
        if !enforce_node_allocatable.iter().any(|k| k == "pods") {
            return self;
        }
        let memory = self
            .thresholds
            .iter()
            .find(|t| t.signal == EvictionSignal::MemoryAvailable && t.hard.is_some())
            .cloned();
        if let Some(mut threshold) = memory {
            threshold.signal = EvictionSignal::AllocatableMemoryAvailable;
            threshold.soft = None;
            threshold.grace_period = None;
            self.thresholds.push(threshold);
            if let Some(value) = self
                .minimum_reclaim
                .get(&EvictionSignal::MemoryAvailable)
                .cloned()
            {
                self.minimum_reclaim
                    .insert(EvictionSignal::AllocatableMemoryAvailable, value);
            }
        }
        self
    }

    /// Set the `MinReclaim` values (`ParseThresholdConfig`, helpers.go).
    pub fn with_minimum_reclaim(
        mut self,
        minimum_reclaim: HashMap<EvictionSignal, EvictionValue>,
    ) -> Self {
        self.minimum_reclaim = minimum_reclaim;
        self
    }

    /// `thresholdsUpdatedStats` (helpers.go), then `m.lastObservations =
    /// observations` (eviction_manager.go `synchronize`): this pass evicts
    /// only for signals whose statistics were collected since the previous
    /// pass, or carry no time. Call once after [`Self::check_eviction_needed`].
    /// Node conditions and `MinReclaim` keep the unfiltered thresholds.
    pub fn thresholds_updated_stats(&mut self, stats: &NodeStats, times: &ObservationTimes) {
        let observations: HashMap<EvictionSignal, Option<SystemTime>> = [
            EvictionSignal::MemoryAvailable,
            EvictionSignal::AllocatableMemoryAvailable,
            EvictionSignal::NodeFsAvailable,
            EvictionSignal::NodeFsInodesFree,
            EvictionSignal::ImageFsAvailable,
            EvictionSignal::ImageFsInodesFree,
            EvictionSignal::PidAvailable,
        ]
        .into_iter()
        .filter(|signal| Self::observation(*signal, stats).is_some())
        .map(|signal| (signal, times.get(&signal).copied()))
        .collect();
        let last = &self.last_observations;
        self.eviction_signals.retain(|signal| {
            observations.get(signal).is_some_and(|time| {
                // `None` is the zero time, before every other.
                time.is_none() || last.get(signal).is_none_or(|last| time > last)
            })
        });
        self.last_observations = observations;
    }

    /// The signals whose thresholds are met right now, which is what eviction
    /// acts on. The reported node conditions can outlive these by the
    /// transition period (`synchronize`, eviction_manager.go:320-392).
    pub fn eviction_signals(&self) -> &[EvictionSignal] {
        &self.eviction_signals
    }

    /// `thresholdsMet` for one threshold (helpers.go:943-978). With
    /// `enforce_min_reclaim` the signal's `MinReclaim` is added to it.
    fn threshold_met(
        &self,
        signal: EvictionSignal,
        value: &EvictionValue,
        stats: &NodeStats,
        enforce_min_reclaim: bool,
    ) -> bool {
        let reclaim = enforce_min_reclaim
            .then(|| self.minimum_reclaim.get(&signal))
            .flatten();
        let Some(reclaim) = reclaim else {
            return Self::compare_threshold(signal, value, stats);
        };
        let Some((available, capacity)) = Self::observation(signal, stats) else {
            return false;
        };
        let threshold = value.threshold_quantity(capacity);
        // `quantity.Add`; an i128 overflow is beyond any observation.
        threshold
            .add(&reclaim.threshold_quantity(capacity))
            .is_none_or(|sum| {
                Quantity::from_value(available, Format::BinarySI)
                    .cmp_value(&sum)
                    .is_lt()
            })
    }

    /// Grace period override for killing `pod` while reclaiming `signal`.
    ///
    /// Port of `synchronize` (eviction_manager.go:422-428): hard thresholds use
    /// `immediateEvictionGracePeriodSeconds` (1); soft thresholds use
    /// `MaxPodGracePeriodSeconds`, capped by the pod's
    /// `terminationGracePeriodSeconds` when set. The runtime applies its own
    /// 2s minimum (`minimumGracePeriodInSeconds`).
    ///
    /// Deliberate determinism: upstream classifies per threshold, not per
    /// signal. `thresholdToReclaim` comes from `thresholdsMetGracePeriod`
    /// (helpers.go:1031-1033, which iterates a map) and is sorted by
    /// `byEvictionPriority` (helpers.go:842-845) with no hard-before-soft
    /// tie-break, so with a hard and a soft threshold met on one signal it may
    /// pick either. Here the hard one always wins, one of those outcomes. A
    /// per-threshold representation would need a test for hard and soft on
    /// one signal.
    pub fn grace_period_override(&self, pod: &Pod, signal: &EvictionSignal) -> i64 {
        if self.hard_pressure_signals.contains(signal) {
            return IMMEDIATE_EVICTION_GRACE_PERIOD_SECONDS;
        }
        match pod
            .spec
            .as_ref()
            .and_then(|s| s.termination_grace_period_seconds)
        {
            Some(tgps) => self.max_pod_grace_period_seconds.min(tgps),
            None => self.max_pod_grace_period_seconds,
        }
    }

    /// True iff the eviction subsystem is disabled (no thresholds configured).
    pub fn is_disabled(&self) -> bool {
        self.thresholds.is_empty()
    }

    /// Check if eviction is needed based on current node statistics.
    ///
    /// Returns the signals whose node condition is set (`m.nodeConditions`,
    /// eviction_manager.go `synchronize`):
    /// - a met threshold, hard or soft, sets its condition at once: conditions
    ///   come from the thresholds met before grace periods (:330-336);
    /// - a condition stays until `transition_period` has passed since a
    ///   threshold last met it (`nodeConditionsObservedSince`).
    ///
    /// Only eviction waits for the grace period (`thresholdsMetGracePeriod`,
    /// helpers.go), which a hard threshold does not have: see
    /// [`Self::eviction_signals`].
    pub fn check_eviction_needed(&mut self, stats: &NodeStats) -> Vec<EvictionSignal> {
        self.check_eviction_needed_at(stats, Instant::now())
    }

    /// Test-friendly variant that accepts an explicit `now` to drive the clock.
    pub fn check_eviction_needed_at(
        &mut self,
        stats: &NodeStats,
        now: Instant,
    ) -> Vec<EvictionSignal> {
        if self.thresholds.is_empty() {
            // Disabled: ensure any lingering pressure clears immediately.
            if !self.last_pressure_signals.is_empty() {
                self.last_pressure_signals.clear();
                self.last_pressure_change = Some(now);
            }
            self.thresholds_met.clear();
            self.eviction_signals.clear();
            return Vec::new();
        }

        // Phase 1: classify each threshold against the current stats.
        // We clone to avoid &self/&mut self conflicts in is_threshold_exceeded.
        let thresholds = self.thresholds.clone();
        let mut hard_currently_exceeded: HashSet<EvictionSignal> = HashSet::new();
        let mut soft_breached: Vec<EvictionSignal> = Vec::new();
        for threshold in &thresholds {
            let signal = threshold.signal;
            // `thresholdsNotYetResolved` (eviction_manager.go:317-321): a
            // threshold met last pass also counts while the observation is
            // within `MinReclaim` of it.
            let met = |value: &EvictionValue, is_hard: bool| {
                self.threshold_met(signal, value, stats, false)
                    || (self.thresholds_met.contains(&(signal, is_hard))
                        && self.threshold_met(signal, value, stats, true))
            };
            if let Some(ref hard) = threshold.hard {
                if met(hard, true) {
                    hard_currently_exceeded.insert(signal);
                }
            }
            if let Some(ref soft) = threshold.soft {
                if met(soft, false) {
                    soft_breached.push(signal);
                } else {
                    self.soft_threshold_exceeded.remove(&signal);
                }
            }
        }

        // Phase 2: the thresholds met before grace periods, and
        // `last_observed_at`, when each signal was last one of them.
        let observed: HashSet<EvictionSignal> = hard_currently_exceeded
            .iter()
            .chain(&soft_breached)
            .copied()
            .collect();
        for signal in &observed {
            self.last_observed_at.insert(*signal, now);
        }

        // Phase 3: the node conditions. `nodeConditionsObservedSince`: what was
        // observed now, plus what was observed within the transition period.
        let mut active = observed.clone();
        for signal in &self.last_pressure_signals {
            if let Some(last_seen) = self.last_observed_at.get(signal).copied() {
                if now.saturating_duration_since(last_seen) < self.transition_period {
                    active.insert(*signal);
                }
            }
        }

        // `thresholdsMetGracePeriod`: soft thresholds that have outlasted their
        // grace period. Hard thresholds have none.
        let mut thresholds_met: HashSet<(EvictionSignal, bool)> =
            hard_currently_exceeded.iter().map(|s| (*s, true)).collect();
        for signal in &soft_breached {
            let exceeded_at = *self.soft_threshold_exceeded.entry(*signal).or_insert(now);
            // Find the threshold's grace period.
            if let Some(grace) = thresholds
                .iter()
                .find(|t| t.signal == *signal)
                .and_then(|t| t.grace_period)
            {
                if now.saturating_duration_since(exceeded_at) >= grace {
                    thresholds_met.insert((*signal, false));
                }
            }
        }

        self.thresholds_met = thresholds_met;

        // Upstream classifies the kill grace period by the currently met
        // threshold (`isHardEvictionThreshold(thresholdToReclaim)`,
        // eviction_manager.go:423-427; `thresholds` there come from
        // `thresholdsMetGracePeriod`, helpers.go:1031). The transition period
        // only affects node conditions (`nodeConditionsObservedSince`), so it
        // may not make a signal "hard".
        self.hard_pressure_signals = hard_currently_exceeded.clone();

        // Phase 4: detect transitions and log accordingly.
        if active != self.last_pressure_signals {
            // A transition. Log the change at info!.
            let entered: Vec<_> = active
                .difference(&self.last_pressure_signals)
                .collect::<Vec<_>>();
            let cleared: Vec<_> = self
                .last_pressure_signals
                .difference(&active)
                .collect::<Vec<_>>();
            if !entered.is_empty() {
                info!(
                    signals = ?entered,
                    "Eviction threshold met (entered pressure)"
                );
            }
            if !cleared.is_empty() {
                info!(
                    signals = ?cleared,
                    "Eviction pressure cleared (transition period elapsed)"
                );
            }
            self.last_pressure_signals = active.clone();
            self.last_pressure_change = Some(now);
            self.last_pressure_log = Some(now);
        } else if !active.is_empty() {
            // Stable under pressure. Throttle "still under pressure" logs.
            let should_log = match self.last_pressure_log {
                Some(t) => now.saturating_duration_since(t) >= PRESSURE_LOG_INTERVAL,
                None => true,
            };
            if should_log {
                info!(
                    signals = ?active,
                    "Eviction pressure still active"
                );
                self.last_pressure_log = Some(now);
            } else {
                debug!(signals = ?active, "Eviction pressure still active (rate-limited)");
            }
        }

        // Garbage-collect stale `last_observed_at` entries (older than the
        // transition period AND not currently exceeded).
        let stale: Vec<EvictionSignal> = self
            .last_observed_at
            .iter()
            .filter(|(s, t)| {
                !observed.contains(*s)
                    && now.saturating_duration_since(**t) >= self.transition_period
            })
            .map(|(s, _)| *s)
            .collect();
        for signal in stale {
            self.last_observed_at.remove(&signal);
        }

        // Return in stable order for downstream consumers / tests.
        let mut out: Vec<_> = active.into_iter().collect();
        out.sort_by_key(|s| match s {
            EvictionSignal::MemoryAvailable | EvictionSignal::AllocatableMemoryAvailable => 0,
            EvictionSignal::NodeFsAvailable => 1,
            EvictionSignal::NodeFsInodesFree => 2,
            EvictionSignal::ImageFsAvailable => 3,
            EvictionSignal::ImageFsInodesFree => 4,
            EvictionSignal::PidAvailable => 5,
        });
        self.eviction_signals = out
            .iter()
            .copied()
            .filter(|s| {
                self.thresholds_met.contains(&(*s, true))
                    || self.thresholds_met.contains(&(*s, false))
            })
            .collect();
        out
    }

    /// `signalToNodeCondition` (helpers.go) over the reported signals, the
    /// manager's `m.nodeConditions`.
    fn node_conditions(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        for (condition, signals) in [
            (
                "MemoryPressure",
                &[
                    EvictionSignal::MemoryAvailable,
                    EvictionSignal::AllocatableMemoryAvailable,
                ][..],
            ),
            (
                "DiskPressure",
                &[
                    EvictionSignal::NodeFsAvailable,
                    EvictionSignal::NodeFsInodesFree,
                    EvictionSignal::ImageFsAvailable,
                    EvictionSignal::ImageFsInodesFree,
                ][..],
            ),
            ("PIDPressure", &[EvictionSignal::PidAvailable][..]),
        ] {
            if signals
                .iter()
                .any(|s| self.last_pressure_signals.contains(s))
            {
                out.push(condition);
            }
        }
        out
    }

    /// The eviction manager's `PodAdmitHandler`
    /// (`managerImpl.Admit`, eviction_manager.go:146-185): under node
    /// pressure only critical pods are admitted, and under memory pressure
    /// alone also non-BestEffort pods and BestEffort pods that tolerate the
    /// memory-pressure taint.
    pub fn admit(&self, pod: &Pod) -> PodAdmitResult {
        let admitted = PodAdmitResult {
            admit: true,
            reason: String::new(),
            message: String::new(),
        };
        let conditions = self.node_conditions();
        if conditions.is_empty() || is_critical_pod(pod) {
            return admitted;
        }
        if conditions == ["MemoryPressure"] {
            if get_pod_qos(pod) != kubernetes_rs_common::qos::QoSClass::BestEffort {
                return admitted;
            }
            let taint = Taint {
                key: "node.kubernetes.io/memory-pressure".into(),
                value: None,
                effect: "NoSchedule".into(),
                time_added: None,
            };
            let tolerations = pod.spec.as_ref().and_then(|s| s.tolerations.as_ref());
            if tolerations
                .into_iter()
                .flatten()
                .any(|t| toleration_tolerates_taint(t, &taint, comparison_operators_enabled()))
            {
                return admitted;
            }
        }
        PodAdmitResult {
            admit: false,
            reason: EVICTION_REASON.into(),
            message: format!("The node had condition: [{}]. ", conditions.join(" ")),
        }
    }

    /// The signal's `(available, capacity)` observation.
    /// `None` when the signal was not observed: `thresholdsMet` skips such a
    /// threshold (helpers.go).
    fn observation(signal: EvictionSignal, stats: &NodeStats) -> Option<(i64, i64)> {
        // `makeSignalObservations`: Go's `int64(*uint64)`, which wraps.
        let int64 = |v: u64| v as i64;
        match signal {
            EvictionSignal::AllocatableMemoryAvailable => {
                return stats
                    .allocatable_memory
                    .map(|(available, capacity)| (int64(available), int64(capacity)))
            }
            EvictionSignal::PidAvailable => return stats.pid,
            _ => {}
        }
        let (current, total) = match signal {
            EvictionSignal::MemoryAvailable => stats.memory,
            EvictionSignal::AllocatableMemoryAvailable | EvictionSignal::PidAvailable => {
                unreachable!("returned above")
            }
            EvictionSignal::NodeFsAvailable => stats.nodefs.and_then(|f| f.bytes),
            EvictionSignal::NodeFsInodesFree => stats.nodefs.and_then(|f| f.inodes),
            EvictionSignal::ImageFsAvailable => stats.imagefs.and_then(|f| f.bytes),
            EvictionSignal::ImageFsInodesFree => stats.imagefs.and_then(|f| f.inodes),
        }?;

        Some((int64(current), int64(total)))
    }

    /// Compare current value against threshold. Returns true iff the signal is exceeded
    /// (i.e. available is strictly less than the threshold).
    fn compare_threshold(
        signal: EvictionSignal,
        threshold: &EvictionValue,
        stats: &NodeStats,
    ) -> bool {
        let Some((current, total)) = Self::observation(signal, stats) else {
            return false;
        };

        // `thresholdsMet`: the available quantity `Cmp` the threshold quantity.
        Quantity::from_value(current, Format::BinarySI)
            .cmp_value(&threshold.threshold_quantity(total))
            .is_lt()
    }

    /// `evictionMessage` (helpers.go:1240-1304) for evicting `pod` to reclaim
    /// `signal`'s resource: the message and the `Evicted` event's annotations.
    pub fn eviction_message(
        &self,
        signal: EvictionSignal,
        node: &NodeStats,
        pod: &Pod,
        stats: Option<&PodStats>,
    ) -> (String, HashMap<String, String>) {
        let mut annotations = HashMap::new();
        let resource = starved_resource(signal);
        let mut message = format!("The node was low on resource: {resource}. ");

        // `getThresholdMetInfo`; a hard threshold wins, as for the grace period.
        let hard = self.hard_pressure_signals.contains(&signal);
        let threshold = self
            .thresholds
            .iter()
            .filter(|t| t.signal == signal)
            .find_map(|t| {
                if hard {
                    t.hard.as_ref()
                } else {
                    t.soft.as_ref()
                }
            });
        if let (Some(value), Some((available, capacity))) =
            (threshold, Self::observation(signal, node))
        {
            let format = match resource {
                "inodes" | "pids" => Format::DecimalSI,
                _ => Format::BinarySI,
            };
            message.push_str(&format!(
                "Threshold quantity: {}, available: {}. ",
                value.threshold_quantity(capacity),
                Quantity::from_value(available, format),
            ));
        }

        let (Some(stats), Some(spec)) = (stats, pod.spec.as_ref()) else {
            return (message, annotations);
        };
        let bytes = |v: u64| Quantity::from_value(v as i64, Format::BinarySI);
        let request = |resources: Option<&HashMap<String, String>>| {
            resources
                .and_then(|r| r.get(resource))
                .and_then(|q| Quantity::parse(q).ok())
                .unwrap_or_else(|| Quantity::from_value(0, Format::DecimalSI))
        };

        if resource == "memory" && gate_enabled("PodLevelResources").unwrap_or(false) {
            let requests = spec.resources.as_ref().and_then(|r| r.requests.as_ref());
            // `ok && podStats.Memory != nil` (helpers.go:1256).
            if stats.memory_reported && requests.is_some_and(|r| r.contains_key(resource)) {
                message.push_str(&format!(
                    "Pod {} was using {}, request is {}, has larger consumption of {resource}. ",
                    pod.metadata.name,
                    bytes(stats.memory_working_set_bytes),
                    request(requests),
                ));
                annotations.insert("offending_pod".to_string(), pod.metadata.name.clone());
                annotations.insert(
                    "offending_pod_usage".to_string(),
                    bytes(stats.memory_working_set_bytes).to_string(),
                );
            }
        }

        let mut exceeded = Vec::new();
        let mut exceeded_usage = Vec::new();
        // Ephemeral containers have no resources and are not listed.
        for usage in &stats.containers {
            let Some(container) = spec
                .containers
                .iter()
                .chain(spec.init_containers.iter().flatten())
                .find(|c| c.name == usage.name)
            else {
                continue;
            };
            let used = match resource {
                "ephemeral-storage" => usage.rootfs_bytes.saturating_add(usage.log_bytes),
                "memory" => match usage.memory_working_set_bytes {
                    Some(used) => used,
                    None => continue,
                },
                _ => continue,
            };
            let requested = request(
                container
                    .resources
                    .as_ref()
                    .and_then(|r| r.requests.as_ref()),
            );
            let used = bytes(used);
            if used.cmp_value(&requested).is_gt() {
                message.push_str(&format!(
                    "Container {} was using {used}, request is {requested}, has larger \
                     consumption of {resource}. ",
                    usage.name,
                ));
                exceeded.push(usage.name.clone());
                exceeded_usage.push(used.to_string());
            }
        }
        // The keys of helpers.go:62-72.
        annotations.extend([
            ("offending_containers".to_string(), exceeded.join(",")),
            (
                "offending_containers_usage".to_string(),
                exceeded_usage.join(","),
            ),
            ("starved_resource".to_string(), resource.to_string()),
        ]);
        (message, annotations)
    }

    /// `MemoryPressureCondition`, `DiskPressureCondition` and
    /// `PIDPressureCondition` (nodestatus/setters.go). Returns the node events
    /// of the conditions whose status changed.
    pub fn update_node_conditions(
        &self,
        node: &mut Node,
        active_signals: &[EvictionSignal],
    ) -> Result<Vec<&'static str>> {
        let now = chrono::Utc::now();

        let memory_pressure = active_signals.contains(&EvictionSignal::MemoryAvailable)
            || active_signals.contains(&EvictionSignal::AllocatableMemoryAvailable);
        let disk_pressure = active_signals.contains(&EvictionSignal::NodeFsAvailable)
            || active_signals.contains(&EvictionSignal::NodeFsInodesFree)
            || active_signals.contains(&EvictionSignal::ImageFsAvailable)
            || active_signals.contains(&EvictionSignal::ImageFsInodesFree);
        let pid_pressure = active_signals.contains(&EvictionSignal::PidAvailable);

        let mut events = Vec::new();
        let Some(ref mut status) = node.status else {
            return Ok(events);
        };
        let conditions = status.conditions.get_or_insert_with(Vec::new);
        let observed = [
            (
                "MemoryPressure",
                memory_pressure,
                (
                    "KubeletHasInsufficientMemory",
                    "kubelet has insufficient memory available",
                    "NodeHasInsufficientMemory",
                ),
                (
                    "KubeletHasSufficientMemory",
                    "kubelet has sufficient memory available",
                    "NodeHasSufficientMemory",
                ),
            ),
            (
                "DiskPressure",
                disk_pressure,
                (
                    "KubeletHasDiskPressure",
                    "kubelet has disk pressure",
                    "NodeHasDiskPressure",
                ),
                (
                    "KubeletHasNoDiskPressure",
                    "kubelet has no disk pressure",
                    "NodeHasNoDiskPressure",
                ),
            ),
            (
                "PIDPressure",
                pid_pressure,
                (
                    "KubeletHasInsufficientPID",
                    "kubelet has insufficient PID available",
                    "NodeHasInsufficientPID",
                ),
                (
                    "KubeletHasSufficientPID",
                    "kubelet has sufficient PID available",
                    "NodeHasSufficientPID",
                ),
            ),
        ];
        for (condition_type, pressure, under, clear) in observed {
            let (reason, message, event) = if pressure { under } else { clear };
            if Self::set_pressure_condition(
                conditions,
                condition_type,
                if pressure { "True" } else { "False" },
                reason,
                message,
                now,
            ) {
                events.push(event);
            }
        }

        Ok(events)
    }

    /// The heartbeat is updated every time; the reason, message and transition
    /// time only with the status. Whether the status changed (a new condition
    /// counts, upstream starting it as `Unknown`).
    fn set_pressure_condition(
        conditions: &mut Vec<NodeCondition>,
        condition_type: &str,
        status: &str,
        reason: &str,
        message: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        let found = conditions
            .iter()
            .position(|c| c.condition_type == condition_type);
        let index = found.unwrap_or_else(|| {
            conditions.push(NodeCondition {
                condition_type: condition_type.to_string(),
                status: "Unknown".to_string(),
                last_heartbeat_time: None,
                last_transition_time: None,
                reason: None,
                message: None,
            });
            conditions.len() - 1
        });
        let condition = &mut conditions[index];
        condition.last_heartbeat_time = Some(now);
        if condition.status == status {
            return false;
        }
        condition.status = status.to_string();
        condition.reason = Some(reason.to_string());
        condition.message = Some(message.to_string());
        condition.last_transition_time = Some(now);
        true
    }
}

/// `nodeReclaimFunc`: the node-level reclaim actions the eviction manager
/// runs before evicting end-user pods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeReclaimFunc {
    /// `containerGC.DeleteAllUnusedContainers`
    DeleteAllUnusedContainers,
    /// `imageGC.DeleteUnusedImages`
    DeleteUnusedImages,
}

/// `buildSignalToNodeReclaimFuncs`
/// (`pkg/kubelet/eviction/helpers.go:1202`). The `containerfs.*` signals are
/// not modelled (no `KubeletSeparateDiskGC`), so only the nodefs/imagefs
/// entries are produced.
pub fn build_signal_to_node_reclaim_funcs(
    with_image_fs: bool,
    split_container_image_fs: bool,
) -> HashMap<EvictionSignal, Vec<NodeReclaimFunc>> {
    use EvictionSignal::*;
    use NodeReclaimFunc::*;
    let mut m = HashMap::new();
    // usage of an imagefs is optional
    if with_image_fs && !split_container_image_fs {
        // with an imagefs, nodefs pressure should just delete logs
        m.insert(NodeFsAvailable, vec![]);
        m.insert(NodeFsInodesFree, vec![]);
        // with an imagefs, imagefs pressure should delete unused images
        m.insert(
            ImageFsAvailable,
            vec![DeleteAllUnusedContainers, DeleteUnusedImages],
        );
        m.insert(
            ImageFsInodesFree,
            vec![DeleteAllUnusedContainers, DeleteUnusedImages],
        );
    } else if with_image_fs && split_container_image_fs {
        // image gc on imagefs pressure; containers gc on containerfs pressure
        m.insert(ImageFsAvailable, vec![DeleteUnusedImages]);
        m.insert(ImageFsInodesFree, vec![DeleteUnusedImages]);
        m.insert(NodeFsAvailable, vec![DeleteAllUnusedContainers]);
        m.insert(NodeFsInodesFree, vec![DeleteAllUnusedContainers]);
    } else {
        // without an imagefs, nodefs pressure should delete logs, and unused
        // images; the filesystems share a device so they share reclaim funcs
        for sig in [
            NodeFsAvailable,
            NodeFsInodesFree,
            ImageFsAvailable,
            ImageFsInodesFree,
        ] {
            m.insert(sig, vec![DeleteAllUnusedContainers, DeleteUnusedImages]);
        }
    }
    m
}

/// The `ImageGC` / `ContainerGC` interfaces of the eviction manager plus the
/// summary provider used to re-observe after a reclaim.
#[async_trait::async_trait]
pub trait NodeReclaimer: Send + Sync {
    /// `containerGC.DeleteAllUnusedContainers`
    async fn delete_all_unused_containers(&self) -> Result<()>;
    /// `imageGC.DeleteUnusedImages`
    async fn delete_unused_images(&self) -> Result<()>;
    /// `summaryProvider.Get(ctx, true)` reduced to the node stats, `None`
    /// when it fails.
    async fn observe(&self) -> Option<NodeStats>;
}

impl EvictionManager {
    /// True when no configured threshold is met by `stats`
    /// (`len(thresholdsMet(thresholds, observations, true)) == 0`,
    /// eviction_manager.go `reclaimNodeLevelResources`).
    pub fn no_thresholds_met(&self, stats: &NodeStats) -> bool {
        !self.thresholds.iter().any(|t| {
            [t.hard.as_ref(), t.soft.as_ref()]
                .into_iter()
                .flatten()
                .any(|v| self.threshold_met(t.signal, v, stats, true))
        })
    }
}

/// `managerImpl.reclaimNodeLevelResources`
/// (`eviction_manager.go:473`): runs the reclaim funcs for `signal` (errors are
/// logged, not fatal), then re-observes; returns true if no threshold is met
/// any more and no pod eviction is required.
pub async fn reclaim_node_level_resources(
    funcs: &[NodeReclaimFunc],
    reclaimer: &dyn NodeReclaimer,
    thresholds_check: impl Fn(&NodeStats) -> bool,
) -> bool {
    for f in funcs {
        let r = match f {
            NodeReclaimFunc::DeleteAllUnusedContainers => {
                reclaimer.delete_all_unused_containers().await
            }
            NodeReclaimFunc::DeleteUnusedImages => reclaimer.delete_unused_images().await,
        };
        if let Err(err) = r {
            info!(%err, "Eviction manager: unexpected error when attempting to reduce resource pressure");
        }
    }
    if funcs.is_empty() {
        return false;
    }
    // A failed summary reclaims nothing (eviction_manager.go:484-488).
    reclaimer
        .observe()
        .await
        .is_some_and(|stats| thresholds_check(&stats))
}

impl Default for EvictionManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Parse a comma-separated `--eviction-hard` (or `--eviction-soft`) flag value.
///
/// Format: `<signal><op><value>[,<signal><op><value>...]`.
/// `op` is always `<` (upstream only supports less-than).
/// `value` is `<int>[<unit>]` for absolutes (`100Mi`, `1Gi`) or `<percent>%`.
///
/// An empty string returns an empty map (eviction subsystem disabled).
pub fn parse_eviction_flag(value: &str) -> Result<HashMap<EvictionSignal, EvictionValue>> {
    let mut out = HashMap::new();
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(out);
    }

    for entry in trimmed.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        // Find the operator (only `<` supported).
        let op_pos = entry
            .find('<')
            .ok_or_else(|| anyhow!("eviction threshold '{}': missing '<' operator", entry))?;
        let signal_str = entry[..op_pos].trim();
        let value_str = entry[op_pos + 1..].trim();
        if signal_str.is_empty() || value_str.is_empty() {
            return Err(anyhow!(
                "eviction threshold '{}': empty signal or value",
                entry
            ));
        }
        let signal = EvictionSignal::from_upstream_name(signal_str)
            .ok_or_else(|| anyhow!("eviction threshold '{}': unknown signal", signal_str))?;
        // `Ok(None)` is upstream's "ignore this statement" (0% / 100%), which
        // must not abort the rest of the flag.
        if let Some(parsed) = parse_threshold_value(signal_str, value_str)? {
            out.insert(signal, parsed);
        }
    }

    Ok(out)
}

/// Parse a duration like `5m`, `30s`, `1h30m`. Returns None if invalid.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    // Plain seconds as a number.
    if let Ok(n) = s.parse::<u64>() {
        return Some(Duration::from_secs(n));
    }
    // Accept go-style `Ns`, `Nm`, `Nh`, or composed `1h30m`.
    let mut total = Duration::ZERO;
    let mut num = String::new();
    for c in s.chars() {
        if c.is_ascii_digit() {
            num.push(c);
            continue;
        }
        let n: u64 = num.parse().ok()?;
        num.clear();
        match c {
            's' => total += Duration::from_secs(n),
            'm' => total += Duration::from_secs(n * 60),
            'h' => total += Duration::from_secs(n * 3600),
            _ => return None,
        }
    }
    if !num.is_empty() {
        // Trailing bare number = seconds.
        let n: u64 = num.parse().ok()?;
        total += Duration::from_secs(n);
    }
    Some(total)
}

/// Parse a threshold value (`100Mi`, `0.5Gi`, `10%`, `1024`) for `signal`.
///
/// Ports upstream `parseThresholdStatement`
/// (`../kubernetes/pkg/kubelet/eviction/helpers.go:381-424`). Three behaviours
/// come from there and are easy to get wrong:
///
/// - `Ok(None)` means *drop this statement*. Upstream returns `(nil, nil)` for
///   `0%` and `100%` rather than erroring (`helpers.go:387-390`). `100%` is the
///   dangerous one: as a live threshold it is met on every sync, so the node
///   would evict continuously.
/// - The absolute form goes through the full `resource.Quantity` grammar
///   (`helpers.go:410`), which permits a decimal point with every suffix.
/// - The quantity must be strictly positive: upstream rejects
///   `Sign() < 0 || IsZero()` (`helpers.go:414-416`).
pub fn parse_threshold_value(signal: &str, value: &str) -> Result<Option<EvictionValue>> {
    let value = value.trim();

    if let Some(pct) = value.strip_suffix('%') {
        // Ignored outright, before the bounds check.
        if value == "0%" || value == "100%" {
            return Ok(None);
        }
        // `parsePercentage` (helpers.go:427-433) parses straight to float32;
        // parsing to f64 first and rounding later can round twice.
        let p = f64::from(pct.trim().parse::<f32>().map_err(|_| {
            anyhow!("eviction percentage threshold {signal} is not a number: {value}")
        })?);
        // Upstream compares `percentage < 0` / `> 1` on a float, and every
        // comparison against NaN is false — `NaN%` would survive both checks
        // and leave a threshold that can never be met. Reject it here.
        if !p.is_finite() {
            return Err(anyhow!(
                "eviction percentage threshold {signal} must be finite: {value}"
            ));
        }
        if p < 0.0 {
            return Err(anyhow!(
                "eviction percentage threshold {signal} must be >= 0%: {value}"
            ));
        }
        if p > 100.0 {
            return Err(anyhow!(
                "eviction percentage threshold {signal} must be <= 100%: {value}"
            ));
        }
        return Ok(Some(EvictionValue::Percentage(p)));
    }

    let quantity =
        Quantity::parse(value).map_err(|e| anyhow!("eviction threshold {signal}: {value}: {e}"))?;
    if quantity.is_negative() || quantity.is_zero() {
        return Err(anyhow!(
            "eviction threshold {signal} must be positive: {}",
            quantity.canonical_string()
        ));
    }
    Ok(Some(EvictionValue::Absolute(quantity)))
}

fn signal_from_config_key(name: &str) -> Result<EvictionSignal> {
    EvictionSignal::from_upstream_name(name)
        .ok_or_else(|| anyhow!("unsupported eviction signal {name}"))
}

/// Parse a config-file `evictionHard` / `evictionSoft` map: upstream
/// `parseThresholdStatements` (pkg/kubelet/eviction/helpers.go).
pub fn parse_eviction_map(
    statements: &HashMap<String, String>,
) -> Result<HashMap<EvictionSignal, EvictionValue>> {
    let mut out = HashMap::new();
    for (name, value) in statements {
        let signal = signal_from_config_key(name)?;
        if let Some(parsed) = parse_threshold_value(name, value)? {
            out.insert(signal, parsed);
        }
    }
    Ok(out)
}

/// Parse a config-file `evictionSoftGracePeriod` map: upstream
/// `parseGracePeriods` (helpers.go:436-456).
pub fn parse_grace_period_map(
    statements: &HashMap<String, String>,
) -> Result<HashMap<EvictionSignal, Duration>> {
    let mut out = HashMap::new();
    for (name, value) in statements {
        let signal = signal_from_config_key(name)?;
        let nanos = kubernetes_rs_common::go_duration::parse_go_duration(value)
            .map_err(|e| anyhow!("eviction grace period {name}: {e}"))?;
        let nanos = u64::try_from(nanos).map_err(|_| {
            anyhow!("invalid eviction grace period specified: {value}, must be a positive value")
        })?;
        out.insert(signal, Duration::from_nanos(nanos));
    }
    Ok(out)
}

/// A `MapStringString` flag value, `k1=v1,k2=v2`
/// (component-base/cli/flag/map_string_string.go `Set`).
pub fn parse_map_string_string(value: &str) -> Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    for pair in value.split(',').filter(|p| !p.is_empty()) {
        let (k, v) = pair
            .split_once('=')
            .ok_or_else(|| anyhow!("malformed pair, expect string=string: {pair}"))?;
        out.insert(k.trim().to_string(), v.trim().to_string());
    }
    Ok(out)
}

/// Parse `evictionMinimumReclaim`: upstream `parseMinimumReclaims`
/// (pkg/kubelet/eviction/helpers.go:459-495).
pub fn parse_minimum_reclaim(
    statements: &HashMap<String, String>,
) -> Result<HashMap<EvictionSignal, EvictionValue>> {
    let mut out = HashMap::new();
    for (name, value) in statements {
        let signal = signal_from_config_key(name)?;
        let invalid = || anyhow!("eviction minimum reclaim {name} must be positive: {value}");
        let parsed = if value.ends_with('%') {
            // `parsePercentage` (helpers.go:427-433) parses a float32, where
            // ParseFloat fails on a value that overflows.
            let number = value.trim_end_matches('%');
            let pct: f32 = number.parse().map_err(|_| invalid())?;
            let overflow = pct.is_infinite() && number.bytes().any(|b| b.is_ascii_digit());
            if pct <= 0.0 || overflow {
                return Err(invalid());
            }
            EvictionValue::Percentage(f64::from(pct))
        } else {
            let quantity = Quantity::parse(value).map_err(|_| invalid())?;
            if quantity.is_negative() {
                return Err(invalid());
            }
            EvictionValue::Absolute(quantity)
        };
        out.insert(signal, parsed);
    }
    Ok(out)
}

/// Build the threshold list from `--eviction-hard` and `--eviction-soft` maps.
///
/// `hard` and `soft` are the parsed CLI values. An entry present only in `soft`
/// has no hard threshold, and vice versa.
pub fn build_thresholds(
    hard: HashMap<EvictionSignal, EvictionValue>,
    soft: HashMap<EvictionSignal, EvictionValue>,
    soft_grace_periods: HashMap<EvictionSignal, Duration>,
) -> Vec<EvictionThreshold> {
    let mut signals: HashSet<EvictionSignal> = HashSet::new();
    signals.extend(hard.keys().copied());
    signals.extend(soft.keys().copied());

    let mut out = Vec::with_capacity(signals.len());
    for signal in signals {
        out.push(EvictionThreshold {
            signal,
            hard: hard.get(&signal).cloned(),
            soft: soft.get(&signal).cloned(),
            grace_period: soft_grace_periods.get(&signal).copied(),
        });
    }
    out
}

/// Determine QoS class for a pod.
///
/// Thin delegation to [`kubernetes_rs_common::qos::compute_pod_qos`], the single
/// port of upstream `ComputePodQOS`
/// (`pkg/apis/core/v1/helper/qos/qos.go:92-172`). Kept as a named function
/// because eviction reads it per candidate pod, and the name matches what the
/// eviction ordering code (and upstream's `qosComparator`) talks about.
pub fn get_qos_class(pod: &Pod) -> QoSClass {
    kubernetes_rs_common::qos::compute_pod_qos(pod)
}

/// Get filesystem stats for the path that hosts the kubelet's root dir.
///
/// Tries the configured `root_dir` first, then its parent, then `/`. Returns
/// (available_bytes, total_bytes, inodes_free, inodes_total, resolved_path).
///
/// Mirrors `google/cadvisor/fs/fs.go::GetFsInfoForPath` semantics: walk up
/// looking for a directory that exists, then `statfs` it. Unlike sysinfo's
/// per-mount enumeration, this works correctly inside containers because
/// `statvfs` resolves the underlying mount automatically.
pub fn statvfs_for_root_dir(root_dir: &Path) -> Result<(u64, u64, u64, u64, PathBuf)> {
    let candidates = candidate_paths(root_dir);
    let mut last_err: Option<anyhow::Error> = None;
    for path in candidates {
        if !path.exists() {
            continue;
        }
        match rustix::fs::statvfs(&path) {
            Ok(stat) => {
                // `f_frsize` is the fundamental block size in bytes.
                let frsize = stat.f_frsize;
                let available_bytes = stat.f_bavail.saturating_mul(frsize);
                let total_bytes = stat.f_blocks.saturating_mul(frsize);
                let inodes_free = stat.f_favail;
                let inodes_total = stat.f_files;
                return Ok((
                    available_bytes,
                    total_bytes,
                    inodes_free,
                    inodes_total,
                    path,
                ));
            }
            Err(e) => {
                last_err = Some(anyhow!("statvfs({}): {}", path.display(), e));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("no valid path for statvfs")))
}

fn candidate_paths(root_dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::with_capacity(3);
    out.push(root_dir.to_path_buf());
    if let Some(parent) = root_dir.parent() {
        if !parent.as_os_str().is_empty() {
            out.push(parent.to_path_buf());
        }
    }
    out.push(PathBuf::from("/"));
    // Deduplicate while preserving order.
    let mut seen = HashSet::new();
    out.into_iter().filter(|p| seen.insert(p.clone())).collect()
}

/// Get node resource statistics.
///
/// Queries disk via `statvfs` on the kubelet root dir
/// (upstream-parity behavior). PID stats are the node rlimit (`pidlimit`).
pub fn get_node_stats(root_dir: &Path) -> NodeStats {
    NodeStats {
        // The root cgroup's, which the kubelet fills in.
        memory: None,
        nodefs: nodefs_observation(statvfs_for_root_dir(root_dir)),
        pid: pid_observation(&crate::pidlimit::stats(Path::new("/proc"))),
        imagefs: None,
        allocatable_memory: None,
    }
}

/// Take the `imagefs.*` observations and their time from the runtime's image
/// filesystem (`makeSignalObservations`, helpers.go:886-902), shared with the
/// root filesystem or not.
pub fn observe_image_fs(
    stats: &mut NodeStats,
    times: &mut ObservationTimes,
    fs: &crate::image_gc::FsStats,
) {
    stats.imagefs = Some(imagefs_observation(fs));
    for signal in [
        EvictionSignal::ImageFsAvailable,
        EvictionSignal::ImageFsInodesFree,
    ] {
        match fs.time {
            Some(time) => times.insert(signal, time),
            None => times.remove(&signal),
        };
    }
}

/// The `imagefs.*` observations of the runtime's image filesystem.
pub fn imagefs_observation(fs: &crate::image_gc::FsStats) -> FsUsage {
    FsUsage::new(
        fs.available_bytes,
        fs.capacity_bytes,
        fs.inodes_free,
        fs.inodes,
    )
}

/// The `nodefs.*` observations from [`statvfs_for_root_dir`].
pub fn nodefs_observation(stat: Result<(u64, u64, u64, u64, PathBuf)>) -> Option<FsUsage> {
    match stat {
        Ok((available, total, inodes_free, inodes_total, _)) => Some(FsUsage::new(
            Some(available),
            Some(total),
            Some(inodes_free),
            Some(inodes_total),
        )),
        Err(error) => {
            warn!(%error, "Eviction manager: no nodefs observation");
            None
        }
    }
}

/// Log the resolved statvfs path at startup. Call once during kubelet boot.
pub fn log_statvfs_path(root_dir: &Path) {
    match statvfs_for_root_dir(root_dir) {
        Ok((avail, total, ifree, itotal, path)) => {
            info!(
                root_dir = %root_dir.display(),
                resolved = %path.display(),
                available_bytes = avail,
                total_bytes = total,
                inodes_free = ifree,
                inodes_total = itotal,
                "Eviction disk stats: using statvfs"
            );
        }
        Err(e) => {
            warn!(
                root_dir = %root_dir.display(),
                error = %e,
                "Eviction disk stats: statvfs probe failed"
            );
        }
    }
}

/// The `pid.available` observation, `(available, capacity)`, from the node
/// rlimit (`makeSignalObservations`, pkg/kubelet/eviction/helpers.go): none
/// without both a task limit and a task count.
pub fn pid_observation(rlimit: &RlimitStats) -> Option<(i64, i64)> {
    let (max, running) = (rlimit.max_pid?, rlimit.running_processes?);
    Some((max - running, max))
}

/// What `localStorageEviction` reads from a pod's stats.
#[derive(Debug, Clone, Default)]
pub struct LocalStorageUsage {
    /// Used bytes per ephemeral (not PVC backed) volume name.
    pub volumes: HashMap<String, u64>,
    pub containers: Vec<ContainerDiskUsage>,
    /// Bytes of the kubelet-managed `etc-hosts` file.
    pub etc_hosts_bytes: u64,
}

/// One container's memory, writable layer and log usage.
#[derive(Debug, Clone, Default)]
pub struct ContainerDiskUsage {
    pub name: String,
    pub rootfs_bytes: u64,
    pub log_bytes: u64,
    pub rootfs_inodes: u64,
    pub log_inodes: u64,
    pub memory_working_set_bytes: Option<u64>,
    /// Whether the runtime reported stats for this container.
    pub reported: bool,
}

/// `signalToResource` (helpers.go:99-107).
pub fn starved_resource(signal: EvictionSignal) -> &'static str {
    match signal {
        EvictionSignal::MemoryAvailable | EvictionSignal::AllocatableMemoryAvailable => "memory",
        EvictionSignal::NodeFsAvailable | EvictionSignal::ImageFsAvailable => "ephemeral-storage",
        EvictionSignal::NodeFsInodesFree | EvictionSignal::ImageFsInodesFree => "inodes",
        EvictionSignal::PidAvailable => "pids",
    }
}

/// The `fsStatsType`s a disk ranking adds up.
#[derive(Debug, Clone, Copy)]
struct FsStats {
    rootfs: bool,
    logs: bool,
    local_volumes: bool,
}

/// `buildSignalToRankFunc` (helpers.go:1151-1194), without a split
/// containerfs. `fsStatsImages` adds nothing to `containerUsage`.
fn measured_fs(signal: EvictionSignal, dedicated_image_fs: bool) -> FsStats {
    let image_signal = matches!(
        signal,
        EvictionSignal::ImageFsAvailable | EvictionSignal::ImageFsInodesFree
    );
    FsStats {
        rootfs: !dedicated_image_fs || image_signal,
        logs: !dedicated_image_fs || !image_signal,
        local_volumes: !dedicated_image_fs || !image_signal,
    }
}

/// `podDiskUsage` (helpers.go:585-604): bytes, or inodes when `inodes`.
fn pod_disk_usage(pod: &Pod, stats: &PodStats, fs: FsStats, inodes: bool) -> i128 {
    let mut total = 0i128;
    for c in &stats.containers {
        if fs.rootfs {
            total += i128::from(if inodes {
                c.rootfs_inodes
            } else {
                c.rootfs_bytes
            });
        }
        if fs.logs {
            total += i128::from(if inodes { c.log_inodes } else { c.log_bytes });
        }
    }
    if fs.local_volumes {
        // `localVolumeNames`: hostPath and `IsLocalEphemeralVolume`
        // (pkg/volume/util).
        for volume in pod.spec.iter().flat_map(|s| s.volumes.iter().flatten()) {
            // gitRepo, the third kind upstream counts, is disabled in 1.35
            // and not modelled.
            let local = volume.host_path.is_some()
                || volume.config_map.is_some()
                || volume
                    .empty_dir
                    .as_ref()
                    .is_some_and(|e| e.medium.as_deref().unwrap_or("").is_empty());
            if !local {
                continue;
            }
            if let Some(v) = stats.volumes.get(&volume.name) {
                total += i128::from(if inodes { v.inodes_used } else { v.used_bytes });
            }
        }
    }
    total
}

/// `GetResourceRequestQuantity` (pkg/api/v1/resource/helpers.go:33-61): the
/// pod's requests, plus its overhead when they are not zero.
fn request_quantity(pod: &Pod, resource: &str) -> Quantity {
    let requests = |pod: &Pod| {
        pod_requests(pod)
            .get(resource)
            .copied()
            .unwrap_or_else(|| Quantity::from_value(0, Format::DecimalSI))
    };
    let Some(overhead) = pod.spec.as_ref().and_then(|s| s.overhead.as_ref()) else {
        return requests(pod);
    };
    let mut without = pod.clone();
    if let Some(spec) = without.spec.as_mut() {
        spec.overhead = None;
    }
    let request = requests(&without);
    if request.is_zero() {
        return request;
    }
    overhead
        .get(resource)
        .and_then(|q| Quantity::parse(q).ok())
        .and_then(|overhead| request.add(&overhead))
        .unwrap_or(request)
}

/// Whether `used` is above `request`, and by how much (`Quantity.Cmp` and
/// `Sub`, without rounding the request to whole units).
fn against_request(used: i128, above: Quantity, subtract: Quantity) -> (bool, Quantity) {
    let used = Quantity::from_value(i64::try_from(used).unwrap_or(i64::MAX), Format::BinarySI);
    let above = used.cmp_value(&above).is_gt();
    (above, used.sub(&subtract).unwrap_or(used))
}

/// The order pods are evicted in to reclaim `signal`'s resource, critical pods
/// (which `evictPod` refuses, eviction_manager.go:614-618) left out. `stats`
/// is keyed by pod UID; a pod without stats goes first.
///
/// `rankMemoryPressure`, `rankPIDPressure` and `rankDiskPressureFunc`
/// (helpers.go:819-836).
pub fn rank_pods_for_eviction<'a>(
    pods: &'a [Pod],
    stats: &HashMap<String, PodStats>,
    signal: EvictionSignal,
    dedicated_image_fs: bool,
) -> Vec<&'a Pod> {
    let resource = starved_resource(signal);
    let priority = |p: &Pod| p.spec.as_ref().and_then(|s| s.priority).unwrap_or(0);
    // (above its requests, usage over the request) of a pod with stats.
    let zero = Quantity::from_value(0, Format::BinarySI);
    let usage = |pod: &Pod, s: &PodStats| -> (bool, Quantity) {
        match resource {
            "pids" => (
                false,
                Quantity::from_value(
                    i64::try_from(s.process_count).unwrap_or(i64::MAX),
                    Format::DecimalSI,
                ),
            ),
            "memory" => {
                let request = request_quantity(pod, "memory");
                against_request(i128::from(s.memory_working_set_bytes), request, request)
            }
            _ => {
                let fs = measured_fs(signal, dedicated_image_fs);
                let used = pod_disk_usage(pod, s, fs, resource == "inodes");
                // `exceedDiskRequests` compares with the requests of the disk
                // resource (none for inodes), `disk` subtracts the
                // ephemeral-storage request from either usage.
                against_request(
                    used,
                    request_quantity(pod, resource),
                    request_quantity(pod, "ephemeral-storage"),
                )
            }
        }
    };
    let mut ranked: Vec<(&Pod, Option<(bool, Quantity)>)> = pods
        .iter()
        .filter(|pod| {
            let critical = is_critical_pod(pod);
            if critical {
                debug!(
                    "Eviction manager: cannot evict a critical pod {}",
                    pod.metadata.name
                );
            }
            !critical
        })
        .map(|pod| {
            let usage = stats.get(&pod.metadata.uid).map(|s| usage(pod, s));
            (pod, usage)
        })
        .collect();
    ranked.sort_by(|(p1, u1), (p2, u2)| {
        // A pod without stats goes first. Then: above its requests, the lower
        // priority, the most above the request. PIDs rank by priority first.
        let missing = u2.is_none().cmp(&u1.is_none());
        let (above1, over1) = u1.unwrap_or((false, zero));
        let (above2, over2) = u2.unwrap_or((false, zero));
        let priority = priority(p1).cmp(&priority(p2));
        let most = over2.cmp_value(&over1);
        if resource == "pids" {
            priority.then(missing).then(most)
        } else {
            missing.then(above2.cmp(&above1)).then(priority).then(most)
        }
    });
    ranked.into_iter().map(|(pod, _)| pod).collect()
}

/// Whether any limit [`local_storage_eviction`] enforces is set, so that
/// usage is only collected for pods that have one.
pub fn has_local_storage_limit(pod: &Pod) -> bool {
    pod_limits(pod).contains_key("ephemeral-storage")
        || pod.spec.iter().any(|s| {
            s.volumes
                .iter()
                .flatten()
                .any(|v| v.empty_dir.as_ref().is_some_and(|e| e.size_limit.is_some()))
        })
}

/// Whether [`local_storage_eviction`] has to look at this pod: active (not in
/// a terminal phase), with a limit, and not critical.
pub fn is_local_storage_candidate(pod: &Pod) -> bool {
    let phase = pod.status.as_ref().and_then(|s| s.phase.as_ref());
    !matches!(phase, Some(Phase::Succeeded | Phase::Failed))
        && has_local_storage_limit(pod)
        && !is_critical_pod(pod)
}

/// `localStorageEviction` for one pod (pkg/kubelet/eviction/eviction_manager.go
/// :508-609): the message to evict it with when an emptyDir `sizeLimit`, the
/// pod's ephemeral-storage limit or a container's is exceeded, in that order.
pub fn local_storage_eviction(
    pod: &Pod,
    usage: &LocalStorageUsage,
    dedicated_image_fs: bool,
) -> Option<(&'static str, String)> {
    let spec = pod.spec.as_ref()?;
    // `Quantity.Cmp`: exact, without rounding the limit to whole bytes.
    let exceeds = |used: u64, limit: &Quantity| {
        let used = i64::try_from(used).unwrap_or(i64::MAX);
        limit.cmp_value(&Quantity::from_value(used, Format::BinarySI)) == std::cmp::Ordering::Less
    };

    // `emptyDirLimitEviction` (:534-556).
    for volume in spec.volumes.iter().flatten() {
        let Some(limit) = volume
            .empty_dir
            .as_ref()
            .and_then(|e| e.size_limit.as_deref())
            .and_then(|l| Quantity::parse(l).ok())
            .filter(|l| !l.is_zero() && !l.is_negative())
        else {
            continue;
        };
        if usage
            .volumes
            .get(&volume.name)
            .is_some_and(|used| exceeds(*used, &limit))
        {
            let message = format!(
                "Usage of EmptyDir volume {:?} exceeds the limit {:?}. ",
                volume.name,
                limit.canonical_string()
            );
            return Some(("emptydirfs.limit", message));
        }
    }

    // `podEphemeralStorageLimitEviction` (:558-581).
    if let Some(limit) = pod_limits(pod).get("ephemeral-storage") {
        let total = usage
            .containers
            .iter()
            .flat_map(|c| [c.rootfs_bytes, c.log_bytes])
            .chain(usage.volumes.values().copied())
            // `calcEphemeralStorage` (stats/helper.go) adds the managed hosts file.
            .chain([usage.etc_hosts_bytes])
            .fold(0u64, u64::saturating_add);
        if exceeds(total, limit) {
            let message = format!(
                "Pod ephemeral local storage usage exceeds the total limit of containers {}. ",
                limit.canonical_string()
            );
            return Some(("ephemeralpodfs.limit", message));
        }
    }

    // `containerEphemeralStorageLimitEviction` (:583-609).
    for stats in &usage.containers {
        let Some(limit) = spec
            .containers
            .iter()
            .find(|c| c.name == stats.name)
            .and_then(|c| {
                c.resources
                    .as_ref()?
                    .limits
                    .as_ref()?
                    .get("ephemeral-storage")
            })
            .and_then(|l| Quantity::parse(l).ok())
            .filter(|l| !l.is_zero())
        else {
            continue;
        };
        let rootfs = if dedicated_image_fs {
            0
        } else {
            stats.rootfs_bytes
        };
        if exceeds(stats.log_bytes.saturating_add(rootfs), &limit) {
            let message = format!(
                "Container {} exceeded its local ephemeral storage limit {:?}. ",
                stats.name,
                limit.canonical_string()
            );
            return Some(("ephemeralcontainerfs.limit", message));
        }
    }
    None
}
