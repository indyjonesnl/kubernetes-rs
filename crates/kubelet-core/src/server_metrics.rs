//! Port of `pkg/kubelet/server/metrics/metrics.go`: `HTTPRequests` (`:35-46`),
//! `HTTPRequestsDuration` (`:48-58`), `HTTPInflightRequests` (`:60-69`),
//! `VolumeStatCalDuration` (`:70-80`), `Register` (`:84-91`) and
//! `CollectVolumeStatCalDuration` (`:98-101`).
//!
//! `legacyregistry` is `prometheus::default_registry()`, which the kubelet's
//! `/metrics` also gathers. Upstream registers in `Register()` (`:84-91`,
//! `sync.Once`); here registration happens once on first collection. A
//! `HistogramVec` with no children exposes no series, so the served body is
//! identical to registering eagerly.

use prometheus::{CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts};
use std::sync::{LazyLock, Once};
use std::time::Instant;

/// `kubeletSubsystem` (`metrics.go`).
const KUBELET_SUBSYSTEM: &str = "kubelet";

/// `VolumeStatCalDuration` (`metrics.go:69-79`): `Buckets: metrics.DefBuckets`
/// is `prometheus.DefBuckets`, the crate's default buckets. The metric is
/// `StabilityLevel: metrics.ALPHA` (`metrics.go:75`), so component-base
/// prefixes the served help with `[ALPHA] ` (`component-base/metrics/opts.go:193-198`).
static VOLUME_STAT_CAL_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            format!("{KUBELET_SUBSYSTEM}_volume_metric_collection_duration_seconds"),
            "[ALPHA] Duration in seconds to calculate volume stats",
        ),
        &["metric_source"],
    )
    .expect("valid volume stat histogram definition")
});

/// The label names shared by the three HTTP metrics (`metrics.go:45,57,68`).
/// `server_type` differentiates the readonly and readwrite server;
/// `long_running` marks exec/attach/portforward/debug.
const HTTP_LABELS: [&str; 4] = ["method", "path", "server_type", "long_running"];

/// `HTTPRequests` (`metrics.go:35-46`), `StabilityLevel: ALPHA`.
pub static HTTP_REQUESTS: LazyLock<CounterVec> = LazyLock::new(|| {
    CounterVec::new(
        Opts::new(
            format!("{KUBELET_SUBSYSTEM}_http_requests_total"),
            "[ALPHA] Number of the http requests received since the server started",
        ),
        &HTTP_LABELS,
    )
    .expect("valid http requests counter definition")
});

/// `HTTPRequestsDuration` (`metrics.go:48-58`): `Buckets: metrics.DefBuckets`.
pub static HTTP_REQUESTS_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            format!("{KUBELET_SUBSYSTEM}_http_requests_duration_seconds"),
            "[ALPHA] Duration in seconds to serve http requests",
        ),
        &HTTP_LABELS,
    )
    .expect("valid http requests duration definition")
});

/// `HTTPInflightRequests` (`metrics.go:60-69`).
pub static HTTP_INFLIGHT_REQUESTS: LazyLock<GaugeVec> = LazyLock::new(|| {
    GaugeVec::new(
        Opts::new(
            format!("{KUBELET_SUBSYSTEM}_http_inflight_requests"),
            "[ALPHA] Number of the inflight http requests",
        ),
        &HTTP_LABELS,
    )
    .expect("valid http inflight gauge definition")
});

/// `PodWorkerStartDuration` (pkg/kubelet/metrics/metrics.go:327-336).
pub static POD_WORKER_START_DURATION: LazyLock<prometheus::Histogram> = LazyLock::new(|| {
    prometheus::Histogram::with_opts(HistogramOpts::new(
        format!("{KUBELET_SUBSYSTEM}_pod_worker_start_duration_seconds"),
        "[ALPHA] Duration in seconds from kubelet seeing a pod to starting a worker.",
    ))
    .expect("valid pod worker start histogram definition")
});

/// `DevicePluginRegistrationCount` (pkg/kubelet/metrics/metrics.go:493-503).
pub static DEVICE_PLUGIN_REGISTRATION_COUNT: LazyLock<CounterVec> = LazyLock::new(|| {
    CounterVec::new(
        Opts::new(
            format!("{KUBELET_SUBSYSTEM}_device_plugin_registration_total"),
            "[ALPHA] Cumulative number of device plugin registrations. Broken down by resource name.",
        ),
        &["resource_name"],
    )
    .expect("valid device plugin registration counter definition")
});

/// `GracefulShutdownStartTime` (pkg/kubelet/metrics/metrics.go:790-798).
pub static GRACEFUL_SHUTDOWN_START_TIME: LazyLock<prometheus::Gauge> = LazyLock::new(|| {
    prometheus::Gauge::with_opts(Opts::new(
        format!("{KUBELET_SUBSYSTEM}_graceful_shutdown_start_time_seconds"),
        "[ALPHA] Last graceful shutdown start time since unix epoch in seconds",
    ))
    .expect("valid graceful shutdown start time gauge definition")
});

/// `GracefulShutdownEndTime` (pkg/kubelet/metrics/metrics.go:800-808).
pub static GRACEFUL_SHUTDOWN_END_TIME: LazyLock<prometheus::Gauge> = LazyLock::new(|| {
    prometheus::Gauge::with_opts(Opts::new(
        format!("{KUBELET_SUBSYSTEM}_graceful_shutdown_end_time_seconds"),
        "[ALPHA] Last graceful shutdown end time since unix epoch in seconds",
    ))
    .expect("valid graceful shutdown end time gauge definition")
});

/// `CgroupVersion` (pkg/kubelet/metrics/metrics.go:1038-1045).
pub static CGROUP_VERSION: LazyLock<prometheus::Gauge> = LazyLock::new(|| {
    prometheus::Gauge::with_opts(Opts::new(
        format!("{KUBELET_SUBSYSTEM}_cgroup_version"),
        "[ALPHA] cgroup version on the hosts.",
    ))
    .expect("valid cgroup version gauge definition")
});

/// `DesiredPodCount` (pkg/kubelet/metrics/metrics.go:646-655).
pub static DESIRED_POD_COUNT: LazyLock<prometheus::IntGaugeVec> = LazyLock::new(|| {
    prometheus::IntGaugeVec::new(
        Opts::new(
            format!("{KUBELET_SUBSYSTEM}_desired_pods"),
            "[ALPHA] The number of pods the kubelet is being instructed to run. static is true if the pod is not from the apiserver.",
        ),
        &["static"],
    )
    .expect("valid desired pods gauge definition")
});

/// `ActivePodCount` (pkg/kubelet/metrics/metrics.go:656-665).
pub static ACTIVE_POD_COUNT: LazyLock<prometheus::IntGaugeVec> = LazyLock::new(|| {
    prometheus::IntGaugeVec::new(
        Opts::new(
            format!("{KUBELET_SUBSYSTEM}_active_pods"),
            "[ALPHA] The number of pods the kubelet considers active and which are being considered when admitting new pods. static is true if the pod is not from the apiserver.",
        ),
        &["static"],
    )
    .expect("valid active pods gauge definition")
});

/// `MirrorPodCount` (pkg/kubelet/metrics/metrics.go:666-674).
pub static MIRROR_POD_COUNT: LazyLock<prometheus::IntGauge> = LazyLock::new(|| {
    prometheus::IntGauge::with_opts(Opts::new(
        format!("{KUBELET_SUBSYSTEM}_mirror_pods"),
        "[ALPHA] The number of mirror pods the kubelet will try to create (one per admitted static pod)",
    ))
    .expect("valid mirror pods gauge definition")
});

/// `ManagedEphemeralContainers` (pkg/kubelet/metrics/metrics.go:780-788), kept
/// by the pod manager (`updateMetrics`, pod/pod_manager.go:157-169).
pub static MANAGED_EPHEMERAL_CONTAINERS: LazyLock<prometheus::IntGauge> = LazyLock::new(|| {
    prometheus::IntGauge::with_opts(Opts::new(
        format!("{KUBELET_SUBSYSTEM}_managed_ephemeral_containers"),
        "[ALPHA] Current number of ephemeral containers in pods managed by this kubelet.",
    ))
    .expect("valid managed ephemeral containers gauge definition")
});

/// `LifecycleHandlerHTTPFallbacks` (pkg/kubelet/metrics/metrics.go:810-817).
pub static LIFECYCLE_HANDLER_HTTP_FALLBACKS: LazyLock<prometheus::IntCounter> = LazyLock::new(
    || {
        prometheus::IntCounter::with_opts(Opts::new(
            format!("{KUBELET_SUBSYSTEM}_lifecycle_handler_http_fallbacks_total"),
            "[ALPHA] The number of times lifecycle handlers successfully fell back to http from https.",
        ))
        .expect("valid lifecycle handler fallback counter definition")
    },
);

static REGISTER_METRICS: Once = Once::new();

/// `Register` (`metrics.go:84-91`): `registerMetrics.Do(...)` over the same
/// four collectors, in the same order. Upstream calls it from
/// `NewMainKubelet` (`pkg/kubelet/kubelet.go:1686`).
pub fn register() {
    REGISTER_METRICS.call_once(|| {
        let r = prometheus::default_registry();
        // metrics.go:1228-1230: RuntimeOperations{,Duration,Errors}.
        kubernetes_rs_cri::metrics::register(r).expect("runtime operation metrics registered once");
        kubernetes_rs_common::observability::register_vec(r, &*HTTP_REQUESTS)
            .expect("http requests counter registered once");
        kubernetes_rs_common::observability::register_vec(r, &*HTTP_REQUESTS_DURATION)
            .expect("http requests duration registered once");
        kubernetes_rs_common::observability::register_vec(r, &*HTTP_INFLIGHT_REQUESTS)
            .expect("http inflight gauge registered once");
        r.register(Box::new(POD_WORKER_START_DURATION.clone()))
            .expect("pod worker start histogram registered once");
        kubernetes_rs_common::observability::register_vec(
            prometheus::default_registry(),
            &*VOLUME_STAT_CAL_DURATION,
        )
        .expect("volume stat histogram registered once");
        // metrics.go:1234: DevicePluginRegistrationCount.
        kubernetes_rs_common::observability::register_vec(r, &*DEVICE_PLUGIN_REGISTRATION_COUNT)
            .expect("device plugin registration counter registered once");
        // metrics.go:1244: ManagedEphemeralContainers.
        r.register(Box::new(MANAGED_EPHEMERAL_CONTAINERS.clone()))
            .expect("managed ephemeral containers gauge registered once");
        // metrics.go:1287: LifecycleHandlerHTTPFallbacks.
        kubernetes_rs_common::observability::register_tracked(
            r,
            &*LIFECYCLE_HANDLER_HTTP_FALLBACKS,
        )
        .expect("lifecycle handler fallback counter registered once");
        r.register(Box::new(CGROUP_VERSION.clone()))
            .expect("cgroup version gauge registered once");
        // metrics.go:1238-1240.
        kubernetes_rs_common::observability::register_vec(r, &*DESIRED_POD_COUNT)
            .expect("desired pods gauge registered once");
        kubernetes_rs_common::observability::register_vec(r, &*ACTIVE_POD_COUNT)
            .expect("active pods gauge registered once");
        r.register(Box::new(MIRROR_POD_COUNT.clone()))
            .expect("mirror pods gauge registered once");
        // metrics.go:1281-1285.
        if kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::GracefulNodeShutdown,
        ) && kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::GracefulNodeShutdownBasedOnPodPriority,
        ) {
            r.register(Box::new(GRACEFUL_SHUTDOWN_START_TIME.clone()))
                .expect("graceful shutdown start gauge registered once");
            r.register(Box::new(GRACEFUL_SHUTDOWN_END_TIME.clone()))
                .expect("graceful shutdown end gauge registered once");
        }
    });
}

/// `CollectVolumeStatCalDuration` (`metrics.go:98-101`): observes the seconds
/// since `start` under `metric_source`.
pub fn collect_volume_stat_cal_duration(metric_source: &str, start: Instant) {
    register();
    VOLUME_STAT_CAL_DURATION
        .with_label_values(&[metric_source])
        .observe(start.elapsed().as_secs_f64());
}
