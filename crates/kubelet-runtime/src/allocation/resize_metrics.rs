//! The in-place pod resize kubelet metrics (`pkg/kubelet/metrics/metrics.go`:
//! keys `:173-178`, definitions `:1131-1200`, buckets `:214-215`), registered
//! under the `InPlacePodVerticalScaling` gate (`:1306-1313`).

use prometheus::{
    HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
};
use std::sync::{LazyLock, Once};

fn opts(name: &str, help: &str) -> Opts {
    Opts::new(name, format!("[ALPHA] {help}")).namespace("kubelet")
}

fn counter_vec(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    IntCounterVec::new(opts(name, help), labels).expect("valid counter")
}

/// `ContainerRequestedResizes`.
pub static CONTAINER_REQUESTED_RESIZES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "container_requested_resizes_total",
        "Number of requested resizes, counted at the container level. Different resources on the same container are counted separately. The 'requirement' label refers to 'memory' or 'limits'; the 'operation' label can be one of 'add', 'remove', 'increase' or 'decrease'.",
        &["resource", "requirement", "operation"],
    )
});

/// `PodResizeDurationMilliseconds`.
pub static POD_RESIZE_DURATION_MILLISECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    let buckets = vec![
        10.0, 50.0, 100.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0, 20000.0, 30000.0, 60000.0,
        120000.0, 300000.0, 600000.0,
    ];
    HistogramVec::new(
        HistogramOpts::from(opts(
            "pod_resize_duration_milliseconds",
            "Duration in milliseconds to actuate a pod resize",
        ))
        .buckets(buckets),
        &["success"],
    )
    .expect("valid histogram")
});

/// `PodPendingResizes`.
pub static POD_PENDING_RESIZES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        opts("pod_pending_resizes", "Number of pending resizes for pods."),
        &["reason"],
    )
    .expect("valid gauge")
});

/// `PodInfeasibleResizes`.
pub static POD_INFEASIBLE_RESIZES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "pod_infeasible_resizes_total",
        "Number of infeasible resizes for pods.",
        &["reason_detail"],
    )
});

/// `PodInProgressResizes`.
pub static POD_IN_PROGRESS_RESIZES: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::with_opts(opts(
        "pod_in_progress_resizes",
        "Number of in-progress resizes for pods.",
    ))
    .expect("valid gauge")
});

/// `PodDeferredAcceptedResizes`.
pub static POD_DEFERRED_ACCEPTED_RESIZES: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter_vec(
        "pod_deferred_accepted_resizes_total",
        "Cumulative number of resizes that were accepted after being deferred.",
        &["retry_trigger"],
    )
});

static REGISTER: Once = Once::new();

/// `legacyregistry.MustRegister` of the six resize metrics. The caller holds
/// the `InPlacePodVerticalScaling` gate.
pub fn register_resize_metrics() {
    REGISTER.call_once(|| {
        let registry: &Registry = prometheus::default_registry();
        use kubernetes_rs_common::observability::register_tracked as track;
        let _ = track(registry, &*CONTAINER_REQUESTED_RESIZES);
        let _ = track(registry, &*POD_RESIZE_DURATION_MILLISECONDS);
        let _ = track(registry, &*POD_PENDING_RESIZES);
        let _ = track(registry, &*POD_INFEASIBLE_RESIZES);
        let _ = track(registry, &*POD_IN_PROGRESS_RESIZES);
        let _ = track(registry, &*POD_DEFERRED_ACCEPTED_RESIZES);
    });
}
