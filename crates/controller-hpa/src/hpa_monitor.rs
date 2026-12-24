//! Port of `pkg/controller/podautoscaler/monitor`. The series live in the
//! process-wide prometheus registry, this project's `legacyregistry`.

use kubernetes_rs_common::observability::register_tracked;
use prometheus::{
    default_registry, exponential_buckets, GaugeVec, HistogramOpts, HistogramVec, IntCounterVec,
    IntGauge, Opts,
};
use std::sync::LazyLock;
use std::time::Duration;

const SUBSYSTEM: &str = "horizontal_pod_autoscaler_controller";

/// `monitor.ActionLabel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum Action {
    ScaleUp,
    ScaleDown,
    #[default]
    None,
}

impl Action {
    /// The change from `current` to `proposal`.
    pub(crate) fn between(current: i32, proposal: i32) -> Self {
        match proposal.cmp(&current) {
            std::cmp::Ordering::Greater => Self::ScaleUp,
            std::cmp::Ordering::Less => Self::ScaleDown,
            std::cmp::Ordering::Equal => Self::None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::ScaleUp => "scale_up",
            Self::ScaleDown => "scale_down",
            Self::None => "none",
        }
    }
}

/// `monitor.ErrorLabel`: `spec` is upstream's `errSpec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ErrorKind {
    Spec,
    Internal,
    #[default]
    None,
}

impl ErrorKind {
    fn label(self) -> &'static str {
        match self {
            Self::Spec => "spec",
            Self::Internal => "internal",
            Self::None => "none",
        }
    }
}

fn register<C>(collector: C) -> C
where
    C: prometheus::core::Collector
        + kubernetes_rs_common::observability::TrackReset
        + Clone
        + 'static,
{
    let _ = register_tracked(default_registry(), &collector);
    collector
}

fn counter(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    register(
        IntCounterVec::new(Opts::new(name, help).subsystem(SUBSYSTEM), labels)
            .expect("valid metric"),
    )
}

/// `metrics.ExponentialBuckets(0.001, 2, 15)`.
fn histogram(name: &str, help: &str, labels: &[&str]) -> HistogramVec {
    let buckets = exponential_buckets(0.001, 2.0, 15).expect("valid buckets");
    let opts = HistogramOpts::new(name, help)
        .subsystem(SUBSYSTEM)
        .buckets(buckets);
    register(HistogramVec::new(opts, labels).expect("valid metric"))
}

static RECONCILIATIONS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "reconciliations_total",
        "Number of reconciliations of HPA controller. The label 'action' should be either \
         'scale_down', 'scale_up', or 'none'. Also, the label 'error' should be either 'spec', \
         'internal', or 'none'. Note that if both spec and internal errors happen during a \
         reconciliation, the first one to occur is reported in `error` label.",
        &["action", "error"],
    )
});

static RECONCILIATION_DURATION_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "reconciliation_duration_seconds",
        "The time(seconds) that the HPA controller takes to reconcile once. The label 'action' \
         should be either 'scale_down', 'scale_up', or 'none'. Also, the label 'error' should be \
         either 'spec', 'internal', or 'none'. Note that if both spec and internal errors happen \
         during a reconciliation, the first one to occur is reported in `error` label.",
        &["action", "error"],
    )
});

static METRIC_COMPUTATION_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "metric_computation_total",
        "Number of metric computations. The label 'action' should be either 'scale_down', \
         'scale_up', or 'none'. Also, the label 'error' should be either 'spec', 'internal', or \
         'none'. The label 'metric_type' corresponds to HPA.spec.metrics[*].type",
        &["action", "error", "metric_type"],
    )
});

static METRIC_COMPUTATION_DURATION_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
    histogram(
        "metric_computation_duration_seconds",
        "The time(seconds) that the HPA controller takes to calculate one metric. The label \
         'action' should be either 'scale_down', 'scale_up', or 'none'. The label 'error' should \
         be either 'spec', 'internal', or 'none'. The label 'metric_type' corresponds to \
         HPA.spec.metrics[*].type",
        &["action", "error", "metric_type"],
    )
});

static NUM_HORIZONTAL_POD_AUTOSCALERS: LazyLock<IntGauge> = LazyLock::new(|| {
    let gauge = IntGauge::with_opts(
        Opts::new(
            "num_horizontal_pod_autoscalers",
            "Current number of controlled HPA objects.",
        )
        .subsystem(SUBSYSTEM),
    )
    .expect("valid metric");
    let _ = default_registry().register(Box::new(gauge.clone()));
    gauge
});

static DESIRED_REPLICAS: LazyLock<GaugeVec> = LazyLock::new(|| {
    register(
        GaugeVec::new(
            Opts::new(
                "desired_replicas",
                "Current desired replica count for HPA objects.",
            )
            .subsystem(SUBSYSTEM),
            &["namespace", "hpa_name"],
        )
        .expect("valid metric"),
    )
});

/// `monitor.Register`: every collector is registered when the controller is
/// built, so the unlabelled gauge is exposed before any HPA exists.
pub(crate) fn register_metrics() {
    LazyLock::force(&RECONCILIATIONS_TOTAL);
    LazyLock::force(&RECONCILIATION_DURATION_SECONDS);
    LazyLock::force(&METRIC_COMPUTATION_TOTAL);
    LazyLock::force(&METRIC_COMPUTATION_DURATION_SECONDS);
    LazyLock::force(&NUM_HORIZONTAL_POD_AUTOSCALERS);
    LazyLock::force(&DESIRED_REPLICAS);
}

pub(crate) fn observe_reconciliation(action: Action, error: ErrorKind, duration: Duration) {
    let labels = [action.label(), error.label()];
    RECONCILIATIONS_TOTAL.with_label_values(&labels).inc();
    RECONCILIATION_DURATION_SECONDS
        .with_label_values(&labels)
        .observe(duration.as_secs_f64());
}

pub(crate) fn observe_metric_computation(
    action: Action,
    error: ErrorKind,
    duration: Duration,
    metric_type: &str,
) {
    let labels = [action.label(), error.label(), metric_type];
    METRIC_COMPUTATION_TOTAL.with_label_values(&labels).inc();
    METRIC_COMPUTATION_DURATION_SECONDS
        .with_label_values(&labels)
        .observe(duration.as_secs_f64());
}

/// `ObserveHPAAddition` / `ObserveHPADeletion`, as the number of known HPAs.
pub(crate) fn observe_hpa_count(count: usize) {
    NUM_HORIZONTAL_POD_AUTOSCALERS.set(count as i64);
}

pub(crate) fn observe_desired_replicas(namespace: &str, name: &str, desired: i32) {
    DESIRED_REPLICAS
        .with_label_values(&[namespace, name])
        .set(f64::from(desired));
}
