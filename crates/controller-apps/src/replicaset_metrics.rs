//! Prometheus series for the ReplicaSet and ReplicationController controllers.
//!
//! Port of `pkg/controller/replicaset/metrics/metrics.go` (release-1.35). As
//! the other controller series (see `kubernetes_rs_controller_node`), a
//! process-global [`Registry`] stands in for `legacyregistry`.

use prometheus::proto::MetricFamily;
use prometheus::{exponential_buckets, Histogram, HistogramOpts, Registry};
use std::sync::LazyLock;

struct Series {
    registry: Registry,
    sorting_deletion_age_ratio: Histogram,
}

static SERIES: LazyLock<Series> = LazyLock::new(|| {
    let registry = Registry::new();
    let sorting_deletion_age_ratio = Histogram::with_opts(
        HistogramOpts::new(
            "sorting_deletion_age_ratio",
            "The ratio of chosen deleted pod's ages to the current youngest pod's age (at the time). Should be <2. The intent of this metric is to measure the rough efficacy of the LogarithmicScaleDown feature gate's effect on the sorting (and deletion) of pods when a replicaset scales down. This only considers Ready pods when calculating and reporting.",
        )
        .subsystem("replicaset_controller")
        .buckets(exponential_buckets(0.25, 2.0, 6).expect("valid buckets")),
    )
    .expect("valid opts");
    registry
        .register(Box::new(sorting_deletion_age_ratio.clone()))
        .expect("register once");
    Series {
        registry,
        sorting_deletion_age_ratio,
    }
});

/// `SortingDeletionAgeRatio.Observe`.
pub fn observe_sorting_deletion_age_ratio(ratio: f64) {
    SERIES.sorting_deletion_age_ratio.observe(ratio);
}

/// The controller's series. A histogram keeps its samples over a
/// `Registry.Reset`, as upstream's unlabelled one does.
pub fn families() -> Vec<MetricFamily> {
    SERIES.registry.gather()
}
