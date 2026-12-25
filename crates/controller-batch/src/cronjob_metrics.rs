//! Port of `pkg/controller/cronjob/metrics/metrics.go`.

use kubernetes_rs_common::observability::register_vec;
use prometheus::{default_registry, exponential_buckets, Histogram, HistogramOpts};
use std::sync::LazyLock;

/// `CronJobCreationSkew`.
pub static JOB_CREATION_SKEW_SECONDS: LazyLock<Histogram> = LazyLock::new(|| {
    let buckets = exponential_buckets(1.0, 2.0, 10).expect("valid buckets");
    let h = Histogram::with_opts(
        HistogramOpts::new(
            "job_creation_skew_duration_seconds",
            "[STABLE] Time between when a cronjob is scheduled to be run, and when the \
             corresponding job is created",
        )
        .subsystem("cronjob_controller")
        .buckets(buckets),
    )
    .expect("valid metric");
    let _ = register_vec(default_registry(), &h);
    h
});
