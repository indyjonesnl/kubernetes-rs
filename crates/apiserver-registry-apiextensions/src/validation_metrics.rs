//! `apiextensions_apiserver_validation_*` metrics.
//!
//! Port of `staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/
//! validation/metrics.go` (release-1.35).

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use prometheus::{exponential_buckets, Histogram, HistogramOpts};

static RATCHETING_TIME: LazyLock<Histogram> = LazyLock::new(|| {
    let h = Histogram::with_opts(
        HistogramOpts::new(
            "ratcheting_seconds",
            "[ALPHA] Time for comparison of old to new for the purposes of CRDValidationRatcheting during an UPDATE in seconds.",
        )
        .namespace("apiextensions_apiserver")
        .subsystem("validation")
        // Start 0.01ms with the last bucket being [~2.5s, +Inf)
        .buckets(exponential_buckets(0.00001, 4.0, 10).expect("valid buckets")),
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &h);
    h
});

/// `ValidationMetrics` (metrics.go:32-34). A strategy holds one, so a test can
/// swap its own in, as `TestMetrics` does with the Go package variable.
pub trait ValidationMetrics: Send + Sync {
    /// `ObserveRatchetingTime`.
    fn observe_ratcheting_time(&self, d: Duration);
}

struct PrometheusMetrics;

impl ValidationMetrics for PrometheusMetrics {
    fn observe_ratcheting_time(&self, d: Duration) {
        RATCHETING_TIME.observe(d.as_secs_f64());
    }
}

/// `Metrics` (metrics.go:36-46): the process's Prometheus histograms.
pub fn metrics() -> Arc<dyn ValidationMetrics> {
    Arc::new(PrometheusMetrics)
}
