//! `apiserver_request_timestamp_comparison_time`.
//!
//! Port of `requestTimestampComparisonDuration`
//! (`staging/src/k8s.io/apiserver/pkg/endpoints/metrics/metrics.go:275-286`, ALPHA)
//! and `RecordTimestampComparisonLatency` (`:483-485`). It times the comparison of
//! the old and new object in an UPDATE or PATCH that
//! `IgnoreManagedFieldsTimestampsTransformer` makes; `code_path` is the
//! transformer's `outcome`: `unequal_objects_fast`, `equal_objects`,
//! `unequal_objects_slow` or `error`.

use prometheus::{HistogramOpts, HistogramVec};
use std::sync::LazyLock;
use std::time::Duration;

static TIMESTAMP_COMPARISON_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    let h = HistogramVec::new(
        HistogramOpts::new(
            "apiserver_request_timestamp_comparison_time",
            "[ALPHA] Time taken for comparison of old vs new objects in UPDATE or PATCH requests",
        )
        .buckets(vec![
            0.0001, 0.0003, 0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 1.0, 5.0,
        ]),
        &["code_path"],
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &h);
    h
});

/// `metrics.RecordTimestampComparisonLatency`.
pub fn record_timestamp_comparison_latency(code_path: &str, elapsed: Duration) {
    TIMESTAMP_COMPARISON_DURATION
        .with_label_values(&[code_path])
        .observe(elapsed.as_secs_f64());
}

/// The number of observations recorded for `code_path` (for tests).
pub fn timestamp_comparison_count(code_path: &str) -> u64 {
    TIMESTAMP_COMPARISON_DURATION
        .with_label_values(&[code_path])
        .get_sample_count()
}
