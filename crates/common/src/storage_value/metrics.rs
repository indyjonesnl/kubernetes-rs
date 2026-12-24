//! Port of `apiserver/pkg/storage/value/metrics.go`: the value transformation
//! and data encryption key generation metrics. The
//! `envelope_transformation_cache_misses_total` counter belongs to the KMS
//! envelope transformer, which is not ported.

use std::sync::LazyLock;
use std::time::Duration;

use prometheus::{
    exponential_buckets, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, Opts,
};

use crate::observability::register_tracked;

static TRANSFORMER_LATENCIES: LazyLock<HistogramVec> = LazyLock::new(|| {
    let opts = HistogramOpts::new(
        "apiserver_storage_transformation_duration_seconds",
        "[ALPHA] Latencies in seconds of value transformation operations.",
    )
    .buckets(exponential_buckets(5e-6, 2.0, 25).expect("valid buckets"));
    let h = HistogramVec::new(opts, &["transformation_type", "transformer_prefix"])
        .expect("valid metric");
    let _ = register_tracked(prometheus::default_registry(), &h);
    h
});

static TRANSFORMER_OPERATIONS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let opts = Opts::new(
        "apiserver_storage_transformation_operations_total",
        "[ALPHA] Total number of transformations. Successful transformation will have a status 'OK' and a varied status string when the transformation fails. The status, resource, and transformation_type fields can be used for alerting purposes. For example, you can monitor for encryption/decryption failures using the transformation_type (e.g., from_storage for decryption and to_storage for encryption). Additionally, these fields can be used to ensure that the correct transformers are applied to each resource.",
    );
    let c = IntCounterVec::new(
        opts,
        &[
            "resource",
            "transformation_type",
            "transformer_prefix",
            "status",
        ],
    )
    .expect("valid metric");
    let _ = register_tracked(prometheus::default_registry(), &c);
    c
});

static DATA_KEY_GENERATION_LATENCIES: LazyLock<Histogram> = LazyLock::new(|| {
    let opts = HistogramOpts::new(
        "apiserver_storage_data_key_generation_duration_seconds",
        "[ALPHA] Latencies in seconds of data encryption key(DEK) generation operations.",
    )
    .buckets(exponential_buckets(5e-6, 2.0, 14).expect("valid buckets"));
    let h = Histogram::with_opts(opts).expect("valid metric");
    let _ = prometheus::default_registry().register(Box::new(h.clone()));
    h
});

static DATA_KEY_GENERATION_FAILURES_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    let c = IntCounter::new(
        "apiserver_storage_data_key_generation_failures_total",
        "[ALPHA] Total number of failed data encryption key(DEK) generation operations.",
    )
    .expect("valid metric");
    let _ = prometheus::default_registry().register(Box::new(c.clone()));
    c
});

/// `RegisterMetrics`: every family at once, not at its first record.
pub(super) fn register_metrics() {
    LazyLock::force(&TRANSFORMER_LATENCIES);
    LazyLock::force(&TRANSFORMER_OPERATIONS_TOTAL);
    LazyLock::force(&DATA_KEY_GENERATION_LATENCIES);
    LazyLock::force(&DATA_KEY_GENERATION_FAILURES_TOTAL);
}

/// `RecordTransformation`. `error` is the failed operation's; every error here
/// is a non-gRPC one (`getErrorCode`), as only the KMS plugins speak gRPC.
pub(super) fn record_transformation(
    resource: &str,
    transformation_type: &str,
    transformer_prefix: &[u8],
    elapsed: Duration,
    failed: bool,
) {
    register_metrics();
    let prefix = String::from_utf8_lossy(transformer_prefix);
    let status = if failed { "unknown-non-grpc" } else { "OK" };
    TRANSFORMER_OPERATIONS_TOTAL
        .with_label_values(&[resource, transformation_type, &prefix, status])
        .inc();
    if !failed {
        TRANSFORMER_LATENCIES
            .with_label_values(&[transformation_type, &prefix])
            .observe(elapsed.as_secs_f64());
    }
}

/// `RecordDataKeyGeneration`.
pub(super) fn record_data_key_generation(elapsed: Duration, failed: bool) {
    register_metrics();
    if failed {
        DATA_KEY_GENERATION_FAILURES_TOTAL.inc();
    } else {
        DATA_KEY_GENERATION_LATENCIES.observe(elapsed.as_secs_f64());
    }
}
