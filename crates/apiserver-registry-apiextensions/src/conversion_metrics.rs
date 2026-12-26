//! CRD conversion webhook metrics
//! (apiextensions-apiserver/pkg/apiserver/conversion/metrics.go).

use kubernetes_rs_common::observability::TrackReset;
use std::sync::LazyLock;
use std::time::Duration;

/// `ConversionWebhookErrorType`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ConversionWebhookFailure {
    Call,
    Malformed,
    Partial,
    InvalidConvertedObject,
}

impl ConversionWebhookFailure {
    fn label(self) -> &'static str {
        match self {
            Self::Call => "conversion_webhook_call_failure",
            Self::Malformed => "conversion_webhook_malformed_response_failure",
            Self::Partial => "conversion_webhook_partial_response_failure",
            Self::InvalidConvertedObject => "conversion_webhook_invalid_converted_object_failure",
        }
    }
}

fn register<C: TrackReset + prometheus::core::Collector + Clone + 'static>(collector: C) -> C {
    let _ = kubernetes_rs_common::observability::register_tracked(
        prometheus::default_registry(),
        &collector,
    );
    collector
}

static REQUESTS: LazyLock<prometheus::IntCounterVec> = LazyLock::new(|| {
    register(
        prometheus::IntCounterVec::new(
            prometheus::Opts::new(
                "apiserver_conversion_webhook_request_total",
                "Counter for conversion webhook requests with success/failure and failure error type",
            ),
            &["result", "failure_type"],
        )
        .expect("metric options are valid"),
    )
});

static REQUEST_DURATION: LazyLock<prometheus::HistogramVec> = LazyLock::new(|| {
    register(
        prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "apiserver_conversion_webhook_duration_seconds",
                "Conversion webhook request latency",
            )
            .buckets(vec![
                0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 45.0, 60.0,
            ]),
            &["result", "failure_type"],
        )
        .expect("metric options are valid"),
    )
});

static CRD_DURATION: LazyLock<prometheus::HistogramVec> = LazyLock::new(|| {
    register(
        prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "apiserver_crd_conversion_webhook_duration_seconds",
                "CRD webhook conversion duration in seconds",
            )
            .buckets(
                prometheus::exponential_buckets(0.001, 2.0, 15).expect("bucket spec is valid"),
            ),
            &["crd_name", "from_version", "to_version", "succeeded"],
        )
        .expect("metric options are valid"),
    )
});

fn observe(elapsed: Duration, result: &str, failure: &str) {
    REQUESTS.with_label_values(&[result, failure]).inc();
    REQUEST_DURATION
        .with_label_values(&[result, failure])
        .observe(elapsed.as_secs_f64());
}

pub(crate) fn observe_success(elapsed: Duration) {
    observe(elapsed, "success", "");
}

pub(crate) fn observe_failure(elapsed: Duration, failure: ConversionWebhookFailure) {
    observe(elapsed, "failure", failure.label());
}

pub(crate) fn observe_crd_conversion(
    crd_name: &str,
    from_version: &str,
    to_version: &str,
    succeeded: bool,
    elapsed: Duration,
) {
    let succeeded = if succeeded { "true" } else { "false" };
    CRD_DURATION
        .with_label_values(&[crd_name, from_version, to_version, succeeded])
        .observe(elapsed.as_secs_f64());
}
