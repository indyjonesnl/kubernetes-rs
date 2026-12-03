//! Port of the `instrumentedRuntimeService` / `instrumentedImageManagerService`
//! wrappers (`pkg/kubelet/kuberuntime/instrumented_services.go`, release-1.35)
//! and the three metrics they feed, defined in
//! `pkg/kubelet/metrics/metrics.go:424-457`:
//!
//! - `kubelet_runtime_operations_total{operation_type}`
//! - `kubelet_runtime_operations_duration_seconds{operation_type}`
//! - `kubelet_runtime_operations_errors_total{operation_type}`
//!
//! Upstream wraps each `RuntimeService`/`ImageManagerService` method and, per
//! call, runs `recordOperation` (deferred, so it covers failed calls too:
//! count + duration) and `recordError` (error counter when `err != nil`). Here
//! every [`crate::CriClient`] method is wrapped with [`instrument_operation`]
//! using the same operation name upstream uses for the corresponding method.
//! Upstream does not special-case `codes.Unimplemented`: such a call is an
//! error like any other.
//!
//! Not ported: the OpenTelemetry tracing wrappers, and the
//! `RunPodSandboxDuration` / `RunPodSandboxErrors` per-runtime-handler metrics
//! `RunPodSandbox` additionally records.

use std::future::Future;
use std::sync::{LazyLock, Once};
use std::time::Instant;

use prometheus::{exponential_buckets, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry};

const OPERATION_TYPE: &str = "operation_type";

/// `RuntimeOperations` (`metrics.go:424-434`).
pub static RUNTIME_OPERATIONS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "runtime_operations_total",
            "[ALPHA] Cumulative number of runtime operations by operation type.",
        )
        .namespace("kubelet"),
        &[OPERATION_TYPE],
    )
    .expect("valid runtime operations counter")
});

/// `RuntimeOperationsDuration` (`metrics.go:435-446`):
/// `ExponentialBuckets(.005, 2.5, 14)`.
pub static RUNTIME_OPERATIONS_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "runtime_operations_duration_seconds",
            "[ALPHA] Duration in seconds of runtime operations. Broken down by operation type.",
        )
        .namespace("kubelet")
        .buckets(exponential_buckets(0.005, 2.5, 14).expect("valid buckets")),
        &[OPERATION_TYPE],
    )
    .expect("valid runtime operations duration histogram")
});

/// `RuntimeOperationsErrors` (`metrics.go:447-457`).
pub static RUNTIME_OPERATIONS_ERRORS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "runtime_operations_errors_total",
            "[ALPHA] Cumulative number of runtime operation errors by operation type.",
        )
        .namespace("kubelet"),
        &[OPERATION_TYPE],
    )
    .expect("valid runtime operations errors counter")
});

static REGISTER: Once = Once::new();

/// `legacyregistry.MustRegister` of the three collectors
/// (`metrics.go:1228-1230`). Registers at most once per process.
pub fn register(registry: &Registry) -> prometheus::Result<()> {
    let mut result = Ok(());
    REGISTER.call_once(|| {
        result = registry
            .register(Box::new(RUNTIME_OPERATIONS.clone()))
            .and_then(|_| registry.register(Box::new(RUNTIME_OPERATIONS_DURATION.clone())))
            .and_then(|_| registry.register(Box::new(RUNTIME_OPERATIONS_ERRORS.clone())));
    });
    result
}

/// `recordOperation`: count the operation and observe its duration.
fn record_operation(operation: &str, start: Instant) {
    RUNTIME_OPERATIONS.with_label_values(&[operation]).inc();
    RUNTIME_OPERATIONS_DURATION
        .with_label_values(&[operation])
        .observe(start.elapsed().as_secs_f64());
}

/// `recordError`: count the error when the operation failed.
fn record_error<T, E>(operation: &str, result: &Result<T, E>) {
    if result.is_err() {
        RUNTIME_OPERATIONS_ERRORS
            .with_label_values(&[operation])
            .inc();
    }
}

/// The body of every `instrumentedRuntimeService` / `instrumentedImageManagerService`
/// method: run the call, then `recordError`, then (the deferred)
/// `recordOperation`. `operation` is the upstream operation name, e.g.
/// `"create_container"`.
pub async fn instrument_operation<T, E>(
    operation: &'static str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let start = Instant::now();
    let out = call.await;
    record_error(operation, &out);
    record_operation(operation, start);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn success_records_count_and_duration_only() {
        let op = "test_op_success";
        let out: Result<u8, ()> = instrument_operation(op, async { Ok(7) }).await;
        assert_eq!(out, Ok(7));
        assert_eq!(RUNTIME_OPERATIONS.with_label_values(&[op]).get(), 1);
        assert_eq!(RUNTIME_OPERATIONS_ERRORS.with_label_values(&[op]).get(), 0);
        assert_eq!(
            RUNTIME_OPERATIONS_DURATION
                .with_label_values(&[op])
                .get_sample_count(),
            1
        );
    }

    #[tokio::test]
    async fn error_records_error_count_too_and_is_returned() {
        let op = "test_op_error";
        let out: Result<(), &str> = instrument_operation(op, async { Err("boom") }).await;
        assert_eq!(out, Err("boom"));
        assert_eq!(RUNTIME_OPERATIONS.with_label_values(&[op]).get(), 1);
        assert_eq!(RUNTIME_OPERATIONS_ERRORS.with_label_values(&[op]).get(), 1);
        assert_eq!(
            RUNTIME_OPERATIONS_DURATION
                .with_label_values(&[op])
                .get_sample_count(),
            1
        );
    }

    #[test]
    fn registers_the_three_metric_families_with_upstream_names() {
        let registry = Registry::new();
        register(&registry).unwrap();
        RUNTIME_OPERATIONS.with_label_values(&["name_check"]).inc();
        RUNTIME_OPERATIONS_ERRORS
            .with_label_values(&["name_check"])
            .inc();
        RUNTIME_OPERATIONS_DURATION
            .with_label_values(&["name_check"])
            .observe(0.01);
        let names: Vec<String> = registry
            .gather()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        for want in [
            "kubelet_runtime_operations_total",
            "kubelet_runtime_operations_duration_seconds",
            "kubelet_runtime_operations_errors_total",
        ] {
            assert!(names.iter().any(|n| n == want), "missing {want}: {names:?}");
        }
    }
}
