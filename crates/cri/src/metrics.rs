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
//! `RunPodSandbox` additionally records the per-runtime-handler metrics
//! `kubelet_run_podsandbox_duration_seconds{runtime_handler}` and
//! `kubelet_run_podsandbox_errors_total{runtime_handler}`
//! (`metrics.go:601-624`, observed in `instrumented_services.go:RunPodSandbox`),
//! see [`instrument_run_pod_sandbox`].
//!
//! Not ported: the OpenTelemetry tracing wrappers.

use std::future::Future;
use std::sync::LazyLock;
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

const RUNTIME_HANDLER: &str = "runtime_handler";

/// `RunPodSandboxDuration` (`metrics.go:601-613`): `metrics.DefBuckets`.
pub static RUN_POD_SANDBOX_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "run_podsandbox_duration_seconds",
            "[ALPHA] Duration in seconds of the run_podsandbox operations. Broken down by RuntimeClass.Handler.",
        )
        .namespace("kubelet")
        .buckets(prometheus::DEFAULT_BUCKETS.to_vec()),
        &[RUNTIME_HANDLER],
    )
    .expect("valid run podsandbox duration histogram")
});

/// `RunPodSandboxErrors` (`metrics.go:614-624`).
pub static RUN_POD_SANDBOX_ERRORS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "run_podsandbox_errors_total",
            "[ALPHA] Cumulative number of the run_podsandbox operation errors by RuntimeClass.Handler.",
        )
        .namespace("kubelet"),
        &[RUNTIME_HANDLER],
    )
    .expect("valid run podsandbox errors counter")
});

/// `legacyregistry.MustRegister` of the five collectors: the runtime
/// operation ones (`metrics.go:1228-1230`) and the run_podsandbox ones
/// (`metrics.go:1264-1265`). Registry-specific: registering the same
/// registry twice returns `AlreadyReg`, as `MustRegister` would panic; the
/// kubelet guards its single call with its own `Once`.
pub fn register(registry: &Registry) -> prometheus::Result<()> {
    registry.register(Box::new(RUNTIME_OPERATIONS.clone()))?;
    registry.register(Box::new(RUNTIME_OPERATIONS_DURATION.clone()))?;
    registry.register(Box::new(RUNTIME_OPERATIONS_ERRORS.clone()))?;
    // metrics.go:1264-1265: RunPodSandbox{Duration,Errors}.
    registry.register(Box::new(RUN_POD_SANDBOX_DURATION.clone()))?;
    registry.register(Box::new(RUN_POD_SANDBOX_ERRORS.clone()))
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

/// The `RunPodSandbox` body of `instrumentedRuntimeService`: the generic
/// `run_podsandbox` operation metrics plus the per-handler duration and, on
/// error, the per-handler error counter.
///
/// Port fidelity (`instrumented_services.go:184`): upstream writes
/// `defer metrics.RunPodSandboxDuration.WithLabelValues(h).Observe(metrics.SinceInSeconds(startTime))`.
/// Go evaluates deferred call arguments when the `defer` statement runs, so
/// the observed value is the elapsed time at that point (about 0s), not the
/// call's duration. We reproduce that: the value is computed before the call
/// and observed after it.
pub async fn instrument_run_pod_sandbox<T, E>(
    runtime_handler: &str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let start = Instant::now();
    // Evaluated at the `defer` statement, as in Go (see above).
    let deferred_arg = start.elapsed().as_secs_f64();
    let out = instrument_operation("run_podsandbox", call).await;
    RUN_POD_SANDBOX_DURATION
        .with_label_values(&[runtime_handler])
        .observe(deferred_arg);
    if out.is_err() {
        RUN_POD_SANDBOX_ERRORS
            .with_label_values(&[runtime_handler])
            .inc();
    }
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
    fn registers_the_metric_families_with_upstream_names() {
        let registry = Registry::new();
        register(&registry).unwrap();
        RUNTIME_OPERATIONS.with_label_values(&["name_check"]).inc();
        RUNTIME_OPERATIONS_ERRORS
            .with_label_values(&["name_check"])
            .inc();
        RUNTIME_OPERATIONS_DURATION
            .with_label_values(&["name_check"])
            .observe(0.01);
        RUN_POD_SANDBOX_DURATION
            .with_label_values(&["name_check"])
            .observe(0.01);
        RUN_POD_SANDBOX_ERRORS
            .with_label_values(&["name_check"])
            .inc();
        let names: Vec<String> = registry
            .gather()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        for want in [
            "kubelet_runtime_operations_total",
            "kubelet_runtime_operations_duration_seconds",
            "kubelet_runtime_operations_errors_total",
            "kubelet_run_podsandbox_duration_seconds",
            "kubelet_run_podsandbox_errors_total",
        ] {
            assert!(names.iter().any(|n| n == want), "missing {want}: {names:?}");
        }
    }

    #[tokio::test]
    async fn run_pod_sandbox_records_per_handler_metrics() {
        let ok: Result<(), ()> = instrument_run_pod_sandbox("h_ok", async { Ok(()) }).await;
        assert!(ok.is_ok());
        assert_eq!(
            RUN_POD_SANDBOX_DURATION
                .with_label_values(&["h_ok"])
                .get_sample_count(),
            1
        );
        assert_eq!(RUN_POD_SANDBOX_ERRORS.with_label_values(&["h_ok"]).get(), 0);

        let err: Result<(), &str> =
            instrument_run_pod_sandbox("h_err", async { Err("boom") }).await;
        assert_eq!(err, Err("boom"));
        assert_eq!(
            RUN_POD_SANDBOX_DURATION
                .with_label_values(&["h_err"])
                .get_sample_count(),
            1
        );
        assert_eq!(
            RUN_POD_SANDBOX_ERRORS.with_label_values(&["h_err"]).get(),
            1
        );
    }

    /// Upstream's `defer ...Observe(SinceInSeconds(startTime))` evaluates the
    /// argument at the `defer` statement, so a slow call still observes ~0s.
    #[tokio::test]
    async fn run_pod_sandbox_duration_is_evaluated_at_defer_like_upstream() {
        let out: Result<(), ()> = instrument_run_pod_sandbox("h_slow", async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            Ok(())
        })
        .await;
        assert!(out.is_ok());
        let h = RUN_POD_SANDBOX_DURATION.with_label_values(&["h_slow"]);
        assert_eq!(h.get_sample_count(), 1);
        assert!(h.get_sample_sum() < 0.1, "sum {}", h.get_sample_sum());
    }
}
