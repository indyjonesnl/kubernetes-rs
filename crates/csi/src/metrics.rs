//! `csi_sidecar_operations_seconds`, the per-gRPC-operation latency histogram
//! of kubernetes-csi/csi-lib-utils.
//!
//! Ported from `metrics/metrics.go`: `NewCSIMetricsManagerWithOptions` (the
//! `HistogramVec` with subsystem `csi_sidecar`, name `operations_seconds`,
//! labels `driver_name`, `method_name`, `grpc_status_code`),
//! `operationsLatencyBuckets`, `operationsLatencyHelp`, `getErrorCode` and
//! `recordMetricsWithLabels`; and from `connection/connection.go`
//! `RecordMetricsClientInterceptor`, which times every unary call and records
//! the full gRPC method name (`/csi.v1.Controller/CreateVolume`) as
//! `method_name`.
//!
//! Deviation: the optional `migrated` label (`WithMigration`) is not added; it
//! is off by default upstream and only the CSI-migration shim sets it.

use prometheus::{Encoder, HistogramOpts, HistogramVec, Registry, TextEncoder};
use std::sync::LazyLock;
use std::time::Duration;

/// `unknownCSIDriverName`.
pub const UNKNOWN_DRIVER_NAME: &str = "unknown-driver";

/// `operationsLatencyBuckets`.
const OPERATIONS_LATENCY_BUCKETS: [f64; 13] = [
    0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0, 25.0, 50.0, 120.0, 300.0, 600.0,
];

/// `csiMetricsManager.registry`: a registry of its own, not the process default.
static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);

static OPERATIONS_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    let h = HistogramVec::new(
        HistogramOpts::new(
            "operations_seconds",
            "Container Storage Interface operation duration with gRPC error code status total",
        )
        .subsystem("csi_sidecar")
        .buckets(OPERATIONS_LATENCY_BUCKETS.to_vec()),
        &["driver_name", "method_name", "grpc_status_code"],
    )
    .expect("static csi_sidecar_operations_seconds definition");
    REGISTRY
        .register(Box::new(h.clone()))
        .expect("csi_sidecar_operations_seconds registered once");
    h
});

/// The registry holding `csi_sidecar_operations_seconds`
/// (`GetRegistry()`), for a metrics endpoint to gather.
pub fn registry() -> &'static Registry {
    &REGISTRY
}

/// `getErrorCode`: the gRPC code name, `OK` for success.
fn error_code(result: Result<(), &tonic::Status>) -> String {
    match result {
        Ok(()) => code_name(tonic::Code::Ok),
        Err(s) => code_name(s.code()),
    }
}

/// grpc-go's `codes.Code.String()` (CamelCase), not tonic's description text.
fn code_name(c: tonic::Code) -> String {
    use tonic::Code::*;
    match c {
        Ok => "OK",
        Cancelled => "Canceled",
        Unknown => "Unknown",
        InvalidArgument => "InvalidArgument",
        DeadlineExceeded => "DeadlineExceeded",
        NotFound => "NotFound",
        AlreadyExists => "AlreadyExists",
        PermissionDenied => "PermissionDenied",
        ResourceExhausted => "ResourceExhausted",
        FailedPrecondition => "FailedPrecondition",
        Aborted => "Aborted",
        OutOfRange => "OutOfRange",
        Unimplemented => "Unimplemented",
        Internal => "Internal",
        Unavailable => "Unavailable",
        DataLoss => "DataLoss",
        Unauthenticated => "Unauthenticated",
    }
    .to_string()
}

/// `RecordMetrics(operationName, operationErr, operationDuration)`.
pub fn record_operation(
    driver_name: &str,
    method: &str,
    result: Result<(), &tonic::Status>,
    duration: Duration,
) {
    let driver = if driver_name.is_empty() {
        UNKNOWN_DRIVER_NAME
    } else {
        driver_name
    };
    OPERATIONS_LATENCY
        .with_label_values(&[driver, method, &error_code(result)])
        .observe(duration.as_secs_f64());
}

/// Text exposition of the sidecar registry, for tests and endpoints.
pub fn gather_text() -> String {
    let mut buf = Vec::new();
    // Touch the lazy so the family exists even before the first observation.
    LazyLock::force(&OPERATIONS_LATENCY);
    TextEncoder::new()
        .encode(&REGISTRY.gather(), &mut buf)
        .expect("text encoding of in-memory metrics");
    String::from_utf8(buf).unwrap_or_default()
}
