//! The kubelet's `/metrics/slis` and `/metrics/probes` endpoints.
//!
//! Ports, from `pkg/kubelet/server/server.go`:
//! - `InstallAuthNotRequiredHandlers` `:438` `slis.SLIMetricsWithReset{}.Install(s.restfulCont)`
//!   (`staging/src/k8s.io/component-base/metrics/prometheus/slis/routes.go`,
//!   `metrics.go`, `registry.go`; `HandlerWithReset` in
//!   `component-base/metrics/http.go:77-87`: `DELETE` resets the registry,
//!   anything else serves it).
//! - `InstallDefaultHandlers` `:501-510`: the prober registry holds
//!   `RegisterProcessStartTime`, `prober.ProberResults` and
//!   `prober.ProberDuration` (`pkg/kubelet/prober/prober_manager.go:41-68`),
//!   observed per probe by `worker.doProbe` (`prober/worker.go:355-365`).
//!
//! Series removal when a probe worker stops (`worker.go:176-184`) is not
//! ported: this kubelet has no per-container probe worker lifecycle.

use axum::{
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry, TextEncoder,
};
use std::sync::LazyLock;
use std::time::Instant;

/// Paths this module serves, for `/statusz` `RegisteredHandlePaths()`.
pub const PATHS: [&str; 2] = ["/metrics/slis", "/metrics/probes"];

pub use kubernetes_rs_common::slis::{observe_healthcheck, HealthcheckStatus};

/// `prober.ProbeType` strings (`prober/worker.go` `probeType.String()`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeType {
    Readiness,
    Liveness,
    Startup,
}

impl ProbeType {
    fn as_str(self) -> &'static str {
        match self {
            ProbeType::Readiness => "Readiness",
            ProbeType::Liveness => "Liveness",
            ProbeType::Startup => "Startup",
        }
    }
}

/// `probeResultSuccessful/Failed/Unknown` (`worker.go`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeResult {
    Successful,
    Failed,
    /// Not produced yet: `probe_container` is boolean, upstream's Unknown
    /// comes from `results.Unknown` probers.
    Unknown,
}

struct Prober {
    registry: Registry,
    results: IntCounterVec,
    duration: HistogramVec,
}

static PROBER: LazyLock<Prober> = LazyLock::new(|| {
    let registry = Registry::new();
    // `ProberResults` (`prober_manager.go:41-53`, BETA).
    let results = IntCounterVec::new(
        Opts::new(
            "prober_probe_total",
            "[BETA] Cumulative number of a liveness, readiness or startup probe for a container by result.",
        ),
        &["probe_type", "result", "container", "pod", "namespace", "pod_uid"],
    )
    .expect("static prober_probe_total definition");
    // `ProberDuration` (`prober_manager.go:57-68`, ALPHA, default buckets).
    let duration = HistogramVec::new(
        HistogramOpts::new(
            "prober_probe_duration_seconds",
            "[ALPHA] Duration in seconds for a probe response.",
        ),
        &["probe_type", "container", "pod", "namespace"],
    )
    .expect("static prober_probe_duration_seconds definition");
    registry
        .register(Box::new(
            kubernetes_rs_common::slis::process_start_time_gauge(),
        ))
        .expect("unique process start time");
    registry
        .register(Box::new(results.clone()))
        .expect("unique ProberResults");
    registry
        .register(Box::new(duration.clone()))
        .expect("unique ProberDuration");
    Prober {
        registry,
        results,
        duration,
    }
});

/// The metric part of `worker.doProbe` (`worker.go:355-365`): success counts
/// and times the probe, failure only counts, unknown counts and times it.
pub fn observe_probe(
    probe_type: ProbeType,
    result: ProbeResult,
    container: &str,
    pod: &str,
    namespace: &str,
    pod_uid: &str,
    start: Instant,
) {
    let prober = &*PROBER;
    let probe_type = probe_type.as_str();
    let result_label = match result {
        ProbeResult::Successful => "successful",
        ProbeResult::Failed => "failed",
        ProbeResult::Unknown => "unknown",
    };
    prober
        .results
        .with_label_values(&[probe_type, result_label, container, pod, namespace, pod_uid])
        .inc();
    if result != ProbeResult::Failed {
        prober
            .duration
            .with_label_values(&[probe_type, container, pod, namespace])
            .observe(start.elapsed().as_secs_f64());
    }
}

/// `compbasemetrics.HandlerFor(registry, HandlerOpts{})` body.
fn gather(registry: &Registry) -> Response {
    let mut buf = Vec::new();
    let encoder = TextEncoder::new();
    match encoder.encode(&registry.gather(), &mut buf) {
        Ok(()) => (
            [(header::CONTENT_TYPE, encoder.format_type().to_string())],
            buf,
        )
            .into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// `SLIMetricsWithReset.Install`'s handler (`http.go:77-87`).
async fn handle_slis(method: Method) -> Response {
    if method == Method::DELETE {
        kubernetes_rs_common::slis::reset();
        return "metrics reset\n".into_response();
    }
    gather(kubernetes_rs_common::slis::registry())
}

async fn handle_probes() -> Response {
    gather(&PROBER.registry)
}

/// Routes for `/metrics/slis` and `/metrics/probes`.
pub fn router() -> Router {
    Router::new()
        .route("/metrics/slis", any(handle_slis))
        .route("/metrics/probes", any(handle_probes))
}
