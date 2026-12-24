//! The SLI health-check metrics every component serves at `/metrics/slis`.
//!
//! Port of `staging/src/k8s.io/component-base/metrics/prometheus/slis/`
//! (`metrics.go`, `registry.go`, release-1.35) and
//! `component-base/metrics/processstarttime.go`.

use prometheus::{GaugeVec, IntCounterVec, Opts, Registry};
use std::sync::LazyLock;

/// `slis.HealthcheckStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthcheckStatus {
    Success,
    Error,
}

/// `RegisterProcessStartTime` (`component-base/metrics/processstarttime.go`):
/// boot time plus process start ticks, falling back to now.
pub fn process_start_time_gauge() -> GaugeVec {
    let gauge = GaugeVec::new(
        Opts::new(
            "process_start_time_seconds",
            "[ALPHA] Start time of the process since unix epoch in seconds.",
        ),
        &[],
    )
    .expect("static process start time definition");
    let started = process_start_time().unwrap_or_else(|| chrono::Utc::now().timestamp() as f64);
    gauge.with_label_values(&[] as &[&str]).set(started);
    gauge
}

/// Seconds since the epoch at which this process started, from `/proc`.
pub fn process_start_time() -> Option<f64> {
    let process = std::fs::read_to_string("/proc/self/stat").ok()?;
    let (_, fields) = process.rsplit_once(')')?;
    let ticks: f64 = fields.split_whitespace().nth(19)?.parse().ok()?;
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    let boot: f64 = stat
        .lines()
        .find_map(|line| line.strip_prefix("btime "))?
        .parse()
        .ok()?;
    Some(boot + ticks / 100.0)
}

/// `slis.Registry` with `slis.Register` applied (`metrics.go:33-58`,
/// `:60-65`). Both metrics are `STABLE`, so no help prefix beyond `[STABLE] `.
struct Slis {
    registry: Registry,
    healthcheck: GaugeVec,
    healthchecks_total: IntCounterVec,
}

static SLIS: LazyLock<Slis> = LazyLock::new(|| {
    let registry = Registry::new();
    let healthcheck = GaugeVec::new(
        Opts::new(
            "kubernetes_healthcheck",
            "[STABLE] This metric records the result of a single healthcheck.",
        ),
        &["name", "type"],
    )
    .expect("static healthcheck definition");
    let healthchecks_total = IntCounterVec::new(
        Opts::new(
            "kubernetes_healthchecks_total",
            "[STABLE] This metric records the results of all healthcheck.",
        ),
        &["name", "type", "status"],
    )
    .expect("static healthchecks_total definition");
    registry
        .register(Box::new(healthcheck.clone()))
        .expect("unique healthcheck");
    registry
        .register(Box::new(healthchecks_total.clone()))
        .expect("unique healthchecks_total");
    registry
        .register(Box::new(process_start_time_gauge()))
        .expect("unique process start time");
    Slis {
        registry,
        healthcheck,
        healthchecks_total,
    }
});

/// `slis.ObserveHealthcheck` (`metrics.go:75-85`).
pub fn observe_healthcheck(name: &str, healthcheck_type: &str, status: HealthcheckStatus) {
    let slis = &*SLIS;
    let value = if status == HealthcheckStatus::Success {
        1.0
    } else {
        0.0
    };
    slis.healthcheck
        .with_label_values(&[name, healthcheck_type])
        .set(value);
    let status = match status {
        HealthcheckStatus::Success => "success",
        HealthcheckStatus::Error => "error",
    };
    slis.healthchecks_total
        .with_label_values(&[name, healthcheck_type, status])
        .inc();
}

/// The registry `/metrics/slis` gathers.
pub fn registry() -> &'static Registry {
    &SLIS.registry
}

/// `slis.ResetHealthMetrics` (`metrics.go:69-72`).
pub fn reset() {
    SLIS.healthcheck.reset();
    SLIS.healthchecks_total.reset();
}
