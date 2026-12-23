//! `apiserver_validating_admission_policy_*` metrics.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/
//! validating/metrics/metrics.go` (release-1.35): names, help, labels and
//! buckets, registered in the process-global registry like `legacyregistry`.

use std::sync::LazyLock;
use std::time::Duration;

use prometheus::{HistogramOpts, HistogramVec, IntCounterVec, Opts};

const NAMESPACE: &str = "apiserver";
const SUBSYSTEM: &str = "validating_admission_policy";
const LABELS: &[&str] = &[
    "policy",
    "policy_binding",
    "error_type",
    "enforcement_action",
];

static POLICY_CHECK: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = IntCounterVec::new(
        Opts::new(
            "check_total",
            "[BETA] Validation admission policy check total, labeled by policy and further identified by binding and enforcement action taken.",
        )
        .namespace(NAMESPACE)
        .subsystem(SUBSYSTEM),
        LABELS,
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &c);
    c
});

static POLICY_LATENCY: LazyLock<HistogramVec> = LazyLock::new(|| {
    let h = HistogramVec::new(
        HistogramOpts::new(
            "check_duration_seconds",
            "[BETA] Validation admission latency for individual validation expressions in seconds, labeled by policy and further including binding and enforcement action taken.",
        )
        .namespace(NAMESPACE)
        .subsystem(SUBSYSTEM)
        .buckets(vec![0.0000005, 0.001, 0.01, 0.1, 1.0]),
        LABELS,
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &h);
    h
});

/// The `enforcement_action` of `ObserveAdmission`, `ObserveRejection`,
/// `ObserveAudit` and `ObserveWarn`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Enforcement {
    Allow,
    Deny,
    Audit,
    Warn,
}

impl Enforcement {
    fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Audit => "audit",
            Self::Warn => "warn",
        }
    }
}

/// `ErrorType` (validating/errors.go:27-38) of a decision that is not
/// `EvalAdmit`, the only kind the dispatcher observes: it reads the message.
fn error_type(message: &str) -> &'static str {
    if message.starts_with("compilation") {
        "compile_error"
    } else if message.starts_with("validation failed due to running out of cost budget") {
        "out_of_budget"
    } else {
        "invalid_error"
    }
}

pub(crate) fn observe(
    enforcement: Enforcement,
    elapsed: Duration,
    policy: &str,
    binding: &str,
    message: &str,
) {
    let labels = [policy, binding, error_type(message), enforcement.as_str()];
    POLICY_CHECK.with_label_values(&labels).inc();
    POLICY_LATENCY
        .with_label_values(&labels)
        .observe(elapsed.as_secs_f64());
}
