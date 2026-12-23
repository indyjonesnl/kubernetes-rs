//! `pod_security_*` metrics.
//!
//! Port of `staging/src/k8s.io/pod-security-admission/metrics/metrics.go`
//! (release-1.35): `PrometheusRecorder`, registered in the process-global
//! registry like `legacyregistry`.

use std::sync::LazyLock;

use prometheus::{IntCounterVec, Opts};

use super::pod_security_api::{Level, LevelVersion, Version};

/// The binary's version (`api.MajorMinorVersion` of the recorder): a newer
/// policy version is reported as `future`.
const API_VERSION: Version = Version {
    major: 1,
    minor: 35,
    latest: false,
};

fn counter(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    let c = IntCounterVec::new(Opts::new(name, help), labels).expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &c);
    c
}

static EVALUATIONS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = counter(
        "pod_security_evaluations_total",
        "[ALPHA] Number of policy evaluations that occurred, not counting ignored or exempt requests.",
        &[
            "decision",
            "policy_level",
            "policy_version",
            "mode",
            "request_operation",
            "resource",
            "subresource",
        ],
    );
    // `evaluationsCounter.populateCache`: these series exist at zero.
    for operation in ["create", "update"] {
        c.with_label_values(&[
            "allow",
            "privileged",
            "latest",
            "enforce",
            operation,
            "pod",
            "",
        ]);
    }
    c
});

static EXEMPTIONS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    let c = counter(
        "pod_security_exemptions_total",
        "[ALPHA] Number of exempt requests, not counting ignored or out of scope requests.",
        &["request_operation", "resource", "subresource"],
    );
    // `exemptionsCounter.populateCache`.
    for resource in ["pod", "controller"] {
        for operation in ["create", "update"] {
            c.with_label_values(&[operation, resource, ""]);
        }
    }
    c
});

static ERRORS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "pod_security_errors_total",
        "[ALPHA] Number of errors preventing normal evaluation. Non-fatal errors may result in the latest restricted profile being used for evaluation.",
        &["fatal", "request_operation", "resource", "subresource"],
    )
});

/// Register the metrics, as building the plugin does upstream.
pub(crate) fn register() {
    LazyLock::force(&EVALUATIONS);
    LazyLock::force(&EXEMPTIONS);
    LazyLock::force(&ERRORS);
}

/// `ModeEnforce`, `ModeAudit`, `ModeWarn`.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Mode {
    Enforce,
    Audit,
    Warn,
}

/// The request labels of `api.Attributes`: `operationLabel`,
/// `resourceLabel` and the subresource.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Request<'a> {
    pub operation: &'a str,
    pub resource: &'a str,
    pub subresource: &'a str,
}

impl Request<'_> {
    /// `RecordEvaluation`; `allowed` is the `Decision`.
    pub(crate) fn evaluation(&self, allowed: bool, policy: LevelVersion, mode: Mode) {
        // Privileged is always effectively latest.
        let version = if policy.version.latest || policy.level == Level::Privileged {
            "latest".to_string()
        } else if !API_VERSION.older(&policy.version) {
            policy.version.to_string()
        } else {
            "future".to_string()
        };
        EVALUATIONS
            .with_label_values(&[
                if allowed { "allow" } else { "deny" },
                &policy.level.to_string(),
                &version,
                match mode {
                    Mode::Enforce => "enforce",
                    Mode::Audit => "audit",
                    Mode::Warn => "warn",
                },
                self.operation,
                self.resource,
                self.subresource,
            ])
            .inc();
    }

    /// `RecordExemption`.
    pub(crate) fn exemption(&self) {
        EXEMPTIONS
            .with_label_values(&[self.operation, self.resource, self.subresource])
            .inc();
    }

    /// `RecordError`.
    pub(crate) fn error(&self, fatal: bool) {
        ERRORS
            .with_label_values(&[
                if fatal { "true" } else { "false" },
                self.operation,
                self.resource,
                self.subresource,
            ])
            .inc();
    }
}
