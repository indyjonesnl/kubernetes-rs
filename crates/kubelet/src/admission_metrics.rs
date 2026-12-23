//! `kubelet_admission_rejections_total` (pkg/kubelet/metrics/metrics.go) and
//! `recordAdmissionRejection` (pkg/kubelet/kubelet.go:2484-2498).

use prometheus::{IntCounterVec, Opts, Registry};

/// `admissionRejectionReasons` (kubelet.go:247-269).
const ADMISSION_REJECTION_REASONS: &[&str] = &[
    "AppArmor",
    "PodOSSelectorNodeLabelDoesNotMatch",
    "PodOSNotSupported",
    "InvalidNodeInfo",
    "InitContainerRestartPolicyForbidden",
    "SupplementalGroupsPolicyNotSupported",
    "UnexpectedAdmissionError",
    "UnknownReason",
    "UnexpectedPredicateFailureType",
    "OutOfcpu",
    "OutOfmemory",
    "OutOfephemeral-storage",
    "OutOfpods",
    "PodLevelResourcesNotSupported",
    "PodFeatureUnsupported",
    "node(s) had taints that the pod didn't tolerate",
    "Evicted",
    "SysctlForbidden",
    "TopologyAffinityError",
    "NodeShutdown",
    "VolumeAttachmentLimitExceeded",
];

/// The label for `reason`, kept to a bounded set.
fn reason_label(reason: &str) -> &str {
    if ADMISSION_REJECTION_REASONS.contains(&reason) {
        reason
    } else if reason.starts_with("OutOf") {
        "OutOfExtendedResources"
    } else {
        "Other"
    }
}

#[derive(Clone)]
pub struct AdmissionMetrics {
    rejections: IntCounterVec,
}

impl Default for AdmissionMetrics {
    fn default() -> Self {
        Self {
            rejections: IntCounterVec::new(
                Opts::new(
                    "kubelet_admission_rejections_total",
                    "Cumulative number pod admission rejections by the Kubelet.",
                ),
                &["reason"],
            )
            .expect("static metric opts are valid"),
        }
    }
}

impl AdmissionMetrics {
    pub fn register(&self, registry: &Registry) -> prometheus::Result<()> {
        registry.register(Box::new(self.rejections.clone()))
    }

    pub fn record_rejection(&self, reason: &str) {
        self.rejections
            .with_label_values(&[reason_label(reason)])
            .inc();
    }

    /// Rejections counted under the label `reason` maps to.
    pub fn rejections(&self, reason: &str) -> u64 {
        self.rejections
            .with_label_values(&[reason_label(reason)])
            .get()
    }
}
