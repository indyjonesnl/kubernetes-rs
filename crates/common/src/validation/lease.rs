//! Lease validation — port of upstream Kubernetes
//! `pkg/apis/coordination/validation/validation.go::ValidateLease` (release-1.35).
//!
//! Covers `spec`: `leaseDurationSeconds > 0`, `leaseTransitions >= 0`, the
//! `strategy` coordinated-leader-election value, and the `preferredHolder`↔
//! `strategy` coupling. ObjectMeta is validated separately (#1087 / #1277).

use crate::resources::coordination::Lease;
use crate::validation::field::{Error, ErrorList, Path};

/// Validate a `Lease` on create. Mirrors upstream `ValidateLeaseSpec`.
pub fn validate_lease(lease: &Lease) -> ErrorList {
    let mut errs: ErrorList = Vec::new();
    let Some(spec) = &lease.spec else {
        return errs;
    };
    let spec_path = Path::new("spec");

    if let Some(d) = spec.lease_duration_seconds {
        if d <= 0 {
            errs.push(Error::invalid(
                &spec_path.child("leaseDurationSeconds"),
                d,
                "must be greater than 0",
            ));
        }
    }
    if let Some(t) = spec.lease_transitions {
        if t < 0 {
            errs.push(Error::invalid(
                &spec_path.child("leaseTransitions"),
                t,
                "must be greater than or equal to 0",
            ));
        }
    }

    if let Some(strategy) = &spec.strategy {
        // `ValidateCoordinatedLeaseStrategy` is handed `spec.strategy` and
        // reports on its `Child("strategy")` (validation.go), so the path
        // upstream emits is `spec.strategy.strategy`.
        errs.extend(
            crate::validation::leasecandidate::validate_coordinated_lease_strategy(
                strategy,
                &spec_path.child("strategy"),
            ),
        );
    }

    // preferredHolder may only be set when a strategy is defined.
    if let Some(ph) = &spec.preferred_holder {
        if !ph.is_empty() && spec.strategy.as_deref().unwrap_or("").is_empty() {
            errs.push(Error::forbidden(
                &spec_path.child("preferredHolder"),
                "may only be specified if `strategy` is defined",
            ));
        }
    }

    errs
}
