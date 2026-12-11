//! The in-flight half of `claimTracker`
//! (`pkg/scheduler/framework/plugins/dynamicresources/dra_manager.go:145-195`):
//! `inFlightAllocations`, the claims whose allocation the scheduler decided in
//! Reserve and has not written yet (in PreBind).
//!
//! Slice of #4928. The claims the apiserver already shows as allocated come
//! from the claim list each PreFilter reads; there is no assume cache, so the
//! assume-cache half of `claimTracker` (`AssumeClaimAfterAPICall`,
//! `AssumedClaimRestore`) has no counterpart here.

use std::collections::HashMap;
use std::sync::Mutex;

use kubernetes_rs_common::resources::dra::ResourceClaim;

/// `claimTracker.inFlightAllocations`: claim UID -> the claim with the
/// allocation Reserve picked.
#[derive(Default)]
pub struct ClaimTracker {
    in_flight: Mutex<HashMap<String, ResourceClaim>>,
}

impl ClaimTracker {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, ResourceClaim>> {
        self.in_flight.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `ClaimHasPendingAllocation` (:179).
    pub fn claim_has_pending_allocation(&self, claim_uid: &str) -> bool {
        self.lock().contains_key(claim_uid)
    }

    /// `SignalClaimPendingAllocation` (:184).
    pub fn signal_claim_pending_allocation(&self, claim_uid: &str, allocated_claim: ResourceClaim) {
        self.lock().insert(claim_uid.to_string(), allocated_claim);
    }

    /// `RemoveClaimPendingAllocation` (:192): whether it was in flight.
    pub fn remove_claim_pending_allocation(&self, claim_uid: &str) -> bool {
        self.lock().remove(claim_uid).is_some()
    }

    /// The in-flight claims, which `ListAllAllocatedDevices` adds to the
    /// allocated devices (:246-254).
    pub fn pending_claims(&self) -> Vec<ResourceClaim> {
        self.lock().values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_query_remove() {
        let t = ClaimTracker::default();
        let c: ResourceClaim = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "c", "uid": "u1"}, "spec": {"devices": {}}
        }))
        .unwrap();
        assert!(!t.claim_has_pending_allocation("u1"));
        t.signal_claim_pending_allocation("u1", c);
        assert!(t.claim_has_pending_allocation("u1"));
        assert_eq!(t.pending_claims().len(), 1);
        assert!(t.remove_claim_pending_allocation("u1"));
        assert!(!t.remove_claim_pending_allocation("u1"));
    }
}
