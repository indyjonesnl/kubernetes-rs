//! `foreachAllocatedDevice` and `ListAllAllocatedDevices`
//! (`pkg/scheduler/framework/plugins/dynamicresources/allocateddevices.go:41-88`,
//! `dra_manager.go:241-262`), without consumable capacity.
//!
//! Slice of #4928. Upstream keeps the set up to date from claim events
//! (`allocatedDevices`); PreFilter here builds it from a claim list instead,
//! which yields the same set, so there is no revision/concurrent-modification
//! retry. In-flight allocations (claims the scheduler allocated and has not
//! written yet) are passed in explicitly.

use std::collections::HashSet;

use kubernetes_rs_common::resources::dra::ResourceClaim;

use crate::dra_constraints::DeviceId;

/// `foreachAllocatedDevice`: the devices of the claim's allocation result
/// which were allocated exclusively for the claim. Devices allocated with
/// admin access can be shared and are skipped; nothing for an unallocated
/// claim.
pub fn foreach_allocated_device(claim: &ResourceClaim, mut callback: impl FnMut(DeviceId)) {
    let Some(allocation) = claim.status.as_ref().and_then(|s| s.allocation.as_ref()) else {
        return;
    };
    for result in &allocation.devices.results {
        if result.admin_access.unwrap_or(false) {
            // Is not considered as allocated.
            continue;
        }
        callback(DeviceId::new(&result.driver, &result.pool, &result.device));
    }
}

/// `claimTracker.ListAllAllocatedDevices`: the allocated devices of all
/// claims plus whatever is in flight.
pub fn list_all_allocated_devices(
    claims: &[ResourceClaim],
    in_flight: &[ResourceClaim],
) -> HashSet<DeviceId> {
    let mut allocated = HashSet::new();
    for claim in claims.iter().chain(in_flight) {
        foreach_allocated_device(claim, |id| {
            allocated.insert(id);
        });
    }
    allocated
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn claim(results: serde_json::Value) -> ResourceClaim {
        serde_json::from_value(json!({
            "metadata": {"name": "c"},
            "spec": {"devices": {}},
            "status": {"allocation": {"devices": {"results": results}}}
        }))
        .unwrap()
    }

    #[test]
    fn admin_access_and_unallocated_are_skipped() {
        let c = claim(json!([
            {"request": "r", "driver": "d", "pool": "p", "device": "a"},
            {"request": "r", "driver": "d", "pool": "p", "device": "b", "adminAccess": true}
        ]));
        let unallocated: ResourceClaim =
            serde_json::from_value(json!({"metadata": {"name": "u"}, "spec": {"devices": {}}}))
                .unwrap();
        let set = list_all_allocated_devices(&[c, unallocated], &[]);
        assert_eq!(set, [DeviceId::new("d", "p", "a")].into());
    }

    #[test]
    fn in_flight_claims_count() {
        let inflight = claim(json!([{"request": "r", "driver": "d", "pool": "p", "device": "z"}]));
        let set = list_all_allocated_devices(&[], &[inflight]);
        assert!(set.contains(&DeviceId::new("d", "p", "z")));
    }
}
