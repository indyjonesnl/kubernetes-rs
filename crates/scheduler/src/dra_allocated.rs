//! `foreachAllocatedDevice` and `ListAllAllocatedDevices`
//! (`pkg/scheduler/framework/plugins/dynamicresources/allocateddevices.go:41-88`,
//! `dra_manager.go:241-262`), without consumable capacity.
//!
//! Slice of #4928. `AllocatedDevices` is the event-maintained set with a
//! revision counter (`allocateddevices.go:98-285`), and `ClaimTracker` holds it
//! together with the in-flight allocations (`dra_manager.go:125-262`), so
//! `ClaimTracker::list_all_allocated_devices` detects the concurrent
//! modification race that upstream's `errClaimTrackerConcurrentModification`
//! covers and the caller retries. The free `list_all_allocated_devices`
//! builds the same set from claim lists for callers that hold a consistent
//! snapshot already. Consumable capacity (shared IDs, capacities) is not
//! ported here.

use crate::volume_assume::{Assumable, AssumeCache, AssumeError};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, RwLock};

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

/// `errClaimTrackerConcurrentModification` (`dra_manager.go:222-239`): the
/// allocated-device set changed while the result was assembled, so the caller
/// must retry.
///
/// There is a rare race when a claim is initially in-flight: the set is read
/// (claim not there), someone removes the claim from the in-flight map and the
/// event handler adds it to the set, then the in-flight claims are read (claim
/// not there anymore), so the claim would be ignored. A claim being first in
/// the set, then only in-flight, cannot happen, so the in-flight claims need
/// no re-check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcurrentModification;

impl std::fmt::Display for ConcurrentModification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("conflicting concurrent modification")
    }
}

impl std::error::Error for ConcurrentModification {}

#[derive(Default)]
struct AllocatedState {
    revision: i64,
    ids: HashSet<DeviceId>,
}

/// `allocatedDevices` (`allocateddevices.go:98-285`): reacts to claim events
/// and maintains the set of all allocated devices. Each modification bumps a
/// revision counter, like a ResourceVersion, so a caller can tell whether an
/// earlier result is still up to date without comparing the sets. All methods
/// are thread-safe; `get` returns a clone.
#[derive(Default)]
pub struct AllocatedDevices {
    state: RwLock<AllocatedState>,
}

impl AllocatedDevices {
    pub fn new() -> Self {
        Self::default()
    }

    /// `Get`: a copy of the set and the revision it matches.
    pub fn get(&self) -> (HashSet<DeviceId>, i64) {
        let s = self.state.read().unwrap();
        (s.ids.clone(), s.revision)
    }

    /// `Revision`.
    pub fn revision(&self) -> i64 {
        self.state.read().unwrap().revision
    }

    /// `onAdd`.
    pub fn on_add(&self, claim: &ResourceClaim) {
        if has_allocation(claim) {
            self.add_devices(claim);
        }
    }

    /// `onUpdate`: only an allocation appearing or disappearing matters; an
    /// allocation is immutable otherwise.
    pub fn on_update(&self, old: &ResourceClaim, new: &ResourceClaim) {
        match (has_allocation(old), has_allocation(new)) {
            (false, true) => self.add_devices(new),
            (true, false) => self.remove_devices(old),
            _ => {}
        }
    }

    /// `onDelete`.
    pub fn on_delete(&self, claim: &ResourceClaim) {
        self.remove_devices(claim);
    }

    fn collect(claim: &ResourceClaim) -> Vec<DeviceId> {
        let mut ids = Vec::new();
        foreach_allocated_device(claim, |id| ids.push(id));
        ids
    }

    // The ids are computed without holding the lock, as upstream does.
    fn add_devices(&self, claim: &ResourceClaim) {
        let ids = Self::collect(claim);
        if ids.is_empty() {
            return;
        }
        let mut s = self.state.write().unwrap();
        s.revision += 1;
        s.ids.extend(ids);
    }

    fn remove_devices(&self, claim: &ResourceClaim) {
        let ids = Self::collect(claim);
        if ids.is_empty() {
            return;
        }
        let mut s = self.state.write().unwrap();
        s.revision += 1;
        for id in &ids {
            s.ids.remove(id);
        }
    }
}

fn has_allocation(claim: &ResourceClaim) -> bool {
    claim
        .status
        .as_ref()
        .is_some_and(|s| s.allocation.is_some())
}

impl Assumable for ResourceClaim {
    const DESCRIPTION: &'static str = "v1.ResourceClaim";
    fn cache_key(&self) -> String {
        claim_key(
            self.metadata.namespace.as_deref().unwrap_or(""),
            &self.metadata.name,
        )
    }
    fn resource_version(&self) -> &str {
        self.metadata.resource_version.as_deref().unwrap_or("")
    }
}

fn claim_key(namespace: &str, name: &str) -> String {
    format!("{namespace}/{name}")
}

/// `claimTracker` (`dra_manager.go:125-262`): the claim assume cache, the
/// in-flight allocations (claims the scheduler allocated whose status update
/// in PreBind has not been done yet) and the `AllocatedDevices` the cache's
/// events maintain (`NewDRAManager`, `dra_manager.go:70-72`).
#[derive(Default)]
pub struct ClaimTracker {
    in_flight_allocations: Mutex<HashMap<String, ResourceClaim>>,
    cache: Mutex<AssumeCache<ResourceClaim>>,
    synced: AtomicBool,
    pub allocated_devices: AllocatedDevices,
}

impl ClaimTracker {
    pub fn new() -> Self {
        Self::default()
    }

    // Changes the cache and hands the handlers' event, derived from the
    // latest object before and after, to `AllocatedDevices`
    // (`pushEvent`, assume_cache.go:341-360). The lock is held meanwhile, so
    // the events arrive in order.
    fn mutate<R>(&self, key: &str, f: impl FnOnce(&mut AssumeCache<ResourceClaim>) -> R) -> R {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let old = cache.get(key).ok().cloned();
        let result = f(&mut cache);
        match (old, cache.get(key).ok()) {
            (None, Some(new)) => self.allocated_devices.on_add(new),
            (Some(old), Some(new)) => self.allocated_devices.on_update(&old, new),
            (Some(old), None) => self.allocated_devices.on_delete(&old),
            (None, None) => {}
        }
        result
    }

    /// An informer add or update.
    pub fn add_claim(&self, claim: &ResourceClaim) {
        self.mutate(&claim.cache_key(), |c| c.add(claim));
    }

    /// An informer delete.
    pub fn delete_claim(&self, claim: &ResourceClaim) {
        let key = claim.cache_key();
        self.mutate(&key, |c| c.delete(&key));
    }

    /// `Get`: the latest (possibly assumed) claim.
    pub fn claim(&self, namespace: &str, name: &str) -> Option<ResourceClaim> {
        let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.get(&claim_key(namespace, name)).ok().cloned()
    }

    /// `AssumeClaimAfterAPICall`: `claim` is what the apiserver returned.
    pub fn assume_claim_after_api_call(&self, claim: &ResourceClaim) -> Result<(), AssumeError> {
        self.mutate(&claim.cache_key(), |c| c.assume(claim))
    }

    /// `AssumedClaimRestore`.
    pub fn assumed_claim_restore(&self, namespace: &str, name: &str) {
        let key = claim_key(namespace, name);
        self.mutate(&key, |c| c.restore(&key));
    }

    /// The claim informer has delivered its initial list
    /// (`WaitForCacheSync`).
    pub fn mark_synced(&self) {
        self.synced.store(true, Ordering::SeqCst);
    }

    /// Whether [`ClaimTracker::list_all_allocated_devices`] sees the cluster.
    pub fn has_synced(&self) -> bool {
        self.synced.load(Ordering::SeqCst)
    }

    /// `ClaimHasPendingAllocation`.
    pub fn claim_has_pending_allocation(&self, claim_uid: &str) -> bool {
        self.in_flight_allocations
            .lock()
            .unwrap()
            .contains_key(claim_uid)
    }

    /// `SignalClaimPendingAllocation`.
    pub fn signal_claim_pending_allocation(&self, claim_uid: &str, allocated: ResourceClaim) {
        self.in_flight_allocations
            .lock()
            .unwrap()
            .insert(claim_uid.to_string(), allocated);
    }

    /// `RemoveClaimPendingAllocation`: whether there was an entry.
    pub fn remove_claim_pending_allocation(&self, claim_uid: &str) -> bool {
        self.in_flight_allocations
            .lock()
            .unwrap()
            .remove(claim_uid)
            .is_some()
    }

    /// The in-flight claims, which `ListAllAllocatedDevices` adds to the
    /// allocated devices (`dra_manager.go:246-254`).
    pub fn pending_claims(&self) -> Vec<ResourceClaim> {
        self.in_flight_allocations
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }

    /// `ListAllAllocatedDevices` (`dra_manager.go:241-262`): the set from the
    /// events plus whatever is in flight, or `ConcurrentModification` when the
    /// set changed in the meantime.
    pub fn list_all_allocated_devices(&self) -> Result<HashSet<DeviceId>, ConcurrentModification> {
        self.list_with(|| {})
    }

    // `between` runs after the set was read and before the in-flight claims
    // are read, the window the race lives in; tests use it to modify.
    fn list_with(
        &self,
        between: impl FnOnce(),
    ) -> Result<HashSet<DeviceId>, ConcurrentModification> {
        // Start with a fresh set that matches the current known state of the
        // world according to the events.
        let (mut allocated, revision) = self.allocated_devices.get();
        between();

        // Whatever is in flight also has to be checked.
        for claim in self.in_flight_allocations.lock().unwrap().values() {
            foreach_allocated_device(claim, |id| {
                allocated.insert(id);
            });
        }

        if revision == self.allocated_devices.revision() {
            // Our current result is valid, nothing changed in the meantime.
            return Ok(allocated);
        }
        Err(ConcurrentModification)
    }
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

    fn uid_claim(uid: &str, device: &str) -> ResourceClaim {
        let mut c = claim(json!([{"request": "r", "driver": "d", "pool": "p", "device": device}]));
        c.metadata.uid = uid.to_string();
        c
    }

    #[test]
    fn events_maintain_the_set_and_bump_the_revision() {
        let a = AllocatedDevices::new();
        let allocated = claim(json!([{"request": "r", "driver": "d", "pool": "p", "device": "a"}]));
        let unallocated: ResourceClaim =
            serde_json::from_value(json!({"metadata": {"name": "u"}, "spec": {"devices": {}}}))
                .unwrap();
        a.on_add(&unallocated);
        assert_eq!(a.get(), (HashSet::new(), 0));
        a.on_update(&unallocated, &allocated);
        let (ids, rev) = a.get();
        assert_eq!((ids, rev), ([DeviceId::new("d", "p", "a")].into(), 1));
        // Same allocation on both sides: nothing to do.
        a.on_update(&allocated, &allocated);
        assert_eq!(a.revision(), 1);
        a.on_delete(&allocated);
        assert_eq!(a.get(), (HashSet::new(), 2));
    }

    #[test]
    fn admin_access_only_claim_does_not_bump_the_revision() {
        let a = AllocatedDevices::new();
        a.on_add(&claim(json!([
            {"request": "r", "driver": "d", "pool": "p", "device": "a", "adminAccess": true}
        ])));
        assert_eq!(a.revision(), 0);
    }

    #[test]
    fn tracker_lists_events_plus_in_flight() {
        let t = ClaimTracker::new();
        t.allocated_devices.on_add(&uid_claim("u1", "a"));
        t.signal_claim_pending_allocation("u2", uid_claim("u2", "b"));
        assert!(t.claim_has_pending_allocation("u2"));
        let set = t.list_all_allocated_devices().unwrap();
        assert_eq!(
            set,
            [DeviceId::new("d", "p", "a"), DeviceId::new("d", "p", "b")].into()
        );
        assert!(t.remove_claim_pending_allocation("u2"));
        assert!(!t.remove_claim_pending_allocation("u2"));
    }

    #[test]
    fn concurrent_modification_is_reported_and_a_retry_succeeds() {
        // The claim moves from in-flight into the set between reading the set
        // and reading the in-flight claims: without the revision check it
        // would be missed entirely.
        let t = ClaimTracker::new();
        let c = uid_claim("u1", "a");
        t.signal_claim_pending_allocation("u1", c.clone());
        let r = t.list_with(|| {
            t.remove_claim_pending_allocation("u1");
            t.allocated_devices.on_add(&c);
        });
        assert_eq!(r, Err(ConcurrentModification));
        // The retry sees a consistent state.
        assert_eq!(
            t.list_all_allocated_devices().unwrap(),
            [DeviceId::new("d", "p", "a")].into()
        );
    }

    #[test]
    fn in_flight_claims_count() {
        let inflight = claim(json!([{"request": "r", "driver": "d", "pool": "p", "device": "z"}]));
        let set = list_all_allocated_devices(&[], &[inflight]);
        assert!(set.contains(&DeviceId::new("d", "p", "z")));
    }
}
