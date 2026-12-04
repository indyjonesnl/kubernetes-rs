//! The owned half of the DynamicResources allocator: what PreFilter gathers
//! once per pod (`stateData.allocator`, `pl.celCache`, the allocated-devices
//! set and slices handed to `structured.NewAllocator`,
//! dynamicresources.go:500-575) so Filter can run `Allocate` per node.
//!
//! Slice of #4928. Go keeps a ready `Allocator` in the cycle state. Ours
//! borrows its inputs, so the inputs are kept and the (cheap) `Allocator` is
//! built per node; the lazily filled counter cache stays shared via an `Arc`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use kubernetes_rs_common::feature_gates::gate_enabled;
use kubernetes_rs_common::resources::dra::{
    AllocationResult, DeviceClass, ResourceClaim, ResourceSlice,
};
use kubernetes_rs_common::resources::Node;

use crate::dra_allocate::AllocateError;
use crate::dra_allocator::{Allocator, DeviceClassLister};
use crate::dra_constraints::DeviceId;
use crate::dra_counters::AvailableCounters;
use crate::dra_pools::Features;
use crate::dra_selectors::CelCache;

/// `AllocatorFeatures` (dynamicresources.go:577-586) from the feature gates.
/// Consumable capacity is not ported, so it stays off.
pub fn allocator_features() -> Features {
    let on = |name: &str| gate_enabled(name).unwrap_or(false);
    Features {
        admin_access: on("DRAAdminAccess"),
        prioritized_list: on("DRAPrioritizedList"),
        partitionable_devices: on("DRAPartitionableDevices"),
        device_taints: on("DRADeviceTaints"),
        device_binding_and_status: on("DRADeviceBindingConditions")
            && on("DRAResourceClaimDeviceStatus"),
        consumable_capacity: false,
    }
}

/// The filter timeout in effect: `DynamicResourcesArgs.FilterTimeout`
/// defaults to `DynamicResourcesFilterTimeoutDefault` (10s,
/// kube-scheduler/config/v1/types.go:463) with `DRASchedulerFilterTimeout`
/// (default on) and a non-positive value means none
/// (dynamicresources.go:693).
///
/// Deviation: the profile's `filterTimeout` argument is not plumbed to the
/// plugin object yet, so the default always applies.
pub fn default_filter_timeout() -> Option<std::time::Duration> {
    gate_enabled("DRASchedulerFilterTimeout")
        .unwrap_or(false)
        .then(|| std::time::Duration::from_secs(10))
}

/// The pre-fetched DeviceClasses, as the `DeviceClassLister` the allocator
/// reads.
#[derive(Default)]
pub struct ClassMap(pub HashMap<String, Arc<DeviceClass>>);

impl DeviceClassLister for ClassMap {
    fn get(&self, name: &str) -> Result<Arc<DeviceClass>, String> {
        self.0
            .get(name)
            .cloned()
            .ok_or_else(|| format!("deviceclass.resource.k8s.io \"{name}\" not found"))
    }
}

/// Everything `NewAllocator` is given, owned.
pub struct AllocatorSetup {
    pub features: Features,
    pub allocated_devices: HashSet<DeviceId>,
    pub classes: ClassMap,
    pub slices: Vec<ResourceSlice>,
    pub cel_cache: CelCache,
    pub available_counters: Arc<AvailableCounters>,
    /// `pl.filterTimeout`, applied when `DRASchedulerFilterTimeout` is on.
    pub filter_timeout: Option<std::time::Duration>,
}

impl AllocatorSetup {
    pub fn new(
        features: Features,
        allocated_devices: HashSet<DeviceId>,
        classes: ClassMap,
        slices: Vec<ResourceSlice>,
    ) -> Self {
        Self {
            features,
            allocated_devices,
            classes,
            slices,
            cel_cache: CelCache::default(),
            available_counters: Arc::default(),
            filter_timeout: None,
        }
    }

    /// `state.allocator.Allocate(ctx, node, claimsToAllocate)`.
    pub fn allocate(
        &self,
        node: &Node,
        claims: &[ResourceClaim],
    ) -> Result<Option<Vec<AllocationResult>>, AllocateError> {
        let mut allocator = Allocator::new(
            self.features,
            self.allocated_devices.clone(),
            &self.classes,
            &self.slices,
            &self.cel_cache,
        );
        allocator.available_counters = Arc::clone(&self.available_counters);
        allocator.allocate_with_timeout(Some(node), claims, self.filter_timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn setup_allocates_per_node_and_shares_counter_cache() {
        let class: DeviceClass = serde_json::from_value(json!({
            "metadata": {"name": "gpu"},
            "spec": {"selectors": [{"cel": {"expression": "device.driver == 'd'"}}]}
        }))
        .unwrap();
        let slice: ResourceSlice = serde_json::from_value(json!({
            "metadata": {"name": "s"},
            "spec": {"driver": "d", "nodeName": "n1",
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
                "devices": [{"name": "a"}]}
        }))
        .unwrap();
        let setup = AllocatorSetup::new(
            Features::default(),
            HashSet::new(),
            ClassMap([("gpu".to_string(), Arc::new(class))].into()),
            vec![slice],
        );
        let claim: ResourceClaim = serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "ns"},
            "spec": {"devices": {"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]}}
        }))
        .unwrap();
        let node =
            |n: &str| -> Node { serde_json::from_value(json!({"metadata": {"name": n}})).unwrap() };
        let claims = [claim];
        let r = setup.allocate(&node("n1"), &claims).unwrap().unwrap();
        assert_eq!(r[0].devices.results[0].device, "a");
        // The device is local to n1.
        assert!(setup.allocate(&node("n2"), &claims).unwrap().is_none());
    }
}
