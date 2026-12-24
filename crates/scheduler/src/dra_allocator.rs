//! DRA structured-parameters allocator state, `validateDeviceRequest` and
//! `allocateDevice`
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:57-95, 389-576, 994-1105, 1237-1247`).
//!
//! Slice of #4928. `allocateOne` and `Allocate` follow in the next slice.
//!
//! Deviations from the Go shape, none of them behavioural:
//! - `allocateDevice` returns a [`Rollback`] value instead of a closure;
//!   [`Run::deallocate`] applies it (a closure would borrow the run mutably
//!   for as long as it lives).
//! - There is no `context.Context`; the filter timeout is a later slice.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use kubernetes_rs_common::resources::dra::{
    Device, DeviceAllocationMode, DeviceClass, DeviceRequest, DeviceSubRequest, DeviceToleration,
    ResourceClaim, ResourceSlice,
};
use kubernetes_rs_common::resources::Node;

use crate::dra_constraints::{constraints_for_claim, Constraint, DeviceId};
use crate::dra_counters::{
    check_available_counters, deallocate_counters_for_device, AvailableCounters, ConsumedCounters,
};
use crate::dra_pools::{gather_pools, Features, Pool};
use crate::dra_request::{DeviceSubRequestAccessor, ExactDeviceRequestAccessor, RequestAccessor};
use crate::dra_selectors::{
    is_selectable, CelCache, DeviceMatchesRequest, RequestIndices, SelectableRequest,
};
use crate::dra_taints::all_taints_tolerated;

/// `resourceapi.AllocationResultsMaxSize`.
pub const ALLOCATION_RESULTS_MAX_SIZE: usize = 32;

/// `DeviceClassLister` (`internal/types.go`): looks up a DeviceClass by name.
pub trait DeviceClassLister {
    fn get(&self, name: &str) -> Result<Arc<DeviceClass>, String>;
}

/// `Allocator` (:57-74): can be used for multiple `Allocate` calls.
pub struct Allocator<'a> {
    pub features: Features,
    /// The implementation `NewAllocator` (allocator.go:157-170) picks for
    /// `features`.
    pub tier: crate::dra_pools::Tier,
    pub allocated_devices: HashSet<DeviceId>,
    pub class_lister: &'a dyn DeviceClassLister,
    pub slices: &'a [ResourceSlice],
    pub cel_cache: &'a CelCache,
    /// `availableCounters`, filled lazily per resource pool.
    pub available_counters: Arc<AvailableCounters>,
}

impl<'a> Allocator<'a> {
    /// `NewAllocator` (:80-95).
    pub fn new(
        features: Features,
        allocated_devices: HashSet<DeviceId>,
        class_lister: &'a dyn DeviceClassLister,
        slices: &'a [ResourceSlice],
        cel_cache: &'a CelCache,
    ) -> Self {
        Self {
            features,
            tier: crate::dra_pools::Tier::select(features),
            allocated_devices,
            class_lister,
            slices,
            cel_cache,
            available_counters: Arc::new(AvailableCounters::default()),
        }
    }
}

/// `requestAccessor` for either an exact request or a sub-request.
#[derive(Clone)]
pub enum Req<'r> {
    Exact(ExactDeviceRequestAccessor<'r>),
    Sub(DeviceSubRequestAccessor<'r>),
}

impl<'r> Req<'r> {
    pub fn exact(request: &'r DeviceRequest) -> Self {
        Req::Exact(ExactDeviceRequestAccessor { request })
    }
    pub fn sub(sub_request: &'r DeviceSubRequest) -> Self {
        Req::Sub(DeviceSubRequestAccessor { sub_request })
    }
}

macro_rules! delegate {
    ($self:ident, $m:ident) => {
        match $self {
            Req::Exact(a) => a.$m(),
            Req::Sub(a) => a.$m(),
        }
    };
}

impl RequestAccessor for Req<'_> {
    fn name(&self) -> &str {
        delegate!(self, name)
    }
    fn device_class_name(&self) -> &str {
        delegate!(self, device_class_name)
    }
    fn allocation_mode(&self) -> DeviceAllocationMode {
        delegate!(self, allocation_mode)
    }
    fn count(&self) -> i64 {
        delegate!(self, count)
    }
    fn admin_access(&self) -> bool {
        delegate!(self, admin_access)
    }
    fn has_admin_access(&self) -> bool {
        delegate!(self, has_admin_access)
    }
    fn selectors(&self) -> &[kubernetes_rs_common::resources::dra::DeviceSelector] {
        delegate!(self, selectors)
    }
    fn tolerations(&self) -> &[DeviceToleration] {
        delegate!(self, tolerations)
    }
}

/// `deviceWithID` (:552-556).
#[derive(Clone)]
pub struct DeviceWithId<'r> {
    pub id: DeviceId,
    pub device: &'r Device,
    pub slice: &'r ResourceSlice,
}

/// `requestData` (:528-543).
#[derive(Clone)]
pub struct RequestData<'r> {
    /// The request or subrequest which needs to be allocated.
    pub request: Req<'r>,
    /// The parent of a subrequest, `None` if not a subrequest.
    pub parent_request: Option<Req<'r>>,
    pub class: Option<Arc<DeviceClass>>,
    pub num_devices: usize,
    /// Set for the entry with `sub_request_index == 0`: the index of the
    /// subrequest which got picked during allocation.
    pub selected_sub_request_index: usize,
    /// Pre-determined set of devices for allocating "all" devices.
    pub all_devices: Vec<DeviceWithId<'r>>,
}

impl RequestData<'_> {
    /// `requestData.requestName` (:545-550).
    pub fn request_name(&self) -> String {
        match &self.parent_request {
            Some(parent) => format!("{}/{}", parent.name(), self.request.name()),
            None => self.request.name().to_string(),
        }
    }
}

/// `internalDeviceResult` (:562-569).
#[derive(Clone)]
pub struct InternalDeviceResult<'r> {
    pub device: &'r Device,
    /// Name of the request (if no subrequests) or the subrequest.
    pub request: String,
    /// Name of the request which contains the subrequest, empty otherwise.
    pub parent_request: String,
    pub id: DeviceId,
    pub slice: &'r ResourceSlice,
    pub admin_access: Option<bool>,
}

impl InternalDeviceResult<'_> {
    /// `internalDeviceResult.requestName` (:571-576).
    pub fn request_name(&self) -> String {
        if self.parent_request.is_empty() {
            self.request.clone()
        } else {
            format!("{}/{}", self.parent_request, self.request)
        }
    }
}

/// `deviceIndices` (:521-526): one required device inside a request or
/// subrequest of a certain claim.
#[derive(Debug, Clone, Copy, Default)]
pub struct DeviceIndices {
    pub claim_index: usize,
    pub request_index: usize,
    pub sub_request_index: usize,
    pub device_index: usize,
}

impl DeviceIndices {
    pub fn request_key(&self) -> RequestIndices {
        RequestIndices {
            claim_index: self.claim_index,
            request_index: self.request_index,
            sub_request_index: self.sub_request_index,
        }
    }
}

/// What undoes a successful `allocateDevice` (the closure it returns).
pub struct Rollback<'r> {
    claim_index: usize,
    base_request_name: String,
    sub_request_name: String,
    device: DeviceWithId<'r>,
    previous_num_results: usize,
    admin_access: bool,
}

/// `klog.KObj`.
pub fn kobj(claim: &ResourceClaim) -> String {
    match claim.metadata.namespace.as_deref() {
        Some(ns) if !ns.is_empty() => format!("{ns}/{}", claim.metadata.name),
        _ => claim.metadata.name.clone(),
    }
}

/// `allocator` (:475-496): the state of one running `Allocate`. Only a single
/// thread works with it.
pub struct Run<'r> {
    pub alloc: &'r Allocator<'r>,
    pub node: Option<&'r Node>,
    pub claims_to_allocate: &'r [ResourceClaim],
    pub pools: Arc<Vec<Pool<'r>>>,
    pub device_matches_request: DeviceMatchesRequest,
    /// One list of constraints per claim.
    pub constraints: Vec<Vec<Box<dyn Constraint>>>,
    /// The counters consumed by all devices that are in the process of being
    /// allocated, keyed by resource pool name.
    pub consumed_counters: ConsumedCounters,
    /// One entry per request with no subrequests and one per subrequest.
    pub request_data: HashMap<RequestIndices, RequestData<'r>>,
    /// Which devices will be newly allocated for a particular attempt to find
    /// a solution, and for which of the pod's claims (by index).
    pub allocating_devices: HashMap<DeviceId, HashSet<usize>>,
    /// Same for admin access (`allocatingAdminDevices`, :496-498). Only
    /// requests of the same claim see these entries when checking for reuse,
    /// so admin access never blocks ordinary allocation by another claim.
    pub allocating_admin_devices: HashMap<DeviceId, HashSet<usize>>,
    pub result: Vec<Vec<InternalDeviceResult<'r>>>,
    /// The `ctx` deadline of `Allocate` (`DRASchedulerFilterTimeout`).
    pub deadline: Option<std::time::Instant>,
    /// Set by `allocateOne` when it saw the deadline pass.
    pub timed_out: bool,
}

impl<'r> Run<'r> {
    /// The struct literal of `Allocate` (:98-109) plus `GatherPools` (:116-120):
    /// a `GatherPools` error is returned as `gather pool information: <err>`
    /// (:117-119), e.g. for an invalid node selector.
    pub fn new(
        alloc: &'r Allocator<'r>,
        node: Option<&'r Node>,
        claims: &'r [ResourceClaim],
    ) -> Result<Self, String> {
        let pools = gather_pools(alloc.slices, node, alloc.features)
            .map_err(|e| format!("gather pool information: {e}"))?;
        Ok(Self {
            alloc,
            node,
            claims_to_allocate: claims,
            pools: Arc::new(pools),
            device_matches_request: HashMap::new(),
            constraints: Vec::new(),
            consumed_counters: HashMap::new(),
            request_data: HashMap::new(),
            allocating_devices: HashMap::new(),
            allocating_admin_devices: HashMap::new(),
            result: vec![Vec::new(); claims.len()],
            deadline: None,
            timed_out: false,
        })
    }

    /// The constraint loop of `Allocate` (:204-224) for one claim.
    pub fn add_constraints(&mut self, claim_index: usize) -> Result<(), String> {
        let constraints = constraints_for_claim(&self.claims_to_allocate[claim_index])?;
        if self.constraints.len() <= claim_index {
            self.constraints.resize_with(claim_index + 1, Vec::new);
        }
        self.constraints[claim_index] = constraints;
        Ok(())
    }

    pub fn selectable(
        &mut self,
        key: RequestIndices,
        data: &RequestData<'r>,
        slice: &ResourceSlice,
        device_index: usize,
    ) -> Result<bool, String> {
        let claim = kobj(&self.claims_to_allocate[key.claim_index]);
        is_selectable(
            self.alloc.features,
            self.node,
            self.alloc.cel_cache,
            &mut self.device_matches_request,
            &SelectableRequest {
                indices: key,
                class: data.class.as_deref(),
                selectors: data.request.selectors(),
                claim: &claim,
            },
            slice,
            device_index,
        )
    }

    /// `validateDeviceRequest` (:389-467).
    pub fn validate_device_request(
        &mut self,
        request: Req<'r>,
        parent_request: Option<Req<'r>>,
        request_key: RequestIndices,
    ) -> Result<RequestData<'r>, String> {
        let claim = &self.claims_to_allocate[request_key.claim_index];
        let claim_name = kobj(claim);
        let mut data = RequestData {
            request,
            parent_request,
            class: None,
            num_devices: 0,
            selected_sub_request_index: 0,
            all_devices: Vec::new(),
        };
        for (i, selector) in data.request.selectors().iter().enumerate() {
            if selector.cel.is_none() {
                // Unknown future selector type!
                return Err(format!(
                    "claim {claim_name}, request {}, selector #{i}: CEL expression empty (unsupported selector type?)",
                    data.request.name()
                ));
            }
        }

        if !self.alloc.features.admin_access && data.request.has_admin_access() {
            return Err(format!(
                "claim {claim_name}, request {}: admin access is requested, but the feature is disabled",
                data.request.name()
            ));
        }

        // Should be set. If it isn't, something changed and we should refuse
        // to proceed.
        if data.request.device_class_name().is_empty() {
            return Err(format!(
                "claim {claim_name}, request {}: missing device class name (unsupported request type?)",
                data.request.name()
            ));
        }
        let class = self
            .alloc
            .class_lister
            .get(data.request.device_class_name())
            .map_err(|e| {
                format!(
                    "claim {claim_name}, request {}: could not retrieve device class {}: {e}",
                    data.request.name(),
                    data.request.device_class_name()
                )
            })?;

        // The class must be set and stored before calling isSelectable.
        data.class = Some(class);

        match data.request.allocation_mode() {
            DeviceAllocationMode::ExactCount => {
                let num_devices = data.request.count();
                if num_devices > isize::MAX as i64 {
                    // Allowed by API validation, but doesn't make sense.
                    return Err(format!(
                        "claim {claim_name}, request {}: exact count {num_devices} is too large",
                        data.request.name()
                    ));
                }
                data.num_devices = num_devices.max(0) as usize;
            }
            DeviceAllocationMode::All => {
                // If we have any request that wants "all" devices, we need to
                // figure out how much "all" is. If some pool is incomplete, we
                // stop here because allocation cannot succeed.
                let pools: Vec<(bool, bool, String, Vec<&'r ResourceSlice>)> = self
                    .pools
                    .iter()
                    .map(|p| {
                        (
                            p.is_incomplete,
                            p.is_invalid,
                            p.id.to_string(),
                            p.slices.clone(),
                        )
                    })
                    .collect();
                for (incomplete, invalid, id, slices) in pools {
                    if incomplete {
                        return Err(format!(
                            "claim {claim_name}, request {}: asks for all devices, but resource pool {id} is currently being updated",
                            data.request.name()
                        ));
                    }
                    if invalid {
                        return Err(format!(
                            "claim {claim_name}, request {}: asks for all devices, but resource pool {id} is currently invalid",
                            data.request.name()
                        ));
                    }
                    for slice in slices {
                        for device_index in 0..slice.spec.devices.len() {
                            if self.selectable(request_key, &data, slice, device_index)? {
                                let device = &slice.spec.devices[device_index];
                                data.all_devices.push(DeviceWithId {
                                    id: DeviceId::new(
                                        &slice.spec.driver,
                                        &slice.spec.pool.name,
                                        &device.name,
                                    ),
                                    device,
                                    slice,
                                });
                            }
                        }
                    }
                }
                data.num_devices = data.all_devices.len();
            }
            other => {
                return Err(format!(
                    "claim {claim_name}, request {}: unsupported count mode {other:?}",
                    data.request.name()
                ));
            }
        }
        Ok(data)
    }

    /// `deviceInUse` (:1237-1239).
    pub fn device_in_use(&self, id: &DeviceId) -> bool {
        self.alloc.allocated_devices.contains(id) || self.allocating_device_for_any_claim(id)
    }

    /// `allocatingDeviceForAnyClaim` (:1241-1243).
    pub fn allocating_device_for_any_claim(&self, id: &DeviceId) -> bool {
        self.allocating_devices
            .get(id)
            .is_some_and(|s| !s.is_empty())
    }

    /// `allocatingDeviceForClaim` (:1260-1263): checks devices allocated with
    /// and without admin access, to avoid using the same device twice in one
    /// claim.
    pub fn allocating_device_for_claim(&self, id: &DeviceId, claim_index: usize) -> bool {
        let has = |m: &HashMap<DeviceId, HashSet<usize>>| {
            m.get(id).is_some_and(|s| s.contains(&claim_index))
        };
        has(&self.allocating_devices) || has(&self.allocating_admin_devices)
    }

    /// `allocateDevice` (:994-1105): checks device availability and
    /// constraints for one candidate. The device must be selectable. If the
    /// candidate works out, the shared state is updated as if it had been
    /// allocated and a [`Rollback`] is returned; `Ok(None)` means it cannot be
    /// used. `must` turns a constraint violation into an error.
    pub fn allocate_device(
        &mut self,
        r: DeviceIndices,
        device: DeviceWithId<'r>,
        must: bool,
    ) -> Result<Option<Rollback<'r>>, String> {
        let claim_name = kobj(&self.claims_to_allocate[r.claim_index]);
        let data = &self.request_data[&r.request_key()];
        let request = data.request.clone();
        let parent = data.parent_request.clone();
        let admin_access = request.admin_access();
        if self.allocating_device_for_claim(&device.id, r.claim_index) {
            // Device in use in same claim.
            return Ok(None);
        }
        if !admin_access && self.device_in_use(&device.id) {
            // Device in use.
            return Ok(None);
        }

        // Devices that consume counters can not be allocated if the
        // PartitionableDevices feature is not enabled.
        let features = self.alloc.features;
        if !features.partitionable_devices && !device.device.consumes_counters.is_empty() {
            return Ok(None);
        }

        // The API validation logic has checked the ConsumesCounters referred
        // should exist inside SharedCounters.
        if !device.device.consumes_counters.is_empty() {
            // If a device consumes counters from a counter set, verify that
            // there is sufficient counters available.
            let (driver, pool_name) = (&device.slice.spec.driver, &device.slice.spec.pool.name);
            let pool = self
                .pools
                .iter()
                .find(|p| &p.id.driver == driver && &p.id.pool == pool_name)
                .ok_or_else(|| format!("pool {driver}/{pool_name} of a device is unknown"))?;
            let ok = check_available_counters(
                &self.alloc.available_counters,
                &mut self.consumed_counters,
                &self.alloc.allocated_devices,
                device.device,
                pool,
            )?;
            if !ok {
                // Insufficient counters.
                return Ok(None);
            }
        }

        let (parent_request_name, base_request_name, sub_request_name) = match &parent {
            None => (String::new(), request.name().to_string(), String::new()),
            Some(p) => (
                p.name().to_string(),
                p.name().to_string(),
                request.name().to_string(),
            ),
        };

        // Might be tainted, in which case the taint has to be tolerated. The
        // check is skipped if the feature is disabled.
        if features.device_taints {
            let prevented = match self.alloc.tier {
                crate::dra_pools::Tier::Stable => {
                    !all_taints_tolerated(device.device, request.tolerations())
                }
                // allocator_incubating.go:1144
                _ => crate::dra_taints::taint_prevents_allocation(
                    device.device,
                    request.tolerations(),
                ),
            };
            if prevented {
                return Ok(None);
            }
        }

        // It's available. Now check constraints.
        let constraints = &mut self.constraints[r.claim_index];
        for i in 0..constraints.len() {
            let added = constraints[i].add(
                &base_request_name,
                &sub_request_name,
                device.device,
                &device.id,
            );
            if !added {
                if must {
                    // It does not make sense to declare a claim where a
                    // constraint prevents getting all devices. Treat this as
                    // an error.
                    return Err(format!(
                        "claim {claim_name}, request {}: cannot add device {} because a claim constraint would not be satisfied",
                        request.name(),
                        device.id
                    ));
                }
                // Roll back for all previous constraints before we return.
                for constraint in constraints.iter_mut().take(i) {
                    constraint.remove(
                        &base_request_name,
                        &sub_request_name,
                        device.device,
                        &device.id,
                    );
                }
                return Ok(None);
            }
        }

        // All constraints satisfied. Mark as in use (unless we do admin
        // access) and record the result (:1074-1089).
        let map = if admin_access {
            &mut self.allocating_admin_devices
        } else {
            &mut self.allocating_devices
        };
        map.entry(device.id.clone())
            .or_default()
            .insert(r.claim_index);

        let result = InternalDeviceResult {
            request: request.name().to_string(),
            parent_request: parent_request_name,
            id: device.id.clone(),
            device: device.device,
            slice: device.slice,
            admin_access: admin_access.then_some(true),
        };
        let previous_num_results = self.result[r.claim_index].len();
        self.result[r.claim_index].push(result);

        Ok(Some(Rollback {
            claim_index: r.claim_index,
            base_request_name,
            sub_request_name,
            device,
            previous_num_results,
            admin_access,
        }))
    }

    /// The closure `allocateDevice` returns (:1093-1104).
    pub fn deallocate(&mut self, rollback: Rollback<'r>) {
        let Rollback {
            claim_index,
            base_request_name,
            sub_request_name,
            device,
            previous_num_results,
            admin_access,
        } = rollback;
        for constraint in &mut self.constraints[claim_index] {
            constraint.remove(
                &base_request_name,
                &sub_request_name,
                device.device,
                &device.id,
            );
        }
        let map = if admin_access {
            &mut self.allocating_admin_devices
        } else {
            &mut self.allocating_devices
        };
        if let Some(claims) = map.get_mut(&device.id) {
            claims.remove(&claim_index);
        }
        if self.alloc.features.partitionable_devices && !device.device.consumes_counters.is_empty()
        {
            // The device was added to the counters by `allocate_device`.
            let _ = deallocate_counters_for_device(
                &mut self.consumed_counters,
                device.device,
                &device.slice.spec.pool.name,
            );
        }
        // Truncate, but keep the underlying storage.
        self.result[claim_index].truncate(previous_num_results);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct Classes(HashMap<String, Arc<DeviceClass>>);
    impl DeviceClassLister for Classes {
        fn get(&self, name: &str) -> Result<Arc<DeviceClass>, String> {
            self.0
                .get(name)
                .cloned()
                .ok_or_else(|| format!("deviceclass.resource.k8s.io \"{name}\" not found"))
        }
    }

    fn classes() -> Classes {
        let c: DeviceClass = serde_json::from_value(json!({
            "metadata": {"name": "gpu"},
            "spec": {"selectors": [{"cel": {"expression": "device.driver == 'd'"}}]}
        }))
        .unwrap();
        Classes([("gpu".to_string(), Arc::new(c))].into())
    }

    fn slice() -> ResourceSlice {
        serde_json::from_value(json!({
            "metadata": {"name": "s"},
            "spec": {
                "driver": "d", "allNodes": true,
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
                "devices": [
                    {"name": "a", "attributes": {"model": {"string": "x"}}},
                    {"name": "b", "attributes": {"model": {"string": "y"}}}
                ]
            }
        }))
        .unwrap()
    }

    fn claim(spec: serde_json::Value) -> ResourceClaim {
        serde_json::from_value(
            json!({"metadata": {"name": "c", "namespace": "ns"}, "spec": {"devices": spec}}),
        )
        .unwrap()
    }

    fn all_features() -> Features {
        Features {
            admin_access: true,
            device_taints: true,
            partitionable_devices: true,
            prioritized_list: true,
            ..Features::default()
        }
    }

    #[test]
    fn validate_all_mode_collects_selectable_devices() {
        let cl = classes();
        let cel = CelCache::default();
        let slices = vec![slice()];
        let alloc = Allocator::new(all_features(), HashSet::new(), &cl, &slices, &cel);
        let claims = vec![claim(json!({"requests": [{"name": "r", "exactly": {
            "deviceClassName": "gpu", "allocationMode": "All",
            "selectors": [{"cel": {"expression": "device.attributes['d'].model == 'x'"}}]
        }}]}))];
        let mut run = Run::new(&alloc, None, &claims).unwrap();
        let key = RequestIndices::default();
        let data = run
            .validate_device_request(Req::exact(&claims[0].spec.devices.requests[0]), None, key)
            .unwrap();
        assert_eq!(data.num_devices, 1);
        assert_eq!(data.all_devices[0].id.device, "a");
        assert_eq!(data.request_name(), "r");
    }

    #[test]
    fn validate_errors() {
        let cl = classes();
        let cel = CelCache::default();
        let slices = vec![slice()];
        let alloc = Allocator::new(Features::default(), HashSet::new(), &cl, &slices, &cel);
        let claims = vec![
            claim(
                json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "adminAccess": true}}]}),
            ),
            claim(json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "nope"}}]})),
            claim(json!({"requests": [{"name": "r", "exactly": {"deviceClassName": ""}}]})),
        ];
        let mut run = Run::new(&alloc, None, &claims).unwrap();
        let mut err = |i: usize| {
            run.validate_device_request(
                Req::exact(&claims[i].spec.devices.requests[0]),
                None,
                RequestIndices {
                    claim_index: i,
                    ..Default::default()
                },
            )
            .err()
            .unwrap()
        };
        assert!(err(0).contains("admin access is requested, but the feature is disabled"));
        assert!(err(1).contains("could not retrieve device class nope"));
        assert!(err(2).contains("missing device class name"));
    }

    #[test]
    fn allocate_device_marks_in_use_and_rolls_back() {
        let cl = classes();
        let cel = CelCache::default();
        let slices = vec![slice()];
        let alloc = Allocator::new(all_features(), HashSet::new(), &cl, &slices, &cel);
        let claims = vec![claim(json!({
            "requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "count": 2}}],
            "constraints": [{"requests": ["r"], "matchAttribute": "d/model"}]
        }))];
        let mut run = Run::new(&alloc, None, &claims).unwrap();
        run.add_constraints(0).unwrap();
        let key = RequestIndices::default();
        let data = run
            .validate_device_request(Req::exact(&claims[0].spec.devices.requests[0]), None, key)
            .unwrap();
        run.request_data.insert(key, data);
        let r = DeviceIndices::default();
        let dev = |i: usize| DeviceWithId {
            id: DeviceId::new("d", "p", &slices[0].spec.devices[i].name),
            device: &slices[0].spec.devices[i],
            slice: &slices[0],
        };
        let rb = run.allocate_device(r, dev(0), false).unwrap().unwrap();
        assert!(run.device_in_use(&dev(0).id));
        // Same device again: in use.
        assert!(run.allocate_device(r, dev(0), false).unwrap().is_none());
        // b has another model: constraint rejects it, state is untouched.
        assert!(run.allocate_device(r, dev(1), false).unwrap().is_none());
        assert_eq!(run.result[0].len(), 1);
        // With `must` the violation is an error.
        let e = run.allocate_device(r, dev(1), true).err().unwrap();
        assert!(
            e.contains("cannot add device d/p/b because a claim constraint would not be satisfied"),
            "{e}"
        );
        run.deallocate(rb);
        assert!(!run.device_in_use(&dev(0).id));
        assert!(run.result[0].is_empty());
        // After rollback b can be the first device.
        assert!(run.allocate_device(r, dev(1), false).unwrap().is_some());
    }

    /// Admin access is tracked apart from ordinary allocation
    /// (allocator_stable.go:496-498, :1252-1263): it neither blocks nor is
    /// blocked by another claim's ordinary allocation, but one claim cannot
    /// use a device twice.
    #[test]
    fn admin_access_is_tracked_separately() {
        let cl = classes();
        let cel = CelCache::default();
        let slices = vec![slice()];
        let alloc = Allocator::new(all_features(), HashSet::new(), &cl, &slices, &cel);
        let claims = vec![
            claim(
                json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "adminAccess": true}}]}),
            ),
            claim(json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]})),
            claim(json!({"requests": [
                {"name": "r", "exactly": {"deviceClassName": "gpu", "adminAccess": true}},
                {"name": "s", "exactly": {"deviceClassName": "gpu"}}
            ]})),
        ];
        let mut run = Run::new(&alloc, None, &claims).unwrap();
        let mut idx = Vec::new();
        for (ci, c) in claims.iter().enumerate() {
            run.add_constraints(ci).unwrap();
            for (ri, request) in c.spec.devices.requests.iter().enumerate() {
                let key = RequestIndices {
                    claim_index: ci,
                    request_index: ri,
                    ..Default::default()
                };
                let data = run
                    .validate_device_request(Req::exact(request), None, key)
                    .unwrap();
                run.request_data.insert(key, data);
                idx.push(DeviceIndices {
                    claim_index: ci,
                    request_index: ri,
                    ..Default::default()
                });
            }
        }
        let dev = DeviceWithId {
            id: DeviceId::new("d", "p", "a"),
            device: &slices[0].spec.devices[0],
            slice: &slices[0],
        };
        // Admin access in claim 0 does not make the device "in use".
        let admin = run.allocate_device(idx[0], dev.clone(), false).unwrap();
        assert!(admin.is_some());
        assert!(!run.device_in_use(&dev.id));
        // So claim 1 can still allocate it normally.
        let ordinary = run.allocate_device(idx[1], dev.clone(), false).unwrap();
        assert!(ordinary.is_some());
        assert!(run.device_in_use(&dev.id));
        // And admin access from claim 2 is allowed next to it.
        let admin2 = run.allocate_device(idx[2], dev.clone(), false).unwrap();
        assert!(admin2.is_some());
        // The same claim cannot take the device again, ordinary or admin.
        assert!(run
            .allocate_device(idx[3], dev.clone(), false)
            .unwrap()
            .is_none());
        // Rolling back removes from the matching map only.
        run.deallocate(admin.unwrap());
        assert!(run.device_in_use(&dev.id));
        assert!(!run.allocating_device_for_claim(&dev.id, 0));
        run.deallocate(ordinary.unwrap());
        assert!(!run.device_in_use(&dev.id));
        assert!(run.allocating_device_for_claim(&dev.id, 2));
    }

    #[test]
    fn tainted_device_needs_a_toleration() {
        let cl = classes();
        let cel = CelCache::default();
        let mut s = slice();
        s.spec.devices[0].taints =
            vec![serde_json::from_value(json!({"key": "k", "effect": "NoSchedule"})).unwrap()];
        let slices = vec![s];
        let alloc = Allocator::new(all_features(), HashSet::new(), &cl, &slices, &cel);
        let claims = vec![claim(json!({"requests": [
            {"name": "plain", "exactly": {"deviceClassName": "gpu"}},
            {"name": "tol", "exactly": {"deviceClassName": "gpu", "tolerations": [{"key": "k", "operator": "Exists"}]}}
        ]}))];
        let mut run = Run::new(&alloc, None, &claims).unwrap();
        run.add_constraints(0).unwrap();
        for (i, request) in claims[0].spec.devices.requests.iter().enumerate() {
            let key = RequestIndices {
                request_index: i,
                ..Default::default()
            };
            let data = run
                .validate_device_request(Req::exact(request), None, key)
                .unwrap();
            run.request_data.insert(key, data);
        }
        let dev = DeviceWithId {
            id: DeviceId::new("d", "p", "a"),
            device: &slices[0].spec.devices[0],
            slice: &slices[0],
        };
        let plain = DeviceIndices::default();
        let tol = DeviceIndices {
            request_index: 1,
            ..Default::default()
        };
        assert!(run
            .allocate_device(plain, dev.clone(), false)
            .unwrap()
            .is_none());
        assert!(run.allocate_device(tol, dev, false).unwrap().is_some());
    }
}
