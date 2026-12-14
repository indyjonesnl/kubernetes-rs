//! DRA allocator search and result assembly: `allocateOne` and
//! `Allocator.Allocate`
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:97-382, 713-895`).
//!
//! Slice of #4928. Not in this slice (later ones): the filter timeout
//! (`ctx` cancellation in `allocateOne`), consumable capacity, and the
//! `DRAPrioritizedList`/`AdminAccess` end-to-end tests.

use std::collections::HashMap;

use kubernetes_rs_common::resources::dra::{
    AllocationConfigSource, AllocationResult, DeviceAllocationConfiguration,
    DeviceAllocationResult, DeviceRequestAllocationResult, ResourceClaim,
};
use kubernetes_rs_common::resources::Node;

use crate::dra_allocator::{
    kobj, Allocator, DeviceIndices, DeviceWithId, Req, Run, ALLOCATION_RESULTS_MAX_SIZE,
};
use crate::dra_constraints::DeviceId;
use crate::dra_request::{create_node_selector, RequestAccessor, SelectedDevice};
use crate::dra_selectors::RequestIndices;
use kubernetes_rs_common::resources::dra::DeviceAllocationMode;

/// The error of `Allocate`. `failed_allocation_on_node` is
/// `errors.Is(err, internal.ErrFailedAllocationOnNode)`: not fatal, allocation
/// on other nodes may proceed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocateError {
    pub message: String,
    pub failed_allocation_on_node: bool,
    /// `errors.Is(err, context.DeadlineExceeded)`: the filter timeout hit.
    pub deadline_exceeded: bool,
}

impl std::fmt::Display for AllocateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<String> for AllocateError {
    fn from(message: String) -> Self {
        Self {
            message,
            failed_allocation_on_node: false,
            deadline_exceeded: false,
        }
    }
}

impl<'r> Run<'r> {
    /// `allocateOne` (:713-895): iterates over all eligible devices (not in
    /// use, match selector, satisfy constraints) for a specific required
    /// device. Returns true if everything got allocated, an error if
    /// allocation needs to stop.
    ///
    /// `allocate_sub_request` is true when trying to allocate one particular
    /// subrequest; it lets the subrequest logic call `allocate_one` with the
    /// same device index without infinite recursion.
    pub fn allocate_one(
        &mut self,
        mut r: DeviceIndices,
        allocate_sub_request: bool,
    ) -> Result<bool, String> {
        if self
            .deadline
            .is_some_and(|d| std::time::Instant::now() >= d)
        {
            self.timed_out = true;
            return Err("filter operation aborted: context deadline exceeded".to_string());
        }
        let claims = self.claims_to_allocate;
        if r.claim_index >= claims.len() {
            // Done! Without scoring the first solution is used.
            return Ok(true);
        }

        let claim = &claims[r.claim_index];
        if r.request_index >= claim.spec.devices.requests.len() {
            // Done with the claim, continue with the next one.
            return self.allocate_one(
                DeviceIndices {
                    claim_index: r.claim_index + 1,
                    ..Default::default()
                },
                false,
            );
        }

        // `r.sub_request_index` is zero unless the loop below is in the
        // recursion chain.
        let request_key = r.request_key();
        let has_parent = self.request_data[&request_key].parent_request.is_some();

        // Subrequests are special: we only need to allocate one of them, then
        // we can move on to the next request. We enter this loop when hitting
        // the first subrequest, but not if we are already working on a
        // specific subrequest.
        if !allocate_sub_request && has_parent {
            let mut sub_request_index = 0;
            loop {
                let next = RequestIndices {
                    sub_request_index,
                    ..request_key
                };
                if !self.request_data.contains_key(&next) {
                    // Past the end of the subrequests without finding a
                    // solution -> give up.
                    return Ok(false);
                }
                r.sub_request_index = sub_request_index;
                let success = self.allocate_one(r, true /* prevent infinite recursion */)?;
                // If allocation with a subrequest succeeds, return without
                // attempting the remaining subrequests.
                if success {
                    // Store the index of the selected subrequest.
                    if let Some(data) = self.request_data.get_mut(&request_key) {
                        data.selected_sub_request_index = sub_request_index;
                    }
                    return Ok(true);
                }
                sub_request_index += 1;
            }
        }

        // Look up the current request that we are attempting to satisfy. This
        // can be either a request or a subrequest.
        let data = &self.request_data[&request_key];
        let request = data.request.clone();
        let do_all_devices = request.allocation_mode() == DeviceAllocationMode::All;

        // At least one device is required for 'All' allocation mode.
        if do_all_devices && data.all_devices.is_empty() {
            return Ok(false);
        }

        // We already know how many devices per request are needed.
        let num_devices = data.num_devices;
        if r.device_index >= num_devices {
            // Done with request, continue with next one. We have completed the
            // work for the request or subrequest, so we can no longer be
            // allocating devices for a subrequest.
            return self.allocate_one(
                DeviceIndices {
                    claim_index: r.claim_index,
                    request_index: r.request_index + 1,
                    ..Default::default()
                },
                false,
            );
        }

        // Compare rather than add, so a large count cannot wrap the sum.
        // `device_index` is below `num_devices` here, so remaining is positive.
        let remaining = num_devices - r.device_index;
        let available =
            ALLOCATION_RESULTS_MAX_SIZE.saturating_sub(self.result[r.claim_index].len());
        if remaining > available {
            // Don't return an error here since we want to keep searching for a
            // solution that works.
            return Ok(false);
        }

        if do_all_devices {
            // For "all" devices we already know which ones we need. We just
            // need to check whether we can use them.
            let device = data.all_devices[r.device_index].clone();
            let Some(rollback) = self.allocate_device(r, device, true)? else {
                // The order in which we allocate "all" devices doesn't matter,
                // so we only try with the one which was up next. If we
                // couldn't get all of them, then there is no solution and we
                // have to stop.
                return Ok(false);
            };
            let done = self.allocate_one(
                DeviceIndices {
                    claim_index: r.claim_index,
                    request_index: r.request_index,
                    device_index: r.device_index + 1,
                    ..Default::default()
                },
                allocate_sub_request,
            )?;
            if !done {
                // Backtrack.
                self.deallocate(rollback);
                return Ok(false);
            }
            return Ok(done);
        }

        // We need to find suitable devices.
        let pools = std::sync::Arc::clone(&self.pools);
        for pool in pools.iter() {
            // We don't allocate devices from invalid or incomplete pools, but
            // don't error out here since there might be available devices in
            // other pools.
            if pool.is_incomplete || pool.is_invalid {
                continue;
            }
            for &slice in &pool.slices {
                for (device_index, dev) in slice.spec.devices.iter().enumerate() {
                    let device_id = DeviceId::new(&pool.id.driver, &pool.id.pool, &dev.name);

                    // Checking for "in use" is cheap and thus gets done first.
                    // The same-claim check is unconditional, as in upstream
                    // allocator_stable.go:840-843, so a device already taken by
                    // another request of this claim (with or without admin
                    // access) is skipped before any selector runs.
                    if self.allocating_device_for_claim(&device_id, r.claim_index) {
                        continue;
                    }
                    if !request.admin_access() && self.device_in_use(&device_id) {
                        continue;
                    }

                    // Next check selectors.
                    let data = self.request_data[&request_key].clone();
                    if !self.selectable(request_key, &data, slice, device_index)? {
                        continue;
                    }

                    // Finally treat as allocated and move on to the next
                    // device.
                    let device = DeviceWithId {
                        id: device_id,
                        device: dev,
                        slice,
                    };
                    let Some(rollback) = self.allocate_device(r, device, false)? else {
                        // In use or constraint violated...
                        continue;
                    };
                    let done = self.allocate_one(
                        DeviceIndices {
                            device_index: r.device_index + 1,
                            ..r
                        },
                        allocate_sub_request,
                    )?;

                    // If we found a solution, then we can stop.
                    if done {
                        return Ok(done);
                    }

                    // Otherwise try some other device after rolling back.
                    self.deallocate(rollback);
                }
            }
        }

        // If we get here without finding a solution, then there is none.
        Ok(false)
    }
}

impl<'a> Allocator<'a> {
    /// `Allocate` (:97-382): the devices to allocate for `claims` on `node`,
    /// one result per claim; `Ok(None)` if the claims cannot be satisfied on
    /// this node. An error means something is invalid for the claims
    /// themselves (or an invalid pool was seen and nothing else worked, see
    /// `failed_allocation_on_node`).
    pub fn allocate<'r>(
        &'r self,
        node: Option<&'r Node>,
        claims: &'r [ResourceClaim],
    ) -> Result<Option<Vec<AllocationResult>>, AllocateError>
    where
        'a: 'r,
    {
        self.allocate_with_timeout(node, claims, None)
    }

    /// `Allocate` with a deadline on its context: `allocateOne` aborts once it
    /// has passed (:714-716) and the error says so.
    pub fn allocate_with_timeout<'r>(
        &'r self,
        node: Option<&'r Node>,
        claims: &'r [ResourceClaim],
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<Vec<AllocationResult>>, AllocateError>
    where
        'a: 'r,
    {
        // The context with the timeout is created before `Allocate` is called
        // (dynamicresources.go:693-700), so gathering the pools is part of the
        // budget too.
        let deadline = timeout.map(|t| std::time::Instant::now() + t);
        let mut run = Run::new(self, node, claims)?;
        run.deadline = deadline;

        // This is where we sanity check that we can actually handle the claims
        // and their requests. For each claim we determine how many devices
        // need to be allocated. If not all can be stored in the result, the
        // claim cannot be allocated.
        for (claim_index, claim) in claims.iter().enumerate() {
            let mut min_devices_per_claim = 0usize;

            for (request_index, request) in claim.spec.devices.requests.iter().enumerate() {
                let mut key = RequestIndices {
                    claim_index,
                    request_index,
                    sub_request_index: 0,
                };
                let has_sub_requests = !request.first_available.is_empty();

                // Error out if the prioritizedList feature is not enabled and
                // the request has subrequests, to avoid surprising behavior.
                if !self.features.prioritized_list && has_sub_requests {
                    return Err(format!(
                        "claim {}, request {}: has subrequests, but the DRAPrioritizedList feature is disabled",
                        kobj(claim),
                        request.name
                    )
                    .into());
                }

                let min_devices_per_request;
                if has_sub_requests {
                    // A request with subrequests gets one entry per subrequest.
                    // Only a lower bound is predictable: it depends on which
                    // subrequest gets chosen.
                    let mut min = usize::MAX;
                    for (i, sub) in request.first_available.iter().enumerate() {
                        let data = run.validate_device_request(
                            Req::sub(sub),
                            Some(Req::exact(request)),
                            key,
                        )?;
                        key.sub_request_index = i;
                        min = min.min(data.num_devices);
                        run.request_data.insert(key, data);
                    }
                    min_devices_per_request = min;
                } else {
                    let data = run.validate_device_request(Req::exact(request), None, key)?;
                    min_devices_per_request = data.num_devices;
                    run.request_data.insert(key, data);
                }
                // Compare against the remaining capacity before adding, so a
                // large count cannot overflow the total.
                if min_devices_per_request
                    > ALLOCATION_RESULTS_MAX_SIZE
                        - min_devices_per_claim.min(ALLOCATION_RESULTS_MAX_SIZE)
                {
                    return Err(format!(
                        "claim {}, request {}: adding {} devices exceeds the claim limit of {}, with {} already accounted for",
                        kobj(claim),
                        request.name,
                        min_devices_per_request,
                        ALLOCATION_RESULTS_MAX_SIZE,
                        min_devices_per_claim
                    )
                    .into());
                }
                min_devices_per_claim += min_devices_per_request;
            }

            // Constraints are assumed to be monotonic: once a constraint
            // returns false, adding more devices will not cause it to return
            // true. This allows the search to stop early.
            run.add_constraints(claim_index)?;
        }

        // All errors get created such that they can be returned by Allocate
        // without further wrapping.
        let done = match run.allocate_one(DeviceIndices::default(), false) {
            Ok(done) => done,
            Err(message) => {
                return Err(AllocateError {
                    message,
                    failed_allocation_on_node: false,
                    deadline_exceeded: run.timed_out,
                })
            }
        };
        if !done {
            // If no devices could be allocated, but we found one or more
            // invalid pools, return an error here. We didn't do it during
            // allocation since there might be valid pools from which the
            // claims could be satisfied.
            if run.pools.iter().any(|p| p.is_invalid) {
                // Not a fatal error, allocation on other nodes may proceed.
                // The error is only surfaced if allocation fails on all nodes.
                return Err(AllocateError {
                    message: "invalid resource pools were encountered".to_string(),
                    failed_allocation_on_node: true,
                    deadline_exceeded: false,
                });
            }
            return Ok(None);
        }

        let mut result = Vec::with_capacity(run.result.len());
        for (claim_index, internal_devices) in run.result.iter().enumerate() {
            let claim = &claims[claim_index];
            let mut allocation = AllocationResult {
                devices: DeviceAllocationResult {
                    results: internal_devices
                        .iter()
                        .map(|d| DeviceRequestAllocationResult {
                            request: d.request_name(),
                            driver: d.id.driver.clone(),
                            pool: d.id.pool.clone(),
                            device: d.id.device.clone(),
                            admin_access: d.admin_access,
                            ..Default::default()
                        })
                        .collect(),
                    config: Vec::new(),
                },
                node_selector: None,
                allocation_timestamp: None,
            };
            populate_configs(&run, claim_index, claim, &mut allocation);

            // Determine node selector.
            let selected: Vec<SelectedDevice<'_>> = internal_devices
                .iter()
                .map(|d| SelectedDevice {
                    device: d.device,
                    slice: d.slice,
                })
                .collect();
            allocation.node_selector = create_node_selector(&selected).map_err(|e| {
                format!("create NodeSelector for claim {}: {e}", claim.metadata.name)
            })?;
            result.push(allocation);
        }
        Ok(Some(result))
    }
}

/// "Populate configs" (:294-371).
fn populate_configs(
    run: &Run<'_>,
    claim_index: usize,
    claim: &ResourceClaim,
    allocation: &mut AllocationResult,
) {
    // Each class config gets added only once. Track which class configs have
    // been added and at which position in `allocation.devices.config`.
    let mut config_indexes_for_class: HashMap<String, (usize, usize)> = HashMap::new();
    for request_index in 0..claim.spec.devices.requests.len() {
        let mut key = RequestIndices {
            claim_index,
            request_index,
            sub_request_index: 0,
        };
        let mut data = &run.request_data[&key];
        if data.parent_request.is_some() {
            // We need the class of the selected subrequest.
            key.sub_request_index = data.selected_sub_request_index;
            data = &run.request_data[&key];
        }

        let Some(class) = &data.class else {
            continue;
        };
        if let Some(&(start, end)) = config_indexes_for_class.get(&class.metadata.name) {
            // The configs for the class have already been added. Just append
            // the request name for the request class.
            for config in &mut allocation.devices.config[start..end] {
                config.requests.push(data.request_name());
            }
            continue;
        }

        // Add all configs for the class once.
        let initial = allocation.devices.config.len();
        for config in &class.spec.config {
            allocation
                .devices
                .config
                .push(DeviceAllocationConfiguration {
                    source: Some(AllocationConfigSource::FromClass),
                    requests: vec![data.request_name()],
                    opaque: config.opaque.clone(),
                });
        }
        config_indexes_for_class.insert(
            class.metadata.name.clone(),
            (initial, allocation.devices.config.len()),
        );
    }
    for config in &claim.spec.devices.config {
        let claim_config = || DeviceAllocationConfiguration {
            source: Some(AllocationConfigSource::FromClaim),
            requests: config.requests.clone(),
            opaque: config.opaque.clone(),
        };
        // If Requests are empty, it applies to all. So it can just be included.
        if config.requests.is_empty() {
            allocation.devices.config.push(claim_config());
            continue;
        }

        for (i, request) in claim.spec.devices.requests.iter().enumerate() {
            if config.requests.contains(&request.name) {
                allocation.devices.config.push(claim_config());
                continue;
            }

            let key = RequestIndices {
                claim_index,
                request_index: i,
                sub_request_index: 0,
            };
            let data = &run.request_data[&key];
            if data.parent_request.is_none() {
                continue;
            }

            let sub_request = &request.first_available[data.selected_sub_request_index];
            let sub_request_name = format!("{}/{}", request.name, sub_request.name);
            if config.requests.contains(&sub_request_name) {
                allocation.devices.config.push(claim_config());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dra_allocator::DeviceClassLister;
    use crate::dra_pools::Features;
    use crate::dra_selectors::CelCache;
    use kubernetes_rs_common::resources::dra::{DeviceClass, ResourceSlice};
    use serde_json::json;
    use std::collections::HashSet;
    use std::sync::Arc;

    struct Classes(HashMap<String, Arc<DeviceClass>>);
    impl DeviceClassLister for Classes {
        fn get(&self, name: &str) -> Result<Arc<DeviceClass>, String> {
            self.0
                .get(name)
                .cloned()
                .ok_or_else(|| format!("{name} not found"))
        }
    }

    fn classes() -> Classes {
        let gpu: DeviceClass = serde_json::from_value(json!({
            "metadata": {"name": "gpu"},
            "spec": {
                "selectors": [{"cel": {"expression": "device.driver == 'd'"}}],
                "config": [{"opaque": {"driver": "d", "parameters": {"from": "class"}}}]
            }
        }))
        .unwrap();
        Classes([("gpu".to_string(), Arc::new(gpu))].into())
    }

    fn slice(devices: serde_json::Value, node: Option<&str>) -> ResourceSlice {
        let mut spec = json!({
            "driver": "d",
            "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
            "devices": devices
        });
        match node {
            Some(n) => spec["nodeName"] = json!(n),
            None => spec["allNodes"] = json!(true),
        }
        serde_json::from_value(json!({"metadata": {"name": "s"}, "spec": spec})).unwrap()
    }

    fn claim(devices: serde_json::Value) -> ResourceClaim {
        serde_json::from_value(
            json!({"metadata": {"name": "c", "namespace": "ns"}, "spec": {"devices": devices}}),
        )
        .unwrap()
    }

    fn features() -> Features {
        Features {
            prioritized_list: true,
            admin_access: true,
            ..Features::default()
        }
    }

    fn run_allocate(
        slices: &[ResourceSlice],
        allocated: HashSet<DeviceId>,
        claims: &[ResourceClaim],
        features: Features,
    ) -> Result<Option<Vec<AllocationResult>>, AllocateError> {
        let cl = classes();
        let cel = CelCache::default();
        let alloc = Allocator::new(features, allocated, &cl, slices, &cel);
        let node: Node = serde_json::from_value(json!({"metadata": {"name": "n1"}})).unwrap();
        alloc.allocate(Some(&node), claims)
    }

    fn devices(r: &AllocationResult) -> Vec<(String, String)> {
        r.devices
            .results
            .iter()
            .map(|d| (d.request.clone(), d.device.clone()))
            .collect()
    }

    #[test]
    fn picks_first_free_devices_and_skips_allocated() {
        let slices = vec![slice(
            json!([{"name": "a"}, {"name": "b"}, {"name": "c"}]),
            None,
        )];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "count": 2}}]}),
        )];
        let allocated: HashSet<_> = [DeviceId::new("d", "p", "a")].into();
        let r = run_allocate(&slices, allocated, &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(
            devices(&r[0]),
            vec![("r".into(), "b".into()), ("r".into(), "c".into())]
        );
        // The class config is attached once, for request r.
        assert_eq!(r[0].devices.config.len(), 1);
        assert_eq!(r[0].devices.config[0].requests, vec!["r".to_string()]);
        assert_eq!(
            r[0].devices.config[0].source,
            Some(AllocationConfigSource::FromClass)
        );
        // allNodes slice: available everywhere.
        assert!(r[0].node_selector.is_none());
    }

    #[test]
    fn not_enough_devices_means_no_allocation() {
        let slices = vec![slice(json!([{"name": "a"}]), None)];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "count": 2}}]}),
        )];
        assert!(run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .is_none());
    }

    #[test]
    fn two_claims_do_not_share_a_device() {
        let slices = vec![slice(json!([{"name": "a"}, {"name": "b"}]), Some("n1"))];
        let claims = vec![
            claim(json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]})),
            claim(json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]})),
        ];
        let r = run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(r[0].devices.results[0].device, "a");
        assert_eq!(r[1].devices.results[0].device, "b");
        // Node-local slice restricts the claim to the node.
        let f = r[0].node_selector.as_ref().unwrap().node_selector_terms[0]
            .match_fields
            .as_ref()
            .unwrap();
        assert_eq!(f[0].values.as_ref().unwrap()[0], "n1");
    }

    #[test]
    fn match_attribute_backtracks_to_a_consistent_set() {
        let slices = vec![slice(
            json!([
                {"name": "a", "attributes": {"zone": {"string": "z1"}}},
                {"name": "b", "attributes": {"zone": {"string": "z2"}}},
                {"name": "c", "attributes": {"zone": {"string": "z2"}}}
            ]),
            None,
        )];
        let claims = vec![claim(json!({
            "requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "count": 2}}],
            "constraints": [{"matchAttribute": "d/zone"}]
        }))];
        let r = run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(
            devices(&r[0]),
            vec![("r".into(), "b".into()), ("r".into(), "c".into())]
        );
    }

    #[test]
    fn all_mode_takes_every_matching_device() {
        let slices = vec![slice(json!([{"name": "a"}, {"name": "b"}]), None)];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "allocationMode": "All"}}]}),
        )];
        let r = run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(r[0].devices.results.len(), 2);
        // One device already allocated: "all" cannot be satisfied.
        let allocated: HashSet<_> = [DeviceId::new("d", "p", "a")].into();
        assert!(run_allocate(&slices, allocated, &claims, features())
            .unwrap()
            .is_none());
    }

    #[test]
    fn first_available_picks_the_first_satisfiable_subrequest() {
        let slices = vec![slice(
            json!([{"name": "small", "attributes": {"size": {"int": 1}}}]),
            None,
        )];
        let claims = vec![claim(json!({"requests": [{"name": "r", "firstAvailable": [
            {"name": "big", "deviceClassName": "gpu", "selectors": [{"cel": {"expression": "device.attributes['d'].size == 2"}}]},
            {"name": "small", "deviceClassName": "gpu"}
        ]}], "config": [{"requests": ["r/small"], "opaque": {"driver": "d", "parameters": {}}}]}))];
        let r = run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(devices(&r[0]), vec![("r/small".into(), "small".into())]);
        // class config for the selected subrequest + the claim config naming it.
        let sources: Vec<_> = r[0]
            .devices
            .config
            .iter()
            .map(|c| c.source.clone())
            .collect();
        assert_eq!(
            sources,
            vec![
                Some(AllocationConfigSource::FromClass),
                Some(AllocationConfigSource::FromClaim)
            ]
        );
        assert_eq!(r[0].devices.config[0].requests, vec!["r/small".to_string()]);
    }

    #[test]
    fn sub_requests_need_the_prioritized_list_feature() {
        let slices = vec![slice(json!([{"name": "a"}]), None)];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "firstAvailable": [{"name": "s", "deviceClassName": "gpu"}]}]}),
        )];
        let e = run_allocate(&slices, HashSet::new(), &claims, Features::default()).unwrap_err();
        assert!(
            e.message.contains("DRAPrioritizedList feature is disabled"),
            "{e}"
        );
    }

    #[test]
    fn invalid_pool_is_a_failed_allocation_on_node() {
        // Duplicate device name makes the pool invalid; nothing allocatable.
        let slices = vec![slice(json!([{"name": "a"}, {"name": "a"}]), None)];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]}),
        )];
        let e = run_allocate(&slices, HashSet::new(), &claims, features()).unwrap_err();
        assert!(e.failed_allocation_on_node);
        assert!(e
            .message
            .contains("invalid resource pools were encountered"));
    }

    #[test]
    fn same_claim_device_is_skipped_before_selectors_run() {
        // allocateOne checks allocatingDeviceForClaim unconditionally, ahead of
        // the selectors (allocator_stable.go:840-843). Request "admin" takes
        // device "a" (no attributes); request "r" must skip "a" without ever
        // evaluating its selector there (a missing attribute is a CEL runtime
        // error) and land on "b".
        let slices = vec![slice(
            json!([{"name": "a"}, {"name": "b", "attributes": {"size": {"int": 2}}}]),
            None,
        )];
        let claims = vec![claim(json!({"requests": [
            {"name": "admin", "exactly": {"deviceClassName": "gpu", "adminAccess": true}},
            {"name": "r", "exactly": {"deviceClassName": "gpu",
                "selectors": [{"cel": {"expression": "device.attributes['d'].size == 2"}}]}}
        ]}))];
        let r = run_allocate(&slices, HashSet::new(), &claims, features())
            .unwrap()
            .unwrap();
        assert_eq!(
            devices(&r[0]),
            vec![("admin".into(), "a".into()), ("r".into(), "b".into())]
        );
    }

    #[test]
    fn request_limit_is_enforced() {
        let slices = vec![slice(json!([{"name": "a"}]), None)];
        let claims = vec![claim(
            json!({"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu", "count": 33}}]}),
        )];
        let e = run_allocate(&slices, HashSet::new(), &claims, features()).unwrap_err();
        assert!(e.message.contains("exceeds the claim limit of 32"), "{e}");
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::*;
    use crate::dra_allocator::DeviceClassLister;
    use crate::dra_pools::Features;
    use crate::dra_selectors::CelCache;
    use kubernetes_rs_common::resources::dra::{DeviceClass, ResourceSlice};
    use serde_json::json;
    use std::collections::HashSet;
    use std::sync::Arc;

    struct One(Arc<DeviceClass>);
    impl DeviceClassLister for One {
        fn get(&self, _: &str) -> Result<Arc<DeviceClass>, String> {
            Ok(self.0.clone())
        }
    }

    #[test]
    fn an_expired_deadline_aborts_the_search() {
        let class: DeviceClass =
            serde_json::from_value(json!({"metadata": {"name": "gpu"}, "spec": {}})).unwrap();
        let slices: Vec<ResourceSlice> = vec![serde_json::from_value(json!({
            "metadata": {"name": "s"},
            "spec": {"driver": "d", "allNodes": true,
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
                "devices": [{"name": "a"}]}
        }))
        .unwrap()];
        let claims: Vec<ResourceClaim> = vec![serde_json::from_value(json!({
            "metadata": {"name": "c", "namespace": "ns"},
            "spec": {"devices": {"requests": [{"name": "r", "exactly": {"deviceClassName": "gpu"}}]}}
        }))
        .unwrap()];
        let cl = One(Arc::new(class));
        let cel = CelCache::default();
        let alloc = Allocator::new(Features::default(), HashSet::new(), &cl, &slices, &cel);
        let e = alloc
            .allocate_with_timeout(None, &claims, Some(std::time::Duration::ZERO))
            .unwrap_err();
        assert!(e.deadline_exceeded, "{e}");
        // Without a deadline the same claim allocates.
        assert!(alloc.allocate(None, &claims).unwrap().is_some());
    }
}
