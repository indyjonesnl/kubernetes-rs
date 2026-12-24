//! DRA allocator device selection: `isSelectable`, `selectorsMatch`, the
//! `matchKey` cache and `requestIndices`
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:503-517, 898-992`),
//! plus the CEL compilation cache the allocator reads through
//! (`alloc.celCache.GetOrCompile`, `cel/cache.go`).
//!
//! Slice of #4928. `selectorsMatch` returns an error for an invalid selector,
//! which aborts the allocation instead of moving on to the next node.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use kubernetes_rs_common::resources::dra::{Device, DeviceClass, DeviceSelector, ResourceSlice};
use kubernetes_rs_common::resources::Node;

use crate::dra_cel::{CompilationResult, Device as CelDevice};
use crate::dra_constraints::DeviceId;
use crate::dra_pools::{node_matches, Features};

/// `requestIndices` (:514-517): identifies one request or subrequest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct RequestIndices {
    /// The index of the claim in the allocator.
    pub claim_index: usize,
    /// The index of the request in the claim.
    pub request_index: usize,
    /// The index of the subrequest in the parent request.
    pub sub_request_index: usize,
}

/// `matchKey` (:503-506): a device/request pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MatchKey {
    pub device_id: DeviceId,
    pub request: RequestIndices,
}

/// `alloc.deviceMatchesRequest`: the result of checking a request against a
/// device is independent of what has been allocated, so it is cached.
pub type DeviceMatchesRequest = HashMap<MatchKey, bool>;

/// `cel.Cache` (`GetOrCompile`): compiled selector expressions by source.
/// A compile error is cached too, as upstream's `CompilationResult.Error`.
#[derive(Default)]
pub struct CelCache {
    compiled: Mutex<HashMap<String, Arc<Result<CompilationResult, String>>>>,
}

impl CelCache {
    pub fn get_or_compile(&self, expression: &str) -> Arc<Result<CompilationResult, String>> {
        let mut compiled = self.compiled.lock().unwrap_or_else(|e| e.into_inner());
        compiled
            .entry(expression.to_string())
            .or_insert_with(|| Arc::new(CompilationResult::compile(expression)))
            .clone()
    }
}

/// Where a selector list comes from, for error messages: a device class or
/// the claim being allocated (`klog.KObj`, i.e. `namespace/name`).
#[derive(Debug, Clone, Copy)]
pub enum SelectorOwner<'a> {
    Class(&'a str),
    Claim(&'a str),
}

impl SelectorOwner<'_> {
    fn prefix(&self, index: usize) -> String {
        match self {
            SelectorOwner::Class(name) => format!("class {name}: selector #{index}"),
            SelectorOwner::Claim(name) => format!("claim {name}: selector #{index}"),
        }
    }
}

/// `selectorsMatch` (:950-992): whether all selectors match the device.
pub fn selectors_match(
    cache: &CelCache,
    owner: SelectorOwner<'_>,
    device: &Device,
    device_id: &DeviceId,
    selectors: &[DeviceSelector],
) -> Result<bool, String> {
    static NO_ATTRIBUTES: std::collections::BTreeMap<
        String,
        kubernetes_rs_common::resources::dra::DeviceAttribute,
    > = std::collections::BTreeMap::new();
    static NO_CAPACITY: std::collections::BTreeMap<
        String,
        kubernetes_rs_common::resources::dra::DeviceCapacity,
    > = std::collections::BTreeMap::new();
    for (i, selector) in selectors.iter().enumerate() {
        let Some(cel) = &selector.cel else {
            return Err(format!("{}: no CEL expression", owner.prefix(i)));
        };
        let expr = cache.get_or_compile(&cel.expression);
        let expr = match expr.as_ref() {
            Ok(expr) => expr,
            // Could happen if some future apiserver accepted some future
            // expression and then got downgraded.
            Err(e) => return Err(format!("{}: CEL compile error: {e}", owner.prefix(i))),
        };
        let matches = expr
            .device_matches(&CelDevice {
                driver: &device_id.driver,
                attributes: device.attributes.as_ref().unwrap_or(&NO_ATTRIBUTES),
                allow_multiple_allocations: device.allow_multiple_allocations,
                capacity: device.capacity.as_ref().unwrap_or(&NO_CAPACITY),
            })
            .map_err(|e| format!("{}: CEL runtime error: {e}", owner.prefix(i)))?;
        if !matches {
            return Ok(false);
        }
    }
    // All of them match.
    Ok(true)
}

/// What `isSelectable` reads from the request data: the device class of the
/// request (if any), the request's own selectors and the claim's name.
pub struct SelectableRequest<'a> {
    pub indices: RequestIndices,
    pub class: Option<&'a DeviceClass>,
    pub selectors: &'a [DeviceSelector],
    /// `klog.KObj(claim)` of the claim being allocated.
    pub claim: &'a str,
}

/// `isSelectable` (:898-948): whether the device can be used for the request
/// regardless of what is allocated already. Results are cached in `cache`.
pub fn is_selectable(
    features: Features,
    node: Option<&Node>,
    cel: &CelCache,
    cache: &mut DeviceMatchesRequest,
    request: &SelectableRequest<'_>,
    slice: &ResourceSlice,
    device_index: usize,
) -> Result<bool, String> {
    let device = &slice.spec.devices[device_index];
    if !features.device_binding_and_status && !device.binding_conditions.is_empty() {
        // Devices with binding conditions are not supported, feature is off.
        return Ok(false);
    }

    let device_id = DeviceId::new(&slice.spec.driver, &slice.spec.pool.name, &device.name);
    let key = MatchKey {
        device_id: device_id.clone(),
        request: request.indices,
    };
    if let Some(matches) = cache.get(&key) {
        // No need to check again.
        return Ok(*matches);
    }

    if let Some(class) = request.class {
        let matches = selectors_match(
            cel,
            SelectorOwner::Class(&class.metadata.name),
            device,
            &device_id,
            &class.spec.selectors,
        )?;
        if !matches {
            cache.insert(key, false);
            return Ok(false);
        }
    }

    let matches = selectors_match(
        cel,
        SelectorOwner::Claim(request.claim),
        device,
        &device_id,
        request.selectors,
    )?;
    if !matches {
        cache.insert(key, false);
        return Ok(false);
    }

    if slice.spec.per_device_node_selection.unwrap_or(false)
        && !node_matches(
            node,
            device.node_name.as_deref().unwrap_or(""),
            device.all_nodes.unwrap_or(false),
            device.node_selector.as_ref(),
        )
        .map_err(|e| format!("failed to perform node selection for device {device_id}: {e}"))?
    {
        cache.insert(key, false);
        return Ok(false);
    }

    cache.insert(key, true);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn slice(devices: serde_json::Value, extra: serde_json::Value) -> ResourceSlice {
        let mut spec = json!({"driver": "d", "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1}, "devices": devices, "allNodes": true});
        for (k, v) in extra.as_object().unwrap() {
            spec[k] = v.clone();
        }
        serde_json::from_value(json!({"metadata": {"name": "s"}, "spec": spec})).unwrap()
    }

    fn sels(exprs: &[&str]) -> Vec<DeviceSelector> {
        exprs
            .iter()
            .map(|e| serde_json::from_value(json!({"cel": {"expression": e}})).unwrap())
            .collect()
    }

    fn req<'a>(
        selectors: &'a [DeviceSelector],
        class: Option<&'a DeviceClass>,
    ) -> SelectableRequest<'a> {
        SelectableRequest {
            indices: RequestIndices::default(),
            class,
            selectors,
            claim: "ns/c",
        }
    }

    #[test]
    fn selectors_all_must_match_and_errors_name_the_owner() {
        let cache = CelCache::default();
        let s = slice(
            json!([{"name": "a", "attributes": {"model": {"string": "x"}}}]),
            json!({}),
        );
        let id = DeviceId::new("d", "p", "a");
        let dev = &s.spec.devices[0];
        let ok = sels(&[
            "device.attributes['d'].model == 'x'",
            "device.driver == 'd'",
        ]);
        assert!(selectors_match(&cache, SelectorOwner::Claim("ns/c"), dev, &id, &ok).unwrap());
        let no = sels(&["device.driver == 'd'", "device.driver == 'other'"]);
        assert!(!selectors_match(&cache, SelectorOwner::Claim("ns/c"), dev, &id, &no).unwrap());
        let bad = sels(&["device.driver =="]);
        let e = selectors_match(&cache, SelectorOwner::Class("gpu"), dev, &id, &bad).unwrap_err();
        assert!(
            e.starts_with("class gpu: selector #0: CEL compile error"),
            "{e}"
        );
        let e = selectors_match(&cache, SelectorOwner::Claim("ns/c"), dev, &id, &bad).unwrap_err();
        assert!(
            e.starts_with("claim ns/c: selector #0: CEL compile error"),
            "{e}"
        );
    }

    #[test]
    fn is_selectable_class_request_binding_and_cache() {
        let cel = CelCache::default();
        let mut cache = DeviceMatchesRequest::new();
        let s = slice(
            json!([
                {"name": "a", "attributes": {"model": {"string": "x"}}},
                {"name": "bound", "bindingConditions": ["c"]}
            ]),
            json!({}),
        );
        let class: DeviceClass = serde_json::from_value(json!({
            "metadata": {"name": "gpu"},
            "spec": {"selectors": [{"cel": {"expression": "device.driver == 'd'"}}]}
        }))
        .unwrap();
        let own = sels(&["device.attributes['d'].model == 'x'"]);
        let r = req(&own, Some(&class));
        let f = Features::default();
        assert!(is_selectable(f, None, &cel, &mut cache, &r, &s, 0).unwrap());
        assert_eq!(cache.len(), 1);
        // Binding conditions without the feature are not selectable (and not cached).
        assert!(!is_selectable(f, None, &cel, &mut cache, &r, &s, 1).unwrap());
        assert_eq!(cache.len(), 1);
        // A cached result is returned without evaluating again.
        cache.insert(
            MatchKey {
                device_id: DeviceId::new("d", "p", "a"),
                request: RequestIndices::default(),
            },
            false,
        );
        assert!(!is_selectable(f, None, &cel, &mut cache, &r, &s, 0).unwrap());
        // Feature on: binding-condition device passes selectors (no attribute needed by class).
        let f2 = Features {
            device_binding_and_status: true,
            ..Features::default()
        };
        let none: Vec<DeviceSelector> = vec![];
        let r2 = req(&none, Some(&class));
        assert!(
            is_selectable(f2, None, &cel, &mut DeviceMatchesRequest::new(), &r2, &s, 1).unwrap()
        );
    }

    #[test]
    fn per_device_node_selection_filters_on_the_node() {
        let cel = CelCache::default();
        let s = slice(
            json!([{"name": "a", "nodeName": "n1"}, {"name": "b", "nodeName": "n2"}]),
            json!({"perDeviceNodeSelection": true, "allNodes": null}),
        );
        let node: Node = serde_json::from_value(json!({"metadata": {"name": "n1"}})).unwrap();
        let none: Vec<DeviceSelector> = vec![];
        let r = req(&none, None);
        let f = Features {
            partitionable_devices: true,
            ..Features::default()
        };
        let mut c = DeviceMatchesRequest::new();
        assert!(is_selectable(f, Some(&node), &cel, &mut c, &r, &s, 0).unwrap());
        assert!(!is_selectable(f, Some(&node), &cel, &mut c, &r, &s, 1).unwrap());
    }

    #[test]
    fn capacity_device_with_driver_only_selector_matches() {
        let cache = CelCache::default();
        let s = slice(
            json!([{"name": "a", "capacity": {"memory": {"value": "1Gi"}}}]),
            json!({}),
        );
        let id = DeviceId::new("d", "p", "a");
        let ok = sels(&["device.driver == 'd'"]);
        assert!(selectors_match(
            &cache,
            SelectorOwner::Claim("ns/c"),
            &s.spec.devices[0],
            &id,
            &ok
        )
        .unwrap());
    }

    #[test]
    fn invalid_per_device_node_selector_is_an_error() {
        let cel = CelCache::default();
        let s = slice(
            json!([{"name": "a", "nodeSelector": {"nodeSelectorTerms": [
                {"matchExpressions": [{"key": "k", "operator": "Bogus"}]}]}}]),
            json!({"perDeviceNodeSelection": true, "allNodes": null}),
        );
        let node: Node = serde_json::from_value(json!({"metadata": {"name": "n1"}})).unwrap();
        let none: Vec<DeviceSelector> = vec![];
        let r = req(&none, None);
        let f = Features {
            partitionable_devices: true,
            ..Features::default()
        };
        let e = is_selectable(
            f,
            Some(&node),
            &cel,
            &mut DeviceMatchesRequest::new(),
            &r,
            &s,
            0,
        )
        .unwrap_err();
        assert!(
            e.contains("failed to perform node selection for device d/p/a"),
            "{e}"
        );
        assert!(e.contains("Unsupported value"), "{e}");
    }
}
