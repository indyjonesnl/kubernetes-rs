//! Port of `GatherPools` and its helpers from
//! `staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/pools_stable.go`
//! (`NodeMatches`, `GatherPools`, `addSlice`, `poolIsInvalid`,
//! `checkSlicesInPool`) plus the `Features` set from
//! `structured/internal/types.go`.
//!
//! Slice 2a of #4928 (structured allocator): which pools of ResourceSlices are
//! visible from a node, and whether each is incomplete or invalid. Nothing
//! consumes it yet; the allocator itself follows in later slices.
//!
//! Deviations (Rust): the pools are returned sorted by `driver/pool` (Go
//! iterates a map in random order), and slices are borrowed rather than
//! converted with `Convert_v1_ResourceSlice_To_api_ResourceSlice` (that
//! conversion only interns strings). `NewNodeSelector`'s parse error cannot
//! occur here: the API server validates ResourceSlice node selectors on
//! write, and [`kubernetes_rs_common::affinity::matches_node_selector`] is the
//! matcher the sibling plugins use.

use kubernetes_rs_common::affinity::{matches_node_selector, node_selector_error};
use kubernetes_rs_common::resources::{Node, NodeSelector, ResourceSlice};
use std::collections::BTreeMap;

/// `internal.Features` (types.go): optional functionality during ResourceClaim
/// allocation. Sorted alphabetically like upstream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    pub admin_access: bool,
    pub consumable_capacity: bool,
    pub device_binding_and_status: bool,
    pub device_taints: bool,
    pub partitionable_devices: bool,
    pub prioritized_list: bool,
}

impl Features {
    /// `Features.Set()` (types.go:78-102) as a bit set over the fields, so
    /// that "is a superset" is a mask test.
    fn bits(self) -> u8 {
        (self.admin_access as u8)
            | (self.consumable_capacity as u8) << 1
            | (self.device_binding_and_status as u8) << 2
            | (self.device_taints as u8) << 3
            | (self.partitionable_devices as u8) << 4
            | (self.prioritized_list as u8) << 5
    }

    /// `allocator.supportedFeatures.Set().IsSuperset(features.Set())`.
    pub fn is_subset_of(self, supported: Features) -> bool {
        self.bits() & !supported.bits() == 0
    }
}

/// The allocator implementations (`availableAllocators`,
/// structured/allocator.go:189-): stable, incubating and experimental. "Each
/// implementation is completely separate in its own package", so the tiers
/// differ in behaviour, not only in the features they accept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    Stable,
    Incubating,
    Experimental,
}

impl Tier {
    /// `SupportedFeatures` of each implementation (allocator_stable.go:55,
    /// allocator_incubating.go:52-57, allocator_experimental.go:78-85).
    pub fn supported_features(self) -> Features {
        match self {
            Tier::Stable => Features::default(),
            Tier::Incubating => Features {
                admin_access: true,
                prioritized_list: true,
                partitionable_devices: true,
                device_taints: true,
                ..Features::default()
            },
            Tier::Experimental => Features {
                admin_access: true,
                prioritized_list: true,
                partitionable_devices: true,
                device_taints: true,
                device_binding_and_status: true,
                consumable_capacity: true,
            },
        }
    }

    /// `NewAllocator` (allocator.go:157-170): the most stable tier that
    /// supports every enabled feature. Experimental supports all of them.
    pub fn select(features: Features) -> Tier {
        [Tier::Stable, Tier::Incubating, Tier::Experimental]
            .into_iter()
            .find(|t| features.is_subset_of(t.supported_features()))
            .unwrap_or(Tier::Experimental)
    }
}

/// `PoolID`: `Driver` and `Pool` name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PoolId {
    pub driver: String,
    pub pool: String,
}

impl std::fmt::Display for PoolId {
    /// `PoolID.String` (pools_stable.go:225-227).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.driver, self.pool)
    }
}

/// `Pool`.
#[derive(Debug)]
pub struct Pool<'a> {
    pub id: PoolId,
    pub is_incomplete: bool,
    pub is_invalid: bool,
    pub invalid_reason: String,
    pub slices: Vec<&'a ResourceSlice>,
}

/// `NodeMatches` (pools_stable.go:30-44): an invalid node selector is an
/// error (`nodeaffinity.NewNodeSelector`), not a non-match.
pub fn node_matches(
    node: Option<&Node>,
    node_name_to_match: &str,
    all_nodes_match: bool,
    node_selector: Option<&NodeSelector>,
) -> Result<bool, String> {
    if !node_name_to_match.is_empty() {
        return Ok(node.is_some_and(|n| n.metadata.name == node_name_to_match));
    }
    if all_nodes_match {
        return Ok(true);
    }
    let Some(selector) = node_selector else {
        return Ok(false);
    };
    if let Some(e) = node_selector_error(selector) {
        return Err(format!("failed to parse node selector: {e}"));
    }
    // `selector.Match(node)` with a nil node matches nothing meaningful.
    Ok(node.is_some_and(|node| matches_node_selector(node, selector)))
}

/// `GatherPools` (pools_stable.go:55-136): all resource pools which provide
/// devices that are accessible from `node`. Out-dated slices are silently
/// ignored; pools may be incomplete or invalid, which is recorded.
pub fn gather_pools<'a>(
    slices: &'a [ResourceSlice],
    node: Option<&Node>,
    features: Features,
) -> Result<Vec<Pool<'a>>, String> {
    let mut pools: BTreeMap<PoolId, Vec<&'a ResourceSlice>> = BTreeMap::new();

    for slice in slices {
        let spec = &slice.spec;
        if !features.partitionable_devices && spec.per_device_node_selection.is_some() {
            continue;
        }
        let node_name = spec.node_name.as_deref().unwrap_or("");
        let all_nodes = spec.all_nodes.unwrap_or(false);
        if !node_name.is_empty() || all_nodes || spec.node_selector.is_some() {
            let matched = node_matches(node, node_name, all_nodes, spec.node_selector.as_ref())
                .map_err(|e| {
                    format!(
                        "failed to perform node selection for slice {}: {e}",
                        slice.metadata.name
                    )
                })?;
            if matched {
                add_slice(&mut pools, slice);
            }
        } else if spec.per_device_node_selection.unwrap_or(false) {
            for device in &spec.devices {
                let matched = node_matches(
                    node,
                    device.node_name.as_deref().unwrap_or(""),
                    device.all_nodes.unwrap_or(false),
                    device.node_selector.as_ref(),
                )
                .map_err(|e| {
                    format!(
                        "failed to perform node selection for device {} in slice {}: {e}",
                        device.name, slice.metadata.name
                    )
                })?;
                if matched {
                    add_slice(&mut pools, slice);
                    break;
                }
            }
        }
        // Otherwise: "Nothing known was set. This must be some future,
        // unknown extension, so we don't know how to handle it."
    }

    // Find incomplete pools and flatten into a single slice.
    let mut result = Vec::with_capacity(pools.len());
    for (id, pool_slices) in pools {
        let first = pool_slices[0];
        let mut is_complete = pool_slices.len() as i64 == first.spec.pool.resource_slice_count;
        if !is_complete {
            let (is_obsolete, num_slices) =
                check_slices_in_pool(slices, &id, first.spec.pool.generation);
            if is_obsolete {
                // "the DRA driver is in the process of replacing the current
                // generation": ignore the pool.
                continue;
            }
            is_complete = num_slices == first.spec.pool.resource_slice_count;
        }
        let (is_invalid, invalid_reason) = pool_is_invalid(&pool_slices);
        result.push(Pool {
            id,
            is_incomplete: !is_complete,
            is_invalid,
            invalid_reason,
            slices: pool_slices,
        });
    }
    Ok(result)
}

/// `addSlice` (pools_stable.go:138-169).
fn add_slice<'a>(pools: &mut BTreeMap<PoolId, Vec<&'a ResourceSlice>>, s: &'a ResourceSlice) {
    let id = PoolId {
        driver: s.spec.driver.clone(),
        pool: s.spec.pool.name.clone(),
    };
    let Some(pool) = pools.get_mut(&id) else {
        pools.insert(id, vec![s]);
        return;
    };
    let generation = pool[0].spec.pool.generation;
    if s.spec.pool.generation < generation {
        // Out-dated.
        return;
    }
    if s.spec.pool.generation > generation {
        // Newer, replaces all old slices.
        pool.clear();
    }
    pool.push(s);
}

/// `poolIsInvalid` (pools_stable.go:171-183).
fn pool_is_invalid(slices: &[&ResourceSlice]) -> (bool, String) {
    let mut devices = std::collections::HashSet::new();
    for slice in slices {
        for device in &slice.spec.devices {
            if !devices.insert(device.name.as_str()) {
                return (true, format!("duplicate device name {}", device.name));
            }
        }
    }
    (false, String::new())
}

/// `checkSlicesInPool` (pools_stable.go:185-215): an expensive check of all
/// slices in the pool. Returns whether the current generation is obsolete
/// (a newer one exists) and the number of slices with `generation`.
fn check_slices_in_pool(slices: &[ResourceSlice], id: &PoolId, generation: i64) -> (bool, i64) {
    let mut num_slices = 0;
    for slice in slices {
        if slice.spec.driver != id.driver || slice.spec.pool.name != id.pool {
            continue;
        }
        match slice.spec.pool.generation.cmp(&generation) {
            std::cmp::Ordering::Equal => num_slices += 1,
            // "The caller must have missed some other slice in the pool."
            std::cmp::Ordering::Greater => return (true, 0),
            std::cmp::Ordering::Less => {}
        }
    }
    (false, num_slices)
}

#[cfg(test)]
mod tests {
    use super::{Features, Tier};

    #[test]
    fn tier_selection_follows_the_feature_set() {
        assert_eq!(Tier::select(Features::default()), Tier::Stable);
        // The 1.35 defaults: DRAAdminAccess and DRAPrioritizedList.
        let defaults = Features {
            admin_access: true,
            prioritized_list: true,
            ..Features::default()
        };
        assert_eq!(Tier::select(defaults), Tier::Incubating);
        let taints = Features {
            device_taints: true,
            partitionable_devices: true,
            ..defaults
        };
        assert_eq!(Tier::select(taints), Tier::Incubating);
        // Binding conditions and consumable capacity only exist in experimental.
        let binding = Features {
            device_binding_and_status: true,
            ..defaults
        };
        assert_eq!(Tier::select(binding), Tier::Experimental);
        let capacity = Features {
            consumable_capacity: true,
            ..Features::default()
        };
        assert_eq!(Tier::select(capacity), Tier::Experimental);
    }
    use super::*;
    use serde_json::json;

    fn slice(v: serde_json::Value) -> ResourceSlice {
        serde_json::from_value(v).unwrap()
    }

    fn node(name: &str, labels: serde_json::Value) -> Node {
        serde_json::from_value(json!({"metadata": {"name": name, "labels": labels}})).unwrap()
    }

    fn s(name: &str, pool: &str, generation: i64, count: i64, devs: &[&str]) -> serde_json::Value {
        json!({"metadata": {"name": name}, "spec": {
            "driver": "d", "nodeName": "n1",
            "pool": {"name": pool, "generation": generation, "resourceSliceCount": count},
            "devices": devs.iter().map(|d| json!({"name": d})).collect::<Vec<_>>()
        }})
    }

    #[test]
    fn node_name_all_nodes_and_selector_match() {
        let n = node("n1", json!({"zone": "a"}));
        assert!(node_matches(Some(&n), "n1", false, None).unwrap());
        assert!(!node_matches(Some(&n), "n2", false, None).unwrap());
        assert!(!node_matches(None, "n1", false, None).unwrap());
        assert!(node_matches(None, "", true, None).unwrap());
        let sel: NodeSelector = serde_json::from_value(json!({"nodeSelectorTerms": [
            {"matchExpressions": [{"key": "zone", "operator": "In", "values": ["a"]}]}]}))
        .unwrap();
        assert!(node_matches(Some(&n), "", false, Some(&sel)).unwrap());
        assert!(!node_matches(Some(&node("n3", json!({}))), "", false, Some(&sel)).unwrap());
        assert!(!node_matches(Some(&n), "", false, None).unwrap());
    }

    #[test]
    fn complete_pool_with_node_filter() {
        let slices = vec![
            slice(s("a", "p", 1, 2, &["x"])),
            slice(s("b", "p", 1, 2, &["y"])),
            // Another node's slice: not visible.
            slice(
                json!({"metadata": {"name": "c"}, "spec": {"driver": "d", "nodeName": "n2",
                "pool": {"name": "q", "generation": 1, "resourceSliceCount": 1}}}),
            ),
        ];
        let pools =
            gather_pools(&slices, Some(&node("n1", json!({}))), Features::default()).unwrap();
        assert_eq!(pools.len(), 1);
        assert_eq!(pools[0].id.to_string(), "d/p");
        assert!(!pools[0].is_incomplete && !pools[0].is_invalid);
        assert_eq!(pools[0].slices.len(), 2);
    }

    #[test]
    fn newer_generation_replaces_older_and_missing_slice_is_incomplete() {
        let slices = vec![
            slice(s("old", "p", 1, 1, &["x"])),
            slice(s("new1", "p", 2, 2, &["y"])),
        ];
        let pools =
            gather_pools(&slices, Some(&node("n1", json!({}))), Features::default()).unwrap();
        assert_eq!(pools.len(), 1);
        assert_eq!(pools[0].slices.len(), 1);
        assert_eq!(pools[0].slices[0].metadata.name, "new1");
        // Only 1 of 2 slices of generation 2 is available.
        assert!(pools[0].is_incomplete);
    }

    #[test]
    fn pool_is_obsolete_when_a_newer_slice_exists_elsewhere() {
        // Generation 2 has a slice that is not relevant for n1 (another node),
        // so the n1 view only holds the old generation, which is incomplete.
        let slices = vec![
            slice(s("old", "p", 1, 2, &["x"])),
            slice(
                json!({"metadata": {"name": "new"}, "spec": {"driver": "d", "nodeName": "n2",
                "pool": {"name": "p", "generation": 2, "resourceSliceCount": 1}}}),
            ),
        ];
        let pools =
            gather_pools(&slices, Some(&node("n1", json!({}))), Features::default()).unwrap();
        assert!(pools.is_empty());
    }

    #[test]
    fn incomplete_pool_counts_slices_hidden_by_node_selection() {
        // Two slices in the pool, one for n1 and one for n2: for n1 the pool
        // is still complete (`checkSlicesInPool` counts both).
        let slices = vec![
            slice(s("a", "p", 1, 2, &["x"])),
            slice(
                json!({"metadata": {"name": "b"}, "spec": {"driver": "d", "nodeName": "n2",
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 2}}}),
            ),
        ];
        let pools =
            gather_pools(&slices, Some(&node("n1", json!({}))), Features::default()).unwrap();
        assert_eq!(pools.len(), 1);
        assert!(!pools[0].is_incomplete);
    }

    #[test]
    fn duplicate_device_names_invalidate_the_pool() {
        let slices = vec![
            slice(s("a", "p", 1, 2, &["x"])),
            slice(s("b", "p", 1, 2, &["x"])),
        ];
        let pools =
            gather_pools(&slices, Some(&node("n1", json!({}))), Features::default()).unwrap();
        assert!(pools[0].is_invalid);
        assert_eq!(pools[0].invalid_reason, "duplicate device name x");
    }

    #[test]
    fn per_device_node_selection_needs_the_feature() {
        let slices = vec![slice(json!({"metadata": {"name": "a"}, "spec": {
            "driver": "d", "perDeviceNodeSelection": true,
            "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
            "devices": [{"name": "x", "nodeName": "n2"}, {"name": "y", "allNodes": true}]}}))];
        let n = node("n1", json!({}));
        assert!(gather_pools(&slices, Some(&n), Features::default())
            .unwrap()
            .is_empty());
        let on = Features {
            partitionable_devices: true,
            ..Default::default()
        };
        // The second device is available everywhere, so the slice is relevant.
        assert_eq!(gather_pools(&slices, Some(&n), on).unwrap().len(), 1);
    }
}
