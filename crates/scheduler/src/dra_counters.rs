//! DRA partitionable-device counter accounting: `checkAvailableCounters`,
//! `deallocateCountersForDevice` and the `counterSets` type
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/incubating/allocator_incubating.go:1225-1394`).
//! Counters are per resource pool; the stable tier's per-slice variant is
//! unreachable, as that tier is only selected with PartitionableDevices off.
//!
//! Slice of #4928. The allocator calls `check_available_counters` only when
//! `PartitionableDevices` is on and the device consumes counters
//! (`allocateDevice`, :1015-1034).
//!
//! Upstream's `availableCounters` cache sits on the shared `Allocator` behind
//! an `RWMutex` and is filled lazily by whichever goroutine needs it first;
//! `AvailableCounters` is that cache. `ConsumedCounters` is the per-`Allocate`
//! `alloc.consumedCounters`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::RwLock;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::dra::{Counter, Device};

use crate::dra_constraints::DeviceId;
use crate::dra_pools::Pool;

/// `counterSets` (:500): counter set name -> counter name -> counter.
pub type CounterSets = HashMap<String, BTreeMap<String, Counter>>;

/// `Allocator.availableCounters` and its mutex: per resource pool name, the
/// counters left after the already allocated devices.
#[derive(Debug, Default)]
pub struct AvailableCounters {
    by_pool: RwLock<HashMap<String, CounterSets>>,
}

/// `allocator.consumedCounters`: the counters consumed by all devices that
/// are in the process of being allocated, keyed by resource pool name (without
/// the driver, as upstream).
pub type ConsumedCounters = HashMap<String, CounterSets>;

fn parse(value: &str) -> Result<Quantity, String> {
    Quantity::parse(value).map_err(|e| format!("invalid counter value {value:?}: {e}"))
}

fn zero() -> Quantity {
    Quantity::from_value(0, kubernetes_rs_common::quantity::Format::DecimalSI)
}

fn counter(q: &Quantity) -> Counter {
    Counter {
        value: q.canonical_string(),
    }
}

impl AvailableCounters {
    /// The `!found` branch of `checkAvailableCounters` (:1259-1302): the
    /// pool's counter sets minus what the already allocated devices of all its
    /// slices consume. May go negative, which is treated as nothing left.
    fn compute(
        pool: &Pool<'_>,
        allocated_devices: &HashSet<DeviceId>,
    ) -> Result<CounterSets, String> {
        let mut available: CounterSets = pool
            .counter_sets
            .values()
            .map(|set| (set.name.clone(), set.counters.clone().unwrap_or_default()))
            .collect();
        let devices = pool
            .slices
            .iter()
            .chain(&pool.slices_not_targeting_node)
            .flat_map(|slice| slice.spec.devices.iter().map(move |d| (slice, d)));
        for (slice, device) in devices {
            let id = DeviceId::new(&slice.spec.driver, &slice.spec.pool.name, &device.name);
            // Devices that aren't allocated don't consume any counters.
            if !allocated_devices.contains(&id) {
                continue;
            }
            for consumption in &device.consumes_counters {
                let Some(set) = available.get_mut(&consumption.counter_set) else {
                    continue;
                };
                for (name, c) in consumption.counters.iter().flatten() {
                    // API validation makes sure the referenced counters exist.
                    let Some(existing) = set.get_mut(name) else {
                        continue;
                    };
                    let left = parse(&existing.value)?
                        .sub(&parse(&c.value)?)
                        .ok_or_else(|| "counter arithmetic overflow".to_string())?;
                    *existing = counter(&left);
                }
            }
        }
        Ok(available)
    }

    fn for_pool(
        &self,
        pool: &Pool<'_>,
        allocated_devices: &HashSet<DeviceId>,
    ) -> Result<CounterSets, String> {
        let name = pool.id.pool.as_str();
        if let Some(found) = self
            .by_pool
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
        {
            return Ok(found.clone());
        }
        // Computed without the lock: concurrent callers compute the same
        // result from the same input.
        let computed = Self::compute(pool, allocated_devices)?;
        self.by_pool
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string(), computed.clone());
        Ok(computed)
    }
}

/// `checkAvailableCounters` (:1244-1367): whether there are enough counters
/// left to allocate `device`. On success the device's consumption stays
/// recorded in `consumed`; on failure it is rolled back.
pub fn check_available_counters(
    available: &AvailableCounters,
    consumed: &mut ConsumedCounters,
    allocated_devices: &HashSet<DeviceId>,
    device: &Device,
    pool: &Pool<'_>,
) -> Result<bool, String> {
    let available_for_pool = available.for_pool(pool, allocated_devices)?;

    // Update `consumed` with the counters consumed by the current device.
    let consumed_for_pool = consumed.entry(pool.id.pool.clone()).or_default();
    for consumption in &device.consumes_counters {
        let set = consumed_for_pool
            .entry(consumption.counter_set.clone())
            .or_default();
        for (name, c) in consumption.counters.iter().flatten() {
            match set.get_mut(name) {
                None => {
                    set.insert(name.clone(), c.clone());
                }
                Some(existing) => {
                    let sum = parse(&existing.value)?
                        .add(&parse(&c.value)?)
                        .ok_or_else(|| "counter arithmetic overflow".to_string())?;
                    *existing = counter(&sum);
                }
            }
        }
    }

    // Check that we didn't exceed the availability of any counters by
    // allocating the current device; if we did, undo it.
    for (set_name, counters) in &available_for_pool {
        let consumed_set = consumed_for_pool.get(set_name);
        for (name, available_counter) in counters {
            let consumed_value = match consumed_set.and_then(|s| s.get(name)) {
                Some(c) => parse(&c.value)?,
                None => zero(),
            };
            if parse(&available_counter.value)?.cmp_value(&consumed_value)
                == std::cmp::Ordering::Less
            {
                deallocate_counters_for_device(consumed, device, &pool.id.pool)?;
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// `deallocateCountersForDevice` (:1372-1394): subtracts the consumed
/// counters of `device` from `consumed`.
pub fn deallocate_counters_for_device(
    consumed: &mut ConsumedCounters,
    device: &Device,
    pool_name: &str,
) -> Result<(), String> {
    let Some(for_pool) = consumed.get_mut(pool_name) else {
        return Ok(());
    };
    for consumption in &device.consumes_counters {
        let Some(set) = for_pool.get_mut(&consumption.counter_set) else {
            continue;
        };
        for (name, c) in consumption.counters.iter().flatten() {
            let current = match set.get(name) {
                Some(existing) => parse(&existing.value)?,
                None => zero(),
            };
            let left = current
                .sub(&parse(&c.value)?)
                .ok_or_else(|| "counter arithmetic overflow".to_string())?;
            set.insert(name.clone(), counter(&left));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dra_pools::{gather_pools, Features};
    use kubernetes_rs_common::resources::dra::ResourceSlice;
    use serde_json::json;

    fn slices() -> Vec<ResourceSlice> {
        let counters = serde_json::from_value(json!({
            "metadata": {"name": "counters"},
            "spec": {
                "driver": "d", "allNodes": true,
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 2},
                "sharedCounters": [{"name": "cs", "counters": {"mem": {"value": "4Gi"}}}]
            }
        }))
        .unwrap();
        vec![counters, slice()]
    }

    fn pool(slices: &[ResourceSlice]) -> Pool<'_> {
        let features = Features {
            partitionable_devices: true,
            ..Default::default()
        };
        gather_pools(slices, None, features).unwrap().remove(0)
    }

    fn slice() -> ResourceSlice {
        serde_json::from_value(json!({
            "metadata": {"name": "s"},
            "spec": {
                "driver": "d", "allNodes": true,
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 2},
                "devices": [
                    {"name": "a", "consumesCounters": [{"counterSet": "cs", "counters": {"mem": {"value": "3Gi"}}}]},
                    {"name": "b", "consumesCounters": [{"counterSet": "cs", "counters": {"mem": {"value": "2Gi"}}}]},
                    {"name": "c", "consumesCounters": [{"counterSet": "cs", "counters": {"mem": {"value": "1Gi"}}}]}
                ]
            }
        }))
        .unwrap()
    }

    #[test]
    fn consumption_accumulates_and_rolls_back_when_exceeded() {
        let (slices, s) = (slices(), slice());
        let pool = pool(&slices);
        let avail = AvailableCounters::default();
        let mut consumed = ConsumedCounters::new();
        let none = HashSet::new();
        // 3Gi of 4Gi fits.
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[0], &pool)
                .unwrap()
        );
        // +2Gi exceeds: rejected and rolled back.
        assert!(
            !check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[1], &pool)
                .unwrap()
        );
        // +1Gi fits exactly (the rollback restored 3Gi).
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[2], &pool)
                .unwrap()
        );
        // Deallocating device a frees 3Gi again.
        deallocate_counters_for_device(&mut consumed, &s.spec.devices[0], "p").unwrap();
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[1], &pool)
                .unwrap()
        );
    }

    #[test]
    fn already_allocated_devices_reduce_availability() {
        let (slices, s) = (slices(), slice());
        let pool = pool(&slices);
        let avail = AvailableCounters::default();
        let mut consumed = ConsumedCounters::new();
        let allocated: HashSet<DeviceId> = [DeviceId::new("d", "p", "a")].into();
        // a (3Gi) is taken, 1Gi left: b (2Gi) does not fit, c (1Gi) does.
        assert!(!check_available_counters(
            &avail,
            &mut consumed,
            &allocated,
            &s.spec.devices[1],
            &pool
        )
        .unwrap());
        assert!(check_available_counters(
            &avail,
            &mut consumed,
            &allocated,
            &s.spec.devices[2],
            &pool
        )
        .unwrap());
    }
}
