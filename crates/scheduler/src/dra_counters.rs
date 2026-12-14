//! DRA partitionable-device counter accounting: `checkAvailableCounters`,
//! `deallocateCountersForDevice` and the `counterSets` type
//! (`staging/src/k8s.io/dynamic-resource-allocation/structured/internal/stable/allocator_stable.go:500, 1125-1265`).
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
use kubernetes_rs_common::resources::dra::{Counter, Device, ResourceSlice};

use crate::dra_constraints::DeviceId;

/// `counterSets` (:500): counter set name -> counter name -> counter.
pub type CounterSets = HashMap<String, BTreeMap<String, Counter>>;

/// `Allocator.availableCounters` and its mutex: per ResourceSlice name, the
/// counters left after the already allocated devices.
#[derive(Debug, Default)]
pub struct AvailableCounters {
    by_slice: RwLock<HashMap<String, CounterSets>>,
}

/// `allocator.consumedCounters`: the counters consumed by all devices that
/// are in the process of being allocated, keyed by ResourceSlice name.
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
    /// The `!found` branch of `checkAvailableCounters` (:1144-1192): the
    /// slice's shared counters minus what the already allocated devices of
    /// the slice consume. May go negative, which is treated as nothing left.
    fn compute(
        slice: &ResourceSlice,
        allocated_devices: &HashSet<DeviceId>,
    ) -> Result<CounterSets, String> {
        let mut available: CounterSets = HashMap::with_capacity(slice.spec.shared_counters.len());
        for set in &slice.spec.shared_counters {
            available.insert(set.name.clone(), set.counters.clone().unwrap_or_default());
        }
        for device in &slice.spec.devices {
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

    fn for_slice(
        &self,
        slice: &ResourceSlice,
        allocated_devices: &HashSet<DeviceId>,
    ) -> Result<CounterSets, String> {
        let name = slice.metadata.name.as_str();
        if let Some(found) = self
            .by_slice
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
        {
            return Ok(found.clone());
        }
        // Computed without the lock: concurrent callers compute the same
        // result from the same input.
        let computed = Self::compute(slice, allocated_devices)?;
        self.by_slice
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.to_string(), computed.clone());
        Ok(computed)
    }
}

/// `checkAvailableCounters` (:1130-1235): whether there are enough counters
/// left to allocate `device`. On success the device's consumption stays
/// recorded in `consumed`; on failure it is rolled back.
pub fn check_available_counters(
    available: &AvailableCounters,
    consumed: &mut ConsumedCounters,
    allocated_devices: &HashSet<DeviceId>,
    device: &Device,
    slice: &ResourceSlice,
) -> Result<bool, String> {
    let available_for_slice = available.for_slice(slice, allocated_devices)?;

    // Update `consumed` with the counters consumed by the current device.
    let consumed_for_slice = consumed.entry(slice.metadata.name.clone()).or_default();
    for consumption in &device.consumes_counters {
        let set = consumed_for_slice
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
    for (set_name, counters) in &available_for_slice {
        let consumed_set = consumed_for_slice.get(set_name);
        for (name, available_counter) in counters {
            let consumed_value = match consumed_set.and_then(|s| s.get(name)) {
                Some(c) => parse(&c.value)?,
                None => zero(),
            };
            if parse(&available_counter.value)?.cmp_value(&consumed_value)
                == std::cmp::Ordering::Less
            {
                deallocate_counters_for_device(consumed, device, slice)?;
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// `deallocateCountersForDevice` (:1251-1265): subtracts the consumed
/// counters of `device` from `consumed`.
pub fn deallocate_counters_for_device(
    consumed: &mut ConsumedCounters,
    device: &Device,
    slice: &ResourceSlice,
) -> Result<(), String> {
    let Some(for_slice) = consumed.get_mut(&slice.metadata.name) else {
        return Ok(());
    };
    for consumption in &device.consumes_counters {
        let Some(set) = for_slice.get_mut(&consumption.counter_set) else {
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
    use serde_json::json;

    fn slice() -> ResourceSlice {
        serde_json::from_value(json!({
            "metadata": {"name": "s"},
            "spec": {
                "driver": "d",
                "pool": {"name": "p", "generation": 1, "resourceSliceCount": 1},
                "sharedCounters": [{"name": "cs", "counters": {"mem": {"value": "4Gi"}}}],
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
        let s = slice();
        let avail = AvailableCounters::default();
        let mut consumed = ConsumedCounters::new();
        let none = HashSet::new();
        // 3Gi of 4Gi fits.
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[0], &s).unwrap()
        );
        // +2Gi exceeds: rejected and rolled back.
        assert!(
            !check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[1], &s)
                .unwrap()
        );
        // +1Gi fits exactly (the rollback restored 3Gi).
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[2], &s).unwrap()
        );
        // Deallocating device a frees 3Gi again.
        deallocate_counters_for_device(&mut consumed, &s.spec.devices[0], &s).unwrap();
        assert!(
            check_available_counters(&avail, &mut consumed, &none, &s.spec.devices[1], &s).unwrap()
        );
    }

    #[test]
    fn already_allocated_devices_reduce_availability() {
        let s = slice();
        let avail = AvailableCounters::default();
        let mut consumed = ConsumedCounters::new();
        let allocated: HashSet<DeviceId> = [DeviceId::new("d", "p", "a")].into();
        // a (3Gi) is taken, 1Gi left: b (2Gi) does not fit, c (1Gi) does.
        assert!(!check_available_counters(
            &avail,
            &mut consumed,
            &allocated,
            &s.spec.devices[1],
            &s
        )
        .unwrap());
        assert!(check_available_counters(
            &avail,
            &mut consumed,
            &allocated,
            &s.spec.devices[2],
            &s
        )
        .unwrap());
    }
}
