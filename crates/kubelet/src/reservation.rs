//! Node-allocatable reservation derived from the eviction manager's hard
//! thresholds (`hardEvictionReservation`, `pkg/kubelet/cm/helpers.go:42-64`).
//!
//! Upstream subtracts this from node capacity to compute the allocatable pool
//! advertised by the kubelet (`pkg/kubelet/nodestatus/setters.go:304-316`).
//! The reservation is read once per status sync from
//! [`EvictionManager::thresholds`] and applied per capacity key:
//!
//! - `memory.available` (hard) reserves `memory`;
//! - `nodefs.available` (hard) reserves `ephemeral-storage`.
//!
//! Every other signal is ignored — upstream's reservation only covers the two
//! resources above (inodes/imagefs/pid are not reserved).
//!
//! Simplifications against upstream `GetNodeAllocatableReservation`
//! (pkg/kubelet/cm/node_container_manager_linux.go:278-297):
//!
//! - [`node_allocatable_reservation`] adds `--system-reserved` and
//!   `--kube-reserved` to the eviction reservation, as upstream does.
//! - The operator filter (`OpLessThan`) is implicit: this kubelet only
//!   carries hard thresholds, which upstream expresses as LessThan-style
//!   thresholds with an empty grace period.

use crate::eviction::{EvictionSignal, EvictionThreshold, EvictionValue};
use kubernetes_rs_common::quantity::{Format, Quantity};
use std::collections::HashMap;

/// Resource name of total memory (upstream `v1.ResourceMemory`).
pub const MEMORY_RESOURCE: &str = "memory";
/// Resource name of ephemeral-storage (upstream `v1.ResourceEphemeralStorage`).
pub const EPHEMERAL_STORAGE_RESOURCE: &str = "ephemeral-storage";

/// Port of `evictionapi.GetThresholdQuantity`
/// (`pkg/kubelet/eviction/api/types.go:111-117`). An explicit quantity is used
/// verbatim; a percentage is `capacity * percentage`, with `percentage` a
/// FRACTION (0.10 == 10%). The Rust [`EvictionValue::Percentage`] stores the
/// whole percent number (10.0 == 10%), so the value is divided by 100 to
/// match upstream.
fn threshold_quantity(value: &EvictionValue, capacity: &Quantity) -> Quantity {
    match value {
        // Saturate: a u64 above i64::MAX must not wrap negative (a negative
        // reservation would GROW allocatable). Go's `Quantity.Value()` is an
        // int64 and saturates the same way.
        EvictionValue::Absolute(bytes) => {
            Quantity::from_value(i64::try_from(*bytes).unwrap_or(i64::MAX), Format::BinarySI)
        }
        EvictionValue::Percentage(pct) => {
            // Upstream stores the percentage as `float32`
            // (eviction/api/types.go ThresholdValue) — round-trip through
            // f32 to replicate its exact fraction (0.05 is 0.05000000074...
            // there, not 0.05).
            // Upstream `parsePercentage` (eviction/helpers.go:427-433) rounds
            // the percentage to float32 FIRST, then divides by 100 in float32:
            // `float32(value) / 100`.
            let fraction = (*pct as f32 / 100.0_f32) as f64;
            let bytes = (capacity.value() as f64 * fraction) as i64;
            Quantity::from_value(bytes, Format::BinarySI)
        }
    }
}

/// Hard-eviction reservation for `memory` and `ephemeral-storage`, port of
/// `hardEvictionReservation` (`pkg/kubelet/cm/helpers.go:42-64`).
///
/// `thresholds` is the eviction manager's [`EvictionThreshold`] list; only
/// `hard` values are considered. `capacity` maps resource name → capacity
/// string (same map as `status.capacity`). Only non-zero reservations are
/// returned — mirroring the `!value.IsZero()` filter in
/// `GetNodeAllocatableReservation` before the reservation reaches the node.
pub fn hard_eviction_reservation(
    thresholds: &[EvictionThreshold],
    capacity: &HashMap<String, String>,
) -> HashMap<String, Quantity> {
    let mut out = HashMap::new();
    for threshold in thresholds {
        let Some(threshold_value) = threshold.hard.as_ref() else {
            continue;
        };
        let resource = match threshold.signal {
            EvictionSignal::MemoryAvailable => MEMORY_RESOURCE,
            EvictionSignal::NodeFsAvailable => EPHEMERAL_STORAGE_RESOURCE,
            _ => continue,
        };
        let capacity_value = capacity
            .get(resource)
            .and_then(|s| Quantity::parse(s).ok())
            .unwrap_or_else(|| Quantity::from_value(0, Format::BinarySI));
        let value = threshold_quantity(threshold_value, &capacity_value);
        // Assign even a zero value: upstream's `ret[resource] = *value` lets a
        // later zero threshold overwrite an earlier non-zero one.
        out.insert(resource.to_string(), value);
    }
    // The zero filter lives in `GetNodeAllocatableReservation`
    // (node_container_manager_linux.go:292), AFTER the assignment loop.
    out.retain(|_, value| !value.is_zero());
    out
}

/// Port of `containerManagerImpl.GetNodeAllocatableReservation`
/// (`pkg/kubelet/cm/node_container_manager_linux.go:278-297`): for every
/// resource in `capacity`, `systemReserved + kubeReserved + eviction
/// reservation`, keeping only non-zero totals. A reserved key absent from
/// capacity is ignored (upstream ranges over `cm.capacity`).
pub fn node_allocatable_reservation(
    thresholds: &[EvictionThreshold],
    capacity: &HashMap<String, String>,
    system_reserved: Option<&HashMap<String, String>>,
    kube_reserved: Option<&HashMap<String, String>>,
) -> HashMap<String, Quantity> {
    let eviction = hard_eviction_reservation(thresholds, capacity);
    let parse = |m: Option<&HashMap<String, String>>, k: &str| {
        m.and_then(|m| m.get(k))
            .and_then(|s| Quantity::parse(s).ok())
    };
    let mut result = HashMap::new();
    for k in capacity.keys() {
        let mut value = Quantity::from_value(0, Format::DecimalSI);
        for add in [
            parse(system_reserved, k),
            parse(kube_reserved, k),
            eviction.get(k).cloned(),
        ]
        .into_iter()
        .flatten()
        {
            value = value.add(&add).unwrap_or(value);
        }
        if !value.is_zero() {
            result.insert(k.clone(), value);
        }
    }
    result
}

/// Port of `parseResourceList` (`cmd/kubelet/app/server.go:1326-1348`), which
/// the kubelet runs over `systemReserved` / `kubeReserved` at startup: only
/// cpu, memory, ephemeral-storage and pid may be reserved, and each value must
/// be a non-negative quantity. An error aborts startup upstream; it never
/// shrinks the reservation silently.
pub fn parse_resource_list(
    m: Option<&HashMap<String, String>>,
) -> Result<HashMap<String, Quantity>, String> {
    let mut rl = HashMap::new();
    let Some(m) = m else {
        return Ok(rl);
    };
    // Go iterates the map in random order; sort so the reported error is stable.
    let mut keys: Vec<&String> = m.keys().collect();
    keys.sort();
    for k in keys {
        let v = &m[k];
        match k.as_str() {
            "cpu" | "memory" | "ephemeral-storage" | "pid" => {
                let q = Quantity::parse(v).map_err(|e| {
                    format!("failed to parse quantity {v:?} for {k:?} resource: {e}")
                })?;
                if q.is_negative() {
                    return Err(format!(
                        "resource quantity for {k:?} cannot be negative: {v}"
                    ));
                }
                rl.insert(k.clone(), q);
            }
            _ => return Err(format!("cannot reserve {k:?} resource")),
        }
    }
    Ok(rl)
}
