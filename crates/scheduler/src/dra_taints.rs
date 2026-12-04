//! `allTaintsTolerated` / `taintTolerated`
//! (`structured/internal/stable/allocator_stable.go:1107-1128`) over
//! `resourceclaim.ToleratesTaint`
//! (`staging/src/k8s.io/dynamic-resource-allocation/resourceclaim/devicetoleration.go:35`).
//!
//! Slice of #4928: the device-taint half of "can this device go to this
//! request". Gated upstream by `DRADeviceTaints`; the allocator calls it only
//! when that feature is on (`allocateDevice`, allocator_stable.go:1001-).
//!
//! `tolerates_taint` is also implemented for the device-taint-eviction
//! controller (`crates/controller-manager`); a scheduler crate cannot depend on
//! it, so both stay faithful copies of the same upstream function.

use kubernetes_rs_common::resources::dra::{
    Device, DeviceTaint, DeviceToleration, TolerationOperator,
};

/// `resourceclaim.ToleratesTaint`: empty effect matches every taint effect, an
/// empty key matches every key, `Exists` matches every value and an empty
/// operator means `Equal`.
pub fn tolerates_taint(toleration: &DeviceToleration, taint: &DeviceTaint) -> bool {
    // `toleration.Effect != "" && toleration.Effect != taint.Effect`.
    if toleration.effect.is_some() && toleration.effect != taint.effect {
        return false;
    }
    if !toleration.key.is_empty() && toleration.key != taint.key {
        return false;
    }
    match &toleration.operator {
        None | Some(TolerationOperator::Equal) => {
            toleration.value.as_deref().unwrap_or("") == taint.value.as_deref().unwrap_or("")
        }
        Some(TolerationOperator::Exists) => true,
        Some(TolerationOperator::Unknown(_)) => false,
    }
}

/// `taintTolerated` (allocator_stable.go:1116-1124): some toleration of the
/// request tolerates the taint.
pub fn taint_tolerated(taint: &DeviceTaint, tolerations: &[DeviceToleration]) -> bool {
    tolerations.iter().any(|t| tolerates_taint(t, taint))
}

/// `allTaintsTolerated` (allocator_stable.go:1107-1114): every taint of the
/// device is tolerated by the request.
pub fn all_taints_tolerated(device: &Device, tolerations: &[DeviceToleration]) -> bool {
    device
        .taints
        .iter()
        .all(|taint| taint_tolerated(taint, tolerations))
}

/// `taintPreventsAllocation` (allocator_incubating.go:1202-1213): only known
/// effects (NoExecute, NoSchedule) prevent allocation, others (including None)
/// are ignored.
pub fn taint_prevents_allocation(device: &Device, tolerations: &[DeviceToleration]) -> bool {
    use kubernetes_rs_common::resources::dra::DeviceTaintEffect;
    device.taints.iter().any(|taint| {
        matches!(
            taint.effect,
            Some(DeviceTaintEffect::NoExecute) | Some(DeviceTaintEffect::NoSchedule)
        ) && !taint_tolerated(taint, tolerations)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn tol(v: serde_json::Value) -> DeviceToleration {
        serde_json::from_value(v).unwrap()
    }

    fn device(taints: serde_json::Value) -> Device {
        serde_json::from_value(json!({"name": "d", "taints": taints})).unwrap()
    }

    #[test]
    fn untainted_device_is_always_allowed() {
        assert!(all_taints_tolerated(&device(json!([])), &[]));
    }

    #[test]
    fn every_taint_needs_a_toleration() {
        let d = device(json!([
            {"key": "a", "value": "1", "effect": "NoSchedule"},
            {"key": "b", "effect": "NoExecute"}
        ]));
        let only_a = [tol(json!({"key": "a", "operator": "Equal", "value": "1"}))];
        assert!(!all_taints_tolerated(&d, &only_a));
        let both = [
            tol(json!({"key": "a", "operator": "Equal", "value": "1"})),
            tol(json!({"key": "b", "operator": "Exists"})),
        ];
        assert!(all_taints_tolerated(&d, &both));
        // No tolerations at all: a tainted device is rejected.
        assert!(!all_taints_tolerated(&d, &[]));
    }

    #[test]
    fn matching_rules() {
        let taint: DeviceTaint =
            serde_json::from_value(json!({"key": "k", "value": "v", "effect": "NoSchedule"}))
                .unwrap();
        // Empty operator means Equal.
        assert!(tolerates_taint(
            &tol(json!({"key": "k", "value": "v"})),
            &taint
        ));
        assert!(!tolerates_taint(
            &tol(json!({"key": "k", "value": "x"})),
            &taint
        ));
        // Empty key + Exists matches everything.
        assert!(tolerates_taint(&tol(json!({"operator": "Exists"})), &taint));
        // Effect must match when set.
        assert!(!tolerates_taint(
            &tol(json!({"operator": "Exists", "effect": "NoExecute"})),
            &taint
        ));
        assert!(tolerates_taint(
            &tol(json!({"operator": "Exists", "effect": "NoSchedule"})),
            &taint
        ));
        // Different key never matches.
        assert!(!tolerates_taint(
            &tol(json!({"key": "z", "operator": "Exists"})),
            &taint
        ));
    }
}
