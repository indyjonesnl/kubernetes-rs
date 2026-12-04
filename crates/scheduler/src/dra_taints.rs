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
    Device, DeviceTaint, DeviceTaintEffect, DeviceToleration, TolerationOperator,
};

/// `resourceclaim.ToleratesTaint`: empty effect matches every taint effect, an
/// empty key matches every key, `Exists` matches every value and an empty
/// operator means `Equal`.
pub fn tolerates_taint(toleration: &DeviceToleration, taint: &DeviceTaint) -> bool {
    // `toleration.Effect != "" && toleration.Effect != taint.Effect`: the Go
    // field is a plain string, so an explicit "" (decoded as `Unknown("")`)
    // is the same wildcard as an absent effect.
    let want = effect_str(&toleration.effect);
    if !want.is_empty() && want != effect_str(&taint.effect) {
        return false;
    }
    if !toleration.key.is_empty() && toleration.key != taint.key {
        return false;
    }
    match &toleration.operator {
        // `case "", DeviceTolerationOpEqual`: an explicit "" is Equal too.
        None | Some(TolerationOperator::Equal) => equal_values(toleration, taint),
        Some(TolerationOperator::Unknown(o)) if o.is_empty() => equal_values(toleration, taint),
        Some(TolerationOperator::Exists) => true,
        Some(TolerationOperator::Unknown(_)) => false,
    }
}

/// The Go effect string: "" when absent.
fn effect_str(e: &Option<DeviceTaintEffect>) -> &str {
    match e {
        None => "",
        Some(DeviceTaintEffect::None) => "None",
        Some(DeviceTaintEffect::NoSchedule) => "NoSchedule",
        Some(DeviceTaintEffect::NoExecute) => "NoExecute",
        Some(DeviceTaintEffect::Unknown(s)) => s,
    }
}

fn equal_values(toleration: &DeviceToleration, taint: &DeviceTaint) -> bool {
    toleration.value.as_deref().unwrap_or("") == taint.value.as_deref().unwrap_or("")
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
    device.taints.iter().any(|taint| {
        matches!(
            taint.effect,
            Some(DeviceTaintEffect::NoExecute) | Some(DeviceTaintEffect::NoSchedule)
        ) && !taint_tolerated(taint, tolerations)
    })
}
