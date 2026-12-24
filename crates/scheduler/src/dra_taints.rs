//! `allTaintsTolerated` / `taintTolerated`
//! (`structured/internal/stable/allocator_stable.go:1107-1128`) over
//! `resourceclaim.ToleratesTaint`
//! (`staging/src/k8s.io/dynamic-resource-allocation/resourceclaim/devicetoleration.go:35`).
//!
//! Slice of #4928: the device-taint half of "can this device go to this
//! request". Gated upstream by `DRADeviceTaints`; the allocator calls it only
//! when that feature is on (`allocateDevice`, allocator_stable.go:1001-).

use kubernetes_rs_common::resources::dra::{
    Device, DeviceTaint, DeviceTaintEffect, DeviceToleration,
};
pub use kubernetes_rs_common::taints::device_toleration_tolerates_taint as tolerates_taint;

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
