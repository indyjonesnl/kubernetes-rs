//! The pod features admit handler (`NewPodFeaturesAdmitHandler`,
//! pkg/kubelet/lifecycle/handlers.go:229-238): `isPodLevelResourcesSupported`
//! (pkg/kubelet/lifecycle/features_linux.go:27-38).

use kubernetes_rs_common::feature_gates::{enabled, Feature};
use kubernetes_rs_common::quota::is_supported_pod_level_resource;
use kubernetes_rs_common::resources::Pod;

/// `PodLevelResourcesNotAdmittedReason` (handlers.go:49).
pub const NOT_ADMITTED_REASON: &str = "PodLevelResourcesNotSupported";

/// `IsPodLevelResourcesSet` (component-helpers/resource/helpers.go:80-100).
fn is_pod_level_resources_set(pod: &Pod) -> bool {
    let Some(resources) = pod.spec.as_ref().and_then(|s| s.resources.as_ref()) else {
        return false;
    };
    [&resources.requests, &resources.limits]
        .into_iter()
        .flatten()
        .flat_map(|m| m.keys())
        .any(|name| is_supported_pod_level_resource(name))
}

/// Rejects a pod that sets pod-level resources while the
/// `PodLevelResources` gate is off.
pub fn admit(pod: &Pod) -> Result<(), String> {
    if is_pod_level_resources_set(pod) && !enabled(Feature::PodLevelResources) {
        return Err("PodLevelResources feature gate is disabled".to_string());
    }
    Ok(())
}
