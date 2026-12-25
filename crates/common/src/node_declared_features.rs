//! `k8s.io/component-helpers/nodedeclaredfeatures` (KEP-5328): node feature
//! discovery and the features a pod needs to be scheduled.
//!
//! Upstream: `framework.go` and `features/` (`AllFeatures`). No feature has a
//! `MaxVersion`, so no version is taken. `InferForUpdate` is not ported.

use std::collections::BTreeSet;

use crate::feature_gates::{enabled, Feature};
use crate::resources::Pod;

/// `restartallcontainers.RestartAllContainersOnContainerExits`.
pub const RESTART_ALL_CONTAINERS: &str = "RestartAllContainersOnContainerExits";
/// `inplacepodresize.GuaranteedQoSPodCPUResize`.
pub const GUARANTEED_QOS_POD_CPU_RESIZE: &str = "GuaranteedQoSPodCPUResize";
/// `inplacepodresize.IPPRPodLevelResourcesFeatureGate`.
pub const POD_LEVEL_RESOURCES_RESIZE: &str = "InPlacePodLevelResourcesVerticalScaling";

/// `Framework.DiscoverNodeFeatures` over `features.AllFeatures`: sorted names.
pub fn discover_node_features(cpu_manager_policy: &str) -> Vec<String> {
    let guaranteed_cpu_resize = cpu_manager_policy == "none"
        || (cpu_manager_policy == "static"
            && enabled(Feature::InPlacePodVerticalScalingExclusiveCPUs));
    [
        (
            RESTART_ALL_CONTAINERS,
            enabled(Feature::RestartAllContainersOnContainerExits),
        ),
        (GUARANTEED_QOS_POD_CPU_RESIZE, guaranteed_cpu_resize),
        (
            POD_LEVEL_RESOURCES_RESIZE,
            enabled(Feature::InPlacePodLevelResourcesVerticalScaling),
        ),
    ]
    .into_iter()
    .filter(|(_, on)| *on)
    .map(|(name, _)| name.to_string())
    .collect::<BTreeSet<_>>()
    .into_iter()
    .collect()
}

/// `Framework.InferForPodScheduling` over `features.AllFeatures`.
pub fn infer_for_pod_scheduling(pod: &Pod) -> BTreeSet<String> {
    let mut requirements = BTreeSet::new();
    // `restartAllContainersFeature.InferForScheduling`.
    let restarts_all = pod.spec.as_ref().is_some_and(|spec| {
        spec.containers
            .iter()
            .chain(spec.init_containers.iter().flatten())
            .flat_map(|c| c.restart_policy_rules.iter().flatten())
            .any(|rule| rule.action == "RestartAllContainers")
    });
    if restarts_all {
        requirements.insert(RESTART_ALL_CONTAINERS.to_string());
    }
    requirements
}
