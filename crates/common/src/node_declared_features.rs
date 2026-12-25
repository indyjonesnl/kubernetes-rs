//! `k8s.io/component-helpers/nodedeclaredfeatures` (KEP-5328): node feature
//! discovery and the features a pod needs to be scheduled.
//!
//! Upstream: `framework.go` and `features/` (`AllFeatures`). No feature has a
//! `MaxVersion`, so no version is taken.

use std::collections::BTreeSet;

use crate::feature_gates::{enabled, Feature};
use crate::quantity::Quantity;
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

/// `Framework.InferForPodUpdate` over `features.AllFeatures`.
/// `RestartAllContainersOnContainerExits` is never one: restart rules are
/// immutable.
pub fn infer_for_pod_update(old: &Pod, new: &Pod) -> BTreeSet<String> {
    let mut requirements = BTreeSet::new();
    let (Some(old_spec), Some(new_spec)) = (old.spec.as_ref(), new.spec.as_ref()) else {
        return requirements;
    };
    // `guaranteedQoSPodCPUResizeFeature.InferForUpdate`; the status of a
    // stored pod is never absent upstream, so an empty class is not Guaranteed.
    let guaranteed = old.status.as_ref().and_then(|s| s.qos_class.as_deref()) == Some("Guaranteed");
    let cpu_request = |c: &crate::resources::Container| {
        c.resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .and_then(|m| m.get("cpu"))
            .and_then(|q| Quantity::parse(q).ok())
            .unwrap_or_else(|| Quantity::parse("0").expect("zero is a quantity"))
    };
    if guaranteed
        && old_spec
            .containers
            .iter()
            .zip(&new_spec.containers)
            .any(|(o, n)| cpu_request(o).cmp_value(&cpu_request(n)).is_ne())
    {
        requirements.insert(GUARANTEED_QOS_POD_CPU_RESIZE.to_string());
    }
    // `podLevelResourcesResizeFeature.InferForUpdate`.
    if old_spec.resources != new_spec.resources {
        requirements.insert(POD_LEVEL_RESOURCES_RESIZE.to_string());
    }
    requirements
}
