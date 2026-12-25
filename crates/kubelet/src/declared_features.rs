//! The declared features admit handler (`NewDeclaredFeaturesAdmitHandler`,
//! pkg/kubelet/lifecycle/handlers.go:240-297).

use kubernetes_rs_common::node_declared_features::infer_for_pod_scheduling;
use kubernetes_rs_common::resources::Pod;

/// `PodFeatureUnsupported` (handlers.go:52).
pub const NOT_ADMITTED_REASON: &str = "PodFeatureUnsupported";

/// Rejects a pod that needs a feature the node does not declare
/// (`MatchNodeFeatureSet`).
pub fn admit(pod: &Pod, declared: &[String]) -> Result<(), String> {
    let missing: Vec<String> = infer_for_pod_scheduling(pod)
        .into_iter()
        .filter(|feature| !declared.contains(feature))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "Pod requires node features that are not available: {}",
        missing.join(", ")
    ))
}
