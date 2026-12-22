//! Helpers of `pkg/api/v1/pod/util.go` shared by preemption and node shutdown.

use kubernetes_rs_common::resources::PodStatus;

/// `podutil.CalculatePodConditionObservedGeneration`
/// (pkg/api/v1/pod/util.go:533-546).
pub fn calculate_pod_condition_observed_generation(
    status: &PodStatus,
    generation: i64,
    condition_type: &str,
) -> i64 {
    if kubernetes_rs_common::feature_gates::gate_enabled("PodObservedGenerationTracking")
        .unwrap_or(false)
    {
        return generation;
    }
    if let Some(conds) = &status.conditions {
        for c in conds {
            if c.condition_type == condition_type && c.observed_generation.unwrap_or(0) != 0 {
                return generation;
            }
        }
    }
    0
}
