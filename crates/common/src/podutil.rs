//! Port of the pod helpers in `pkg/api/v1/pod/util.go` that both the
//! api-server and the controllers read.

use crate::feature_gates::{enabled, Feature};
use crate::resources::pod::ContainerRestartRule;
use crate::resources::{Container, Pod, PodCondition, PodSpec, PodStatus};

/// `podutil.IsPodReady` (`pkg/api/v1/pod/util.go:297`): the `Ready` condition
/// is `True`.
pub fn is_pod_ready(pod: &Pod) -> bool {
    pod.status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|conds| {
            conds
                .iter()
                .any(|c| c.condition_type == "Ready" && c.status == "True")
        })
}

/// `podutil.UpdatePodCondition` (`pkg/api/v1/pod/util.go`): replace the
/// condition of the same type, or append it. The transition time moves only
/// when the status flips.
pub fn update_pod_condition(status: &mut PodStatus, mut condition: PodCondition) {
    condition.last_transition_time = Some(chrono::Utc::now());
    let conditions = status.conditions.get_or_insert_with(Vec::new);
    match conditions
        .iter_mut()
        .find(|c| c.condition_type == condition.condition_type)
    {
        None => conditions.push(condition),
        Some(old) => {
            if condition.status == old.status {
                condition.last_transition_time = old.last_transition_time;
            }
            *old = condition;
        }
    }
}

/// `podutil.FindMatchingContainerRestartRule` (pkg/api/v1/pod/util.go:465-489):
/// the first rule whose `exitCodes` operator matches the exit code.
fn find_matching_container_restart_rule(
    container: &Container,
    exit_code: i32,
) -> Option<&ContainerRestartRule> {
    container
        .restart_policy_rules
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .find(|rule| {
            let Some(exit_codes) = rule.exit_codes.as_ref() else {
                return false;
            };
            let hit = exit_codes
                .values
                .as_deref()
                .unwrap_or(&[])
                .contains(&exit_code);
            match exit_codes.operator.as_str() {
                "In" => hit,
                "NotIn" => !hit,
                _ => false,
            }
        })
}

/// `podutil.ContainerShouldRestart` (pkg/api/v1/pod/util.go:419-460): the
/// first matching container rule, then the container's own policy, then the
/// pod's. A `RestartAllContainers` action counts only while
/// `RestartAllContainersOnContainerExits` is enabled.
pub fn container_should_restart(container: &Container, spec: &PodSpec, exit_code: i32) -> bool {
    if let Some(container_policy) = container.restart_policy.as_deref() {
        if let Some(rule) = find_matching_container_restart_rule(container, exit_code) {
            match rule.action.as_str() {
                "Restart" => return true,
                "RestartAllContainers"
                    if enabled(Feature::RestartAllContainersOnContainerExits) =>
                {
                    return true
                }
                // Fall back to the container-level policy.
                _ => {}
            }
        }
        match container_policy {
            "Always" => return true,
            "OnFailure" => return exit_code != 0,
            "Never" => return false,
            _ => {}
        }
    }
    match spec.restart_policy.as_deref() {
        Some("OnFailure") => exit_code != 0,
        Some("Never") => false,
        // Always, and the default.
        _ => true,
    }
}
