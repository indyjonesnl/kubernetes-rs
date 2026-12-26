//! The Job's `podFailurePolicy` matching
//! (`pkg/controller/job/pod_failure_policy.go`).

use kubernetes_rs_common::resources::workloads::{
    PodFailurePolicy, PodFailurePolicyOnExitCodesRequirement,
    PodFailurePolicyOnPodConditionsPattern,
};
use kubernetes_rs_common::resources::{ContainerState, ContainerStatus, Pod, PodStatus};

/// What `matchPodFailurePolicy` returns for a failed pod.
#[derive(Debug, PartialEq, Eq)]
pub struct PolicyMatch<'a> {
    /// The Job failure message, when a `FailJob` rule matched.
    pub fail_job_message: Option<String>,
    /// Whether the failure counts towards the backoff limits; false only
    /// when an `Ignore` rule matched.
    pub count_failed: bool,
    /// The action of the matched rule.
    pub action: Option<&'a str>,
}

impl<'a> PolicyMatch<'a> {
    fn new(action: Option<&'a str>) -> Self {
        Self {
            fail_job_message: None,
            count_failed: action != Some("Ignore"),
            action,
        }
    }
}

/// `matchPodFailurePolicy`: the first rule, in order, that matches the pod and
/// has a known action.
pub fn match_pod_failure_policy<'a>(
    policy: Option<&'a PodFailurePolicy>,
    pod: &Pod,
) -> PolicyMatch<'a> {
    let rules = policy.and_then(|p| p.rules.as_deref()).unwrap_or_default();
    let Some(status) = pod.status.as_ref() else {
        return PolicyMatch::new(None);
    };
    for (index, rule) in rules.iter().enumerate() {
        let action = rule.action.as_str();
        if !matches!(action, "Ignore" | "FailIndex" | "Count" | "FailJob") {
            continue;
        }
        // What matched, as the `FailJob` message words it.
        let matched = if let Some(requirement) = rule.on_exit_codes.as_ref() {
            match_on_exit_codes(status, requirement).map(|(container, exit_code)| {
                format!(
                    "Container {container} for pod {}/{} failed with exit code {exit_code}",
                    pod.metadata.namespace.as_deref().unwrap_or_default(),
                    pod.metadata.name,
                )
            })
        } else {
            let patterns = rule.on_pod_conditions.as_deref().unwrap_or_default();
            match_on_pod_conditions(status, patterns).map(|condition| {
                format!(
                    "Pod {}/{} has condition {condition}",
                    pod.metadata.namespace.as_deref().unwrap_or_default(),
                    pod.metadata.name,
                )
            })
        };
        if let Some(matched) = matched {
            let mut result = PolicyMatch::new(Some(action));
            if action == "FailJob" {
                result.fail_job_message =
                    Some(format!("{matched} matching FailJob rule at index {index}"));
            }
            return result;
        }
    }
    PolicyMatch::new(None)
}

/// `matchOnExitCodes`: the name and exit code of the first matching container,
/// app containers before init containers.
fn match_on_exit_codes<'a>(
    status: &'a PodStatus,
    requirement: &PodFailurePolicyOnExitCodesRequirement,
) -> Option<(&'a str, i32)> {
    let containers = status.container_statuses.iter().flatten();
    let init = status.init_container_statuses.iter().flatten();
    containers
        .chain(init)
        .find_map(|c| matching_exit_code(c, requirement).map(|code| (c.name.as_str(), code)))
}

/// The body of `getMatchingContainerFromList`: successful containers are never
/// matched.
fn matching_exit_code(
    container: &ContainerStatus,
    requirement: &PodFailurePolicyOnExitCodesRequirement,
) -> Option<i32> {
    let Some(ContainerState {
        terminated: Some(terminated),
        ..
    }) = &container.state
    else {
        return None;
    };
    let code = terminated.exit_code;
    let named = requirement
        .container_name
        .as_ref()
        .is_none_or(|name| *name == container.name);
    let listed = requirement
        .values
        .as_deref()
        .unwrap_or_default()
        .contains(&code);
    let operator_matches = match requirement.operator.as_str() {
        "In" => listed,
        "NotIn" => !listed,
        _ => false,
    };
    (named && code != 0 && operator_matches).then_some(code)
}

/// `matchOnPodConditions`: the type of the first pod condition that matches a
/// pattern.
fn match_on_pod_conditions<'a>(
    status: &'a PodStatus,
    patterns: &[PodFailurePolicyOnPodConditionsPattern],
) -> Option<&'a str> {
    status
        .conditions
        .iter()
        .flatten()
        .find(|condition| {
            patterns.iter().any(|pattern| {
                condition.condition_type == pattern.condition_type
                    // `SetDefaults_PodFailurePolicyOnPodConditionsPattern`.
                    && condition.status == pattern.status.as_deref().unwrap_or("True")
            })
        })
        .map(|condition| condition.condition_type.as_str())
}
