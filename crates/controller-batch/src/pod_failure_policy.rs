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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// `TestMatchPodFailurePolicy` (`pod_failure_policy_test.go`). Its two
    /// "JobBackoffLimitPerIndex disabled" cases are left out: they emulate
    /// 1.32, and the gate is locked on in 1.35.
    #[test]
    fn match_pod_failure_policy_as_upstream() {
        fn on_codes(action: &str, operator: &str, values: &[i32]) -> Value {
            json!({"action": action, "onExitCodes": {"operator": operator, "values": values}})
        }
        fn on_condition(action: &str, condition_type: &str, status: &str) -> Value {
            json!({"action": action,
                   "onPodConditions": [{"type": condition_type, "status": status}]})
        }
        fn exited(name: &str, code: i32) -> Value {
            json!({"name": name, "ready": false, "restartCount": 0,
                   "state": {"terminated": {"exitCode": code}}})
        }
        fn containers(statuses: &[Value]) -> Value {
            json!({"phase": "Failed", "containerStatuses": statuses})
        }
        fn exit(code: i32) -> Value {
            containers(&[exited("main-container", code)])
        }
        fn disrupted(status: &str) -> Value {
            json!({"phase": "Failed",
                   "conditions": [{"type": "DisruptionTarget", "status": status}]})
        }

        struct Case {
            name: &'static str,
            rules: Option<Vec<Value>>,
            status: Value,
            message: Option<&'static str>,
            count_failed: bool,
            action: Option<&'static str>,
        }
        let case = |name, rules, status, message, count_failed, action| Case {
            name,
            rules,
            status,
            message,
            count_failed,
            action,
        };

        let cases = [
            case(
                "unknown action for rule matching by exit codes - skip rule with unknown action",
                Some(vec![
                    on_codes("UnknownAction", "In", &[1, 2]),
                    on_codes("FailJob", "In", &[2, 3]),
                ]),
                exit(2),
                Some("Container main-container for pod default/mypod failed with exit code 2 matching FailJob rule at index 1"),
                true,
                Some("FailJob"),
            ),
            case(
                "unknown action for rule matching by pod conditions - skip rule with unknown action",
                Some(vec![
                    on_condition("UnkonwnAction", "DisruptionTarget", "True"),
                    on_condition("Ignore", "DisruptionTarget", "True"),
                ]),
                disrupted("True"),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "unknown operator - rule with unknown action is skipped for onExitCodes",
                Some(vec![
                    on_codes("Ignore", "UnknownOperator", &[1, 2]),
                    on_codes("FailJob", "In", &[2, 3]),
                ]),
                exit(2),
                Some("Container main-container for pod default/mypod failed with exit code 2 matching FailJob rule at index 1"),
                true,
                Some("FailJob"),
            ),
            case("no policy rules", None, exit(2), None, true, None),
            case(
                "ignore rule matched for exit codes",
                Some(vec![on_codes("Ignore", "In", &[1, 2, 3])]),
                exit(2),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "ignore rule matched on negative exit codes - needed for Windows support",
                Some(vec![on_codes("Ignore", "In", &[-1073741676, -1073741510])]),
                exit(-1073741510),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "FailJob rule matched for exit codes",
                Some(vec![on_codes("FailJob", "In", &[1, 2, 3])]),
                exit(2),
                Some("Container main-container for pod default/mypod failed with exit code 2 matching FailJob rule at index 0"),
                true,
                Some("FailJob"),
            ),
            case(
                "successful containers are skipped by the rules",
                Some(vec![on_codes("FailJob", "NotIn", &[111])]),
                json!({"phase": "Failed",
                       "initContainerStatuses": [exited("init-container", 0)],
                       "containerStatuses": [
                           exited("main-container", 111),
                           exited("suppport-container", 0),
                       ]}),
                None,
                true,
                None,
            ),
            case(
                "FailIndex rule matched for exit codes",
                Some(vec![on_codes("FailIndex", "In", &[1, 2, 3])]),
                exit(2),
                None,
                true,
                Some("FailIndex"),
            ),
            case(
                "pod failure policy with NotIn operator and value 0",
                Some(vec![on_codes("FailJob", "NotIn", &[0])]),
                containers(&[exited("main-container", 1), exited("suppport-container", 0)]),
                Some("Container main-container for pod default/mypod failed with exit code 1 matching FailJob rule at index 0"),
                true,
                Some("FailJob"),
            ),
            case(
                "second jobfail rule matched for exit codes",
                Some(vec![
                    on_codes("Count", "In", &[1, 2, 3]),
                    on_codes("FailJob", "In", &[4, 5, 6]),
                ]),
                exit(6),
                Some("Container main-container for pod default/mypod failed with exit code 6 matching FailJob rule at index 1"),
                true,
                Some("FailJob"),
            ),
            case(
                "count rule matched for exit codes",
                Some(vec![on_codes("Count", "In", &[1, 2, 3])]),
                containers(&[
                    json!({"name": "foo", "ready": false, "restartCount": 0}),
                    exited("bar", 2),
                ]),
                None,
                true,
                Some("Count"),
            ),
            case(
                "FailIndex rule matched for pod conditions",
                Some(vec![on_condition("FailIndex", "DisruptionTarget", "True")]),
                disrupted("True"),
                None,
                true,
                Some("FailIndex"),
            ),
            case(
                "ignore rule matched for pod conditions",
                Some(vec![on_condition("Ignore", "DisruptionTarget", "True")]),
                disrupted("True"),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "ignore rule matches by the status=False",
                Some(vec![on_condition("Ignore", "DisruptionTarget", "False")]),
                disrupted("False"),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "ignore rule matches by the status=Unknown",
                Some(vec![on_condition("Ignore", "DisruptionTarget", "Unknown")]),
                disrupted("Unknown"),
                None,
                false,
                Some("Ignore"),
            ),
            case(
                "ignore rule does not match when status for pattern is False, but actual True",
                Some(vec![on_condition("Ignore", "DisruptionTarget", "False")]),
                disrupted("True"),
                None,
                true,
                None,
            ),
            case(
                "ignore rule does not match when status for pattern is True, but actual False",
                Some(vec![on_condition("Ignore", "DisruptionTarget", "True")]),
                disrupted("False"),
                None,
                true,
                None,
            ),
            // The pattern leaves `status` to its default, `True`.
            case(
                "default - do not match condition with status=False",
                Some(vec![json!({"action": "Ignore",
                                 "onPodConditions": [{"type": "DisruptionTarget"}]})]),
                disrupted("False"),
                None,
                true,
                None,
            ),
            case(
                "job fail rule matched for pod conditions",
                Some(vec![on_condition("FailJob", "DisruptionTarget", "True")]),
                disrupted("True"),
                Some("Pod default/mypod has condition DisruptionTarget matching FailJob rule at index 0"),
                true,
                Some("FailJob"),
            ),
            case(
                "count rule matched for pod conditions",
                Some(vec![on_condition("Count", "DisruptionTarget", "True")]),
                disrupted("True"),
                None,
                true,
                Some("Count"),
            ),
            case(
                "no rule matched",
                Some(vec![
                    on_codes("Count", "NotIn", &[8]),
                    on_codes("Ignore", "In", &[1, 2, 3]),
                    on_codes("FailJob", "NotIn", &[5, 6, 7]),
                    on_condition("Count", "ResourceLimitExceeded", "True"),
                    on_condition("Ignore", "DisruptionTarget", "True"),
                ]),
                exit(32),
                None,
                true,
                Some("Count"),
            ),
        ];

        for case in cases {
            let policy: Option<PodFailurePolicy> = case
                .rules
                .map(|rules| serde_json::from_value(json!({"rules": rules})).unwrap());
            let pod: Pod = serde_json::from_value(json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"namespace": "default", "name": "mypod"},
                "status": case.status,
            }))
            .unwrap();
            let got = match_pod_failure_policy(policy.as_ref(), &pod);
            assert_eq!(
                (
                    got.fail_job_message.as_deref(),
                    got.count_failed,
                    got.action
                ),
                (case.message, case.count_failed, case.action),
                "{}",
                case.name
            );
        }
    }
}
