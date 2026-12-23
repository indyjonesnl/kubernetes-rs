//! Tests for Job validation (port of upstream batch `ValidateJob`).

use kubernetes_rs_common::resources::workloads::{Job, JobSpec};
use kubernetes_rs_common::resources::PodTemplateSpec;
use kubernetes_rs_common::types::LabelSelector;
use kubernetes_rs_validation::field::ErrorList;
use kubernetes_rs_validation::field::ErrorType;
use kubernetes_rs_validation::job::JobValidationOptions;

/// The create path's options: `RequirePrefixedLabels: true`
/// (pkg/registry/batch/job/strategy.go `validationOptionsForJob`).
fn validate_job(job: &Job) -> ErrorList {
    kubernetes_rs_validation::job::validate_job(
        job,
        &JobValidationOptions {
            require_prefixed_labels: true,
            ..Default::default()
        },
    )
}
use std::collections::HashMap;

fn template_with_labels(restart_policy: &str, labels: &[(&str, &str)]) -> PodTemplateSpec {
    let mut t = PodTemplateSpec::default();
    let meta = t.metadata.get_or_insert_with(Default::default);
    let l = meta.labels.get_or_insert_with(Default::default);
    for (k, v) in labels {
        l.insert(k.to_string(), v.to_string());
    }
    t.spec.restart_policy = Some(restart_policy.to_string());
    // The job's template is validated like a standalone pod now.
    t.spec.termination_grace_period_seconds = Some(30);
    t.spec.containers = vec![kubernetes_rs_common::resources::Container {
        name: "c".to_string(),
        image: "nginx".to_string(),
        image_pull_policy: Some("IfNotPresent".to_string()),
        termination_message_policy: Some("File".to_string()),
        ..Default::default()
    }];
    t
}

fn selector(labels: &[(&str, &str)]) -> LabelSelector {
    let mut m = HashMap::new();
    for (k, v) in labels {
        m.insert(k.to_string(), v.to_string());
    }
    LabelSelector {
        match_labels: Some(m),
        match_expressions: None,
    }
}

/// A valid (already-defaulted, selector-generated) Job.
///
/// Mirrors what the api-server's `generateSelector` produces and what upstream
/// `validateGeneratedSelector` requires: `metadata.uid` set, the template
/// carrying both prefixed (`batch.kubernetes.io/...`) and legacy
/// (`controller-uid` / `job-name`) labels matching the Job's uid/name, and the
/// selector pinned to the prefixed `controller-uid`.
fn valid_job() -> Job {
    let uid = "abc";
    let name = "my-job";
    let spec = JobSpec {
        template: template_with_labels(
            "OnFailure",
            &[
                ("controller-uid", uid),
                ("job-name", name),
                ("batch.kubernetes.io/controller-uid", uid),
                ("batch.kubernetes.io/job-name", name),
            ],
        ),
        completions: Some(3),
        parallelism: Some(1),
        backoff_limit: Some(6),
        active_deadline_seconds: None,
        selector: Some(selector(&[("batch.kubernetes.io/controller-uid", uid)])),
        manual_selector: None,
        suspend: None,
        ttl_seconds_after_finished: None,
        completion_mode: Some("NonIndexed".to_string()),
        backoff_limit_per_index: None,
        max_failed_indexes: None,
        pod_failure_policy: None,
        pod_replacement_policy: None,
        success_policy: None,
        managed_by: None,
    };
    let mut job = Job::new(name, "default", spec);
    job.metadata.name = name.to_string();
    job.metadata.uid = uid.to_string();
    job
}

fn has(errs: &[kubernetes_rs_validation::field::Error], field_substr: &str) -> bool {
    errs.iter().any(|e| e.field.contains(field_substr))
}

#[test]
fn valid_job_passes() {
    assert!(
        validate_job(&valid_job()).is_empty(),
        "{:?}",
        validate_job(&valid_job())
    );
}

#[test]
fn negative_completions_rejected() {
    let mut j = valid_job();
    j.spec.completions = Some(-1);
    assert!(has(&validate_job(&j), "spec.completions"));
}

#[test]
fn bad_completion_mode_rejected() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Sometimes".to_string());
    let errs = validate_job(&j);
    assert!(errs
        .iter()
        .any(|e| e.field.contains("completionMode") && e.error_type == ErrorType::NotSupported));
}

#[test]
fn indexed_requires_completions() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Indexed".to_string());
    j.spec.completions = None;
    assert!(has(&validate_job(&j), "spec.completions"));
}

#[test]
fn indexed_parallelism_cap() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Indexed".to_string());
    j.spec.completions = Some(5);
    j.spec.parallelism = Some(100_001);
    assert!(has(&validate_job(&j), "spec.parallelism"));
}

#[test]
fn backoff_limit_per_index_requires_indexed() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("NonIndexed".to_string());
    j.spec.backoff_limit_per_index = Some(2);
    let errs = validate_job(&j);
    assert!(errs.iter().any(|e| e.field.contains("backoffLimitPerIndex")
        && e.detail.contains("requires indexed completion mode")));
}

#[test]
fn max_failed_indexes_requires_backoff_limit_per_index() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Indexed".to_string());
    j.spec.completions = Some(5);
    j.spec.max_failed_indexes = Some(2);
    j.spec.backoff_limit_per_index = None;
    assert!(has(&validate_job(&j), "spec.backoffLimitPerIndex"));
}

#[test]
fn restart_policy_always_rejected() {
    let mut j = valid_job();
    j.spec.template = template_with_labels("Always", &[("controller-uid", "abc")]);
    assert!(has(&validate_job(&j), "restartPolicy"));
}

#[test]
fn missing_selector_rejected() {
    let mut j = valid_job();
    j.spec.selector = None;
    assert!(has(&validate_job(&j), "spec.selector"));
}

#[test]
fn selector_template_mismatch_rejected() {
    let mut j = valid_job();
    j.spec.selector = Some(selector(&[("controller-uid", "different")]));
    assert!(has(&validate_job(&j), "template"));
}

#[test]
fn indexed_name_too_long_for_hostname_rejected() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Indexed".to_string());
    j.spec.completions = Some(3);
    // 63-char DNS label limit: a long name + "-2" suffix overflows.
    j.metadata.name = "a".repeat(62);
    let errs = validate_job(&j);
    assert!(has(&errs, "metadata.name"), "{:?}", errs);
}

// --- policy sub-objects (#1326) ---
use kubernetes_rs_common::resources::workloads::{
    PodFailurePolicy, PodFailurePolicyOnExitCodesRequirement, PodFailurePolicyRule, SuccessPolicy,
    SuccessPolicyRule,
};

#[test]
fn bad_pod_replacement_policy_rejected() {
    let mut j = valid_job();
    j.spec.pod_replacement_policy = Some("Whenever".to_string());
    assert!(has(&validate_job(&j), "spec.podReplacementPolicy"));
}

#[test]
fn pod_replacement_failed_requires_failure_policy() {
    let mut j = valid_job();
    // "Failed" without a podFailurePolicy is allowed (it's in the base set).
    j.spec.pod_replacement_policy = Some("Failed".to_string());
    assert!(!has(&validate_job(&j), "spec.podReplacementPolicy"));
    // With a podFailurePolicy, only "Failed" is allowed → "TerminatingOrFailed" rejected.
    j.spec.pod_replacement_policy = Some("TerminatingOrFailed".to_string());
    j.spec.pod_failure_policy = Some(PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "Ignore".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: Some(vec![1]),
            }),
            on_pod_conditions: Some(vec![]),
        }]),
    });
    assert!(has(&validate_job(&j), "spec.podReplacementPolicy"));
}

#[test]
fn pfp_bad_action_rejected() {
    let mut j = valid_job();
    j.spec.pod_failure_policy = Some(PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "Explode".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: Some(vec![1]),
            }),
            on_pod_conditions: Some(vec![]),
        }]),
    });
    assert!(has(
        &validate_job(&j),
        "spec.podFailurePolicy.rules[0].action"
    ));
}

#[test]
fn pfp_zero_value_for_in_rejected() {
    let mut j = valid_job();
    j.spec.pod_failure_policy = Some(PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "FailJob".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: Some(vec![0]),
            }),
            on_pod_conditions: Some(vec![]),
        }]),
    });
    assert!(has(
        &validate_job(&j),
        "spec.podFailurePolicy.rules[0].onExitCodes.values[0]"
    ));
}

#[test]
fn pfp_both_exit_and_conditions_rejected() {
    use kubernetes_rs_common::resources::workloads::PodFailurePolicyOnPodConditionsPattern;
    let mut j = valid_job();
    j.spec.pod_failure_policy = Some(PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "FailJob".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: Some(vec![1]),
            }),
            on_pod_conditions: Some(vec![PodFailurePolicyOnPodConditionsPattern {
                condition_type: "DisruptionTarget".to_string(),
                status: Some("True".to_string()),
            }]),
        }]),
    });
    let errs = validate_job(&j);
    assert!(errs
        .iter()
        .any(|e| e.detail.contains("both OnExitCodes and OnPodConditions")));
}

#[test]
fn success_policy_requires_indexed() {
    let mut j = valid_job();
    // valid_job is NonIndexed.
    j.spec.success_policy = Some(SuccessPolicy {
        rules: vec![SuccessPolicyRule {
            succeeded_indexes: None,
            succeeded_count: Some(1),
        }],
    });
    let errs = validate_job(&j);
    assert!(errs
        .iter()
        .any(|e| e.detail.contains("requires indexed completion mode")));
}

#[test]
fn success_policy_count_exceeds_completions_rejected() {
    let mut j = valid_job();
    j.spec.completion_mode = Some("Indexed".to_string());
    j.spec.completions = Some(3);
    j.spec.success_policy = Some(SuccessPolicy {
        rules: vec![SuccessPolicyRule {
            succeeded_indexes: None,
            succeeded_count: Some(5), // > completions(3)
        }],
    });
    assert!(has(
        &validate_job(&j),
        "spec.successPolicy.rules[0].succeededCount"
    ));
}

#[test]
fn managed_by_bad_path_rejected() {
    let mut j = valid_job();
    j.spec.managed_by = Some("notdomainprefixed".to_string());
    assert!(has(&validate_job(&j), "spec.managedBy"));
}

/// `field.Invalid(fldPath.Child("successPolicy"), *spec.SuccessPolicy, ...)`
/// (batch validation.go:268): the internal type has no JSON tags, so the bad value
/// uses Go field names and a nil pointer is `null`.
#[test]
fn success_policy_on_a_non_indexed_job_reports_the_go_struct() {
    use kubernetes_rs_common::resources::workloads::{SuccessPolicy, SuccessPolicyRule};
    let mut j = valid_job();
    j.spec.success_policy = Some(SuccessPolicy {
        rules: vec![SuccessPolicyRule {
            succeeded_indexes: None,
            succeeded_count: Some(1),
        }],
    });
    let errs = validate_job(&j);
    assert!(
        errs.iter().any(|e| e.to_string()
            == r#"spec.successPolicy: Invalid value: {"Rules":[{"SucceededIndexes":null,"SucceededCount":1}]}: requires indexed completion mode"#),
        "{errs:?}"
    );
}

/// `field.Invalid(fldPath.Child("backoffLimitPerIndex"), *spec.BackoffLimitPerIndex, ...)`
/// (batch validation.go:253-258): an int32 renders as a bare number, not a quoted string.
#[test]
fn per_index_limits_on_a_non_indexed_job_render_as_numbers() {
    let mut j = valid_job();
    j.spec.backoff_limit_per_index = Some(1);
    j.spec.max_failed_indexes = Some(2);
    let errs = validate_job(&j);
    for want in [
        "spec.backoffLimitPerIndex: Invalid value: 1: requires indexed completion mode",
        "spec.maxFailedIndexes: Invalid value: 2: requires indexed completion mode",
    ] {
        assert!(
            errs.iter().any(|e| e.to_string() == want),
            "{want}: {errs:?}"
        );
    }
}

#[test]
fn nil_selector_is_required_and_does_not_match_the_template() {
    // `validateJobSpec` (batch validation.go:172-187): nil is `Required`, and
    // `LabelSelectorAsSelector(nil)` matches nothing, so the mismatch is also
    // reported, with the template labels as the bad value.
    let mut j = valid_job();
    j.spec.selector = None;
    let errs: Vec<String> = validate_job(&j).iter().map(|e| e.to_string()).collect();
    assert!(
        errs.contains(&"spec.selector: Required value".to_string()),
        "got: {errs:?}"
    );
    assert!(
        errs.iter().any(
            |e| e.starts_with("spec.template.metadata.labels: Invalid value: {")
                && e.ends_with("`selector` does not match template `labels`")
        ),
        "got: {errs:?}"
    );
}

#[test]
fn nil_selector_and_no_template_labels_renders_null() {
    let mut j = valid_job();
    j.spec.selector = None;
    j.spec.template.metadata = None;
    let errs: Vec<String> = validate_job(&j).iter().map(|e| e.to_string()).collect();
    assert!(
        errs.contains(
            &"spec.template.metadata.labels: Invalid value: null: `selector` does not match template `labels`"
                .to_string()
        ),
        "got: {errs:?}"
    );
}

/// `ValidateImmutableField(spec.PodFailurePolicy, oldSpec.PodFailurePolicy, ...)`
/// (batch validation.go:629) reports the internal `*batch.PodFailurePolicy`
/// (pkg/apis/batch/types.go:246,257), which has no json tags and no omitempty:
/// a nil `Rules`/`OnPodConditions` slice marshals as `null`, an empty one as
/// `[]`.
fn pod_failure_policy_immutable_message(
    policy: kubernetes_rs_common::resources::PodFailurePolicy,
) -> String {
    let old = valid_job();
    let mut new = valid_job();
    new.spec.pod_failure_policy = Some(policy);
    let errs = kubernetes_rs_validation::job::validate_job_update(
        &new,
        &old,
        &JobValidationOptions {
            require_prefixed_labels: true,
            ..Default::default()
        },
    );
    errs.iter()
        .find(|e| e.field == "spec.podFailurePolicy" && e.detail == "field is immutable")
        .unwrap_or_else(|| panic!("no immutable error in {errs:?}"))
        .to_string()
}

#[test]
fn pod_failure_policy_immutable_keeps_nil_vs_empty_rules() {
    use kubernetes_rs_common::resources::PodFailurePolicy;
    let nil = pod_failure_policy_immutable_message(PodFailurePolicy { rules: None });
    assert!(nil.contains(r#"{"Rules":null}"#), "{nil}");
    let empty = pod_failure_policy_immutable_message(PodFailurePolicy {
        rules: Some(vec![]),
    });
    assert!(empty.contains(r#"{"Rules":[]}"#), "{empty}");
}

#[test]
fn pod_failure_policy_immutable_keeps_nil_vs_empty_on_pod_conditions() {
    use kubernetes_rs_common::resources::{PodFailurePolicy, PodFailurePolicyRule};
    let rule = |conds| PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "Count".to_string(),
            on_exit_codes: None,
            on_pod_conditions: conds,
        }]),
    };
    let nil = pod_failure_policy_immutable_message(rule(None));
    assert!(nil.contains(r#""OnPodConditions":null"#), "{nil}");
    let empty = pod_failure_policy_immutable_message(rule(Some(vec![])));
    assert!(empty.contains(r#""OnPodConditions":[]"#), "{empty}");
}

/// Whether updating `old_policy` to `new_policy` reports the immutability error.
fn pod_failure_policy_changed(
    old_policy: Option<kubernetes_rs_common::resources::PodFailurePolicy>,
    new_policy: Option<kubernetes_rs_common::resources::PodFailurePolicy>,
) -> bool {
    let mut old = valid_job();
    old.spec.pod_failure_policy = old_policy;
    let mut new = valid_job();
    new.spec.pod_failure_policy = new_policy;
    kubernetes_rs_validation::job::validate_job_update(
        &new,
        &old,
        &JobValidationOptions {
            require_prefixed_labels: true,
            ..Default::default()
        },
    )
    .iter()
    .any(|e| e.field == "spec.podFailurePolicy" && e.detail == "field is immutable")
}

/// `apiequality.Semantic.DeepEqual` equates nil and empty slices
/// (third_party/forked/golang/reflect/deep_equal.go), but not a nil pointer and
/// a pointer to an empty struct.
#[test]
fn pod_failure_policy_immutability_uses_semantic_equality() {
    use kubernetes_rs_common::resources::{
        PodFailurePolicy, PodFailurePolicyOnExitCodesRequirement, PodFailurePolicyRule,
    };
    let policy = |rules| Some(PodFailurePolicy { rules });
    let exit_codes = |values| {
        policy(Some(vec![PodFailurePolicyRule {
            action: "Count".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values,
            }),
            on_pod_conditions: None,
        }]))
    };
    let conditions = |on_pod_conditions| {
        policy(Some(vec![PodFailurePolicyRule {
            action: "Count".to_string(),
            on_exit_codes: None,
            on_pod_conditions,
        }]))
    };

    assert!(!pod_failure_policy_changed(
        policy(None),
        policy(Some(vec![]))
    ));
    assert!(!pod_failure_policy_changed(
        exit_codes(None),
        exit_codes(Some(vec![]))
    ));
    assert!(!pod_failure_policy_changed(
        conditions(None),
        conditions(Some(vec![]))
    ));

    assert!(pod_failure_policy_changed(None, policy(None)));
    assert!(pod_failure_policy_changed(policy(None), None));
    assert!(pod_failure_policy_changed(
        exit_codes(None),
        exit_codes(Some(vec![1]))
    ));
}

#[test]
fn pod_failure_policy_decode_preserves_nil_vs_empty() {
    use kubernetes_rs_common::resources::PodFailurePolicy;
    let p = |s: &str| serde_json::from_str::<PodFailurePolicy>(s).unwrap();
    assert_eq!(p("{}").rules, None);
    assert_eq!(p(r#"{"rules":null}"#).rules, None);
    assert_eq!(p(r#"{"rules":[]}"#).rules, Some(vec![]));
    let r = p(r#"{"rules":[{"action":"Count"},{"action":"Count","onPodConditions":[]}]}"#);
    let rules = r.rules.unwrap();
    assert_eq!(rules[0].on_pod_conditions, None);
    assert_eq!(rules[1].on_pod_conditions, Some(vec![]));
}

/// v1 `Rules` has no omitempty (staging/src/k8s.io/api/batch/v1/types.go:254):
/// nil is `null`, empty is `[]`; `OnPodConditions` has omitempty (:243).
#[test]
fn pod_failure_policy_encode_matches_v1_tags() {
    use kubernetes_rs_common::resources::{PodFailurePolicy, PodFailurePolicyRule};
    let j = |p: &PodFailurePolicy| serde_json::to_value(p).unwrap();
    assert_eq!(
        j(&PodFailurePolicy { rules: None }),
        serde_json::json!({"rules": null})
    );
    assert_eq!(
        j(&PodFailurePolicy {
            rules: Some(vec![])
        }),
        serde_json::json!({"rules": []})
    );
    let rule = |c| PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "Count".to_string(),
            on_exit_codes: None,
            on_pod_conditions: c,
        }]),
    };
    for c in [None, Some(vec![])] {
        assert_eq!(
            j(&rule(c)),
            serde_json::json!({"rules": [{"action": "Count"}]})
        );
    }
}

/// `OnExitCodes.Values` is `[]int32` with no tag in the internal type
/// (batch/types.go:203) and `json:"values"` without omitempty in v1
/// (staging/src/k8s.io/api/batch/v1/types.go:199): nil is `null`, empty `[]`.
#[test]
fn pod_failure_policy_on_exit_codes_values_keep_nil_vs_empty() {
    use kubernetes_rs_common::resources::{
        PodFailurePolicy, PodFailurePolicyOnExitCodesRequirement, PodFailurePolicyRule,
    };
    let policy = |values| PodFailurePolicy {
        rules: Some(vec![PodFailurePolicyRule {
            action: "Count".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values,
            }),
            on_pod_conditions: None,
        }]),
    };
    // decode
    let p = |s: &str| serde_json::from_str::<PodFailurePolicyOnExitCodesRequirement>(s).unwrap();
    assert_eq!(p(r#"{"operator":"In"}"#).values, None);
    assert_eq!(p(r#"{"operator":"In","values":null}"#).values, None);
    assert_eq!(p(r#"{"operator":"In","values":[]}"#).values, Some(vec![]));
    // encode (v1 tag has no omitempty)
    let enc = |v| serde_json::to_value(policy(v)).unwrap()["rules"][0]["onExitCodes"].clone();
    assert_eq!(
        enc(None),
        serde_json::json!({"operator": "In", "values": null})
    );
    assert_eq!(
        enc(Some(vec![])),
        serde_json::json!({"operator": "In", "values": []})
    );
    // immutable-field message
    let nil = pod_failure_policy_immutable_message(policy(None));
    assert!(nil.contains(r#""Values":null"#), "{nil}");
    let empty = pod_failure_policy_immutable_message(policy(Some(vec![])));
    assert!(empty.contains(r#""Values":[]"#), "{empty}");
    let some = pod_failure_policy_immutable_message(policy(Some(vec![1, 2])));
    assert!(some.contains(r#""Values":[1,2]"#), "{some}");
}
