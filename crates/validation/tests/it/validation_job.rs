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
        rules: vec![PodFailurePolicyRule {
            action: "Ignore".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: vec![1],
            }),
            on_pod_conditions: vec![],
        }],
    });
    assert!(has(&validate_job(&j), "spec.podReplacementPolicy"));
}

#[test]
fn pfp_bad_action_rejected() {
    let mut j = valid_job();
    j.spec.pod_failure_policy = Some(PodFailurePolicy {
        rules: vec![PodFailurePolicyRule {
            action: "Explode".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: vec![1],
            }),
            on_pod_conditions: vec![],
        }],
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
        rules: vec![PodFailurePolicyRule {
            action: "FailJob".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: vec![0],
            }),
            on_pod_conditions: vec![],
        }],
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
        rules: vec![PodFailurePolicyRule {
            action: "FailJob".to_string(),
            on_exit_codes: Some(PodFailurePolicyOnExitCodesRequirement {
                container_name: None,
                operator: "In".to_string(),
                values: vec![1],
            }),
            on_pod_conditions: vec![PodFailurePolicyOnPodConditionsPattern {
                condition_type: "DisruptionTarget".to_string(),
                status: Some("True".to_string()),
            }],
        }],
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
