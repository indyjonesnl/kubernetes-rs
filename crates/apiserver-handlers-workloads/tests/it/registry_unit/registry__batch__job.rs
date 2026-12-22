//! Unit tests moved from `src/registry/batch/job.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use async_trait::async_trait;
    pub use kubernetes_rs_apiserver_registry::generic::CreateOptions;
    pub use kubernetes_rs_apiserver_registry::generic::Deleted;
    pub use kubernetes_rs_apiserver_registry::generic::Store;
    pub use kubernetes_rs_apiserver_registry::generic::UpdateOptions;
    pub use kubernetes_rs_apiserver_registry::rest::DeletedCollection;
    pub use kubernetes_rs_apiserver_registry::rest::GarbageCollectionPolicy;
    pub use kubernetes_rs_apiserver_registry::rest::GroupResource;
    pub use kubernetes_rs_apiserver_registry::rest::NamespaceScopedStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RequestContext;
    pub use kubernetes_rs_apiserver_registry::rest::RestCreateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestDeleteStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::RestStorage;
    pub use kubernetes_rs_apiserver_registry::rest::RestUpdateStrategy;
    pub use kubernetes_rs_apiserver_registry::rest::UpdatedObjectInfo;
    pub use kubernetes_rs_apiserver_registry::rest::ValidateObject;
    pub use kubernetes_rs_apiserver_registry::rest::ValidateObjectUpdate;
    pub use kubernetes_rs_apiserver_registry::ssa::ResetFields;
    pub use kubernetes_rs_common::deletion::DeleteOptions;
    pub use kubernetes_rs_common::equality::semantic_equal;
    pub use kubernetes_rs_common::resources::{Job, JobSpec, JobStatus};
    pub use kubernetes_rs_common::types::LabelSelector;
    pub use kubernetes_rs_common::Result;
    pub use kubernetes_rs_storage::StorageBackend;
    pub use kubernetes_rs_validation::job::{
        get_status_validation_options, validate_job, validate_job_update,
        validate_job_update_status, JobValidationOptions,
    };
    pub use kubernetes_rs_validation_base::field::ErrorList;
    pub use kubernetes_rs_validation_base::metav1::is_dns1123_label;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_apiserver_handlers_workloads::registry::batch::job::*;
    use kubernetes_rs_common::resources::JobStatus;

    fn job() -> Job {
        let mut job: Job = serde_json::from_value(serde_json::json!({
            "apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"name": "j", "namespace": "default", "uid": "u1",
                         "generation": 4, "resourceVersion": "1"},
            "spec": {
                "template": {
                    "spec": {
                        "containers": [{"name": "c", "image": "i"}],
                        "restartPolicy": "Never"
                    }
                }
            },
            "status": {"failed": 2}
        }))
        .unwrap();
        convert_to_internal(&mut job);
        generate_selector_if_needed(&mut job);
        job
    }

    fn ctx() -> RequestContext {
        RequestContext::new(Some("default"))
    }

    #[test]
    fn strategy_flags_match_upstream() {
        assert!(Strategy.namespace_scoped());
        assert!(!Strategy.allow_create_on_update());
        assert!(Strategy.allow_unconditional_update());
        assert_eq!(
            Strategy.default_garbage_collection_policy(&ctx()),
            Some(GarbageCollectionPolicy::OrphanDependents)
        );
        assert!(!StatusStrategy.allow_create_on_update());
        assert!(StatusStrategy.allow_unconditional_update());
    }

    /// `TestJobStrategy_PrepareForCreate` (strategy_test.go): a manual
    /// selector is left alone.
    #[test]
    fn a_manual_selector_is_not_generated() {
        let mut job = job();
        job.spec.selector = None;
        job.spec.manual_selector = Some(true);
        job.spec.template.metadata = None;
        generate_selector_if_needed(&mut job);
        assert!(job.spec.selector.is_none());
        assert!(job.spec.template.metadata.is_none());
    }

    /// `SetDefaults_Job` (pkg/apis/batch/v1/defaults.go:51-54) makes the Job's
    /// labels and the template's labels ONE map when the Job has none and the
    /// template's are non-nil; `generateSelector` (strategy.go:230-262) then
    /// writes into both. Decode, default, `PrepareForCreate`, return the Job.
    fn created(
        job_labels: Option<serde_json::Value>,
        template_labels: Option<serde_json::Value>,
        manual_selector: bool,
    ) -> Job {
        let mut meta = serde_json::json!({"name": "j", "namespace": "default", "uid": "u1"});
        if let Some(l) = job_labels {
            meta["labels"] = l;
        }
        let mut tmpl = serde_json::json!({"spec": {
            "containers": [{"name": "c", "image": "i"}], "restartPolicy": "Never"}});
        if let Some(l) = template_labels {
            tmpl["metadata"] = serde_json::json!({"labels": l});
        }
        let mut spec = serde_json::json!({"template": tmpl});
        if manual_selector {
            spec["manualSelector"] = serde_json::json!(true);
        }
        let mut job: Job = serde_json::from_value(serde_json::json!({
            "apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": spec
        }))
        .unwrap();
        convert_to_internal(&mut job);
        Strategy.prepare_for_create(&ctx(), &mut job);
        job
    }

    fn generated(extra: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        let mut m: std::collections::HashMap<String, String> = [
            ("job-name", "j"),
            ("batch.kubernetes.io/job-name", "j"),
            ("controller-uid", "u1"),
            ("batch.kubernetes.io/controller-uid", "u1"),
        ]
        .into_iter()
        .chain(extra.iter().copied())
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        m.shrink_to_fit();
        m
    }

    #[test]
    fn job_labels_alias_empty_template_labels() {
        // A non-nil but empty template map is aliased too.
        let job = created(None, Some(serde_json::json!({})), false);
        assert_eq!(job.metadata.labels, Some(generated(&[])));
    }

    #[test]
    fn job_labels_alias_nonempty_template_labels() {
        let job = created(None, Some(serde_json::json!({"a": "b"})), false);
        assert_eq!(job.metadata.labels, Some(generated(&[("a", "b")])));
    }

    #[test]
    fn nil_template_labels_are_not_aliased() {
        // generateSelector creates a fresh template map; the Job gets none.
        let job = created(None, None, false);
        assert_eq!(job.metadata.labels, None);
        assert_eq!(
            job.spec.template.metadata.unwrap().labels,
            Some(generated(&[]))
        );
    }

    #[test]
    fn identical_user_labels_on_both_are_not_aliased() {
        let l = serde_json::json!({"a": "b"});
        let job = created(Some(l.clone()), Some(l), false);
        assert_eq!(
            job.metadata.labels,
            Some([("a".to_string(), "b".to_string())].into())
        );
        assert_eq!(
            job.spec.template.metadata.unwrap().labels,
            Some(generated(&[("a", "b")]))
        );
    }

    #[test]
    fn manual_selector_skips_generation_but_labels_still_match() {
        let job = created(None, Some(serde_json::json!({"a": "b"})), true);
        assert_eq!(
            job.metadata.labels,
            Some([("a".to_string(), "b".to_string())].into())
        );
        assert!(job.spec.selector.is_none());
    }

    #[test]
    fn marker_is_not_serialized() {
        let job = created(None, Some(serde_json::json!({})), false);
        let mut again = job.clone();
        again.template_labels_alias = true;
        assert!(!serde_json::to_string(&again)
            .unwrap()
            .contains("templateLabelsAlias"));
    }

    #[test]
    fn prepare_for_create_resets_status_and_generation() {
        let mut job = job();
        Strategy.prepare_for_create(&ctx(), &mut job);
        assert_eq!(job.status, Some(JobStatus::default()));
        assert_eq!(job.metadata.generation, Some(1));
        let labels = job.spec.template.metadata.unwrap().labels.unwrap();
        assert_eq!(labels[CONTROLLER_UID_LABEL], "u1");
        assert_eq!(labels[JOB_NAME_LABEL], "j");
    }

    #[test]
    fn prepare_for_update_keeps_status_and_bumps_generation_on_spec() {
        let old = job();
        let mut touched = old.clone();
        touched.status = None;
        Strategy.prepare_for_update(&ctx(), &mut touched, &old);
        assert_eq!(touched.status, old.status);
        assert_eq!(touched.metadata.generation, Some(4));

        let mut wider = old.clone();
        wider.spec.parallelism = Some(3);
        Strategy.prepare_for_update(&ctx(), &mut wider, &old);
        assert_eq!(wider.metadata.generation, Some(5));
    }

    /// `validationOptionsForJob` (strategy.go:175-207).
    #[test]
    fn validation_options_follow_the_old_job() {
        assert!(validation_options_for_job(None).require_prefixed_labels);

        let mut old = job();
        old.spec.suspend = Some(true);
        old.status = Some(JobStatus::default());
        let opts = validation_options_for_job(Some(&old));
        assert!(opts.allow_mutable_scheduling_directives);
        assert!(opts.require_prefixed_labels);

        // Started once: no longer mutable.
        old.status.as_mut().unwrap().start_time = Some(chrono::Utc::now());
        assert!(!validation_options_for_job(Some(&old)).allow_mutable_scheduling_directives);

        // An old Job without the prefixed labels is not failed for lacking them.
        let labels = old
            .spec
            .template
            .metadata
            .as_mut()
            .unwrap()
            .labels
            .as_mut()
            .unwrap();
        labels.remove(JOB_NAME_LABEL);
        assert!(!validation_options_for_job(Some(&old)).require_prefixed_labels);
    }

    /// `WarningsForJobSpec` (pkg/api/job/warnings.go:35-51).
    #[test]
    fn a_huge_indexed_job_warns() {
        let mut job = job();
        job.spec.completion_mode = Some("Indexed".into());
        job.spec.completions = Some(COMPLETIONS_SOFT_LIMIT + 1);
        job.spec.parallelism = Some(PARALLELISM_SOFT_LIMIT_FOR_UNLIMITED_COMPLETIONS + 1);
        assert_eq!(warnings_for_job_spec("spec", &job.spec).len(), 1);
        job.spec.parallelism = Some(PARALLELISM_SOFT_LIMIT_FOR_UNLIMITED_COMPLETIONS);
        assert!(warnings_for_job_spec("spec", &job.spec).is_empty());
    }

    /// `WarningsOnUpdate` (strategy.go:308-316) compares plain int64
    /// generations, so an unset generation equals `Some(0)`.
    #[test]
    fn warnings_on_update_treats_absent_generation_as_zero() {
        let mut huge = job();
        huge.spec.completion_mode = Some("Indexed".into());
        huge.spec.completions = Some(COMPLETIONS_SOFT_LIMIT + 1);
        huge.spec.parallelism = Some(PARALLELISM_SOFT_LIMIT_FOR_UNLIMITED_COMPLETIONS + 1);
        let (mut new, mut old) = (huge.clone(), huge);
        new.metadata.generation = None;
        old.metadata.generation = Some(0);
        assert!(Strategy.warnings_on_update(&ctx(), &new, &old).is_empty());
        old.metadata.generation = Some(1);
        assert_eq!(Strategy.warnings_on_update(&ctx(), &new, &old).len(), 1);
    }

    #[test]
    fn status_prepare_for_update_keeps_spec() {
        let old = job();
        let mut new = old.clone();
        new.spec.parallelism = Some(9);
        new.status = Some(JobStatus {
            failed: Some(3),
            ..JobStatus::default()
        });
        StatusStrategy.prepare_for_update(&ctx(), &mut new, &old);
        assert_eq!(new.spec.parallelism, old.spec.parallelism);
        assert_eq!(new.status.unwrap().failed, Some(3));
    }
}
