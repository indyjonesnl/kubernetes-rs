//! Unit tests moved from `src/commands/apply.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use kubernetes_rs_client::http::ApiClient;
    pub use kubernetes_rs_kubectl::discovery::RestMapper;
    pub use kubernetes_rs_kubectl::types::ApplyCommands;
    pub use serde_json::{json, Value};
    pub use std::fs;
    pub use std::path::Path;
    pub use walkdir::WalkDir;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::apply::*;
    use std::fs;
    use tempfile::TempDir;

    // ---- Test 1: Multiple files ----
    #[test]
    fn test_collect_files_multiple() {
        let dir = TempDir::new().unwrap();
        let f1 = dir.path().join("a.yaml");
        let f2 = dir.path().join("b.yaml");
        fs::write(&f1, "kind: Pod").unwrap();
        fs::write(&f2, "kind: Service").unwrap();

        let inputs = vec![
            f1.to_string_lossy().to_string(),
            f2.to_string_lossy().to_string(),
        ];
        let files = collect_files(&inputs, false).unwrap();
        assert_eq!(files.len(), 2);
        assert!(files[0].ends_with("a.yaml"));
        assert!(files[1].ends_with("b.yaml"));
    }

    // ---- Test 2: Directory apply (non-recursive) ----
    #[test]
    fn test_collect_files_directory() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("a.yaml"), "kind: Pod").unwrap();
        fs::write(dir.path().join("b.yml"), "kind: Service").unwrap();
        fs::write(dir.path().join("c.json"), "{}").unwrap();
        fs::write(dir.path().join("d.txt"), "ignore").unwrap();

        let inputs = vec![dir.path().to_string_lossy().to_string()];
        let files = collect_files(&inputs, false).unwrap();
        assert_eq!(
            files.len(),
            3,
            "should include .yaml, .yml, .json but not .txt"
        );
        // Verify .txt was excluded
        assert!(!files.iter().any(|f| f.ends_with(".txt")));
    }

    // ---- Test 3: Recursive directory ----
    #[test]
    fn test_collect_files_recursive() {
        let dir = TempDir::new().unwrap();
        let subdir = dir.path().join("sub");
        fs::create_dir(&subdir).unwrap();
        fs::write(dir.path().join("top.yaml"), "kind: Pod").unwrap();
        fs::write(subdir.join("nested.yaml"), "kind: Service").unwrap();
        fs::write(subdir.join("skip.txt"), "not a manifest").unwrap();

        // Non-recursive should only find top-level files.
        let files_no_recurse =
            collect_files(&[dir.path().to_string_lossy().to_string()], false).unwrap();
        assert_eq!(files_no_recurse.len(), 1);

        // Recursive should find both.
        let files_recurse =
            collect_files(&[dir.path().to_string_lossy().to_string()], true).unwrap();
        assert_eq!(files_recurse.len(), 2);
    }

    // ---- Test 4: Field manager query string ----
    #[test]
    fn test_build_query_string_field_manager() {
        let options = ApplyOptions {
            server_side: true,
            field_manager: "my-manager".to_string(),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldManager=my-manager"), "qs = {}", qs);
    }

    #[test]
    fn test_build_query_string_field_manager_with_force() {
        let options = ApplyOptions {
            server_side: true,
            force_conflicts: true,
            field_manager: "my-manager".to_string(),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldManager=my-manager"));
        assert!(qs.contains("force=true"));
    }

    // ---- Test 5: Output format label ----
    #[test]
    fn test_apply_result_resource_label_core() {
        let r = ApplyResult {
            kind: "Pod".to_string(),
            api_group: "".to_string(),
            name: "nginx".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        assert_eq!(r.resource_label(), "pod/nginx");
    }

    #[test]
    fn test_apply_result_resource_label_apps() {
        let r = ApplyResult {
            kind: "Deployment".to_string(),
            api_group: "apps".to_string(),
            name: "web".to_string(),
            action: ApplyAction::Configured,
            response: json!({}),
        };
        assert_eq!(r.resource_label(), "deployment.apps/web");
    }

    // ---- Test 6: Validate flag query string ----
    #[test]
    fn test_build_query_string_validate_strict() {
        let options = ApplyOptions {
            validate: Some("strict".to_string()),
            recorder: Default::default(),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Strict"), "qs = {}", qs);
    }

    #[test]
    fn test_build_query_string_validate_warn() {
        let options = ApplyOptions {
            validate: Some("warn".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Warn"));
    }

    #[test]
    fn test_build_query_string_validate_true() {
        let options = ApplyOptions {
            validate: Some("true".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Strict"));
    }

    #[test]
    fn test_build_query_string_validate_false() {
        let options = ApplyOptions {
            validate: Some("false".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Ignore"));
    }

    // ---- Test 7: last-applied-configuration annotation ----
    #[test]
    fn test_set_last_applied_annotation() {
        let mut val = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "test-cm"
            },
            "data": {
                "key": "value"
            }
        });

        set_last_applied_annotation(&mut val);

        let ann = val["metadata"]["annotations"][LAST_APPLIED_ANNOTATION]
            .as_str()
            .expect("annotation should be set");
        // The annotation should be valid JSON.
        let parsed: Value = serde_json::from_str(ann).expect("annotation should be valid JSON");
        // It should contain the resource data.
        assert_eq!(parsed["kind"], "ConfigMap");
        assert_eq!(parsed["data"]["key"], "value");
        // The annotation value itself should NOT contain the annotation (no recursion).
        assert!(
            parsed
                .get("metadata")
                .and_then(|m| m.get("annotations"))
                .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
                .is_none(),
            "annotation should not recursively contain itself"
        );
    }

    #[test]
    fn test_set_last_applied_annotation_idempotent() {
        let mut val = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "test-cm",
                "annotations": {
                    LAST_APPLIED_ANNOTATION: "old-value"
                }
            },
            "data": { "key": "value" }
        });

        set_last_applied_annotation(&mut val);

        let ann = val["metadata"]["annotations"][LAST_APPLIED_ANNOTATION]
            .as_str()
            .unwrap();
        let parsed: Value = serde_json::from_str(ann).unwrap();
        // Should reflect the current config, not the old annotation value.
        assert_eq!(parsed["data"]["key"], "value");
    }

    // ---- Existing tests ----

    #[test]
    fn test_resolve_api_path_pods() {
        let path = resolve_api_path("pod", "nginx", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/pods/nginx");
    }

    #[test]
    fn test_resolve_api_path_deployments() {
        let path = resolve_api_path("deployment", "web", "production").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/production/deployments/web");
    }

    #[test]
    fn test_resolve_api_path_clusterrole() {
        let path = resolve_api_path("clusterrole", "admin", "default").unwrap();
        assert_eq!(
            path,
            "/apis/rbac.authorization.k8s.io/v1/clusterroles/admin"
        );
    }

    #[test]
    fn test_resolve_api_path_unsupported() {
        let result = resolve_api_path("foobar", "test", "default");
        assert!(result.is_err());
    }

    #[test]
    fn test_last_applied_annotation_key() {
        assert_eq!(
            LAST_APPLIED_ANNOTATION,
            "kubectl.kubernetes.io/last-applied-configuration"
        );
    }

    // ---- Test: is_manifest_file ----
    #[test]
    fn test_is_manifest_file() {
        assert!(is_manifest_file(Path::new("foo.yaml")));
        assert!(is_manifest_file(Path::new("bar.yml")));
        assert!(is_manifest_file(Path::new("baz.json")));
        assert!(!is_manifest_file(Path::new("readme.txt")));
        assert!(!is_manifest_file(Path::new("Makefile")));
    }

    // ---- Test: default ApplyOptions ----
    #[test]
    fn test_apply_options_default() {
        let opts = ApplyOptions::default();
        assert_eq!(opts.field_manager, "kubectl-client-side-apply");
        assert!(!opts.server_side);
        assert!(!opts.recursive);
        assert!(opts.output.is_none());
        assert!(opts.validate.is_none());
    }

    // ---- Test: empty query string when no options ----
    #[test]
    fn test_build_query_string_empty() {
        let options = ApplyOptions::default();
        let qs = build_query_string(&options);
        assert_eq!(qs, "");
    }

    // ---- Test: stdin token ----
    #[test]
    fn test_collect_files_stdin() {
        let inputs = vec!["-".to_string()];
        let files = collect_files(&inputs, false).unwrap();
        assert_eq!(files, vec!["-"]);
    }

    // ---- Test: nonexistent path ----
    #[test]
    fn test_collect_files_nonexistent() {
        let result = collect_files(&["/nonexistent/path/xyz".to_string()], false);
        assert!(result.is_err());
    }

    // ---- Test: dry run server query ----
    #[test]
    fn test_build_query_string_dry_run_server() {
        let options = ApplyOptions {
            dry_run: Some("server".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("dryRun=All"));
    }

    #[test]
    fn test_build_query_string_dry_run_client() {
        let options = ApplyOptions {
            dry_run: Some("client".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(!qs.contains("dryRun"));
    }

    #[test]
    fn test_build_query_string_dry_run_none() {
        let options = ApplyOptions {
            dry_run: Some("none".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(!qs.contains("dryRun"));
    }

    #[test]
    fn test_build_query_string_combined() {
        let options = ApplyOptions {
            server_side: true,
            force_conflicts: true,
            field_manager: "test-mgr".to_string(),
            dry_run: Some("server".to_string()),
            validate: Some("strict".to_string()),
            recorder: Default::default(),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.starts_with("?"));
        assert!(qs.contains("dryRun=All"));
        assert!(qs.contains("fieldManager=test-mgr"));
        assert!(qs.contains("force=true"));
        assert!(qs.contains("fieldValidation=Strict"));
    }

    #[test]
    fn test_build_query_string_validate_ignore() {
        let options = ApplyOptions {
            validate: Some("ignore".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Ignore"));
    }

    #[test]
    fn test_build_query_string_validate_warn_capitalized() {
        let options = ApplyOptions {
            validate: Some("Warn".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Warn"));
    }

    #[test]
    fn test_build_query_string_validate_strict_capitalized() {
        let options = ApplyOptions {
            validate: Some("Strict".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=Strict"));
    }

    #[test]
    fn test_build_query_string_validate_unknown() {
        let options = ApplyOptions {
            validate: Some("custom".to_string()),
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldValidation=custom"));
    }

    #[test]
    fn test_strip_last_applied_removes_annotation() {
        let val = json!({
            "metadata": {
                "name": "test",
                "annotations": {
                    LAST_APPLIED_ANNOTATION: "old-config",
                    "other": "keep"
                }
            }
        });
        let clean = strip_last_applied(&val);
        let annotations = clean["metadata"]["annotations"].as_object().unwrap();
        assert!(!annotations.contains_key(LAST_APPLIED_ANNOTATION));
        assert_eq!(annotations["other"], "keep");
    }

    #[test]
    fn test_strip_last_applied_removes_empty_annotations() {
        let val = json!({
            "metadata": {
                "name": "test",
                "annotations": {
                    LAST_APPLIED_ANNOTATION: "old-config"
                }
            }
        });
        let clean = strip_last_applied(&val);
        assert!(clean["metadata"].get("annotations").is_none());
    }

    #[test]
    fn test_strip_last_applied_no_annotations() {
        let val = json!({
            "metadata": {
                "name": "test"
            }
        });
        let clean = strip_last_applied(&val);
        assert_eq!(clean["metadata"]["name"], "test");
    }

    #[test]
    fn test_format_output_default_created() {
        let result = ApplyResult {
            kind: "Pod".to_string(),
            api_group: "".to_string(),
            name: "nginx".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        let options = ApplyOptions::default();
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_format_output_default_configured() {
        let result = ApplyResult {
            kind: "Deployment".to_string(),
            api_group: "apps".to_string(),
            name: "web".to_string(),
            action: ApplyAction::Configured,
            response: json!({}),
        };
        let options = ApplyOptions::default();
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_format_output_json() {
        let result = ApplyResult {
            kind: "Pod".to_string(),
            api_group: "".to_string(),
            name: "test".to_string(),
            action: ApplyAction::Created,
            response: json!({"kind": "Pod", "metadata": {"name": "test"}}),
        };
        let options = ApplyOptions {
            output: Some("json".to_string()),
            ..Default::default()
        };
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_format_output_yaml() {
        let result = ApplyResult {
            kind: "Pod".to_string(),
            api_group: "".to_string(),
            name: "test".to_string(),
            action: ApplyAction::Created,
            response: json!({"kind": "Pod"}),
        };
        let options = ApplyOptions {
            output: Some("yaml".to_string()),
            ..Default::default()
        };
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_format_output_name() {
        let result = ApplyResult {
            kind: "Service".to_string(),
            api_group: "".to_string(),
            name: "frontend".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        let options = ApplyOptions {
            output: Some("name".to_string()),
            ..Default::default()
        };
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_apply_action_eq() {
        assert_eq!(ApplyAction::Created, ApplyAction::Created);
        assert_eq!(ApplyAction::Configured, ApplyAction::Configured);
        assert_ne!(ApplyAction::Created, ApplyAction::Configured);
    }

    #[test]
    fn test_resource_label_rbac() {
        let r = ApplyResult {
            kind: "ClusterRole".to_string(),
            api_group: "rbac.authorization.k8s.io".to_string(),
            name: "admin".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        assert_eq!(
            r.resource_label(),
            "clusterrole.rbac.authorization.k8s.io/admin"
        );
    }

    #[test]
    fn test_resource_label_namespace() {
        let r = ApplyResult {
            kind: "Namespace".to_string(),
            api_group: "".to_string(),
            name: "test-ns".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        assert_eq!(r.resource_label(), "namespace/test-ns");
    }

    #[test]
    fn test_resolve_api_path_services() {
        let path = resolve_api_path("svc", "my-svc", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/services/my-svc");
    }

    #[test]
    fn test_resolve_api_path_statefulsets() {
        let path = resolve_api_path("sts", "my-sts", "default").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/statefulsets/my-sts");
    }

    #[test]
    fn test_resolve_api_path_daemonsets() {
        let path = resolve_api_path("ds", "my-ds", "default").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/daemonsets/my-ds");
    }

    #[test]
    fn test_resolve_api_path_configmaps() {
        let path = resolve_api_path("cm", "my-cm", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/configmaps/my-cm");
    }

    #[test]
    fn test_resolve_api_path_secrets() {
        let path = resolve_api_path("secrets", "my-secret", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/secrets/my-secret");
    }

    #[test]
    fn test_resolve_api_path_serviceaccounts() {
        let path = resolve_api_path("sa", "my-sa", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/serviceaccounts/my-sa");
    }

    #[test]
    fn test_resolve_api_path_jobs() {
        let path = resolve_api_path("jobs", "my-job", "default").unwrap();
        assert_eq!(path, "/apis/batch/v1/namespaces/default/jobs/my-job");
    }

    #[test]
    fn test_resolve_api_path_cronjobs() {
        let path = resolve_api_path("cj", "my-cj", "default").unwrap();
        assert_eq!(path, "/apis/batch/v1/namespaces/default/cronjobs/my-cj");
    }

    #[test]
    fn test_resolve_api_path_roles() {
        let path = resolve_api_path("roles", "my-role", "default").unwrap();
        assert_eq!(
            path,
            "/apis/rbac.authorization.k8s.io/v1/namespaces/default/roles/my-role"
        );
    }

    #[test]
    fn test_resolve_api_path_rolebindings() {
        let path = resolve_api_path("rolebindings", "my-rb", "default").unwrap();
        assert_eq!(
            path,
            "/apis/rbac.authorization.k8s.io/v1/namespaces/default/rolebindings/my-rb"
        );
    }

    #[test]
    fn test_resolve_api_path_clusterrolebindings() {
        let path = resolve_api_path("clusterrolebindings", "my-crb", "default").unwrap();
        assert_eq!(
            path,
            "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/my-crb"
        );
    }

    #[test]
    fn test_resolve_api_path_namespaces() {
        let path = resolve_api_path("ns", "test-ns", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/test-ns");
    }

    #[test]
    fn test_resolve_api_path_nodes() {
        let path = resolve_api_path("nodes", "node-1", "default").unwrap();
        assert_eq!(path, "/api/v1/nodes/node-1");
    }

    #[test]
    fn test_is_manifest_file_no_extension() {
        assert!(!is_manifest_file(Path::new("Dockerfile")));
    }

    #[test]
    fn test_is_manifest_file_hidden_yaml() {
        assert!(is_manifest_file(Path::new(".hidden.yaml")));
    }

    #[test]
    fn test_collect_files_empty_input() {
        let result = collect_files(&[], false).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_set_last_applied_annotation_creates_metadata() {
        let mut val = json!({
            "kind": "ConfigMap",
            "metadata": {}
        });
        set_last_applied_annotation(&mut val);
        assert!(val["metadata"]["annotations"][LAST_APPLIED_ANNOTATION].is_string());
    }

    #[test]
    fn test_build_query_string_no_server_side() {
        let options = ApplyOptions {
            server_side: false,
            force: true,
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(!qs.contains("fieldManager"));
        assert!(!qs.contains("force"));
    }

    #[test]
    fn test_apply_options_custom() {
        let opts = ApplyOptions {
            files: vec!["test.yaml".to_string()],
            namespace: Some("prod".to_string()),
            dry_run: Some("server".to_string()),
            server_side: true,
            force: true,
            force_conflicts: false,
            recursive: true,
            field_manager: "custom-manager".to_string(),
            subresource: String::new(),
            output: Some("json".to_string()),
            validate: Some("strict".to_string()),
            recorder: Default::default(),
            ..Default::default()
        };
        assert_eq!(opts.files.len(), 1);
        assert_eq!(opts.namespace, Some("prod".to_string()));
        assert!(opts.server_side);
        assert!(opts.force);
        assert!(opts.recursive);
        assert_eq!(opts.field_manager, "custom-manager");
    }

    // --- 21 additional tests below ---

    #[test]
    fn test_resolve_api_path_pod_alias_po() {
        let path = resolve_api_path("po", "my-pod", "default").unwrap();
        assert_eq!(path, "/api/v1/namespaces/default/pods/my-pod");
    }

    #[test]
    fn test_resolve_api_path_deploy_alias() {
        let path = resolve_api_path("deploy", "web", "default").unwrap();
        assert_eq!(path, "/apis/apps/v1/namespaces/default/deployments/web");
    }

    #[test]
    fn test_resolve_api_path_ingress() {
        // ingress is not supported in resolve_api_path
        let result = resolve_api_path("ingress", "my-ing", "default");
        assert!(result.is_err());
    }

    #[test]
    fn test_is_manifest_file_uppercase() {
        // The function only matches lowercase extensions
        assert!(!is_manifest_file(Path::new("FILE.YAML")));
    }

    #[test]
    fn test_is_manifest_file_json() {
        assert!(is_manifest_file(Path::new("config.json")));
    }

    #[test]
    fn test_is_manifest_file_yml() {
        assert!(is_manifest_file(Path::new("deploy.yml")));
    }

    #[test]
    fn test_strip_last_applied_preserves_other_fields() {
        let val = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "test",
                "labels": {"app": "web"},
                "annotations": {
                    LAST_APPLIED_ANNOTATION: "old",
                    "other-ann": "keep-me"
                }
            },
            "spec": {"containers": []}
        });
        let clean = strip_last_applied(&val);
        assert_eq!(clean["apiVersion"], "v1");
        assert_eq!(clean["kind"], "Pod");
        assert_eq!(clean["metadata"]["labels"]["app"], "web");
        assert_eq!(clean["metadata"]["annotations"]["other-ann"], "keep-me");
    }

    #[test]
    fn test_strip_last_applied_no_metadata() {
        let val = json!({"kind": "Pod"});
        let clean = strip_last_applied(&val);
        assert_eq!(clean["kind"], "Pod");
    }

    #[test]
    fn test_set_last_applied_annotation_preserves_existing_annotations() {
        let mut val = json!({
            "kind": "ConfigMap",
            "metadata": {
                "name": "test",
                "annotations": {
                    "custom/annotation": "keep"
                }
            }
        });
        set_last_applied_annotation(&mut val);
        assert_eq!(val["metadata"]["annotations"]["custom/annotation"], "keep");
        assert!(val["metadata"]["annotations"][LAST_APPLIED_ANNOTATION].is_string());
    }

    #[test]
    fn test_format_output_configured_action() {
        let result = ApplyResult {
            kind: "ConfigMap".to_string(),
            api_group: "".to_string(),
            name: "my-cm".to_string(),
            action: ApplyAction::Configured,
            response: json!({}),
        };
        let options = ApplyOptions::default();
        // Should not panic
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_format_output_name_output() {
        let result = ApplyResult {
            kind: "Deployment".to_string(),
            api_group: "apps".to_string(),
            name: "web".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        let options = ApplyOptions {
            output: Some("name".to_string()),
            ..Default::default()
        };
        format_output(&result, &options).unwrap();
    }

    #[test]
    fn test_resource_label_batch() {
        let r = ApplyResult {
            kind: "Job".to_string(),
            api_group: "batch".to_string(),
            name: "my-job".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        assert_eq!(r.resource_label(), "job.batch/my-job");
    }

    #[test]
    fn test_resource_label_core_service() {
        let r = ApplyResult {
            kind: "Service".to_string(),
            api_group: "".to_string(),
            name: "frontend".to_string(),
            action: ApplyAction::Created,
            response: json!({}),
        };
        assert_eq!(r.resource_label(), "service/frontend");
    }

    #[test]
    fn test_apply_options_default_field_manager() {
        let opts = ApplyOptions::default();
        assert_eq!(opts.field_manager, "kubectl-client-side-apply");
    }

    #[test]
    fn test_apply_options_default_force_false() {
        let opts = ApplyOptions::default();
        assert!(!opts.force);
    }

    #[test]
    fn test_apply_options_default_dry_run_none() {
        let opts = ApplyOptions::default();
        assert!(opts.dry_run.is_none());
    }

    #[test]
    fn test_collect_files_single_file() {
        let dir = TempDir::new().unwrap();
        let f = dir.path().join("pod.yaml");
        fs::write(&f, "kind: Pod").unwrap();
        let inputs = vec![f.to_string_lossy().to_string()];
        let files = collect_files(&inputs, false).unwrap();
        assert_eq!(files.len(), 1);
    }

    #[test]
    fn test_collect_files_directory_excludes_subdirs_nonrecursive() {
        let dir = TempDir::new().unwrap();
        let subdir = dir.path().join("subdir");
        fs::create_dir(&subdir).unwrap();
        fs::write(dir.path().join("top.yaml"), "kind: Pod").unwrap();
        fs::write(subdir.join("sub.yaml"), "kind: Service").unwrap();
        let inputs = vec![dir.path().to_string_lossy().to_string()];
        let files = collect_files(&inputs, false).unwrap();
        assert_eq!(files.len(), 1);
    }

    #[test]
    fn test_build_query_string_server_side_default_manager() {
        let options = ApplyOptions {
            server_side: true,
            ..Default::default()
        };
        let qs = build_query_string(&options);
        assert!(qs.contains("fieldManager=kubectl-client-side-apply"));
    }

    #[test]
    fn test_resolve_api_path_secret_alias() {
        let path = resolve_api_path("secret", "my-secret", "ns1").unwrap();
        assert_eq!(path, "/api/v1/namespaces/ns1/secrets/my-secret");
    }

    /// Replaced test_has_metadata_trait_pod: the typed HasMetadata machinery is
    /// gone. This test covers the equivalent behavior in the new Value-based
    /// apply path: set_last_applied_annotation operates on a pod-shaped JSON
    /// Value and preserves all metadata fields while injecting the annotation.
    #[test]
    fn test_set_last_applied_annotation_on_pod_shaped_value() {
        let mut val = json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "test",
                "namespace": "default"
            },
            "spec": {"containers": []}
        });
        set_last_applied_annotation(&mut val);

        // The annotation must be present and valid JSON.
        let ann = val["metadata"]["annotations"][LAST_APPLIED_ANNOTATION]
            .as_str()
            .expect("annotation must be set on pod-shaped value");
        let parsed: Value = serde_json::from_str(ann).expect("annotation must be valid JSON");

        // The stored config must reflect the original resource.
        assert_eq!(parsed["kind"], "Pod");
        assert_eq!(parsed["metadata"]["name"], "test");
        // The annotation must NOT recursively contain itself.
        assert!(
            parsed
                .pointer("/metadata/annotations/kubectl.kubernetes.io~1last-applied-configuration")
                .is_none(),
            "annotation must not self-reference"
        );
    }

    #[test]
    fn plan_set_last_applied_follows_upstream() {
        use serde_json::json;
        let file = json!({"kind": "ConfigMap", "metadata": {"name": "c"}, "data": {"a": "1"}});
        let ann = serde_json::to_string(&file).unwrap();
        let live_with =
            json!({"metadata": {"name": "c", "annotations": {LAST_APPLIED_ANNOTATION: ann}}});
        let live_without = json!({"metadata": {"name": "c"}});
        // same config: no change
        assert_eq!(
            plan_set_last_applied(&live_with, &file, false, "c").unwrap(),
            SetLastAppliedPlan::NoChange
        );
        // missing annotation without --create-annotation
        assert_eq!(
            plan_set_last_applied(&live_without, &file, false, "c").unwrap_err().to_string(),
            "no last-applied-configuration annotation found on resource: c, to create the annotation, run the command with --create-annotation"
        );
        // missing annotation with --create-annotation: patch
        let SetLastAppliedPlan::Patch(p) =
            plan_set_last_applied(&live_without, &file, true, "c").unwrap()
        else {
            panic!("expected patch")
        };
        assert_eq!(p["metadata"]["annotations"][LAST_APPLIED_ANNOTATION], ann);
        // changed config: patch
        let changed = json!({"kind": "ConfigMap", "metadata": {"name": "c"}, "data": {"a": "2"}});
        assert!(matches!(
            plan_set_last_applied(&live_with, &changed, false, "c").unwrap(),
            SetLastAppliedPlan::Patch(_)
        ));
    }

    #[test]
    fn strip_comments_compares_yaml_annotation_with_json() {
        // StripComments (helpers.go:849): YAML with comments == its JSON.
        assert_eq!(
            strip_comments("# c\nb: 2\na: 1 # trailing\n"),
            strip_comments("{\"a\":1,\"b\":2}")
        );
        // ManualStrip fallback drops full-line comments on unparsable input.
        assert_eq!(strip_comments("# x\n: : [\n"), ": : [\n");
    }

    #[test]
    fn plan_no_change_when_annotation_is_commented_yaml() {
        use serde_json::json;
        let file = json!({"kind": "ConfigMap", "metadata": {"name": "c"}});
        let live = json!({"metadata": {"annotations": {LAST_APPLIED_ANNOTATION:
            "# comment\nkind: ConfigMap\nmetadata:\n  name: c\n"}}});
        assert_eq!(
            plan_set_last_applied(&live, &file, false, "c").unwrap(),
            SetLastAppliedPlan::NoChange
        );
    }

    #[test]
    fn get_apply_patch_is_merge_patch_of_unstripped_json() {
        use serde_json::json;
        // GetApplyPatch does not strip an existing annotation from the file.
        let file = json!({"kind": "Pod", "metadata": {"name": "p", "annotations": {"a": "b"}}});
        let (patch, diff) = get_apply_patch(&file).unwrap();
        assert_eq!(diff, serde_json::to_string(&file).unwrap());
        assert_eq!(
            patch,
            json!({"metadata": {"annotations": {LAST_APPLIED_ANNOTATION: diff}}})
        );
    }

    #[test]
    fn namespace_defaulted_and_enforced() {
        use serde_json::json;
        let mut o = json!({"kind": "Pod", "metadata": {"name": "p"}});
        assert_eq!(
            default_and_require_namespace(&mut o, true, "ns1", true).unwrap(),
            Some("ns1".to_string())
        );
        assert_eq!(o["metadata"]["namespace"], "ns1");
        let mut o = json!({"kind": "Pod", "metadata": {"name": "p", "namespace": "other"}});
        let err = default_and_require_namespace(&mut o, true, "ns1", true).unwrap_err();
        assert_eq!(
            err.to_string(),
            "the namespace from the provided object \"other\" does not match the namespace \"ns1\". You must pass '--namespace=other' to perform this operation."
        );
        // not enforced: the manifest namespace wins
        assert_eq!(
            default_and_require_namespace(&mut o, true, "ns1", false).unwrap(),
            Some("other".to_string())
        );
        // cluster-scoped: untouched
        let mut o = json!({"kind": "Node", "metadata": {"name": "n"}});
        assert_eq!(
            default_and_require_namespace(&mut o, false, "ns1", true).unwrap(),
            None
        );
        assert!(o["metadata"].get("namespace").is_none());
    }

    #[test]
    fn flatten_expands_lists() {
        use serde_json::json;
        let out = flatten_lists(vec![
            json!({"kind": "List", "items": [{"kind": "Pod"}, {"kind": "Service"}]}),
            json!({"kind": "Node"}),
        ]);
        assert_eq!(out.len(), 3);
        assert_eq!(out[1]["kind"], "Service");
    }

    #[test]
    fn merge_patch_deletes_and_nests() {
        use serde_json::json;
        assert_eq!(
            create_merge_patch(
                &json!({"a": 1, "b": {"c": 1}}),
                &json!({"b": {"c": 2}, "d": 3})
            ),
            json!({"a": null, "b": {"c": 2}, "d": 3})
        );
    }
}

/// `ApplyOptions.Validate` (apply.go:391-424).
mod apply_validate {
    use kubernetes_rs_kubectl::commands::apply::{validate_options, ApplyOptions};

    #[test]
    fn force_conflicts_requires_server_side() {
        let o = ApplyOptions {
            force_conflicts: true,
            ..Default::default()
        };
        assert_eq!(
            validate_options(&o).unwrap_err(),
            "--force-conflicts only works with --server-side"
        );
    }

    #[test]
    fn force_conflicts_with_server_side_is_fine() {
        let o = ApplyOptions {
            force_conflicts: true,
            server_side: true,
            ..Default::default()
        };
        assert!(validate_options(&o).is_ok());
    }

    #[test]
    fn force_is_rejected_with_server_side_and_server_dry_run() {
        let ss = ApplyOptions {
            force: true,
            server_side: true,
            ..Default::default()
        };
        assert_eq!(
            validate_options(&ss).unwrap_err(),
            "--force cannot be used with --server-side"
        );
        let dr = ApplyOptions {
            force: true,
            dry_run: Some("server".into()),
            ..Default::default()
        };
        assert_eq!(
            validate_options(&dr).unwrap_err(),
            "--dry-run=server cannot be used with --force"
        );
    }

    #[test]
    fn client_dry_run_is_rejected_with_server_side() {
        for v in ["client", "true"] {
            let o = ApplyOptions {
                server_side: true,
                dry_run: Some(v.into()),
                ..Default::default()
            };
            assert_eq!(
                validate_options(&o).unwrap_err(),
                "--dry-run=client doesn't work with --server-side (did you mean --dry-run=server instead?)"
            );
        }
        let ok = ApplyOptions {
            server_side: true,
            dry_run: Some("server".into()),
            ..Default::default()
        };
        assert!(validate_options(&ok).is_ok());
    }

    #[test]
    fn resolve_gvk_distinguishes_groups_sharing_a_kind() {
        use kubernetes_rs_kubectl::discovery::{ResourceMapping, RestMapper};
        let m = |group: &str, version: &str, plural: &str| ResourceMapping {
            group: group.into(),
            version: version.into(),
            kind: "Event".into(),
            plural: plural.into(),
            singular: "event".into(),
            namespaced: true,
            verbs: vec![],
            short_names: vec![],
        };
        let mapper = RestMapper::new(vec![
            m("", "v1", "events"),
            m("events.k8s.io", "v1", "events"),
        ]);
        // Kind-only lookup picks the core group; GVK lookup must not.
        assert_eq!(mapper.resolve("Event").unwrap().group, "");
        let g = mapper.resolve_gvk("events.k8s.io/v1", "Event").unwrap();
        assert_eq!(
            (g.group.as_str(), g.version.as_str()),
            ("events.k8s.io", "v1")
        );
        let c = mapper.resolve_gvk("v1", "Event").unwrap();
        assert_eq!(c.group, "");
        assert!(mapper.resolve_gvk("other.io/v1", "Event").is_none());
    }
}
