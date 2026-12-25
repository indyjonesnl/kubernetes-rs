//! Unit tests of `src/commands/replace.rs`.

/// `ReplaceOptions.Validate` (replace.go:218-230).
mod replace_options {
    use kubernetes_rs_kubectl::commands::replace::{validate_options, ReplaceOptions};
    use std::time::Duration;

    fn opts(force: bool, dry_run: &str, timeout: Duration) -> ReplaceOptions {
        ReplaceOptions {
            dry_run: dry_run.into(),
            force,
            timeout,
            ..Default::default()
        }
    }

    #[test]
    fn replace_query_carries_field_manager_and_server_dry_run() {
        use kubernetes_rs_kubectl::commands::replace::replace_query;
        assert_eq!(
            replace_query(&opts(false, "none", Duration::ZERO)),
            "?fieldManager=kubectl-replace"
        );
        let mut o = opts(false, "server", Duration::ZERO);
        o.field_manager = "me".into();
        assert_eq!(replace_query(&o), "?fieldManager=me&dryRun=All");
    }

    #[test]
    fn timeout_requires_force() {
        assert_eq!(
            validate_options(&opts(false, "none", Duration::from_secs(5))).unwrap_err(),
            "--timeout must have --force specified"
        );
        assert!(validate_options(&opts(true, "none", Duration::from_secs(5))).is_ok());
    }

    /// `o.DeleteOptions.Timeout != 0`: `--timeout=0s` without --force is valid.
    #[test]
    fn zero_timeout_without_force_is_valid() {
        assert!(validate_options(&opts(false, "none", Duration::ZERO)).is_ok());
    }

    #[test]
    fn force_rejects_dry_run() {
        assert_eq!(
            validate_options(&opts(true, "client", Duration::ZERO)).unwrap_err(),
            "--dry-run can not be used when --force is set"
        );
    }

    #[test]
    fn invalid_dry_run_is_rejected() {
        assert!(validate_options(&opts(false, "bogus", Duration::ZERO)).is_err());
        assert!(validate_options(&opts(false, "server", Duration::ZERO)).is_ok());
    }
}

/// `resource.Builder.Flatten()` (`parse_objects`).
mod flatten {
    use kubernetes_rs_kubectl::manifest::parse_objects;

    #[test]
    fn list_items_are_flattened() {
        let objs = parse_objects(
            "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Pod\n  metadata: {name: a}\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: b}\n---\napiVersion: v1\nkind: Pod\nmetadata: {name: c}\n",
        )
        .unwrap();
        let names: Vec<_> = objs
            .iter()
            .map(|o| o["metadata"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["a", "b", "c"]);
    }

    #[test]
    fn typed_list_items_inherit_kind() {
        let objs = parse_objects("apiVersion: v1\nkind: PodList\nitems:\n- metadata: {name: a}\n")
            .unwrap();
        assert_eq!(objs[0]["kind"], "Pod");
        assert_eq!(objs[0]["apiVersion"], "v1");
    }

    #[test]
    fn empty_documents_are_skipped() {
        assert!(parse_objects("---\n---\n").unwrap().is_empty());
    }
}
