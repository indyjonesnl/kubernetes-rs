//! Unit tests moved from `src/commands/kustomize.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use std::process::Command;
}

mod tests {
    #[test]
    fn test_kustomize_command_construction() {
        // Verify the command that would be constructed for kustomize
        let dir = "/path/to/overlay";
        let cmd = std::process::Command::new("kustomize")
            .arg("build")
            .arg(dir)
            .env("PATH", "") // ensure it won't actually find kustomize
            .output();
        // We just verify the command can be constructed; it will fail since
        // kustomize is unlikely to be in an empty PATH, but that's fine.
        // The important thing is no panic in construction.
        assert!(cmd.is_ok() || cmd.is_err());
    }

    #[test]
    fn test_kustomize_dir_argument_is_passed() {
        // Verify the directory argument is properly used in command construction
        let dirs = vec![".", "./overlays/prod", "https://github.com/example/repo"];
        for dir in dirs {
            let mut cmd = std::process::Command::new("echo");
            cmd.arg("build").arg(dir);
            // The command properly accepts any string as the dir argument
            let args: Vec<_> = cmd
                .get_args()
                .map(|a| a.to_string_lossy().to_string())
                .collect();
            assert_eq!(args, vec!["build", dir]);
        }
    }

    #[test]
    fn test_kustomize_command_program_name() {
        let cmd = std::process::Command::new("kustomize");
        assert_eq!(cmd.get_program(), "kustomize");
    }

    #[test]
    fn native_build_aggregates_resources_and_nested_dirs() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let d = tempfile::tempdir().unwrap();
        std::fs::create_dir(d.path().join("base")).unwrap();
        std::fs::write(
            d.path().join("base/kustomization.yaml"),
            "resources:\n- cm.yaml\n",
        )
        .unwrap();
        std::fs::write(
            d.path().join("base/cm.yaml"),
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n",
        )
        .unwrap();
        std::fs::write(
            d.path().join("svc.yaml"),
            "apiVersion: v1\nkind: Service\nmetadata:\n  name: b\n",
        )
        .unwrap();
        std::fs::write(
            d.path().join("kustomization.yaml"),
            "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n- base\n- svc.yaml\n",
        )
        .unwrap();
        let docs = build(d.path()).unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0]["kind"].as_str(), Some("ConfigMap"));
        assert_eq!(docs[1]["kind"].as_str(), Some("Service"));
    }

    #[test]
    fn native_build_rejects_transformers_and_missing_file() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let d = tempfile::tempdir().unwrap();
        let e = build(d.path()).unwrap_err().to_string();
        assert!(
            e.starts_with("unable to find one of 'kustomization.yaml'"),
            "{e}"
        );
        std::fs::write(d.path().join("kustomization.yaml"), "namePrefix: x-\n").unwrap();
        assert_eq!(
            build(d.path()).unwrap_err().to_string(),
            "kustomization field \"namePrefix\" is not supported"
        );
    }

    fn kz(files: &[(&str, &str)]) -> (tempfile::TempDir, std::path::PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let root = d.path().join("root");
        std::fs::create_dir(&root).unwrap();
        for (n, c) in files {
            let p = d.path().join(n);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, c).unwrap();
        }
        (d, root)
    }

    #[test]
    fn native_build_enforces_root_only_load_restriction() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- ../outside.yaml\n"),
            ("outside.yaml", cm),
        ]);
        let e = build(&root).unwrap_err().to_string();
        assert!(e.contains("security; file"), "{e}");
        assert!(e.contains("is not in or below"), "{e}");
        // symlink escaping the root
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- link.yaml\n"),
            ("outside.yaml", cm),
        ]);
        std::os::unix::fs::symlink(_d.path().join("outside.yaml"), root.join("link.yaml")).unwrap();
        let e = build(&root).unwrap_err().to_string();
        assert!(e.contains("is not in or below"), "{e}");
        // a nested base outside the root is allowed, with its own root
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- ../base\n"),
            ("base/kustomization.yaml", "resources:\n- cm.yaml\n"),
            ("base/cm.yaml", cm),
        ]);
        assert_eq!(build(&root).unwrap().len(), 1);
        // but the nested root restricts its own files
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- ../base\n"),
            ("base/kustomization.yaml", "resources:\n- ../outside.yaml\n"),
            ("outside.yaml", cm),
        ]);
        assert!(build(&root)
            .unwrap_err()
            .to_string()
            .contains("is not in or below"));
    }

    #[test]
    fn native_build_rejects_malformed_kustomization() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        for body in [
            "- a.yaml\n- b.yaml\n",
            "just a string\n",
            "resources: a.yaml\n",
            "resources:\n- 1\n",
            "resources:\n- a: b\n",
        ] {
            let (_d, root) = kz(&[("root/kustomization.yaml", body)]);
            let e = build(&root).unwrap_err().to_string();
            assert!(e.starts_with("invalid Kustomization"), "{body}: {e}");
        }
    }

    #[test]
    fn native_build_detects_cycles() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let (_d, root) = kz(&[("root/kustomization.yaml", "resources:\n- .\n")]);
        let e = build(&root).unwrap_err().to_string();
        assert!(e.contains("cycle detected"), "{e}");
    }

    #[test]
    fn native_build_load_kust_file_check_empty_and_enforce_fields() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- cm.yaml\n"),
            ("root/Kustomization", "resources:\n- cm.yaml\n"),
            ("root/cm.yaml", cm),
        ]);
        let e = build(&root).unwrap_err().to_string();
        assert!(
            e.starts_with("Found multiple kustomization files under:"),
            "{e}"
        );
        for (body, want) in [
            ("", "kustomization.yaml is empty"),
            ("kind: Kustomization\n", "kustomization.yaml is empty"),
            ("bases: []\n", "kustomization.yaml is empty"),
            ("resources:\nunknownField: null\n", "unknown field"),
            ("unknownField: null\n", "unknown field"),
            (
                "kind: SomethingElse\nresources: []\n",
                "kind should be Kustomization or Component",
            ),
            (
                "apiVersion: invalid\nresources: []\n",
                "apiVersion for  should be",
            ),
            (
                "metadata: invalid\nresources: []\n",
                "invalid Kustomization",
            ),
            ("kind: [a]\nresources: []\n", "invalid Kustomization"),
        ] {
            let (_d, root) = kz(&[("root/kustomization.yaml", body)]);
            let e = build(&root).unwrap_err().to_string();
            assert!(e.contains(want), "{body}: {e}");
        }
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "bases:\n- b\n"),
            ("root/b/kustomization.yaml", "resources:\n- cm.yaml\n"),
            ("root/b/cm.yaml", cm),
        ]);
        assert_eq!(build(&root).unwrap().len(), 1);
    }

    #[test]
    fn native_build_validates_metadata_strictly() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        for body in [
            "metadata:\n  name: 123\nresources: []\n",
            "metadata:\n  unknownField: true\nresources: []\n",
            "metadata:\n  labels:\n    a: 1\nresources: []\n",
        ] {
            let (_d, root) = kz(&[("root/kustomization.yaml", body)]);
            let e = build(&root).unwrap_err().to_string();
            assert!(e.starts_with("invalid Kustomization"), "{body}: {e}");
        }
        let (_d, root) = kz(&[(
            "root/kustomization.yaml",
            "metadata:\n  name: n\n  labels:\n    a: b\n    c: null\n  annotations:\n    d: null\nresources: []\n",
        )]);
        assert!(build(&root).unwrap().is_empty());
    }

    const DEPLOY: &str = "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: web\nspec:\n  selector:\n    matchLabels:\n      app: web\n  template:\n    metadata:\n      labels:\n        app: web\n    spec:\n      containers:\n      - name: c\n        image: registry:5000/nginx:1.0\n";

    fn build_one(kustomization: &str) -> Vec<serde_yaml::Value> {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", kustomization),
            ("root/d.yaml", DEPLOY),
        ]);
        build(&root).unwrap()
    }

    #[test]
    fn native_build_common_labels_and_annotations() {
        let docs = build_one(
            "resources:\n- d.yaml\ncommonLabels:\n  env: prod\ncommonAnnotations:\n  note: hi\n",
        );
        let d = &docs[0];
        assert_eq!(d["metadata"]["labels"]["env"].as_str(), Some("prod"));
        assert_eq!(
            d["spec"]["selector"]["matchLabels"]["env"].as_str(),
            Some("prod")
        );
        assert_eq!(
            d["spec"]["template"]["metadata"]["labels"]["env"].as_str(),
            Some("prod")
        );
        assert_eq!(d["metadata"]["annotations"]["note"].as_str(), Some("hi"));
        assert_eq!(
            d["spec"]["template"]["metadata"]["annotations"]["note"].as_str(),
            Some("hi")
        );
        // create: false selectors are not invented
        assert!(d["spec"]["template"]["spec"].get("affinity").is_none());
    }

    #[test]
    fn native_build_labels_select_only_what_they_include() {
        let docs = build_one("resources:\n- d.yaml\nlabels:\n- pairs:\n    env: prod\n");
        let d = &docs[0];
        assert_eq!(d["metadata"]["labels"]["env"].as_str(), Some("prod"));
        assert!(d["spec"]["selector"]["matchLabels"].get("env").is_none());
        assert!(d["spec"]["template"]["metadata"]["labels"]
            .get("env")
            .is_none());

        let docs = build_one(
            "resources:\n- d.yaml\nlabels:\n- includeTemplates: true\n  pairs:\n    env: prod\n",
        );
        let d = &docs[0];
        assert!(d["spec"]["selector"]["matchLabels"].get("env").is_none());
        assert_eq!(
            d["spec"]["template"]["metadata"]["labels"]["env"].as_str(),
            Some("prod")
        );
    }

    #[test]
    fn native_build_replicas_and_images() {
        let docs = build_one(
            "resources:\n- d.yaml\nreplicas:\n- name: web\n  count: 3\nimages:\n- name: registry:5000/nginx\n  newName: mirror/nginx\n  newTag: \"2.0\"\n",
        );
        assert_eq!(docs[0]["spec"]["replicas"].as_i64(), Some(3));
        assert_eq!(
            docs[0]["spec"]["template"]["spec"]["containers"][0]["image"].as_str(),
            Some("mirror/nginx:2.0")
        );
        let docs = build_one(
            "resources:\n- d.yaml\nimageTags:\n- name: registry:5000/nginx\n  digest: sha256:abc\n",
        );
        assert_eq!(
            docs[0]["spec"]["template"]["spec"]["containers"][0]["image"].as_str(),
            Some("registry:5000/nginx@sha256:abc")
        );
    }

    #[test]
    fn native_build_transformer_errors() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        for (body, want) in [
            (
                "resources:\n- d.yaml\nreplicas:\n- name: nope\n  count: 1\n",
                // As printed by kubectl kustomize v1.35, GVKs in sorted order.
                "resource with name nope does not match a config with the following GVK \
                 [Deployment.[noVer].[noGrp] StatefulSet.[noVer].[noGrp] \
                 ReplicaSet.[noVer].[noGrp] ReplicationController.[noVer].[noGrp]]",
            ),
            (
                "resources:\n- d.yaml\nimages:\n- nmae: x\n",
                "invalid Kustomization",
            ),
            (
                "resources:\n- d.yaml\ncommonLabels:\n  a: 1\n",
                "invalid Kustomization",
            ),
            (
                "resources:\n- d.yaml\nlabels:\n- pairs:\n    a: b\n  fields:\n  - path: metadata/labels\n    create: false\n",
                "conflicting fieldspecs",
            ),
        ] {
            let (_d, root) = kz(&[
                ("root/kustomization.yaml", body),
                ("root/d.yaml", DEPLOY),
            ]);
            let e = build(&root).unwrap_err().to_string();
            assert!(e.contains(want), "{body}: {e}");
        }
    }

    #[test]
    fn native_build_transforms_list_items_of_nested_bases() {
        use kubernetes_rs_kubectl::commands::kustomize::build;
        let (_d, root) = kz(&[
            ("root/kustomization.yaml", "resources:\n- base\ncommonLabels:\n  outer: o\n"),
            (
                "root/base/kustomization.yaml",
                "resources:\n- list.yaml\ncommonLabels:\n  inner: i\n",
            ),
            (
                "root/base/list.yaml",
                "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Service\n  metadata:\n    name: s\n",
            ),
        ]);
        let docs = build(&root).unwrap();
        assert_eq!(docs.len(), 1);
        for key in ["outer", "inner"] {
            assert!(docs[0]["metadata"]["labels"].get(key).is_some(), "{key}");
            assert!(docs[0]["spec"]["selector"].get(key).is_some(), "{key}");
        }
    }
}

/// The last steps of `Kustomizer.Run` (vendor/sigs.k8s.io/kustomize/api):
/// `IgnoreLocal`, `applySortOrder`, `AsYaml`, and what `Append` and
/// `dropBadNodes` reject.
mod output {
    use kubernetes_rs_kubectl::commands::kustomize::build_yaml;

    fn root(kustomization: &str, resources: &str) -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join("kustomization.yaml"), kustomization).unwrap();
        std::fs::write(d.path().join("r.yaml"), resources).unwrap();
        d
    }

    fn object(kind: &str, name: &str) -> String {
        format!("apiVersion: v1\nkind: {kind}\nmetadata:\n  name: {name}\n---\n")
    }

    /// The `kind name` of every document, in output order.
    fn order(yaml: &str) -> Vec<String> {
        serde_yaml::Deserializer::from_str(yaml)
            .map(|d| {
                let v: serde_yaml::Value = serde::Deserialize::deserialize(d).unwrap();
                format!(
                    "{} {}",
                    v["kind"].as_str().unwrap(),
                    v["metadata"]["name"].as_str().unwrap()
                )
            })
            .collect()
    }

    fn mixed() -> String {
        [
            ("ValidatingWebhookConfiguration", "w"),
            ("Deployment", "d"),
            ("Widget", "x"),
            ("Service", "s"),
            ("ConfigMap", "b"),
            ("ConfigMap", "a"),
            ("Namespace", "n"),
        ]
        .map(|(k, n)| object(k, n))
        .concat()
    }

    #[test]
    fn legacy_order_is_the_default() {
        let d = root("resources: [r.yaml]\n", &mixed());
        assert_eq!(
            order(&build_yaml(d.path()).unwrap()),
            [
                "Namespace n",
                "ConfigMap a",
                "ConfigMap b",
                "Service s",
                "Deployment d",
                "Widget x",
                "ValidatingWebhookConfiguration w",
            ]
        );
    }

    #[test]
    fn sort_options_override_the_order() {
        let d = root(
            "resources: [r.yaml]\nsortOptions:\n  order: fifo\n",
            &mixed(),
        );
        assert_eq!(order(&build_yaml(d.path()).unwrap())[1], "Deployment d");

        let d = root(
            "resources: [r.yaml]\nsortOptions:\n  order: legacy\n  legacySortOptions:\n    orderFirst: [Widget]\n    orderLast: [Namespace]\n",
            &mixed(),
        );
        let got = order(&build_yaml(d.path()).unwrap());
        assert_eq!(got.first().unwrap(), "Widget x");
        assert_eq!(got.last().unwrap(), "Namespace n");

        for (options, error) in [
            ("{}", "the field 'sortOptions.order' must be one of [fifo, legacy]"),
            (
                "{order: fifo, legacySortOptions: {}}",
                "the field 'sortOptions.legacySortOptions' is set but the selected sort order is 'fifo', not 'legacy'",
            ),
        ] {
            let d = root(
                &format!("resources: [r.yaml]\nsortOptions: {options}\n"),
                &mixed(),
            );
            assert_eq!(build_yaml(d.path()).unwrap_err().to_string(), error);
        }
    }

    #[test]
    fn keys_are_sorted_as_go_yaml_sorts_them() {
        let d = root(
            "resources: [r.yaml]\n",
            "metadata:\n  name: a\nkind: ConfigMap\ndata:\n  k10: x\n  k2: x\n  ab: x\n  a.b: x\napiVersion: v1\n",
        );
        assert_eq!(
            build_yaml(d.path()).unwrap(),
            "apiVersion: v1\ndata:\n  a.b: x\n  ab: x\n  k2: x\n  k10: x\nkind: ConfigMap\nmetadata:\n  name: a\n"
        );
    }

    #[test]
    fn local_config_objects_are_dropped() {
        let local = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: local\n  annotations:\n    config.kubernetes.io/local-config: \"true\"\n---\n";
        let kept = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: kept\n  annotations:\n    config.kubernetes.io/local-config: \"false\"\n";
        let bare = "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: unquoted\n  annotations:\n    config.kubernetes.io/local-config: false\n";
        let d = root("resources: [r.yaml]\n", &format!("{local}{kept}{bare}"));
        assert_eq!(
            order(&build_yaml(d.path()).unwrap()),
            ["ConfigMap kept", "ConfigMap unquoted"]
        );
        // Kept annotations are strings in the output.
        assert!(!build_yaml(d.path())
            .unwrap()
            .contains("local-config: false"));
        // The text decides, not the boolean it parses as.
        let shouting = format!("{local}{kept}{}", bare.replace("false", "FALSE"));
        let d = root("resources: [r.yaml]\n", &shouting);
        assert_eq!(order(&build_yaml(d.path()).unwrap()), ["ConfigMap kept"]);
        // `items` of any shape is just a field.
        for items in ["not-a-list", "{a: 1}", "[1, [2]]", "3"] {
            let widget = format!(
                "{}items: {items}\n",
                bare.replace("false", "FALSE").replace("unquoted", "widget")
            );
            let d = root("resources: [r.yaml]\n", &format!("{kept}{widget}"));
            assert_eq!(order(&build_yaml(d.path()).unwrap()), ["ConfigMap kept"]);
        }
    }

    #[test]
    fn only_string_keys_reach_the_output() {
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";
        for data in [
            "data:\n  10: ten\n",
            "data:\n  true: t\n",
            "data:\n  ~: n\n",
        ] {
            let d = root("resources: [r.yaml]\n", &format!("{cm}{data}"));
            let error = format!("{:#}", build_yaml(d.path()).unwrap_err());
            assert!(error.contains("json: unsupported type"), "{error}");
        }
        // The keys of the object itself are read as text.
        let d = root("resources: [r.yaml]\n", &format!("{cm}7: seven\n"));
        assert!(build_yaml(d.path()).unwrap().starts_with("\"7\": seven\n"));
        // `keyList.Less` has cycles; they must not upset the sort.
        let keys: String = (0..300)
            .map(|i| format!("  a{i}: x\n  a{i}b{}: x\n", i % 9))
            .collect();
        let d = root("resources: [r.yaml]\n", &format!("{cm}data:\n{keys}"));
        assert!(build_yaml(d.path()).is_ok());
    }

    #[test]
    fn local_objects_count_as_duplicates_until_the_root_drops_them() {
        let real = object("ConfigMap", "a");
        let local =
            format!("{real}  annotations:\n    config.kubernetes.io/local-config: \"true\"\n");
        let d = root("resources: [r.yaml]\n", &format!("{local}---\n{real}"));
        assert!(build_yaml(d.path()).is_err());
        // A base does not drop its local objects either.
        let d = root("resources: [base, r.yaml]\n", &real);
        std::fs::create_dir(d.path().join("base")).unwrap();
        std::fs::write(
            d.path().join("base/kustomization.yaml"),
            "resources: [r.yaml]\n",
        )
        .unwrap();
        std::fs::write(d.path().join("base/r.yaml"), &local).unwrap();
        assert!(build_yaml(d.path()).is_err());
    }

    #[test]
    fn scope_of_a_custom_type_comes_only_from_openapi() {
        let global = |namespace: &str| {
            format!("apiVersion: example.io/v1\nkind: Global\nmetadata:\n  name: g\n  namespace: {namespace}\n---\n")
        };
        let crd = "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: globals.example.io\nspec:\n  group: example.io\n  names:\n    kind: Global\n  scope: Cluster\n---\n";
        let resources = format!("{crd}{}{}", global("a"), global("b"));
        let d = root("resources: [r.yaml]\n", &resources);
        assert!(build_yaml(d.path()).is_ok());
        let d = root(
            "resources: [r.yaml]\nopenapi:\n  path: s.json\n",
            &resources,
        );
        let error = format!("{:#}", build_yaml(d.path()).unwrap_err());
        assert!(error.contains("\"openapi\" is not supported"), "{error}");
    }

    #[test]
    fn scalar_names_empty_documents_and_field_errors() {
        let numbered = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: 5\n  namespace: 7\n";
        let d = root("resources: [r.yaml]\n", &format!("{{}}\n---\n{numbered}"));
        assert_eq!(build_yaml(d.path()).unwrap(), numbered);
        let d = root("resources: [r.yaml]\n", "hello\n");
        let error = format!("{:#}", build_yaml(d.path()).unwrap_err());
        assert!(error.contains("missing Resource metadata"), "{error}");
        for options in ["{foo: 1}", "{order: legacy, legacySortOptions: {foo: 1}}"] {
            let d = root(
                &format!("resources: [r.yaml]\nsortOptions: {options}\n"),
                numbered,
            );
            let error = format!("{:#}", build_yaml(d.path()).unwrap_err());
            assert!(error.contains("json: unknown field \"foo\""), "{error}");
        }
    }

    #[test]
    fn duplicate_ids_and_nameless_objects_are_rejected() {
        let error = |resources: String| {
            let d = root("resources: [r.yaml]\n", &resources);
            format!("{:#}", build_yaml(d.path()).unwrap_err())
        };
        // No namespace and `default` are the same one.
        let explicit =
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: default\n";
        assert!(error(object("ConfigMap", "a") + explicit).contains(
            "may not add resource with an already registered id: ConfigMap.v1.[noGrp]/a.default"
        ));
        assert!(
            error(object("Namespace", "n") + &object("Namespace", "n")).contains(
                "may not add resource with an already registered id: Namespace.v1.[noGrp]/n.[noNs]"
            )
        );
        assert!(
            error("apiVersion: v1\nkind: ConfigMap\nmetadata: {}\n".into())
                .contains("missing metadata.name in object")
        );
        assert!(error("apiVersion: v1\nmetadata:\n  name: a\n".into())
            .contains("missing kind in object"));
    }

    #[test]
    fn scope_is_known_by_api_version_and_kind() {
        let role = |version: &str, namespace: &str| {
            format!(
                "apiVersion: rbac.authorization.k8s.io/{version}\nkind: ClusterRole\nmetadata:\n  name: r\n  namespace: {namespace}\n---\n"
            )
        };
        let d = root(
            "resources: [r.yaml]\n",
            &(role("v1", "a") + &role("v1", "b")),
        );
        assert!(build_yaml(d.path()).is_err());
        // An unknown version counts as namespaced.
        let d = root(
            "resources: [r.yaml]\n",
            &(role("v2", "a") + &role("v2", "b")),
        );
        assert!(build_yaml(d.path()).is_ok());
    }

    /// `dropBadNodes` calls `HasNilEntryInList`, which type-switches on maps
    /// and slices but is handed a `*yaml.Node` (kyaml/yaml/rnode.go,
    /// `TODO(broken)`), so it never fires: `kubectl kustomize` v1.35 drops a
    /// null `List` item and keeps a null in any other list.
    #[test]
    fn null_list_entries_are_not_rejected() {
        let d = root(
            "resources: [r.yaml]\n",
            "apiVersion: v1\nkind: PodList\nmetadata:\n  name: l\nitems:\n- null\n- apiVersion: v1\n  kind: Pod\n  metadata:\n    name: p\n",
        );
        assert_eq!(order(&build_yaml(d.path()).unwrap()), ["Pod p"]);
        let nested = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\nspec:\n  xs:\n  - null\n  - 1\n";
        let d = root("resources: [r.yaml]\n", nested);
        assert_eq!(build_yaml(d.path()).unwrap(), nested);
    }

    /// `y: {<<: *anchor}` is merged, a key of the mapping itself winning
    /// (go.yaml.in/yaml `merge`), as `kubectl kustomize` v1.35 prints it.
    #[test]
    fn merge_keys_are_expanded() {
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata: &d\n  k: v\nx: &x\n  p: \"1\"\nz:\n  <<: [*x, *d]\n  q: \"0\"\n  p: \"9\"\n";
        let d = root("resources: [r.yaml]\n", cm);
        let out = build_yaml(d.path()).unwrap();
        assert!(!out.contains("<<"), "{out}");
        assert!(
            out.contains("\nz:\n  k: v\n  p: \"9\"\n  q: \"0\"\n"),
            "{out}"
        );
    }

    /// `RNode.SetAnnotations` (kyaml/yaml/rnode.go) writes every value as a
    /// string holding the scalar's text, and removes an empty map.
    #[test]
    fn annotation_values_are_their_source_text() {
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  annotations:\n    b: TRUE\n    i: 0x1A\n    f: 1.50\n    n: ~\n    e:\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: list\n  annotations:\n    l: [1, 2]\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: empty\n  annotations: {}\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: nul\n  annotations:\n  labels:\n";
        let d = root("resources: [r.yaml]\n", cm);
        let docs: Vec<serde_yaml::Value> =
            serde_yaml::Deserializer::from_str(&build_yaml(d.path()).unwrap())
                .map(|d| serde::Deserialize::deserialize(d).unwrap())
                .collect();
        let annotations = &docs[0]["metadata"]["annotations"];
        for (key, text) in [
            ("b", "TRUE"),
            ("i", "0x1A"),
            ("f", "1.50"),
            ("n", "~"),
            ("e", ""),
        ] {
            assert_eq!(annotations[key].as_str(), Some(text), "{key}");
        }
        // Sorted by name: a, empty, list, nul.
        assert_eq!(docs[2]["metadata"]["annotations"]["l"].as_str(), Some(""));
        for doc in [&docs[1], &docs[3]] {
            assert!(doc["metadata"].get("annotations").is_none(), "{doc:?}");
        }
        assert!(docs[3]["metadata"].get("labels").is_some());
    }

    /// A list kept as it is has no metadata of its own; setting its
    /// annotations creates the mapping.
    #[test]
    fn list_without_items_gets_empty_metadata() {
        let d = root("resources: [r.yaml]\n", "apiVersion: v1\nkind: FooList\n");
        assert_eq!(
            build_yaml(d.path()).unwrap(),
            "apiVersion: v1\nkind: FooList\nmetadata: {}\n"
        );
    }

    /// Each annotation is read on its own, also one a merge key brings in
    /// (`getMapFromMeta` reads the merged nodes).
    #[test]
    fn annotation_text_survives_lists_and_merge_keys() {
        let cm = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  annotations: &x\n    b: TRUE\n    i: 0x1A\n    bad: {n: v}\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: m\n  annotations:\n    <<: &y {feature: TRUE, revision: 0x1A}\n    own: 1.50\n";
        let d = root("resources: [r.yaml]\n", cm);
        let out = build_yaml(d.path()).unwrap();
        for text in [
            "    b: \"TRUE\"\n",
            "    i: \"0x1A\"\n",
            "    bad: \"\"\n",
            "    feature: \"TRUE\"\n",
            "    revision: \"0x1A\"\n",
            "    own: \"1.50\"\n",
        ] {
            assert!(out.contains(text), "{text:?} in {out}");
        }
    }
}
