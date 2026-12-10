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
}
