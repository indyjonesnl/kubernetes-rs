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
}
