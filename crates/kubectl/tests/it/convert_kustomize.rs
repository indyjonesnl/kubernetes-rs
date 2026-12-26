//! `kubectl-convert -k` (`FilenameOptions`, pkg/kubectl/cmd/convert/convert.go).

use std::path::Path;
use std::process::{Command, Output};

fn convert(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kubectl-convert"))
        .args(args)
        .output()
        .unwrap()
}

fn kustomization(dir: &Path) {
    std::fs::write(
        dir.join("kustomization.yaml"),
        "resources:\n- cm.yaml\nnamePrefix: k-\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("cm.yaml"),
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n",
    )
    .unwrap();
}

/// One kustomization is one path, so a single object stays one object.
#[test]
fn a_kustomization_is_built_and_converted() {
    let dir = tempfile::tempdir().unwrap();
    kustomization(dir.path());
    let out = convert(&["-k", dir.path().to_str().unwrap()]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{out:?}");
    assert!(stdout.contains("name: k-a\n"), "{stdout}");
    assert!(!stdout.contains("kind: List"), "{stdout}");
}

/// `RequireFilenameOrKustomize` and `FilenameOptions.validate`.
#[test]
fn filename_and_kustomize_are_checked() {
    for (args, message) in [
        (&[][..], "must specify one of -f and -k"),
        (
            &["-k", "d", "-f", "f"],
            "only one of -f or -k can be specified",
        ),
        (
            &["-k", "d", "-R"],
            "the -k flag can't be used with -f or -R",
        ),
    ] {
        let out = convert(args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{out:?}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
    }
}
