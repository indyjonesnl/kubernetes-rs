//! Plugin dispatch and `plugin list` through the kubectl binary with a
//! temporary PATH (`cmd/cmd.go` `NewDefaultKubectlCommandWithArgs`,
//! `cmd/plugin/plugin.go`).

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

/// A plugin that prints its own name and arguments.
fn plugin(dir: &Path, name: &str) {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\necho {name} \"$@\"\nexit 3\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn kubectl(path: &Path, args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(args)
        .env("PATH", path)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn an_unknown_command_runs_the_plugin_with_the_remaining_arguments() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl-foo");
    let (code, out, err) = kubectl(dir.path(), &["foo", "positional", "--bar"]);
    assert_eq!(code, Some(3), "{err}");
    assert_eq!(out, "kubectl-foo positional --bar\n");
}

#[test]
fn an_unknown_create_subcommand_runs_the_create_plugin() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl-create-foo");
    let (code, out, err) = kubectl(dir.path(), &["create", "foo", "--bar"]);
    assert_eq!(code, Some(3), "{err}");
    assert_eq!(out, "kubectl-create-foo --bar\n");
}

#[test]
fn plugin_list_warns_about_a_plugin_that_shadows_a_command() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl-version");
    let (code, out, err) = kubectl(dir.path(), &["plugin", "list", "--name-only"]);
    assert_eq!(code, Some(1), "{out}{err}");
    assert_eq!(
        out,
        "The following compatible plugins are available:\n\nkubectl-version\n"
    );
    assert_eq!(
        err,
        "  - warning: kubectl-version overwrites existing command: \"kubectl version\"\nerror: one plugin warning was found\n"
    );
}
