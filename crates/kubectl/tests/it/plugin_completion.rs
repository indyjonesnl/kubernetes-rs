//! `kubectl __complete` for plugins, through the binary with a temporary PATH
//! (`cmd/plugin/plugin_completion.go`).

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn executable(dir: &Path, name: &str, script: &str) {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn plugins() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    executable(dir.path(), "kubectl-zz_top", "exit 0");
    executable(dir.path(), "kubectl-zz_top-sub", "exit 0");
    executable(
        dir.path(),
        "kubectl_complete-zz_top",
        "for a in \"$@\"; do echo \"arg=$a\"; done\necho :4",
    );
    dir
}

fn complete(path: &Path, words: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .arg("__complete")
        .args(words)
        .env("PATH", path)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn the_plugin_name_is_completed_with_its_description() {
    let dir = plugins();
    assert_eq!(
        complete(dir.path(), &["zz"]),
        "zz-top\tThe command zz-top is a plugin installed by the user\n:4\n"
    );
}

#[test]
fn arguments_and_flags_go_to_the_completion_executable() {
    let dir = plugins();
    assert_eq!(
        complete(dir.path(), &["zz-top", "one", "-n", "ns", ""]),
        "arg=one\narg=-n\narg=ns\narg=\n:4\n"
    );
    assert_eq!(complete(dir.path(), &["zz-top", "--fl"]), "arg=--fl\n:4\n");
}

#[test]
fn a_plugin_subcommand_is_offered_next_to_the_plugins_own_answers() {
    let dir = plugins();
    assert_eq!(
        complete(dir.path(), &["zz-top", ""]),
        "sub\tThe command sub is a plugin installed by the user\narg=\n:4\n"
    );
}

#[test]
fn without_a_completion_executable_the_shell_default_is_used() {
    let dir = plugins();
    assert_eq!(complete(dir.path(), &["zz-top", "sub", ""]), ":0\n");
}
