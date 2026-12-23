//! `PluginListOptions`: cases from
//! `staging/src/k8s.io/kubectl/pkg/cmd/plugin/plugin_test.go`.

use kubernetes_rs_kubectl::commands::plugin::PluginListOptions;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

fn plugin(dir: &Path, name: &str, mode: u32) -> String {
    let path = dir.join(name);
    std::fs::write(&path, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    path.display().to_string()
}

fn root() -> clap::Command {
    clap::Command::new("kubectl")
        .subcommand(clap::Command::new("get"))
        .subcommand(clap::Command::new("create").subcommand(clap::Command::new("job")))
}

fn run(paths: &[&str], name_only: bool) -> (Result<(), String>, String, String) {
    let options = PluginListOptions::new(name_only, &paths.join(":"));
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let result = options.run(&root(), &mut out, &mut err);
    (
        result,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

#[test]
fn no_plugins_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "notkubectl-foo", 0o755);
    let (result, out, err) = run(&[dir.path().to_str().unwrap()], false);
    assert_eq!(
        result.unwrap_err(),
        "error: unable to find any kubectl plugins in your PATH\n"
    );
    assert_eq!((out.as_str(), err.as_str()), ("", ""));
}

#[test]
fn paths_are_deduplicated_and_blank_entries_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = plugin(dir.path(), "kubectl-foo", 0o755);
    let d = dir.path().to_str().unwrap();
    let (result, out, err) = run(&[d, d, "", " "], false);
    assert_eq!(result, Ok(()));
    assert_eq!(
        out,
        format!("The following compatible plugins are available:\n\n{path}\n")
    );
    assert_eq!(err, "");
}

#[test]
fn an_unreadable_directory_is_reported_and_skipped() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl-foo", 0o755);
    let (result, _, err) = run(&["/nonexistent", dir.path().to_str().unwrap()], false);
    assert_eq!(result, Ok(()));
    assert_eq!(
        err,
        "Unable to read directory \"/nonexistent\" from your PATH: open /nonexistent: no such file or directory. Skipping...\n"
    );
}

#[test]
fn every_warning_is_listed_under_its_plugin() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let foo = plugin(first.path(), "kubectl-foo", 0o755);
    let not_executable = plugin(first.path(), "kubectl-noexec", 0o644);
    let shadowed = plugin(second.path(), "kubectl-foo", 0o755);
    plugin(second.path(), "kubectl-create-job", 0o755);
    plugin(second.path(), "kubectl-create-other", 0o755);
    plugin(second.path(), "kubectl-help", 0o755);
    let (result, out, err) = run(
        &[
            first.path().to_str().unwrap(),
            second.path().to_str().unwrap(),
        ],
        true,
    );
    assert_eq!(
        out,
        "The following compatible plugins are available:\n\nkubectl-foo\nkubectl-noexec\nkubectl-create-job\nkubectl-create-other\nkubectl-foo\nkubectl-help\n"
    );
    assert_eq!(
        err,
        format!(
            "  - warning: {not_executable} identified as a kubectl plugin, but it is not executable\n  \
- warning: kubectl-create-job overwrites existing command: \"kubectl create job\"\n  \
- warning: kubectl-create-other overwrites existing command: \"kubectl create\"\n  \
- warning: {shadowed} is overshadowed by a similarly named plugin: {foo}\n  \
- warning: kubectl-help overwrites existing command: \"kubectl help\"\n"
        )
    );
    assert_eq!(result.unwrap_err(), "error: 5 plugin warnings were found\n");
}

#[test]
fn a_single_warning_is_counted_in_words() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl-get", 0o755);
    let (result, _, _) = run(&[dir.path().to_str().unwrap()], false);
    assert_eq!(result.unwrap_err(), "error: one plugin warning was found\n");
}

/// `root.Find(["", "get"])` is `kubectl get`: cobra's `stripFlags` drops the
/// empty word.
#[test]
fn an_empty_word_in_the_name_does_not_hide_the_command() {
    let dir = tempfile::tempdir().unwrap();
    plugin(dir.path(), "kubectl--get", 0o755);
    let (_, _, err) = run(&[dir.path().to_str().unwrap()], false);
    assert_eq!(
        err,
        "  - warning: kubectl--get overwrites existing command: \"kubectl get\"\n"
    );
}
