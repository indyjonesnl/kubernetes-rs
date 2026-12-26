//! `cmdutil.AddSourceToErr` (cmd/util/helpers.go) in `apply`
//! (apply/{apply,patcher,apply_set_last_applied}.go) and `delete`
//! (delete/delete.go `deleteResource`): a status stays a status and names the
//! file it came from.

use crate::apply_prune::{serve, Sent};
use serde_json::{json, Value};
use std::io::Write;
use std::process::Stdio;

const CM: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n  k: v\n";

const INFO: &str = "Resource: \"/v1, Resource=configmaps\", GroupVersionKind: \"/v1, Kind=ConfigMap\"\nName: \"a\", Namespace: \"default\"";

fn status(line: &'static str, code: u16, reason: &str) -> (&'static str, Value) {
    let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
        "reason": reason, "code": code, "message": "nope"});
    (line, status)
}

fn forbidden() -> (&'static str, Value) {
    status("403 Forbidden", 403, "Forbidden")
}

fn not_found() -> (&'static str, Value) {
    status("404 Not Found", 404, "NotFound")
}

fn live() -> (&'static str, Value) {
    let live = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": "a", "namespace": "default", "uid": "a"}});
    ("200 OK", live)
}

/// Runs kubectl in a directory holding `cm.yaml`; returns (stdout, stderr).
fn kubectl(
    respond: impl Fn(usize, &Sent) -> (&'static str, Value) + Send + 'static,
    args: &[&str],
    stdin: &str,
) -> (String, String) {
    let (url, _) = serve(respond);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("cm.yaml"), CM).unwrap();
    let mut child = crate::kubectl()
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn refuse_create(_: usize, sent: &Sent) -> (&'static str, Value) {
    if sent.method == "GET" {
        return not_found();
    }
    forbidden()
}

fn refuse_patch(_: usize, sent: &Sent) -> (&'static str, Value) {
    if sent.method == "GET" {
        return live();
    }
    forbidden()
}

#[test]
fn a_refused_create_names_the_file() {
    let (_, err) = kubectl(refuse_create, &["apply", "-f", "cm.yaml"], "");
    assert_eq!(
        err,
        "Error from server (Forbidden): error when creating \"cm.yaml\": nope\n"
    );
    let (_, err) = kubectl(refuse_create, &["apply", "-f", "-"], CM);
    assert_eq!(
        err,
        "Error from server (Forbidden): error when creating \"STDIN\": nope\n"
    );
}

#[test]
fn a_refused_read_names_the_object_and_the_file() {
    let want = format!(
        "Error from server (Forbidden): error when retrieving current configuration of:\n{INFO}\nfrom server for: \"cm.yaml\": nope\n"
    );
    for args in [
        &["apply", "-f", "cm.yaml"][..],
        &["apply", "-f", "cm.yaml", "--dry-run=client"],
        &["apply", "set-last-applied", "-f", "cm.yaml"],
    ] {
        let (_, err) = kubectl(|_, _| forbidden(), args, "");
        assert_eq!(err, want, "{args:?}");
    }
}

#[test]
fn a_refused_patch_shows_the_patch_the_object_and_the_file() {
    let (_, err) = kubectl(refuse_patch, &["apply", "-f", "cm.yaml"], "");
    let rest = err
        .strip_prefix(
            "Warning: resource configmaps/a is missing the kubectl.kubernetes.io/last-applied-configuration annotation",
        )
        .and_then(|e| e.split_once('\n'))
        .map_or(err.as_str(), |(_, rest)| rest);
    let patch = rest
        .strip_prefix("Error from server (Forbidden): error when applying patch:\n")
        .and_then(|r| {
            r.strip_suffix(&format!(
                "\nto:\n{INFO}\nfor: \"cm.yaml\": error when patching \"cm.yaml\": nope\n"
            ))
        })
        .unwrap_or_else(|| panic!("{err}"));
    let patch: Value = serde_json::from_str(patch).unwrap();
    assert_eq!(patch["data"], json!({"k": "v"}));
}

fn delete_missing(_: usize, sent: &Sent) -> (&'static str, Value) {
    if sent.target.contains("/configmaps/a") {
        return not_found();
    }
    live()
}

#[test]
fn a_failed_delete_names_the_file_it_came_from() {
    let (_, err) = kubectl(delete_missing, &["delete", "-f", "cm.yaml"], "");
    assert_eq!(
        err,
        "Error from server (NotFound): error when deleting \"cm.yaml\": nope\n"
    );
    // Arguments have no source, and the other objects are still deleted.
    let (out, err) = kubectl(delete_missing, &["delete", "configmap", "a", "b"], "");
    assert_eq!(out, "configmap \"b\" deleted from default namespace\n");
    assert_eq!(err, "Error from server (NotFound): nope\n");
}

/// `TestDeleteAllIgnoreNotFound` (delete_test.go): an ignored 404 does not hide
/// the other objects' deletions, and `AddSourceToErr` keeps it a NotFound.
#[test]
fn an_ignored_missing_object_is_silent() {
    fn gone(_: usize, sent: &Sent) -> (&'static str, Value) {
        if sent.target.contains("/configmaps/a") {
            return not_found();
        }
        live()
    }
    let flags = ["--ignore-not-found", "--wait=false"];
    let args = [&["delete", "-f", "cm.yaml"][..], &flags].concat();
    assert_eq!(kubectl(gone, &args, ""), (String::new(), String::new()));
    let args = [&["delete", "configmap", "a", "b"][..], &flags].concat();
    let (out, err) = kubectl(gone, &args, "");
    assert_eq!(out, "configmap \"b\" deleted from default namespace\n");
    assert_eq!(err, "");
}
