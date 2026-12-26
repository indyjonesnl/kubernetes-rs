//! Client-side `kubectl diff` of an object that exists: apply's `Patcher` with
//! a dry run (`InfoObject.Merged`, staging/src/k8s.io/kubectl/pkg/cmd/diff/diff.go).

use crate::apply_prune::{serve, Sent};
use serde_json::{json, Value};
use std::process::Output;

const ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";
const MANIFEST: &str =
    "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n  mine: \"9\"\n";

/// The object on the server, last applied with `mine: "1"`; `theirs` was
/// added by another writer.
fn live(mine: &str) -> Value {
    let original = json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "a", "namespace": "default"}, "data": {"mine": mine}});
    json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": "a", "namespace": "default", "uid": "a", "resourceVersion": "7",
        "annotations": {ANNOTATION: original.to_string()}},
        "data": {"mine": mine, "theirs": "3"}})
}

fn diff(url: &str) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, MANIFEST).unwrap();
    crate::kubectl()
        .args(["--server", url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .args(["diff", "-f"])
        .arg(&file)
        .env("KUBECONFIG", "/nonexistent")
        .env_remove("KUBECTL_EXTERNAL_DIFF")
        .output()
        .unwrap()
}

fn writes(sent: &[Sent]) -> Vec<&Sent> {
    sent.iter().filter(|s| s.method != "GET").collect()
}

#[test]
fn an_existing_object_is_merged_by_a_dry_run_patch() {
    let (url, seen) = serve(|_, sent| {
        let mut object = live("1");
        if sent.method == "PATCH" {
            object["data"]["mine"] = json!("9");
        }
        ("200 OK", object)
    });
    let out = diff(&url);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(stdout.contains("+  mine: \"9\""), "{stdout}");
    assert!(!stdout.contains("-  theirs"), "{stdout}");

    let sent = seen.lock().unwrap().clone();
    let writes = writes(&sent);
    assert_eq!(writes.len(), 1, "{sent:?}");
    assert_eq!(writes[0].method, "PATCH", "{sent:?}");
    assert_eq!(
        writes[0].content_type,
        "application/strategic-merge-patch+json"
    );
    let query = writes[0].target.split_once('?').unwrap().1;
    assert!(query.contains("dryRun=All"), "{query}");
    assert!(
        query.contains("fieldManager=kubectl-client-side-apply"),
        "{query}"
    );
    // The last-applied annotation is left as it is, and the patch is locked to
    // the version that was read.
    assert_eq!(
        writes[0].body,
        json!({"data": {"mine": "9"}, "metadata": {"resourceVersion": "7"}})
    );
}

#[test]
fn an_empty_patch_is_not_sent() {
    let (url, seen) = serve(|_, _| ("200 OK", live("9")));
    let out = diff(&url);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let sent = seen.lock().unwrap().clone();
    assert!(writes(&sent).is_empty(), "{sent:?}");
}

#[test]
fn a_missing_object_is_created_in_a_dry_run_without_the_annotation() {
    let (url, seen) = serve(|_, sent| match sent.method.as_str() {
        "POST" => ("200 OK", sent.body.clone()),
        _ => (
            "404 Not Found",
            json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                "reason": "NotFound", "code": 404}),
        ),
    });
    let out = diff(&url);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let sent = seen.lock().unwrap().clone();
    let writes = writes(&sent);
    assert_eq!(writes.len(), 1, "{sent:?}");
    let query = writes[0].target.split_once('?').unwrap().1;
    assert!(query.contains("dryRun=All"), "{query}");
    assert!(
        query.contains("fieldManager=kubectl-client-side-apply"),
        "{query}"
    );
    assert_eq!(writes[0].body["metadata"]["namespace"], "default");
    assert_eq!(writes[0].body["metadata"]["annotations"], Value::Null);
}

/// `DiffOptions.Run`: an object that keeps changing is diffed without the lock
/// on the last of `maxRetries` tries.
#[test]
fn an_object_that_keeps_changing_is_diffed_without_the_lock() {
    let (url, seen) = serve(|_, sent| {
        if sent.method == "PATCH" && !sent.body["metadata"]["resourceVersion"].is_null() {
            return (
                "409 Conflict",
                json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                    "reason": "Conflict", "code": 409, "message": "changed"}),
            );
        }
        let mut object = live("1");
        if sent.method == "PATCH" {
            object["data"]["mine"] = json!("9");
        }
        ("200 OK", object)
    });
    let out = diff(&url);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let sent = seen.lock().unwrap().clone();
    let writes = writes(&sent);
    // Three locked tries of the patcher's six attempts each, then one without.
    assert_eq!(writes.len(), 3 * 6 + 1, "{sent:?}");
    assert!(writes.last().unwrap().body["metadata"]["resourceVersion"].is_null());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("keeps changing, diffing without lock"),
        "{stderr}"
    );
}
