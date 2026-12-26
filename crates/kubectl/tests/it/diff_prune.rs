//! `kubectl diff -l/-k/--prune/--concurrency`
//! (staging/src/k8s.io/kubectl/pkg/cmd/diff/{diff,prune}.go).

use crate::apply_prune::{serve, Sent};
use serde_json::{json, Value};
use std::process::Output;

const ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";
const ALLOW: &str = "--prune-allowlist=core/v1/ConfigMap";

fn configmap(name: &str, app: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}\n  labels:\n    app: {app}\ndata:\n  k: new\n")
}

fn live(name: &str, applied: bool) -> Value {
    let mut object = json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": name, "namespace": "default", "uid": name}, "data": {"k": "old"}});
    if applied {
        object["metadata"]["annotations"] = json!({ANNOTATION: "{}"});
    }
    object
}

/// The list holds the applied `a` and `gone`, and `other`, which apply never
/// created; an object is read by its name.
fn respond(_: usize, sent: &Sent) -> (&'static str, Value) {
    let path = sent.target.split('?').next().unwrap();
    if path == "/api/v1/namespaces/default/configmaps" {
        let items = [live("a", true), live("gone", true), live("other", false)];
        return ("200 OK", json!({"items": items}));
    }
    // The other listings of the default allowlist find nothing.
    if path.ends_with('s') {
        return ("200 OK", json!({"items": []}));
    }
    let mut object = live(path.rsplit('/').next().unwrap(), true);
    // The dry-run patch answers with the new data.
    if sent.method != "GET" {
        object["data"]["k"] = json!("new");
    }
    ("200 OK", object)
}

/// Runs `kubectl diff ARGS` in a directory holding `manifest.yaml`.
fn diff(manifest: &str, args: &[&str]) -> (Output, Vec<Sent>) {
    diff_against(respond, manifest, args)
}

fn diff_against(
    respond: fn(usize, &Sent) -> (&'static str, Value),
    manifest: &str,
    args: &[&str],
) -> (Output, Vec<Sent>) {
    let (url, seen) = serve(respond);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("manifest.yaml"), manifest).unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- manifest.yaml\nnamePrefix: k-\n",
    )
    .unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .arg("diff")
        .args(args)
        .current_dir(dir.path())
        .env("KUBECONFIG", "/nonexistent")
        .env_remove("KUBECTL_EXTERNAL_DIFF")
        .output()
        .unwrap();
    let sent = seen.lock().unwrap().clone();
    (out, sent)
}

/// The exit status is 1: differences were found.
fn differs(out: &Output) -> String {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn item(name: &str) -> String {
    format!("v1.ConfigMap.default.{name}")
}

/// `LabelSelectorParam`: only the objects of the files that match are diffed.
#[test]
fn the_selector_filters_the_files() {
    let manifest = format!("{}---\n{}", configmap("a", "x"), configmap("b", "y"));
    let (out, sent) = diff(&manifest, &["-f", "manifest.yaml", "-l", "app=x"]);
    let stdout = differs(&out);
    assert!(stdout.contains(&item("a")), "{stdout}");
    assert!(!stdout.contains(&item("b")), "{stdout}");
    assert!(
        !sent.iter().any(|s| s.target.contains("/configmaps/b")),
        "{sent:?}"
    );
}

/// What apply created and the files no longer hold is shown as removed, and
/// nothing is deleted.
#[test]
fn prune_shows_what_would_be_pruned() {
    let args = ["-f", "manifest.yaml", "--prune", ALLOW, "-l", "app=x"];
    let (out, sent) = diff(&configmap("a", "x"), &args);
    let stdout = differs(&out);
    assert!(stdout.contains(&item("gone")), "{stdout}");
    assert!(!stdout.contains(&item("other")), "{stdout}");
    let list = sent
        .iter()
        .find(|s| {
            s.target
                .starts_with("/api/v1/namespaces/default/configmaps?")
        })
        .unwrap();
    assert!(
        list.target.contains("labelSelector=app=x"),
        "{}",
        list.target
    );
    assert!(!sent.iter().any(|s| s.method == "DELETE"), "{sent:?}");
}

const DEPRECATED: &str = "Deprecated: kubectl apply will no longer prune";

/// Lists succeed for ConfigMaps only; every other listing is forbidden.
fn respond_forbidding(n: usize, sent: &Sent) -> (&'static str, Value) {
    let path = sent.target.split('?').next().unwrap();
    let forbidden = ["/secrets", "/namespaces", "/persistentvolumes"];
    if sent.method == "GET" && forbidden.iter().any(|f| path.ends_with(f)) {
        let status = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
            "reason": "Forbidden", "code": 403, "message": "forbidden"});
        return ("403 Forbidden", status);
    }
    respond(n, sent)
}

/// `pruneAll` (diff/prune.go): a failed cluster-scoped listing keeps what was
/// found before it; a failed namespaced one returns none of it. Both only warn.
#[test]
fn a_failed_listing_keeps_what_upstream_keeps() {
    for (failing, shown) in [
        ("core/v1/PersistentVolume", true),
        ("core/v1/Secret", false),
    ] {
        let failing = format!("--prune-allowlist={failing}");
        let args = ["-f", "manifest.yaml", "--prune", ALLOW, &failing];
        let (out, _) = diff_against(respond_forbidding, &configmap("a", "x"), &args);
        let stdout = differs(&out);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("pruning failed"), "{stderr}");
        assert_eq!(stdout.contains(&item("gone")), shown, "{failing}: {stdout}");
    }
}

/// `CmdNamespace` is "default" without `-n`, so upstream warns then too.
#[test]
fn prune_without_an_allowlist_warns_with_and_without_a_namespace() {
    for namespace in [&[][..], &["-n", "default"][..]] {
        let args = [&["-f", "manifest.yaml", "--prune"][..], namespace].concat();
        let (out, _) = diff(&configmap("a", "x"), &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(DEPRECATED), "{stderr}");
    }
    let (out, _) = diff(
        &configmap("a", "x"),
        &["-f", "manifest.yaml", "--prune", ALLOW],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains(DEPRECATED), "{stderr}");
}

#[test]
fn without_prune_nothing_is_listed() {
    let (out, _) = diff(&configmap("a", "x"), &["-f", "manifest.yaml", ALLOW]);
    let stdout = differs(&out);
    assert!(!stdout.contains(&item("gone")), "{stdout}");
}

#[test]
fn kustomize_diffs_the_built_objects() {
    let (out, _) = diff(&configmap("a", "x"), &["-k", "."]);
    let stdout = differs(&out);
    assert!(stdout.contains(&item("k-a")), "{stdout}");
}

#[test]
fn filename_and_kustomize_exclude_each_other() {
    let (out, sent) = diff(&configmap("a", "x"), &["-k", ".", "-f", "manifest.yaml"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("only one of -f or -k"), "{stderr}");
    assert!(sent.is_empty(), "{sent:?}");
}

#[test]
fn concurrent_objects_are_all_diffed() {
    let manifest = format!("{}---\n{}", configmap("a", "x"), configmap("b", "x"));
    let args = ["-f", "manifest.yaml", "--concurrency=4"];
    let (out, _) = diff(&manifest, &args);
    let stdout = differs(&out);
    assert!(stdout.contains(&item("a")), "{stdout}");
    assert!(stdout.contains(&item("b")), "{stdout}");
}
