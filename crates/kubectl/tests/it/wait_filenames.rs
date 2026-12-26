//! `kubectl wait` with the resource builder's `-f`, `-R` and `--field-selector`
//! (`NewWaitFlags`, staging/src/k8s.io/kubectl/pkg/cmd/wait/wait.go).

use crate::apply_prune::{serve, Sent};
use serde_json::{json, Value};
use std::path::Path;
use std::process::Output;
use std::sync::{Arc, Mutex};

const FOR: &str = "--for=jsonpath={.data.state}=done";

fn object(name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": "default", "uid": name},
        "data": {"state": "done"}})
}

fn manifest(name: &str, extra: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}\n{extra}")
}

/// Objects by name, and the list `wait` selects by `metadata.name`.
fn server() -> (String, Arc<Mutex<Vec<Sent>>>) {
    serve(|_, sent| {
        let path = sent.target.split('?').next().unwrap();
        match path.rsplit('/').next().unwrap() {
            "configmaps" => {
                let name = sent
                    .target
                    .split_once("metadata.name%3D")
                    .map_or("a", |(_, rest)| rest.split('&').next().unwrap());
                (
                    "200 OK",
                    json!({"apiVersion": "v1", "kind": "ConfigMapList",
                        "metadata": {"resourceVersion": "5"}, "items": [object(name)]}),
                )
            }
            name => ("200 OK", object(name)),
        }
    })
}

fn wait(url: &str, args: &[&str]) -> Output {
    let cache = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", url, "--cache-dir"])
        .arg(cache.path())
        .arg("wait")
        .args(args)
        .args([FOR, "--timeout=1s"])
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn arg(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// `ResourceBuilderFlags` recurses into directories unless told not to.
#[test]
fn the_objects_of_a_directory_are_waited_for_recursively_by_default() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.yaml"), manifest("a", "")).unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/b.yaml"), manifest("b", "")).unwrap();
    let (url, _) = server();

    let out = wait(&url, &["-f", arg(dir.path())]);
    assert_eq!(
        stdout(&out),
        "configmap/a condition met\nconfigmap/b condition met\n"
    );

    let out = wait(&url, &["-f", arg(dir.path()), "--recursive=false"]);
    assert_eq!(stdout(&out), "configmap/a condition met\n");
}

#[test]
fn a_manifest_of_another_namespace_than_the_flag_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.yaml");
    std::fs::write(&file, manifest("a", "  namespace: other\n")).unwrap();
    let (url, _) = server();

    let out = wait(&url, &["-n", "default", "-f", arg(&file)]);
    assert!(!out.status.success(), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("the namespace from the provided object \"other\" does not match"),
        "{stderr}"
    );
}

#[test]
fn a_field_selector_lists_the_matching_objects() {
    let (url, seen) = server();
    let out = wait(&url, &["configmaps", "--field-selector", "metadata.name=a"]);
    assert_eq!(stdout(&out), "configmap/a condition met\n");
    let sent = seen.lock().unwrap().clone();
    assert!(
        sent[0].target.contains("fieldSelector=metadata.name=a"),
        "{sent:?}"
    );
}

/// `wait` never calls `SelectAllParam` (`ResourceBuilderFlags.ToBuilder`), so
/// `--all` does not exclude a selector.
#[test]
fn all_is_combined_with_a_selector() {
    for (flag, value, query) in [
        (
            "--field-selector",
            "metadata.name=a",
            "fieldSelector=metadata.name=a",
        ),
        ("--selector", "app=web", "labelSelector=app=web"),
    ] {
        let (url, seen) = server();
        let out = wait(&url, &["configmaps", "--all", flag, value]);
        assert_eq!(stdout(&out), "configmap/a condition met\n");
        let sent = seen.lock().unwrap().clone();
        assert!(sent[0].target.contains(query), "{sent:?}");
    }
}

/// `--all` is only `allowEmptySelector`, which names make irrelevant.
#[test]
fn all_is_ignored_when_a_name_is_given() {
    for args in [
        &["configmaps", "a", "--all"][..],
        &["configmaps/a", "--all"],
    ] {
        let (url, _) = server();
        let out = wait(&url, args);
        assert_eq!(stdout(&out), "configmap/a condition met\n", "{args:?}");
    }
}

/// `ResourceTypeOrNameArgs`, the argument forms `wait` accepts.
#[test]
fn resource_requests_follow_the_resource_builder() {
    use kubernetes_rs_kubectl::resource_builder::resource_requests;
    let requests =
        |args: &[&str]| resource_requests(&args.iter().map(|a| a.to_string()).collect::<Vec<_>>());
    let pair = |t: &str, n: Option<&str>| (t.to_string(), n.map(str::to_string));
    assert_eq!(
        requests(&["pods,services,pods"]).unwrap(),
        [pair("pods", None), pair("services", None)]
    );
    assert_eq!(
        requests(&["pods,services", "x"]).unwrap(),
        [pair("pods", Some("x")), pair("services", Some("x"))]
    );
    assert_eq!(
        requests(&["pods", "x", "y"]).unwrap(),
        [pair("pods", Some("x")), pair("pods", Some("y"))]
    );
    for bad in [
        &["pods", "pods/x"][..],
        &["pods/x/y"],
        &["pods/"],
        &["/x"],
        &["pods,services/x"],
    ] {
        assert!(requests(bad).is_err(), "{bad:?}");
    }
}
