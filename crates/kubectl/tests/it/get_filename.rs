//! `kubectl get -f/-k/-R` (`kubectl/pkg/cmd/get/get.go` `Run`): the objects
//! the manifests name are read back from the server (`FilenameParam` with
//! `Latest`, cli-runtime `builder.go` `visitByPaths`).

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Serves discovery and every ConfigMap asked for by name; returns the targets
/// of the other requests.
fn serve() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
            }
            let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
            let path = target.split('?').next().unwrap();
            let body = match path {
                "/api" => serde_json::json!({"apiVersion": "apidiscovery.k8s.io/v2",
                    "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": ""},
                    "versions": [{"version": "v1", "freshness": "Current", "resources": [{
                        "resource": "configmaps", "scope": "Namespaced",
                        "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
                        "singularResource": "configmap", "verbs": ["get", "list"]}, {
                        "resource": "secrets", "scope": "Namespaced",
                        "responseKind": {"group": "", "version": "v1", "kind": "Secret"},
                        "singularResource": "secret", "verbs": ["get", "list"]}]}]}]}),
                "/apis" => serde_json::json!({"apiVersion": "apidiscovery.k8s.io/v2",
                    "kind": "APIGroupDiscoveryList", "items": []}),
                _ => {
                    seen2.lock().unwrap().push(path.to_string());
                    let parts: Vec<&str> = path.split('/').collect();
                    let kind = match parts.get(5) {
                        Some(&"secrets") => "Secret",
                        _ => "ConfigMap",
                    };
                    serde_json::json!({"apiVersion": "v1", "kind": kind,
                        "metadata": {"name": parts.last(), "namespace": parts.get(4),
                            "labels": {"app": parts.last()}}})
                }
            }
            .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (url, seen)
}

fn configmap(name: &str, extra: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}\n{extra}")
}

/// Runs `kubectl get` in a directory holding `a.yaml`, `sub/b.yaml` and the
/// two objects of `two.yaml`.
fn get(args: &[&str]) -> (bool, String, String, Vec<String>) {
    let (url, seen) = serve();
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("m/sub")).unwrap();
    std::fs::write(dir.path().join("m/a.yaml"), configmap("a", "")).unwrap();
    std::fs::write(
        dir.path().join("m/sub/b.yaml"),
        configmap("b", "  namespace: other\n"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("m/two.yaml"),
        format!("{}---\n{}", configmap("c", ""), configmap("d", "")),
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("x")).unwrap();
    std::fs::write(
        dir.path().join("x/mixed.yaml"),
        format!(
            "{}---\napiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n",
            configmap("c", "")
        ),
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("x")).unwrap();
    std::fs::write(
        dir.path().join("x/bad.yaml"),
        format!(
            "{}---\napiVersion: v1\nkind: Widget\nmetadata:\n  name: w\n",
            configmap("a", "")
        ),
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache", "get"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        seen,
    )
}

const A: &str = "/api/v1/namespaces/default/configmaps/a";
const B: &str = "/api/v1/namespaces/other/configmaps/b";
const C: &str = "/api/v1/namespaces/default/configmaps/c";
const D: &str = "/api/v1/namespaces/default/configmaps/d";

#[test]
fn reads_the_objects_of_the_files_from_the_server() {
    let (ok, out, err, seen) = get(&["-f", "m/a.yaml", "-o", "name"]);
    assert!(ok, "{out}{err}");
    assert_eq!((out.as_str(), seen), ("configmap/a\n", vec![A.to_string()]));

    let (ok, out, err, seen) = get(&["-R", "-f", "m", "-o", "name"]);
    assert!(ok, "{out}{err}");
    assert_eq!(seen, [A, B, C, D]);
    assert_eq!(out, "configmap/a\nconfigmap/b\nconfigmap/c\nconfigmap/d\n");
}

// `printGeneric`: one file holding one object prints the object, several
// sources a `List`.
#[test]
fn a_single_file_prints_the_object_itself() {
    let (ok, out, err, _) = get(&["-f", "m/a.yaml", "-o", "json"]);
    assert!(ok, "{out}{err}");
    let object: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(object["kind"], "ConfigMap", "{out}");

    let (ok, out, err, _) = get(&["-f", "m/a.yaml,m/sub/b.yaml", "-o", "json"]);
    assert!(ok, "{out}{err}");
    let object: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(object["kind"], "List", "{out}");
}

#[test]
fn a_selector_filters_what_was_read() {
    let (ok, out, err, _) = get(&["-R", "-f", "m", "-l", "app=b", "-o", "name"]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "configmap/b\n");
}

#[test]
fn a_kustomization_is_built_first() {
    let (url, seen) = serve();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("cm.yaml"), configmap("k", "")).unwrap();
    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources:\n- cm.yaml\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .args(["get", "-o", "name", "-k"])
        .arg(dir.path())
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        *seen.lock().unwrap(),
        ["/api/v1/namespaces/default/configmaps/k"]
    );
}

#[test]
fn resource_arguments_and_a_foreign_namespace_are_refused() {
    let (ok, _, err, seen) = get(&["configmaps", "-f", "m/a.yaml"]);
    assert!(!ok && seen.is_empty(), "{err}");
    assert!(
        err.contains("may not specify a resource by arguments"),
        "{err}"
    );

    let (ok, _, err, seen) = get(&["-f", "m/sub/b.yaml", "-n", "mine"]);
    assert!(!ok && seen.is_empty(), "{err}");
    assert!(
        err.contains("does not match the namespace \"mine\""),
        "{err}"
    );
}

// `get --watch` takes one source holding one object (`Result.Watch`).
#[test]
fn watching_several_objects_is_refused() {
    let (ok, _, err, _) = get(&["-w", "-f", "m/a.yaml,m/sub/b.yaml"]);
    assert!(!ok, "{err}");
    assert!(
        err.contains("you may only watch a single resource"),
        "{err}"
    );

    let (ok, _, err, _) = get(&["-w", "-f", "m/two.yaml"]);
    assert!(!ok, "{err}");
    assert!(err.contains("2 resources were found"), "{err}");
}

// get.go watch() returns the error of `r.Infos()` before watching anything.
#[test]
fn watching_fails_on_a_bad_object_next_to_a_good_one() {
    let (ok, _, err, seen) = get(&["-w", "-f", "x/bad.yaml"]);
    assert!(!ok && seen.is_empty(), "{err} {seen:?}");
    assert!(err.contains("no matches for kind \"Widget\""), "{err}");
}

// builder.go: the selector filters what `-f` read (`FilterByLabelSelector`)
// before `Result.Watch` counts it.
#[test]
fn a_selector_filters_what_is_watched() {
    // One source left holding one object: it is watched.
    let (ok, out, err, _) = get(&["-w", "-f", "m/two.yaml", "-l", "app=c", "-o", "name"]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "configmap/c\n");

    // Two sources: only the selected object is printed before the refusal.
    let files = "m/a.yaml,m/sub/b.yaml";
    let (ok, out, err, _) = get(&["-w", "-f", files, "-l", "app=a", "-o", "name"]);
    assert!(!ok, "{out}{err}");
    assert_eq!(out, "configmap/a\n");
    assert!(
        err.contains("you may only watch a single resource"),
        "{err}"
    );
}

// `SingleResourceType` checks resource arguments only: manifests of two kinds
// are printed and refused by `Result.Watch`.
#[test]
fn watching_manifests_of_two_kinds_prints_them_first() {
    let (ok, out, err, _) = get(&["-w", "-f", "x/mixed.yaml", "-o", "name"]);
    assert!(!ok, "{out}{err}");
    assert_eq!(out, "configmap/c\nsecret/s\n");
    assert!(err.contains("2 resources were found"), "{err}");
}
