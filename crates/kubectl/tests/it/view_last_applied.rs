//! `kubectl apply view-last-applied` over the resource builder
//! (`kubectl/pkg/cmd/apply/apply_view_last_applied.go`, release-1.35).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::Output;

/// The annotation as `apply` stores it, with a key order JSON and YAML output
/// treat differently and a trailing newline.
const CONFIG: &str = "{\"kind\":\"Deployment\",\"apiVersion\":\"apps/v1\"}\n";
const JSON: &str = "{\n  \"kind\": \"Deployment\",\n  \"apiVersion\": \"apps/v1\"\n}\n";
const YAML: &str = "apiVersion: apps/v1\nkind: Deployment\n";

fn deployment(name: &str, annotated: bool) -> Value {
    let mut o = json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": "default"}});
    if annotated {
        o["metadata"]["annotations"] =
            json!({"kubectl.kubernetes.io/last-applied-configuration": CONFIG});
    }
    o
}

fn route(target: &str) -> Value {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let list = |items: Vec<Value>| json!({"apiVersion": "apps/v1", "kind": "DeploymentList", "metadata": {}, "items": items});
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": "apps"},
                "versions": [{"version": "v1", "freshness": "Current", "resources": [
                    {"resource": "deployments", "scope": "Namespaced",
                     "singularResource": "deployment", "shortNames": ["deploy"],
                     "responseKind": {"group": "apps", "version": "v1", "kind": "Deployment"},
                     "verbs": ["get", "list"]}]}]}]}),
        "/apis/apps/v1/namespaces/default/deployments" if query.contains("labelSelector=app") => {
            list(vec![deployment("a", true)])
        }
        "/apis/apps/v1/namespaces/default/deployments" => {
            list(vec![deployment("a", true), deployment("bare", false)])
        }
        "/apis/apps/v1/namespaces/default/deployments/a" => deployment("a", true),
        "/apis/apps/v1/namespaces/default/deployments/bare" => deployment("bare", false),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) != 0 && line != "\r\n" {
                    line.clear();
                }
                let target = request.split_whitespace().nth(1).unwrap_or("/");
                let response = route(target);
                let code = response["code"].as_u64().unwrap_or(200);
                let response = response.to_string();
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    url
}

fn view(args: &[&str]) -> Output {
    let url = spawn_server();
    let home = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", &url, "apply", "view-last-applied"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", home.path())
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[track_caller]
fn assert_prints(args: &[&str], stdout: &str) {
    let out = view(args);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), stdout);
}

#[track_caller]
fn assert_fails(args: &[&str], stderr: &str) {
    let out = view(args);
    assert!(!out.status.success(), "{}", text(&out.stdout));
    assert_eq!(text(&out.stderr), stderr);
}

#[test]
fn type_slash_name_and_type_name() {
    assert_prints(&["deployment/a"], YAML);
    assert_prints(&["deploy", "a"], YAML);
}

/// `json.Indent` keeps the annotation's key order and trailing newline.
#[test]
fn json_output_indents_the_annotation() {
    assert_prints(&["deployment/a", "-o", "json"], JSON);
}

#[test]
fn files_name_the_objects_to_read_from_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, deployment("a", false).to_string()).unwrap();
    assert_prints(&["-f", file.to_str().unwrap(), "-o", "json"], JSON);
}

#[test]
fn selector_all_and_explicit_namespace_list_the_type() {
    assert_prints(&["deployments", "-l", "app=x"], YAML);
    // `bare` has no annotation: `AddSourceToErr` with no source and a nil
    // error is nil.
    assert_prints(&["deployments", "--all"], YAML);
    // `ResourceTypeOrNameArgs(enforceNamespace, ...)`: an explicit namespace
    // selects everything.
    assert_prints(&["deployments", "--namespace=default"], YAML);
}

/// `ResourceTypeOrNameArgs` runs before `SelectAllParam`, which refuses a
/// selector already set (builder.go:587-642); kubectl v1.35 prints the same.
#[test]
fn all_is_refused_when_the_namespace_already_selected_everything() {
    assert_fails(
        &["deployments", "--namespace=default", "--all"],
        "error: setting 'all' parameter but found a non empty selector. \n",
    );
}

#[test]
fn a_selector_needs_a_type_and_a_file_takes_no_arguments() {
    for args in [&["--all"][..], &["-l", "app=x"]] {
        assert_fails(
            args,
            "error: at least one resource must be specified to use a selector\n",
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, deployment("a", false).to_string()).unwrap();
    let path = file.to_str().unwrap();
    assert_fails(
        &["-f", path, "deployments"],
        "error: when paths, URLs, or stdin is provided as input, you may not specify resource arguments as well\n",
    );
    assert_fails(
        &["-f", path, "deployment/a"],
        "error: resource/name arguments cannot be provided when a path is specified\n",
    );
}

#[test]
fn a_type_alone_needs_a_name() {
    assert_fails(
        &["deployments"],
        "error: resource(s) were provided, but no name was specified\n",
    );
}

#[test]
fn an_unannotated_manifest_object_is_an_error_naming_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, deployment("bare", false).to_string()).unwrap();
    let path = file.to_str().unwrap();
    assert_fails(
        &["-f", path],
        &format!("error: error when no last-applied-configuration annotation found on resource: bare\n \"{path}\": <nil>\n"),
    );
}

#[test]
fn unknown_output_is_a_usage_error() {
    assert_fails(
        &["deployment/a", "-o", "name"],
        "error: Unexpected -o output mode: name, the flag 'output' must be one of yaml|json\nSee 'kubectl apply view-last-applied -h' for help and examples\n",
    );
}
