//! `kubectl get` with a non-human output format (cmd/get/get.go
//! `printGeneric`, :714-805): everything but a single object asked for by name
//! is printed as one `v1.List`.

use std::io::{Read, Write};
use std::process::Command;

use serde_json::{json, Value};

fn respond(path: &str) -> String {
    match path {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list"]},{"resource":"secrets","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Secret"},"singularResource":"secret","verbs":["get","list"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","verbs":["get","list"]}]}]}]}"#.to_string(),
        // Built-in list items carry no apiVersion/kind of their own.
        "/api/v1/namespaces/default/pods" => r#"{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"7"},"items":[{"metadata":{"name":"web"}}]}"#.to_string(),
        "/apis/apps/v1/namespaces/default/deployments" => r#"{"apiVersion":"apps/v1","kind":"DeploymentList","metadata":{"resourceVersion":"7"},"items":[{"metadata":{"name":"api"}}]}"#.to_string(),
        "/api/v1/namespaces/default/secrets" => r#"{"apiVersion":"v1","kind":"SecretList","metadata":{"resourceVersion":"7"},"items":[]}"#.to_string(),
        _ => r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"default"}}"#.to_string(),
    }
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let target = req.split_whitespace().nth(1).unwrap_or("/");
                let body = respond(target.split('?').next().unwrap_or("/"));
                let resp = format!(
                    "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    url
}

fn get(server: &str, args: &[&str]) -> (String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "get"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "{err}");
    (String::from_utf8_lossy(&out.stdout).to_string(), err)
}

fn list(items: Value) -> Value {
    json!({"apiVersion": "v1", "kind": "List", "metadata": {"resourceVersion": ""}, "items": items})
}

fn web() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "web"}})
}

fn api() -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "api"}})
}

#[test]
fn collections_are_one_v1_list() {
    let url = spawn_server();
    let (out, _) = get(&url, &["pods", "-o", "json"]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        list(json!([web()]))
    );
    let (out, _) = get(&url, &["pods,deployments", "-o", "json"]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        list(json!([web(), api()]))
    );
    let (out, _) = get(&url, &["pods", "-o", "yaml"]);
    assert_eq!(
        serde_yaml::from_str::<Value>(&out).unwrap(),
        list(json!([web()]))
    );
}

#[test]
fn an_empty_collection_is_an_empty_list() {
    let url = spawn_server();
    let (out, err) = get(&url, &["secrets", "-o", "json"]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        list(json!([]))
    );
    assert!(err.is_empty(), "{err}");
    let (out, _) = get(&url, &["secrets", "-o", "json", "--ignore-not-found"]);
    assert!(out.is_empty(), "{out}");
}

#[test]
fn jsonpath_and_name_see_the_list_items() {
    let url = spawn_server();
    let (out, _) = get(
        &url,
        &[
            "pods,deployments",
            "-o",
            "jsonpath={.items[*].metadata.name}",
        ],
    );
    assert_eq!(out, "web api");
    let (out, _) = get(&url, &["pods,deployments", "-o", "name"]);
    assert_eq!(out, "pod/web\ndeployment.apps/api\n");
}

#[test]
fn a_single_named_object_is_not_wrapped() {
    let url = spawn_server();
    let (out, _) = get(&url, &["pod", "web", "-o", "json"]);
    assert_eq!(serde_json::from_str::<Value>(&out).unwrap()["kind"], "Pod");
}
