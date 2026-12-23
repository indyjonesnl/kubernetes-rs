//! `kubectl get -o json|yaml` omits `metadata.managedFields` unless
//! `--show-managed-fields` is set (cli-runtime
//! genericclioptions/json_yaml_flags.go:74 `OmitManagedFieldsPrinter`).

use std::io::{Read, Write};
use std::process::Command;

const POD: &str = r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"default","managedFields":[{"manager":"m1","operation":"Update"}]}}"#;

fn respond(target: &str) -> String {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/api/v1/namespaces/default/pods/web" => POD.to_string(),
        _ if query.contains("watch=true") => format!("{{\"type\":\"MODIFIED\",\"object\":{POD}}}\n"),
        _ => format!(r#"{{"apiVersion":"v1","kind":"PodList","metadata":{{"resourceVersion":"1"}},"items":[{POD}]}}"#),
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
                let body = respond(req.split_whitespace().nth(1).unwrap_or("/"));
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

fn get(server: &str, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "get"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).to_string()
}

#[test]
fn json_and_yaml_omit_managed_fields_by_default() {
    let url = spawn_server();
    for args in [
        &["pod", "web", "-o", "json"][..],
        &["pod", "web", "-o", "yaml"],
        &["pods", "-o", "json"],
        &["pods", "-o", "yaml"],
        &["pods", "-o", "json", "--watch"],
    ] {
        let out = get(&url, args);
        assert!(out.contains("web"), "{args:?}: {out}");
        assert!(!out.contains("managedFields"), "{args:?}: {out}");
    }
}

#[test]
fn show_managed_fields_keeps_them() {
    let url = spawn_server();
    for args in [
        &["pod", "web", "-o", "json", "--show-managed-fields"][..],
        &["pods", "-o", "yaml", "--show-managed-fields"],
        &["pods", "-o", "json", "--watch", "--show-managed-fields"],
    ] {
        let out = get(&url, args);
        assert!(out.contains("managedFields"), "{args:?}: {out}");
    }
}

/// Only the JSON/YAML printers are wrapped; a template still sees the field.
#[test]
fn jsonpath_keeps_managed_fields() {
    let url = spawn_server();
    let out = get(
        &url,
        &[
            "pod",
            "web",
            "-o",
            "jsonpath={.metadata.managedFields[0].manager}",
        ],
    );
    assert_eq!(out, "m1");
}
