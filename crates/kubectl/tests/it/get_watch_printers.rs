//! `kubectl get --watch -o jsonpath|custom-columns` print the initial objects
//! and every event through that printer (cmd/get/get.go `watch`).

use std::io::{Read, Write};
use std::process::Command;

fn respond(request: &str) -> String {
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    if path.contains("watch=true") {
        return "{\"type\":\"MODIFIED\",\"object\":{\"kind\":\"Pod\",\"apiVersion\":\"v1\",\"metadata\":{\"name\":\"w-pod\"}}}\n".to_string();
    }
    match path.split('?').next().unwrap_or("/") {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        _ => r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"name":"a-long-pod-name"}},{"metadata":{"name":"b"}}]}"#.to_string(),
    }
}

fn run(args: &[&str]) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let body = respond(&String::from_utf8_lossy(&buf[..n]));
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .args(["get", "pods", "--watch"])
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
fn jsonpath_applies_to_initial_objects_and_events() {
    assert_eq!(
        run(&["-o", r#"jsonpath={.kind}/{.metadata.name}{"\n"}"#]),
        "Pod/a-long-pod-name\nPod/b\nPod/w-pod\n"
    );
}

#[test]
fn jsonpath_sees_the_watch_event_when_wrapped() {
    assert_eq!(
        run(&[
            "--output-watch-events",
            "-o",
            r#"jsonpath={.type},{.object.metadata.name}{"\n"}"#
        ]),
        "ADDED,a-long-pod-name\nADDED,b\nMODIFIED,w-pod\n"
    );
}

#[test]
fn custom_columns_print_one_header_and_align_the_initial_objects() {
    let out = run(&["-o", "custom-columns=NAME:.metadata.name,KIND:.kind"]);
    assert_eq!(
        out,
        "NAME              KIND\na-long-pod-name   Pod\nb                 Pod\nw-pod   Pod\n"
    );
    let out = run(&["--no-headers", "-o", "custom-columns=NAME:.metadata.name"]);
    assert_eq!(out, "a-long-pod-name\nb\nw-pod\n");
}
