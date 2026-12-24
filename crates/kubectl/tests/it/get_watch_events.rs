//! `kubectl get --watch-only` / `--output-watch-events` (cmd/get/get.go
//! `Validate` :316, `watch` :635-708).

use std::io::{Read, Write};
use std::process::Command;

/// Two changes, then the error event a server ends a watch with.
const EVENTS: &str = concat!(
    r#"{"type":"MODIFIED","object":{"kind":"Pod","apiVersion":"v1","metadata":{"name":"a"}}}"#,
    "\n",
    r#"{"type":"DELETED","object":{"kind":"Pod","apiVersion":"v1","metadata":{"name":"a"}}}"#,
    "\n",
    r#"{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","message":"too old resource version","reason":"Expired","code":410}}"#,
    "\n",
);

fn respond(request: &str) -> String {
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    if path.contains("watch=true") {
        return EVENTS.to_string();
    }
    match path.split('?').next().unwrap_or("/") {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]},{"resource":"services","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Service"},"singularResource":"service","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        _ => r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"name":"a"}}]}"#.to_string(),
    }
}

/// (success, stdout, stderr) of `kubectl get pods <args>`.
fn run(args: &[&str]) -> (bool, String, String) {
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
        .args(["get", "pods"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

const EVENT: &str =
    r#"jsonpath={.type},{.object.kind},{.object.metadata.name}{.object.reason}{"\n"}"#;

#[test]
fn watch_only_suppresses_the_listed_objects() {
    let (ok, stdout, stderr) = run(&["--watch-only", "--output-watch-events", "-o", EVENT]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout,
        "MODIFIED,Pod,a\nDELETED,Pod,a\nERROR,Status,Expired\n"
    );
}

#[test]
fn listed_objects_are_added_events() {
    let (ok, stdout, stderr) = run(&["--watch", "--output-watch-events", "-o", EVENT]);
    assert!(ok, "{stderr}");
    assert_eq!(
        stdout,
        "ADDED,Pod,a\nMODIFIED,Pod,a\nDELETED,Pod,a\nERROR,Status,Expired\n"
    );
}

#[test]
fn output_watch_events_needs_a_watch() {
    let (ok, _, stderr) = run(&["--output-watch-events"]);
    assert!(!ok);
    assert!(
        stderr
            .contains("--output-watch-events option can only be used with --watch or --watch-only"),
        "{stderr}"
    );
}

#[test]
fn an_error_event_keeps_its_status() {
    for format in ["json", "yaml"] {
        let (ok, stdout, stderr) = run(&["--watch-only", "-o", format]);
        assert!(ok, "{stderr}");
        for field in [
            "Status",
            "Failure",
            "too old resource version",
            "Expired",
            "410",
        ] {
            assert!(stdout.contains(field), "{format} {field}: {stdout}");
        }
    }
}
