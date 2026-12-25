//! `kubectl explain -o plaintext-openapiv2`, and the fallback to it, through
//! the binary.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
#[allow(dead_code)] // read only through `Debug`
struct Sent {
    method: String,
    target: String,
    content_type: String,
    body: Value,
}

/// Serves discovery, and hands every other request to `respond`.
fn serve(
    respond: impl Fn(usize, &Sent) -> (&'static str, Value) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Sent>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<Sent>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let (mut length, mut content_type) = (0, String::new());
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                let header = header.to_ascii_lowercase();
                if let Some(v) = header.strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
                if let Some(v) = header.strip_prefix("content-type:") {
                    content_type = v.trim().to_string();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let mut parts = line.split_whitespace();
            let sent = Sent {
                method: parts.next().unwrap_or("").to_string(),
                target: parts.next().unwrap_or("").to_string(),
                content_type,
                body: serde_json::from_slice(&body).unwrap_or(Value::Null),
            };
            let (status, body) = match sent.target.split('?').next().unwrap() {
                "/api" => ("200 OK", discovery(true)),
                "/apis" => ("200 OK", discovery(false)),
                _ => {
                    let n = seen2.lock().unwrap().len();
                    let answer = respond(n, &sent);
                    seen2.lock().unwrap().push(sent);
                    answer
                }
            };
            let body = body.to_string();
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (url, seen)
}

fn discovery(core: bool) -> Value {
    let items = if core {
        json!([{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
            "resources": [{"resource": "configmaps", "scope": "Namespaced",
                "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
                "singularResource": "configmap", "verbs": ["get", "patch"]}]}]}])
    } else {
        json!([])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

fn respond(_: usize, sent: &Sent) -> (&'static str, Value) {
    if sent.target.starts_with("/openapi/v2") {
        return (
            "200 OK",
            json!({"definitions": {"io.k8s.api.core.v1.ConfigMap": {
                "type": "object",
                "description": "ConfigMap holds data.",
                "properties": {"data": {"type": "object", "additionalProperties": {"type": "string"}}},
                "x-kubernetes-group-version-kind": [{"group": "", "version": "v1", "kind": "ConfigMap"}],
            }}}),
        );
    }
    ("404 Not Found", json!({"kind": "Status", "code": 404}))
}

fn explain(url: &str, extra: &[&str]) -> (bool, String, String) {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "--cache-dir"])
        .arg(dir.path())
        .args(["explain", "configmaps"])
        .args(extra)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn the_v2_renderer_is_selectable_and_is_the_fallback_without_v3() {
    let (url, _) = serve(respond);
    for extra in [&["-o", "plaintext-openapiv2"][..], &[]] {
        let (ok, out, err) = explain(&url, extra);
        assert!(ok, "{err}");
        assert!(
            out.starts_with("KIND:     ConfigMap\nVERSION:  v1\n"),
            "{out}"
        );
        assert!(out.contains("   data\t<map[string]string>\n"), "{out}");
    }
    let (ok, _, err) = explain(&url, &["-o", "nope"]);
    assert!(!ok);
    // no v2 fallback for another format (explain.go `Run`, `default`).
    assert!(
        err.contains("failed to fetch list of groupVersions"),
        "{err}"
    );
}

/// `ParseGroupVersion` (schema/group_version.go).
#[test]
fn an_api_version_with_two_slashes_is_rejected() {
    let (url, _) = serve(respond);
    let (ok, _, err) = explain(
        &url,
        &[
            "-o",
            "plaintext-openapiv2",
            "--api-version",
            "apps/v1/extra",
        ],
    );
    assert!(!ok);
    assert!(
        err.contains("unexpected GroupVersion string: apps/v1/extra"),
        "{err}"
    );
}
