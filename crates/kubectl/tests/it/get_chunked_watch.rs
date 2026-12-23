//! The request lifecycle of `kubectl get` over a chunked list and `--watch`
//! (`cmd/get/get.go` `watch`; cli-runtime `resource/builder.go`
//! `RequestChunksOf`).
use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Serves `respond` for every request and records the request targets.
fn spawn_server(respond: fn(&str) -> (u16, String)) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let target = request.split_whitespace().nth(1).unwrap_or("/");
            record.lock().unwrap().push(target.to_string());
            let (code, body) = respond(target);
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, seen)
}

/// Runs the kubectl binary against `url`.
fn kubectl(url: &str, args: &[&str]) -> (bool, String, String) {
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "--cache-dir"])
        .arg(cache.path())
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

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#;
const APPS: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","verbs":["get","list"]}]}]}]}"#;

/// A two-page list at resourceVersion 7, then one watch event.
fn two_pages(target: &str) -> (u16, String) {
    let body = if target.starts_with("/apis") {
        APPS
    } else if target == "/api" || target.starts_with("/api?") {
        CORE
    } else if target.contains("watch=true") {
        "{\"type\":\"MODIFIED\",\"object\":{\"kind\":\"Pod\",\"apiVersion\":\"v1\",\"metadata\":{\"name\":\"watched\"}}}\n"
    } else if target.contains("continue=next") {
        r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"7"},"items":[{"metadata":{"name":"second"}}]}"#
    } else {
        r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"7","continue":"next"},"items":[{"metadata":{"name":"first"}}]}"#
    };
    (200, body.to_string())
}

fn empty_list(target: &str) -> (u16, String) {
    if target.contains("watch=true") || target.starts_with("/api/v1/namespaces") {
        if !target.contains("watch=true") {
            return (
                200,
                r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"9"},"items":[]}"#
                    .to_string(),
            );
        }
        return (
            200,
            "{\"type\":\"ADDED\",\"object\":{\"kind\":\"Pod\",\"apiVersion\":\"v1\",\"metadata\":{\"name\":\"new\"}}}\n"
                .to_string(),
        );
    }
    two_pages(target)
}

fn pod_requests(seen: &Mutex<Vec<String>>) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|t| t.starts_with("/api/v1/namespaces/default/pods"))
        .cloned()
        .collect()
}

const NAMES: [&str; 4] = ["get", "pods", "-o", r#"jsonpath={.metadata.name}{"\n"}"#];

#[test]
fn watch_starts_at_the_resource_version_of_a_paged_list() {
    let (url, seen) = spawn_server(two_pages);
    let args = [&NAMES[..], &["--watch", "--chunk-size=1"]].concat();
    let (ok, out, err) = kubectl(&url, &args);
    assert!(ok, "{err}");
    // The initial objects, without an ADDED wrapper, then the event.
    assert_eq!(out, "first\nsecond\nwatched\n");

    let requests = pod_requests(&seen);
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert!(requests[0].contains("limit=1"), "{requests:?}");
    assert!(!requests[0].contains("continue="), "{requests:?}");
    assert!(requests[1].contains("limit=1"), "{requests:?}");
    assert!(requests[1].contains("continue=next"), "{requests:?}");
    assert!(requests[2].contains("watch=true"), "{requests:?}");
    assert!(requests[2].contains("resourceVersion=7"), "{requests:?}");
    assert!(!requests[2].contains("limit="), "{requests:?}");
    assert!(!requests[2].contains("continue="), "{requests:?}");
}

#[test]
fn an_empty_list_is_still_watched() {
    let (url, seen) = spawn_server(empty_list);
    let args = [&NAMES[..], &["--watch"]].concat();
    let (ok, out, err) = kubectl(&url, &args);
    assert!(ok, "{err}");
    assert_eq!(out, "new\n");

    let requests = pod_requests(&seen);
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(requests[0].contains("limit=500"), "{requests:?}");
    assert!(requests[1].contains("watch=true"), "{requests:?}");
    assert!(requests[1].contains("resourceVersion=9"), "{requests:?}");
}
