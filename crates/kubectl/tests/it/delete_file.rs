//! `kubectl delete -f` through the binary: files run through the same
//! `RunDelete` / `DeleteResult` pipeline as arguments, so `--wait`,
//! `--ignore-not-found` and `--timeout` apply (`cmd/delete/delete.go`).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) struct Reply {
    code: u16,
    body: String,
    /// Send the response head and then nothing: an idle watch.
    hold: bool,
}

pub(crate) fn reply(code: u16, body: &str) -> Reply {
    Reply {
        code,
        body: body.to_string(),
        hold: false,
    }
}

/// Serves each connection on its own thread, so a watch can stay open.
pub(crate) fn spawn_server(respond: fn(&str, &str) -> Reply) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let record = record.clone();
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).to_string();
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or("GET");
                let target = words.next().unwrap_or("/");
                record.lock().unwrap().push(format!("{method} {target}"));
                let reply = respond(method, target);
                if reply.hold {
                    let _ = write!(
                        sock,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\r\n"
                    );
                    std::thread::sleep(Duration::from_secs(30));
                    return;
                }
                let _ = write!(
                    sock,
                    "HTTP/1.1 {} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    reply.code,
                    reply.body.len(),
                    reply.body
                );
            });
        }
    });
    (url, seen)
}

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch","delete"]}]}]}]}"#;
const APPS: &str =
    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#;
const POD: &str = r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web","namespace":"default","uid":"u1","resourceVersion":"4"}}"#;
const LIST: &str = r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"5"},"items":[{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web","namespace":"default","uid":"u1","resourceVersion":"4"}}]}"#;

/// Everything but the list and the watch of the pod.
pub(crate) fn common(method: &str, target: &str) -> Reply {
    match target.split('?').next().unwrap_or("/") {
        "/api" => reply(200, CORE),
        "/apis" => reply(200, APPS),
        "/api/v1/namespaces/default/pods/web" => reply(200, POD),
        _ => reply(
            404,
            &format!(
                r#"{{"kind":"Status","apiVersion":"v1","status":"Failure","message":"{method} not found","reason":"NotFound","code":404}}"#
            ),
        ),
    }
}

const MANIFEST: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: web\n";

/// The pod exists until it is deleted.
fn deleted_at_once(method: &str, target: &str) -> Reply {
    if target.starts_with("/api/v1/namespaces/default/pods/web") && method == "GET" {
        return reply(
            404,
            r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"web\" not found","reason":"NotFound","code":404}"#,
        );
    }
    common(method, target)
}

/// A finalizer keeps the pod: every read still returns it.
fn never_deleted(method: &str, target: &str) -> Reply {
    if !target.starts_with("/api/v1/namespaces/default/pods?") {
        return common(method, target);
    }
    if target.contains("watch=true") {
        return Reply {
            hold: true,
            ..reply(200, "")
        };
    }
    reply(200, LIST)
}

fn already_gone(method: &str, target: &str) -> Reply {
    if target.starts_with("/api/v1/namespaces/default/pods/web") {
        return reply(
            404,
            r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"web\" not found","reason":"NotFound","code":404}"#,
        );
    }
    common(method, target)
}

fn delete(respond: fn(&str, &str) -> Reply, extra: &[&str]) -> (bool, String, String, Vec<String>) {
    let (url, seen) = spawn_server(respond);
    let cache = tempfile::tempdir().unwrap();
    let manifest = cache.path().join("pod.yaml");
    std::fs::write(&manifest, MANIFEST).unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path().join("cache"))
        .args(["delete", "-f"])
        .arg(&manifest)
        .args(extra)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let requests = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.contains("/namespaces/default/pods"))
        .cloned()
        .collect();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
        requests,
    )
}

#[test]
fn wait_checks_that_the_object_from_the_file_is_gone() {
    let (ok, out, err, requests) = delete(deleted_at_once, &["--wait", "--timeout=20s"]);
    assert!(ok, "{err}{requests:?}");
    assert_eq!(out, "pod \"web\" deleted from default namespace\n");
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(requests[0].starts_with("DELETE "), "{requests:?}");
    assert!(requests[1].starts_with("GET "), "{requests:?}");
}

#[test]
fn a_missing_object_fails_unless_it_is_ignored() {
    let (ok, _, err, _) = delete(already_gone, &[]);
    assert!(!ok);
    assert!(err.contains("\"web\" not found"), "{err}");

    // `TestDeleteObjectIgnoreNotFound` (delete_test.go): the DELETE's 404 is
    // ignored and nothing is printed. The object was still visited, so it is
    // neither "No resources found" nor left out of the wait.
    let (ok, out, err, requests) = delete(already_gone, &["--ignore-not-found"]);
    assert!(ok, "{err}");
    assert_eq!(out, "");
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert!(requests[1].starts_with("GET "), "{requests:?}");
}

#[test]
fn the_timeout_bounds_the_wait_on_an_object_from_a_file() {
    let (ok, _, err, _) = delete(never_deleted, &["--wait", "--timeout=1s"]);
    assert!(!ok);
    assert!(
        err.contains("timed out waiting for the condition on pods/web"),
        "{err}"
    );
}
