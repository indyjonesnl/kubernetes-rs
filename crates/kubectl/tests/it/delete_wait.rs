//! `kubectl delete --wait` through the binary: `IsDeleted` lists and watches
//! the object (`cmd/wait/delete.go:40-112`) instead of polling it.

use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Reply {
    code: u16,
    body: String,
    /// Send the response head and then nothing: an idle watch.
    hold: bool,
}

fn reply(code: u16, body: &str) -> Reply {
    Reply {
        code,
        body: body.to_string(),
        hold: false,
    }
}

/// Serves each connection on its own thread, so a watch can stay open.
fn spawn_server(respond: fn(&str, &str) -> Reply) -> (String, Arc<Mutex<Vec<String>>>) {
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
                // A server with the `WatchList` gate off: list + watch.
                let reply = if target.contains("sendInitialEvents") {
                    reply(422, "")
                } else {
                    respond(method, target)
                };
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
const EMPTY: &str =
    r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"6"},"items":[]}"#;

/// Everything but the list and the watch of the pod.
fn common(method: &str, target: &str) -> Reply {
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

fn is_pod_collection(target: &str) -> bool {
    target.starts_with("/api/v1/namespaces/default/pods?")
}

fn deleted_by_the_watch(method: &str, target: &str) -> Reply {
    if !is_pod_collection(target) {
        return common(method, target);
    }
    if target.contains("watch=true") {
        return reply(200, &format!("{{\"type\":\"DELETED\",\"object\":{POD}}}\n"));
    }
    reply(200, LIST)
}

fn gone_before_the_list(method: &str, target: &str) -> Reply {
    if !is_pod_collection(target) {
        return common(method, target);
    }
    reply(200, EMPTY)
}

fn never_deleted(method: &str, target: &str) -> Reply {
    if !is_pod_collection(target) {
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

fn delete(respond: fn(&str, &str) -> Reply, extra: &[&str]) -> (bool, String, String, Vec<String>) {
    let (url, seen) = spawn_server(respond);
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .args(["delete", "pod", "web", "--wait"])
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
fn waits_on_a_watch_selected_by_name_until_the_delete_event() {
    let (ok, out, err, requests) = delete(deleted_by_the_watch, &["--timeout=20s"]);
    assert!(ok, "{err}{requests:?}");
    assert_eq!(out, "pod \"web\" deleted from default namespace\n");
    // The mock's watch closes after the event, so the reflector may reconnect
    // before the store is seen to be synced.
    assert!(requests.len() >= 5, "{requests:?}");
    assert!(requests[0].starts_with("DELETE "), "{requests:?}");
    assert!(requests[1].ends_with("/pods/web"), "{requests:?}");
    // The rejected watch-list, then the list and the watch it falls back to.
    assert!(
        requests[2].contains("sendInitialEvents=true"),
        "{requests:?}"
    );
    for request in &requests[2..5] {
        assert!(
            request.contains("fieldSelector=metadata.name%3Dweb"),
            "{requests:?}"
        );
    }
    assert!(requests[4].contains("watch=true"), "{requests:?}");
    assert!(requests[4].contains("resourceVersion=5"), "{requests:?}");
}

#[test]
fn an_object_missing_from_the_first_list_is_already_deleted() {
    let (ok, _, err, requests) = delete(gone_before_the_list, &["--timeout=20s"]);
    assert!(ok, "{err}{requests:?}");
}

#[test]
fn the_timeout_names_the_resource() {
    let (ok, _, err, _) = delete(never_deleted, &["--timeout=1s"]);
    assert!(!ok);
    assert!(
        err.contains("timed out waiting for the condition on pods/web"),
        "{err}"
    );
}
