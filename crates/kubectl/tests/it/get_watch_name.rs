//! `kubectl get <type> <name> --watch` watches that object alone
//! (cmd/get/get.go `watch`, resource/helper.go `WatchSingle`).

use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

fn respond(request: &str) -> String {
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    if path.contains("watch=true") {
        // The synthetic ADDED event of a watch from resourceVersion 0.
        let event = |kind: &str, phase: &str| {
            format!("{{\"type\":\"{kind}\",\"object\":{{\"kind\":\"Pod\",\"apiVersion\":\"v1\",\"metadata\":{{\"name\":\"foo\"}},\"status\":{{\"phase\":\"{phase}\"}}}}}}\n")
        };
        return event("ADDED", "Pending") + &event("MODIFIED", "Running");
    }
    match path.split('?').next().unwrap_or("/") {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]},{"resource":"services","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Service"},"singularResource":"service","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/api/v1/namespaces/default/pods/foo" => r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"foo","resourceVersion":"7"},"status":{"phase":"Pending"}}"#.to_string(),
        "/api/v1/namespaces/default/pods/bar" => r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"bar","resourceVersion":"8"},"status":{"phase":"Running"}}"#.to_string(),
        _ => r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"name":"other"}}]}"#.to_string(),
    }
}

/// (success, stdout, stderr, requested URIs) of `kubectl get <args>`.
fn run(args: &[&str]) -> (bool, String, String, Vec<String>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let uri = request.split_whitespace().nth(1).unwrap_or("/").to_string();
            seen.lock().unwrap().push(uri);
            let body = respond(&request);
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
        .arg("get")
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let requests = requests.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
        requests,
    )
}

const PHASE: &str = r#"jsonpath={.metadata.name}={.status.phase}{"\n"}"#;

#[test]
fn a_named_object_is_watched_alone() {
    for args in [vec!["pod", "foo"], vec!["pods/foo"]] {
        let mut args = args;
        args.extend(["--watch", "-o", PHASE]);
        let (ok, stdout, stderr, requests) = run(&args);
        assert!(ok, "{stderr}");
        // The object, then the events after the synthetic one.
        assert_eq!(stdout, "foo=Pending\nfoo=Running\n");
        let watch = requests.iter().find(|r| r.contains("watch=true")).unwrap();
        assert_eq!(
            watch,
            "/api/v1/namespaces/default/pods?fieldSelector=metadata.name=foo&watch=true&resourceVersion=0"
        );
        assert!(
            !requests.iter().any(|r| r.contains("/pods?limit")),
            "{requests:?}"
        );
    }
}

#[test]
fn watch_only_skips_the_object() {
    let (ok, stdout, stderr, _) = run(&["pod", "foo", "--watch-only", "-o", PHASE]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "foo=Running\n");
}

#[test]
fn what_cannot_be_watched_is_refused() {
    for (args, message) in [
        (
            vec!["pods,services", "-w"],
            "you may only specify a single resource type",
        ),
        (
            vec!["pod", "foo", "-w", "-A"],
            "a resource cannot be retrieved by name across all namespaces",
        ),
        (
            vec!["pod", "foo", "-w", "-l", "a=b"],
            "name cannot be provided when a selector is specified",
        ),
    ] {
        let (ok, _, stderr, _) = run(&args);
        assert!(!ok, "{args:?}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
    }
}

/// get.go `watch` prints every current object before `Result.Watch` refuses
/// several of them.
#[test]
fn several_objects_are_printed_then_refused() {
    let refused = "you may only watch a single resource or type of resource at a time";
    let (ok, stdout, stderr, requests) = run(&["pod", "foo", "bar", "--watch", "-o", PHASE]);
    assert!(!ok);
    assert_eq!(stdout, "foo=Pending\nbar=Running\n");
    assert!(stderr.contains(refused), "{stderr}");
    assert!(!requests.iter().any(|r| r.contains("watch=true")));

    // `--watch-only` prints none of them.
    let (ok, stdout, stderr, _) = run(&["pod", "foo", "bar", "--watch-only", "-o", PHASE]);
    assert!(!ok);
    assert_eq!(stdout, "");
    assert!(stderr.contains(refused), "{stderr}");
}
