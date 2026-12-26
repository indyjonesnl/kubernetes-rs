//! `kubectl events` (cmd/events/events.go, event_printer.go).

use std::io::{BufRead, BufReader, Read, Write};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

fn pod_event(reason: &str, time: &str, extra: &str) -> String {
    format!(
        r#"{{"kind":"Event","apiVersion":"v1","metadata":{{"name":"{reason}","namespace":"default"}},"type":"Normal","reason":"{reason}","message":" hello \u001b[0m ","involvedObject":{{"kind":"Pod","name":"web"}},"firstTimestamp":"{time}"{extra}}}"#
    )
}

fn events() -> String {
    format!(
        r#"{{"kind":"EventList","apiVersion":"v1","metadata":{{"resourceVersion":"9"}},"items":[{},{}]}}"#,
        pod_event(
            "Pulled",
            "2001-01-01T00:00:00Z",
            r#","count":3,"lastTimestamp":"2002-01-01T00:00:00Z""#
        ),
        pod_event("Created", "2000-01-01T00:00:00Z", "")
    )
}

fn discovery(path: &str) -> Option<&'static str> {
    match path {
        "/api" => Some(
            r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","shortNames":["po"],"verbs":["get","list"]}]}]}]}"#,
        ),
        "/apis" => Some(
            r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","shortNames":["deploy"],"verbs":["get","list"]}]}]}]}"#,
        ),
        _ => None,
    }
}

/// A server with two events; a watch sends them and then stays open.
fn server() -> (String, Arc<Mutex<Vec<String>>>) {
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
            seen.lock().unwrap().push(uri.clone());
            let head = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nconnection: close\r\n";
            if uri.contains("watch=true") {
                let _ = write!(sock, "{head}\r\n");
                for (kind, reason) in [
                    ("ADDED", "Created"),
                    ("DELETED", "Gone"),
                    ("ADDED", "Pulled"),
                ] {
                    let event = pod_event(reason, "2000-01-01T00:00:00Z", "");
                    let _ = writeln!(sock, r#"{{"type":"{kind}","object":{event}}}"#);
                }
                let _ = sock.flush();
                // Keep the watch open while the client reads.
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_secs(20));
                    drop(sock);
                });
                continue;
            }
            let path = uri.split('?').next().unwrap_or("/");
            let body = discovery(path).map(str::to_string).unwrap_or_else(events);
            let _ = write!(sock, "{head}content-length: {}\r\n\r\n{body}", body.len());
        }
    });
    (url, requests)
}

fn command(url: &str, cache: &std::path::Path, args: &[&str]) -> std::process::Command {
    let mut command = crate::kubectl();
    command
        .args(["--server", url, "--cache-dir"])
        .arg(cache)
        .arg("events")
        .args(args)
        .env("KUBECONFIG", "/nonexistent");
    command
}

fn run(args: &[&str]) -> (bool, String, String, Vec<String>) {
    let (url, requests) = server();
    let cache = tempfile::tempdir().unwrap();
    let out = command(&url, cache.path(), args).output().unwrap();
    let requests = requests.lock().unwrap().clone();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
        requests,
    )
}

/// Each line split on runs of two or more spaces.
fn cells(table: &str) -> Vec<Vec<&str>> {
    table
        .lines()
        .map(|l| {
            l.split("  ")
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .collect()
        })
        .collect()
}

#[test]
fn the_table_has_the_upstream_columns_and_intervals() {
    let (ok, stdout, stderr, _) = run(&[]);
    assert!(ok, "{stderr}");
    let rows = cells(&stdout);
    assert_eq!(
        rows[0],
        ["LAST SEEN", "TYPE", "REASON", "OBJECT", "MESSAGE"]
    );
    // Sorted by time; `HumanDuration` of decades is in years.
    assert_eq!(
        rows[1][1..],
        ["Normal", "Created", "Pod/web", "hello ^[[0m"]
    );
    assert!(rows[1][0].ends_with('y'), "{stdout}");
    assert_eq!(rows[2][2], "Pulled");
    assert!(rows[2][0].contains("y (x3 over "), "{stdout}");
}

#[test]
fn all_namespaces_adds_the_namespace_column() {
    let (ok, stdout, stderr, _) = run(&["-A"]);
    assert!(ok, "{stderr}");
    let rows = cells(&stdout);
    assert_eq!(rows[0][..2], ["NAMESPACE", "LAST SEEN"]);
    assert_eq!(rows[1][0], "default");
}

#[test]
fn for_selects_on_the_discovered_kind_and_api_version() {
    for (arg, kind, api_version) in [
        ("po/web", "Pod", "v1"),
        ("deploy/web", "Deployment", "apps%2Fv1"),
    ] {
        let (ok, _, stderr, requests) = run(&["--for", arg]);
        assert!(ok, "{stderr}");
        let list = requests.iter().find(|r| r.contains("/events")).unwrap();
        let selector = format!(
            "fieldSelector=involvedObject.kind%3D{kind}%2CinvolvedObject.apiVersion%3D{api_version}%2CinvolvedObject.name%3Dweb"
        );
        assert!(list.contains(&selector), "{list}");
    }
}

/// `decodeResourceTypeName` accepts `pod/`, and `Run` adds no selector for an
/// empty name (events.go).
#[test]
fn for_with_an_empty_name_selects_nothing() {
    let (ok, stdout, stderr, requests) = run(&["--for", "pod/"]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout.lines().count(), 3, "{stdout}");
    let list = requests.iter().find(|r| r.contains("/events")).unwrap();
    assert!(!list.contains("fieldSelector"), "{list}");
}

#[test]
fn for_rejects_what_is_not_resource_slash_name() {
    for (arg, message) in [
        ("web", "--for must be in resource/name form"),
        (
            "pod/a/b",
            "arguments in resource/name form may not have more than one slash",
        ),
        (
            "widget/a",
            "the server doesn't have a resource type \"widget\"",
        ),
    ] {
        let (ok, _, stderr, _) = run(&["--for", arg]);
        assert!(!ok);
        assert!(stderr.contains(message), "{stderr}");
    }
}

#[test]
fn watch_prints_events_as_they_arrive() {
    let (url, requests) = server();
    let cache = tempfile::tempdir().unwrap();
    let mut child = command(&url, cache.path(), &["-w"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    // Three lines while the watch is still open.
    let lines: Vec<String> = (0..3)
        .map_while(|_| rx.recv_timeout(std::time::Duration::from_secs(10)).ok())
        .collect();
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].starts_with("LAST SEEN"), "{lines:?}");
    assert!(lines[1].contains("Created"), "{lines:?}");
    // The deletion is not printed.
    assert!(lines[2].contains("Pulled"), "{lines:?}");
    let requests = requests.lock().unwrap();
    let watch = requests.iter().find(|r| r.contains("watch=true")).unwrap();
    assert_eq!(
        watch,
        "/api/v1/namespaces/default/events?limit=500&watch=true"
    );
}
