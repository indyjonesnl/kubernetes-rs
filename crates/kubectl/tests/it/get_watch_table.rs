//! The human-readable `kubectl get --watch` asks for Tables and prints the
//! listed objects, then each event, through the Table printer
//! (cmd/get/get.go `watch`, `transformRequests`).

use std::io::{Read, Write};
use std::process::Command;

const COLUMNS: &str = r#""columnDefinitions":[{"name":"Name","type":"string","format":"name"},{"name":"Status","type":"string"}],"#;

/// A Table of one pod, with or without the column definitions.
fn table(columns: &str, name: &str, status: &str) -> String {
    format!(
        r#"{{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{{"resourceVersion":"5"}},{columns}"rows":[{{"cells":["{name}","{status}"],"object":{{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{{"name":"{name}","namespace":"default"}}}}}}]}}"#
    )
}

fn respond(request: &str) -> String {
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    let as_table = request.to_ascii_lowercase().contains("as=table");
    if path.contains("watch=true") {
        assert!(as_table, "{request}");
        // Only the first event of a stream carries the columns.
        return format!(
            "{{\"type\":\"MODIFIED\",\"object\":{}}}\n{{\"type\":\"DELETED\",\"object\":{}}}\n",
            table(COLUMNS, "a", "Running"),
            table("", "a", "Terminating")
        );
    }
    match path.split('?').next().unwrap_or("/") {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        _ if as_table => table(COLUMNS, "a", "Pending"),
        _ => r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"5"},"items":[]}"#.to_string(),
    }
}

/// (stdout, stderr) of a successful `kubectl get pods <args>`.
fn run(args: &[&str]) -> (String, String) {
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
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "{stderr}");
    (String::from_utf8_lossy(&out.stdout).to_string(), stderr)
}

fn words(out: &str) -> Vec<Vec<&str>> {
    out.lines()
        .map(|l| l.split_whitespace().collect())
        .collect()
}

#[test]
fn the_list_and_the_events_print_as_one_table() {
    let (out, _) = run(&["--watch"]);
    assert_eq!(
        words(&out),
        [
            vec!["NAME", "STATUS"],
            vec!["a", "Pending"],
            vec!["a", "Running"],
            vec!["a", "Terminating"],
        ]
    );
}

#[test]
fn watch_events_get_an_event_column_and_sort_by_is_warned_about() {
    let (out, err) = run(&[
        "--watch",
        "--output-watch-events",
        "--sort-by={.metadata.name}",
    ]);
    assert_eq!(
        words(&out),
        [
            vec!["EVENT", "NAME", "STATUS"],
            vec!["ADDED", "a", "Pending"],
            vec!["MODIFIED", "a", "Running"],
            vec!["DELETED", "a", "Terminating"],
        ]
    );
    assert!(
        err.contains("warning: --watch requested, --sort-by will be ignored"),
        "{err}"
    );
}
