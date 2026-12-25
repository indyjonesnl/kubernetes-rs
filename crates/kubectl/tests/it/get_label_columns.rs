//! `kubectl get -L/--label-columns` and `--show-kind` (HumanPrintFlags.ToPrinter,
//! humanreadable_flags.go) keep working with `--sort-by` (SortingPrinter wraps
//! the configured printer, get.go:260) and with `--watch` (get.go watch()).

use std::io::{Read, Write};
use std::process::Command;

fn row(name: &str, app: &str) -> String {
    let mixed = if name.starts_with('a') { "\"x\"" } else { "1" };
    let num = if name.starts_with('a') { "1" } else { "1.5" };
    let qty = if name.starts_with('a') { "9Mi" } else { "10Mi" };
    format!(
        r#"{{"cells":["{name}"],"object":{{"kind":"Pod","apiVersion":"v1","metadata":{{"name":"{name}","labels":{{"app":"{app}"}}}},"spec":{{"flag":true,"mixed":{mixed},"qty":"{qty}","num":{num},"containers":[{{"name":"c-{name}"}}]}}}}}}"#
    )
}

fn respond(path: &str, plain: bool) -> (u16, String) {
    let body = match path {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/api/v1/namespaces/default/pods" if plain => r#"{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[{"metadata":{"name":"p-pod","namespace":"default","labels":{"app":"web"}}}]}"#.to_string(),
        "/api/v1/namespaces/default/pods" => format!(
            r#"{{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{{}},"columnDefinitions":[{{"name":"Name","type":"string","format":"name"}}],"rows":[{},{}]}}"#,
            row("b-pod", "web"),
            row("a-pod", "db")
        ),
        _ => return (404, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"nf","reason":"NotFound","code":404}"#.to_string()),
    };
    (200, body)
}

fn watch_body() -> String {
    r#"{"type":"ADDED","object":{"kind":"Pod","apiVersion":"v1","metadata":{"name":"w-pod","namespace":"default","labels":{"app":"cache"}}}}
"#
    .to_string()
}

fn spawn_server() -> String {
    spawn(false)
}

fn spawn_server_plain() -> String {
    spawn(true)
}

fn spawn(plain: bool) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .split('?')
                    .next()
                    .unwrap_or("/")
                    .to_string();
                let (code, body) = if req.contains("watch=true") {
                    (200, watch_body())
                } else {
                    respond(&path, plain)
                };
                let resp = format!(
                    "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    url
}

fn run(server: &str, args: &[&str]) -> String {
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
fn label_column_is_printed() {
    let out = run(&spawn_server(), &["pods", "-L", "app"]);
    assert!(out.lines().next().unwrap().contains("APP"), "{out}");
    assert!(out.contains("web") && out.contains("db"), "{out}");
}

#[test]
fn sort_by_keeps_label_columns_and_show_kind() {
    let out = run(
        &spawn_server(),
        &[
            "pods",
            "--sort-by=.metadata.name",
            "-L",
            "app",
            "--show-kind",
        ],
    );
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[0].contains("APP"), "{out}");
    assert!(
        lines[1].contains("pod/a-pod") && lines[1].contains("db"),
        "{out}"
    );
    assert!(
        lines[2].contains("pod/b-pod") && lines[2].contains("web"),
        "{out}"
    );
}

#[test]
fn watch_prints_label_columns() {
    let out = run(&spawn_server(), &["pods", "--watch", "-L", "app"]);
    assert!(out.contains("APP"), "{out}");
    assert!(out.contains("w-pod") && out.contains("cache"), "{out}");
}

#[test]
fn watch_show_kind_prefixes_kind() {
    let out = run(&spawn_server(), &["pods", "--watch", "--show-kind"]);
    assert!(out.contains("pod/w-pod"), "{out}");
}

#[test]
fn plain_list_fallback_honors_label_columns_and_show_kind() {
    // Server ignores the Table Accept header and returns a plain PodList.
    let out = run(&spawn_server_plain(), &["pods", "-L", "app", "--show-kind"]);
    assert!(out.lines().next().unwrap().contains("APP"), "{out}");
    assert!(out.contains("pod/p-pod") && out.contains("web"), "{out}");
}

#[test]
fn a_watch_event_sent_without_a_table_keeps_the_age_column() {
    let out = run(&spawn_server(), &["pods", "--watch", "-L", "app"]);
    // The listed Table prints the server's columns; the plain object of the
    // event goes through `printObjectMeta`.
    let headers: Vec<&str> = out.lines().filter(|l| l.starts_with("NAME")).collect();
    assert_eq!(headers.len(), 2, "{out}");
    assert!(headers[1].contains("AGE"), "{out}");
}

#[test]
fn sort_by_array_index_jsonpath() {
    // rows carry spec.containers[0].name: b-pod -> zeta, a-pod -> alpha.
    let out = run(
        &spawn_server(),
        &["pods", "--sort-by={.spec.containers[0].name}", "-L", "app"],
    );
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[1].contains("a-pod"), "{out}");
    assert!(lines[2].contains("b-pod"), "{out}");
}

fn run_fail(server: &str, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "get"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(!out.status.success(), "expected failure");
    String::from_utf8_lossy(&out.stderr).to_string()
}

#[test]
fn sort_by_rejects_booleans_and_mixed_types() {
    // sorter.go isLess: bool is "unsortable type", mismatched interfaces are
    // "unsortable interface".
    let err = run_fail(&spawn_server(), &["pods", "--sort-by={.spec.flag}"]);
    assert!(err.contains("unsortable type"), "{err}");
    let err = run_fail(&spawn_server(), &["pods", "--sort-by={.spec.mixed}"]);
    assert!(err.contains("unsortable"), "{err}");
}

#[test]
fn sort_by_orders_quantity_strings_as_quantities() {
    let out = run(&spawn_server(), &["pods", "--sort-by={.spec.qty}"]);
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[1].contains("a-pod"), "{out}");
}

#[test]
fn sort_by_rejects_int_against_float() {
    let err = run_fail(&spawn_server(), &["pods", "--sort-by={.spec.num}"]);
    assert!(err.contains("unsortable interface"), "{err}");
}
