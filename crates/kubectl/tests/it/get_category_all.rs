//! `kubectl get all`: the `all` category discovery advertises
//! (cli-runtime resource/builder.go `ReplaceAliases`, client-go
//! restmapper/category_expansion.go `discoveryCategoryExpander`).

use std::io::{Read, Write};
use std::process::Command;

fn resource(plural: &str, kind: &str, categories: &str) -> String {
    format!(
        r#"{{"resource":"{plural}","scope":"Namespaced","responseKind":{{"kind":"{kind}"}},"singularResource":"","categories":[{categories}],"verbs":["get","list"]}}"#
    )
}

fn respond(path: &str, table_accept: bool) -> (u16, String) {
    let discovery = |items: String| {
        format!(
            r#"{{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{items}]}}"#
        )
    };
    let group = |name: &str, versions: &[(&str, String)]| {
        let versions: Vec<String> = versions
            .iter()
            .map(|(v, r)| format!(r#"{{"version":"{v}","freshness":"Current","resources":[{r}]}}"#))
            .collect();
        format!(
            r#"{{"metadata":{{"name":"{name}"}},"versions":[{}]}}"#,
            versions.join(",")
        )
    };
    let widgets = resource("widgets", "Widget", r#""all""#);
    let row = |name: &str| {
        format!(
            r#"{{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{{}},"columnDefinitions":[{{"name":"Name","type":"string","format":"name"}}],"rows":[{{"cells":["{name}"],"object":{{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{{"name":"{name}","namespace":"default"}}}}}}]}}"#
        )
    };
    assert!(table_accept || !path.contains("/namespaces/"), "{path}");
    let body = match path {
        "/api" => discovery(group("", &[("v1", [
            resource("pods", "Pod", r#""all""#),
            resource("configmaps", "ConfigMap", ""),
        ].join(","))])),
        // Served in two versions: listed once.
        "/apis" => discovery(group("example.com", &[("v1", widgets.clone()), ("v1beta1", widgets)])),
        "/api/v1/namespaces/default/pods" => row("p"),
        "/api/v1/namespaces/default/configmaps" => row("c"),
        "/apis/example.com/v1/namespaces/default/widgets" => row("w"),
        _ => return (404, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}"#.to_string()),
    };
    (200, body)
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/");
                let path = path.split('?').next().unwrap_or("/");
                let (code, body) = respond(path, req.contains("as=Table"));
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

fn get(args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &spawn_server(), "get"])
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

/// The first column of every row.
fn rows(out: &str) -> Vec<&str> {
    out.lines()
        .filter_map(|l| l.split_whitespace().next())
        .filter(|w| *w != "NAME")
        .collect()
}

#[test]
fn all_is_the_discovery_category() {
    let (ok, out, err) = get(&["all"]);
    assert!(ok, "{out}{err}");
    assert_eq!(rows(&out), ["pod/p", "widget.example.com/w"], "{out}");
}

#[test]
fn a_category_expands_within_a_type_list() {
    let (ok, out, err) = get(&["configmaps,all"]);
    assert!(ok, "{out}{err}");
    assert_eq!(
        rows(&out),
        ["configmap/c", "pod/p", "widget.example.com/w"],
        "{out}"
    );
}

#[test]
fn a_name_needs_a_single_resource() {
    let (ok, out, err) = get(&["all", "p"]);
    assert!(!ok, "{out}{err}");
    assert!(err.contains("you must specify only one resource"), "{err}");
}
