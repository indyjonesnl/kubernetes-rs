//! `kubectl get TYPE NAME...`, `TYPE/NAME...` and `TYPE1,TYPE2 NAME...`
//! (cli-runtime/pkg/resource/builder.go `ResourceTypeOrNameArgs`,
//! `visitByName`, `visitByResource`; cmd/get/get.go `Run`/`printGeneric`).

use std::io::{Read, Write};
use std::process::Command;

fn table(name: &str) -> String {
    format!(
        r#"{{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{{}},"columnDefinitions":[{{"name":"Name","type":"string","format":"name"}}],"rows":[{{"cells":["{name}"],"object":{{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{{"name":"{name}"}}}}}}]}}"#
    )
}

fn respond(path: &str, table_accept: bool) -> (u16, String) {
    let object = |kind: &str, name: &str| {
        if table_accept {
            table(name)
        } else {
            format!(r#"{{"apiVersion":"v1","kind":"{kind}","metadata":{{"name":"{name}"}}}}"#)
        }
    };
    let body = match path {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","shortNames":["po"],"verbs":["get","list"]},{"resource":"nodes","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Node"},"singularResource":"node","verbs":["get","list"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/api/v1/namespaces/default/pods/a" => object("Pod", "a"),
        "/api/v1/namespaces/default/pods/b" => object("Pod", "b"),
        "/api/v1/nodes/a" => object("Node", "a"),
        "/api/v1/nodes/b" => object("Node", "b"),
        _ => return (404, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"missing\" not found","reason":"NotFound","code":404}"#.to_string()),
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

/// The first column of every non-blank line.
fn first_column(out: &str) -> Vec<&str> {
    out.lines()
        .map(|l| l.split_whitespace().next().unwrap_or(""))
        .collect()
}

#[test]
fn several_names_print_as_one_table() {
    let (ok, out, err) = get(&["pods", "a", "b"]);
    assert!(ok, "{out}{err}");
    assert_eq!(first_column(&out), ["NAME", "a", "b"], "{out}");
}

#[test]
fn type_name_arguments_group_by_kind() {
    let (ok, out, err) = get(&["po/a", "pod/b", "node/a"]);
    assert!(ok, "{out}{err}");
    assert_eq!(
        first_column(&out),
        ["NAME", "pod/a", "pod/b", "", "NAME", "node/a"],
        "{out}"
    );
}

#[test]
fn several_types_take_every_name() {
    let (ok, out, err) = get(&["pods,nodes", "a", "b", "-o", "name"]);
    assert!(ok, "{out}{err}");
    assert_eq!(first_column(&out), ["pod/a", "pod/b", "node/a", "node/b"]);
}

#[test]
fn a_missing_name_does_not_stop_the_others() {
    let (ok, out, err) = get(&["pods", "a", "missing", "b"]);
    assert!(!ok, "{out}{err}");
    assert_eq!(first_column(&out), ["NAME", "a", "b"], "{out}");
    assert!(err.contains("not found"), "{err}");

    let (ok, out, err) = get(&["pods", "a", "missing", "-o", "json"]);
    assert!(!ok, "{out}{err}");
    let list: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(list["kind"], "List", "{out}");
    assert_eq!(list["items"].as_array().unwrap().len(), 1, "{out}");
}

#[test]
fn malformed_arguments_are_rejected_before_any_request_prints() {
    for (args, message) in [
        (
            &["pods", "node/a"][..],
            "there is no need to specify a resource type as a separate argument",
        ),
        (
            &["pod/a", "b"][..],
            "there is no need to specify a resource type as a separate argument",
        ),
        (
            &["pod/a/b"][..],
            "arguments in resource/name form may not have more than one slash",
        ),
        (
            &["pod/"][..],
            "arguments in resource/name form must have a single resource and name",
        ),
        (
            &["pod/a", "bogus/a"][..],
            "the server doesn't have a resource type \"bogus\"",
        ),
        (
            &["pods", "a", "-l", "x=y"][..],
            "name cannot be provided when a selector is specified",
        ),
        (
            &["pod/a", "-l", "x=y"][..],
            "selectors and the all flag cannot be used when passing resource/name arguments",
        ),
        (
            &["pods", "a", "b", "-w"][..],
            "you may only watch a single resource or type of resource at a time",
        ),
    ] {
        let (ok, out, err) = get(args);
        assert!(!ok, "{args:?}: {out}{err}");
        assert!(out.is_empty(), "{args:?}: {out}");
        assert!(err.contains(message), "{args:?}: {err}");
    }
}
