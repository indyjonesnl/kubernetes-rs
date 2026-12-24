//! `kubectl get --ignore-not-found` (cmd/get/get.go `Run`): a NotFound for a
//! named object is swallowed (`r.IgnoreErrors(apierrors.IsNotFound)`, :477),
//! other errors still fail, and an empty collection no longer prints
//! "No resources found" (`!o.IgnoreNotFound`, :566).

use std::io::{Read, Write};
use std::process::Command;

fn respond(path: &str) -> (u16, String) {
    let body = match path {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list"]},{"resource":"nodes","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Node"},"singularResource":"node","verbs":["get","list"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/api/v1/namespaces/default/pods" => r#"{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{},"columnDefinitions":[{"name":"Name","type":"string","format":"name"}],"rows":[]}"#.to_string(),
        "/api/v1/nodes" | "/api/v1/nodes/node-a" => r#"{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{},"columnDefinitions":[{"name":"Name","type":"string","format":"name"}],"rows":[{"cells":["node-a"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{"name":"node-a"}}}]}"#.to_string(),
        "/api/v1/namespaces/default/pods/forbidden" => return (403, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"forbidden","reason":"Forbidden","code":403}"#.to_string()),
        _ => return (404, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"missing\" not found","reason":"NotFound","details":{"name":"missing","kind":"pods"},"code":404}"#.to_string()),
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
                let path = req
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .split('?')
                    .next()
                    .unwrap_or("/")
                    .to_string();
                let (code, body) = respond(&path);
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

fn run(server: &str, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "get"])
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

#[test]
fn named_not_found_is_swallowed_only_with_the_flag() {
    let url = spawn_server();
    let (ok, out, err) = run(&url, &["pod", "missing"]);
    assert!(!ok, "{out}{err}");
    let (ok, out, err) = run(&url, &["pod", "missing", "--ignore-not-found"]);
    assert!(ok, "{out}{err}");
    assert!(out.is_empty(), "{out}");
}

#[test]
fn other_errors_still_fail_with_the_flag() {
    let url = spawn_server();
    let (ok, out, err) = run(&url, &["pod", "forbidden", "--ignore-not-found"]);
    assert!(!ok, "{out}{err}");
}

#[test]
fn empty_collection_message_is_suppressed_by_the_flag() {
    let url = spawn_server();
    let (ok, _, err) = run(&url, &["pods"]);
    assert!(ok && err.contains("No resources found"), "{err}");
    let (ok, out, err) = run(&url, &["pods", "--ignore-not-found"]);
    assert!(ok, "{err}");
    assert!(
        !err.contains("No resources found") && out.is_empty(),
        "{out}{err}"
    );
}

#[test]
fn custom_columns_header_is_suppressed_for_an_empty_list_by_the_flag() {
    let url = spawn_server();
    let cc = "custom-columns=NAME:.metadata.name";
    // get.go:739-757 printGeneric: an empty list still prints the header.
    let (ok, out, err) = run(&url, &["pods", "-o", cc]);
    assert!(ok && out.contains("NAME"), "{out}{err}");
    // get.go:729: with --ignore-not-found nothing is printed.
    let (ok, out, err) = run(&url, &["pods", "-o", cc, "--ignore-not-found"]);
    assert!(ok, "{err}");
    assert!(out.is_empty(), "{out}{err}");
}

#[test]
fn not_found_for_one_resource_does_not_abort_the_others() {
    // get.go:471,477-478: ContinueOnError + IgnoreErrors(IsNotFound) filter
    // per resource, so the remaining resources are still printed.
    let url = spawn_server();
    let (ok, out, err) = run(&url, &["pod/missing", "node/node-a", "--ignore-not-found"]);
    assert!(ok, "{out}{err}");
    assert!(out.contains("node-a"), "{out}{err}");
    assert!(!err.contains("not found"), "{out}{err}");
    // Other errors are still fatal in the same position.
    let (ok, out, err) = run(
        &url,
        &["pod/forbidden", "node/node-a", "--ignore-not-found"],
    );
    assert!(!ok, "{out}{err}");
}

#[test]
fn no_stray_separator_for_a_skipped_resource() {
    // get.go separates kinds only after written output: a NotFound-skipped kind
    // in the middle or at the end must not leave blank lines behind.
    let url = spawn_server();
    for args in [
        &["node/node-a", "pod/missing", "node/node-a"][..],
        &["node/node-a", "pod/missing"][..],
        &["pod/missing", "node/node-a"][..],
    ] {
        let args = [args, &["--ignore-not-found"]].concat();
        let (ok, out, err) = run(&url, &args);
        assert!(ok, "{out}{err}");
        assert!(!out.contains("\n\n\n"), "{args:?}: {out:?}");
        assert!(
            !out.starts_with('\n') && !out.ends_with("\n\n"),
            "{args:?}: {out:?}"
        );
    }
}

#[test]
fn kind_prefix_follows_the_gvks_actually_returned() {
    // get.go:815-826 multipleGVKsRequested(infos): infos holds only the objects
    // that came back, so skipped (NotFound) kinds and repeats of one kind must
    // not turn the `kind/name` prefix on.
    let url = spawn_server();
    for args in [
        &["pod/missing", "node/node-a"][..],
        &["node/node-a", "pod/missing", "node/node-a"][..],
    ] {
        let args = [args, &["--ignore-not-found"]].concat();
        let (ok, out, err) = run(&url, &args);
        assert!(ok, "{args:?}: {out}{err}");
        assert!(out.contains("node-a"), "{args:?}: {out}{err}");
        assert!(!out.contains("node/node-a"), "{args:?}: {out}{err}");
    }
}

#[test]
fn empty_server_side_table_still_counts_as_a_returned_gvk() {
    // An empty Table is one resource.Info (it has `rows`, not `items`, so
    // FlattenListVisitor does not drop it): `pods,nodes` with no pods still
    // spans two GVKs and prefixes the node names (get.go:815-826).
    let url = spawn_server();
    let (ok, out, err) = run(&url, &["pods,nodes"]);
    assert!(ok, "{out}{err}");
    assert!(out.contains("node/node-a"), "{out}{err}");
    // get.go:566: the empty-collection message is only for a command that wrote
    // nothing at all, so the empty pods Table must not announce it.
    assert!(!err.contains("No resources found"), "{out}{err}");
}

#[test]
fn empty_cluster_scoped_kind_does_not_change_the_empty_message_wording() {
    // --sort-by no longer bypasses the server-side Table printer (get.go
    // transformRequests asks for includeObject=Object and SortingPrinter sorts
    // the Table rows, sorter.go:46), so the nodes Table is printed exactly as
    // without the flag and nothing announces an empty result.
    let url = spawn_server();
    let (ok, out, err) = run(&url, &["pods,nodes", "--sort-by=.metadata.name"]);
    assert!(ok, "{out}{err}");
    assert!(out.contains("node/node-a"), "{out}{err}");
    assert!(!err.contains("No resources found"), "{out}{err}");
}
