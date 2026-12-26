//! `kubectl create --edit` (cmd/create/create.go `RunEditOnCreate`) and
//! `kubectl create --raw` (cmd/util/rawhttp/raw.go `RawPost`).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::Output;
use std::sync::{Arc, Mutex};

/// `(request target, body)` of every POST.
type Posts = Arc<Mutex<Vec<(String, String)>>>;

fn spawn_server() -> (String, Posts) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posts: Posts = Arc::default();
    let seen = posts.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut head = Vec::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push(line);
                }
                let length = head
                    .iter()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, v)| v.trim().parse().unwrap());
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body = String::from_utf8(body).unwrap();
                let request = head.first().cloned().unwrap_or_default();
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or_default().to_string();
                let target = words.next().unwrap_or("/").to_string();
                let discovery = |items: Value| {
                    json!({"apiVersion": "apidiscovery.k8s.io/v2",
                        "kind": "APIGroupDiscoveryList", "items": items})
                    .to_string()
                };
                let mut code = "200 OK";
                let response = if method == "POST" && body.contains(r#""name":"taken""#) {
                    code = "409 Conflict";
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"configmaps \"taken\" already exists","reason":"AlreadyExists","code":409}"#.to_string()
                } else if method == "POST" {
                    seen.lock().unwrap().push((target, body.clone()));
                    body
                } else if let Some(document) = crate::openapi_mock::openapi(&target) {
                    document
                } else if target.starts_with("/apis") {
                    discovery(json!([]))
                } else {
                    discovery(
                        json!([{"metadata": {"name": ""}, "versions": [{"version": "v1",
                        "freshness": "Current", "resources": [{"resource": "configmaps",
                        "scope": "Namespaced", "singularResource": "configmap",
                        "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
                        "verbs": ["create"]}]}]}]),
                    )
                };
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 {code}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    (url, posts)
}

const MANIFEST: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\ndata:\n  k: old\n";

/// Run `kubectl create -f <manifest> <args>` with `editor`.
fn create(editor: &str, args: &[&str]) -> (Output, Vec<(String, String)>) {
    create_from(MANIFEST, editor, args)
}

fn create_from(manifest: &str, editor: &str, args: &[&str]) -> (Output, Vec<(String, String)>) {
    let (url, posts) = spawn_server();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, manifest).unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "create", "-f"])
        .arg(&file)
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("KUBE_EDITOR", editor)
        .output()
        .unwrap();
    let sent = posts.lock().unwrap().clone();
    (out, sent)
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn edit_creates_the_edited_object() {
    let (out, sent) = create("sed -i s/old/new/", &["--edit", "--field-manager=mine"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "configmap/c created\n");
    assert_eq!(
        sent[0].0,
        "/api/v1/namespaces/default/configmaps?fieldManager=kubectl-create&fieldValidation=Strict"
    );
    let object: Value = serde_json::from_str(&sent[0].1).unwrap();
    assert_eq!(object["data"]["k"], "new");
    assert_eq!(object["metadata"]["namespace"], "default");
}

/// `RunEditOnCreate`'s visitor: `AddSourceToErr("creating", ..)`.
#[test]
fn edit_keeps_the_server_status_of_a_failed_create() {
    let manifest = MANIFEST.replace("name: c", "name: taken");
    let (out, _) = create_from(&manifest, "sed -i s/old/new/", &["--edit"]);
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(
        err.contains("Error from server (AlreadyExists): error when creating \""),
        "{err}"
    );
}

#[test]
fn edit_keeps_the_managed_fields_out_of_the_editor() {
    let manifest = MANIFEST.replace(
        "  name: c\n",
        "  name: c\n  managedFields:\n  - manager: old\n",
    );
    // The editor only finds `old` in the data: managedFields are not shown.
    let (out, sent) = create_from(&manifest, "sed -i s/old/new/", &["--edit"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let object: Value = serde_json::from_str(&sent[0].1).unwrap();
    assert_eq!(object["data"]["k"], "new");
    assert_eq!(
        object["metadata"]["managedFields"],
        json!([{"manager": "old"}])
    );
}

#[test]
fn edit_without_a_change_creates_nothing() {
    // `true` leaves the file alone; a comment-only change is no change either.
    for editor in ["true", "sed -i $a#note"] {
        let (out, sent) = create(editor, &["--edit"]);
        assert!(out.status.success(), "{editor}: {}", text(&out.stderr));
        assert!(
            text(&out.stderr).contains("Edit cancelled, no changes made."),
            "{editor}: {}",
            text(&out.stderr)
        );
        assert!(sent.is_empty(), "{editor}");
    }

    let (out, sent) = create("sed -i d", &["--edit", "--validate=false"]);
    assert!(text(&out.stderr).contains("Edit cancelled, saved file was empty."));
    assert!(sent.is_empty());

    // Under the default `--validate=strict` the schema sees the emptied file
    // first (editoptions.go:311-326, before `hasLines`) and rejects a null
    // object, so the editor is reopened and then left alone.
    let (out, sent) = create("sed -i d", &["--edit"]);
    let err = text(&out.stderr);
    assert!(err.contains("\" is invalid"), "{err}");
    assert!(
        err.contains("Edit cancelled, no valid changes were saved."),
        "{err}"
    );
    assert!(sent.is_empty());
}

#[test]
fn edit_reopens_on_a_syntax_error_and_cancels_when_left_alone() {
    // Breaks the YAML; the second session finds nothing left to replace.
    let (out, sent) = create("sed -i s/old/[/", &["--edit"]);
    assert!(!out.status.success());
    let err = text(&out.stderr);
    assert!(
        err.contains("Edit cancelled, no valid changes were saved."),
        "{err}"
    );
    assert!(
        err.contains("A copy of your changes has been stored to"),
        "{err}"
    );
    assert!(sent.is_empty());
}

#[test]
fn edit_refuses_another_namespace() {
    let (out, sent) = create("sed -i s/default/other/", &["--edit"]);
    assert!(!out.status.success());
    assert!(
        text(&out.stderr).contains("does not match the namespace \"default\""),
        "{}",
        text(&out.stderr)
    );
    assert!(sent.is_empty());
}

#[test]
fn raw_posts_the_file_as_it_is() {
    let (out, sent) = create(
        "true",
        &["--raw", "/api/v1/namespaces/default/configmaps?x=1"],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), MANIFEST);
    assert_eq!(
        sent,
        [(
            "/api/v1/namespaces/default/configmaps?x=1".to_string(),
            MANIFEST.to_string()
        )]
    );
}

#[test]
fn raw_refuses_the_other_flags() {
    for (args, message) in [
        (&["--edit"][..], "--raw and --edit are mutually exclusive"),
        (&["-R"], "--raw and --recursive are mutually exclusive"),
        (
            &["-l", "a=b"],
            "--raw and --selector (-l) are mutually exclusive",
        ),
        (&["-o", "yaml"], "--raw and --output are mutually exclusive"),
        (
            &["-f", "other.yaml"],
            "--raw can only use a single local file or stdin",
        ),
    ] {
        let (out, sent) = create("true", &[&["--raw", "/api"][..], args].concat());
        assert!(!out.status.success(), "{args:?}");
        assert!(text(&out.stderr).contains(message), "{}", text(&out.stderr));
        assert!(sent.is_empty());
    }
}
