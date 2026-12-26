//! `kubectl delete --interactive` and `--raw` through the binary
//! (`cmd/delete/delete.go`, `cmd/util/rawhttp/raw.go`).

use std::io::{Read, Write};
use std::process::{Output, Stdio};
use std::sync::{Arc, Mutex};

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","delete"]}]}]}]}"#;
const EMPTY: &str =
    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#;

/// Records every request with its body.
fn spawn_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let mut words = request.split_whitespace();
            let method = words.next().unwrap_or("GET");
            let target = words.next().unwrap_or("/");
            let body = request.split_once("\r\n\r\n").map_or("", |(_, b)| b);
            record
                .lock()
                .unwrap()
                .push(format!("{method} {target} {body}"));
            let (code, reply) = match target.split('?').next().unwrap_or("/") {
                "/api" => (200, CORE),
                "/apis" => (200, EMPTY),
                "/api/v1/namespaces/default/pods/gone" => (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"gone\" not found","reason":"NotFound","code":404}"#,
                ),
                _ => (200, "answer"),
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            );
        }
    });
    (url, seen)
}

fn kubectl(url: &str, args: &[&str], stdin: &str) -> Output {
    let home = tempfile::tempdir().unwrap();
    let mut child = crate::kubectl()
        .env("HOME", home.path())
        .env_remove("KUBECONFIG")
        .args(["--server", url, "-n", "default"])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A command that reads nothing may be gone already.
    let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
    child.wait_with_output().unwrap()
}

fn deletes(seen: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with("DELETE"))
        .cloned()
        .collect()
}

const QUESTION: &str = "You are about to delete the following 2 resource(s):\npod/a\npod/b\n\
     Do you want to continue? (y/N): ";

#[test]
fn interactive_deletes_only_after_a_yes() {
    for (answer, deleted) in [
        ("y\n", true),
        ("Y\n", true),
        ("n\n", false),
        ("yes\n", false),
        ("", false),
    ] {
        let (url, seen) = spawn_server();
        let out = kubectl(
            &url,
            &["delete", "pod", "a", "b", "-i", "--wait=false"],
            answer,
        );
        assert!(out.status.success(), "{out:?}");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        assert!(stdout.starts_with(QUESTION), "{stdout}");
        assert_eq!(
            deletes(&seen).len(),
            if deleted { 2 } else { 0 },
            "{answer:?}"
        );
        assert_eq!(
            stdout.ends_with("deletion is cancelled\n"),
            !deleted,
            "{stdout}"
        );
    }
}

#[test]
fn raw_sends_the_file_as_the_body_and_copies_the_answer() {
    let (url, seen) = spawn_server();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("options.json");
    std::fs::write(&file, r#"{"gracePeriodSeconds":0}"#).unwrap();
    let out = kubectl(
        &url,
        &[
            "delete",
            "--raw",
            "/api/v1/namespaces/default/pods/a",
            "-f",
            file.to_str().unwrap(),
        ],
        "",
    );
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"answer");
    assert_eq!(
        deletes(&seen),
        [r#"DELETE /api/v1/namespaces/default/pods/a {"gracePeriodSeconds":0}"#]
    );
}

#[test]
fn raw_reports_the_server_error_and_refuses_bad_flags() {
    let (url, seen) = spawn_server();
    let out = kubectl(
        &url,
        &["delete", "--raw", "/api/v1/namespaces/default/pods/gone"],
        "",
    );
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(stderr.contains("pods \"gone\" not found"), "{stderr}");
    for (args, want) in [
        (&["-i"][..], "--interactive can not be used with --raw"),
        (&["-o", "name"], "--raw and --output are mutually exclusive"),
        (&["-f", "http://x/y"], "--raw cannot read from a url"),
    ] {
        let mut all = vec!["delete", "--raw", "/api"];
        all.extend(args);
        let out = kubectl(&url, &all, "");
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(stderr.contains(want), "{args:?}: {stderr}");
    }
    assert_eq!(deletes(&seen).len(), 1);
}
