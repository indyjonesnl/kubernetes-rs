//! `kubectl delete --dry-run` (`delete.go` `DeleteResult`, release-1.35).

use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Returns the URL and the log of `"METHOD target"` lines for configmaps.
fn spawn_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = log.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let mut line = req.split_whitespace();
                let method = line.next().unwrap_or("").to_string();
                let target = line.next().unwrap_or("/").to_string();
                let body = match target.split('?').next().unwrap_or("/") {
                    "/api" => {
                        r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"configmaps","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"ConfigMap"},"singularResource":"configmap","verbs":["get","list","delete"]}]}]}]}"#
                    }
                    "/apis" => {
                        r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#
                    }
                    _ => r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#,
                };
                if target.contains("/configmaps") {
                    seen.lock().unwrap().push(format!("{method} {target}"));
                }
                let resp = format!(
                    "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    (url, log)
}

#[test]
fn only_a_real_or_server_dry_run_delete_is_sent() {
    let (url, log) = spawn_server();
    let delete = |flag: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
            // `--wait=false`: a request sent by mistake fails the test instead
            // of waiting for a deletion the mock never performs.
            .args([
                "--server",
                &url,
                "delete",
                "configmap",
                "a",
                "--wait=false",
                flag,
            ])
            .env("KUBECONFIG", "/nonexistent")
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
            std::mem::take(&mut *log.lock().unwrap()),
        )
    };
    for flag in [
        "--dry-run=client",
        "--dry-run",
        "--dry-run=true",
        "--dry-run=T",
    ] {
        let (ok, out, err, sent) = delete(flag);
        assert!(ok, "{flag}: {err}");
        assert_eq!(
            out, "configmap \"a\" deleted from default namespace (dry run)\n",
            "{flag}"
        );
        assert!(sent.is_empty(), "{flag}: {sent:?}");
    }
    let (ok, _, err, sent) = delete("--dry-run=Server");
    assert!(!ok);
    assert!(err.contains("Invalid dry-run value (Server)"), "{err}");
    assert!(sent.is_empty(), "{sent:?}");

    let (ok, out, err, sent) = delete("--dry-run=server");
    assert!(ok, "{err}");
    assert_eq!(
        out,
        "configmap \"a\" deleted from default namespace (server dry run)\n"
    );
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].starts_with("DELETE "), "{sent:?}");
    assert!(sent[0].contains("dryRun=All"), "{sent:?}");
}
