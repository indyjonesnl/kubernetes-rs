//! A refused discovery request is the server's `StatusError`, unwrapped
//! (`DiscoveryClient.downloadLegacy` / `downloadAPIs`, client-go
//! discovery/discovery_client.go), and printed as `CheckErr` does.

use std::io::{Read, Write};

/// Answers 403 for `refused` and an empty aggregated list for anything else.
fn spawn_server(refused: &'static str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]);
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let (status, body) = if path.split('?').next() == Some(refused) {
                    (
                        "403 Forbidden",
                        format!(
                            r#"{{"kind":"Status","apiVersion":"v1","metadata":{{}},"status":"Failure","message":"forbidden: User \"u\" cannot get path \"{refused}\"","reason":"Forbidden","details":{{}},"code":403}}"#
                        ),
                    )
                } else {
                    (
                        "200 OK",
                        r#"{"kind":"APIGroupDiscoveryList","apiVersion":"apidiscovery.k8s.io/v2","items":[]}"#
                            .to_string(),
                    )
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(response.as_bytes());
            });
        }
    });
    url
}

fn get_pods_stderr(refused: &'static str) -> String {
    let url = spawn_server(refused);
    let cache = tempfile::tempdir().unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .args(["get", "pods"])
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(!out.status.success());
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn a_forbidden_core_discovery_prints_the_server_status() {
    assert_eq!(
        get_pods_stderr("/api"),
        "Error from server (Forbidden): forbidden: User \"u\" cannot get path \"/api\"\n"
    );
}

#[test]
fn a_forbidden_group_discovery_prints_the_server_status() {
    assert_eq!(
        get_pods_stderr("/apis"),
        "Error from server (Forbidden): forbidden: User \"u\" cannot get path \"/apis\"\n"
    );
}
