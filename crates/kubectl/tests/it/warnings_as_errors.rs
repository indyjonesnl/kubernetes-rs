//! `kubectl --warnings-as-errors` (cmd.go:200-212 `PersistentPostRunE`): the
//! command exits non-zero when the server sent a warning, and prints it on
//! stderr (the default `WarningWriter`, cmd.go:166, :182).

use std::io::{Read, Write};
use std::process::Command;

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let _ = sock.read(&mut buf);
                let body =
                    r#"{"major":"1","minor":"35","gitVersion":"v1.35.0","platform":"linux/amd64"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\nwarning: 299 - \"v1 Foo is deprecated\"\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    url
}

fn run(server: &str, extra: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server])
        .args(extra)
        .arg("version")
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn warnings_as_errors_exits_non_zero_after_a_server_warning() {
    let url = spawn_server();
    let (ok, stderr) = run(&url, &["--warnings-as-errors"]);
    assert!(stderr.contains("Warning: v1 Foo is deprecated"), "{stderr}");
    assert!(!ok, "{stderr}");
    assert!(stderr.contains("1 warning received"), "{stderr}");
    // Without the flag the warning is printed and the command succeeds.
    let (ok, stderr) = run(&url, &[]);
    assert!(stderr.contains("Warning: v1 Foo is deprecated"), "{stderr}");
    assert!(ok, "{stderr}");
}
