//! `kubectl version` (kubectl/pkg/cmd/version) and the global
//! `--match-server-version` flag (cmd/util/kubectl_match_version.go).

use std::io::{Read, Write};
use std::process::Command;

const SAME: &str = r#"{"major":"1","minor":"35","gitVersion":"v1.35.0","gitCommit":"kubernetes-rs-v0.1.0","gitTreeState":"clean"}"#;
const SKEWED: &str =
    r#"{"major":"1","minor":"33","gitVersion":"v1.33.2","gitCommit":"abc","gitTreeState":"clean"}"#;

fn spawn_server(version: &'static str) -> String {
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
                let (code, body) = if path.starts_with("/version") {
                    (200, version)
                } else {
                    (404, "{}")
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

fn run(server: &str, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server])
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
fn client_version_is_the_kubernetes_version() {
    let url = spawn_server(SAME);
    let (ok, out, err) = run(&url, &["version", "--client"]);
    assert!(ok, "{err}");
    assert_eq!(out, "Client Version: v1.35.0\nKustomize Version: v5.7.1\n");
}

#[test]
fn json_output_carries_both_versions_and_kustomize() {
    let url = spawn_server(SKEWED);
    let (ok, out, err) = run(&url, &["version", "-o", "json"]);
    assert!(ok, "{err}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["clientVersion"]["gitVersion"], "v1.35.0");
    assert_eq!(v["kustomizeVersion"], "v5.7.1");
    assert_eq!(v["serverVersion"]["gitCommit"], "abc");
}

#[test]
fn skew_beyond_one_minor_warns_and_counts_for_warnings_as_errors() {
    let url = spawn_server(SKEWED);
    let message = "version difference between client (1.35) and server (1.33) exceeds the supported minor version skew of +/-1";
    let (ok, out, err) = run(&url, &["version"]);
    assert!(ok, "{err}");
    assert!(out.ends_with("Server Version: v1.33.2\n"), "{out}");
    assert!(err.contains(&format!("Warning: {message}")), "{err}");
    let (ok, _, err) = run(&url, &["version", "--warnings-as-errors"]);
    assert!(!ok);
    assert!(err.contains(message) && !err.contains("Warning:"), "{err}");
}

#[test]
fn unknown_output_format_is_rejected() {
    let url = spawn_server(SAME);
    let (ok, _, err) = run(&url, &["version", "-o", "wide"]);
    assert!(!ok);
    assert!(err.contains("--output must be 'yaml' or 'json'"), "{err}");
}

#[test]
fn mismatch_error_prints_both_infos_in_go_syntax() {
    let url = spawn_server(SKEWED);
    let (_, _, err) = run(&url, &["get", "pods", "--match-server-version"]);
    let theirs = concat!(
        r#"server version (&version.Info{Major:"1", Minor:"33", EmulationMajor:"", "#,
        r#"EmulationMinor:"", MinCompatibilityMajor:"", MinCompatibilityMinor:"", "#,
        r#"GitVersion:"v1.33.2", GitCommit:"abc", GitTreeState:"clean", BuildDate:"", "#,
        r#"GoVersion:"", Compiler:"", Platform:""}) differs from client version "#,
        r#"(version.Info{Major:"1", Minor:"35", EmulationMajor:"", EmulationMinor:"", "#,
        r#"MinCompatibilityMajor:"", MinCompatibilityMinor:"", GitVersion:"v1.35.0", "#,
        r#"GitCommit:"kubernetes-rs-v0.1.0", GitTreeState:"clean", BuildDate:""#,
    );
    assert!(err.contains(theirs), "{err}");
}

#[test]
fn match_server_version_requires_an_identical_build() {
    let url = spawn_server(SAME);
    let (ok, _, err) = run(&url, &["version", "--match-server-version"]);
    assert!(ok, "{err}");

    let url = spawn_server(SKEWED);
    for args in [
        &["version", "--match-server-version"][..],
        &["get", "pods", "--match-server-version"],
    ] {
        let (ok, out, err) = run(&url, args);
        assert!(!ok, "{out}");
        assert!(
            err.contains(r#"server version (&version.Info{Major:"1", Minor:"33","#)
                && err.contains("differs from client version (version.Info{"),
            "{err}"
        );
    }

    // Local commands never build a REST config, so never check.
    for args in [
        &["version", "--client"][..],
        &["options"],
        &["completion", "bash"],
    ] {
        let (ok, _, err) = run(&url, &[args, &["--match-server-version"]].concat());
        assert!(ok, "{err}");
    }
}
