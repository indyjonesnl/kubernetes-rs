//! `-o yaml` is `sigs.k8s.io/yaml.Marshal` (cli-runtime/pkg/printers/yaml.go:
//! `YAMLPrinter.PrintObj`): JSON, then `yaml.Marshal` of go.yaml.in/yaml/v2,
//! which quotes strings YAML 1.1 reads as another type (`resolve`, resolve.go)
//! and orders keys by `keyList.Less` (sorter.go).

use std::process::Command;

fn kubectl(args: &[&str]) -> String {
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .arg("--cache-dir")
        .arg(cache.path())
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn create_dry_run_writes_go_yaml() {
    let long = "word ".repeat(20);
    let out = kubectl(&[
        "-n",
        "x",
        "create",
        "configmap",
        "on",
        "--from-literal=a10=yes",
        "--from-literal=a9=1:30",
        "--from-literal=b=2001-01-01",
        &format!("--from-literal=c={}", long.trim_end()),
        "--dry-run=client",
        "-o",
        "yaml",
    ]);
    assert_eq!(
        out,
        "apiVersion: v1\n\
         data:\n\
         \x20 a9: \"1:30\"\n\
         \x20 a10: \"yes\"\n\
         \x20 b: \"2001-01-01\"\n\
         \x20 c: word word word word word word word word word word word word word word word word\n\
         \x20   word word word word\n\
         kind: ConfigMap\n\
         metadata:\n\
         \x20 name: \"on\"\n\
         \x20 namespace: x\n"
    );
}

#[test]
fn patch_local_writes_go_yaml() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cm.json");
    std::fs::write(
        &path,
        r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"c"}}"#,
    )
    .unwrap();
    let out = kubectl(&[
        "patch",
        "--local",
        "-f",
        path.to_str().unwrap(),
        "--type=merge",
        "-p",
        r#"{"data":{"n":"off"}}"#,
        "-o",
        "yaml",
    ]);
    assert!(out.contains("\ndata:\n  \"n\": \"off\"\n"), "{out}");
}

#[test]
fn view_writes_go_yaml() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config");
    std::fs::write(
        &path,
        "apiVersion: v1\nkind: Config\nclusters:\n- name: \"yes\"\n  cluster: {server: \"https://h\"}\n",
    )
    .unwrap();
    let out = kubectl(&["--kubeconfig", path.to_str().unwrap(), "config", "view"]);
    assert!(out.contains("\n  name: \"yes\"\n"), "{out}");
}

/// `get` prints with the same printer and adds no newline of its own.
#[test]
fn get_writes_go_yaml() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            let (code, body) = match path.split('?').next().unwrap_or("/") {
                "/api" => (
                    200,
                    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"configmaps","scope":"Namespaced","responseKind":{"kind":"ConfigMap"},"singularResource":"configmap","verbs":["get","list"]}]}]}]}"#,
                ),
                "/apis" => (
                    200,
                    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#,
                ),
                "/api/v1/namespaces/default/configmaps/y" => (
                    200,
                    r#"{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"y","namespace":"default"},"data":{"k":"null"}}"#,
                ),
                _ => (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}"#,
                ),
            };
            let _ = sock.write_all(
                format!(
                    "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            );
        }
    });
    let out = kubectl(&["--server", &url, "get", "configmap", "y", "-o", "yaml"]);
    assert_eq!(
        out,
        "apiVersion: v1\n\
         data:\n\
         \x20 k: \"null\"\n\
         kind: ConfigMap\n\
         metadata:\n\
         \x20 name: \"y\"\n\
         \x20 namespace: default\n"
    );
}
