//! `kubectl api-versions` (cmd/apiresources/apiversions.go) over
//! `ServerGroups()`: the legacy `/api` versions and the `/apis` groups.

use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Serve `documents(call)` for `/api` and `/apis`; `None` answers 404 for
/// `/api` and 500 for `/apis`.
fn spawn(
    documents: impl Fn(usize, &str) -> Option<String> + Send + 'static,
) -> (String, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let generation = Arc::new(AtomicUsize::new(0));
    let served = generation.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            let path = path.split('?').next().unwrap_or("/");
            let (status, body) = match documents(served.load(Ordering::SeqCst), path) {
                Some(body) => ("200 OK", body),
                None if path == "/api" => ("404 Not Found", String::new()),
                None => ("500 Internal Server Error", "boom".to_string()),
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, generation)
}

fn run(url: &str, cache: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let out = crate::kubectl()
        .args(["--server", url, "--cache-dir"])
        .arg(cache)
        .arg("api-versions")
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

fn aggregated(items: &str) -> String {
    format!(
        r#"{{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{items}]}}"#
    )
}

#[test]
fn prints_the_sorted_server_groups_and_ignores_the_cache() {
    let (url, generation) = spawn(|generation, path| {
        Some(match path {
            "/api" => aggregated(r#"{"metadata":{},"versions":[{"version":"v1"}]}"#),
            _ if generation == 0 => aggregated(
                r#"{"metadata":{"name":"batch"},"versions":[{"version":"v1"}]},{"metadata":{"name":"apps"},"versions":[{"version":"v1"},{"version":"v1beta1","freshness":"Stale"}]}"#,
            ),
            _ => aggregated(r#"{"metadata":{"name":"new.io"},"versions":[{"version":"v1"}]}"#),
        })
    });
    let cache = tempfile::tempdir().unwrap();
    let (ok, stdout, stderr) = run(&url, cache.path(), &[]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "apps/v1\napps/v1beta1\nbatch/v1\nv1\n");

    // "Always request fresh data from the server."
    generation.store(1, Ordering::SeqCst);
    let (ok, stdout, stderr) = run(&url, cache.path(), &[]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "new.io/v1\nv1\n");
}

#[test]
fn legacy_versions_come_from_the_server() {
    let (url, _) = spawn(|_, path| {
        Some(match path {
            "/api" => r#"{"kind":"APIVersions","versions":["v1","v2"]}"#.to_string(),
            _ => r#"{"kind":"APIGroupList","groups":[{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}]}]}"#.to_string(),
        })
    });
    let cache = tempfile::tempdir().unwrap();
    let (ok, stdout, stderr) = run(&url, cache.path(), &[]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "apps/v1\nv1\nv2\n");
}

/// `downloadLegacy` tolerates a 404 from `/api`: no `v1` is made up.
#[test]
fn a_server_without_a_core_group_has_no_v1() {
    let (url, _) = spawn(|_, path| {
        (path == "/apis")
            .then(|| aggregated(r#"{"metadata":{"name":"apps"},"versions":[{"version":"v1"}]}"#))
    });
    let cache = tempfile::tempdir().unwrap();
    let (ok, stdout, stderr) = run(&url, cache.path(), &[]);
    assert!(ok, "{stderr}");
    assert_eq!(stdout, "apps/v1\n");
}

#[test]
fn errors() {
    let (url, _) = spawn(|_, _| None);
    let cache = tempfile::tempdir().unwrap();
    let (ok, stdout, stderr) = run(&url, cache.path(), &[]);
    assert!(!ok);
    assert_eq!(stdout, "");
    assert!(
        stderr.starts_with("error: couldn't get available api versions from server: "),
        "{stderr}"
    );

    let (ok, _, stderr) = run(&url, cache.path(), &["a", "b"]);
    assert!(!ok);
    assert_eq!(
        stderr,
        "error: unexpected arguments: [a b]\nSee 'kubectl api-versions -h' for help and examples\n"
    );
}
