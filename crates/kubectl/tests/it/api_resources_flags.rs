//! `kubectl api-resources` flags (cmd/apiresources/apiresources.go) and the
//! `ServerPreferredResources` selection they filter.

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn resource(name: &str, kind: &str, verbs: &str, categories: &str) -> String {
    format!(
        r#"{{"resource":"{name}","scope":"Namespaced","responseKind":{{"group":"","version":"v1","kind":"{kind}"}},"singularResource":"","verbs":[{verbs}],"categories":[{categories}]}}"#
    )
}

/// `/apis` has one group whose preferred version lacks `gizmos`; `changed`
/// adds a core resource; `stale` marks the older version stale.
fn respond(path: &str, changed: bool, stale: bool) -> String {
    let list = |items: String| {
        format!(
            r#"{{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{items}]}}"#
        )
    };
    let rw = r#""list","delete""#;
    let all = r#""all""#;
    match path {
        "/api" => {
            let mut core = vec![
                resource("pods", "Pod", rw, all),
                resource("bindings", "Binding", r#""create""#, ""),
            ];
            if changed {
                core.push(resource("secrets", "Secret", rw, all));
            }
            list(format!(
                r#"{{"metadata":{{}},"versions":[{{"version":"v1","resources":[{}]}}]}}"#,
                core.join(",")
            ))
        }
        _ => {
            let freshness = if stale { "Stale" } else { "Current" };
            list(format!(
                r#"{{"metadata":{{"name":"example.com"}},"versions":[{{"version":"v2","resources":[{}]}},{{"version":"v1","freshness":"{freshness}","resources":[{},{}]}}]}}"#,
                resource("widgets", "Widget", rw, all),
                resource("widgets", "Widget", rw, all),
                resource("gizmos", "Gizmo", r#""list""#, all),
            ))
        }
    }
}

struct Server {
    url: String,
    changed: Arc<AtomicBool>,
    stale: Arc<AtomicBool>,
    cache: tempfile::TempDir,
}

fn spawn() -> Server {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let changed = Arc::new(AtomicBool::new(false));
    let stale = Arc::new(AtomicBool::new(false));
    let (c2, s2) = (changed.clone(), stale.clone());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            let path = path.split('?').next().unwrap_or("/");
            let body = respond(path, c2.load(Ordering::SeqCst), s2.load(Ordering::SeqCst));
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    Server {
        url,
        changed,
        stale,
        cache: tempfile::tempdir().unwrap(),
    }
}

impl Server {
    fn run(&self, args: &[&str]) -> (bool, String, String) {
        let out = crate::kubectl()
            .args(["--server", &self.url, "--cache-dir"])
            .arg(self.cache.path())
            .arg("api-resources")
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

    fn names(&self, args: &[&str]) -> Vec<String> {
        let mut full = vec!["-o", "name"];
        full.extend(args);
        let (ok, out, err) = self.run(&full);
        assert!(ok, "{out}{err}");
        out.lines().map(str::to_string).collect()
    }
}

#[test]
fn verbs_categories_and_sort_by_filter_and_order_the_resources() {
    let s = spawn();
    // Every version of a group counts; default order is by group, then name.
    assert_eq!(
        s.names(&[]),
        [
            "bindings",
            "pods",
            "gizmos.example.com",
            "widgets.example.com"
        ]
    );
    assert_eq!(
        s.names(&["--verbs=list,delete", "--sort-by=kind"]),
        ["pods", "widgets.example.com"]
    );
    assert_eq!(
        s.names(&["--categories", "all", "--sort-by", "name"]),
        ["gizmos.example.com", "pods", "widgets.example.com"]
    );
    let (ok, _, err) = s.run(&["--sort-by=age"]);
    assert!(
        !ok && err.contains("--sort-by accepts only name or kind"),
        "{err}"
    );
}

#[test]
fn cached_keeps_the_discovery_cache() {
    let s = spawn();
    let before = s.names(&[]);
    s.changed.store(true, Ordering::SeqCst);
    assert_eq!(s.names(&["--cached"]), before);
    assert!(s.names(&[]).contains(&"secrets".to_string()));
}

#[test]
fn stale_group_version_is_reported_after_the_output() {
    let s = spawn();
    s.stale.store(true, Ordering::SeqCst);
    let (ok, out, err) = s.run(&["-o", "name"]);
    assert!(!ok && out.contains("widgets.example.com"), "{out}{err}");
    assert!(
        err.contains("unable to retrieve the complete list of server APIs: example.com/v1: stale GroupVersion discovery: example.com/v1"),
        "{err}"
    );
}

/// A server without aggregated discovery: every group version is asked, and a
/// failing one is reported after the rest.
#[test]
fn unaggregated_discovery_covers_every_version_and_reports_failures() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = requests.clone();
    std::thread::spawn(move || {
        let list = |names: &[&str]| {
            let resources: Vec<String> = names
                .iter()
                .map(|n| {
                    format!(r#"{{"name":"{n}","namespaced":true,"kind":"K","verbs":["list"]}}"#)
                })
                .collect();
            format!(
                r#"{{"kind":"APIResourceList","groupVersion":"x","resources":[{}]}}"#,
                resources.join(",")
            )
        };
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            counter.fetch_add(1, Ordering::SeqCst);
            let (code, body) = match path.split('?').next().unwrap_or("/") {
                "/api" => (200, r#"{"kind":"APIVersions","versions":["v1"]}"#.to_string()),
                "/api/v1" => (200, list(&["pods", "pods/status"])),
                "/apis" => (
                    200,
                    r#"{"kind":"APIGroupList","groups":[{"name":"example.com","versions":[{"groupVersion":"example.com/v2","version":"v2"},{"groupVersion":"example.com/v1","version":"v1"},{"groupVersion":"example.com/v0","version":"v0"}],"preferredVersion":{"groupVersion":"example.com/v2","version":"v2"}}]}"#.to_string(),
                ),
                "/apis/example.com/v2" => (200, list(&["widgets"])),
                "/apis/example.com/v1" => (200, list(&["widgets", "gizmos"])),
                _ => (
                    503,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"down","reason":"ServiceUnavailable","code":503}"#.to_string(),
                ),
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let server = Server {
        url,
        changed: Arc::default(),
        stale: Arc::default(),
        cache: tempfile::tempdir().unwrap(),
    };
    let (ok, out, err) = server.run(&["-o", "name"]);
    assert_eq!(
        out, "pods\ngizmos.example.com\nwidgets.example.com\n",
        "{err}"
    );
    // `--cached` asks only for what failed before.
    let asked = requests.load(Ordering::SeqCst);
    let (_, cached, _) = server.run(&["-o", "name", "--cached"]);
    assert_eq!(cached, out);
    assert_eq!(requests.load(Ordering::SeqCst), asked + 1);
    assert!(
        !ok && err.contains("unable to retrieve the complete list of server APIs: example.com/v0:"),
        "{err}"
    );
}

/// An aggregated API server may answer `/api` with 404.
#[test]
fn missing_core_group_is_tolerated() {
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
                "/apis" => (200, respond("/apis", false, false)),
                _ => (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"nf","reason":"NotFound","code":404}"#.to_string(),
                ),
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let server = Server {
        url,
        changed: Arc::default(),
        stale: Arc::default(),
        cache: tempfile::tempdir().unwrap(),
    };
    assert_eq!(
        server.names(&[]),
        ["gizmos.example.com", "widgets.example.com"]
    );
}

/// The tolerated 404s of the core group are answers like any other:
/// `--cached` does not ask again.
#[test]
fn tolerated_core_404s_are_cached() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = requests.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            counter.fetch_add(1, Ordering::SeqCst);
            let (code, body) = match path.split('?').next().unwrap_or("/") {
                "/apis" => (200, r#"{"kind":"APIGroupList","groups":[]}"#.to_string()),
                _ => (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"nf","reason":"NotFound","code":404}"#.to_string(),
                ),
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let server = Server {
        url,
        changed: Arc::default(),
        stale: Arc::default(),
        cache: tempfile::tempdir().unwrap(),
    };
    assert!(server.names(&[]).is_empty());
    let asked = requests.load(Ordering::SeqCst);
    assert!(server.names(&["--cached"]).is_empty());
    assert_eq!(requests.load(Ordering::SeqCst), asked);
}

/// `--namespaced` is a `BoolVar`, and `Complete` refuses arguments
/// (cmd/apiresources/apiresources.go).
#[test]
fn namespaced_is_a_bool_flag_and_arguments_are_refused() {
    let s = spawn();
    assert_eq!(s.names(&["--namespaced"]), s.names(&["--namespaced=true"]));
    assert!(!s.names(&["--namespaced"]).is_empty());
    assert!(s.names(&["--namespaced=false"]).is_empty());
    let (ok, out, err) = s.run(&["--namespaced", "false"]);
    assert!(!ok, "{out}");
    assert_eq!(
        err,
        "error: unexpected arguments: [false]\nSee 'kubectl api-resources -h' for help and examples\n"
    );
}
