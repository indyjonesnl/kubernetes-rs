//! `kubectl taint`'s resource selection and flags (`taint.go`, release-1.35).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

const NODE_A: &str = r#"{"kind":"Node","apiVersion":"v1","metadata":{"name":"node-a"},"spec":{}}"#;
const NODE_B: &str = r#"{"kind":"Node","apiVersion":"v1","metadata":{"name":"node-b"},"spec":{"taints":[{"key":"old","effect":"NoSchedule"}]}}"#;

/// Returns the URL and the log of `"METHOD path?query body"` lines.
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
                let mut req = String::new();
                loop {
                    let n = sock.read(&mut buf).unwrap_or(0);
                    req.push_str(&String::from_utf8_lossy(&buf[..n]));
                    let Some((head, body)) = req.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if n == 0 || body.len() >= length {
                        break;
                    }
                }
                let mut line = req.split_whitespace();
                let method = line.next().unwrap_or("").to_string();
                let target = line.next().unwrap_or("/").to_string();
                let body = req.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                let path = target.split('?').next().unwrap_or("/");
                let response = match path {
                    "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"nodes","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Node"},"singularResource":"node","shortNames":["no"],"verbs":["get","list","patch"]},{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","shortNames":["po"],"verbs":["get","list","patch"]}]}]}]}"#.to_string(),
                    "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"example.com"},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"nodes","scope":"Cluster","responseKind":{"group":"example.com","version":"v1","kind":"Node"},"singularResource":"node","verbs":["get","list","patch"]}]}]}]}"#.to_string(),
                    "/apis/example.com/v1/nodes/x" => {
                        r#"{"kind":"Node","apiVersion":"example.com/v1","metadata":{"name":"x"}}"#
                            .to_string()
                    }
                    "/api/v1/nodes" => format!(
                        r#"{{"kind":"NodeList","apiVersion":"v1","metadata":{{}},"items":[{NODE_A},{NODE_B}]}}"#
                    ),
                    "/api/v1/nodes/node-a" => NODE_A.to_string(),
                    "/api/v1/nodes/node-b" => NODE_B.to_string(),
                    "/api/v1/namespaces/default/pods/x" => {
                        r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"x","namespace":"default"}}"#
                            .to_string()
                    }
                    _ => "{}".to_string(),
                };
                if path.starts_with("/api/v1/nodes") {
                    seen.lock()
                        .unwrap()
                        .push(format!("{method} {target} {body}"));
                }
                let resp = format!(
                    "HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    (url, log)
}

fn taint(server: &str, args: &[&str]) -> (bool, String, String) {
    let out = crate::kubectl()
        .args(["--server", server, "taint"])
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

fn patches(log: &Mutex<Vec<String>>) -> Vec<String> {
    let mut log = log.lock().unwrap();
    let patches = log
        .iter()
        .filter(|l| l.starts_with("PATCH"))
        .cloned()
        .collect();
    log.clear();
    patches
}

#[test]
fn taint_selects_several_nodes_and_sends_the_strategic_patch() {
    let (url, log) = spawn_server();
    let (ok, out, err) = taint(&url, &["nodes", "node-a", "node-b", "k=v:NoExecute"]);
    assert!(ok, "{err}");
    assert_eq!(out, "node/node-a tainted\nnode/node-b tainted\n");
    let sent = patches(&log);
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(
        sent[0].starts_with(
            "PATCH /api/v1/nodes/node-a?fieldManager=kubectl-taint&fieldValidation=Strict "
        ),
        "{sent:?}"
    );

    for flags in [&["--all"][..], &["-l", "x=y"]] {
        let args = [&["node"], flags, &["k:NoSchedule"]].concat();
        let (ok, out, err) = taint(&url, &args);
        assert!(ok, "{err}");
        assert_eq!(out, "node/node-a tainted\nnode/node-b tainted\n");
        assert_eq!(patches(&log).len(), 2);
    }

    // One node failing does not stop the others (`ContinueOnError`).
    let (ok, out, err) = taint(&url, &["no", "node-a", "node-b", "old-"]);
    assert!(!ok);
    assert_eq!(out, "node/node-b untainted\n");
    assert!(err.contains(r#"taint "old" not found"#), "{err}");
    let sent = patches(&log);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].ends_with(r#"{"spec":{"taints":null}}"#), "{sent:?}");
}

#[test]
fn taint_dry_run_and_output() {
    let (url, log) = spawn_server();
    let (ok, out, err) = taint(
        &url,
        &["node", "node-a", "k:NoSchedule", "--dry-run=client"],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "node/node-a tainted (dry run)\n");
    assert!(patches(&log).is_empty());

    let (ok, out, err) = taint(
        &url,
        &[
            "node",
            "node-a",
            "k:NoSchedule",
            "--dry-run=client",
            "-o",
            "jsonpath={.spec.taints[0].key}",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(out, "k");

    let (ok, _, err) = taint(
        &url,
        &[
            "node",
            "node-a",
            "k:NoSchedule",
            "--dry-run=server",
            "--field-manager=me",
            "--validate=ignore",
        ],
    );
    assert!(ok, "{err}");
    let sent = patches(&log);
    assert!(
        sent[0].starts_with(
            "PATCH /api/v1/nodes/node-a?dryRun=All&fieldManager=me&fieldValidation=Ignore "
        ),
        "{sent:?}"
    );
}

#[test]
fn taint_validates_before_sending() {
    let (url, log) = spawn_server();
    for (args, message) in [
        (
            &["pod", "a", "k:NoSchedule"][..],
            "invalid resource type pod, only node types are supported",
        ),
        (
            &["node", "--all", "-l", "x=y", "k:NoSchedule"],
            "setting 'all' parameter with a non empty selector is prohibited",
        ),
        (
            &["node", "k:NoSchedule"],
            "at least one resource name must be specified since 'all' parameter is not set",
        ),
        (&["node", "node-a"], "at least one taint update is required"),
        (
            &["node", "node-a", "k:NoSchedule", "node-b"],
            "all resources must be specified before taint changes: node-b",
        ),
        (
            &["node", "node-a", "k=v:NoSchedule", "k-"],
            "can not both modify and remove the following taint(s) in the same command: k=",
        ),
        (
            &["node", "node-b", "old:NoSchedule"],
            "node node-b already has old taint(s) with same effect(s) and --overwrite is false",
        ),
    ] {
        let (ok, _, err) = taint(&url, args);
        assert!(!ok, "{args:?}");
        assert!(err.contains(message), "{args:?}: {err}");
        assert!(patches(&log).is_empty(), "{args:?}");
    }
}

/// `Validate` resolves the type with `SplitAndParseResourceRequest` and
/// `KindFor`; `Complete` hands the names to `ResourceNames("node", ...)`.
#[test]
fn taint_resolves_the_type_through_discovery() {
    let (url, log) = spawn_server();
    for args in [
        ["nodes.v1.", "node-a"],
        ["NODE", "node-a"],
        ["no", "node/node-a"],
        ["nodes", "no/node-a"],
    ] {
        let (ok, out, err) = taint(&url, &[args[0], args[1], "k:NoSchedule"]);
        assert!(ok, "{args:?}: {err}");
        assert_eq!(out, "node/node-a tainted\n", "{args:?}");
        assert_eq!(patches(&log).len(), 1, "{args:?}");
    }

    for (args, message) in [
        (
            ["foos", "x"],
            "the server doesn't have a resource type \"foos\"",
        ),
        (
            ["PODS", "x"],
            "invalid resource type pods, only node types are supported",
        ),
        (["nodes", "pod/x"], "unexpected type *v1.Pod, expected Node"),
        // Another group's `Node` is not `*v1.Node`, and the typed scheme
        // cannot decode it.
        (
            ["nodes", "nodes.example.com/x"],
            "no kind \"Node\" is registered for version \"example.com/v1\" in scheme \"k8s.io/kubectl/pkg/scheme/scheme.go:28\"",
        ),
        (
            ["nodes", "node/a/b"],
            "arguments in resource/name form may not have more than one slash",
        ),
    ] {
        let (ok, out, err) = taint(&url, &[args[0], args[1], "k:NoSchedule"]);
        assert!(!ok, "{args:?}: {out}");
        assert_eq!(err, format!("error: {message}\n"), "{args:?}");
        assert!(patches(&log).is_empty(), "{args:?}");
    }
}
