//! `kubectl logs` through the binary (`cmd/logs/logs.go`,
//! `polymorphichelpers/logsforobject.go` `logsForObjectWithClient`).
use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Serves `respond` for every request and records the request targets.
fn spawn_server(respond: fn(&str) -> (u16, String)) -> (String, Arc<Mutex<Vec<String>>>) {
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
            let target = request.split_whitespace().nth(1).unwrap_or("/");
            record.lock().unwrap().push(target.to_string());
            let (code, body) = respond(target);
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, seen)
}

/// Runs the kubectl binary against `url`.
fn kubectl(url: &str, args: &[&str]) -> (bool, String, String) {
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "--cache-dir"])
        .arg(cache.path())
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

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#;
const APPS: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","verbs":["get","list"]}]}]}]}"#;

const POD: &str = r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web","namespace":"default"},"spec":{"nodeName":"n","initContainers":[{"name":"setup"}],"containers":[{"name":"app"},{"name":"sidecar"}],"ephemeralContainers":[{"name":"debug"}]}}"#;
const DEPLOYMENT: &str = r#"{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default"},"spec":{"selector":{"matchLabels":{"app":"web"}}}}"#;
const PODS: &str = r#"{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[{"kind":"Pod","metadata":{"name":"web-a","namespace":"default"},"spec":{"nodeName":"n","containers":[{"name":"app"},{"name":"sidecar"}]}},{"kind":"Pod","metadata":{"name":"web-b","namespace":"default"},"spec":{"nodeName":"n","containers":[{"name":"app"},{"name":"sidecar"}]}}]}"#;
const UNSCHEDULED: &str = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pod pending is not scheduled yet","reason":"BadRequest","code":400}"#;

/// A log body names the pod and container it was asked for.
fn respond(target: &str) -> (u16, String) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    if let Some(pod) = path
        .strip_prefix("/api/v1/namespaces/default/pods/")
        .and_then(|p| p.strip_suffix("/log"))
    {
        if pod == "pending" {
            return (400, UNSCHEDULED.to_string());
        }
        let container = query
            .split('&')
            .find_map(|p| p.strip_prefix("container="))
            .unwrap_or("");
        return (200, format!("{pod} {container}\n"));
    }
    let body = match path {
        "/api" => CORE.to_string(),
        "/apis" => APPS.to_string(),
        "/apis/apps/v1/namespaces/default/deployments/web" => DEPLOYMENT.to_string(),
        "/api/v1/namespaces/default/pods" => PODS.to_string(),
        "/api/v1/namespaces/default/pods/pending" => {
            r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"pending","namespace":"default"},"spec":{"containers":[{"name":"app"}]}}"#.to_string()
        }
        _ => POD.to_string(),
    };
    (200, body)
}

fn log_requests(seen: &Mutex<Vec<String>>) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|t| t.contains("/log"))
        .cloned()
        .collect()
}

#[test]
fn all_containers_covers_init_regular_and_ephemeral_containers() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["logs", "web", "--all-containers"]);
    assert!(ok, "{err}");
    assert_eq!(out, "web setup\nweb app\nweb sidecar\nweb debug\n");
}

#[test]
fn all_pods_prefixes_every_line_and_does_not_report_the_default_container() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["logs", "deployment/web", "--all-pods"]);
    assert!(ok, "{err}");
    assert_eq!(
        out,
        "[pod/web-a/app] web-a app\n[pod/web-b/app] web-b app\n"
    );
    assert!(!err.contains("Defaulted container"), "{err}");
}

#[test]
fn an_ephemeral_container_can_be_named() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["logs", "web", "-c", "debug"]);
    assert!(ok, "{err}");
    assert_eq!(out, "web debug\n");
}

#[test]
fn flags_become_the_log_request_query() {
    let (url, seen) = spawn_server(respond);
    let (ok, _, err) = kubectl(
        &url,
        &[
            "logs",
            "web",
            "app",
            "--previous",
            "--timestamps",
            "--tail=5",
            "--since=90s",
            "--limit-bytes=100",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(
        log_requests(&seen),
        ["/api/v1/namespaces/default/pods/web/log?container=app&previous=true&timestamps=true&limitBytes=100&sinceSeconds=90&tailLines=5"]
    );
}

#[test]
fn the_server_error_for_an_unscheduled_pod_is_reported() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["logs", "pending"]);
    assert!(!ok, "{out}");
    assert!(err.contains("pod pending is not scheduled yet"), "{err}");
}
