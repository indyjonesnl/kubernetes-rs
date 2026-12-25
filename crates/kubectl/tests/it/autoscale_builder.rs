//! `kubectl autoscale` over the resource builder, with `--cpu`, `--memory`,
//! `-f`, `-o` and `--save-config`
//! (`kubectl/pkg/cmd/autoscale/autoscale.go`, release-1.35).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

/// (path?query, body) of every POST.
type Posted = Arc<Mutex<Vec<(String, Value)>>>;

fn object(kind: &str, name: &str) -> Value {
    json!({"apiVersion": "apps/v1", "kind": kind,
        "metadata": {"name": name, "namespace": "default"}})
}

fn route(path: &str) -> Value {
    let resource = |plural: &str, kind: &str| {
        json!({"resource": plural, "scope": "Namespaced", "singularResource": kind.to_lowercase(),
            "responseKind": {"group": "apps", "version": "v1", "kind": kind},
            "verbs": ["get", "list"]})
    };
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": "apps"},
                "versions": [{"version": "v1", "freshness": "Current", "resources": [
                    resource("deployments", "Deployment"),
                    resource("daemonsets", "DaemonSet")]}]}]}),
        "/apis/apps/v1" => json!({"kind": "APIResourceList", "groupVersion": "apps/v1",
            "resources": [{"name": "deployments"}, {"name": "deployments/scale"},
                {"name": "daemonsets"}]}),
        "/apis/apps/v1/namespaces/default/deployments/a" => object("Deployment", "a"),
        "/apis/apps/v1/namespaces/default/deployments/b" => object("Deployment", "b"),
        "/apis/apps/v1/namespaces/default/daemonsets/d" => object("DaemonSet", "d"),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

/// Answers a POST with the object it was sent.
fn spawn_server() -> (String, Posted) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posted: Posted = Arc::default();
    let seen = posted.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut head = Vec::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push(line);
                }
                let length = head
                    .iter()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, v)| v.trim().parse().unwrap());
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request = head.first().cloned().unwrap_or_default();
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or_default().to_string();
                let target = words.next().unwrap_or("/").to_string();
                let response = if method == "POST" {
                    let body: Value = serde_json::from_slice(&body).unwrap();
                    seen.lock().unwrap().push((target, body.clone()));
                    body.to_string()
                } else {
                    route(target.split('?').next().unwrap()).to_string()
                };
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    (url, posted)
}

fn autoscale(url: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "autoscale"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", home.path())
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn cpu_and_memory_targets_for_several_objects() {
    let (url, posted) = spawn_server();
    let out = autoscale(
        &url,
        &[
            "deployment",
            "a",
            "b",
            "--max=3",
            "--cpu=70%",
            "--memory=200",
        ],
    );
    assert_eq!(
        text(&out.stdout),
        "horizontalpodautoscaler.autoscaling/a autoscaled\nhorizontalpodautoscaler.autoscaling/b autoscaled\n",
        "{}",
        text(&out.stderr)
    );
    let posted = posted.lock().unwrap();
    assert_eq!(
        posted[0].0,
        "/apis/autoscaling/v2/namespaces/default/horizontalpodautoscalers?fieldManager=kubectl-autoscale"
    );
    assert_eq!(
        posted[0].1["spec"],
        json!({"maxReplicas": 3,
            "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "a"},
            "metrics": [
                {"type": "Resource", "resource": {"name": "cpu",
                    "target": {"type": "Utilization", "averageUtilization": 70}}},
                {"type": "Resource", "resource": {"name": "memory",
                    "target": {"type": "AverageValue", "averageValue": "200Mi"}}}]})
    );
}

#[test]
fn file_output_save_config_and_client_dry_run() {
    let (url, posted) = spawn_server();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, object("Deployment", "a").to_string()).unwrap();
    let file = file.to_str().unwrap();

    let out = autoscale(
        &url,
        &["-f", file, "--max=2", "--dry-run=client", "-o", "yaml"],
    );
    assert!(
        text(&out.stdout).contains("maxReplicas: 2"),
        "{}",
        text(&out.stderr)
    );
    assert!(posted.lock().unwrap().is_empty());

    let out = autoscale(
        &url,
        &["-f", file, "--max=2", "--save-config", "-o", "name"],
    );
    assert_eq!(
        text(&out.stdout),
        "horizontalpodautoscaler.autoscaling/a\n",
        "{}",
        text(&out.stderr)
    );
    assert!(posted.lock().unwrap()[0].1["metadata"]["annotations"]
        ["kubectl.kubernetes.io/last-applied-configuration"]
        .is_string());
}

#[test]
fn rejects_unscalable_kinds_and_conflicting_targets() {
    let (url, posted) = spawn_server();
    let out = autoscale(&url, &["daemonset/d", "--max=2"]);
    assert!(
        text(&out.stderr).contains(
            "cannot autoscale a DaemonSet: could not find scale subresource for apps/v1, Resource=daemonsets"
        ),
        "{}",
        text(&out.stderr)
    );
    let out = autoscale(
        &url,
        &["deployment/a", "--max=2", "--cpu=1", "--cpu-percent=80"],
    );
    assert!(
        text(&out.stderr).contains("--cpu-percent and --cpu are mutually exclusive"),
        "{}",
        text(&out.stderr)
    );
    assert!(posted.lock().unwrap().is_empty());
}

#[test]
fn record_annotates_the_hpa() {
    let (url, posted) = spawn_server();
    for args in [
        &["deployment/a", "--max=2", "--record"][..],
        &["deployment/a", "--max=2"][..],
    ] {
        autoscale(&url, args);
    }
    let posted = posted.lock().unwrap();
    let cause = |i: usize| {
        posted[i].1["metadata"]["annotations"]["kubernetes.io/change-cause"]
            .as_str()
            .map(str::to_string)
    };
    assert!(cause(0).is_some_and(|c| c.contains("autoscale deployment/a")));
    assert_eq!(cause(1), None);
}
