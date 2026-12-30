//! `kubectl port-forward`'s target handling (`PortForwardOptions.Complete`,
//! `kubectl/pkg/cmd/portforward/portforward.go`, release-1.35). The pod the
//! mock server serves is Pending, so a resolved target ends at the
//! running-phase check instead of forwarding.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::Output;

const NOT_RUNNING: &str =
    "error: unable to forward port because pod is not running. Current status=Pending\n";

fn pod() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "web-1", "namespace": "default"},
        "spec": {"nodeName": "n", "containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": "Pending"}})
}

fn discovery(group: &str, resources: &[(&str, &str)]) -> Value {
    let resources: Vec<Value> = resources
        .iter()
        .map(|(plural, kind)| {
            json!({"resource": plural, "scope": "Namespaced", "singularResource": kind.to_lowercase(),
                "responseKind": {"group": group, "version": "v1", "kind": kind},
                "verbs": ["get", "list"]})
        })
        .collect();
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
        "items": [{"metadata": {"name": group},
            "versions": [{"version": "v1", "freshness": "Current", "resources": resources}]}]})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => discovery("", &[("pods", "Pod"), ("configmaps", "ConfigMap")]),
        "/apis" => discovery("apps", &[("deployments", "Deployment")]),
        "/apis/apps/v1/namespaces/default/deployments/web" => json!({"apiVersion": "apps/v1",
            "kind": "Deployment", "metadata": {"name": "web", "namespace": "default"},
            "spec": {"selector": {"matchLabels": {"app": "web"}}}}),
        "/api/v1/namespaces/default/configmaps/c" => json!({"apiVersion": "v1",
            "kind": "ConfigMap", "metadata": {"name": "c", "namespace": "default"}}),
        "/api/v1/namespaces/default/pods" => json!({"apiVersion": "v1", "kind": "PodList",
            "metadata": {"resourceVersion": "1"}, "items": [pod()]}),
        "/api/v1/namespaces/default/pods/web-1" => pod(),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                    line.clear();
                }
                let target = request.split_whitespace().nth(1).unwrap_or("/");
                let response = route(target.split('?').next().unwrap()).to_string();
                let _ = write!(
                    reader.into_inner(),
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    url
}

fn port_forward(url: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", url, "port-forward"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", home.path())
        .output()
        .unwrap()
}

fn stderr(out: &Output) -> String {
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// `builder.ResourceNames("pods", args[0])` resolves the type by discovery.
#[test]
fn type_names_are_resolved_through_discovery() {
    let url = spawn_server();
    for target in [
        "web-1",
        "pod/web-1",
        "deployment.apps/web",
        "deployments.v1.apps/web",
        "Deployment/web",
    ] {
        assert_eq!(
            stderr(&port_forward(&url, &[target, "8080"])),
            NOT_RUNNING,
            "{target}"
        );
    }
}

#[test]
fn targets_without_pods_are_refused_as_upstream() {
    let url = spawn_server();
    for (target, want) in [
        (
            "configmap/c",
            "error: cannot attach to *v1.ConfigMap: selector for *v1.ConfigMap not implemented\n",
        ),
        (
            "nosuch/x",
            "error: the server doesn't have a resource type \"nosuch\"\n",
        ),
        (
            "pod/web-1/x",
            "error: arguments in resource/name form may not have more than one slash\n",
        ),
        (
            "pod/",
            "error: arguments in resource/name form must have a single resource and name\n",
        ),
    ] {
        assert_eq!(
            stderr(&port_forward(&url, &[target, "8080"])),
            want,
            "{target}"
        );
    }
}

/// `len(args) < 2` fails before any request.
#[test]
fn a_target_and_ports_are_required() {
    for args in [&[][..], &["web-1"][..]] {
        assert_eq!(
            stderr(&port_forward("http://127.0.0.1:1", args)),
            "error: TYPE/NAME and list of ports are required for port-forward\n\
             See 'kubectl port-forward -h' for help and examples\n",
            "{args:?}"
        );
    }
}
