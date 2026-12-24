//! `--record` on `kubectl set image|resources|selector|serviceaccount`
//! (cmd/set/set_{image,resources,selector,serviceaccount}.go: `Recorder.Record`
//! inside the patch function).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

const CAUSE: &str = "kubernetes.io/change-cause";

fn deployment(annotations: Value) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default", "annotations": annotations},
        "spec": {"template": {"spec": {"containers": [{"name": "c", "image": "nginx:1"}]}}}})
}

/// Returns the server URL and the PATCH bodies it received.
fn spawn_server(object: Value) -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let patches: Arc<Mutex<Vec<Value>>> = Arc::default();
    let seen = patches.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let (seen, object) = (seen.clone(), object.clone());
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
                let path = words
                    .next()
                    .unwrap_or("/")
                    .split('?')
                    .next()
                    .unwrap()
                    .to_string();
                if method == "PATCH" {
                    seen.lock()
                        .unwrap()
                        .push(serde_json::from_slice(&body).unwrap());
                }
                let response = match path.as_str() {
                    "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
                        "kind": "APIGroupDiscoveryList", "items": []}),
                    "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
                        "kind": "APIGroupDiscoveryList", "items": [{"metadata": {"name": "apps"},
                        "versions": [{"version": "v1", "freshness": "Current", "resources": [{
                            "resource": "deployments", "scope": "Namespaced",
                            "responseKind": {"group": "apps", "version": "v1", "kind": "Deployment"},
                            "singularResource": "deployment", "verbs": ["get", "patch"]}]}]}]}),
                    _ => object,
                }
                .to_string();
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    (url, patches)
}

/// Run `kubectl set <args>` and return the patches it sent.
fn patches(annotations: Value, args: &[&str]) -> Vec<Value> {
    let (url, patches) = spawn_server(deployment(annotations));
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "set"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let sent = patches.lock().unwrap().clone();
    sent
}

fn annotation_op(patch: &Value) -> Option<&Value> {
    patch.as_array().unwrap().iter().find(|op| {
        op["path"]
            .as_str()
            .is_some_and(|p| p.starts_with("/metadata/annotations"))
    })
}

#[test]
fn set_image_records_the_command() {
    let sent = patches(
        json!({"a": "b"}),
        &["image", "deployment/web", "c=nginx:2", "--record"],
    );
    let op = annotation_op(&sent[0]).expect("annotation op");
    assert_eq!(
        op["path"],
        "/metadata/annotations/kubernetes.io~1change-cause"
    );
    let cause = op["value"].as_str().unwrap();
    assert!(
        cause.starts_with("kubectl set image deployment/web c=nginx:2 --"),
        "{cause}"
    );
    assert!(cause.contains("--record=true"), "{cause}");

    // Without annotations the map is added whole.
    let sent = patches(
        Value::Null,
        &["image", "deployment/web", "c=nginx:2", "--record"],
    );
    let op = annotation_op(&sent[0]).expect("annotation op");
    assert_eq!(op["path"], "/metadata/annotations");
    assert!(op["value"][CAUSE].is_string(), "{op}");

    // The annotation alone is a change, so an unchanged image is still patched.
    let sent = patches(
        json!({}),
        &["image", "deployment/web", "c=nginx:1", "--record"],
    );
    assert_eq!(sent[0].as_array().unwrap().len(), 1, "{sent:?}");

    let sent = patches(json!({}), &["image", "deployment/web", "c=nginx:2"]);
    assert!(annotation_op(&sent[0]).is_none(), "{sent:?}");
}

#[test]
fn set_resources_records_only_when_a_container_matched() {
    let sent = patches(
        json!({}),
        &["resources", "deployment/web", "--limits=cpu=1", "--record"],
    );
    assert!(annotation_op(&sent[0]).is_some(), "{sent:?}");

    let (url, sent) = spawn_server(deployment(json!({})));
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "set", "resources", "deployment/web"])
        .args(["-c", "nope", "--limits=cpu=1", "--record"])
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(sent.lock().unwrap().is_empty());
}

#[test]
fn set_selector_and_serviceaccount_record_the_command() {
    for args in [
        &["selector", "deployment/web", "app=web", "--record"][..],
        &["serviceaccount", "deployment/web", "sa", "--record"][..],
    ] {
        let sent = patches(json!({}), args);
        let cause = sent[0]["metadata"]["annotations"][CAUSE].as_str();
        assert!(cause.is_some_and(|c| c.contains(args[0])), "{sent:?}");
    }
    let sent = patches(json!({}), &["serviceaccount", "deployment/web", "sa"]);
    assert!(sent[0].get("metadata").is_none(), "{sent:?}");
}
