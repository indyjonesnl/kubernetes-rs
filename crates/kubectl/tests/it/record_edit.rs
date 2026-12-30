//! `--record` on `kubectl edit` and `kubectl apply edit-last-applied`
//! (cmd/util/editor/editoptions.go `visitAnnotation`).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::Output;
use std::sync::{Arc, Mutex};

const CAUSE: &str = "kubernetes.io/change-cause";
const LAST_APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";

pub(crate) fn deployment() -> Value {
    let applied = json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default"},
        "spec": {"replicas": 1}});
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": "web", "namespace": "default",
            "annotations": {LAST_APPLIED: applied.to_string()}},
        "spec": {"replicas": 1}})
}

/// The server URL, the PUT and PATCH bodies and the request lines it received.
type Server = (String, Arc<Mutex<Vec<Value>>>, Arc<Mutex<Vec<String>>>);

pub(crate) fn spawn_server(object: Value) -> Server {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let patches: Arc<Mutex<Vec<Value>>> = Arc::default();
    let seen = patches.clone();
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen_lines = lines.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let (seen, object) = (seen.clone(), object.clone());
            let seen_lines = seen_lines.clone();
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
                seen_lines.lock().unwrap().push(request.clone());
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or_default().to_string();
                let path = words
                    .next()
                    .unwrap_or("/")
                    .split('?')
                    .next()
                    .unwrap()
                    .to_string();
                if method == "PATCH" || method == "PUT" {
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
                            "singularResource": "deployment", "verbs": ["get", "patch", "update"]}]}]}]}),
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
    (url, patches, lines)
}

/// Run `kubectl <args>` with `editor`.
fn run(editor: &str, args: &[&str]) -> (Output, Vec<Value>) {
    let (url, sent, _) = spawn_server(deployment());
    let out = crate::kubectl()
        .args(["--server", &url])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("KUBE_EDITOR", editor)
        .output()
        .unwrap();
    let sent = sent.lock().unwrap().clone();
    (out, sent)
}

/// The bodies a successful `kubectl <args>` wrote.
fn writes(editor: &str, args: &[&str]) -> Vec<Value> {
    let (out, sent) = run(editor, args);
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    sent
}

const SCALE_UP: &str = "sed -i /replicas/s/1/2/";

#[test]
fn edit_records_the_command() {
    let sent = writes(SCALE_UP, &["edit", "deployment", "web", "--record"]);
    assert_eq!(sent[0]["spec"]["replicas"], 2);
    let cause = sent[0]["metadata"]["annotations"][CAUSE].as_str().unwrap();
    assert!(
        cause.starts_with("kubectl edit deployment web --"),
        "{cause}"
    );
    assert!(cause.contains("--record=true"), "{cause}");

    let sent = writes(SCALE_UP, &["edit", "deployment", "web"]);
    assert!(sent[0]["metadata"]["annotations"][CAUSE].is_null());

    // An untouched file is not written, `--record` or not.
    assert!(writes("true", &["edit", "deployment", "web", "--record"]).is_empty());
}

#[test]
fn edit_last_applied_records_into_the_configuration() {
    let args = ["apply", "edit-last-applied", "deployment", "web"];
    let sent = writes(SCALE_UP, &[&args[..], &["--record"]].concat());
    let applied: Value = serde_json::from_str(
        sent[0]["metadata"]["annotations"][LAST_APPLIED]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(applied["spec"]["replicas"], 2);
    let cause = applied["metadata"]["annotations"][CAUSE].as_str().unwrap();
    assert!(
        cause.starts_with("kubectl apply edit-last-applied deployment web --"),
        "{cause}"
    );

    assert!(writes("true", &[&args[..], &["--record"]].concat()).is_empty());
}

#[test]
fn a_failed_edit_keeps_the_file() {
    for args in [
        &["edit", "deployment", "web"][..],
        &["apply", "edit-last-applied", "deployment", "web"],
    ] {
        // Breaks the YAML.
        let (out, sent) = run("sed -i /replicas/s/1/[/", args);
        assert!(!out.status.success(), "{args:?}");
        assert!(sent.is_empty(), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        let path = stderr
            .split("A copy of your changes has been stored to \"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .unwrap_or_else(|| panic!("{args:?}: {stderr}"));
        assert!(std::fs::read_to_string(path).unwrap().contains('['));
        std::fs::remove_file(path).unwrap();
    }
}
