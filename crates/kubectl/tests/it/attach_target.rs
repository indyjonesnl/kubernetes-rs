//! `kubectl attach`'s arguments and target (`AttachOptions.Validate`/`Run`,
//! `kubectl/pkg/cmd/attach/attach.go`, release-1.35; cases from
//! `attach_test.go`).

use kubernetes_rs_kubectl::commands::attach::reattach_message;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::Output;

fn pod(name: &str, phase: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": phase}})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1",
                "freshness": "Current", "resources": [{"resource": "pods", "scope": "Namespaced",
                    "singularResource": "pod", "shortNames": ["po"], "verbs": ["get"],
                    "responseKind": {"group": "", "version": "v1", "kind": "Pod"}}]}]}]}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/api/v1/namespaces/default/pods/done" => pod("done", "Succeeded"),
        "/api/v1/namespaces/default/pods/up" => pod("up", "Running"),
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

fn attach(url: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    crate::kubectl()
        .args(["--server", url, "attach"])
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

#[test]
fn takes_pod_type_name_or_type_and_name() {
    let url = spawn_server();
    for args in [
        &["done"][..],
        &["pod/done"],
        &["pods", "done"],
        &["po", "done"],
        // `ResourceNames`: a name in TYPE/NAME form carries its own type.
        &["deployments", "pod/done"],
    ] {
        assert_eq!(
            stderr(&attach(&url, args)),
            "error: cannot attach a container in a completed pod; current phase is Succeeded\n",
            "{args:?}"
        );
    }
    assert_eq!(
        stderr(&attach(&url, &["pod/done", "x"])),
        "error: the server doesn't have a resource type \"pod/done\"\n"
    );
}

#[test]
fn argument_count_is_validated() {
    let url = "http://127.0.0.1:1";
    assert_eq!(
        stderr(&attach(url, &[])),
        "error: at least 1 argument is required for attach\n"
    );
    assert_eq!(
        stderr(&attach(url, &["one", "two", "three"])),
        "error: expected POD, TYPE/NAME, or TYPE NAME, (at most 2 arguments) saw 3: [one two three]\n"
    );
}

#[test]
fn an_unknown_container_is_reported_as_an_attach_failure() {
    let url = spawn_server();
    assert_eq!(
        stderr(&attach(&url, &["up", "-c", "nope"])),
        "error: cannot attach to the container: container nope not found in pod up\n"
    );
}

/// attach_test.go `TestReattachMessage`.
#[test]
fn reattach_message_cases() {
    let pod = |restart: &str| {
        json!({"metadata": {"name": "test"}, "spec": {"restartPolicy": restart,
            "containers": [{"name": "test"}],
            "ephemeralContainers": [{"name": "debugger"}]}})
    };
    let always = pod("Always");
    assert_eq!(
        reattach_message(&always, "test", true, true, false).as_deref(),
        Some("Session ended, resume using 'kubectl attach test -c test -i -t' command when the pod is running")
    );
    assert_eq!(
        reattach_message(&always, "debugger", true, true, false).as_deref(),
        Some("Session ended, the ephemeral container will not be restarted but may be reattached using 'kubectl attach test -c debugger -i -t' if it is still running")
    );
    // (restart policy, raw TTY, stdin, quiet)
    for (restart, raw, stdin, quiet) in [
        ("Always", true, false, false),
        ("Always", false, true, false),
        ("Always", true, true, true),
        ("Never", true, true, false),
        ("OnFailure", true, true, false),
    ] {
        assert_eq!(
            reattach_message(&pod(restart), "test", raw, stdin, quiet),
            None,
            "{restart} {raw} {stdin} {quiet}"
        );
    }
}
