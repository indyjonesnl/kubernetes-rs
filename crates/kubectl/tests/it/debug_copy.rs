//! `kubectl debug --copy-to` and `--profile` (kubectl/pkg/cmd/debug/debug.go
//! `generatePodCopyWithDebugContainer`, `generateNodeDebugPod`), run as the
//! binary against a mock server.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

/// (method, path, body)
type Seen = Arc<Mutex<Vec<(String, String, Value)>>>;

fn pod() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
    "metadata": {"name": "p", "namespace": "default", "uid": "u", "resourceVersion": "1",
        "labels": {"app": "x"}, "annotations": {"a": "b"}},
    "spec": {"nodeName": "n1", "securityContext": {},
        "initContainers": [{"name": "init", "image": "busybox"}],
        "containers": [{"name": "app", "image": "nginx", "args": ["-g"],
            "livenessProbe": {"exec": {"command": ["true"]}}}]},
    "status": {"phase": "Running"}})
}

/// GETs answer with the pod; writes echo their body.
fn serve() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let seen = seen2.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_string();
                    let path = parts.next().unwrap_or_default().to_string();
                    let mut len = 0;
                    loop {
                        let mut header = String::new();
                        reader.read_line(&mut header).unwrap();
                        if header.trim().is_empty() {
                            break;
                        }
                        if let Some(v) = header.to_lowercase().strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap();
                        }
                    }
                    let mut body = vec![0; len];
                    reader.read_exact(&mut body).unwrap();
                    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    let discovery = crate::debug_targets::discovery(&path);
                    let reply = match (discovery, method.as_str()) {
                        (Some(discovery), _) => discovery.to_string(),
                        (None, "GET") => pod().to_string(),
                        (None, _) => body.to_string(),
                    };
                    if discovery.is_none() {
                        seen.lock().unwrap().push((method, path, body));
                    }
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{reply}",
                        reply.len()
                    )
                    .unwrap();
                }
            });
        }
    });
    (url, seen)
}

fn debug(args: &[&str]) -> (Output, Vec<(String, String, Value)>) {
    let (url, seen) = serve();
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .arg("debug")
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let writes = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 != "GET")
        .cloned()
        .collect();
    (out, writes)
}

fn created(args: &[&str]) -> Value {
    let (out, writes) = debug(args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(writes[0].0, "POST");
    assert_eq!(writes[0].1, "/api/v1/namespaces/default/pods");
    writes[0].2.clone()
}

#[test]
fn legacy_copy_adds_a_container_to_a_copy_without_labels() {
    let copy = created(&["p", "--copy-to", "c", "--image", "busybox", "-c", "dbg"]);
    assert_eq!(
        copy["metadata"],
        json!({"name": "c", "namespace": "default", "annotations": {"a": "b"}})
    );
    assert!(copy["spec"].get("nodeName").is_none());
    assert!(copy.get("status").is_none());
    assert_eq!(
        copy["spec"]["containers"][0],
        pod()["spec"]["containers"][0]
    );
    assert_eq!(
        copy["spec"]["containers"][1],
        json!({"name": "dbg", "image": "busybox", "terminationMessagePolicy": "File"})
    );
}

#[test]
fn general_copy_follows_the_profile_and_keep_flags() {
    let copy = created(&[
        "p",
        "--copy-to=c",
        "--image=busybox",
        "--profile=general",
        "--keep-labels",
        "--keep-init-containers=false",
        "--same-node",
    ]);
    assert_eq!(copy["metadata"]["labels"], json!({"app": "x"}));
    assert!(copy["metadata"].get("annotations").is_none());
    let spec = &copy["spec"];
    assert_eq!(spec["nodeName"], "n1");
    assert_eq!(spec["shareProcessNamespace"], true);
    assert!(spec.get("initContainers").is_none());
    assert!(spec["containers"][0].get("livenessProbe").is_none());
    let debugger = &spec["containers"][1];
    assert!(debugger["name"].as_str().unwrap().starts_with("debugger-"));
    assert_eq!(
        debugger["securityContext"]["capabilities"]["add"],
        json!(["SYS_PTRACE"])
    );
}

#[test]
fn set_image_and_command_change_existing_containers() {
    let copy = created(&["p", "--copy-to=c", "--set-image=*=alpine,init=x"]);
    assert_eq!(copy["spec"]["containers"].as_array().unwrap().len(), 1);
    assert_eq!(copy["spec"]["containers"][0]["image"], "alpine");
    // Only regular containers are retagged.
    assert_eq!(copy["spec"]["initContainers"][0]["image"], "busybox");

    let copy = created(&["p", "--copy-to=c", "-c", "app", "--", "sleep", "1"]);
    let app = &copy["spec"]["containers"][0];
    assert_eq!(app["command"], json!(["sleep", "1"]));
    assert!(app.get("args").is_none());
    assert_eq!(app["image"], "nginx");
}

#[test]
fn replace_deletes_the_original_at_once() {
    let (out, writes) = debug(&["p", "--copy-to=c", "--image=busybox", "--replace"]);
    assert!(out.status.success());
    assert_eq!(writes[1].0, "DELETE");
    assert_eq!(writes[1].1, "/api/v1/namespaces/default/pods/p");
    assert_eq!(writes[1].2["gracePeriodSeconds"], 0);
}

#[test]
fn copy_flags_are_validated_before_any_write() {
    for (args, message) in [
        (
            vec!["p", "--image=busybox", "--same-node"],
            "--same-node may only be used with --copy-to.",
        ),
        (
            vec!["p", "--copy-to=c"],
            "you must specify --image, --set-image or command arguments.",
        ),
        (
            vec!["p"],
            "you must specify --image when not using --copy-to.",
        ),
        (
            vec!["p", "--copy-to=c", "--image=busybox", "--target=app"],
            "--target is incompatible with --copy-to. Use --share-processes instead.",
        ),
        (
            vec!["p", "--image=busybox", "--profile=nope"],
            "unknown profile: nope",
        ),
    ] {
        let (out, writes) = debug(&args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{args:?}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(writes.is_empty());
    }
}

#[test]
fn node_debug_pod_follows_the_profile() {
    let pod = created(&["node/n1", "--image=busybox"]);
    let spec = &pod["spec"];
    assert_eq!(spec["hostIPC"], true);
    assert_eq!(spec["hostNetwork"], true);
    assert_eq!(spec["hostPID"], true);
    assert!(spec["containers"][0].get("securityContext").is_none());
    assert_eq!(
        spec["containers"][0]["volumeMounts"][0]["mountPath"],
        "/host"
    );

    let pod = created(&["node/n1", "--image=busybox", "--profile=sysadmin"]);
    assert_eq!(
        pod["spec"]["containers"][0]["securityContext"]["privileged"],
        true
    );
}
