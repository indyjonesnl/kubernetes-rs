//! `kubectl debug --attach` (kubectl/pkg/cmd/debug/debug.go
//! `waitForContainer`, `handleAttachPod`, `logOpts`), run as the binary against
//! a mock server. The server upgrades no connection, so an attach that is tried
//! falls back to the logs.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

/// The requests as `METHOD target`.
type Seen = Arc<Mutex<Vec<String>>>;

/// The pod `name` with a `dbg` container in `state`.
fn pod(name: &str, state: &Value) -> Value {
    let debugger = json!({"name": "dbg", "image": "busybox"});
    let status = json!([{"name": "dbg", "state": state}]);
    let mut pod = json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"containers": [{"name": "app", "image": "nginx"}]},
        "status": {"phase": "Running"}});
    // A copy has the debugger among its containers, the original as an
    // ephemeral one.
    if name == "p" {
        pod["spec"]["ephemeralContainers"] = json!([debugger]);
        pod["status"]["ephemeralContainerStatuses"] = status;
    } else {
        pod["spec"]["containers"]
            .as_array_mut()
            .unwrap()
            .push(debugger);
        pod["status"]["containerStatuses"] = status;
    }
    pod
}

/// The pod list reports `listed`, a watch then `watched`.
fn serve(name: &'static str, listed: Value, watched: Value) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut parts = line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let target = parts.next().unwrap_or_default().to_string();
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
            let discovery = crate::debug_targets::discovery(&target);
            if discovery.is_none() {
                seen.lock().unwrap().push(format!("{method} {target}"));
            }
            let reply = if let Some(discovery) = discovery {
                discovery.to_string()
            } else if target.contains("/log?") {
                "from the logs\n".to_string()
            } else if target.contains("watch=true") {
                format!(
                    "{}\n",
                    json!({"type": "MODIFIED", "object": pod(name, &watched)})
                )
            } else if target.contains("fieldSelector") {
                json!({"metadata": {"resourceVersion": "1"}, "items": [pod(name, &listed)]})
                    .to_string()
            } else if method == "GET" {
                pod(name, &listed).to_string()
            } else {
                String::from_utf8(body).unwrap()
            };
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                 content-length: {}\r\nconnection: close\r\n\r\n{reply}",
                reply.len()
            )
            .unwrap();
        }
    });
    (url, seen2)
}

fn running() -> Value {
    json!({"running": {}})
}

fn terminated() -> Value {
    json!({"terminated": {"exitCode": 0}})
}

/// Runs `kubectl debug p ARGS` against a server with the pod `name`.
fn debug(
    name: &'static str,
    listed: Value,
    watched: Value,
    args: &[&str],
) -> (Output, Vec<String>) {
    let (url, seen) = serve(name, listed, watched);
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .args(["debug", "p", "--profile=general"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    (out, seen)
}

fn text(out: &Output) -> (String, String) {
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

const NEW: &[&str] = &["--image=busybox", "-c", "dbg"];

#[test]
fn stdin_attaches_and_falls_back_to_the_logs() {
    let args = [NEW, &["-i"]].concat();
    let (out, seen) = debug("p", running(), running(), &args);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("from the logs"), "{stdout}");
    assert!(
        stderr.contains("warning: couldn't attach to pod/p, falling back to streaming logs: "),
        "{stderr}"
    );
    assert!(!stderr.contains("kubectl attach"), "{stderr}");
    let attach = seen.iter().find(|r| r.contains("/pods/p/attach?")).unwrap();
    assert!(attach.contains("container=dbg"), "{attach}");
    assert!(attach.contains("stdin=true"), "{attach}");
    assert!(
        seen.iter()
            .any(|r| r.contains("/pods/p/log?") && r.contains("container=dbg")),
        "{seen:?}"
    );
}

/// `waitForContainer`: the waiting message is warned about, and a finished
/// container goes straight to the logs.
#[test]
fn attach_waits_for_the_container_and_prints_the_logs_of_a_finished_one() {
    let args = [NEW, &["--attach"]].concat();
    let waiting = json!({"waiting": {"message": "pulling"}});
    let (out, seen) = debug("p", waiting, terminated(), &args);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains("Warning: container dbg: pulling"),
        "{stderr}"
    );
    assert!(stdout.contains("from the logs"), "{stdout}");
    assert!(!seen.iter().any(|r| r.contains("/attach?")), "{seen:?}");
}

#[test]
fn quiet_hides_the_waiting_message() {
    let args = [NEW, &["--attach", "-q"]].concat();
    let waiting = json!({"waiting": {"message": "pulling"}});
    let (out, _) = debug("p", waiting, terminated(), &args);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(!stderr.contains("pulling"), "{stderr}");
    assert!(stdout.contains("from the logs"), "{stdout}");
}

#[test]
fn attach_follows_the_copy() {
    let args = [NEW, &["--attach", "--copy-to=c"]].concat();
    let (out, seen) = debug("c", terminated(), terminated(), &args);
    let (stdout, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(stdout.contains("from the logs"), "{stdout}");
    assert!(seen.iter().any(|r| r.contains("/pods/c/log?")), "{seen:?}");
}

#[test]
fn attach_false_returns_after_the_create() {
    let args = [NEW, &["-i", "--attach=false"]].concat();
    let (out, seen) = debug("p", running(), running(), &args);
    let (_, stderr) = text(&out);
    assert!(out.status.success(), "{stderr}");
    assert!(
        !seen.iter().any(|r| r.contains("fieldSelector")),
        "{seen:?}"
    );
}

#[test]
fn attach_needs_a_container_to_attach_to() {
    let args = ["--attach", "--copy-to=c", "--set-image=app=busybox"];
    let (out, seen) = debug("p", running(), running(), &args);
    let (_, stderr) = text(&out);
    assert!(!out.status.success());
    assert!(
        stderr.contains(
            "you must specify --container or create a new container using --image in order to attach."
        ),
        "{stderr}"
    );
    assert!(seen.iter().all(|r| r.starts_with("GET ")), "{seen:?}");
}
