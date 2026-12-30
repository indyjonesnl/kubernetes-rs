//! `kubectl wait` follows a list+watch selected by name
//! (`getObjAndCheckCondition`, staging/src/k8s.io/kubectl/pkg/cmd/wait/condition.go;
//! `IsDeleted`, delete.go).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#;
const APPS: &str =
    r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#;

struct Reply {
    code: u16,
    body: String,
    /// Send the response head and then nothing: an idle watch.
    hold: bool,
}

fn reply(code: u16, body: impl Into<String>) -> Reply {
    Reply {
        code,
        body: body.into(),
        hold: false,
    }
}

fn pod(name: &str, ready: &str) -> String {
    format!(
        r#"{{"apiVersion":"v1","kind":"Pod","metadata":{{"name":"{name}","namespace":"default","uid":"{name}","resourceVersion":"5"}},"status":{{"conditions":[{{"type":"Ready","status":"{ready}"}}]}}}}"#
    )
}

/// A list item, which the api-server sends without `apiVersion` and `kind`.
fn item(name: &str, ready: &str) -> String {
    pod(name, ready).replace(r#""apiVersion":"v1","kind":"Pod","#, "")
}

fn list(items: &[String]) -> String {
    format!(
        r#"{{"kind":"PodList","apiVersion":"v1","metadata":{{"resourceVersion":"5"}},"items":[{}]}}"#,
        items.join(",")
    )
}

fn not_found(name: &str) -> Reply {
    reply(
        404,
        format!(
            r#"{{"kind":"Status","apiVersion":"v1","status":"Failure","message":"pods \"{name}\" not found","reason":"NotFound","code":404}}"#
        ),
    )
}

fn discovery(path: &str) -> Option<Reply> {
    Some(match path {
        "/api" => reply(200, CORE),
        "/apis" => reply(200, APPS),
        _ => return None,
    })
}

fn spawn_server(respond: fn(&str) -> Reply) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let record = record.clone();
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).to_string();
                let target = request.split_whitespace().nth(1).unwrap_or("/");
                let path = target.split('?').next().unwrap_or(target);
                record.lock().unwrap().push(target.to_string());
                // A server with the `WatchList` gate off: list + watch.
                let reply = if target.contains("sendInitialEvents") {
                    reply(422, "")
                } else {
                    discovery(path).unwrap_or_else(|| respond(target))
                };
                if reply.hold {
                    let _ = write!(
                        sock,
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\r\n"
                    );
                    std::thread::sleep(Duration::from_secs(30));
                    return;
                }
                let _ = write!(
                    sock,
                    "HTTP/1.1 {} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    reply.code,
                    reply.body.len(),
                    reply.body
                );
            });
        }
    });
    (url, seen)
}

struct Run {
    ok: bool,
    stdout: String,
    stderr: String,
    requests: Vec<String>,
}

fn wait(respond: fn(&str) -> Reply, args: &[&str]) -> Run {
    let (url, seen) = spawn_server(respond);
    let cache = tempfile::tempdir().unwrap();
    let out = crate::kubectl()
        .args(["--server", &url, "--cache-dir"])
        .arg(cache.path())
        .arg("wait")
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    let requests = seen
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.contains("/namespaces/default/pods"))
        .cloned()
        .collect();
    Run {
        ok: out.status.success(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        requests,
    }
}

/// The object is never ready on GET or LIST; only the watch says so.
fn ready_on_the_watch(target: &str) -> Reply {
    if target.contains("watch=true") {
        return reply(
            200,
            format!(
                "{{\"type\":\"MODIFIED\",\"object\":{}}}\n",
                pod("web", "True").replace(r#""resourceVersion":"5""#, r#""resourceVersion":"6""#)
            ),
        );
    }
    if target.contains('?') {
        return reply(200, list(&[item("web", "False")]));
    }
    reply(200, pod("web", "False"))
}

fn gone_before_the_list(target: &str) -> Reply {
    if target.contains('?') {
        return reply(200, list(&[]));
    }
    reply(200, pod("web", "False"))
}

fn never_ready(target: &str) -> Reply {
    if target.contains("watch=true") {
        return Reply {
            hold: true,
            ..reply(200, "")
        };
    }
    if target.contains('?') {
        return reply(200, list(&[item("web", "False")]));
    }
    reply(200, pod("web", "False"))
}

fn ready_in_the_list(target: &str) -> Reply {
    if target.contains("watch=true") {
        return Reply {
            hold: true,
            ..reply(200, "")
        };
    }
    if target.contains('?') {
        return reply(200, list(&[item("web", "True")]));
    }
    if target.ends_with("/pods/gone") {
        return not_found("gone");
    }
    reply(200, pod("web", "True"))
}

fn missing(_: &str) -> Reply {
    not_found("web")
}

const READY: &str = "--for=condition=Ready";

#[test]
fn a_watch_event_meets_the_condition() {
    let run = wait(ready_on_the_watch, &["pod/web", READY, "--timeout=10s"]);
    assert!(run.ok, "{}{:?}", run.stderr, run.requests);
    assert_eq!(run.stdout, "pod/web condition met\n");
    assert!(
        run.requests
            .iter()
            .any(|r| r.contains("fieldSelector=metadata.name%3Dweb") && r.contains("watch=true")),
        "{:?}",
        run.requests
    );
}

#[test]
fn an_object_missing_from_the_first_list_is_not_found() {
    let run = wait(gone_before_the_list, &["pod/web", READY, "--timeout=10s"]);
    assert!(!run.ok);
    assert!(
        run.stderr.contains("pods \"web\" not found"),
        "{}",
        run.stderr
    );
}

#[test]
fn the_timeout_names_the_resource() {
    let run = wait(never_ready, &["pod/web", READY, "--timeout=1s"]);
    assert!(!run.ok);
    assert!(
        run.stderr
            .contains("timed out waiting for the condition on pods/web"),
        "{}",
        run.stderr
    );
}

#[test]
fn a_zero_timeout_reports_the_resource_not_met() {
    let run = wait(never_ready, &["pod/web", READY, "--timeout=0"]);
    assert!(!run.ok);
    assert!(
        run.stderr.contains("condition not met for pods/web"),
        "{}",
        run.stderr
    );
    assert!(
        run.requests.iter().all(|r| !r.contains('?')),
        "{:?}",
        run.requests
    );
}

/// The builder visits with `ContinueOnError`.
#[test]
fn a_missing_object_does_not_stop_the_others() {
    let run = wait(
        ready_in_the_list,
        &["pod/gone", "pod/web", READY, "--timeout=10s"],
    );
    assert!(!run.ok);
    assert_eq!(run.stdout, "pod/web condition met\n", "{}", run.stderr);
    assert!(
        run.stderr.contains("pods \"gone\" not found"),
        "{}",
        run.stderr
    );
}

/// `RunWait` ignores the builder's NotFound for `delete`, so nothing is printed.
#[test]
fn deleting_a_missing_object_prints_nothing() {
    let run = wait(missing, &["pod/web", "--for=delete", "--timeout=10s"]);
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout, "");
}

/// The dynamic client's list items carry `apiVersion` and `kind`.
#[test]
fn an_object_met_from_the_list_prints_its_type() {
    let run = wait(
        ready_in_the_list,
        &["pod/web", READY, "--timeout=10s", "-o", "yaml"],
    );
    assert!(run.ok, "{}", run.stderr);
    assert!(
        run.stdout.contains("apiVersion: v1\n") && run.stdout.contains("kind: Pod\n"),
        "{}",
        run.stdout
    );
}

/// `WaitFlags.ToOptions` (wait.go) builds the printer, then the condition func:
/// both fail before the builder asks the server for anything.
#[test]
fn a_bad_printer_or_condition_fails_before_waiting() {
    for (args, message) in [
        (
            &["pod/a", "--for=condition=Ready", "-o", "wide"][..],
            "unable to match a printer suitable for the output format \"wide\"",
        ),
        // The printer is built first.
        (
            &["pod/a", "--for=bogus", "-o", "wide"],
            "unable to match a printer suitable",
        ),
        (&["pod/a"], "unrecognized condition: \"\""),
        // `custom-columns` belongs to `get`'s PrintFlags only.
        (
            &["pod/a", READY, "-o", "custom-columns=NAME:.metadata.name"],
            "unable to match a printer suitable",
        ),
    ] {
        let run = wait(ready_on_the_watch, args);
        assert!(!run.ok, "{args:?}");
        assert!(run.stderr.contains(message), "{args:?}: {}", run.stderr);
        assert!(run.requests.is_empty(), "{args:?}: {:?}", run.requests);
    }
}

/// `RunWait` prints with the printer `ToOptions` built: every `PrintFlags`
/// format works.
#[test]
fn the_printer_built_up_front_prints_the_object() {
    for output in [
        &["-o", "jsonpath={.metadata.name}"][..],
        &["-o", "jsonpath", "--template={.metadata.name}"],
        &["-o", "go-template={{.metadata.name}}"],
    ] {
        let mut args = vec!["pod/web", READY, "--timeout=10s"];
        args.extend_from_slice(output);
        let run = wait(ready_in_the_list, &args);
        assert!(run.ok, "{output:?}: {}", run.stderr);
        assert_eq!(run.stdout, "web", "{output:?}");
    }
}

/// One `YAMLPrinter` serves every object, so documents are separated
/// (printers/yaml.go `printCount`).
#[test]
fn yaml_documents_of_several_objects_are_separated() {
    let run = wait(
        ready_in_the_list,
        &["pod/web", "pod/web", READY, "--timeout=10s", "-o", "yaml"],
    );
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout.matches("---\n").count(), 1, "{}", run.stdout);
    assert!(!run.stdout.starts_with("---"), "{}", run.stdout);
}
