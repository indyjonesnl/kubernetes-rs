//! `kubectl debug --custom`, `-f`, several targets, and the name and patch of
//! an ephemeral container (kubectl/pkg/cmd/debug/debug.go
//! `debugByEphemeralContainer`, `computeDebugContainerName`,
//! `applyCustomProfile`), run as the binary against a mock server.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::{Arc, Mutex};

/// The requests as `(METHOD target, body)`.
type Seen = Arc<Mutex<Vec<(String, Value)>>>;

fn serve() -> (String, Seen) {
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
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let discovery = crate::debug_targets::discovery(&target);
            if discovery.is_none() {
                seen.lock()
                    .unwrap()
                    .push((format!("{method} {target}"), body.clone()));
            }
            let name = target.rsplit('/').next().unwrap_or_default();
            let reply = if let Some(discovery) = discovery {
                discovery.to_string()
            } else if method == "GET" {
                json!({"apiVersion": "v1", "kind": "Pod",
                    "metadata": {"name": name, "namespace": "default"},
                    "spec": {"containers": [{"name": "app", "image": "nginx"}],
                        "ephemeralContainers": [{"name": "old", "image": "busybox"}]}})
                .to_string()
            } else {
                body.to_string()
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

/// Runs `kubectl debug ARGS` in `dir`.
fn debug(dir: &tempfile::TempDir, args: &[&str]) -> (Output, Vec<(String, Value)>) {
    let (url, seen) = serve();
    let out = crate::kubectl()
        .current_dir(dir.path())
        .args(["--server", &url, "debug"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let seen = seen.lock().unwrap().clone();
    (out, seen)
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn ok(dir: &tempfile::TempDir, args: &[&str]) -> Vec<(String, Value)> {
    let (out, seen) = debug(dir, args);
    assert!(out.status.success(), "{}", stderr(&out));
    seen
}

fn fails(dir: &tempfile::TempDir, args: &[&str], message: &str) {
    let (out, seen) = debug(dir, args);
    assert!(!out.status.success(), "{args:?}");
    assert!(stderr(&out).contains(message), "{}", stderr(&out));
    assert!(seen.iter().all(|(r, _)| r.starts_with("GET ")), "{seen:?}");
}

fn dir_with(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    dir
}

const ARGS: &[&str] = &["--image=busybox", "--profile=general"];

/// A two-way strategic merge patch with a random name of five characters.
#[test]
fn an_ephemeral_container_is_patched_in_under_a_random_name() {
    let dir = dir_with(&[]);
    let (out, seen) = debug(&dir, &[&["p"], ARGS].concat());
    assert!(out.status.success(), "{}", stderr(&out));
    let (request, patch) = &seen[1];
    assert_eq!(
        request,
        "PATCH /api/v1/namespaces/default/pods/p/ephemeralcontainers"
    );
    let added = patch["spec"]["ephemeralContainers"].as_array().unwrap();
    assert_eq!(added.len(), 1, "{patch}");
    let name = added[0]["name"].as_str().unwrap();
    let suffix = name.strip_prefix("debugger-").unwrap();
    assert_eq!(suffix.len(), 5, "{name}");
    assert_eq!(
        patch["spec"]["$setElementOrder/ephemeralContainers"],
        json!([{"name": "old"}, {"name": name}])
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(&format!("Defaulting debug container name to {name}.")),
        "{stdout}"
    );
}

#[test]
fn a_custom_profile_is_merged_into_the_debug_container() {
    let custom = "env:\n- name: B\n  value: custom\n\
                  securityContext:\n  runAsUser: 0\nunknown: 1\n";
    let dir = dir_with(&[("custom.yaml", custom)]);
    let custom = ["--custom=custom.yaml", "--env=A=1,B=2"];
    let expected = |container: &Value| {
        assert_eq!(container["image"], "busybox", "{container}");
        assert_eq!(container["securityContext"]["runAsUser"], 0);
        let env = container["env"].as_array().unwrap();
        assert_eq!(env.len(), 2, "{env:?}");
        assert!(env.contains(&json!({"name": "A", "value": "1"})));
        assert!(env.contains(&json!({"name": "B", "value": "custom"})));
        assert!(container.get("unknown").is_none());
    };
    let seen = ok(&dir, &[&["p", "-c", "d"], ARGS, &custom].concat());
    expected(&seen[1].1["spec"]["ephemeralContainers"][0]);
    let copy = ["p", "-c", "d", "--copy-to=q"];
    let seen = ok(&dir, &[&copy[..], ARGS, &custom].concat());
    expected(&seen[1].1["spec"]["containers"][1]);
    let seen = ok(&dir, &[&["node/n"], ARGS, &custom].concat());
    expected(&seen[1].1["spec"]["containers"][0]);
}

#[test]
fn a_custom_profile_is_checked_before_anything_is_sent() {
    let dir = dir_with(&[
        ("image.json", r#"{"image": "other"}"#),
        ("command.json", r#"{"command": ["sh"]}"#),
        ("list.json", "[1]"),
    ]);
    let refused = "name, command, image, lifecycle and volume devices are not modifiable \
                   via custom profile";
    for (file, message) in [
        ("image.json", refused),
        ("command.json", refused),
        (
            "list.json",
            "list.json does not contain a valid container spec: ",
        ),
        (
            "missing",
            "must pass a container spec json file for custom profile: ",
        ),
    ] {
        let custom = format!("--custom={file}");
        fails(&dir, &[&["p", &custom], ARGS].concat(), message);
    }
}

const POD: &str = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: fromfile\n  namespace: other\n\
                   spec:\n  containers:\n  - name: app\n    image: nginx\n";

#[test]
fn a_file_names_the_pod_or_node() {
    let node = "apiVersion: v1\nkind: Node\nmetadata:\n  name: n1\n";
    let dir = dir_with(&[("pod.yaml", POD), ("node.yaml", node)]);
    // The pod is the file's, so it is not read from the server.
    let seen = ok(&dir, &[&["-f", "pod.yaml", "-c", "d"], ARGS].concat());
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(
        seen[0].0,
        "PATCH /api/v1/namespaces/other/pods/fromfile/ephemeralcontainers"
    );
    let seen = ok(&dir, &[&["--filename=node.yaml"], ARGS].concat());
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].0, "POST /api/v1/namespaces/default/pods");
    assert_eq!(seen[0].1["spec"]["nodeName"], "n1");
}

#[test]
fn a_file_is_refused_with_a_name_another_namespace_or_kind() {
    let deployment = "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: d\n";
    let dir = dir_with(&[("pod.yaml", POD), ("deploy.yaml", deployment)]);
    for (args, message) in [
        (
            &["p", "-f", "pod.yaml"][..],
            "resource/name arguments cannot be provided when a path is specified",
        ),
        (
            &["-f", "pod.yaml", "-n", "default"],
            "the namespace from the provided object \"other\" does not match the namespace \
             \"default\". You must pass '--namespace=other' to perform this operation.",
        ),
        (
            &["-f", "deploy.yaml"],
            "\"apps/v1, Kind=Deployment\" not supported by debug",
        ),
        (&[], "NAME or filename is required for debug"),
    ] {
        fails(&dir, &[args, ARGS].concat(), message);
    }
}

/// The builder takes a manifest without a name (`mapper.infoForData`); only a
/// request that carries it fails (`Request.Name`, client-go/rest/request.go).
#[test]
fn a_file_without_a_name_fails_where_the_name_is_requested() {
    let pod = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: app\n    image: nginx\n";
    let slashed = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: a/b\nspec:\n  containers: []\n";
    let node = "apiVersion: v1\nkind: Node\n";
    let dir = dir_with(&[
        ("pod.yaml", pod),
        ("slashed.yaml", slashed),
        ("node.yaml", node),
    ]);
    for (file, message) in [
        ("pod.yaml", "resource name may not be empty"),
        (
            "slashed.yaml",
            "invalid resource name \"a/b\": [may not contain '/']",
        ),
    ] {
        let (out, seen) = debug(&dir, &[&["-f", file], ARGS].concat());
        assert!(!out.status.success(), "{file}");
        assert!(stderr(&out).contains(message), "{}", stderr(&out));
        assert!(seen.is_empty(), "{seen:?}");
    }
    // The copy is named by `--copy-to`, so only `--replace` needs the name.
    let copy = [&["-f", "pod.yaml", "--copy-to=q"], ARGS].concat();
    let seen = ok(&dir, &copy);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].0, "POST /api/v1/namespaces/default/pods");
    let (out, seen) = debug(&dir, &[&copy[..], &["--replace"]].concat());
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("resource name may not be empty"),
        "{}",
        stderr(&out)
    );
    assert_eq!(seen.len(), 1, "{seen:?}");
    // `generateNodeDebugPod` takes whatever name the node has.
    let seen = ok(&dir, &[&["-f", "node.yaml"], ARGS].concat());
    assert_eq!(seen[0].0, "POST /api/v1/namespaces/default/pods");
    assert_eq!(seen[0].1["spec"]["nodeName"], "");
}

/// `visitByPaths` without `ContinueOnError` or `Flatten`: an error ends its
/// file, the other files are visited and the first error is returned.
#[test]
fn an_error_ends_its_file_and_a_list_is_not_flattened() {
    let node = |name| format!("apiVersion: v1\nkind: Node\nmetadata:\n  name: {name}\n");
    let list = "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Node\n  \
                metadata:\n    name: inlist\n";
    let after_list = format!("{list}---\n{}", node("skipped"));
    let dir = dir_with(&[
        ("list.yaml", &after_list),
        ("second.yaml", &node("second")),
        ("bad.yaml", "{bad\n"),
    ]);
    let files = ["-f", "list.yaml", "-f", "second.yaml", "-f", "bad.yaml"];
    let (out, seen) = debug(&dir, &[&files[..], ARGS].concat());
    assert!(!out.status.success());
    let error = stderr(&out);
    assert!(
        error.contains("\"/v1, Kind=List\" not supported by debug"),
        "{error}"
    );
    assert!(!error.contains("error parsing"), "{error}");
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].1["spec"]["nodeName"], "second");
}

#[test]
fn every_target_is_debugged_and_the_command_follows_the_dash() {
    let dir = dir_with(&[]);
    let args = [&["a", "pod/b", "-c", "d"], ARGS, &["--", "sh", "-c", "x"]].concat();
    let seen = ok(&dir, &args);
    let patches: Vec<_> = seen
        .iter()
        .filter(|(r, _)| r.starts_with("PATCH "))
        .collect();
    assert_eq!(patches.len(), 2, "{seen:?}");
    for ((request, patch), pod) in patches.iter().zip(["a", "b"]) {
        assert!(request.contains(&format!("/pods/{pod}/")), "{request}");
        assert_eq!(
            patch["spec"]["ephemeralContainers"][0]["command"],
            json!(["sh", "-c", "x"])
        );
    }
}
