//! `kubectl apply --server-side`
//! (staging/src/k8s.io/kubectl/pkg/cmd/apply/apply.go:575-680) and the
//! migration from client-side apply that follows it (:830-975).

use kubernetes_rs_kubectl::commands::apply::{validate_options, ApplyOptions};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::{Arc, Mutex};

const CM: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\ndata:\n  k: v\n";
const ITEM: &str = "/api/v1/namespaces/default/configmaps/a";
const LAST_APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";

#[derive(Debug, Clone)]
struct Sent {
    method: String,
    target: String,
    content_type: String,
    body: Value,
}

/// Serves discovery, and hands every other request to `respond`.
fn serve(
    respond: impl Fn(usize, &Sent) -> (&'static str, Value) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Sent>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<Sent>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let (mut length, mut content_type) = (0, String::new());
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                let header = header.to_ascii_lowercase();
                if let Some(v) = header.strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
                if let Some(v) = header.strip_prefix("content-type:") {
                    content_type = v.trim().to_string();
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let mut parts = line.split_whitespace();
            let sent = Sent {
                method: parts.next().unwrap_or("").to_string(),
                target: parts.next().unwrap_or("").to_string(),
                content_type,
                body: serde_json::from_slice(&body).unwrap_or(Value::Null),
            };
            let (status, body) = match sent.target.split('?').next().unwrap() {
                "/api" => ("200 OK", discovery(true)),
                "/apis" => ("200 OK", discovery(false)),
                path if crate::openapi_mock::openapi(path).is_some() => {
                    let document = crate::openapi_mock::openapi(path).unwrap_or_default();
                    ("200 OK", serde_json::from_str(&document).unwrap())
                }
                _ => {
                    let n = seen2.lock().unwrap().len();
                    let answer = respond(n, &sent);
                    seen2.lock().unwrap().push(sent);
                    answer
                }
            };
            let body = body.to_string();
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (url, seen)
}

fn discovery(core: bool) -> Value {
    let items = if core {
        json!([{"metadata": {"name": ""}, "versions": [{"version": "v1", "freshness": "Current",
            "resources": [{"resource": "configmaps", "scope": "Namespaced",
                "responseKind": {"group": "", "version": "v1", "kind": "ConfigMap"},
                "singularResource": "configmap", "verbs": ["get", "patch"]}]}]}])
    } else {
        json!([])
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

fn apply(url: &str, manifest: &str, extra: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, manifest).unwrap();
    crate::kubectl()
        .args(["--server", url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .args(["apply", "--server-side", "-f"])
        .arg(&file)
        .args(extra)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// A ConfigMap owned by client-side apply.
fn csa_object() -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap",
    "metadata": {"name": "a", "namespace": "default", "resourceVersion": "5",
        "annotations": {LAST_APPLIED: "{}"},
        "managedFields": [{"manager": "kubectl-client-side-apply", "operation": "Update",
            "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": {
                "f:data": {".": {}, "f:k": {}},
                "f:metadata": {"f:annotations": {".": {},
                    "f:kubectl.kubernetes.io/last-applied-configuration": {}}}}}]},
    "data": {"k": "v"}})
}

#[test]
fn sends_the_object_as_an_apply_patch() {
    let (url, seen) = serve(|_, _| {
        (
            "200 OK",
            json!({"apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "a", "namespace": "default"}}),
        )
    });
    let out = apply(&url, CM, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), "configmap/a serverside-applied\n");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].method, "PATCH");
    assert_eq!(
        seen[0].target,
        format!("{ITEM}?fieldManager=kubectl&fieldValidation=Strict")
    );
    assert_eq!(seen[0].content_type, "application/apply-patch+yaml");
    // No last-applied annotation is added.
    assert_eq!(
        seen[0].body,
        json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"},
            "data": {"k": "v"}})
    );
}

#[test]
fn flags_reach_the_query_and_the_output() {
    let (url, seen) = serve(|_, _| {
        (
            "200 OK",
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}}),
        )
    });
    let out = apply(
        &url,
        CM,
        &[
            "--field-manager",
            "me",
            "--force-conflicts",
            "--dry-run=server",
        ],
    );
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "configmap/a serverside-applied (server dry run)\n"
    );
    assert_eq!(
        seen.lock().unwrap()[0].target,
        format!("{ITEM}?dryRun=All&fieldManager=me&force=true&fieldValidation=Strict")
    );
}

#[test]
fn client_side_apply_managers_are_migrated() {
    let (url, seen) = serve(|n, _| {
        let mut object = csa_object();
        if n > 0 {
            object["metadata"]["resourceVersion"] = json!("6");
            object["metadata"]["managedFields"]
                .as_array_mut()
                .unwrap()
                .push(
                    json!({"manager": "kubectl-last-applied", "operation": "Apply",
                    "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": {
                        "f:metadata": {"f:annotations": {
                            "f:kubectl.kubernetes.io/last-applied-configuration": {}}}}}),
                );
        }
        ("200 OK", object)
    });
    let out = apply(&url, CM, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stderr), "");
    let seen = seen.lock().unwrap();
    let calls: Vec<(&str, &str)> = seen
        .iter()
        .map(|s| (s.target.as_str(), s.content_type.as_str()))
        .collect();
    let apply_target = format!("{ITEM}?fieldManager=kubectl&fieldValidation=Strict");
    assert_eq!(
        calls,
        [
            (apply_target.as_str(), "application/apply-patch+yaml"),
            (
                format!("{ITEM}?fieldManager=kubectl-last-applied&fieldValidation=Strict").as_str(),
                "application/apply-patch+yaml"
            ),
            (apply_target.as_str(), "application/json-patch+json"),
            (apply_target.as_str(), "application/apply-patch+yaml"),
        ]
    );
    assert_eq!(
        seen[1].body,
        json!({"apiVersion": "v1", "kind": "ConfigMap",
            "metadata": {"name": "a", "namespace": "default",
                "annotations": {LAST_APPLIED: "{}"}}})
    );
    let patch = &seen[2].body;
    assert_eq!(patch[0]["path"], "/metadata/managedFields");
    let managers: Vec<(&str, &str)> = patch[0]["value"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["manager"].as_str().unwrap(),
                e["operation"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        managers,
        [("kubectl", "Apply"), ("kubectl-last-applied", "Apply")]
    );
    assert_eq!(
        patch[1],
        json!({"op": "replace", "path": "/metadata/resourceVersion", "value": "6"})
    );
    assert_eq!(seen[3].body, seen[0].body);
}

/// apply.go:816-821: another manager gets no `kubectl-last-applied` entry, its
/// managedFields are migrated all the same.
#[test]
fn a_custom_manager_does_not_keep_the_annotation() {
    let (url, seen) = serve(|_, _| ("200 OK", csa_object()));
    let out = apply(&url, CM, &["--field-manager", "me"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let seen = seen.lock().unwrap();
    let calls: Vec<&str> = seen.iter().map(|s| s.content_type.as_str()).collect();
    assert_eq!(
        calls,
        [
            "application/apply-patch+yaml",
            "application/json-patch+json",
            "application/apply-patch+yaml",
        ]
    );
    let target = format!("{ITEM}?fieldManager=me&fieldValidation=Strict");
    assert!(seen.iter().all(|s| s.target == target), "{seen:?}");
}

/// apply.go:584-586: `--subresource` moves every patch, the migration's too.
#[test]
fn a_subresource_is_applied_and_migrated_there() {
    let (url, seen) = serve(|_, _| ("200 OK", csa_object()));
    let out = apply(&url, CM, &["--subresource", "status"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 4, "{seen:?}");
    let prefix = format!("{ITEM}/status?fieldManager=");
    assert!(
        seen.iter().all(|s| s.target.starts_with(&prefix)),
        "{seen:?}"
    );
}

/// apply.go:443-445.
#[test]
fn a_subresource_needs_server_side_apply() {
    let options = ApplyOptions {
        subresource: "status".to_string(),
        ..Default::default()
    };
    assert_eq!(
        validate_options(&options),
        Err("--subresource can only be specified for --server-side".to_string())
    );
}

#[test]
fn validate_can_be_turned_down() {
    let (url, seen) = serve(|_, _| {
        (
            "200 OK",
            json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "a"}}),
        )
    });
    let out = apply(&url, CM, &["--validate", "ignore"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        seen.lock().unwrap()[0].target,
        format!("{ITEM}?fieldManager=kubectl&fieldValidation=Ignore")
    );
}

#[test]
fn a_failed_migration_is_only_a_warning() {
    let (url, _) = serve(|n, _| {
        if n == 0 {
            ("200 OK", csa_object())
        } else {
            (
                "403 Forbidden",
                json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
                    "reason": "Forbidden", "message": "no", "code": 403}),
            )
        }
    });
    let out = apply(&url, CM, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stderr).starts_with(
        "Warning: failed to migrate kubectl.kubernetes.io/last-applied-configuration for Server-Side Apply."
    ));
    assert_eq!(text(&out.stdout), "configmap/a serverside-applied\n");
}

#[test]
fn a_conflict_explains_how_to_resolve_it() {
    let (url, _) = serve(|_, _| {
        (
            "409 Conflict",
            json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
                "reason": "Conflict", "message": "conflict with \"x\"", "code": 409}),
        )
    });
    let out = apply(&url, CM, &[]);
    assert!(!out.status.success());
    let stderr = text(&out.stderr);
    // `%v` of the `StatusError` is `Status.Message` alone (apply.go
    // `applyOneObject`).
    assert!(
        stderr.starts_with("error: conflict with \"x\"\nPlease review"),
        "{stderr}"
    );
    for want in [
        "Please review the fields above--they currently have other managers.",
        "command with the `--force-conflicts` flag.",
        "See https://kubernetes.io/docs/reference/using-api/server-side-apply/#conflicts",
    ] {
        assert!(stderr.contains(want), "{stderr}");
    }
}

/// apply.go `isIncompatibleServerError`.
#[test]
fn an_unsupported_media_type_means_no_server_side_apply() {
    let (url, _) = serve(|_, _| {
        (
            "415 Unsupported Media Type",
            json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
                "reason": "UnsupportedMediaType", "message": "no apply-patch", "code": 415}),
        )
    });
    let out = apply(&url, CM, &[]);
    assert!(!out.status.success());
    assert_eq!(
        text(&out.stderr),
        "error: Server-side apply not available on the server: (no apply-patch)\n"
    );
}

#[test]
fn generate_name_cannot_be_applied() {
    let (url, seen) = serve(|_, _| ("200 OK", json!({})));
    let out = apply(
        &url,
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  generateName: a-\n",
        &[],
    );
    assert!(!out.status.success());
    assert!(
        text(&out.stderr).contains("cannot use generate name with apply"),
        "{}",
        text(&out.stderr)
    );
    assert!(seen.lock().unwrap().is_empty());
}

/// `applyOneObject` records the command on the object before either kind of
/// apply (apply.go:558), so the last-applied annotation carries it too.
#[test]
fn record_annotates_the_applied_object() {
    const CAUSE: &str = "kubernetes.io/change-cause";
    for server_side in [true, false] {
        let (url, seen) = serve(|_, sent| {
            if sent.method == "GET" {
                return (
                    "404 Not Found",
                    json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                        "reason": "NotFound", "code": 404}),
                );
            }
            ("200 OK", sent.body.clone())
        });
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cm.yaml");
        std::fs::write(&file, CM).unwrap();
        let mut command = crate::kubectl();
        command
            .args(["--server", &url, "--cache-dir"])
            .arg(dir.path().join("cache"))
            .args(["apply", "--record", "-f"])
            .arg(&file)
            .env("KUBECONFIG", "/nonexistent");
        if server_side {
            command.arg("--server-side");
        }
        let out = command.output().unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert!(text(&out.stderr).contains("Flag --record has been deprecated"));
        let seen = seen.lock().unwrap();
        let sent = seen.iter().find(|s| s.method != "GET").unwrap();
        let annotations = &sent.body["metadata"]["annotations"];
        let cause = annotations[CAUSE].as_str().unwrap();
        assert!(
            cause.starts_with("kubectl apply ") && cause.contains(" --record=true"),
            "{cause}"
        );
        if !server_side {
            let last: Value =
                serde_json::from_str(annotations[LAST_APPLIED].as_str().unwrap()).unwrap();
            assert_eq!(last["metadata"]["annotations"][CAUSE], cause);
        }
    }
}

/// `replace` (replace.go:290) and `run` (run.go:624) record the object they
/// send too.
#[test]
fn record_annotates_the_replaced_and_the_run_object() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, CM).unwrap();
    let file = file.to_str().unwrap();
    for args in [
        &["replace", "--record", "-f", file][..],
        &["run", "web", "--image=nginx", "--record"][..],
    ] {
        let (url, seen) = serve(|_, sent| ("200 OK", sent.body.clone()));
        let out = crate::kubectl()
            .args(["--server", &url, "--cache-dir"])
            .arg(dir.path().join("cache"))
            .args(args)
            .env("KUBECONFIG", "/nonexistent")
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {}", text(&out.stderr));
        let seen = seen.lock().unwrap();
        let sent = seen.iter().find(|s| s.method != "GET").unwrap();
        let cause = sent.body["metadata"]["annotations"]["kubernetes.io/change-cause"]
            .as_str()
            .unwrap_or_default();
        assert!(
            cause.starts_with(&format!("kubectl {}", args[0])) && cause.contains(" --record=true"),
            "{args:?}: {cause}"
        );
    }
}
