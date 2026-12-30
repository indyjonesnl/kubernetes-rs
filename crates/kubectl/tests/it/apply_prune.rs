//! `kubectl apply --prune` and `--dry-run=client`
//! (staging/src/k8s.io/kubectl/pkg/cmd/apply/{apply,prune}.go).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::{Arc, Mutex};

const CM: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";

#[derive(Debug, Clone)]
#[allow(dead_code)] // read only through `Debug` in failures
pub(crate) struct Sent {
    pub(crate) method: String,
    pub(crate) target: String,
    pub(crate) content_type: String,
    pub(crate) body: Value,
}

/// Serves discovery, and hands every other request to `respond`.
pub(crate) fn serve(
    respond: impl Fn(usize, &Sent) -> (&'static str, Value) + Send + 'static,
) -> (String, Arc<Mutex<Vec<Sent>>>) {
    serve_with(default_openapi, respond)
}

/// The OpenAPI of a server that advertises no patch types.
pub(crate) fn default_openapi(path: &str) -> Option<Value> {
    if path == "/openapi/v2" {
        return Some(json!({"swagger": "2.0"}));
    }
    crate::openapi_mock::openapi(path).map(|d| serde_json::from_str(&d).unwrap())
}

/// [`serve`] with the server's OpenAPI documents.
pub(crate) fn serve_with(
    openapi: impl Fn(&str) -> Option<Value> + Send + 'static,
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
                // `--validate` defaults to strict: the server says it
                // validates `fieldValidation` itself.
                path => match openapi(path) {
                    Some(document) => ("200 OK", document),
                    None => {
                        let n = seen2.lock().unwrap().len();
                        let answer = respond(n, &sent);
                        seen2.lock().unwrap().push(sent);
                        answer
                    }
                },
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

/// ConfigMap, and the other kinds of the default prune allowlist.
fn discovery(core: bool) -> Value {
    let resource = |group: &str, kind: &str, plural: &str, scope: &str| {
        json!({"resource": plural, "scope": scope,
            "responseKind": {"group": group, "version": "v1", "kind": kind},
            "singularResource": kind.to_lowercase(), "verbs": ["get", "patch"]})
    };
    let group = |name: &str, resources: Vec<Value>| {
        json!({"metadata": {"name": name}, "versions": [
            {"version": "v1", "freshness": "Current", "resources": resources}]})
    };
    let namespaced = |g: &str, kind: &str, plural: &str| resource(g, kind, plural, "Namespaced");
    let items = if core {
        vec![group(
            "",
            vec![
                namespaced("", "ConfigMap", "configmaps"),
                namespaced("", "Endpoints", "endpoints"),
                namespaced("", "PersistentVolumeClaim", "persistentvolumeclaims"),
                namespaced("", "Pod", "pods"),
                namespaced("", "ReplicationController", "replicationcontrollers"),
                namespaced("", "Secret", "secrets"),
                namespaced("", "Service", "services"),
                resource("", "Namespace", "namespaces", "Cluster"),
                resource("", "PersistentVolume", "persistentvolumes", "Cluster"),
            ],
        )]
    } else {
        vec![
            group(
                "apps",
                vec![
                    namespaced("apps", "DaemonSet", "daemonsets"),
                    namespaced("apps", "Deployment", "deployments"),
                    namespaced("apps", "ReplicaSet", "replicasets"),
                    namespaced("apps", "StatefulSet", "statefulsets"),
                ],
            ),
            group(
                "batch",
                vec![
                    namespaced("batch", "Job", "jobs"),
                    namespaced("batch", "CronJob", "cronjobs"),
                ],
            ),
            group(
                "networking.k8s.io",
                vec![namespaced("networking.k8s.io", "Ingress", "ingresses")],
            ),
        ]
    };
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList", "items": items})
}

fn apply(url: &str, extra: &[&str]) -> Output {
    apply_manifest(url, CM, extra)
}

pub(crate) fn apply_manifest(url: &str, manifest: &str, extra: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, manifest).unwrap();
    crate::kubectl()
        .args(["--server", url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .args(["apply", "-f"])
        .arg(&file)
        .args(extra)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

fn object(name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {
        "name": name, "namespace": "default", "uid": name,
        "annotations": {"kubectl.kubernetes.io/last-applied-configuration": "{}"}}})
}

fn respond(_: usize, sent: &Sent) -> (&'static str, Value) {
    let path = sent.target.split('?').next().unwrap();
    if path == "/api/v1/namespaces/default/configmaps" {
        return ("200 OK", json!({"items": [object("a"), object("b")]}));
    }
    ("200 OK", object("a"))
}

const PRUNE: &[&str] = &["--prune", "--all", "--prune-allowlist", "core/v1/ConfigMap"];

#[test]
fn what_was_not_applied_is_pruned() {
    let (url, seen) = serve(respond);
    let out = apply(&url, PRUNE);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{stderr}");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert_eq!(stdout, "configmap/a configured\nconfigmap/b pruned\n");
    let seen = seen.lock().unwrap();
    let deleted: Vec<&str> = seen
        .iter()
        .filter(|s| s.method == "DELETE")
        .map(|s| s.target.as_str())
        .collect();
    assert_eq!(deleted, ["/api/v1/namespaces/default/configmaps/b"]);
}

#[test]
fn a_client_dry_run_writes_nothing() {
    let (url, seen) = serve(respond);
    let out = apply(&url, &[PRUNE, &["--dry-run=client"]].concat());
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert_eq!(
        stdout,
        "configmap/a configured (dry run)\nconfigmap/b pruned (dry run)\n"
    );
    let seen = seen.lock().unwrap();
    assert!(seen.iter().all(|s| s.method == "GET"), "{seen:?}");
}

/// `info.Get()` replaces `info.Object` with the live object
/// (cli-runtime resource/visitor.go `Info.Get`), which `printObjects` prints.
#[test]
fn a_client_dry_run_prints_the_live_object() {
    let (url, _) = serve(respond);
    let out = apply(&url, &["--dry-run=client", "-o", "json"]);
    assert!(out.status.success());
    let printed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(printed, object("a"));
}

/// apply.go `applyOneObject`: `pruneNullsFromMap` runs before a create, dry
/// or not, and after `CreateApplyAnnotation`.
#[test]
fn a_create_drops_nulls_but_the_annotation_keeps_them() {
    let manifest = format!("{CM}  creationTimestamp: null\n");
    for extra in [&["-o", "json"][..], &["--dry-run=client", "-o", "json"]] {
        let (url, seen) = serve(|_, sent| match sent.method.as_str() {
            "GET" => ("404 Not Found", json!({"kind": "Status", "code": 404})),
            _ => ("201 Created", sent.body.clone()),
        });
        let out = apply_manifest(&url, &manifest, extra);
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(out.status.success(), "{stderr}");
        let printed: Value = serde_json::from_slice(&out.stdout).unwrap();
        let metadata = printed["metadata"].as_object().unwrap();
        assert!(!metadata.contains_key("creationTimestamp"), "{printed}");
        let annotation = metadata["annotations"]
            ["kubectl.kubernetes.io/last-applied-configuration"]
            .as_str()
            .unwrap();
        assert!(annotation.contains("creationTimestamp"), "{annotation}");
        for sent in seen.lock().unwrap().iter().filter(|s| s.method == "POST") {
            assert_eq!(sent.body, printed);
        }
    }
}

/// `pruneAll` passes `o.Namespace != ""` to `GetRESTMappings` (prune.go), and
/// `o.Namespace` is "default" when no `-n` is given, so only an explicit
/// `--prune-allowlist` silences the warning.
#[test]
fn prune_without_an_allowlist_warns_with_and_without_a_namespace() {
    const DEPRECATED: &str = "Deprecated: kubectl apply will no longer prune non-namespaced";
    let (url, _) = serve(respond);
    for (extra, warns) in [
        (&["--prune", "--all"][..], true),
        (&["--prune", "--all", "-n", "default"][..], true),
        (
            &["--prune", "--all", "--prune-allowlist=core/v1/ConfigMap"][..],
            false,
        ),
    ] {
        let out = apply(&url, extra);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{extra:?}: {stderr}");
        assert_eq!(stderr.contains(DEPRECATED), warns, "{extra:?}: {stderr}");
    }
}

#[test]
fn prune_needs_all_or_a_selector() {
    let (url, seen) = serve(respond);
    let out = apply(&url, &["--prune"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        stderr.contains("without explicitly passing --all"),
        "{stderr}"
    );
    assert!(seen.lock().unwrap().is_empty());
}

/// `asDeleteOptions` (prune.go:155): what is pruned is deleted as `--cascade`
/// and `--grace-period` say.
#[test]
fn prune_deletes_with_the_delete_flags() {
    let (url, seen) = serve(respond);
    let mut args = PRUNE.to_vec();
    args.extend(["--cascade=foreground", "--grace-period=5"]);
    let out = apply_manifest(
        &url,
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n",
        &args,
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let sent = seen.lock().unwrap().clone();
    let delete = sent.iter().find(|s| s.method == "DELETE").unwrap();
    assert_eq!(delete.body["propagationPolicy"], "Foreground");
    assert_eq!(delete.body["gracePeriodSeconds"], 5);
}
