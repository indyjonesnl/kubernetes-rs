//! `kubectl auth reconcile` (kubectl/pkg/cmd/auth/reconcile.go) over
//! `component-helpers/auth/rbac/reconciliation`, run as the binary against a
//! mock server.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

/// (method, path, body)
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

const RBAC: &str = "/apis/rbac.authorization.k8s.io/v1";

/// Objects in `existing` are served by path; anything else is a 404. Writes
/// echo their body; the first `conflicts` PUTs conflict.
fn serve(existing: Vec<(String, Value)>, conflicts: usize) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    let left = Arc::new(Mutex::new(conflicts));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let (seen, existing, left) = (seen2.clone(), existing.clone(), left.clone());
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_string();
                    let path = parts.next().unwrap_or_default();
                    let path = path.split('?').next().unwrap_or_default().to_string();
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
                    let body = String::from_utf8_lossy(&body).into_owned();
                    seen.lock()
                        .unwrap()
                        .push((method.clone(), path.clone(), body.clone()));
                    let status = |code: u16, reason: &str| {
                        (
                            code,
                            json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
                                "code": code, "reason": reason, "message": reason}),
                        )
                    };
                    let (code, v) = match method.as_str() {
                        "GET" => match existing.iter().find(|(p, _)| *p == path) {
                            Some((_, v)) => (200, v.clone()),
                            None => status(404, "NotFound"),
                        },
                        "PUT" if *left.lock().unwrap() > 0 => {
                            *left.lock().unwrap() -= 1;
                            status(409, "Conflict")
                        }
                        "DELETE" => (200, json!({"kind": "Status", "status": "Success"})),
                        _ => (200, serde_json::from_str(&body).unwrap_or(Value::Null)),
                    };
                    let v = v.to_string();
                    write!(
                        stream,
                        "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\n\r\n{v}",
                        v.len()
                    )
                    .unwrap();
                }
            });
        }
    });
    (url, seen)
}

fn reconcile(url: &str, manifest: &str, args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rbac.yaml");
    std::fs::write(&file, manifest).unwrap();
    Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "--cache-dir"])
        .arg(dir.path().join("cache"))
        .args(["auth", "reconcile", "-f"])
        .arg(&file)
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn writes(seen: &Seen) -> Vec<(String, String, Value)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|r| r.0 != "GET")
        .map(|r| {
            (
                r.0.clone(),
                r.1.clone(),
                serde_json::from_str(&r.2).unwrap_or(Value::Null),
            )
        })
        .collect()
}

const ROLE: &str = "apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: r
rules:
- apiGroups: ['']
  resources: [pods]
  verbs: [get]
";

fn role(rules: Value) -> Value {
    json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
        "metadata": {"name": "r", "resourceVersion": "7"}, "rules": rules})
}

fn rule(resource: &str) -> Value {
    json!({"apiGroups": [""], "resources": [resource], "verbs": ["get"]})
}

fn existing_role(rules: Value) -> Vec<(String, Value)> {
    vec![(format!("{RBAC}/clusterroles/r"), role(rules))]
}

const NAME: &str = "clusterrole.rbac.authorization.k8s.io/r";

#[test]
fn missing_rules_are_added_with_an_update() {
    let (url, seen) = serve(existing_role(json!([rule("nodes")])), 0);
    let out = reconcile(&url, ROLE, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), format!("{NAME} reconciled\n"));
    assert_eq!(
        text(&out.stderr),
        "\treconciliation required update\n\tmissing rules added:\n\
         \t\t{Verbs:[get] APIGroups:[] Resources:[pods] ResourceNames:[] NonResourceURLs:[]}\n"
    );
    let writes = writes(&seen);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].0, "PUT");
    assert_eq!(writes[0].2["rules"], json!([rule("nodes"), rule("pods")]));
    assert_eq!(writes[0].2["metadata"]["resourceVersion"], "7");
}

#[test]
fn a_covered_role_is_not_written() {
    let all = json!([{"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]);
    let (url, seen) = serve(existing_role(all), 0);
    let out = reconcile(&url, ROLE, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), format!("{NAME} reconciled\n"));
    assert_eq!(text(&out.stderr), "");
    assert!(writes(&seen).is_empty());
}

#[test]
fn extra_rules_are_removed_on_request() {
    let (url, seen) = serve(existing_role(json!([rule("nodes"), rule("pods")])), 0);
    let out = reconcile(&url, ROLE, &["--remove-extra-permissions"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stderr).contains("\textra rules removed:\n\t\t{Verbs:[get]"));
    assert_eq!(writes(&seen)[0].2["rules"], json!([rule("pods")]));
}

#[test]
fn client_dry_run_writes_nothing() {
    let (url, seen) = serve(Vec::new(), 0);
    let out = reconcile(&url, ROLE, &["--dry-run=client"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), format!("{NAME} reconciled (dry run)\n"));
    assert!(text(&out.stderr).starts_with("\treconciliation required create\n"));
    assert!(writes(&seen).is_empty());
}

#[test]
fn server_dry_run_is_refused() {
    let (url, seen) = serve(Vec::new(), 0);
    let out = reconcile(&url, ROLE, &["--dry-run=server"]);
    assert!(!out.status.success());
    assert!(
        text(&out.stderr).contains("--dry-run=server for command reconcile is not supported yet")
    );
    assert!(writes(&seen).is_empty());
}

#[test]
fn a_protected_role_is_left_alone() {
    let mut protected = role(json!([]));
    protected["metadata"]["annotations"] =
        json!({"rbac.authorization.kubernetes.io/autoupdate": "false"});
    let (url, seen) = serve(vec![(format!("{RBAC}/clusterroles/r"), protected)], 0);
    let out = reconcile(&url, ROLE, &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stderr).starts_with(
        "\treconciliation required update, but object opted out \
         (rbac.authorization.kubernetes.io/autoupdate: false)\n"
    ));
    assert!(writes(&seen).is_empty());
}

#[test]
fn a_conflicting_update_is_retried() {
    let (url, seen) = serve(existing_role(json!([])), 1);
    let out = reconcile(&url, ROLE, &["-o", "name"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), format!("{NAME}\n"));
    assert_eq!(writes(&seen).len(), 2);
}

#[test]
fn a_new_role_ref_recreates_the_binding_and_its_namespace() {
    let binding = |name: &str| {
        json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
            "metadata": {"name": "b", "namespace": "other", "uid": "u1"},
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name}})
    };
    let path = format!("{RBAC}/namespaces/other/rolebindings/b");
    let (url, seen) = serve(vec![(path.clone(), binding("old"))], 0);
    let out = reconcile(&url, &binding("new").to_string(), &[]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stderr).starts_with("\treconciliation required recreate\n"));
    let writes = writes(&seen);
    let calls: Vec<(&str, &str)> = writes.iter().map(|w| (&*w.0, &*w.1)).collect();
    let collection = format!("{RBAC}/namespaces/other/rolebindings");
    assert_eq!(
        calls,
        [
            ("DELETE", path.as_str()),
            ("POST", "/api/v1/namespaces"),
            ("POST", collection.as_str())
        ]
    );
    assert_eq!(writes[0].2["preconditions"]["uid"], "u1");
}

#[test]
fn beta_rbac_objects_are_refused() {
    let (url, seen) = serve(Vec::new(), 0);
    let out = reconcile(&url, &ROLE.replace("/v1\n", "/v1beta1\n"), &[]);
    assert!(!out.status.success());
    assert!(text(&out.stderr)
        .contains("only rbac.authorization.k8s.io/v1 is supported: not *v1beta1.ClusterRole"));
    assert!(writes(&seen).is_empty());
}

#[test]
fn a_directory_needs_recursive_and_other_kinds_are_skipped() {
    let (url, seen) = serve(Vec::new(), 0);
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/role.yaml"), ROLE).unwrap();
    std::fs::write(
        dir.path().join("cm.yaml"),
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n",
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url, "auth", "reconcile", "-R", "-f"])
        .arg(dir.path())
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(text(&out.stdout), format!("{NAME} reconciled\n"));
    assert_eq!(writes(&seen).len(), 1);
}

#[test]
fn extra_subjects_are_removed_on_request() {
    let subject =
        |name: &str| json!({"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": name});
    let binding = |subjects: Value| {
        json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": {"name": "b"}, "subjects": subjects,
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "r"}})
    };
    let path = format!("{RBAC}/clusterrolebindings/b");
    let existing = binding(json!([subject("a"), subject("extra")]));
    let (url, seen) = serve(vec![(path, existing)], 0);
    let manifest = binding(json!([subject("a")])).to_string();
    let out = reconcile(&url, &manifest, &["--remove-extra-subjects"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stderr),
        "\treconciliation required update\n\textra subjects removed:\n\
         \t\t{Kind:User APIGroup:rbac.authorization.k8s.io Name:extra Namespace:}\n"
    );
    assert_eq!(writes(&seen)[0].2["subjects"], json!([subject("a")]));
}
