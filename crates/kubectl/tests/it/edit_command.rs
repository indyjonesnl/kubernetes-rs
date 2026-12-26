//! `kubectl edit` as `EditOptions.Run` in `NormalEditMode`
//! (kubectl/pkg/cmd/util/editor/editoptions.go; cases from
//! kubectl/pkg/cmd/edit/testdata). The messages and the requests were compared
//! with kubectl v1.35 against the same fake server.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

const APPLIED: &str = "kubectl.kubernetes.io/last-applied-configuration";

fn configmap(name: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": "default", "uid": format!("u-{name}"),
            "managedFields": [{"manager": "old"}]},
        "data": {"k": "v"}})
}

fn resource(name: &str, group: &str, version: &str, kind: &str) -> Value {
    json!({"resource": name, "scope": "Namespaced",
        "responseKind": {"group": group, "version": version, "kind": kind},
        "singularResource": kind.to_lowercase(), "verbs": ["get", "list", "patch", "update"]})
}

fn group(name: &str, resources: Value) -> Value {
    json!({"metadata": {"name": name},
        "versions": [{"version": "v1", "freshness": "Current", "resources": resources}]})
}

fn route(method: &str, path: &str) -> Value {
    let list = |items: Value| json!({"apiVersion": "v1", "kind": "ConfigMapList", "metadata": {}, "items": items});
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [group("", json!([resource("configmaps", "", "v1", "ConfigMap")]))]}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [group("company.com", json!([resource("bars", "company.com", "v1", "Bar")])),
                group("apps", json!([resource("deployments", "apps", "v1", "Deployment")]))]}),
        "/api/v1/namespaces/default/configmaps" => list(json!([configmap("a"), configmap("b")])),
        "/api/v1/namespaces/empty/configmaps" => list(json!([])),
        "/apis/company.com/v1/namespaces/default/bars/x" => json!({"apiVersion": "company.com/v1",
            "kind": "Bar", "metadata": {"name": "x", "namespace": "default", "uid": "u-x"},
            "spec": {"k": "v"}}),
        "/apis/apps/v1/namespaces/default/deployments/web/scale" => {
            json!({"apiVersion": "autoscaling/v1", "kind": "Scale",
                "metadata": {"name": "web", "namespace": "default", "uid": "u-web"},
                "spec": {"replicas": 1}})
        }
        p => match p.strip_prefix("/api/v1/namespaces/default/configmaps/") {
            Some(name @ ("a" | "b")) => configmap(name),
            _ => json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
                "reason": "NotFound", "code": 404, "message": format!("{method} {p} not found")}),
        },
    }
}

#[derive(Debug)]
struct Sent {
    path: String,
    content_type: String,
    body: Value,
}

/// `fail` answers that status to the PATCH of configmap `b`.
fn spawn_server(fail: Option<u16>) -> (String, Arc<Mutex<Vec<Sent>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let sent: Arc<Mutex<Vec<Sent>>> = Arc::default();
    let seen = sent.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let seen = seen.clone();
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
                let header = |name: &str| {
                    head.iter()
                        .filter_map(|l| l.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case(name))
                        .map(|(_, v)| v.trim().to_string())
                        .unwrap_or_default()
                };
                let mut body = vec![0; header("content-length").parse().unwrap_or(0)];
                reader.read_exact(&mut body).unwrap();
                let mut request = head.first().map_or("", String::as_str).split(' ');
                let method = request.next().unwrap_or("").to_string();
                let target = request.next().unwrap_or("").to_string();
                let path = target.split('?').next().unwrap_or("").to_string();
                let mut response = route(&method, &path);
                let mut code = if response["kind"] == "Status" {
                    404
                } else {
                    200
                };
                if method != "GET" {
                    seen.lock().unwrap().push(Sent {
                        path: target,
                        content_type: header("content-type"),
                        body: serde_json::from_slice(&body).unwrap(),
                    });
                    if let Some(status) = fail.filter(|_| path.ends_with("/b")) {
                        let reason = match status {
                            422 => "Invalid",
                            404 => "NotFound",
                            _ => "Conflict",
                        };
                        code = status;
                        response = json!({"apiVersion": "v1", "kind": "Status",
                            "status": "Failure", "reason": reason, "code": status,
                            "message": format!("boom {reason}"),
                            "details": {"causes": [{"field": "data.k",
                                "message": "Invalid value: bad"}]}});
                    }
                }
                let response = response.to_string();
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    (url, sent)
}

struct Run {
    ok: bool,
    stdout: String,
    stderr: String,
    sent: Vec<Sent>,
    /// What the editor was given, one entry per session.
    seen: Vec<String>,
}

/// Run `kubectl <args>`; the editor keeps what it was given, then runs `sed`.
fn kubectl_failing(fail: Option<u16>, sed: &str, args: &[&str]) -> Run {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let editor = dir.path().join("editor.sh");
    let script = format!(
        "#!/bin/sh\ncat \"$1\" > {0}/seen.$(ls {0} | grep -c seen)\nsed -i '{sed}' \"$1\"\n",
        dir.path().display()
    );
    std::fs::write(&editor, script).unwrap();
    std::fs::set_permissions(&editor, std::fs::Permissions::from_mode(0o755)).unwrap();
    let (url, sent) = spawn_server(fail);
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", &url])
        .args(args)
        // The fake server has no OpenAPI to validate against.
        .arg("--validate=false")
        .current_dir(dir.path())
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", dir.path())
        .env("TMPDIR", dir.path())
        .env("KUBE_EDITOR", &editor)
        .output()
        .unwrap();
    let seen = (0..)
        .map_while(|i| std::fs::read_to_string(dir.path().join(format!("seen.{i}"))).ok())
        .collect();
    let sent = std::mem::take(&mut *sent.lock().unwrap());
    Run {
        ok: out.status.success(),
        stdout: String::from_utf8_lossy(&out.stdout).into(),
        stderr: String::from_utf8_lossy(&out.stderr).into(),
        sent,
        seen,
    }
}

fn kubectl(sed: &str, args: &[&str]) -> Run {
    kubectl_failing(None, sed, args)
}

const CHANGE: &str = "s/k: v$/k: w/";

#[test]
fn several_objects_are_edited_as_a_list_and_patched() {
    for args in [
        &["edit", "configmaps"][..],
        &["edit", "configmaps", "a", "b"],
        &["edit", "configmap/a", "configmap/b"],
    ] {
        let run = kubectl(CHANGE, args);
        assert!(run.ok, "{args:?}: {}", run.stderr);
        assert_eq!(run.stdout, "configmap/a edited\nconfigmap/b edited\n");
        assert!(run.seen[0].starts_with("# Please edit the object below."));
        assert!(run.seen[0].contains("kind: List"), "{}", run.seen[0]);
        assert!(!run.seen[0].contains("managedFields"), "{}", run.seen[0]);
        let paths: Vec<&str> = run.sent.iter().map(|s| s.path.as_str()).collect();
        assert_eq!(
            paths,
            ["a", "b"].map(|n| format!(
                "/api/v1/namespaces/default/configmaps/{n}?fieldManager=kubectl-edit&fieldValidation=Ignore"
            ))
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice(),
            "{args:?}"
        );
        for sent in &run.sent {
            assert_eq!(sent.content_type, "application/strategic-merge-patch+json");
            assert_eq!(sent.body, json!({"data": {"k": "w"}}));
        }
    }
}

#[test]
fn an_unchanged_object_of_a_list_is_skipped() {
    let run = kubectl("0,/k: v$/s//k: w/", &["edit", "configmaps"]);
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout, "configmap/a edited\nconfigmap/b skipped\n");
    assert_eq!(run.sent.len(), 1);
}

#[test]
fn a_custom_resource_gets_a_merge_patch() {
    let run = kubectl(CHANGE, &["edit", "bars", "x"]);
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout, "bar.company.com/x edited\n");
    assert_eq!(run.sent[0].content_type, "application/merge-patch+json");
    assert_eq!(run.sent[0].body, json!({"spec": {"k": "w"}}));
}

#[test]
fn the_name_cannot_be_changed() {
    for args in [["configmap", "a"], ["bars", "x"]] {
        let sed = "s/name: [ax]$/name: z/";
        let run = kubectl(sed, &["edit", args[0], args[1]]);
        assert!(!run.ok);
        assert!(
            run.stderr
                .contains("At least one of apiVersion, kind and name was changed"),
            "{}",
            run.stderr
        );
        assert!(run
            .stderr
            .contains("A copy of your changes has been stored to"));
        assert!(run.sent.is_empty());
    }
}

#[test]
fn filename_edits_the_server_object() {
    let manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: a}\n";
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, manifest).unwrap();
    let run = kubectl(CHANGE, &["edit", "-f", file.to_str().unwrap()]);
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout, "configmap/a edited\n");
    assert!(run.seen[0].contains("uid: u-a"), "{}", run.seen[0]);
    assert!(!run.seen[0].contains("kind: List"));
    assert_eq!(run.sent[0].body, json!({"data": {"k": "w"}}));

    std::fs::write(
        dir.path().join("kustomization.yaml"),
        "resources: [cm.yaml]\n",
    )
    .unwrap();
    let run = kubectl(CHANGE, &["edit", "-k", dir.path().to_str().unwrap()]);
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(run.stdout, "configmap/a edited\n");
}

#[test]
fn output_patch_field_manager_and_output() {
    let run = kubectl(
        CHANGE,
        &[
            "edit",
            "configmap/a",
            "--output-patch",
            "--field-manager=me",
        ],
    );
    assert!(run.ok, "{}", run.stderr);
    assert_eq!(
        run.stdout,
        "Patch: {\"data\":{\"k\":\"w\"}}\nconfigmap/a edited\n"
    );
    assert!(run.sent[0].path.contains("fieldManager=me&"));

    // The printer gets the server's answer, the editor json.
    let run = kubectl(
        "s/\"k\": \"v\"/\"k\": \"w\"/",
        &["edit", "configmap/a", "-o", "json"],
    );
    assert!(run.ok, "{}", run.stderr);
    assert!(run.seen[0].starts_with('{'), "{}", run.seen[0]);
    let printed: Value = serde_json::from_str(&run.stdout).unwrap();
    assert_eq!(printed["metadata"]["name"], "a");
    assert!(printed["metadata"]["managedFields"].is_null());

    let run = kubectl(CHANGE, &["edit", "configmap/a", "-o", "name"]);
    assert!(!run.ok);
    assert!(
        run.stderr.contains(
            "unable to match a printer suitable for the output format \"name\", allowed formats are: json,kyaml,yaml"
        ),
        "{}",
        run.stderr
    );
}

#[test]
fn save_config_is_part_of_the_patch() {
    let run = kubectl(CHANGE, &["edit", "configmap/a", "--save-config"]);
    assert!(run.ok, "{}", run.stderr);
    let applied = run.sent[0].body["metadata"]["annotations"][APPLIED]
        .as_str()
        .unwrap();
    let applied: Value = serde_json::from_str(applied).unwrap();
    assert_eq!(applied["data"]["k"], "w");
}

#[test]
fn an_invalid_patch_reopens_the_editor() {
    let run = kubectl_failing(Some(422), CHANGE, &["edit", "configmaps"]);
    assert!(!run.ok);
    assert_eq!(run.stdout, "configmap/a edited\n");
    assert!(
        run.stderr.contains("error: configmaps \"b\" is invalid"),
        "{}",
        run.stderr
    );
    assert!(run
        .stderr
        .contains("Edit cancelled, no valid changes were saved."));
    assert!(
        run.seen[1]
            .contains("# configmaps \"b\" was not valid:\n# * data.k: Invalid value: bad\n#\n"),
        "{}",
        run.seen[1]
    );
    assert!(run.seen[1].contains("k: w"));
}

#[test]
fn other_patch_errors_keep_the_file() {
    for (status, messages) in [
        (
            409,
            [
                "error: configmaps \"b\" could not be patched: boom Conflict",
                "You can run `kubectl replace -f ",
            ],
        ),
        (
            404,
            [
                "error: configmaps \"b\" could not be found on the server",
                "The edits you made on deleted resources have been saved to \"",
            ],
        ),
    ] {
        let run = kubectl_failing(Some(status), CHANGE, &["edit", "configmaps"]);
        assert!(!run.ok, "{status}");
        for message in messages {
            assert!(run.stderr.contains(message), "{status}: {}", run.stderr);
        }
        assert_eq!(run.seen.len(), 1);
    }
}

#[test]
fn nothing_to_edit() {
    let run = kubectl(CHANGE, &["edit", "configmaps", "-n", "empty"]);
    assert!(!run.ok);
    assert!(
        run.stderr.contains("edit cancelled, no objects found"),
        "{}",
        run.stderr
    );

    let run = kubectl(CHANGE, &["edit", "configmap", "a", "nope"]);
    assert!(!run.ok);
    assert!(run.seen.is_empty());

    let run = kubectl(CHANGE, &["edit"]);
    assert!(!run.ok);
    assert!(
        run.stderr
            .contains("You must provide one or more resources"),
        "{}",
        run.stderr
    );
}

#[test]
fn a_subresource_of_another_kind_does_not_map() {
    // `deployments/scale` is no mapping: upstream reopens with a syntax error.
    let run = kubectl(
        "s/replicas: 1$/replicas: 2/",
        &["edit", "deployment/web", "--subresource=scale"],
    );
    assert!(!run.ok);
    assert!(
        run.seen[1].contains("# The edited file had a syntax error: resource mapping not found for name: \"web\" namespace: \"default\" from \"edited-file\": no matches for kind \"Scale\" in version \"autoscaling/v1\"\n# ensure CRDs are installed first\n"),
        "{}",
        run.seen[1]
    );
    assert!(run.sent.is_empty());
}
