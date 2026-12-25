//! `kubectl set image|resources|selector|serviceaccount|subject` over the
//! resource builder, with `-f`, `-l`, `--all`, `--local`, `--dry-run` and `-o`
//! (`kubectl/pkg/cmd/set/set_{image,resources,selector,serviceaccount,subject}.go`,
//! release-1.35).

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

/// (method, path?query, body)
type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

fn deployment(name: &str) -> Value {
    json!({"apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": {"name": name, "namespace": "default"},
        "spec": {"template": {"spec": {"containers": [{"name": "c", "image": "nginx:1"}]}}}})
}

fn service() -> Value {
    json!({"apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "s", "namespace": "default", "resourceVersion": "7"},
        "spec": {"selector": {"old": "1"}}})
}

fn binding() -> Value {
    json!({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
        "metadata": {"name": "rb", "namespace": "default"},
        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "r"},
        "subjects": [{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": "a"}]})
}

fn discovery(group: &str, resources: &[(&str, &str)]) -> Value {
    let resources: Vec<Value> = resources
        .iter()
        .map(|(plural, kind)| {
            json!({"resource": plural, "scope": "Namespaced",
                "responseKind": {"group": group, "version": "v1", "kind": kind},
                "singularResource": kind.to_lowercase(), "verbs": ["get", "list", "patch"]})
        })
        .collect();
    json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
        "items": [{"metadata": {"name": group}, "versions": [{"version": "v1",
            "freshness": "Current", "resources": resources}]}]})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => discovery("", &[("services", "Service")]),
        "/apis" => {
            let apps = discovery("apps", &[("deployments", "Deployment")]);
            let rbac = discovery(
                "rbac.authorization.k8s.io",
                &[("rolebindings", "RoleBinding")],
            );
            json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
                "items": [apps["items"][0], rbac["items"][0]]})
        }
        "/apis/apps/v1/namespaces/default/deployments" => {
            json!({"items": [deployment("a"), deployment("b")]})
        }
        "/apis/apps/v1/namespaces/default/deployments/a" => deployment("a"),
        "/apis/apps/v1/namespaces/default/deployments/b" => deployment("b"),
        "/api/v1/namespaces/default/services/s" => service(),
        "/apis/rbac.authorization.k8s.io/v1/namespaces/default/rolebindings/rb" => binding(),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

fn spawn_server() -> (String, Seen) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            let seen = seen2.clone();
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
                let mut words = request.split_whitespace();
                let method = words.next().unwrap_or_default().to_string();
                let target = words.next().unwrap_or("/").to_string();
                let path = target.split('?').next().unwrap();
                let response = route(path).to_string();
                seen.lock().unwrap().push((
                    method,
                    target.clone(),
                    String::from_utf8_lossy(&body).into_owned(),
                ));
                let mut sock = reader.into_inner();
                let _ = write!(
                    sock,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    (url, seen)
}

fn set(url: &str, args: &[&str]) -> Output {
    let home = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "set"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", home.path())
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn patches(seen: &Seen) -> Vec<(String, Value)> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .map(|(_, target, body)| (target.clone(), serde_json::from_str(body).unwrap()))
        .collect()
}

#[test]
fn image_all_patches_every_object() {
    let (url, seen) = spawn_server();
    let out = set(&url, &["image", "deployments", "c=nginx:2", "--all"]);
    assert_eq!(stdout(&out).lines().count(), 2);
    let sent = patches(&seen);
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(
        sent[0]
            .0
            .ends_with("/deployments/a?fieldManager=kubectl-set"),
        "{sent:?}"
    );
    assert_eq!(
        sent[1].1["spec"]["template"]["spec"]["containers"],
        json!([{"name": "c", "image": "nginx:2"}])
    );
}

#[test]
fn image_local_file_prints_without_a_server() {
    let (url, seen) = spawn_server();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("d.json");
    std::fs::write(&file, deployment("a").to_string()).unwrap();
    let file = file.to_str().unwrap();
    let out = set(
        &url,
        &["image", "-f", file, "c=nginx:2", "--local", "-o", "yaml"],
    );
    assert!(stdout(&out).contains("image: nginx:2"));
    assert!(seen.lock().unwrap().is_empty());

    let out = set(&url, &["image", "deployment/a", "c=nginx:2", "--local"]);
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        err.contains("you must specify resources by --filename when --local is set"),
        "{err}"
    );
}

#[test]
fn resources_selector_and_server_dry_run() {
    let (url, seen) = spawn_server();
    let out = set(
        &url,
        &[
            "resources",
            "deployments",
            "-l",
            "app=x",
            "--limits=cpu=1",
            "--dry-run=server",
        ],
    );
    assert!(
        stdout(&out).contains("deployment.apps/a resource requirements updated (server dry run)")
    );
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .any(|(_, target, _)| target.contains("labelSelector=app=x")));
    let sent = patches(&seen);
    assert!(sent[0].0.contains("dryRun=All"), "{sent:?}");
}

#[test]
fn serviceaccount_client_dry_run_takes_type_and_name() {
    let (url, seen) = spawn_server();
    let out = set(
        &url,
        &[
            "serviceaccount",
            "deployment",
            "a",
            "sa",
            "--dry-run=client",
        ],
    );
    assert_eq!(
        stdout(&out),
        "deployment.apps/a serviceaccount updated (dry run)\n"
    );
    assert!(patches(&seen).is_empty());
}

/// `updateSelectorForObject` replaces the selector, and `--resource-version`
/// travels in the patch.
#[test]
fn selector_replaces_the_old_one() {
    let (url, seen) = spawn_server();
    let out = set(
        &url,
        &[
            "selector",
            "service",
            "s",
            "app=y,tier=web",
            "--resource-version=7",
        ],
    );
    assert_eq!(stdout(&out), "service/s selector updated\n");
    assert_eq!(
        patches(&seen)[0].1,
        json!({"metadata": {"resourceVersion": "7"},
            "spec": {"selector": {"app": "y", "tier": "web", "old": null}}})
    );

    let out = set(&url, &["selector", "deployment/a", "app=y"]);
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        err.contains("setting a selector is only supported for Services"),
        "{err}"
    );
}

#[test]
fn subject_takes_repeated_flags() {
    let (url, seen) = spawn_server();
    let out = set(
        &url,
        &[
            "subject",
            "rolebinding",
            "rb",
            "--user=c",
            "--user=b",
            "--user=a",
            "--serviceaccount=:bot",
            "-o",
            "name",
        ],
    );
    assert_eq!(stdout(&out), "rolebinding.rbac.authorization.k8s.io/rb\n");
    let user =
        |n: &str| json!({"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": n});
    assert_eq!(
        patches(&seen)[0].1["subjects"],
        json!([user("a"), user("b"), user("c"),
            {"kind": "ServiceAccount", "name": "bot", "namespace": "default"}])
    );

    let out = set(
        &url,
        &["subject", "rolebinding", "rb", "--serviceaccount=bot"],
    );
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        err.contains("serviceaccount must be <namespace>:<name>"),
        "{err}"
    );
}

#[test]
fn selector_records_the_command() {
    let (url, seen) = spawn_server();
    stdout(&set(&url, &["selector", "service/s", "app=y", "--record"]));
    let patch = &patches(&seen)[0].1;
    let cause = patch["metadata"]["annotations"]["kubernetes.io/change-cause"].as_str();
    assert!(cause.is_some_and(|c| c.contains("set selector")), "{patch}");
}

/// A subcommand's own `--user` is not the kubeconfig user.
#[test]
fn create_rolebinding_user_is_not_the_kubeconfig_user() {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args([
            "--server",
            "http://127.0.0.1:1",
            "create",
            "rolebinding",
            "r",
        ])
        .args(["--role=x", "--user=foo", "--dry-run=client", "-o", "yaml"])
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    assert!(stdout(&out).contains("name: foo"));
}

/// cobra: the leaf command parses every flag, and its own `--user` shadows the
/// persistent one wherever it stands (`AddFlagSet` skips a defined name), so it
/// never names the kubeconfig user there.
#[test]
fn a_leading_user_flag_is_the_subject() {
    let (url, seen) = spawn_server();
    for args in [
        &["--user=c", "set", "subject", "rolebinding", "rb"][..],
        &[
            "--user",
            "c",
            "set",
            "subject",
            "rolebinding",
            "rb",
            "--user=d",
        ][..],
    ] {
        seen.lock().unwrap().clear();
        let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
            .args(["--server", &url])
            .args(args)
            .env("KUBECONFIG", "/nonexistent")
            .output()
            .unwrap();
        stdout(&out);
        let subjects = patches(&seen)[0].1["subjects"].clone();
        let names: Vec<&str> = subjects
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["name"].as_str().unwrap())
            .collect();
        let added = &["c", "d"][..args.iter().filter(|a| a.starts_with("--user")).count()];
        assert_eq!(names, [&["a"], added].concat());
    }
}
