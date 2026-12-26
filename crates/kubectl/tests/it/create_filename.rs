//! `kubectl create -f/-k` (cmd/create/create.go `RunCreate`).

use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

type Requests = Arc<Mutex<Vec<(String, String)>>>;

/// Records every POST as `(path?query, body)` and echoes the body back.
/// With `lagging`, the first `/api` answer does not list namespaces yet.
fn spawn_server(lagging: bool) -> (String, Requests) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let posts: Requests = Arc::default();
    let seen = posts.clone();
    let discoveries: Arc<Mutex<u32>> = Arc::default();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let seen = seen.clone();
            let discoveries = discoveries.clone();
            std::thread::spawn(move || {
                let mut raw = Vec::new();
                let mut buf = [0u8; 8192];
                let (head, body) = loop {
                    let n = sock.read(&mut buf).unwrap_or(0);
                    raw.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&raw).to_string();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let length = head
                            .lines()
                            .filter_map(|l| l.split_once(':'))
                            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                            .map_or(0, |(_, v)| v.trim().parse().unwrap_or(0));
                        if body.len() >= length || n == 0 {
                            break (head.to_string(), body.to_string());
                        }
                    } else if n == 0 {
                        return;
                    }
                };
                let mut words = head.split_whitespace();
                let method = words.next().unwrap_or_default();
                let target = words.next().unwrap_or("/");
                let path = target.split('?').next().unwrap_or("/");
                let behind = lagging && path == "/api" && {
                    let mut n = discoveries.lock().unwrap();
                    *n += 1;
                    *n == 1
                };
                let (code, response) = match (method, path) {
                    ("GET", p) if crate::openapi_mock::openapi(p).is_some() => {
                        (200, crate::openapi_mock::openapi(p).unwrap_or_default())
                    }
                    ("GET", "/api") if behind => (200, r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"configmaps","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"ConfigMap"},"singularResource":"configmap","verbs":["create"]}]}]}]}"#.to_string()),
                    ("GET", "/api") => (200, r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"configmaps","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"ConfigMap"},"singularResource":"configmap","verbs":["create","get","list"]},{"resource":"namespaces","scope":"Cluster","responseKind":{"group":"","version":"v1","kind":"Namespace"},"singularResource":"namespace","verbs":["create","get","list"]}]}]}]}"#.to_string()),
                    ("GET", "/apis") => (200, r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string()),
                    ("POST", _) if body.contains(r#""name":"taken""#) => (409, r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"configmaps \"taken\" already exists","reason":"AlreadyExists","code":409}"#.to_string()),
                    ("POST", _) => {
                        seen.lock().unwrap().push((target.to_string(), body.clone()));
                        // The server completes `generateName`.
                        (201, body.replace(r#""generateName":"gen-""#, r#""name":"gen-x7k2q""#))
                    }
                    _ => (404, "{}".to_string()),
                };
                let _ = sock.write_all(
                    format!(
                        "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                        response.len()
                    )
                    .as_bytes(),
                );
            });
        }
    });
    (url, posts)
}

fn configmap(name: &str, extra: &str) -> String {
    format!("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {name}\n{extra}")
}

/// A directory with `a.yaml` (label `app: a`) and `sub/b.yaml`.
fn manifests() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("a.yaml"),
        configmap("a", "  labels:\n    app: a\n"),
    )
    .unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/b.yaml"), configmap("b", "")).unwrap();
    dir
}

/// Runs `create` with its own discovery cache: a reused port must not pick up
/// another test's.
fn create_against(server: &str, cache: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let out = crate::kubectl()
        .args(["--server", server, "create"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .env("KUBECACHEDIR", cache)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

fn create(args: &[&str]) -> (bool, String, String, Vec<(String, String)>) {
    let (url, posts) = spawn_server(false);
    let cache = tempfile::tempdir().unwrap();
    let (ok, out, err) = create_against(&url, cache.path(), args);
    let posts = posts.lock().unwrap().clone();
    (ok, out, err, posts)
}

#[test]
fn several_files_recursion_and_selector() {
    let dir = manifests();
    let root = dir.path().to_str().unwrap();
    let a = format!("{root}/a.yaml");
    let b = format!("{root}/sub/b.yaml");

    let (ok, out, err, posts) = create(&["-f", &a, "-f", &b]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "configmap/a created\nconfigmap/b created\n");
    assert_eq!(posts.len(), 2);
    assert_eq!(
        posts[0].0,
        "/api/v1/namespaces/default/configmaps?fieldManager=kubectl-create&fieldValidation=Strict"
    );

    let (ok, out, err, _) = create(&["-f", root]);
    assert!(ok && out == "configmap/a created\n", "{out}{err}");
    let (ok, out, err, _) = create(&["-R", "-f", root]);
    assert!(ok && out.lines().count() == 2, "{out}{err}");
    let (ok, out, err, _) = create(&["-R", "-f", root, "-l", "app=a"]);
    assert!(ok && out == "configmap/a created\n", "{out}{err}");
    let (ok, _, err, _) = create(&["-f", &a, "-l", "app=none"]);
    assert!(!ok && err.contains("no objects passed to create"), "{err}");
}

#[test]
fn dry_run_output_save_config_and_record() {
    let dir = manifests();
    let a = format!("{}/a.yaml", dir.path().display());

    let (ok, out, err, posts) = create(&["-f", &a, "--dry-run=client", "-o", "json"]);
    assert!(ok, "{out}{err}");
    assert!(posts.is_empty(), "{posts:?}");
    let object: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(object["metadata"]["namespace"], "default", "{out}");

    let (ok, out, err, posts) = create(&["-f", &a, "--dry-run=server"]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "configmap/a created (server dry run)\n");
    assert!(posts[0].0.ends_with("&dryRun=All"), "{posts:?}");

    let (ok, out, err, posts) = create(&["-f", &a, "--save-config", "--record"]);
    assert!(ok, "{out}{err}");
    let sent: serde_json::Value = serde_json::from_str(&posts[0].1).unwrap();
    let annotations = &sent["metadata"]["annotations"];
    assert!(
        annotations["kubectl.kubernetes.io/last-applied-configuration"]
            .as_str()
            .is_some_and(|v| v.contains(r#""name":"a""#))
    );
    assert!(annotations["kubernetes.io/change-cause"]
        .as_str()
        .is_some_and(|v| v.starts_with("kubectl create")));
}

#[test]
fn a_failed_object_is_reported_with_its_file_and_the_rest_are_created() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("two.yaml");
    std::fs::write(
        &file,
        format!("{}---\n{}", configmap("taken", ""), configmap("b", "")),
    )
    .unwrap();
    let file = file.to_str().unwrap();
    let (ok, out, err, _) = create(&["-f", file]);
    assert!(!ok, "{out}{err}");
    assert_eq!(out, "configmap/b created\n");
    // `AddSourceToErr` keeps the status a status.
    assert_eq!(
        err,
        format!(
            "Error from server (AlreadyExists): error when creating \"{file}\": configmaps \"taken\" already exists\n"
        )
    );
}

#[test]
fn several_failed_objects_are_reported_one_per_line() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("two.yaml");
    std::fs::write(
        &file,
        format!("{}---\n{}", configmap("taken", ""), configmap("taken", "")),
    )
    .unwrap();
    let file = file.to_str().unwrap();
    let (ok, out, err, _) = create(&["-f", file]);
    assert!(!ok, "{out}{err}");
    let line = format!(
        "Error from server (AlreadyExists): error when creating \"{file}\": configmaps \"taken\" already exists\n"
    );
    assert_eq!(err, format!("{line}{line}"));
}

#[test]
fn the_manifest_namespace_must_match_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(&file, configmap("a", "  namespace: other\n")).unwrap();
    let file = file.to_str().unwrap();
    let (ok, _, err, posts) = create(&["-f", file, "-n", "mine"]);
    assert!(!ok && posts.is_empty(), "{err}");
    assert!(
        err.contains("does not match the namespace \"mine\""),
        "{err}"
    );
}

// cobra finds the subcommand first and parses every flag with its flag set,
// wherever it is (create.go `NewCmdCreate*`).
#[test]
fn flags_before_a_subcommand_belong_to_it() {
    for args in [
        &["--dry-run=client", "-o", "name", "configmap", "x"][..],
        &["--dry-run=client", "-oname", "secret", "generic", "x"][..],
        &["secret", "--dry-run=client", "-o", "name", "generic", "x"][..],
    ] {
        let (ok, out, err, posts) = create(args);
        assert!(ok && posts.is_empty(), "{args:?}: {out}{err}");
        assert!(out.ends_with("/x\n"), "{args:?}: {out}");
    }
    // pflag keeps the last value given.
    let (ok, out, err, posts) = create(&["--dry-run=client", "configmap", "x", "--dry-run=server"]);
    assert!(ok, "{out}{err}");
    assert!(posts[0].0.ends_with("&dryRun=All"), "{posts:?}");
}

// `-f`, `-k`, `-R`, `-l` and `--record` are flags of `create` only.
#[test]
fn flags_a_subcommand_does_not_have_are_refused() {
    for flag in ["-fm.yaml", "-k.", "-R", "-lapp=a", "--record"] {
        let (ok, out, err, posts) = create(&[flag, "configmap", "x"]);
        assert!(!ok && posts.is_empty(), "{flag}: {out}{err}");
        assert!(err.contains("unknown flag"), "{flag}: {err}");
    }
}

// `info.Refresh` (create.go:291): the printed name is the server's.
#[test]
fn a_generated_name_is_printed_from_the_response() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("cm.yaml");
    std::fs::write(
        &file,
        "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  generateName: gen-\n",
    )
    .unwrap();
    let (ok, out, err, _) = create(&["-f", file.to_str().unwrap()]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "configmap/gen-x7k2q created\n");
}

// `FilterNamespace` (visitor.go), added by every `Builder.Do`.
#[test]
fn a_cluster_scoped_object_loses_its_namespace() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ns.yaml");
    std::fs::write(
        &file,
        "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: production\n  namespace: default\n",
    )
    .unwrap();
    let (ok, out, err, posts) = create(&["-f", file.to_str().unwrap()]);
    assert!(ok, "{out}{err}");
    assert!(posts[0].0.starts_with("/api/v1/namespaces?"), "{posts:?}");
    let sent: serde_json::Value = serde_json::from_str(&posts[0].1).unwrap();
    assert!(sent["metadata"].get("namespace").is_none(), "{sent}");
}

// `CreateOptions.Complete` builds the printer before anything is created.
#[test]
fn an_unknown_output_format_creates_nothing() {
    let dir = manifests();
    let a = format!("{}/a.yaml", dir.path().display());
    for args in [
        &["-f", a.as_str(), "-o", "bogus"][..],
        &["configmap", "x", "-o", "bogus"][..],
    ] {
        let (ok, out, err, posts) = create(args);
        assert!(!ok && posts.is_empty(), "{args:?}: {out}{err} {posts:?}");
        assert!(err.contains("unable to match a printer"), "{args:?}: {err}");
    }
}

// `DeferredDiscoveryRESTMapper`: a kind the cached discovery lacks (a CRD that
// was just added) is looked up again.
#[test]
fn a_kind_missing_from_the_cached_discovery_is_rediscovered() {
    let (url, _) = spawn_server(true);
    let cache = tempfile::tempdir().unwrap();
    let dir = manifests();
    let a = format!("{}/a.yaml", dir.path().display());
    let (ok, out, err) = create_against(&url, cache.path(), &["-f", &a]);
    assert!(ok, "{out}{err}");
    let ns = dir.path().join("ns.yaml");
    std::fs::write(
        &ns,
        "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: n\n",
    )
    .unwrap();
    let (ok, out, err) = create_against(&url, cache.path(), &["-f", ns.to_str().unwrap()]);
    assert!(ok, "{out}{err}");
    assert_eq!(out, "namespace/n created\n");
}

// `PrintFlags.ToPrinter`: the JSONPath printers, on `create -f`.
#[test]
fn jsonpath_output() {
    let dir = manifests();
    let a = format!("{}/a.yaml", dir.path().display());
    let (ok, out, err, posts) = create(&["-f", &a, "-o", "jsonpath={.metadata.name}"]);
    assert!(ok && posts.len() == 1, "{out}{err}");
    assert_eq!(out, "a");
}

// `CreateSubcommandOptions` takes the same `PrintFlags`.
#[test]
fn jsonpath_output_of_a_subcommand() {
    let (ok, out, err, posts) = create(&["configmap", "x", "-o", "jsonpath={.metadata.name}"]);
    assert!(ok && posts.len() == 1, "{out}{err}");
    assert_eq!(out, "x");
}

// `NewJSONPathPrinter` parses the template, and `jsonpath_flags.go` requires
// one, when the printer is built.
#[test]
fn a_malformed_jsonpath_creates_nothing() {
    let dir = manifests();
    let a = format!("{}/a.yaml", dir.path().display());
    for (output, message) in [
        ("jsonpath={.metadata[", "error parsing jsonpath"),
        ("jsonpath-as-json={.metadata[", "error parsing jsonpath"),
        (
            "jsonpath=",
            "template format specified but no template given",
        ),
    ] {
        for args in [
            &["-f", a.as_str(), "-o", output][..],
            &["configmap", "x", "-o", output][..],
        ] {
            let (ok, out, err, posts) = create(args);
            assert!(!ok && posts.is_empty(), "{args:?}: {out}{err} {posts:?}");
            assert!(err.contains(message), "{args:?}: {err}");
        }
    }
}
