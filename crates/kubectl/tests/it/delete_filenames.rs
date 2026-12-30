//! The filename flags of `kubectl delete` (`cmd/delete/delete_flags.go`,
//! `DeleteOptions.Complete` and `Validate` in `cmd/delete/delete.go`).

use crate::delete_file::{common, reply, spawn_server, Reply};

fn pod(name: &str) -> String {
    format!("apiVersion: v1\nkind: Pod\nmetadata:\n  name: {name}\n")
}

/// `kubectl delete <args>` in a directory holding `files`; whether it
/// succeeded, its stdout and its stderr.
fn delete(files: &[(&str, &str)], args: &[&str]) -> (bool, String, String) {
    let (url, _) = spawn_server(common);
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    let out = crate::kubectl()
        .current_dir(dir.path())
        .args(["--server", &url, "--cache-dir", "cache", "delete"])
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The pods a successful client dry run of `delete <args>` names, in order.
fn deleted(files: &[(&str, &str)], args: &[&str]) -> Vec<String> {
    let (ok, out, err) = delete(files, &[args, &["--dry-run=client"]].concat());
    assert!(ok, "{args:?}: {err}");
    out.lines()
        .map(|line| line.split('"').nth(1).unwrap_or(line).to_string())
        .collect()
}

#[test]
fn takes_several_files() {
    let (a, b) = (pod("a"), pod("b"));
    let files = [("a.yaml", a.as_str()), ("b.yaml", b.as_str())];
    for args in [
        &["-f", "a.yaml", "-f", "b.yaml"][..],
        &["--filename=a.yaml,b.yaml"],
        // The long flag kubectl-rs had before stays as an alias.
        &["--file=a.yaml", "-f", "b.yaml"],
    ] {
        assert_eq!(deleted(&files, args), ["a", "b"], "{args:?}");
    }
}

#[test]
fn recurses_into_directories() {
    let (a, b) = (pod("a"), pod("b"));
    let files = [("d/a.yaml", a.as_str()), ("d/sub/b.yaml", b.as_str())];
    assert_eq!(deleted(&files, &["-f", "d"]), ["a"]);
    for flag in ["-R", "--recursive"] {
        assert_eq!(deleted(&files, &["-f", "d", flag]), ["a", "b"], "{flag}");
    }
}

#[test]
fn takes_a_kustomization() {
    let a = pod("a");
    let files = [
        ("k/a.yaml", a.as_str()),
        ("k/kustomization.yaml", "resources:\n- a.yaml\n"),
    ];
    assert_eq!(deleted(&files, &["-k", "k"]), ["a"]);
}

/// `resource.Builder.Flatten`.
#[test]
fn flattens_lists() {
    let list = "apiVersion: v1\nkind: List\nitems:\n\
                - {apiVersion: v1, kind: Pod, metadata: {name: a}}\n\
                - {apiVersion: v1, kind: Pod, metadata: {name: b}}\n";
    assert_eq!(deleted(&[("l.yaml", list)], &["-f", "l.yaml"]), ["a", "b"]);
}

/// `FilenameParam(enforceNamespace, ...)`.
#[test]
fn a_manifest_must_be_in_the_given_namespace() {
    let manifest = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: a\n  namespace: default\n";
    let files = [("a.yaml", manifest)];
    let args = ["-f", "a.yaml", "-n", "other", "--dry-run=client"];
    let (ok, out, err) = delete(&files, &args);
    assert!(!ok, "{out}");
    assert!(
        err.contains("the namespace from the provided object \"default\" does not match the namespace \"other\""),
        "{err}"
    );
}

#[test]
fn refuses_the_flags_that_do_not_combine() {
    let a = pod("a");
    let files = [("a.yaml", a.as_str())];
    let raw = "--raw=/api/v1/namespaces/default/pods/a";
    for (args, message) in [
        (
            &["-f", "a.yaml", "-k", "."][..],
            "only one of -f or -k can be specified",
        ),
        (
            &["-k", ".", "-R"],
            "the -k flag can't be used with -f or -R",
        ),
        (
            &[raw, "-f", "a.yaml", "-f", "a.yaml"],
            "--raw can only use a single local file or stdin",
        ),
        (
            &[raw, "-f", "a.yaml", "-R"],
            "--raw and --recursive are mutually exclusive",
        ),
    ] {
        let (ok, _, err) = delete(&files, args);
        assert!(!ok, "{args:?}");
        assert!(err.contains(message), "{args:?}: {err}");
    }
}

/// `normalizeMultipleResourcesArgs`: every type with every name, types first.
#[test]
fn several_types_take_names() {
    assert_eq!(deleted(&[], &["pods,pod", "a", "b"]), ["a", "b", "a", "b"]);
}

/// `splitResourceTypeName`, `hasCombinedTypeArgs`, `visitByName` and
/// `visitBySelector` (cli-runtime builder.go).
#[test]
fn refuses_malformed_resource_arguments() {
    for (args, message) in [
        (
            &["pods/a/extra"][..],
            "arguments in resource/name form may not have more than one slash",
        ),
        (
            &["pods/"],
            "arguments in resource/name form must have a single resource and name",
        ),
        (
            &["pods/a", "b"],
            "there is no need to specify a resource type as a separate argument",
        ),
        (
            &["pods,pod", "a", "-l", "app=x"],
            "selectors and the all flag cannot be used when passing resource/name arguments",
        ),
        (
            &["pods", "-l", ""],
            "resource(s) were provided, but no name was specified",
        ),
    ] {
        let (ok, out, err) = delete(&[], args);
        assert!(!ok, "{args:?}: {out}");
        assert!(err.contains(message), "{args:?}: {err}");
    }
}

/// Pods in the category `all`, one of them listed.
fn categorised(method: &str, target: &str) -> Reply {
    match target.split('?').next().unwrap_or("/") {
        "/api" => reply(
            200,
            r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","categories":["all"],"verbs":["list","delete"]}]}]}]}"#,
        ),
        "/api/v1/namespaces/default/pods" => reply(
            200,
            r#"{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[{"metadata":{"name":"web","namespace":"default"}}]}"#,
        ),
        _ => common(method, target),
    }
}

/// `ReplaceAliases`; `resourceMappings` lists a kind once.
#[test]
fn expands_categories() {
    let (url, _) = spawn_server(categorised);
    let cache = tempfile::tempdir().unwrap();
    for types in ["all", "pods,pod"] {
        let out = crate::kubectl()
            .args(["--server", &url, "--cache-dir"])
            .arg(cache.path())
            .args(["delete", types, "--all", "--dry-run=client"])
            .env("KUBECONFIG", "/nonexistent")
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "pod \"web\" deleted from default namespace (dry run)\n",
            "{types}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
