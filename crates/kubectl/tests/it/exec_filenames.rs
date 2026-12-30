//! `kubectl exec -f` through the resource builder (`ExecOptions.Run`,
//! `kubectl/pkg/cmd/exec/exec.go`, release-1.35). Each outcome below was also
//! observed with kubectl v1.35.6. The pod has completed, so an accepted input
//! ends at the completed-pod check.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Output, Stdio};

const ACCEPTED: &str =
    "error: cannot exec into a container in a completed pod; current phase is Succeeded\n";
const MULTIPLE: &str = "error: cannot exec into multiple objects at a time\n";

fn pod() -> Value {
    json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "i"}]},
        "status": {"phase": "Succeeded"}})
}

fn route(path: &str) -> Value {
    match path {
        "/api" => json!({"apiVersion": "apidiscovery.k8s.io/v2", "kind": "APIGroupDiscoveryList",
            "items": [{"metadata": {"name": ""}, "versions": [{"version": "v1",
                "freshness": "Current", "resources": [
                    {"resource": "pods", "scope": "Namespaced", "singularResource": "pod",
                        "verbs": ["get"], "responseKind": {"group": "", "version": "v1", "kind": "Pod"}},
                    {"resource": "namespaces", "scope": "Cluster", "singularResource": "namespace",
                        "verbs": ["get"],
                        "responseKind": {"group": "", "version": "v1", "kind": "Namespace"}}]}]}]}),
        "/apis" => json!({"apiVersion": "apidiscovery.k8s.io/v2",
            "kind": "APIGroupDiscoveryList", "items": []}),
        "/pod.json" => pod(),
        _ => json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404,
            "reason": "NotFound", "message": "not found"}),
    }
}

fn spawn_server() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(sock) = sock else { break };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(sock);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                    line.clear();
                }
                let target = request.split_whitespace().nth(1).unwrap_or("/");
                let response = route(target.split('?').next().unwrap()).to_string();
                let _ = write!(
                    reader.into_inner(),
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{response}",
                    response.len()
                );
            });
        }
    });
    url
}

/// `kubectl exec ARGS -- date`, run in `dir` with `stdin` piped in.
fn exec(url: &str, dir: &Path, args: &[&str], stdin: &str) -> String {
    let mut child = crate::kubectl()
        .args(["--server", url, "exec"])
        .args(args)
        .args(["--", "date"])
        .current_dir(dir)
        .env("KUBECONFIG", "/nonexistent")
        .env("HOME", dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // kubectl may refuse the arguments without reading stdin.
    let _ = child.stdin.take().unwrap().write_all(stdin.as_bytes());
    let out: Output = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A directory of manifests to run against.
fn manifests() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let one = pod().to_string();
    for sub in ["single", "double", "empty"] {
        std::fs::create_dir(dir.path().join(sub)).unwrap();
    }
    for file in [
        "pod.json",
        "single/a.json",
        "double/a.json",
        "double/b.json",
    ] {
        std::fs::write(dir.path().join(file), &one).unwrap();
    }
    std::fs::write(dir.path().join("two.yaml"), format!("{one}\n---\n{one}\n")).unwrap();
    std::fs::write(
        dir.path().join("list.json"),
        json!({"apiVersion": "v1", "kind": "List", "items": [pod()]}).to_string(),
    )
    .unwrap();
    std::fs::write(dir.path().join("none.json"), "").unwrap();
    dir
}

#[test]
fn one_object_from_a_file_directory_pattern_or_url_is_used() {
    let url = spawn_server();
    let dir = manifests();
    let remote = format!("{url}/pod.json");
    for file in ["pod.json", "single", "po?.json", &remote] {
        assert_eq!(
            exec(&url, dir.path(), &["-f", file], ""),
            ACCEPTED,
            "{file}"
        );
    }
}

#[test]
fn anything_but_one_object_is_refused() {
    let url = spawn_server();
    let dir = manifests();
    for args in [
        &["-f", "double"][..],
        &["-f", "two.yaml"],
        &["-f", "list.json"],
        &["-f", "none.json"],
        &["-f", "pod.json", "-f", "pod.json"],
    ] {
        assert_eq!(exec(&url, dir.path(), args, ""), MULTIPLE, "{args:?}");
    }
    // A stream never implies a single item (builder.go `visitByPaths`).
    assert_eq!(
        exec(&url, dir.path(), &["-f", "-"], &pod().to_string()),
        MULTIPLE
    );
}

#[test]
fn the_builder_errors() {
    let url = spawn_server();
    let dir = manifests();
    for (args, want) in [
        (
            &["p", "-f", "pod.json"][..],
            "error: resource/name arguments cannot be provided when a path is specified\n",
        ),
        (
            &["-f", "nope"],
            "error: the path \"nope\" does not exist\n",
        ),
        (
            &["-f", "empty"],
            "error: error reading [empty]: recognized file extensions are [.json .yaml .yml]\n",
        ),
        (
            &["-n", "other", "-f", "pod.json"],
            "error: the namespace from the provided object \"default\" does not match the namespace \"other\". You must pass '--namespace=default' to perform this operation.\n",
        ),
    ] {
        assert_eq!(exec(&url, dir.path(), args, ""), want, "{args:?}");
    }
}

/// A manifest is decoded and mapped as it is read (`infoForData`).
#[test]
fn a_document_that_does_not_decode_or_map_is_refused() {
    let url = spawn_server();
    let dir = manifests();
    let undecoded = |e: &str| format!("error: unable to decode \"m.yaml\": {e}\n");
    let unregistered = |kind: &str, version: &str| {
        undecoded(&format!(
            "no kind \"{kind}\" is registered for version \"{version}\" in scheme \"pkg/scheme/scheme.go:28\""
        ))
    };
    for (manifest, want) in [
        (
            "{\"apiVersion\": \"v1\", \"metadata\":{\"name\":\"p\"}}\n",
            undecoded(
                "Object 'Kind' is missing in '{\"apiVersion\": \"v1\", \"metadata\":{\"name\":\"p\"}}'",
            ),
        ),
        (
            "metadata:\n  name: p\nkind: Pod\n",
            undecoded(
                "Object 'apiVersion' is missing in '{\"kind\":\"Pod\",\"metadata\":{\"name\":\"p\"}}'",
            ),
        ),
        ("apiVersion: v1\nkind: Foo\n", unregistered("Foo", "v1")),
        (
            "apiVersion: example.com/v1\nkind: Widget\nitems: []\n",
            unregistered("Widget", "example.com/v1"),
        ),
        (
            "- 1\n",
            undecoded(
                "couldn't get version/kind; json parse error: json: cannot unmarshal array into Go value of type struct { APIVersion string \"json:\\\"apiVersion,omitempty\\\"\"; Kind string \"json:\\\"kind,omitempty\\\"\" }",
            ),
        ),
        (
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n",
            "error: resource mapping not found for name: \"c\" namespace: \"\" from \"m.yaml\": no matches for kind \"ConfigMap\" in version \"v1\"\nensure CRDs are installed first\n".to_string(),
        ),
    ] {
        std::fs::write(dir.path().join("m.yaml"), manifest).unwrap();
        assert_eq!(exec(&url, dir.path(), &["-f", "m.yaml"], ""), want, "{manifest}");
    }
    // JSON values need no `---` between them (`NewYAMLOrJSONDecoder`).
    std::fs::write(
        dir.path().join("m.yaml"),
        format!("{}\n{{\"apiVersion\":\"v1\"}}\n", pod()),
    )
    .unwrap();
    assert_eq!(
        exec(&url, dir.path(), &["-f", "m.yaml"], ""),
        undecoded("Object 'Kind' is missing in '{\"apiVersion\":\"v1\"}'")
    );
    assert_eq!(
        exec(&url, dir.path(), &["-f", "-"], "apiVersion: v1\n"),
        "error: unable to decode \"STDIN\": Object 'Kind' is missing in '{\"apiVersion\":\"v1\"}'\n"
    );
}

/// `IsListType` goes by the type, not by an `items` property; `SetNamespace`
/// and `RequireNamespace` go by the mapping's scope.
#[test]
fn lists_and_namespaces_go_by_the_kind() {
    let url = spawn_server();
    let dir = manifests();
    let mut with_items = pod();
    with_items["items"] = json!([]);
    let mut unnamespaced = pod();
    unnamespaced["metadata"] = json!({"name": "p"});
    for (manifest, args, want) in [
        (with_items, &[][..], ACCEPTED),
        (unnamespaced, &["-n", "other"], ACCEPTED),
        (
            json!({"apiVersion": "v1", "kind": "PodList", "items": []}),
            &[],
            MULTIPLE,
        ),
        (
            json!({"apiVersion": "v1", "kind": "Namespace",
                "metadata": {"name": "n", "namespace": "x"}}),
            &["-n", "other"],
            "error: cannot attach to *v1.Namespace: selector for *v1.Namespace not implemented\n",
        ),
    ] {
        std::fs::write(dir.path().join("m.json"), manifest.to_string()).unwrap();
        let args = [args, &["-f", "m.json"]].concat();
        assert_eq!(exec(&url, dir.path(), &args, ""), want, "{manifest}");
    }
}
