//! `kubectl get -o custom-columns` and `-o custom-columns-file` through the
//! binary (`cmd/get/customcolumn.go`, `customcolumn_flags.go`).
use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// Serves `respond` for every request and records the request targets.
fn spawn_server(respond: fn(&str) -> (u16, String)) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let target = request.split_whitespace().nth(1).unwrap_or("/");
            record.lock().unwrap().push(target.to_string());
            let (code, body) = respond(target);
            let _ = write!(
                sock,
                "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, seen)
}

/// Runs the kubectl binary against `url`.
fn kubectl(url: &str, args: &[&str]) -> (bool, String, String) {
    let cache = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", url, "--cache-dir"])
        .arg(cache.path())
        .args(args)
        .env("KUBECONFIG", "/nonexistent")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

const CORE: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list","watch"]}]}]}]}"#;
const APPS: &str = r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":"apps"},"versions":[{"version":"v1","resources":[{"resource":"deployments","scope":"Namespaced","responseKind":{"group":"apps","version":"v1","kind":"Deployment"},"singularResource":"deployment","verbs":["get","list"]}]}]}]}"#;

fn respond(target: &str) -> (u16, String) {
    let body = match target.split('?').next().unwrap_or("/") {
        "/api" => CORE,
        "/apis" => APPS,
        "/api/v1/namespaces/default/pods/web" => {
            r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web"},"spec":{"containers":[{"name":"a","image":"img-a"},{"name":"b","image":"img-b"}]}}"#
        }
        _ => {
            r#"{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"name":"web"},"spec":{"containers":[{"name":"a","image":"img-a"},{"name":"b","image":"img-b"}]}},{"metadata":{"name":"a-much-longer-name"},"spec":{"containers":[]}}]}"#
        }
    };
    (200, body.to_string())
}

const COLUMNS: &str = "custom-columns=NAME:.metadata.name,IMAGES:.spec.containers[*].image";

#[test]
fn custom_columns_of_a_list_are_aligned_and_mark_missing_values() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["get", "pods", "-o", COLUMNS]);
    assert!(ok, "{err}");
    assert_eq!(
        out,
        "NAME                 IMAGES\nweb                  img-a,img-b\na-much-longer-name   <none>\n"
    );
}

#[test]
fn custom_columns_of_a_named_object_without_headers() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["get", "pod", "web", "-o", COLUMNS, "--no-headers"]);
    assert!(ok, "{err}");
    assert_eq!(out, "web   img-a,img-b\n");
}

#[test]
fn custom_columns_file_reads_headers_and_paths() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        file.path(),
        "POD           IMAGE\nmetadata.name spec.containers[0].image\n",
    )
    .unwrap();
    let (url, _) = spawn_server(respond);
    let output = format!("custom-columns-file={}", file.path().display());
    let (ok, out, err) = kubectl(&url, &["get", "pod", "web", "-o", &output]);
    assert!(ok, "{err}");
    assert_eq!(out, "POD   IMAGE\nweb   img-a\n");
}

#[test]
fn an_empty_custom_columns_spec_is_an_error() {
    let (url, _) = spawn_server(respond);
    let (ok, out, err) = kubectl(&url, &["get", "pods", "-o", "custom-columns="]);
    assert!(!ok, "{out}");
    assert!(
        err.contains("custom-columns format specified but no custom columns given"),
        "{err}"
    );
}
