//! `resource.Builder.FilenameParam`
//! (staging/src/k8s.io/cli-runtime/pkg/resource/builder.go:255-301) as used by
//! every `-f` flag: http(s) URLs (`URLVisitor`/`readHttpWithRetries`,
//! visitor.go:270-315), shell patterns (`expandIfFilePattern`,
//! builder.go:1229-1241) and directories (`ExpandPathsToFileVisitors`,
//! visitor.go:506-537).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::apply::collect_files;
use kubernetes_rs_kubectl::commands::delete::{run, DeleteArgs, DeleteOptions};
use kubernetes_rs_kubectl::manifest::read_documents;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};

const CM: &str = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n";

/// Serves every request with `respond(request_line)` and records the lines.
fn serve(
    respond: impl Fn(&str) -> (&'static str, String) + Send + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some(v) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = v.trim().parse().unwrap();
                }
            }
            std::io::Read::read_exact(&mut reader, &mut vec![0; length]).unwrap();
            let line = line.trim_end().trim_end_matches(" HTTP/1.1").to_string();
            let (status, body) = respond(&line);
            seen2.lock().unwrap().push(line);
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

#[tokio::test]
async fn url_is_read_like_a_file() {
    let (url, seen) = serve(|_| ("200 OK", CM.to_string()));
    let source = format!("{url}/cm.yaml");
    assert_eq!(
        collect_files(std::slice::from_ref(&source), false).unwrap(),
        std::slice::from_ref(&source)
    );
    let docs = read_documents(&source).unwrap();
    assert_eq!(docs[0]["metadata"]["name"].as_str(), Some("a"));
    assert_eq!(*seen.lock().unwrap(), ["GET /cm.yaml"]);
}

#[test]
fn url_client_errors_are_not_retried() {
    let (url, seen) = serve(|_| ("404 Not Found", String::new()));
    let source = format!("{url}/missing");
    let err = read_documents(&source).unwrap_err().to_string();
    assert_eq!(
        err,
        format!("unable to read URL {source:?}, server reported 404 Not Found, status code=404")
    );
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn url_server_errors_are_tried_three_times() {
    let (url, seen) = serve(|_| ("503 Service Unavailable", String::new()));
    let err = read_documents(&url).unwrap_err().to_string();
    assert!(err.contains("status code=503"), "{err}");
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[test]
fn patterns_expand_and_missing_paths_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    for name in ["b.yaml", "a.yaml", "c.txt"] {
        std::fs::write(dir.path().join(name), CM).unwrap();
    }
    let one = |p: String| collect_files(&[p], false);
    assert_eq!(
        one(format!("{root}/*.yaml")).unwrap(),
        [format!("{root}/a.yaml"), format!("{root}/b.yaml")]
    );
    // An explicitly matched file is read whatever its extension.
    assert_eq!(
        one(format!("{root}/[^ab].*")).unwrap(),
        [format!("{root}/c.txt")]
    );
    for missing in [format!("{root}/*.json"), format!("{root}/nope.yaml")] {
        assert_eq!(
            one(missing.clone()).unwrap_err().to_string(),
            format!("the path {missing:?} does not exist")
        );
    }
}

#[cfg(unix)]
#[test]
fn directories_include_symlinked_manifests() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    std::fs::write(other.path().join("real.yaml"), CM).unwrap();
    let link = dir.path().join("link.yaml");
    std::os::unix::fs::symlink(other.path().join("real.yaml"), &link).unwrap();
    for recursive in [false, true] {
        assert_eq!(
            collect_files(&[dir.path().to_str().unwrap().to_string()], recursive).unwrap(),
            [link.to_str().unwrap()]
        );
    }
}

#[tokio::test]
async fn delete_reads_a_directory() {
    let (url, seen) = serve(|line| {
        let body = match line.split_whitespace().nth(1).unwrap_or("") {
            "/api" => {
                r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"configmaps","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"ConfigMap"},"singularResource":"configmap","verbs":["get","delete"]}]}]}]}"#
            }
            "/apis" => {
                r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#
            }
            _ => r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#,
        };
        ("200 OK", body.to_string())
    });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.yaml"), CM).unwrap();
    let args = DeleteArgs {
        filenames: vec![dir.path().to_str().unwrap().to_string()],
        recursive: false,
        kustomize: None,
        enforce_namespace: false,
        namespace: "ns".to_string(),
        resource_type: None,
        names: Vec::new(),
        all_namespaces: false,
        selector: None,
        field_selector: None,
        all: false,
        ignore_not_found: None,
    };
    let client = ApiClient::new(&url, false, None).unwrap();
    run(&client, &args, &DeleteOptions::default())
        .await
        .unwrap();
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .any(|l| l.starts_with("DELETE /api/v1/namespaces/ns/configmaps/a")));
}

/// `Builder.Path` (builder.go:448-450): naming only places without a manifest
/// is an error; an empty directory next to a manifest is not.
#[test]
fn a_directory_without_manifests_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("notes.txt"), CM).unwrap();
    let empty = dir.path().to_str().unwrap().to_string();
    assert_eq!(
        collect_files(std::slice::from_ref(&empty), false)
            .unwrap_err()
            .to_string(),
        format!("error reading [{empty}]: recognized file extensions are [.json .yaml .yml]")
    );
    assert_eq!(
        collect_files(&["-".to_string(), empty], false).unwrap(),
        ["-"]
    );
}
