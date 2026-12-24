//! `kubectl get --raw` and `--subresource` (cmd/get/get.go `Complete`,
//! `Validate`, `Run`; cmd/util/rawhttp/raw.go; cli-runtime resource/builder.go
//! `visitByResource`).

use std::io::{Read, Write};
use std::process::Command;
use std::sync::{Arc, Mutex};

fn respond(path: &str, table: bool) -> (u16, String) {
    let status = |code: u16, reason: &str, message: &str| {
        (
            code,
            format!(
                r#"{{"kind":"Status","apiVersion":"v1","status":"Failure","message":"{message}","reason":"{reason}","code":{code}}}"#
            ),
        )
    };
    let body = match path.split('?').next().unwrap() {
        "/api" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[{"metadata":{"name":""},"versions":[{"version":"v1","freshness":"Current","resources":[{"resource":"pods","scope":"Namespaced","responseKind":{"group":"","version":"v1","kind":"Pod"},"singularResource":"pod","verbs":["get","list"]}]}]}]}"#.to_string(),
        "/apis" => r#"{"apiVersion":"apidiscovery.k8s.io/v2","kind":"APIGroupDiscoveryList","items":[]}"#.to_string(),
        "/healthz" => "ok".to_string(),
        "/api/v1/namespaces/default/pods/p1/status" if table => r#"{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{},"columnDefinitions":[{"name":"Name","type":"string","format":"name"}],"rows":[{"cells":["p1-from-status"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{"name":"p1"}}}]}"#.to_string(),
        "/api/v1/namespaces/default/pods/p1/status" => r#"{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p1"},"status":{"phase":"Running"}}"#.to_string(),
        _ => return status(404, "NotFound", "nothing here"),
    };
    (200, body)
}

/// Returns the server URL and the request targets it saw.
fn spawn_server() -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let seen = seen2.clone();
            std::thread::spawn(move || {
                let mut buf = [0u8; 8192];
                let n = sock.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let path = req.split_whitespace().nth(1).unwrap_or("/").to_string();
                seen.lock().unwrap().push(path.clone());
                let (code, body) = respond(&path, req.contains("as=Table"));
                let resp = format!(
                    "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    (url, seen)
}

fn run(server: &str, args: &[&str]) -> (bool, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
        .args(["--server", server, "get"])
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

#[test]
fn raw_copies_the_response_body_unchanged() {
    let (url, seen) = spawn_server();
    let (ok, out, err) = run(&url, &["--raw", "/healthz?verbose=true#frag"]);
    assert!(ok, "{err}");
    assert_eq!(out, "ok");
    // Only the requested URI: no discovery, fragment dropped.
    assert_eq!(*seen.lock().unwrap(), ["/healthz?verbose=true"]);
}

/// `Request.URL` sends the parsed query re-encoded: `url.Values.Encode` sorts
/// by key, and `url.ParseQuery` drops what it cannot parse.
#[test]
fn raw_query_is_reencoded_as_client_go_does() {
    let (url, seen) = spawn_server();
    let (ok, _, err) = run(
        &url,
        &[
            "--raw",
            "/healthz?z=last&a=first%20x+y&flag&bad=%zz&s;=1&a=%2f~*",
        ],
    );
    assert!(ok, "{err}");
    assert_eq!(
        *seen.lock().unwrap(),
        ["/healthz?a=first+x+y&a=%2F~%2A&flag=&z=last"]
    );
}

/// `RequestURI` passes the decoded `URL.Path` to `AbsPath` (`path.Join`,
/// keeping a trailing slash), and sending re-escapes it.
#[test]
fn raw_path_is_decoded_and_cleaned_as_client_go_does() {
    for (uri, want) in [
        ("/healthz/./x/../", "/healthz/"),
        // `url.Parse` reads `//host/path`, but not `///path`, as a reference
        // with a host.
        ("//healthz/./x/../", "/"),
        ("//h/healthz", "/healthz"),
        ("//h", "/"),
        ("///healthz//x", "/healthz/x"),
        ("/api%2Fv1//pods%3Fa%20b%25", "/api/v1/pods%3Fa%20b%25"),
        ("/a%2F..%2Fhealthz", "/healthz"),
        ("http://h/%68ealthz//x", "/healthz/x"),
        ("http://h", "/"),
    ] {
        let (url, seen) = spawn_server();
        run(&url, &["--raw", uri]);
        assert_eq!(*seen.lock().unwrap(), [want], "{uri}");
    }
}

#[test]
fn raw_reports_a_failed_request() {
    let (url, _) = spawn_server();
    let (ok, out, err) = run(&url, &["--raw", "/nope"]);
    assert!(!ok, "{out}");
    assert!(err.contains("NotFound"), "{err}");
}

#[test]
fn raw_rejects_arguments_and_filtering_flags() {
    let (url, seen) = spawn_server();
    for (args, want) in [
        (
            &["pods", "--raw", "/healthz"][..],
            "arguments may not be passed when --raw is specified",
        ),
        (
            &["--raw", "/healthz", "-w"][..],
            "--raw may not be specified with other flags that filter the server request or alter the output",
        ),
        (
            &["--raw", "/healthz", "-l", "a=b"][..],
            "--raw may not be specified with other flags that filter the server request or alter the output",
        ),
        (
            &["--raw", "/healthz", "-o", "json"][..],
            "--raw and --output are mutually exclusive",
        ),
        (&["--raw", "healthz"][..], "--raw must be a valid URL path"),
        (&["--raw", "/a%zz"][..], "invalid URL escape \"%zz\""),
        (&["--raw", "/a%2"][..], "invalid URL escape \"%2\""),
        (&["--raw", "http://h/a%g0?q"][..], "invalid URL escape \"%g0\""),
        (&["--raw", "/a\tb"][..], "invalid control character in URL"),
        (&["--raw", "/a?b=c#%zz"][..], "invalid URL escape \"%zz\""),
    ] {
        let (ok, out, err) = run(&url, args);
        assert!(!ok, "{args:?}: {out}");
        assert!(err.contains(want), "{args:?}: {err}");
    }
    assert!(seen.lock().unwrap().is_empty());
}

#[test]
fn subresource_gets_the_subresource_of_a_named_object() {
    let (url, _) = spawn_server();
    let (ok, out, err) = run(&url, &["pod", "p1", "--subresource", "status"]);
    assert!(ok, "{err}");
    assert!(out.contains("p1-from-status"), "{out}");
    let (ok, out, err) = run(&url, &["pod/p1", "--subresource=status", "-o", "json"]);
    assert!(ok, "{err}");
    assert!(out.contains("Running"), "{out}");
}

/// `Request.Name` and `Request.SubResource` (`IsValidPathSegmentName`): each
/// must be one path segment, which is then escaped.
#[test]
fn subresource_and_name_must_be_path_segments() {
    let (url, seen) = spawn_server();
    for (name, sub, want) in [
        (
            "p1",
            "status/scale",
            "invalid subresource \"status/scale\": [may not contain '/']",
        ),
        ("p1", "..", "invalid subresource \"..\": [may not be '..']"),
        (
            "p%1",
            "status",
            "invalid resource name \"p%1\": [may not contain '%']",
        ),
    ] {
        let (ok, out, err) = run(&url, &["pod", name, "--subresource", sub, "-o", "json"]);
        assert!(!ok, "{out}");
        assert!(err.contains(want), "{err}");
    }
    let before = seen.lock().unwrap().len();
    let (ok, out, err) = run(&url, &["pod", "", "-o", "json"]);
    assert!(!ok, "{out}");
    assert!(err.contains("resource name may not be empty"), "{err}");
    // Only discovery, if anything: no request for the pods themselves.
    assert!(seen.lock().unwrap()[before..]
        .iter()
        .all(|path| !path.contains("/pods")));
    run(&url, &["pod", "p1", "--subresource", "a?b#c", "-o", "json"]);
    assert_eq!(
        seen.lock().unwrap().last().unwrap(),
        "/api/v1/namespaces/default/pods/p1/a%3Fb%23c"
    );
}

#[test]
fn subresource_is_refused_for_bulk_requests() {
    let (url, _) = spawn_server();
    for args in [
        &["pods", "--subresource", "status"][..],
        &["pods", "--subresource", "status", "-o", "json"][..],
    ] {
        let (ok, out, err) = run(&url, args);
        assert!(!ok, "{out}");
        assert!(
            err.contains("subresource cannot be used when bulk resources are specified"),
            "{err}"
        );
        assert!(out.is_empty(), "{out}");
    }
}
