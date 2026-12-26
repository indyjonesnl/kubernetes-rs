//! What kubectl prints for a failed command (`cmdutil.CheckErr`,
//! cmd/util/helpers.go).

use std::io::{Read, Write};

fn stderr_of(server: &str, args: &[&str]) -> String {
    let out = crate::kubectl()
        .args(["--server", server])
        .args(args)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    String::from_utf8(out.stderr).unwrap()
}

/// Every request gets `status` and `body`.
fn spawn(status: &'static str, body: &'static str) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let _ = sock.read(&mut buf);
            let _ = write!(
                sock,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

#[test]
fn a_server_status_is_printed_once() {
    let url = spawn(
        "403 Forbidden",
        r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"nope","reason":"Forbidden","code":403}"#,
    );
    assert_eq!(
        stderr_of(&url, &["get", "--raw", "/version"]),
        "Error from server (Forbidden): nope\n"
    );
}

#[test]
fn any_other_error_is_prefixed() {
    assert_eq!(
        stderr_of("http://127.0.0.1:1", &["create", "-f", "/no/such/file"]),
        "error: the path \"/no/such/file\" does not exist\n"
    );
}

#[test]
fn a_refused_connection_names_the_server() {
    // A port that was free a moment ago: nothing listens on it.
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    assert_eq!(
        stderr_of(&format!("http://{address}"), &["get", "pods"]),
        format!(
            "The connection to the server {address} was refused - did you specify the right host or port?\n"
        )
    );
}

/// `checkErr`'s `isInvalidReasonStatusError` branch, with the cases of
/// `TestCheckInvalidErr` (cmd/util/helpers_test.go).
#[test]
fn an_invalid_status_names_the_object_and_its_causes() {
    for (details, expected) in [
        (
            r#","details":{"kind":"Invalid1","name":"invalidation","causes":[{"field":"field","message":"single"}]}"#,
            "The Invalid1 \"invalidation\" is invalid: field: single\n",
        ),
        (
            r#","details":{"kind":"Invalid2","name":"invalidation","causes":[{"field":"field1","message":"multi1"},{"field":"field2","message":"multi2"}]}"#,
            "The Invalid2 \"invalidation\" is invalid: \n* field1: multi1\n* field2: multi2\n",
        ),
        (
            r#","details":{"kind":"Invalid3","name":"invalidation"}"#,
            "The Invalid3 \"invalidation\" is invalid\n",
        ),
        (
            r#","details":{"kind":"Invalid4","name":"invalidation","causes":[{"field":"field4","message":"multi4"},{"field":"field4","message":"multi4"}]}"#,
            "The Invalid4 \"invalidation\" is invalid: field4: multi4\n",
        ),
        ("", "The request is invalid: Some message\n"),
        (r#","details":{}"#, "The request is invalid: Some message\n"),
        // `Details` is there, and so are causes, without kind or name: the
        // message is not repeated.
        (
            r#","details":{"causes":[{"field":"f","message":"m"}]}"#,
            "The request is invalid: f: m\n",
        ),
        (
            r#","details":null"#,
            "The request is invalid: Some message\n",
        ),
    ] {
        let body = format!(
            r#"{{"kind":"Status","apiVersion":"v1","status":"Failure","message":"Some message","reason":"Invalid","code":422{details}}}"#
        );
        let url = spawn("422 Unprocessable Entity", body.leak());
        assert_eq!(stderr_of(&url, &["get", "--raw", "/version"]), expected);
    }
}

/// Discovery of pods only; every other request is forbidden.
fn spawn_forbidding_pods() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for sock in listener.incoming() {
            let Ok(mut sock) = sock else { break };
            let mut buf = [0u8; 8192];
            let n = sock.read(&mut buf).unwrap_or(0);
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            let path = head.split_whitespace().nth(1).unwrap_or_default();
            let path = path.split('?').next().unwrap_or_default();
            let (status, body) = match path {
                "/api" => (
                    "200 OK",
                    r#"{"kind":"APIGroupDiscoveryList","apiVersion":"apidiscovery.k8s.io/v2","items":[{"metadata":{},"versions":[{"version":"v1","resources":[{"resource":"pods","responseKind":{"group":"","version":"","kind":"Pod"},"scope":"Namespaced","singularResource":"pod","verbs":["get","list"]}]}]}]}"#,
                ),
                "/apis" => (
                    "200 OK",
                    r#"{"kind":"APIGroupDiscoveryList","apiVersion":"apidiscovery.k8s.io/v2","items":[]}"#,
                ),
                _ => (
                    "403 Forbidden",
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"nope","reason":"Forbidden","code":403}"#,
                ),
            };
            let content_type = if status == "200 OK" {
                "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
            } else {
                "application/json"
            };
            let _ = write!(
                sock,
                "HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

/// `MultipleErrors`: each error of an aggregate on its own line, without an
/// `error: ` prefix.
#[test]
fn the_errors_of_an_aggregate_are_printed_one_per_line() {
    let url = spawn_forbidding_pods();
    assert_eq!(
        stderr_of(&url, &["get", "pods", "a", "b"]),
        "Error from server (Forbidden): nope\nError from server (Forbidden): nope\n"
    );
}
