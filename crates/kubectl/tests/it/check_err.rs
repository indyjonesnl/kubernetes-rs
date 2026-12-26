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
