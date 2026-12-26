//! `kubectl proxy --api-prefix` and `--unix-socket`
//! (staging/src/k8s.io/kubectl/pkg/cmd/proxy/proxy.go, `NewCmdProxy`;
//! pkg/proxy/proxy_server.go, `NewServer`, `NewProxyHandler`, `ListenUnix`;
//! test/e2e/kubectl/kubectl.go "should support --unix-socket=/path").

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// An API server that answers with the request line it got.
fn api_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() > 2 {
                line.clear();
            }
            let body = request.trim_end();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    url
}

/// A running `kubectl proxy`, and what it printed that it serves on.
pub(crate) struct Proxy {
    child: Child,
    pub(crate) address: String,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(crate) fn command(args: &[&str]) -> Command {
    let mut command = crate::kubectl();
    command
        .env("KUBECONFIG", "/dev/null")
        .args(["--server", &api_server(), "proxy"])
        .args(args);
    command
}

pub(crate) fn start(args: &[&str]) -> Proxy {
    let mut child = command(args).stdout(Stdio::piped()).spawn().unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line
        .trim_end()
        .strip_prefix("Starting to serve on ")
        .unwrap_or_else(|| panic!("unexpected output {line:?}"))
        .to_string();
    Proxy { child, address }
}

/// The whole response to `GET path`.
fn get<S: Read + Write>(mut stream: S, path: &str) -> String {
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

impl Proxy {
    pub(crate) fn pid(&self) -> u32 {
        self.child.id()
    }

    pub(crate) fn get(&self, path: &str) -> String {
        let stream = TcpStream::connect(&self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        get(stream, path)
    }
}

/// `stripLeaveSlash`, for a prefix outside `/api`; the trailing slash is
/// added by `Complete`.
#[test]
fn an_api_prefix_is_stripped() {
    let proxy = start(&["--port=0", "--api-prefix=/k8s"]);
    let response = proxy.get("/k8s/api/v1/pods?limit=1");
    assert!(
        response.ends_with("GET /api/v1/pods?limit=1 HTTP/1.1"),
        "{response}"
    );
    let outside = proxy.get("/api/v1/pods");
    assert!(outside.starts_with("HTTP/1.1 404"), "{outside}");
    // `ServeMux` redirects the prefix without its slash.
    let bare = proxy.get("/k8s?a=b");
    assert!(bare.starts_with("HTTP/1.1 301"), "{bare}");
    assert!(
        bare.to_lowercase().contains("location: /k8s/?a=b\r\n"),
        "{bare}"
    );
}

/// The filter sees the stripped path.
#[test]
fn the_filter_applies_under_an_api_prefix() {
    let proxy = start(&["--port=0", "--api-prefix=/k8s/"]);
    let response = proxy.get("/k8s/api/v1/namespaces/d/pods/p/exec");
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
}

/// A prefix starting with `/api` is part of the path that is proxied.
#[test]
fn an_api_prefix_under_api_is_kept() {
    let proxy = start(&["--port=0", "--api-prefix=/apis"]);
    let response = proxy.get("/apis/apps/v1");
    assert!(
        response.ends_with("GET /apis/apps/v1 HTTP/1.1"),
        "{response}"
    );
}

/// `ServeMux` redirects a path that is not clean, so `--reject-paths` cannot
/// be passed by with `//` or `..`.
#[test]
fn an_unclean_path_is_redirected() {
    let proxy = start(&["--port=0"]);
    for (path, clean) in [
        (
            "//api/v1/namespaces/d/pods/p/exec",
            "/api/v1/namespaces/d/pods/p/exec",
        ),
        ("/version/../api/v1/", "/api/v1/"),
    ] {
        let response = proxy.get(path);
        assert!(response.starts_with("HTTP/1.1 301"), "{response}");
        assert!(
            response
                .to_lowercase()
                .contains(&format!("location: {clean}\r\n")),
            "{response}"
        );
    }
}

#[test]
fn a_unix_socket_serves_the_api() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("proxy.sock");
    // A stale socket is removed.
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let flag = format!("--unix-socket={}", path.display());
    let proxy = start(&[&flag]);
    assert_eq!(proxy.address, path.display().to_string());
    let mode = std::fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0, "only the user may connect: {mode:o}");
    let response = get(UnixStream::connect(&path).unwrap(), "/api");
    assert!(response.ends_with("GET /api HTTP/1.1"), "{response}");
}

#[test]
fn a_unix_socket_excludes_a_port() {
    let output = command(&["-u", "/nonexistent/s", "--port=0"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot set --unix-socket and --port at the same time"),
        "{stderr}"
    );
}

/// `FilterServer.ServeHTTP` matches `req.URL.Path`, which is percent-decoded.
#[test]
fn the_filter_matches_the_decoded_path() {
    let proxy = start(&["--port=0"]);
    let response = proxy.get("/api/v1/namespaces/d/pods/p/%65xec");
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
}

/// `ServeMux` matches the prefix segment by segment, each unescaped, and
/// `stripLeaveSlash` edits the unescaped `req.URL.Path`, which is then escaped
/// again. The expectations are those of the same mux run with Go.
#[test]
fn an_api_prefix_is_matched_against_the_unescaped_segments() {
    let proxy = start(&["--port=0", "--api-prefix=/k8s"]);
    for (path, forwarded) in [
        ("/%6b8s/api/v1", "/api/v1"),
        ("/k8s/api/a%2Fb", "/api/a/b"),
        ("/k8s/%70ods", "/pods"),
        ("/k8s/a%20b", "/a%20b"),
    ] {
        let response = proxy.get(path);
        assert!(
            response.ends_with(&format!("GET {forwarded} HTTP/1.1")),
            "{path}: {response}"
        );
    }
    // An escaped slash does not end a segment.
    let response = proxy.get("/k8s%2Fapi/v1");
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    let response = proxy.get("/%6b8s");
    assert!(
        response.to_lowercase().contains("location: /k8s/\r\n"),
        "{response}"
    );
}

/// `parsePattern` unescapes the prefix's segments for the mux, while
/// `stripLeaveSlash` trims the prefix as configured from the unescaped path.
/// The expectations are those of the same code run with Go.
#[test]
fn an_escaped_api_prefix_is_unescaped_by_the_mux_only() {
    let proxy = start(&["--port=0", "--api-prefix=/%6b8s"]);
    let bare = proxy.get("/k8s");
    assert!(
        bare.to_lowercase().contains("location: /k8s/\r\n"),
        "{bare}"
    );
    // The mux matches one of these, the strip the other, neither both.
    for path in ["/k8s/api/v1", "/%6b8s/api/v1", "/%256b8s/api/v1"] {
        let response = proxy.get(path);
        assert!(response.starts_with("HTTP/1.1 404"), "{path}: {response}");
    }
}

/// An escaped slash in the prefix is part of one segment of the pattern, and
/// the redirect is built from the unescaped request path.
#[test]
fn an_escaped_slash_in_the_api_prefix_does_not_separate_segments() {
    let proxy = start(&["--port=0", "--api-prefix=/a%2Fb"]);
    let bare = proxy.get("/a%2Fb");
    assert!(
        bare.to_lowercase().contains("location: /a/b/\r\n"),
        "{bare}"
    );
    let outside = proxy.get("/a/b/x");
    assert!(outside.starts_with("HTTP/1.1 404"), "{outside}");
}

/// Nothing is stripped under `/api`, so an escaped prefix there serves.
#[test]
fn an_escaped_api_prefix_under_api_serves() {
    let proxy = start(&["--port=0", "--api-prefix=/api/%76%31"]);
    let response = proxy.get("/api/v1/pods");
    assert!(
        response.ends_with("GET /api/v1/pods HTTP/1.1"),
        "{response}"
    );
}

/// A segment with an invalid escape is a literal as a whole.
#[test]
fn an_invalid_escape_leaves_the_prefix_segment_as_written() {
    let proxy = start(&["--port=0", "--api-prefix=/k%zz%38s"]);
    let response = proxy.get("/k%25zz%2538s/x");
    assert!(response.ends_with("GET /x HTTP/1.1"), "{response}");
}

/// With the default prefix nothing is stripped, so the path keeps its escapes.
#[test]
fn without_an_api_prefix_the_escapes_are_forwarded() {
    let proxy = start(&["--port=0"]);
    let response = proxy.get("/api/a%2Fb");
    assert!(response.ends_with("GET /api/a%2Fb HTTP/1.1"), "{response}");
}
