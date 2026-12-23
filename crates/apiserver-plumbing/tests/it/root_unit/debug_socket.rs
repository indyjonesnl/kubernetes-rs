//! Unit tests for the `--debug-socket-path` unix socket.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use axum::body::Body;
    pub use axum::http::Request;
    pub use tower::ServiceExt;
}

mod tests {
    use super::__parent::*;
    use axum::http::{header, Method, StatusCode};
    use kubernetes_rs_apiserver_plumbing::debug_socket::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Fake flag setter: mirrors the production response without touching
    /// tracing (the success path would reload the global filter).
    fn echo_setter() -> StringFlagSetter {
        Arc::new(|v| {
            parse_uint32(v)?;
            let v = String::from_utf8_lossy(v);
            Ok(format!("successfully set klog.logging.verbosity to {v}"))
        })
    }

    async fn call(
        app: axum::Router,
        method: Method,
        path: &str,
        body: &str,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let resp = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::CONTENT_TYPE, "text/plain")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            headers,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    #[tokio::test]
    async fn socket_router_serves_pprof_routes() {
        let app = build_debug_socket_router(false);
        let (s, h, _) = call(app.clone(), Method::GET, "/debug/pprof", "").await;
        assert_eq!(s, StatusCode::FOUND);
        assert_eq!(h.get(header::LOCATION).unwrap(), "/debug/pprof/");
        let (s, h, text) = call(app.clone(), Method::GET, "/debug/pprof/", "").await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(
            h.get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert!(text.contains("Types of profiles available"));
        let (s, _, text) = call(app.clone(), Method::GET, "/debug/pprof/cmdline", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(text.contains('\0'));
        let (s, _, text) = call(app.clone(), Method::GET, "/debug/pprof/symbol", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(text.contains("num_symbols: 0"));
        let (s, _, _) = call(app.clone(), Method::GET, "/debug/pprof/profile", "").await;
        assert_eq!(s, StatusCode::NOT_IMPLEMENTED);
        let (s, _, _) = call(app.clone(), Method::GET, "/debug/pprof/trace", "").await;
        assert_eq!(s, StatusCode::NOT_IMPLEMENTED);
        let (s, _, _) = call(app.clone(), Method::GET, "/debug/pprof/nope", "").await;
        assert_eq!(s, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn socket_router_serves_flags_routes() {
        let app = build_debug_socket_router(false);
        let (s, _, text) = call(app.clone(), Method::GET, "/debug/flags", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(text.contains("<tr>v<br>"));
        let (s, _, _) = call(app.clone(), Method::GET, "/debug/flags/", "").await;
        assert_eq!(s, StatusCode::OK);
        // The prefix handler: any other path below /debug/flags/ is the index.
        let (s, _, text) = call(app.clone(), Method::GET, "/debug/flags/anything", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(text.contains("<tr>v<br>"));
        // GET on /debug/flags/v is not supported (only PUT).
        let (s, _, text) = call(app.clone(), Method::GET, "/debug/flags/v", "").await;
        assert_eq!(s, StatusCode::NOT_ACCEPTABLE);
        assert!(text.contains("unsupported http method"));
        // Bad body: parse failure is reported as 400.
        let (s, _, text) = call(app.clone(), Method::PUT, "/debug/flags/v", "nope").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(text.contains("strconv.ParseUint"));
    }

    /// `StringFlagPutHandler` (flags.go:112-134): PUT sets and reports, other
    /// methods 406, bad value 400, out-of-range value 400. A fake setter keeps
    /// the success path out of the global tracing filter.
    #[tokio::test]
    async fn flags_handler_puts_verbosity() {
        let app = install_routes(axum::Router::new(), echo_setter(), false);
        let (s, _, b) = call(app.clone(), Method::PUT, "/debug/flags/v", "4").await;
        assert_eq!(
            (s, b.as_str()),
            (
                StatusCode::OK,
                "successfully set klog.logging.verbosity to 4\n"
            )
        );
        let (s, _, b) = call(app.clone(), Method::GET, "/debug/flags/v", "").await;
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::NOT_ACCEPTABLE, "unsupported http method\n")
        );
        let (s, _, b) = call(app.clone(), Method::PUT, "/debug/flags/v", "abc").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert_eq!(b, "strconv.ParseUint: parsing \"abc\": invalid syntax\n");
        let (s, _, b) = call(app.clone(), Method::PUT, "/debug/flags/v", "99999999999").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(b.contains("value out of range"));
    }

    /// `pprof.Symbol` serves GET and POST (PCs in the body); the ServeMux has
    /// no method filter, so no pprof route answers 405.
    #[tokio::test]
    async fn pprof_routes_accept_any_method_like_servemux() {
        let app = build_debug_socket_router(false);
        let (s, _, b) = call(
            app.clone(),
            Method::POST,
            "/debug/pprof/symbol",
            "0x1234+0x5678",
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        // No symbol table is exposed (#5306): `num_symbols: 0` for GET and POST,
        // where Go reports `1` and resolves the PCs it was given.
        assert_eq!(b, "num_symbols: 0\n");
        let (s, _, b) = call(app.clone(), Method::GET, "/debug/pprof/symbol?0x1234", "").await;
        assert_eq!((s, b.as_str()), (StatusCode::OK, "num_symbols: 0\n"));
        let (s, _, _) = call(app, Method::POST, "/debug/pprof/cmdline", "").await;
        assert_eq!(s, StatusCode::OK);
    }

    #[test]
    fn parse_uint32_is_pure() {
        // `string(body)` keeps the raw bytes, so `%q` shows each invalid one.
        assert_eq!(
            parse_uint32(b"4\xff\x07".as_slice()).unwrap_err(),
            r#"strconv.ParseUint: parsing "4\xff\a": invalid syntax"#
        );
        assert_eq!(parse_uint32("0").unwrap(), 0);
        assert_eq!(parse_uint32("12345").unwrap(), 12345);
        assert!(parse_uint32("").is_err());
        assert!(parse_uint32("12a45").is_err());
        assert!(parse_uint32("4294967296").is_err());
        // `strconv.ParseUint` has no sign handling ($GOROOT/src/strconv/atoi.go:
        // "A sign prefix is not permitted"): `+4` and `-4` are invalid syntax.
        assert_eq!(parse_uint32("4294967295").unwrap(), u32::MAX);
        for bad in ["+4", "-4", " 4", "4 "] {
            let e = parse_uint32(bad).unwrap_err();
            assert!(e.ends_with("invalid syntax"), "{bad:?}: {e}");
        }
    }

    /// The `/debug/flags/` body is byte-for-byte `indexTmpl` (flags.go:67-93)
    /// for the single registered flag `v`; the expected text is the upstream
    /// raw-string literals, copied.
    #[tokio::test]
    async fn flags_index_is_byte_identical_to_upstream() {
        let app = install_routes(axum::Router::new(), echo_setter(), false);
        let (s, _, b) = call(app, Method::GET, "/debug/flags/", "").await;
        assert_eq!(s, StatusCode::OK);
        let expected = r#"<html>
<head>
<title>/debug/flags/</title>
</head>
<body>
/debug/flags/<br>
<br>
flags:<br>
<table>
<tr>v<br>
</table>
<br>
full flags configurable<br>
</body>
</html>
"#;
        assert_eq!(b, expected);
    }

    #[test]
    fn glog_setter_reports_parse_errors_without_tracing() {
        // The parse must fail before tracing is consulted, so these do not
        // touch the global filter (error path only).
        let e = glog_setter("nope").unwrap_err();
        assert!(e.contains("strconv.ParseUint"), "{e}");
        let e = glog_setter("4294967296").unwrap_err();
        assert!(e.contains("value out of range"), "{e}");
    }

    async fn wait_for_socket(path: &std::path::Path) -> std::path::PathBuf {
        for _ in 0..100 {
            if let Ok(md) = std::fs::metadata(path) {
                use std::os::unix::fs::FileTypeExt;
                if md.file_type().is_socket() {
                    return path.to_path_buf();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("socket never appeared at {}", path.display());
    }

    /// A context that is not cancelled.
    fn running() -> kubernetes_rs_middleware::lifecycle::LifecycleSignal {
        kubernetes_rs_middleware::lifecycle::LifecycleSignal::new("Stop")
    }

    #[tokio::test]
    async fn serves_over_a_real_unix_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("apiserver.sock");
        let sock_str = sock.to_string_lossy().into_owned();
        // A stale file at the path is removed before binding.
        std::fs::write(&sock, "stale").unwrap();
        let app = build_debug_socket_router(false);
        let path = sock_str.clone();
        tokio::spawn(async move {
            if let Err(e) = run_debug_socket(&path, app, running()).await {
                eprintln!("run_debug_socket failed: {e:#}");
            }
        });
        wait_for_socket(&sock).await;

        let mut stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
        stream
            .write_all(
                b"GET /debug/pprof/ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut resp = String::new();
        tokio::time::timeout(Duration::from_secs(10), stream.read_to_string(&mut resp))
            .await
            .expect("timed out reading response")
            .unwrap();
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        assert!(resp.contains("Types of profiles available"), "{resp}");
    }

    #[tokio::test]
    async fn refuses_a_path_that_cannot_be_removed() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("apiserver.sock");
        std::fs::create_dir(&sock).unwrap();
        std::fs::write(sock.join("keep"), b"x").unwrap(); // non-empty: os.Remove fails
        let app = build_debug_socket_router(false);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            run_debug_socket(&sock.to_string_lossy(), app, running()),
        )
        .await
        .expect("timed out");
        let e = result.unwrap_err();
        assert!(e.to_string().contains("failed to remove"), "{e}");
        // rmdir's error (ENOTEMPTY) is the real one, as in Go's os.Remove.
        assert!(
            e.to_string().to_lowercase().contains("not empty"),
            "expected the rmdir error, got: {e}"
        );
    }

    /// `os.Remove` removes an empty directory (unlink fails, rmdir succeeds),
    /// so the socket then binds there.
    #[tokio::test]
    async fn an_empty_directory_at_the_path_is_removed_like_os_remove() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("apiserver.sock");
        std::fs::create_dir(&sock).unwrap();
        let app = build_debug_socket_router(false);
        let path = sock.to_string_lossy().into_owned();
        let task = tokio::spawn(async move { run_debug_socket(&path, app, running()).await });
        for _ in 0..50 {
            if std::os::unix::fs::FileTypeExt::is_socket(
                &std::fs::metadata(&sock).unwrap().file_type(),
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let ft = std::fs::metadata(&sock).unwrap().file_type();
        assert!(std::os::unix::fs::FileTypeExt::is_socket(&ft), "{ft:?}");
        task.abort();
    }

    /// `RunWithContext`: cancelling the context closes the server, its open
    /// connections included, and removes the socket.
    #[tokio::test]
    async fn stopping_closes_the_connections_and_removes_the_socket() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("apiserver.sock");
        let path = sock.to_string_lossy().into_owned();
        let stop = running();
        let app = build_debug_socket_router(false);
        let task = tokio::spawn({
            let stop = stop.clone();
            async move { run_debug_socket(&path, app, stop).await }
        });
        wait_for_socket(&sock).await;
        let mut idle = tokio::net::UnixStream::connect(&sock).await.unwrap();

        stop.signal();

        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the socket server did not stop")
            .unwrap()
            .unwrap();
        assert!(!sock.exists(), "socket file left behind");
        let mut rest = Vec::new();
        // EOF or a reset: the connection is gone either way.
        let _ = tokio::time::timeout(Duration::from_secs(10), idle.read_to_end(&mut rest))
            .await
            .expect("connection left open");
        assert!(tokio::net::UnixStream::connect(&sock).await.is_err());
    }

    #[tokio::test]
    async fn bind_failure_propagates() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("does/not/exist/apiserver.sock");
        let app = build_debug_socket_router(false);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            run_debug_socket(&sock.to_string_lossy(), app, running()),
        )
        .await
        .expect("timed out");
        let e = result.unwrap_err();
        assert!(e.to_string().contains("listen error"), "{e}");
    }
}
