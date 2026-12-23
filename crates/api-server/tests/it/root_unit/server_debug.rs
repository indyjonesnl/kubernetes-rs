//! Unit tests for `server_debug.rs`, moved out of `src/`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use axum::body::Bytes;
    pub use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
    pub use axum::response::{IntoResponse, Response};
    pub use axum::routing::any;
    pub use axum::Router;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use axum::body::Body;
    use axum::http::Request;
    use kubernetes_rs_api_server::server_debug::*;
    use tower::ServiceExt;

    async fn call(
        app: &Router,
        method: &str,
        path: &str,
        body: &str,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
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

    fn echo_setter() -> StringFlagSetter {
        Arc::new(|v| {
            parse_uint32(v)?;
            let v = String::from_utf8_lossy(v);
            Ok(format!("successfully set klog.logging.verbosity to {v}"))
        })
    }

    /// `installAPI` (config.go:1103-1112): no routes at all when
    /// `--profiling=false`; the requests fall through to the 404 fallback.
    #[tokio::test]
    async fn disabled_profiling_installs_nothing() {
        let app = install_profiling_handler(Router::new(), false, false, echo_setter());
        for (m, p) in [
            ("GET", "/debug/pprof/"),
            ("GET", "/debug/pprof/cmdline"),
            ("GET", "/debug/pprof"),
            ("GET", "/debug/flags"),
            ("GET", "/debug/flags/v"),
            ("PUT", "/debug/flags/v"),
        ] {
            let (s, _, _) = call(&app, m, p, "").await;
            assert_eq!(s, StatusCode::NOT_FOUND, "{m} {p}");
        }
    }

    #[tokio::test]
    async fn bare_pprof_path_redirects_302_to_trailing_slash() {
        let app = install_profiling_handler(Router::new(), true, false, echo_setter());
        let (s, headers, _) = call(&app, "GET", "/debug/pprof", "").await;
        assert_eq!(s, StatusCode::FOUND);
        assert_eq!(headers.get(header::LOCATION).unwrap(), "/debug/pprof/");
    }

    #[tokio::test]
    async fn enabled_profiling_serves_pprof() {
        let app = install_profiling_handler(Router::new(), true, false, echo_setter());
        let (s, _, b) = call(&app, "GET", "/debug/pprof/", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(b.contains("Types of profiles available"));
        let (s, _, b) = call(&app, "GET", "/debug/pprof/cmdline", "").await;
        assert_eq!(s, StatusCode::OK);
        assert!(!b.is_empty());
        // `pprof.Cmdline`: NUL-joined os.Args.
        assert!(b.contains('\0'));
        let (s, _, b) = call(&app, "GET", "/debug/pprof/symbol", "").await;
        assert_eq!((s, b.as_str()), (StatusCode::OK, "num_symbols: 0\n"));
        let (s, _, b) = call(&app, "GET", "/debug/pprof/nope", "").await;
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::NOT_FOUND, "Unknown profile\n")
        );
        let (s, _, _) = call(&app, "GET", "/debug/pprof/profile", "").await;
        assert_eq!(s, StatusCode::NOT_IMPLEMENTED);
        // Any method reaches the handler (UnlistedHandleFunc dispatches on path
        // only); pprof.Symbol takes its addresses from a POST body.
        let (s, _, b) = call(&app, "POST", "/debug/pprof/symbol", "0x1+0x2").await;
        assert_eq!((s, b.as_str()), (StatusCode::OK, "num_symbols: 0\n"));
        let (s, _, _) = call(&app, "POST", "/debug/pprof/cmdline", "").await;
        assert_eq!(s, StatusCode::OK);
    }

    #[tokio::test]
    async fn flags_index_lists_v() {
        let app = install_profiling_handler(Router::new(), true, false, echo_setter());
        for path in ["/debug/flags", "/debug/flags/"] {
            let (s, _, b) = call(&app, "GET", path, "").await;
            assert_eq!(s, StatusCode::OK, "{path}");
            assert!(b.contains("/debug/flags/"), "{path}");
            assert!(b.contains("<tr>v<br>"), "{path}");
        }
    }

    /// `StringFlagPutHandler` (flags.go:112-134): PUT sets, other methods 406,
    /// bad value 400, out-of-range value 400.
    #[tokio::test]
    async fn enabled_flags_handler_puts_verbosity() {
        let app = install_profiling_handler(Router::new(), true, false, echo_setter());
        let (s, _, b) = call(&app, "PUT", "/debug/flags/v", "4").await;
        assert_eq!(
            (s, b.as_str()),
            (
                StatusCode::OK,
                "successfully set klog.logging.verbosity to 4\n"
            )
        );
        let (s, _, b) = call(&app, "GET", "/debug/flags/v", "").await;
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::NOT_ACCEPTABLE, "unsupported http method\n")
        );
        let (s, _, b) = call(&app, "PUT", "/debug/flags/v", "abc").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert_eq!(b, "strconv.ParseUint: parsing \"abc\": invalid syntax\n");
        let (s, _, b) = call(&app, "PUT", "/debug/flags/v", "99999999999").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);
        assert!(b.contains("value out of range"));
    }

    #[test]
    fn glog_setter_rejects_non_numeric() {
        assert!(glog_setter("-1").is_err());
        assert!(glog_setter("").is_err());
    }
}
