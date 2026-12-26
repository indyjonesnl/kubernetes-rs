//! Unit tests moved from `src/commands/proxy.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use http_body_util::{BodyExt, Full};
    pub use hyper::body::Incoming;
    pub use hyper::server::conn::http1;
    pub use hyper::service::service_fn;
    pub use hyper::{Request, Response};
    pub use hyper_util::rt::TokioIo;
    pub use std::net::SocketAddr;
    pub use std::sync::Arc;
    pub use tokio::net::TcpListener;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubectl::commands::proxy::*;

    #[tokio::test]
    async fn test_proxy_binds_random_port() {
        let config = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                true,
                Some("test-token".to_string()),
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };

        let listener = bind_listener(&config).await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Port 0 should have been resolved to an actual port
        assert_ne!(addr.port(), 0);
        assert_eq!(addr.ip().to_string(), "127.0.0.1");
    }

    #[test]
    fn test_proxy_config_address_port_parsing() {
        // Verify that address:port strings parse to valid SocketAddr
        let cases = vec![
            ("127.0.0.1", 8001, "127.0.0.1:8001"),
            ("0.0.0.0", 9090, "0.0.0.0:9090"),
            ("127.0.0.1", 0, "127.0.0.1:0"),
        ];
        for (addr, port, expected) in cases {
            let formatted = format!("{}:{}", addr, port);
            let parsed: std::net::SocketAddr = formatted.parse().unwrap();
            assert_eq!(parsed.to_string(), expected);
        }
    }

    #[test]
    fn test_proxy_config_invalid_address() {
        let formatted = format!("{}:{}", "not-an-ip", 8001);
        let result: Result<std::net::SocketAddr, _> = formatted.parse();
        assert!(result.is_err());
    }

    #[test]
    fn test_proxy_api_server_trailing_slash_trimmed() {
        // The serve function trims trailing slashes from api_server
        let api_server = "https://localhost:6443/".trim_end_matches('/');
        assert_eq!(api_server, "https://localhost:6443");

        let api_server_no_slash = "https://localhost:6443".trim_end_matches('/');
        assert_eq!(api_server_no_slash, "https://localhost:6443");
    }

    #[test]
    fn test_proxy_target_url_construction() {
        // Verify target URL is built as api_server + path_and_query
        let api_server = "https://localhost:6443";
        let path_and_query = "/api/v1/namespaces/default/pods?limit=10";
        let target_url = format!("{}{}", api_server, path_and_query);
        assert_eq!(
            target_url,
            "https://localhost:6443/api/v1/namespaces/default/pods?limit=10"
        );
    }

    #[test]
    fn test_proxy_config_defaults() {
        let config = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 8001,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                false,
                None,
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        assert_eq!(config.address, "127.0.0.1");
        assert_eq!(config.port, 8001);
    }

    #[test]
    fn test_proxy_target_url_root_path() {
        let api_server = "https://localhost:6443";
        let path_and_query = "/";
        let target_url = format!("{}{}", api_server, path_and_query);
        assert_eq!(target_url, "https://localhost:6443/");
    }

    #[test]
    fn test_proxy_authorization_header_format() {
        let token = "my-bearer-token";
        let header = format!("Bearer {}", token);
        assert_eq!(header, "Bearer my-bearer-token");
    }

    #[tokio::test]
    async fn test_bind_listener_specific_port() {
        let config = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                false,
                None,
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let listener = bind_listener(&config).await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(addr.port() > 0);
    }

    #[tokio::test]
    async fn test_bind_listener_invalid_address_fails() {
        let config = ProxyConfig {
            address: "999.999.999.999".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                false,
                None,
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let result = bind_listener(&config).await;
        assert!(result.is_err());
    }

    #[test]
    fn test_proxy_target_url_with_query_params() {
        let api_server = "https://localhost:6443";
        let path_and_query = "/api/v1/pods?watch=true&resourceVersion=100";
        let target_url = format!("{}{}", api_server, path_and_query);
        assert_eq!(
            target_url,
            "https://localhost:6443/api/v1/pods?watch=true&resourceVersion=100"
        );
    }

    #[test]
    fn test_proxy_config_with_token() {
        let _config = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 8001,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                true,
                Some("my-secret-token".to_string()),
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
    }

    #[test]
    fn test_proxy_api_server_multiple_trailing_slashes() {
        let api_server = "https://localhost:6443///".trim_end_matches('/');
        assert_eq!(api_server, "https://localhost:6443");
    }

    #[tokio::test]
    async fn test_bind_listener_port_reuse_fails() {
        // Bind to a random port, then try to bind to the same port
        let config1 = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                false,
                None,
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let listener1 = bind_listener(&config1).await.unwrap();
        let bound_port = listener1.local_addr().unwrap().port();

        let config2 = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: bound_port,
            client: kubernetes_rs_client::http::ApiClient::new(
                "https://localhost:6443",
                false,
                None,
            )
            .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let result = bind_listener(&config2).await;
        assert!(
            result.is_err(),
            "Should fail to bind to an already-bound port"
        );
    }
}

/// Ports of `proxy_server_test.go` (`TestAccept`, `TestRegexpMatch`,
/// `TestExtractHost`) plus the 403 path of `FilterServer.ServeHTTP`.
mod proxy_filter {
    use kubernetes_rs_kubectl::commands::proxy::*;

    fn filter(reject_paths: &str, reject_methods: &str) -> FilterServer {
        FilterServer::new(
            DEFAULT_PATH_ACCEPT_RE,
            reject_paths,
            DEFAULT_HOST_ACCEPT_RE,
            reject_methods,
        )
        .unwrap()
    }

    #[test]
    fn proxy_filter_accept_table() {
        let d = DEFAULT_PATH_REJECT_RE;
        let m = DEFAULT_METHOD_REJECT_RE;
        let pod = "/api/v1/namespaces/default/pods/somepod";
        let cases: Vec<(&str, &str, &str, &str, &str, bool)> = vec![
            (d, m, "", "127.0.0.1", "GET", true),
            (d, m, "/api/v1/pods", "127.0.0.1", "GET", true),
            (d, m, "/api/v1/pods", "localhost", "GET", true),
            (
                d,
                m,
                "/api/v1/namespaces/default/pods/attachfoo",
                "localhost",
                "GET",
                true,
            ),
            (
                d,
                m,
                "/api/v1/namespaces/default/pods/execfoo",
                "localhost",
                "GET",
                true,
            ),
            (
                d,
                m,
                "/api/v1/namespaces/default/pods/foo/exec",
                "127.0.0.1",
                "GET",
                false,
            ),
            (
                d,
                m,
                "/api/v1/namespaces/default/pods/foo/attach",
                "127.0.0.1",
                "GET",
                false,
            ),
            // TestFilterServer test25 (proxy_server_test.go).
            (
                d,
                m,
                "/api/v1/nodes/somenode/proxy/run/somenamespace/somepod/somecontainer?cmd=id",
                "localhost",
                "POST",
                false,
            ),
            (d, m, "/api/v1/pods", "evil.com", "GET", false),
            (d, m, "/api/v1/pods", "localhost.evil.com", "GET", false),
            (d, m, "/api/v1/pods", "127a0b0c1", "GET", false),
            (d, m, "/ui", "localhost", "GET", true),
            (d, m, "/api/v1/pods", "localhost", "POST", true),
            (d, "POST", "/api/v1/pods", "localhost", "POST", false),
            (d, "PUT", pod, "localhost", "PUT", false),
            (d, "PATCH", pod, "localhost", "PATCH", false),
            (d, "POST,PUT,PATCH", pod, "localhost", "PATCH", false),
            (d, "POST,PUT,PATCH", pod, "localhost", "PUT", false),
            (
                d,
                m,
                "/api/v1/namespaces/default/pods/somepod/exec",
                "localhost",
                "POST",
                false,
            ),
            (
                "",
                m,
                "/api/v1/namespaces/default/pods/somepod/exec",
                "localhost",
                "POST",
                true,
            ),
        ];
        for (rp, rm, path, host, method, want) in cases {
            assert_eq!(
                filter(rp, rm).accept(method, path, host),
                want,
                "{rp} {rm} {path} {host} {method}"
            );
        }
    }

    #[test]
    fn proxy_filter_regexp_match() {
        let t = |s: &str, res: &str| matches_regexp(s, &make_regexp_array(res).unwrap());
        assert!(t("foo", "bar,.*"));
        assert!(t("foo", "bar,fo.*"));
        assert!(t("bar", "bar,fo.*"));
        assert!(!t("baz", "bar,fo.*"));
        assert!(make_regexp_array("(").is_err());
    }

    #[test]
    fn proxy_filter_extract_host() {
        assert_eq!(extract_host("localhost:8085"), "localhost");
        assert_eq!(extract_host("marmalade"), "marmalade");
        assert_eq!(extract_host("[::1]:8001"), "::1");
    }

    #[tokio::test]
    async fn proxy_filter_forbids_rejected_requests() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let cfg = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", false, None)
                .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let l = bind_listener(&cfg).await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(serve(l, cfg, Some(FilterServer::with_defaults())));
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /api/v1/pods HTTP/1.1\r\nHost: evil.com\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        assert!(out.starts_with("HTTP/1.1 403"), "{out}");
        assert!(out.contains("Forbidden"));
    }
}

/// `--reject-methods='POST,PUT,PATCH'` / `--accept-paths` style flag values
/// (proxy.go:128-134 and `MakeRegexpArrayOrDie`) build the filter that
/// `kubectl proxy` now installs.
mod proxy_flag_filters {
    use kubernetes_rs_kubectl::commands::proxy::*;

    #[test]
    fn reject_methods_flag_value_is_a_comma_separated_regexp_list() {
        let f = FilterServer::new(
            DEFAULT_PATH_ACCEPT_RE,
            DEFAULT_PATH_REJECT_RE,
            DEFAULT_HOST_ACCEPT_RE,
            "^POST$,^PUT$,^PATCH$",
        )
        .unwrap();
        assert!(f.accept("GET", "/api/v1/pods", "localhost"));
        for m in ["POST", "PUT", "PATCH"] {
            assert!(!f.accept(m, "/api/v1/pods", "localhost"), "{m}");
        }
    }

    #[test]
    fn accept_paths_and_hosts_flag_values_narrow_the_filter() {
        let f = FilterServer::new(
            "^/api/v1/namespaces/.*",
            DEFAULT_PATH_REJECT_RE,
            "^example\\.com$",
            DEFAULT_METHOD_REJECT_RE,
        )
        .unwrap();
        assert!(f.accept("GET", "/api/v1/namespaces/a", "example.com"));
        assert!(!f.accept("GET", "/apis/apps/v1", "example.com"));
        assert!(!f.accept("GET", "/api/v1/namespaces/a", "localhost"));
    }

    /// 1.35 `DefaultPathRejectRE` (proxy_server.go:43) lists exactly three
    /// paths: pods exec, pods attach and nodes proxy/run.
    #[test]
    fn default_filter_rejects_upstream_default_paths() {
        assert_eq!(
            DEFAULT_PATH_REJECT_RE,
            "^/api/.*/pods/.*/exec,^/api/.*/pods/.*/attach,^/api/.*/nodes/.*/proxy/run"
        );
        let f = FilterServer::with_defaults();
        assert!(!f.accept("GET", "/api/v1/namespaces/d/pods/p/exec", "localhost"));
        assert!(!f.accept("POST", "/api/v1/namespaces/d/pods/p/attach", "localhost"));
        assert!(!f.accept("GET", "/api/v1/nodes/n/proxy/run", "localhost"));
        assert!(f.accept("GET", "/api/v1/namespaces/d/pods/p/log", "localhost"));
    }

    #[test]
    fn default_filter_accepts_loopback_hosts_only() {
        assert_eq!(DEFAULT_PATH_ACCEPT_RE, "^.*");
        assert_eq!(DEFAULT_METHOD_REJECT_RE, "^$");
        let f = FilterServer::with_defaults();
        for h in ["localhost", "127.0.0.1", "[::1]"] {
            assert!(f.accept("GET", "/api/v1/pods", h), "{h}");
        }
        for h in ["evil.com", "localhost.evil.com", "10.0.0.1"] {
            assert!(!f.accept("GET", "/api/v1/pods", h), "{h}");
        }
        // The default method regexp "^$" matches only the empty method.
        assert!(f.accept("DELETE", "/api/v1/pods", "localhost"));
    }

    #[test]
    fn reject_paths_overrides_accept_paths() {
        let f = FilterServer::new(
            "^/api/.*",
            "^/api/v1/secrets",
            DEFAULT_HOST_ACCEPT_RE,
            DEFAULT_METHOD_REJECT_RE,
        )
        .unwrap();
        assert!(f.accept("GET", "/api/v1/pods", "localhost"));
        assert!(!f.accept("GET", "/api/v1/secrets", "localhost"));
    }

    #[tokio::test]
    async fn disable_filter_passes_everything() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let cfg = ProxyConfig {
            address: "127.0.0.1".to_string(),
            port: 0,
            client: kubernetes_rs_client::http::ApiClient::new("http://127.0.0.1:1", false, None)
                .unwrap(),
            append_server_path: false,
            static_dir: None,
            static_prefix: "/static/".to_string(),
            keepalive: 0,
            api_prefix: "/".to_string(),
            unix_socket: None,
        };
        let l = bind_listener(&cfg).await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(serve(l, cfg, None));
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(
            b"GET /api/v1/namespaces/d/pods/p/exec HTTP/1.1\r\nHost: evil.com\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        // Not filtered: the request reaches the (unreachable) upstream and
        // fails there, but is never answered 403 Forbidden.
        assert!(!out.starts_with("HTTP/1.1 403"), "{out}");
    }

    #[test]
    fn invalid_regexp_is_an_error() {
        assert!(FilterServer::new("(", "", "", "").is_err());
    }
}
