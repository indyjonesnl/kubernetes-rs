//! `--cors-allowed-origins` / `--strict-transport-security-directives` wired
//! into the router (`server/config.go:1059` `WithCORS`, `:1079` `WithHSTS`;
//! filter behaviour itself is covered in `crates/middleware` `cors_filter` /
//! `hsts_filter`).

use kubernetes_rs_api_server::router::{with_server_filters, ServerFilters};
use kubernetes_rs_test_support::harness::TestApiServer;

fn server(origins: &[&str], hsts: &[&str]) -> TestApiServer {
    let mut api = TestApiServer::new();
    let f = ServerFilters::new(
        &origins.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        &hsts.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    )
    .unwrap();
    api.router = with_server_filters(api.router, &f);
    api
}

#[tokio::test]
async fn allowed_origin_gets_cors_headers_and_preflight_is_204() {
    let api = server(&[r"^https://example\.com$"], &[]);
    let (st, h, _, _) = api
        .send_with_headers("GET", "/api", &[("origin", "https://example.com")], None)
        .await;
    assert!(st.is_success(), "{st}");
    assert_eq!(h["access-control-allow-origin"], "https://example.com");
    assert_eq!(h["access-control-allow-credentials"], "true");

    let (st, h, _, _) = api
        .send_with_headers(
            "OPTIONS",
            "/api",
            &[("origin", "https://example.com")],
            None,
        )
        .await;
    assert_eq!(st, 204);
    assert!(h.contains_key("access-control-allow-methods"));

    let (_, h, _, _) = api
        .send_with_headers("GET", "/api", &[("origin", "https://evil.test")], None)
        .await;
    assert!(!h.contains_key("access-control-allow-origin"));
}

#[tokio::test]
async fn hsts_header_joins_directives() {
    let api = server(&[], &["max-age=31536000", "includeSubDomains"]);
    let (_, h, _, _) = api.send_with_headers("GET", "/api", &[], None).await;
    assert_eq!(
        h["strict-transport-security"],
        "max-age=31536000; includeSubDomains"
    );
    let plain = server(&[], &[]);
    let (_, h, _, _) = plain.send_with_headers("GET", "/api", &[], None).await;
    assert!(!h.contains_key("strict-transport-security"));
}

#[test]
fn invalid_origin_pattern_is_an_error() {
    let e = ServerFilters::new(&["(".to_string()], &[]).err().unwrap();
    assert!(e.contains("Invalid CORS allowed origin"), "{e}");
}
