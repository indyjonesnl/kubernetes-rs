//! `Config.DisableCompression`: gzip is negotiated by default (Go's transport
//! sends `Accept-Encoding: gzip`) and is not when disabled.

use kubernetes_rs_client::http::{ApiClient, TransportOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn request_headers(disable: bool, insecure: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = s.read(&mut buf).await.unwrap();
        s.write_all(
            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
        )
        .await
        .unwrap();
        String::from_utf8_lossy(&buf[..n]).to_lowercase()
    });
    let client = ApiClient::with_transport_options(
        &format!("http://127.0.0.1:{port}"),
        insecure,
        None,
        None,
        None,
        None,
        &TransportOptions {
            tls_server_name: None,
            disable_compression: disable,
            proxy_url: None,
        },
    )
    .unwrap();
    let _: serde_json::Value = client.get("/version").await.unwrap();
    server.await.unwrap()
}

#[tokio::test]
async fn gzip_is_requested_by_default() {
    assert!(request_headers(false, false)
        .await
        .contains("accept-encoding: gzip"));
}

#[tokio::test]
async fn disable_compression_with_custom_tls_sends_no_gzip() {
    // insecure-skip-tls-verify makes TLSConfigFor non-nil: a dedicated
    // transport with DisableCompression (transport/cache.go:140).
    assert!(!request_headers(true, true)
        .await
        .contains("accept-encoding: gzip"));
}

#[tokio::test]
async fn disable_compression_without_tls_config_keeps_gzip_like_default_transport() {
    // TLSConfigFor == nil -> http.DefaultTransport (transport/cache.go:103-105),
    // which ignores DisableCompression.
    assert!(request_headers(true, false)
        .await
        .contains("accept-encoding: gzip"));
}
