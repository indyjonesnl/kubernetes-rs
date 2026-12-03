//! `tls-server-name` (rest.TLSClientConfig.ServerName): the request goes to
//! the override name (pinned to the real address) and keeps the original
//! authority as the Host header.

use kubernetes_rs_client::http::ApiClient;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test]
async fn server_name_override_pins_dns_and_keeps_host_header() {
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
        String::from_utf8_lossy(&buf[..n]).to_string()
    });
    let client = ApiClient::with_tls_server_name(
        &format!("http://127.0.0.1:{port}"),
        false,
        None,
        None,
        None,
        None,
        Some("kube.example.test"),
    )
    .unwrap();
    let v: serde_json::Value = client.get("/version").await.unwrap();
    assert_eq!(v, serde_json::json!({}));
    let req = server.await.unwrap().to_lowercase();
    assert!(req.starts_with("get /version"), "{req}");
    assert!(req.contains(&format!("host: 127.0.0.1:{port}")), "{req}");
}

#[test]
fn empty_server_name_is_unset() {
    assert!(ApiClient::with_tls_server_name(
        "http://127.0.0.1:1",
        false,
        None,
        None,
        None,
        None,
        Some("")
    )
    .is_ok());
}
