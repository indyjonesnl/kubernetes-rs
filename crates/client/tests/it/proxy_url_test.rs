//! `Config.Proxy` from the kubeconfig `proxy-url`
//! (client-go tools/clientcmd/client_config.go:198-204): every request,
//! including the websocket upgrade, goes through it.

use kubernetes_rs_client::http::{ApiClient, TransportOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A host that cannot resolve: only a proxy can answer for it.
const SERVER: &str = "http://apiserver.invalid:6443";

fn client(proxy_url: &str) -> anyhow::Result<ApiClient> {
    ApiClient::with_transport_options(
        SERVER,
        false,
        None,
        None,
        None,
        None,
        &TransportOptions {
            proxy_url: Some(proxy_url.to_string()),
            ..Default::default()
        },
    )
}

const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";

/// Accepts one connection, returns the request line it got.
async fn http_proxy() -> (String, tokio::task::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = s.read(&mut buf).await.unwrap();
        s.write_all(OK).await.unwrap();
        let req = String::from_utf8_lossy(&buf[..n]).to_string();
        req.lines().next().unwrap().to_string()
    });
    (url, task)
}

#[tokio::test]
async fn requests_go_through_the_proxy() {
    let (url, proxy) = http_proxy().await;
    let _: serde_json::Value = client(&url).unwrap().get("/version").await.unwrap();
    assert_eq!(
        proxy.await.unwrap(),
        "GET http://apiserver.invalid:6443/version HTTP/1.1"
    );
}

#[tokio::test]
async fn websocket_upgrade_goes_through_the_proxy() {
    let (url, proxy) = http_proxy().await;
    client(&url)
        .unwrap()
        .websocket_upgrade_request("/exec", "dGhlIHNhbXBsZSBub25jZQ==", &[])
        .await
        .unwrap();
    assert_eq!(
        proxy.await.unwrap(),
        "GET http://apiserver.invalid:6443/exec HTTP/1.1"
    );
}

/// Go's SOCKS5 dialer hands the host name to the proxy to resolve.
#[tokio::test]
async fn socks5_proxy_resolves_the_server_name() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("socks5://{}", listener.local_addr().unwrap());
    let proxy = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let mut hello = [0u8; 2];
        s.read_exact(&mut hello).await.unwrap();
        let mut methods = vec![0u8; hello[1] as usize];
        s.read_exact(&mut methods).await.unwrap();
        s.write_all(&[5, 0]).await.unwrap();
        // VER CMD RSV ATYP=domain LEN name PORT
        let mut head = [0u8; 5];
        s.read_exact(&mut head).await.unwrap();
        assert_eq!(head[3], 3, "address type");
        let mut name = vec![0u8; head[4] as usize + 2];
        s.read_exact(&mut name).await.unwrap();
        name.truncate(head[4] as usize);
        s.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0])
            .await
            .unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = s.read(&mut buf).await.unwrap();
        s.write_all(OK).await.unwrap();
        String::from_utf8(name).unwrap()
    });
    let _: serde_json::Value = client(&url).unwrap().get("/version").await.unwrap();
    assert_eq!(proxy.await.unwrap(), "apiserver.invalid");
}

/// `parseProxyURL` (client-go tools/clientcmd/helpers.go:38-50), with the
/// cases of `TestCreateClientConfigWithProxy`.
#[test]
fn unsupported_proxy_urls_are_rejected() {
    for (proxy_url, scheme) in [
        ("socks6://example.com", "socks6"),
        ("example.com", ""),
        ("chewbacca@example.com", ""),
    ] {
        let err = client(proxy_url).err().unwrap();
        assert_eq!(
            format!("{err:#}"),
            format!("unsupported scheme \"{scheme}\", must be http, https, or socks5"),
        );
    }
    for proxy_url in [
        "socks5://example.com",
        "https://example.com",
        "http://example.com",
    ] {
        client(proxy_url).unwrap();
    }
}
