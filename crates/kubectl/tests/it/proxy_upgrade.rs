//! `kubectl proxy` tunnels upgrade requests (`UpgradeAwareHandler.tryUpgrade`,
//! staging/src/k8s.io/apimachinery/pkg/util/proxy/upgradeaware.go).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::proxy::{serve, FilterServer, ProxyConfig};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// Everything up to and including the blank line.
async fn head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let byte = tokio::time::timeout(Duration::from_secs(10), stream.read_u8())
            .await
            .expect("no response head")
            .unwrap();
        head.push(byte);
    }
    String::from_utf8(head).unwrap().to_ascii_lowercase()
}

/// A server that answers its one request with `response` and then echoes; the
/// proxy of it, asked to upgrade.
async fn upgrade(response: &'static str) -> (TcpStream, String) {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", backend.local_addr().unwrap());
    let (sent, received) = oneshot::channel();
    tokio::spawn(async move {
        let (mut stream, _) = backend.accept().await.unwrap();
        sent.send(head(&mut stream).await).unwrap();
        stream.write_all(response.as_bytes()).await.unwrap();
        let (mut read, mut write) = stream.split();
        let _ = tokio::io::copy(&mut read, &mut write).await;
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = ProxyConfig {
        address: "127.0.0.1".to_string(),
        port: 0,
        client: ApiClient::new(&url, false, Some("secret".to_string())).unwrap(),
        append_server_path: false,
        api_prefix: "/".to_string(),
        unix_socket: None,
        static_dir: None,
        static_prefix: "/static/".to_string(),
        keepalive: 0,
    };
    tokio::spawn(serve(listener, config, Some(FilterServer::with_defaults())));

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(
            b"GET /api/v1/namespaces/ns/pods/p/portforward?ports=80 HTTP/1.1\r\n\
              Host: localhost\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\n\
              X-Stream-Protocol-Version: portforward.k8s.io\r\n\r\n",
        )
        .await
        .unwrap();
    let request = tokio::time::timeout(Duration::from_secs(10), received)
        .await
        .expect("the request did not arrive")
        .unwrap();
    (client, request)
}

#[tokio::test]
async fn an_upgraded_connection_is_tunnelled_both_ways() {
    let (mut client, request) = upgrade(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: SPDY/3.1\r\n\r\n",
    )
    .await;
    for header in [
        "get /api/v1/namespaces/ns/pods/p/portforward?ports=80 http/1.1",
        "connection: upgrade",
        "upgrade: spdy/3.1",
        "x-stream-protocol-version: portforward.k8s.io",
        "x-forwarded-for: 127.0.0.1",
        "authorization: bearer secret",
    ] {
        assert!(request.contains(header), "{header}: {request}");
    }

    let response = head(&mut client).await;
    assert!(response.starts_with("http/1.1 101"), "{response}");
    assert!(response.contains("upgrade: spdy/3.1"), "{response}");

    for message in [b"ping", b"pong"] {
        client.write_all(message).await.unwrap();
        let mut echoed = [0; 4];
        tokio::time::timeout(Duration::from_secs(10), client.read_exact(&mut echoed))
            .await
            .expect("nothing echoed")
            .unwrap();
        assert_eq!(&echoed, message);
    }
}

/// The whole response; the proxy closes the connection after it.
async fn rest(mut client: TcpStream) -> String {
    let mut response = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        client.read_to_string(&mut response),
    )
    .await
    .expect("the connection stayed open")
    .unwrap();
    response.to_ascii_lowercase()
}

#[tokio::test]
async fn a_refused_upgrade_is_echoed_and_closes_the_connection() {
    let (client, _) =
        upgrade("HTTP/1.1 403 Forbidden\r\nContent-Length: 4\r\nX-Why: rbac\r\n\r\nnope").await;
    let response = rest(client).await;
    assert!(response.starts_with("http/1.1 403"), "{response}");
    assert!(response.contains("x-why: rbac"), "{response}");
    assert!(response.ends_with("\r\n\r\nnope"), "{response}");
}

#[tokio::test]
async fn any_other_answer_to_an_upgrade_is_an_error() {
    let (mut client, _) = upgrade("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
    let response = head(&mut client).await;
    assert!(response.starts_with("http/1.1 500"), "{response}");
    let mut body = [0; 41];
    client.read_exact(&mut body).await.unwrap();
    assert_eq!(&body, b"invalid upgrade response: status code 200");
}
