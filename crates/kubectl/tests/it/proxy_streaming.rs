//! `kubectl proxy` streams as `UpgradeAwareHandler` does: its reverse proxy
//! flushes the response while the API server is still writing it
//! (`defaultFlushInterval`,
//! staging/src/k8s.io/apimachinery/pkg/util/proxy/upgradeaware.go) and sends
//! the request body as it arrives.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::proxy::{serve, FilterServer, ProxyConfig};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The proxy of the server at `url`, and a connection to it.
async fn connect(url: &str) -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = ProxyConfig {
        address: "127.0.0.1".to_string(),
        port: 0,
        client: ApiClient::new(url, false, None).unwrap(),
        append_server_path: false,
        api_prefix: "/".to_string(),
        unix_socket: None,
        static_dir: None,
        static_prefix: "/static/".to_string(),
        keepalive: 0,
    };
    tokio::spawn(serve(listener, config, Some(FilterServer::with_defaults())));
    TcpStream::connect(addr).await.unwrap()
}

/// Read until `wanted` has arrived.
async fn read_until(stream: &mut TcpStream, wanted: &str) -> String {
    let mut seen = Vec::new();
    let reading = async {
        let mut buf = [0; 1024];
        while !String::from_utf8_lossy(&seen).contains(wanted) {
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed before {wanted:?}");
            seen.extend_from_slice(&buf[..n]);
        }
    };
    let timely = tokio::time::timeout(Duration::from_secs(5), reading).await;
    assert!(timely.is_ok(), "{wanted:?} never arrived");
    String::from_utf8_lossy(&seen).into_owned()
}

/// A watch: one event, then the response stays open.
#[tokio::test]
async fn a_response_is_passed_on_while_the_server_is_still_writing_it() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut tcp, _) = upstream.accept().await.unwrap();
        read_until(&mut tcp, "\r\n\r\n").await;
        tcp.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n6\r\nevent\n\r\n")
            .await
            .unwrap();
        tcp
    });
    let mut client = connect(&url).await;
    client
        .write_all(b"GET /api/v1/pods?watch=true HTTP/1.1\r\nhost: localhost\r\n\r\n")
        .await
        .unwrap();
    read_until(&mut client, "event\n").await;
    drop(server.await.unwrap());
}

/// An upload: the server sees the first part before the caller has sent all.
#[tokio::test]
async fn a_request_body_is_passed_on_while_the_caller_is_still_writing_it() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut tcp, _) = upstream.accept().await.unwrap();
        read_until(&mut tcp, "first").await;
        tcp.write_all(b"HTTP/1.1 201 Created\r\ncontent-length: 4\r\n\r\nseen")
            .await
            .unwrap();
        // Keep reading, so the connection is not reset.
        let mut rest = Vec::new();
        let _ = tcp.read_to_end(&mut rest).await;
    });
    let mut client = connect(&url).await;
    client
        .write_all(
            b"POST /api/v1/pods HTTP/1.1\r\nhost: localhost\r\n\
              transfer-encoding: chunked\r\n\r\n5\r\nfirst\r\n",
        )
        .await
        .unwrap();
    read_until(&mut client, "seen").await;
}
