//! Every api-server listener serves the router through `serve_listener`, which
//! makes the peer address available to handlers as `ConnectInfo<SocketAddr>`
//! (Go's `http.Request.RemoteAddr`). The aggregator proxy reads it to append
//! `X-Forwarded-For` (`upgradeaware.go`), and before this nothing in the
//! serving stack supplied it, so the header was never sent.

use axum::extract::ConnectInfo;
use axum::routing::get;
use axum::Router;
use kubernetes_rs_api_server::lifecycle::LifecycleSignal;
use kubernetes_rs_api_server::serve_listener;
use std::net::SocketAddr;

async fn peer(ConnectInfo(addr): ConnectInfo<SocketAddr>) -> String {
    addr.to_string()
}

#[tokio::test]
async fn handlers_see_the_peer_address() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_addr = listener.local_addr().unwrap();
    let app = Router::new().route("/peer", get(peer));
    let stop = LifecycleSignal::new("StopHTTPServer");
    let server = tokio::spawn(serve_listener(
        listener,
        app,
        None,
        stop.clone(),
        std::time::Duration::from_secs(5),
        0,
    ));

    // Pin the client's local port so the assertion is exact.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let client_addr = socket.local_addr().unwrap();
    let stream = socket.connect(server_addr).await.unwrap();

    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .unwrap();
    tokio::spawn(conn);
    let req = hyper::Request::builder()
        .uri("/peer")
        .header("host", "x")
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    assert_eq!(resp.status(), 200);
    let body = http_body_util::BodyExt::collect(resp.into_body())
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(std::str::from_utf8(&body).unwrap(), client_addr.to_string());

    // `server.Shutdown`: the idle keep-alive connection is closed and the
    // listener stops, well inside the timeout.
    stop.signal();
    tokio::time::timeout(std::time::Duration::from_secs(4), server)
        .await
        .expect("the server drains")
        .unwrap()
        .unwrap();
}

/// The server's first SETTINGS frame: `SETTINGS_MAX_CONCURRENT_STREAMS` is 100
/// by default and the flag's value when set (secure_serving.go:191-198).
#[tokio::test]
async fn advertises_the_upstream_max_concurrent_streams() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for (flag, want) in [(0, 100), (42, 42)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_listener(
            listener,
            Router::new(),
            None,
            LifecycleSignal::new("StopHTTPServer"),
            std::time::Duration::from_secs(5),
            flag,
        ));
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        // The client preface and an empty SETTINGS frame.
        stream
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .await
            .unwrap();
        let mut header = [0u8; 9];
        stream.read_exact(&mut header).await.unwrap();
        assert_eq!(header[3], 4, "a SETTINGS frame");
        let mut payload =
            vec![0; u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize];
        stream.read_exact(&mut payload).await.unwrap();
        let max_streams = payload
            .chunks(6)
            .find(|s| s[..2] == [0, 3])
            .map(|s| u32::from_be_bytes([s[2], s[3], s[4], s[5]]));
        assert_eq!(max_streams, Some(want), "flag {flag}");
        server.abort();
    }
}
