//! The limits `SecureServingInfo.Serve` puts on the HTTP server
//! (secure_serving.go:165-205), over real connections: the 32s
//! `ReadHeaderTimeout` and the 90s `IdleTimeout` (both shortened here) and the
//! `http2.Server` header list size.

use axum::body::Body;
use axum::routing::get;
use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use kubernetes_rs_middleware::secure_serving::serve::{
    accept_loop, configure_http_server, PeerCertAcceptor, ServeHandle, MAX_HEADER_BYTES,
};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const IDLE: Duration = Duration::from_millis(500);
/// Far above [`IDLE`], so that a new connection visibly outlives the idle
/// timeout.
const READ_HEADER: Duration = Duration::from_secs(3);

/// A plain-HTTP server whose `/slow` takes three idle timeouts, both before the
/// response headers and again before the body.
async fn start() -> (ServeHandle, SocketAddr) {
    let app = Router::new().route("/fast", get(|| async { "ok" })).route(
        "/slow",
        get(|| async {
            tokio::time::sleep(IDLE * 3).await;
            Body::from_stream(futures::stream::once(async {
                tokio::time::sleep(IDLE * 3).await;
                Ok::<_, Infallible>("done")
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    configure_http_server(&mut builder, false, 0);
    let handle = ServeHandle::with_timeouts(READ_HEADER, IDLE);
    tokio::spawn(accept_loop(listener, app, None, builder, handle.clone()));
    (handle, addr)
}

/// Everything the server sends until it closes the connection.
async fn read_until_closed(stream: &mut TcpStream) -> Vec<u8> {
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), stream.read_to_end(&mut received))
        .await
        .expect("the server closes the idle connection")
        .unwrap();
    received
}

#[tokio::test]
async fn a_request_in_flight_is_not_idle() {
    let (handle, addr) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    // The whole response, then the idle close of the kept-alive connection.
    let response = String::from_utf8(read_until_closed(&mut stream).await).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("done"), "{response}");
    handle.shutdown();
}

/// A new HTTP/1 connection is not idle: only `ReadHeaderTimeout` closes it,
/// whether it is silent or its request headers never end.
#[tokio::test]
async fn a_new_connection_is_closed_by_the_header_timeout_only() {
    let (handle, addr) = start().await;
    for sent in [&b""[..], b"GET /slow HTTP/1.1\r\nHost: x\r\n"] {
        let connected = tokio::time::Instant::now();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(sent).await.unwrap();
        assert!(read_until_closed(&mut stream).await.is_empty());
        assert!(connected.elapsed() >= READ_HEADER, "{sent:?}");
    }
    handle.shutdown();
}

/// Between requests the idle timeout runs; once the next request has started,
/// its headers have `ReadHeaderTimeout`.
#[tokio::test]
async fn a_further_request_has_the_header_timeout_too() {
    let (handle, addr) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /fast HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    let mut received = Vec::new();
    while !received.ends_with(b"ok") {
        assert_ne!(stream.read_buf(&mut received).await.unwrap(), 0);
    }
    let sent = tokio::time::Instant::now();
    stream
        .write_all(b"GET /fast HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap();
    assert!(read_until_closed(&mut stream).await.is_empty());
    assert!(sent.elapsed() >= READ_HEADER);
    handle.shutdown();
}

/// The next request's first bytes can arrive while the previous one is still
/// being served: `Peek(4)` then succeeds at once, so the header timeout runs
/// from the end of that response.
#[tokio::test]
async fn a_pipelined_partial_request_has_the_header_timeout() {
    let (handle, addr) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let sent = tokio::time::Instant::now();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\nGET /fast HTTP/1.1\r\n")
        .await
        .unwrap();
    let response = String::from_utf8(read_until_closed(&mut stream).await).unwrap();
    assert!(response.contains("done"), "{response}");
    // `/slow` takes six idle timeouts.
    assert!(sent.elapsed() >= IDLE * 6 + READ_HEADER);
    handle.shutdown();
}

/// Request bodies are not mistaken for the next request's headers: the
/// connection idles out.
#[tokio::test]
async fn a_request_body_does_not_start_the_header_timeout() {
    let (handle, addr) = start().await;
    for request in [
        &b"GET /fast HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n0123456789"[..],
        b"GET /fast HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n\
          a\r\n0123456789\r\n0\r\n\r\n",
    ] {
        let sent = tokio::time::Instant::now();
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request).await.unwrap();
        let response = String::from_utf8(read_until_closed(&mut stream).await).unwrap();
        assert!(response.ends_with("ok"), "{response}");
        assert!(sent.elapsed() < READ_HEADER, "{response}");
    }
    handle.shutdown();
}

/// The same on a TLS listener: `tlsHandshakeTimeout` while the handshake is
/// outstanding, then `ReadHeaderTimeout` for the first request.
#[tokio::test]
async fn a_new_tls_connection_is_closed_by_the_header_timeout() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
    .unwrap();
    let acceptor = PeerCertAcceptor::new(RustlsConfig::from_config(Arc::new(config)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    configure_http_server(&mut builder, false, 0);
    let handle = ServeHandle::with_timeouts(READ_HEADER, IDLE);
    tokio::spawn(accept_loop(
        listener,
        Router::new(),
        acceptor,
        builder,
        handle.clone(),
    ));

    // No handshake at all.
    let connected = tokio::time::Instant::now();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    assert!(read_until_closed(&mut stream).await.is_empty());
    assert!(connected.elapsed() >= READ_HEADER);

    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
    for sent in [&b""[..], b"GET /slow HTTP/1.1\r\nHost: x\r\n"] {
        let connected = tokio::time::Instant::now();
        let tcp = TcpStream::connect(addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let mut tls = connector.connect(name, tcp).await.unwrap();
        tls.write_all(sent).await.unwrap();
        tls.flush().await.unwrap();
        // Closed without a `close_notify`, so the read may end in an error.
        let mut received = Vec::new();
        let read = tls.read_to_end(&mut received);
        let _ = tokio::time::timeout(Duration::from_secs(20), read)
            .await
            .expect("the server closes the connection");
        assert!(received.is_empty());
        assert!(connected.elapsed() >= READ_HEADER, "{sent:?}");
    }
    handle.shutdown();
}

/// An idle HTTP/2 connection gets a GOAWAY and is closed even though this
/// client never answers the server's shutdown PING (`goAwayTimeout`).
#[tokio::test]
async fn an_idle_http2_connection_gets_a_goaway() {
    let (handle, addr) = start().await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    // The client preface and an empty SETTINGS frame.
    stream
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
        .await
        .unwrap();
    let received = read_until_closed(&mut stream).await;

    let mut frames = received.as_slice();
    let mut max_header_list_size = None;
    let mut goaway = false;
    while frames.len() >= 9 {
        let len = u32::from_be_bytes([0, frames[0], frames[1], frames[2]]) as usize;
        let (kind, payload) = (frames[3], &frames[9..9 + len]);
        match kind {
            4 => {
                max_header_list_size = max_header_list_size.or(payload
                    .chunks(6)
                    .find(|s| s[..2] == [0, 6])
                    .map(|s| u32::from_be_bytes([s[2], s[3], s[4], s[5]])));
            }
            7 => goaway = true,
            _ => {}
        }
        frames = &frames[9 + len..];
    }
    assert_eq!(max_header_list_size, Some(MAX_HEADER_BYTES + 320));
    assert!(goaway, "a GOAWAY frame");
    handle.shutdown();
}
