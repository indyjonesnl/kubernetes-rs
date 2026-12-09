//! End to end: `UnauthenticatedHTTP2DOSMitigation` over a REAL TLS HTTP/2
//! connection (authentication.go:115-142).
//!
//! Upstream sets a `Connection: close` response header and Go's http2 server
//! turns it into a GOAWAY and tears the connection down
//! (`http2/server.go:2601-2609`). hyper strips that header from HTTP/2
//! responses (`proto/h2/mod.rs` `strip_connection_headers`), so a middleware
//! level assertion that the header exists proves nothing about the
//! connection. These tests drive the actual client connection and observe
//! what the mitigation is for: whether the connection ends after the
//! response, or stays usable.

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::client::conn::http2::SendRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_middleware::secure_serving::authn::{
    AuthRequest, AuthResult, RequestAuthenticator, Response as AuthResponse, ANONYMOUS_USER,
};
use kubernetes_rs_middleware::secure_serving::filters::{
    build_handler_chain, with_goaway_decider, GoawayDecider,
};
use kubernetes_rs_middleware::secure_serving::options::SecureServingOptions;
use kubernetes_rs_middleware::secure_serving::serve::{serve, CloseConnection, ServerHandle};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const GATE: &str = "UnauthenticatedHTTP2DOSMitigation";

/// The serving certificate is self-signed and in memory: accept it.
#[derive(Debug)]
struct AcceptAnyServerCert;

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _m: &[u8],
        _c: &CertificateDer<'_>,
        _d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _m: &[u8],
        _c: &CertificateDer<'_>,
        _d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// An HTTP/2 client connection that records when the connection ends.
struct H2Client {
    sender: SendRequest<Empty<Bytes>>,
    ended: Arc<AtomicBool>,
}

impl H2Client {
    async fn connect(port: u16) -> Self {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
            .with_no_client_auth();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        assert_eq!(
            tls.get_ref().1.alpn_protocol(),
            Some(&b"h2"[..]),
            "the server must negotiate HTTP/2"
        );
        let (sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls))
                .await
                .unwrap();
        let ended = Arc::new(AtomicBool::new(false));
        let flag = ended.clone();
        tokio::spawn(async move {
            // Resolves when the connection is gone: a GOAWAY once its streams
            // finished, or the TCP connection closing.
            let _ = conn.await;
            flag.store(true, Ordering::SeqCst);
        });
        Self { sender, ended }
    }

    /// One GET on this connection: the status and the whole body.
    async fn get(&mut self, port: u16, path: &str, user: Option<&str>) -> (StatusCode, String) {
        get_on(self.sender.clone(), port, path, user).await
    }

    /// A handle for issuing a request from another task on the same connection
    /// (an HTTP/2 stream).
    fn sender(&self) -> SendRequest<Empty<Bytes>> {
        self.sender.clone()
    }

    /// Whether the connection ended within `within`.
    async fn ended_within(&self, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        while tokio::time::Instant::now() < deadline {
            if self.ended.load(Ordering::SeqCst) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.ended.load(Ordering::SeqCst)
    }
}

/// The in-memory self-signed certificate is slow to generate in a debug build
/// (seconds), so it is generated once for this file and read back by every
/// server (`MaybeDefaultWithSelfSignedCerts` reuses `<dir>/<pair>.crt|key`).
fn cert_dir() -> &'static str {
    static DIR: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let mut serving = serving_options(dir.path().to_str().unwrap());
        serving
            .maybe_default_with_self_signed_certs("localhost", &[], &["127.0.0.1".parse().unwrap()])
            .unwrap();
        dir
    })
    .path()
    .to_str()
    .unwrap()
}

fn serving_options(cert_directory: &str) -> SecureServingOptions {
    let mut serving = SecureServingOptions::new();
    serving.bind_address = "127.0.0.1".parse().unwrap();
    serving.bind_port = 0;
    serving.listener = Some(std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    serving.server_cert.cert_directory = cert_directory.to_string();
    serving.server_cert.pair_name = "test".into();
    serving
}

async fn get_on(
    mut sender: SendRequest<Empty<Bytes>>,
    port: u16,
    path: &str,
    user: Option<&str>,
) -> (StatusCode, String) {
    let mut req = Request::builder()
        .method("GET")
        .uri(format!("https://localhost:{port}{path}"));
    if let Some(u) = user {
        req = req.header("x-test-user", u);
    }
    let resp = sender
        .send_request(req.body(Empty::<Bytes>::new()).unwrap())
        .await
        .expect("the request is sent on this connection");
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).to_string())
}

fn start(router: Router) -> (ServerHandle, u16) {
    let mut serving = serving_options(cert_dir());
    serving
        .maybe_default_with_self_signed_certs("localhost", &[], &["127.0.0.1".parse().unwrap()])
        .unwrap();
    let info = serving.apply_to().unwrap().unwrap();
    let port = info.local_addr().unwrap().port();
    (serve(router, info).unwrap(), port)
}

async fn stop(server: ServerHandle) {
    server
        .handle
        .graceful_shutdown(Some(Duration::from_secs(1)));
    let _ = server.task.await;
}

/// Hold the gate lock with the gate at `enabled`; restores the default.
struct GateGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl GateGuard {
    fn new(enabled: bool) -> Self {
        let g = crate::HTTP2_DOS_GATE
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        kubernetes_rs_common::feature_gates::reset_to_defaults();
        if !enabled {
            kubernetes_rs_common::feature_gates::set_from_map(&[(GATE.to_string(), false)])
                .unwrap();
        }
        Self { _lock: g }
    }
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        kubernetes_rs_common::feature_gates::reset_to_defaults();
    }
}

// ---- the transport: a CloseConnection response ends the connection ---------

/// A response body of `chunks` chunks, one every `delay`: still being produced
/// long after the handler returned the response head.
fn slow_body(chunks: usize, delay: Duration) -> Body {
    Body::from_stream(futures::stream::unfold(0usize, move |i| async move {
        if i >= chunks {
            return None;
        }
        tokio::time::sleep(delay).await;
        Some((
            Ok::<_, std::convert::Infallible>(Bytes::from(format!("chunk{i};"))),
            i + 1,
        ))
    }))
}

fn expected_body(chunks: usize) -> String {
    (0..chunks).map(|i| format!("chunk{i};")).collect()
}

fn marker_router() -> Router {
    Router::new()
        .route("/keep", get(|| async { "kept" }))
        .route(
            "/slow",
            get(|| async { slow_body(8, Duration::from_millis(150)).into_response() }),
        )
        .route(
            "/stream-close",
            get(|| async {
                let mut resp: Response = slow_body(5, Duration::from_millis(100)).into_response();
                resp.extensions_mut().insert(CloseConnection);
                resp
            }),
        )
        .route(
            "/close",
            get(|| async {
                let mut resp: Response = "closing".into_response();
                resp.extensions_mut().insert(CloseConnection);
                resp
            }),
        )
}

/// The response is delivered in full, then the server sends a GOAWAY and the
/// connection ends (`startGracefulShutdown`).
#[tokio::test(flavor = "multi_thread")]
async fn close_marker_sends_goaway_after_the_response() {
    let (server, port) = start(marker_router());
    let mut client = H2Client::connect(port).await;
    let (status, body) = client.get(port, "/close", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "closing", "the closing response itself is delivered");
    assert!(
        client.ended_within(Duration::from_secs(3)).await,
        "the connection must end after a response carrying CloseConnection"
    );
    stop(server).await;
}

/// Without the marker the connection is reused for further requests.
#[tokio::test(flavor = "multi_thread")]
async fn connection_without_marker_is_reused() {
    let (server, port) = start(marker_router());
    let mut client = H2Client::connect(port).await;
    for _ in 0..3 {
        let (status, body) = client.get(port, "/keep", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "kept");
    }
    assert!(
        !client.ended_within(Duration::from_millis(500)).await,
        "a plain response must not end the connection"
    );
    stop(server).await;
}

/// Only the connection that got the marker ends: another one is unaffected.
#[tokio::test(flavor = "multi_thread")]
async fn close_marker_ends_only_its_own_connection() {
    let (server, port) = start(marker_router());
    let mut closing = H2Client::connect(port).await;
    let mut other = H2Client::connect(port).await;
    assert_eq!(closing.get(port, "/close", None).await.0, StatusCode::OK);
    assert!(closing.ended_within(Duration::from_secs(3)).await);
    assert_eq!(other.get(port, "/keep", None).await.0, StatusCode::OK);
    assert!(!other.ended_within(Duration::from_millis(300)).await);
    stop(server).await;
}

/// The close signal fires when the response HEAD is returned, while the body is
/// still being produced: GOAWAY must not cut the body short.
#[tokio::test(flavor = "multi_thread")]
async fn close_marker_does_not_truncate_a_streaming_body() {
    let (server, port) = start(marker_router());
    let mut client = H2Client::connect(port).await;
    let (status, body) = client.get(port, "/stream-close", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        expected_body(5),
        "every chunk arrives after the signal"
    );
    assert!(client.ended_within(Duration::from_secs(3)).await);
    stop(server).await;
}

/// Two streams on one connection: one response asks for the close while the
/// other is still producing its body. GOAWAY leaves the in-flight stream alone;
/// the connection ends once it is done.
#[tokio::test(flavor = "multi_thread")]
async fn close_marker_lets_a_concurrent_stream_finish() {
    let (server, port) = start(marker_router());
    let client = H2Client::connect(port).await;
    let slow_sender = client.sender();
    let slow = tokio::spawn(async move { get_on(slow_sender, port, "/slow", None).await });
    // Let the slow stream start before the closing request.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, body) = get_on(client.sender(), port, "/stream-close", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected_body(5));
    let (status, body) = slow.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected_body(8), "the in-flight stream completes");
    assert!(client.ended_within(Duration::from_secs(3)).await);
    stop(server).await;
}

// ---- the server lifecycle ---------------------------------------------------

/// `http.Server.Close`: a hard shutdown stops accepting, ends the open
/// connections, and only then does the server task finish.
#[tokio::test(flavor = "multi_thread")]
async fn hard_shutdown_ends_open_connections_and_the_task() {
    let (server, port) = start(marker_router());
    let client = H2Client::connect(port).await;
    // Registered when accepted, not when the connection task first runs.
    assert_eq!(server.handle.connection_count(), 1);
    server.handle.shutdown();
    let finished = tokio::time::timeout(Duration::from_secs(5), server.task).await;
    assert!(
        finished.is_ok(),
        "the server task finishes after shutdown()"
    );
    assert!(client.ended_within(Duration::from_secs(3)).await);
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err(),
        "the listener is gone"
    );
}

/// `http.Server.Shutdown`: a graceful shutdown stops accepting and drains; an
/// idle HTTP/2 connection gets a GOAWAY and ends, so the task finishes without
/// a deadline.
#[tokio::test(flavor = "multi_thread")]
async fn graceful_shutdown_drains_an_idle_connection() {
    let (server, port) = start(marker_router());
    let mut client = H2Client::connect(port).await;
    assert_eq!(client.get(port, "/keep", None).await.0, StatusCode::OK);
    server.handle.graceful_shutdown(None);
    let finished = tokio::time::timeout(Duration::from_secs(5), server.task).await;
    assert!(
        finished.is_ok(),
        "the task finishes once the connection drained"
    );
    assert!(client.ended_within(Duration::from_secs(3)).await);
    assert_eq!(server.handle.connection_count(), 0);
}

// ---- the filter chain: who gets their connection ended ---------------------

/// `x-test-user` picks the identity: none -> `system:anonymous`, `bad` ->
/// authentication failure, anything else an authenticated user.
struct HeaderAuthn;

#[async_trait]
impl RequestAuthenticator for HeaderAuthn {
    async fn authenticate_request(&self, req: &mut AuthRequest<'_>) -> AuthResult {
        let name = req
            .headers
            .get("x-test-user")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        Ok(match name.as_deref() {
            None => Some(AuthResponse {
                user: user(ANONYMOUS_USER),
                audiences: Vec::new(),
            }),
            Some("bad") => None,
            Some(n) => Some(AuthResponse {
                user: user(n),
                audiences: Vec::new(),
            }),
        })
    }
}

fn user(name: &str) -> UserInfo {
    UserInfo {
        username: name.to_string(),
        uid: String::new(),
        groups: vec![],
        extra: HashMap::new(),
    }
}

fn chain() -> Router {
    build_handler_chain(
        Router::new().route("/data", get(|| async { "data" })),
        None,
        Some(Arc::new(HeaderAuthn)),
    )
}

/// authentication.go:115-122: an anonymous HTTP/2 client is limited to the one
/// request.
#[tokio::test(flavor = "multi_thread")]
async fn anonymous_http2_connection_ends_after_the_response() {
    let _gate = GateGuard::new(true);
    let (server, port) = start(chain());
    let mut client = H2Client::connect(port).await;
    let (status, body) = client.get(port, "/data", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "data");
    assert!(client.ended_within(Duration::from_secs(3)).await);
    stop(server).await;
}

/// authentication.go:133-142: a failed authentication ends the connection.
#[tokio::test(flavor = "multi_thread")]
async fn failed_authentication_http2_connection_ends() {
    let _gate = GateGuard::new(true);
    let (server, port) = start(chain());
    let mut client = H2Client::connect(port).await;
    let (status, _body) = client.get(port, "/data", Some("bad")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(client.ended_within(Duration::from_secs(3)).await);
    stop(server).await;
}

/// An authenticated HTTP/2 client keeps its connection.
#[tokio::test(flavor = "multi_thread")]
async fn authenticated_http2_connection_is_reused() {
    let _gate = GateGuard::new(true);
    let (server, port) = start(chain());
    let mut client = H2Client::connect(port).await;
    for _ in 0..3 {
        let (status, body) = client.get(port, "/data", Some("alice")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, "data");
    }
    assert!(!client.ended_within(Duration::from_millis(500)).await);
    stop(server).await;
}

/// `DefaultFeatureGate.Enabled(UnauthenticatedHTTP2DOSMitigation)`: with the
/// gate off, neither an anonymous nor a failed request ends the connection.
#[tokio::test(flavor = "multi_thread")]
async fn gate_off_keeps_the_http2_connection_open() {
    let _gate = GateGuard::new(false);
    let (server, port) = start(chain());
    let mut anonymous = H2Client::connect(port).await;
    assert_eq!(anonymous.get(port, "/data", None).await.0, StatusCode::OK);
    assert!(!anonymous.ended_within(Duration::from_millis(500)).await);
    let mut failing = H2Client::connect(port).await;
    assert_eq!(
        failing.get(port, "/data", Some("bad")).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert!(!failing.ended_within(Duration::from_millis(500)).await);
    stop(server).await;
}

// ---- WithProbabilisticGoaway (goaway.go) over a real HTTP/2 connection ------

/// Approves a GOAWAY for `/goaway` only.
struct PathDecider;

impl GoawayDecider for PathDecider {
    fn goaway(&self, req: &Request<Body>) -> bool {
        req.uri().path() == "/goaway"
    }
}

fn goaway_router() -> Router {
    with_goaway_decider(
        marker_router().route("/goaway", get(|| async { "bye" })),
        Arc::new(PathDecider),
    )
}

/// An approved request is answered, the in-flight stream on the same connection
/// completes, the connection then ends with a GOAWAY, and the next request
/// uses a new connection.
#[tokio::test(flavor = "multi_thread")]
async fn goaway_decider_ends_the_connection_after_in_flight_streams() {
    let (server, port) = start(goaway_router());
    let client = H2Client::connect(port).await;
    let slow_sender = client.sender();
    let slow = tokio::spawn(async move { get_on(slow_sender, port, "/slow", None).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, body) = get_on(client.sender(), port, "/goaway", None).await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "bye"));
    let (status, body) = slow.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, expected_body(8), "the in-flight stream completes");
    assert!(
        client.ended_within(Duration::from_secs(3)).await,
        "the connection ends after the GOAWAY"
    );
    // A declined request keeps its connection; the next one after a GOAWAY
    // needs a fresh connection.
    let mut next = H2Client::connect(port).await;
    assert_eq!(next.get(port, "/keep", None).await.0, StatusCode::OK);
    assert!(!next.ended_within(Duration::from_millis(300)).await);
    stop(server).await;
}
