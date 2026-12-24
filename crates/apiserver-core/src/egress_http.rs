//! An HTTP client whose connections are dialed through an egress selector
//! `Dialer` (#3466, split from #3416).
//!
//! Upstream sets the selected `utilnet.DialFunc` as the `DialContext` of the
//! client's `http.Transport` (`rest.Config.Dial` ->
//! `staging/src/k8s.io/client-go/rest/transport.go` `TransportConfig.DialHolder`
//! -> `transport/cache.go` `tlsCache.get`: `dial = config.DialHolder.Dial`, then
//! `utilnet.SetTransportDefaults` / `http.Transport{DialContext: dial,
//! TLSClientConfig: ...}`). reqwest 0.12 has no connector hook, so the same
//! shape is a hyper-util client over a connector that dials `host:port` with
//! `Dialer::dial("tcp", addr)` and layers TLS on top for `https` (the
//! transport does the TLS handshake over whatever `DialContext` returned).

use crate::egress_selector::{Conn, Dialer};
use crate::x509_metrics::{DeprecatedCertificates, DeprecationChecker, Deprecations};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Uri;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

/// The error of one request, carrying what the caller's retry/metrics logic
/// switches on (`utilnet.IsConnectionReset`, a timeout).
#[derive(Debug)]
pub struct EgressHttpError {
    pub message: String,
    pub timeout: bool,
    pub connection_reset: bool,
    /// What a failed TLS handshake showed of the serving certificate.
    pub deprecations: Deprecations,
}

impl std::fmt::Display for EgressHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// A fully read response.
#[derive(Debug)]
pub struct EgressHttpResponse {
    pub status: u16,
    pub headers: hyper::HeaderMap,
    pub body: Bytes,
    /// The leaf of `resp.TLS.PeerCertificates`, for `https`.
    pub peer_certificate: Option<Vec<u8>>,
}

/// The leaf certificate of the TLS connection a response came over
/// (`resp.TLS.PeerCertificates[0]`), in the response extensions.
#[derive(Debug, Clone)]
pub struct PeerCertificate(pub Vec<u8>);

/// The connection handed to hyper: the dialed `Conn`, TLS-wrapped for `https`.
pub struct EgressIo(TokioIo<Conn>, Option<PeerCertificate>);

impl hyper::rt::Read for EgressIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for EgressIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl Connection for EgressIo {
    fn connected(&self) -> Connected {
        match &self.1 {
            Some(peer) => Connected::new().extra(peer.clone()),
            None => Connected::new(),
        }
    }
}

/// The `DialContext` of the transport: dial through the egress `Dialer`, then
/// TLS for `https`.
#[derive(Clone)]
pub struct EgressConnector {
    dialer: Dialer,
    tls: Arc<rustls::ClientConfig>,
    /// `tls.Config.ServerName`: the name the certificate is verified against
    /// when it is not the URL host (the aggregator dials the endpoint IP but
    /// verifies `<service>.<namespace>.svc`, handler_proxy.go:221).
    server_name: Option<String>,
    /// `(from, to)`: a dial of `from` goes to `to` instead, as a
    /// `rest.Config.Dial` that swaps the service address for the one
    /// `ServiceResolver.ResolveEndpoint` returns (util/webhook/client.go:203-212).
    dial_override: Option<(String, String)>,
}

impl EgressConnector {
    /// The `DialContext` + TLS config of one transport, usable standalone by
    /// callers that drive their own hyper client (streaming and upgraded
    /// connections); `server_name` as in [`EgressHttpClient::with_server_name`].
    pub fn new(dialer: Dialer, tls: rustls::ClientConfig, server_name: Option<String>) -> Self {
        Self {
            dialer,
            tls: Arc::new(tls),
            server_name,
            dial_override: None,
        }
    }

    /// Makes a dial of `from` (`host:port`) go to `to`.
    pub fn with_dial_override(mut self, dial_override: Option<(String, String)>) -> Self {
        self.dial_override = dial_override;
        self
    }
}

impl tower::Service<Uri> for EgressConnector {
    type Response = EgressIo;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<EgressIo>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let io_err = |m: String| std::io::Error::other(m);
            let https = uri.scheme_str() == Some("https");
            let host = uri
                .host()
                .ok_or_else(|| io_err(format!("no host in url {uri}")))?
                .to_string();
            let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
            // `host` keeps the brackets of an IPv6 literal, as `host:port`
            // needs them.
            let mut addr = format!("{host}:{port}");
            if let Some((from, to)) = &this.dial_override {
                if *from == addr {
                    addr = to.clone();
                }
            }
            let conn = this
                .dialer
                .dial("tcp", &addr)
                .await
                .map_err(|e| io_err(format!("dial tcp {addr}: {e}")))?;
            let mut peer = None;
            let conn: Conn = if https {
                let bare = this
                    .server_name
                    .as_deref()
                    .unwrap_or_else(|| host.trim_start_matches('[').trim_end_matches(']'));
                let name = rustls::pki_types::ServerName::try_from(bare.to_string())
                    .map_err(|e| io_err(format!("invalid server name {bare:?}: {e}")))?;
                let tls = tokio_rustls::TlsConnector::from(this.tls.clone())
                    .connect(name, conn)
                    .await?;
                peer = tls
                    .get_ref()
                    .1
                    .peer_certificates()
                    .and_then(|certs| certs.first())
                    .map(|leaf| PeerCertificate(leaf.to_vec()));
                Box::new(tls)
            } else {
                conn
            };
            Ok(EgressIo(TokioIo::new(conn), peer))
        })
    }
}

type HyperClient = hyper_util::client::legacy::Client<EgressConnector, Full<Bytes>>;

/// Go's `url.Error` operation name for a method (`Post`, `Get`, ...).
fn go_method_label(m: &hyper::Method) -> String {
    let s = m.as_str().to_ascii_lowercase();
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_ascii_uppercase().to_string() + c.as_str())
        .unwrap_or_default()
}

/// An HTTP/1.1 client dialing through an egress `Dialer`.
#[derive(Clone)]
pub struct EgressHttpClient {
    client: HyperClient,
    timeout: Duration,
}

#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &[rustls::pki_types::CertificateDer<'_>],
        _: &rustls::pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &rustls::pki_types::CertificateDer<'_>,
        d: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &rustls::pki_types::CertificateDer<'_>,
        d: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The `rest.Config` TLS fields (`CAData`, `Insecure`, `CertData`+`KeyData`)
/// as a rustls client config. With a CA the pool is that CA alone (Go's
/// `rootCertPool(caData)`); without one, the host's roots.
pub fn tls_client_config(
    ca_pem: Option<&[u8]>,
    insecure: bool,
    identity_pem: Option<&[u8]>,
) -> anyhow::Result<rustls::ClientConfig> {
    client_config(ca_pem, insecure, identity_pem, None)
}

/// [`tls_client_config`] for a transport upstream wraps with
/// `x509metrics.NewDeprecatedCertificateRoundTripperWrapperConstructor`
/// (`util/webhook/client.go:160-166`, `util/webhook/webhook.go:89-92`,
/// `kube-aggregator/pkg/apiserver/handler_proxy.go:232`): verification is the
/// same, and the deprecated characteristics of the serving certificates are
/// recorded. The caller reports them after each round trip.
pub fn webhook_tls_client_config(
    ca_pem: Option<&[u8]>,
    insecure: bool,
    identity_pem: Option<&[u8]>,
) -> anyhow::Result<(rustls::ClientConfig, Arc<DeprecatedCertificates>)> {
    let found = Arc::new(DeprecatedCertificates::default());
    let config = client_config(ca_pem, insecure, identity_pem, Some(found.clone()))?;
    Ok((config, found))
}

fn client_config(
    ca_pem: Option<&[u8]>,
    insecure: bool,
    identity_pem: Option<&[u8]>,
    found: Option<Arc<DeprecatedCertificates>>,
) -> anyhow::Result<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    type Verifier = Arc<dyn rustls::client::danger::ServerCertVerifier>;
    let recording = |inner: Verifier| -> Verifier {
        match &found {
            Some(found) => Arc::new(DeprecationChecker {
                inner,
                found: found.clone(),
            }),
            None => inner,
        }
    };
    let builder = if insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(recording(Arc::new(NoVerify(provider.clone()))))
    } else {
        let mut roots = rustls::RootCertStore::empty();
        match ca_pem {
            Some(ca) => {
                let certs = rustls_pemfile::certs(&mut &*ca).collect::<Result<Vec<_>, _>>()?;
                let (added, _) = roots.add_parsable_certificates(certs);
                if added == 0 {
                    anyhow::bail!("unable to load root certificates: no valid certificates found");
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            }
        }
        match &found {
            Some(_) => {
                let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()?;
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(recording(inner))
            }
            None => builder.with_root_certificates(roots),
        }
    };
    Ok(match identity_pem {
        Some(id) => {
            let certs = rustls_pemfile::certs(&mut &*id).collect::<Result<Vec<_>, _>>()?;
            let key = rustls_pemfile::private_key(&mut &*id)?
                .ok_or_else(|| anyhow::anyhow!("tls: failed to find any PEM data in key input"))?;
            builder.with_client_auth_cert(certs, key)?
        }
        None => builder.with_no_client_auth(),
    })
}

/// `maxBodySlurpSize` of `readAndCloseResponseBody` (rest/with_retry.go).
pub(crate) const MAX_BODY_SLURP: u64 = 2 << 10;

/// Read what `readAndCloseResponseBody` reads of a response about to be
/// repeated: up to the limit, and nothing of one declared longer.
async fn drain(mut body: hyper::body::Incoming) {
    use hyper::body::Body;
    if body.size_hint().exact().is_some_and(|l| l > MAX_BODY_SLURP) {
        return;
    }
    let mut read = 0;
    while read < MAX_BODY_SLURP {
        let Some(Ok(frame)) = body.frame().await else {
            break;
        };
        read += frame.data_ref().map_or(0, |d| d.len() as u64);
    }
}

impl EgressHttpClient {
    pub fn new(dialer: Dialer, tls: rustls::ClientConfig, timeout: Duration) -> Self {
        Self::with_server_name(dialer, tls, timeout, None)
    }

    /// As [`Self::new`], verifying the server certificate against
    /// `server_name` instead of the URL host (`transport.TLSConfig.ServerName`).
    pub fn with_server_name(
        dialer: Dialer,
        tls: rustls::ClientConfig,
        timeout: Duration,
        server_name: Option<String>,
    ) -> Self {
        let connector = EgressConnector::new(dialer, tls, server_name);
        Self::from_connector(connector, timeout)
    }

    /// [`Self::new`] where a dial of `from` is made to `to` (see
    /// [`EgressConnector::with_dial_override`]); the TLS server name stays the
    /// URL's host.
    pub fn with_dial_override(
        dialer: Dialer,
        tls: rustls::ClientConfig,
        timeout: Duration,
        dial_override: Option<(String, String)>,
    ) -> Self {
        let connector = EgressConnector::new(dialer, tls, None).with_dial_override(dial_override);
        Self::from_connector(connector, timeout)
    }

    /// [`Self::with_dial_override`] verifying (and sending SNI for)
    /// `server_name` instead of the URL host.
    pub fn with_dial_override_and_server_name(
        dialer: Dialer,
        tls: rustls::ClientConfig,
        timeout: Duration,
        dial_override: Option<(String, String)>,
        server_name: Option<String>,
    ) -> Self {
        let connector =
            EgressConnector::new(dialer, tls, server_name).with_dial_override(dial_override);
        Self::from_connector(connector, timeout)
    }

    fn from_connector(connector: EgressConnector, timeout: Duration) -> Self {
        Self {
            client: hyper_util::client::legacy::Client::builder(TokioExecutor::new())
                .build(connector),
            timeout,
        }
    }

    /// POST `body` (JSON) to `url`; `headers` are added as given. The whole
    /// exchange is bounded by the client timeout (`rest.Config.Timeout`).
    pub async fn post_json(
        &self,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<EgressHttpResponse, EgressHttpError> {
        self.post_json_discarding(url, headers, body, &|_, _| false)
            .await
    }

    /// [`Self::post_json`] with the `discard` of [`Self::send_discarding`].
    pub async fn post_json_discarding(
        &self,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
        discard: &(dyn Fn(u16, &hyper::HeaderMap) -> bool + Send + Sync),
    ) -> Result<EgressHttpResponse, EgressHttpError> {
        let mut headers = headers.to_vec();
        headers.push(("content-type", "application/json".to_string()));
        headers.push(("accept", "application/json".to_string()));
        self.send_discarding(hyper::Method::POST, url, &headers, body, discard)
            .await
    }

    /// One request with any method; `headers` are added as given. Redirects
    /// are not followed (hyper-util's legacy client never does).
    pub async fn send(
        &self,
        method: hyper::Method,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<EgressHttpResponse, EgressHttpError> {
        self.send_discarding(method, url, headers, body, &|_, _| false)
            .await
    }

    /// [`Self::send`], but the body of a response `discard` picks is only
    /// drained (see [`MAX_BODY_SLURP`]) and returned empty.
    pub async fn send_discarding(
        &self,
        method: hyper::Method,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
        discard: &(dyn Fn(u16, &hyper::HeaderMap) -> bool + Send + Sync),
    ) -> Result<EgressHttpResponse, EgressHttpError> {
        let label = go_method_label(&method);
        let err = |message: String| EgressHttpError {
            message,
            timeout: false,
            connection_reset: false,
            deprecations: Deprecations::default(),
        };
        let mut req = hyper::Request::builder().method(method).uri(url);
        for (k, v) in headers {
            req = req.header(*k, v);
        }
        let req = req
            .body(Full::new(Bytes::from(body)))
            .map_err(|e| err(format!("building request: {e}")))?;
        let exchange = async {
            let resp = self.client.request(req).await.map_err(|e| {
                // Go's `url.Error` message carries the wrapped dial error.
                let mut reset = false;
                let mut message = format!("{label} \"{url}\": {e}");
                let mut src = std::error::Error::source(&e);
                while let Some(s) = src {
                    message.push_str(&format!(": {s}"));
                    if let Some(io) = s.downcast_ref::<std::io::Error>() {
                        reset |= io.kind() == std::io::ErrorKind::ConnectionReset;
                    }
                    src = s.source();
                }
                EgressHttpError {
                    message,
                    timeout: false,
                    connection_reset: reset,
                    deprecations: Deprecations::of_error(&e),
                }
            })?;
            let (parts, body) = resp.into_parts();
            let body = if discard(parts.status.as_u16(), &parts.headers) {
                drain(body).await;
                Bytes::new()
            } else {
                body.collect()
                    .await
                    .map_err(|e| err(format!("reading response body: {e}")))?
                    .to_bytes()
            };
            Ok(EgressHttpResponse {
                status: parts.status.as_u16(),
                headers: parts.headers,
                body,
                peer_certificate: parts
                    .extensions
                    .get::<PeerCertificate>()
                    .map(|p| p.0.clone()),
            })
        };
        match tokio::time::timeout(self.timeout, exchange).await {
            Ok(r) => r,
            Err(_) => Err(EgressHttpError {
                message: format!("{label} \"{url}\": context deadline exceeded"),
                timeout: true,
                connection_reset: false,
                deprecations: Deprecations::default(),
            }),
        }
    }
}
