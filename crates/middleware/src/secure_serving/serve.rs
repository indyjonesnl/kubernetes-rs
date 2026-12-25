//! TLS serving of the secure port: `SecureServingInfo.Serve`.
//!
//! Upstream sources (release-1.35):
//! * `staging/src/k8s.io/apiserver/pkg/server/secure_serving.go:44-160`
//!   (`tlsConfig`, `SecureServingInfo.Serve`)
//! * `staging/src/k8s.io/apiserver/pkg/server/options/serving.go:268-338`
//!   (`ApplyTo`: cert/key files, cipher suites, min TLS version)
//! * `staging/src/k8s.io/component-base/cli/flag/ciphersuites_flag.go:30-147`
//!   (`TLSCipherSuites`, `TLSVersion`, `DefaultTLSVersion`)
//! * `staging/src/k8s.io/apiserver/pkg/server/dynamiccertificates/tlsconfig.go`
//!   (`DynamicServingCertificateController`: the serving certificate and the
//!   client CA hints are reloaded while the server runs)
//!
//! Like upstream (`tls.RequestClientCert`), the TLS layer asks for a client
//! certificate but does NOT verify the chain: "Populate PeerCertificates in
//! requests, but don't reject connections without certificates. This allows
//! certificates to be validated by authenticators, while still allowing other
//! auth types" (secure_serving.go:78-82). The x509 authenticators in
//! [`super::authn`] do the verification. The handshake itself still proves
//! possession of the private key (CertificateVerify signatures are checked).
//!
//! Deliberate reductions, each tracked in the issue: Go cipher suites that
//! rustls does not implement (CBC, RC4, 3DES, RSA key exchange) and
//! `VersionTLS10`/`VersionTLS11` are rejected with an error.
//! SNI certificates are offered: the names map from
//! [`super::sni`] is resolved per connection.
//! `--permit-port-sharing` / `--permit-address-sharing` are offered
//! (see [`super::options`]).

use super::authn::CaContent;
use super::sni::{NamedCertKey, NamedCertResolver};
use crate::request_header::{FrontProxyConnection, RequestHeaderConfig};
use axum::Extension;
use axum::Router;
use axum_server::accept::Accept;
use axum_server::tls_rustls::RustlsAcceptor;
pub use axum_server::tls_rustls::RustlsConfig;
use rustls::crypto::aws_lc_rs::cipher_suite as cs;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme, SupportedCipherSuite};
use std::collections::BTreeSet;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{watch, Notify};
use tower::Layer;

/// How often the serving certificate and the client CA hints are re-read.
const RELOAD_INTERVAL: Duration = Duration::from_secs(1);

/// `tls.VersionTLS12` / `tls.VersionTLS13` (the versions rustls implements).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVersion {
    Tls12,
    Tls13,
}

const VERSION_NAMES: [&str; 4] = [
    "VersionTLS10",
    "VersionTLS11",
    "VersionTLS12",
    "VersionTLS13",
];

/// `cliflag.TLSVersion` (ciphersuites_flag.go:131-139): empty means
/// [`TlsVersion::Tls12`] (`DefaultTLSVersion`).
pub fn tls_version(name: &str) -> Result<TlsVersion, String> {
    match name {
        "" | "VersionTLS12" => Ok(TlsVersion::Tls12),
        "VersionTLS13" => Ok(TlsVersion::Tls13),
        "VersionTLS10" | "VersionTLS11" => Err(format!(
            "tls version {name:?} is not supported by this TLS implementation"
        )),
        _ => Err(format!("unknown tls version {name:?}")),
    }
}

/// `cliflag.TLSPossibleVersions` (ciphersuites_flag.go:121-128).
pub fn tls_possible_versions() -> Vec<String> {
    VERSION_NAMES.iter().map(|s| s.to_string()).collect()
}

/// `tls.CipherSuites()` (the secure list) plus the two legacy ChaCha20 names
/// (`ciphers[...]` in ciphersuites_flag.go:34-37), with the rustls suite when
/// there is one.
fn preferred_ciphers() -> Vec<(&'static str, Option<SupportedCipherSuite>)> {
    vec![
        ("TLS_RSA_WITH_AES_128_CBC_SHA", None),
        ("TLS_RSA_WITH_AES_256_CBC_SHA", None),
        ("TLS_RSA_WITH_AES_128_GCM_SHA256", None),
        ("TLS_RSA_WITH_AES_256_GCM_SHA384", None),
        ("TLS_AES_128_GCM_SHA256", Some(cs::TLS13_AES_128_GCM_SHA256)),
        ("TLS_AES_256_GCM_SHA384", Some(cs::TLS13_AES_256_GCM_SHA384)),
        (
            "TLS_CHACHA20_POLY1305_SHA256",
            Some(cs::TLS13_CHACHA20_POLY1305_SHA256),
        ),
        ("TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA", None),
        ("TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA", None),
        ("TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA", None),
        ("TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA", None),
        (
            "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
            Some(cs::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256),
        ),
        (
            "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
            Some(cs::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384),
        ),
        (
            "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
            Some(cs::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256),
        ),
        (
            "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
            Some(cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384),
        ),
        (
            "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
            Some(cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256),
        ),
        (
            "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
            Some(cs::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256),
        ),
        // legacy names kept for backward compatibility
        (
            "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305",
            Some(cs::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256),
        ),
        (
            "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305",
            Some(cs::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256),
        ),
    ]
}

/// `tls.InsecureCipherSuites()`: none of them is implemented by rustls.
const INSECURE_CIPHERS: [&str; 8] = [
    "TLS_RSA_WITH_RC4_128_SHA",
    "TLS_RSA_WITH_3DES_EDE_CBC_SHA",
    "TLS_RSA_WITH_AES_128_CBC_SHA256",
    "TLS_ECDHE_ECDSA_WITH_RC4_128_SHA",
    "TLS_ECDHE_RSA_WITH_RC4_128_SHA",
    "TLS_ECDHE_RSA_WITH_3DES_EDE_CBC_SHA",
    "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256",
];

/// `cliflag.TLSCipherSuites` (ciphersuites_flag.go:98-112): the rustls suites for
/// the Go cipher names.
pub fn tls_cipher_suites(names: &[String]) -> Result<Vec<SupportedCipherSuite>, String> {
    let preferred = preferred_ciphers();
    let mut out = vec![];
    for name in names {
        if let Some((_, suite)) = preferred.iter().find(|(n, _)| n == name) {
            match suite {
                Some(s) => out.push(*s),
                None => {
                    return Err(format!(
                        "Cipher suite {name} is not supported by this TLS implementation"
                    ))
                }
            }
        } else if INSECURE_CIPHERS.contains(&name.as_str()) {
            return Err(format!(
                "Cipher suite {name} is not supported by this TLS implementation"
            ));
        } else {
            return Err(format!(
                "Cipher suite {name} not supported or doesn't exist"
            ));
        }
    }
    Ok(out)
}

/// `cliflag.PreferredTLSCipherNames` + `InsecureTLSCipherNames`, the lists the
/// `--tls-cipher-suites` help prints.
pub fn tls_cipher_names() -> (Vec<String>, Vec<String>) {
    let preferred: BTreeSet<String> = preferred_ciphers()
        .iter()
        .map(|(n, _)| n.to_string())
        .collect();
    let insecure: BTreeSet<String> = INSECURE_CIPHERS.iter().map(|s| s.to_string()).collect();
    (
        preferred.into_iter().collect(),
        insecure.into_iter().collect(),
    )
}

/// Where the serving certificate comes from (`c.Cert`): files that are
/// re-read when they change (`NewDynamicServingContentFromFiles`), or a fixed
/// in-memory pair (`NewStaticCertKeyContent`).
#[derive(Clone)]
pub enum ServingCert {
    Files { cert_file: String, key_file: String },
    Static { cert_pem: Vec<u8>, key_pem: Vec<u8> },
}

impl ServingCert {
    /// The certificate chain and private key currently on offer.
    pub(crate) fn load(
        &self,
    ) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), String> {
        let (cert_pem, key_pem) = match self {
            ServingCert::Files {
                cert_file,
                key_file,
            } => (
                std::fs::read(cert_file).map_err(|e| format!("open {cert_file}: {e}"))?,
                std::fs::read(key_file).map_err(|e| format!("open {key_file}: {e}"))?,
            ),
            ServingCert::Static {
                cert_pem, key_pem, ..
            } => (cert_pem.clone(), key_pem.clone()),
        };
        let certs = rustls_pemfile::certs(&mut &cert_pem[..])
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("unable to parse the serving certificate: {e}"))?;
        if certs.is_empty() {
            return Err("the serving certificate holds no certificate".to_string());
        }
        let key = rustls_pemfile::private_key(&mut &key_pem[..])
            .map_err(|e| format!("unable to parse the serving key: {e}"))?
            .ok_or_else(|| "the serving key holds no private key".to_string())?;
        Ok((certs, key))
    }

    fn fingerprint(&self, h: &mut impl Hasher) {
        match self {
            ServingCert::Files {
                cert_file,
                key_file,
            } => {
                std::fs::read(cert_file).ok().hash(h);
                std::fs::read(key_file).ok().hash(h);
            }
            ServingCert::Static { .. } => {}
        }
    }
}

/// `server.SecureServingInfo`.
pub struct SecureServingInfo {
    pub listener: std::net::TcpListener,
    pub cert: Option<ServingCert>,
    pub cipher_suites: Vec<SupportedCipherSuite>,
    pub min_tls_version: TlsVersion,
    pub disable_http2: bool,
    /// `HTTP2MaxStreamsPerConnection`; 0 = [`DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS`].
    pub http2_max_streams_per_connection: i32,
    /// The union of every client CA (`ClientCA`): the TLS layer requests a
    /// client certificate and lists these as acceptable CAs.
    pub client_cas: Vec<Arc<CaContent>>,
    /// SNI certificates (`SNICertKeys`): the serving path serves these per
    /// client name. Empty means the SNI machinery is off and the serving
    /// certificate is the only certificate.
    pub sni_cert_keys: Vec<NamedCertKey>,
}

impl SecureServingInfo {
    /// The address the listener is bound to.
    pub fn local_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        self.listener.local_addr()
    }

    /// `ApplyClientCert` (config.go): add a client CA to the union.
    pub fn apply_client_cert(&mut self, ca: Arc<CaContent>) {
        self.client_cas.push(ca);
    }

    fn fingerprint(&self) -> u64 {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        if let Some(c) = &self.cert {
            c.fingerprint(&mut h);
        }
        for nck in &self.sni_cert_keys {
            std::fs::read(&nck.cert_file).ok().hash(&mut h);
            std::fs::read(&nck.key_file).ok().hash(&mut h);
        }
        for ca in &self.client_cas {
            ca.current_pem().hash(&mut h);
        }
        h.finish()
    }
}

/// `tls.RequestClientCert` as a rustls verifier: offer client auth, never
/// require it, never verify the chain (see the module docs), and hint the
/// union of the client CAs' subjects.
#[derive(Debug)]
struct RequestClientCertVerifier {
    hints: Vec<DistinguishedName>,
    algorithms: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl ClientCertVerifier for RequestClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        false
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &self.hints
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// `tlsConfig` (secure_serving.go:44-100): the rustls server config.
pub fn build_server_config(info: &SecureServingInfo) -> Result<Arc<rustls::ServerConfig>, String> {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    // `tlsConfig.CipherSuites` only constrains TLS 1.2 in Go; the TLS 1.3
    // suites are not configurable.
    if !info.cipher_suites.is_empty() {
        let mut suites: Vec<SupportedCipherSuite> = provider
            .cipher_suites
            .iter()
            .copied()
            .filter(|s| matches!(s, SupportedCipherSuite::Tls13(_)))
            .collect();
        for s in &info.cipher_suites {
            if matches!(s, SupportedCipherSuite::Tls12(_)) && !suites.contains(s) {
                suites.push(*s);
            }
        }
        provider.cipher_suites = suites;
    }
    let algorithms = provider.signature_verification_algorithms;
    let provider_for_certs = provider.clone();
    let versions: &[&'static rustls::SupportedProtocolVersion] = match info.min_tls_version {
        TlsVersion::Tls12 => &[&rustls::version::TLS12, &rustls::version::TLS13],
        TlsVersion::Tls13 => &[&rustls::version::TLS13],
    };
    let builder = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .map_err(|e| format!("unable to build the TLS configuration: {e}"))?;
    let builder = if info.client_cas.is_empty() {
        builder.with_no_client_auth()
    } else {
        let mut hints = vec![];
        for ca in &info.client_cas {
            if let Some(v) = ca.verifier() {
                for h in v.root_hint_subjects() {
                    if !hints
                        .iter()
                        .any(|x: &DistinguishedName| x.as_ref() == h.as_ref())
                    {
                        hints.push(h.clone());
                    }
                }
            }
        }
        builder.with_client_cert_verifier(Arc::new(RequestClientCertVerifier { hints, algorithms }))
    };
    let mut config = if info.sni_cert_keys.is_empty() {
        let cert = info
            .cert
            .as_ref()
            .ok_or_else(|| "no serving certificate configured".to_string())?;
        let (certs, key) = cert.load()?;
        builder.with_cert_resolver(
            kubernetes_rs_common::tls::loopback_aware_single_cert(certs, key)
                .map_err(|e| format!("invalid serving certificate: {e}"))?,
        )
    } else {
        // `BuildNamedCertificates` (named_certificates.go): the serving
        // certificate (when set) is the default, followed by the SNI
        // certificates appended in order.
        let mut default_cert = None;
        if let Some(cert) = info.cert.as_ref() {
            let (certs, key) = cert.load()?;
            default_cert = Some(Arc::new(
                rustls::sign::CertifiedKey::from_der(certs, key, &provider_for_certs)
                    .map_err(|e| format!("invalid serving certificate: {e}"))?,
            ));
        }
        let mut sni_certs = Vec::new();
        for (i, nck) in info.sni_cert_keys.iter().enumerate() {
            let (certs, key) = nck.load().map_err(|e| {
                format!("unable to build named certificate map: invalid SNI cert keypair [{i}/{:?}]: {e}", nck.name())
            })?;
            let certified = rustls::sign::CertifiedKey::from_der(certs, key, &provider_for_certs)
                .map_err(|e| {
                    format!("unable to build named certificate map: invalid SNI cert keypair [{i}/{:?}]: {e}", nck.name())
                })?;
            sni_certs.push((nck.clone(), Arc::new(certified)));
        }
        let resolver = NamedCertResolver::build(default_cert, &sni_certs)
            .map_err(|e| format!("unable to build named certificate map: {e}"))?;
        builder.with_cert_resolver(Arc::new(
            kubernetes_rs_common::tls::LoopbackAwareResolver::new(Arc::new(resolver)),
        ))
    };
    // enable HTTP2 for go's 1.7 HTTP Server
    config.alpn_protocols = if info.disable_http2 {
        tracing::info!("Forcing use of http/1.1 only");
        vec![b"http/1.1".to_vec()]
    } else {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    };
    Ok(Arc::new(config))
}

/// At least 99% of serialized resources in surveyed clusters were smaller than
/// 256kb (`resourceBody99Percentile`, secure_serving.go:177-181).
const HTTP2_RESOURCE_BODY_99_PERCENTILE: u32 = 256 * 1024;
/// `http2Options.MaxConcurrentStreams` when the flag is unset
/// (secure_serving.go:194-197).
pub const DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS: u32 = 100;

/// The HTTP/2 settings `SecureServingInfo.Serve` configures
/// (secure_serving.go:183-201): `(max concurrent streams, per-stream window and
/// max frame size, per-connection window)`.
pub fn http2_settings(max_streams_per_connection: i32) -> (u32, u32, u32) {
    let streams = if max_streams_per_connection > 0 {
        max_streams_per_connection as u32
    } else {
        DEFAULT_HTTP2_MAX_CONCURRENT_STREAMS
    };
    (
        streams,
        HTTP2_RESOURCE_BODY_99_PERCENTILE,
        // MaxUploadBufferPerConnection = MaxUploadBufferPerStream * MaxConcurrentStreams;
        // saturating, as an int32 would overflow upstream well past any sane limit.
        HTTP2_RESOURCE_BODY_99_PERCENTILE
            .saturating_mul(streams)
            .min(i32::MAX as u32),
    )
}

/// `http.Server.MaxHeaderBytes` (secure_serving.go:168).
pub const MAX_HEADER_BYTES: u32 = 1 << 20;

/// `IdleTimeout` of both the `http.Server` and the `http2.Server`
/// (secure_serving.go:171,184): "matches http.DefaultTransport keep-alive
/// timeout".
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// `ReadHeaderTimeout` (secure_serving.go:172): "just shy of
/// requestTimeoutUpperBound". `net/http` also bounds the TLS handshake with it
/// (`tlsHandshakeTimeout`), and it is all that limits a new HTTP/1 connection:
/// `IdleTimeout` applies only between requests.
pub const READ_HEADER_TIMEOUT: Duration = Duration::from_secs(32);

/// `goAwayTimeout` (golang.org/x/net/http2/server.go): how long a connection
/// lasts after the idle GOAWAY with no stream open.
const GO_AWAY_TIMEOUT: Duration = Duration::from_secs(1);

/// `defaultKeepAlivePeriod` (secure_serving.go:41).
const DEFAULT_KEEP_ALIVE_PERIOD: Duration = Duration::from_secs(3 * 60);

/// The probe interval Go's listener leaves on an accepted connection
/// (`net.defaultTCPKeepAliveInterval`); `SetKeepAlivePeriod` only changes the
/// idle time.
const TCP_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The limits `SecureServingInfo.Serve` puts on the HTTP server
/// (secure_serving.go:165-205). Like upstream's `http2.Server`, which sets no
/// `ReadIdleTimeout`, it sends no HTTP/2 keep-alive PINGs.
pub fn configure_http_server(
    builder: &mut hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
    disable_http2: bool,
    max_streams_per_connection: i32,
) {
    // `initialReadLimitSize` (net/http/server.go): MaxHeaderBytes plus 4096
    // bytes of bufio slop.
    builder
        .http1()
        .max_buf_size(MAX_HEADER_BYTES as usize + 4096);
    if disable_http2 {
        return;
    }
    let (streams, stream_window, connection_window) = http2_settings(max_streams_per_connection);
    builder
        .http2()
        .max_concurrent_streams(streams)
        .initial_stream_window_size(stream_window)
        .max_frame_size(stream_window)
        .initial_connection_window_size(connection_window)
        // `maxHeaderListSize` (golang.org/x/net/http2/server.go): ten typical
        // headers of 32 bytes overhead on top of MaxHeaderBytes.
        .max_header_list_size(MAX_HEADER_BYTES + 10 * 32);
}

/// `tcpKeepAliveListener.Accept` (secure_serving.go:280-289): dead TCP
/// connections eventually go away. Like upstream, errors are ignored.
fn set_tcp_keep_alive(tcp: &tokio::net::TcpStream) {
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(DEFAULT_KEEP_ALIVE_PERIOD)
        .with_interval(TCP_KEEP_ALIVE_INTERVAL);
    if let Err(e) = socket2::SockRef::from(tcp).set_tcp_keepalive(&keepalive) {
        tracing::debug!("unable to set TCP keep-alive: {e}");
    }
}

/// What the timeouts of a connection depend on.
#[derive(Default)]
struct Activity {
    /// The connection left `StateNew`: its first request reached the handler,
    /// or it opened as HTTP/2.
    started: bool,
    http2: bool,
    /// The connection switched protocols; what follows is not HTTP.
    upgraded: bool,
    in_flight: usize,
    /// Requests handed to the handler so far.
    requests: u64,
    /// The client has sent part of an HTTP/1 request head, at least
    /// [`NEXT_REQUEST_PEEK`] bytes of it.
    partial_head: bool,
}

impl Activity {
    /// Whether the headers of a further HTTP/1 request are being read: nothing
    /// is in flight and part of the next head has arrived, whenever it did.
    fn reading_header(&self) -> bool {
        self.started && self.in_flight == 0 && self.partial_head
    }
}

/// `c.bufr.Peek(4)` (net/http/server.go `serve`): between requests the idle
/// timeout runs until this much of the next one has arrived, or is already
/// buffered when the previous one ends.
const NEXT_REQUEST_PEEK: usize = 4;

/// Longest part of a line [`RequestFraming`] keeps: enough for the headers it
/// reads.
const FRAMING_LINE_CAP: usize = 128;

/// Where the client is in the HTTP/1 message stream.
#[derive(Default, Clone, Copy)]
enum FramingPart {
    #[default]
    Head,
    Body(u64),
    ChunkSize,
    /// The chunk and its CRLF.
    ChunkData(u64),
    Trailers,
}

/// Follows the HTTP/1 request boundaries in the bytes the client sends. hyper
/// does not say what it has buffered, while `net/http` peeks at its buffer to
/// tell a partly received next request from an idle connection. hyper still
/// does the real parsing and rejects what is malformed.
#[derive(Default)]
struct RequestFraming {
    part: FramingPart,
    line: Vec<u8>,
    /// Bytes of the head being read.
    head_len: usize,
    request_line_seen: bool,
    content_length: u64,
    chunked: bool,
}

impl RequestFraming {
    fn partial_head(&self) -> bool {
        matches!(self.part, FramingPart::Head) && self.head_len >= NEXT_REQUEST_PEEK
    }

    fn feed(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            if let FramingPart::Body(left) | FramingPart::ChunkData(left) = self.part {
                let n = usize::try_from(left).map_or(bytes.len(), |left| left.min(bytes.len()));
                bytes = &bytes[n..];
                let left = left - n as u64;
                self.part = match self.part {
                    FramingPart::Body(_) if left > 0 => FramingPart::Body(left),
                    FramingPart::Body(_) => FramingPart::Head,
                    _ if left > 0 => FramingPart::ChunkData(left),
                    _ => FramingPart::ChunkSize,
                };
                continue;
            }
            let newline = bytes.iter().position(|&b| b == b'\n');
            let n = newline.map_or(bytes.len(), |i| i + 1);
            let keep = n.min(FRAMING_LINE_CAP - self.line.len());
            self.line.extend_from_slice(&bytes[..keep]);
            if matches!(self.part, FramingPart::Head) {
                self.head_len = self.head_len.saturating_add(n);
            }
            bytes = &bytes[n..];
            if newline.is_some() {
                let line = std::mem::take(&mut self.line);
                self.end_line(line.trim_ascii());
            }
        }
    }

    fn end_line(&mut self, line: &[u8]) {
        match self.part {
            FramingPart::Head if !line.is_empty() => {
                self.request_line_seen = true;
                self.header(line);
            }
            FramingPart::Head => {
                // A blank line before the request line is skipped.
                if self.request_line_seen {
                    self.part = if self.chunked {
                        FramingPart::ChunkSize
                    } else if self.content_length > 0 {
                        FramingPart::Body(self.content_length)
                    } else {
                        FramingPart::Head
                    };
                }
                self.request_line_seen = false;
                self.content_length = 0;
                self.chunked = false;
                self.head_len = 0;
            }
            FramingPart::ChunkSize => {
                let size = std::str::from_utf8(line)
                    .ok()
                    .and_then(|l| l.split(';').next())
                    .and_then(|l| u64::from_str_radix(l.trim(), 16).ok());
                self.part = match size {
                    Some(0) => FramingPart::Trailers,
                    Some(size) => FramingPart::ChunkData(size.saturating_add(2)),
                    None => FramingPart::ChunkSize,
                };
            }
            FramingPart::Trailers if line.is_empty() => self.part = FramingPart::Head,
            _ => {}
        }
    }

    fn header(&mut self, line: &[u8]) {
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            return;
        };
        let (name, value) = (&line[..colon], line[colon + 1..].trim_ascii());
        if name.eq_ignore_ascii_case(b"content-length") {
            self.content_length = std::str::from_utf8(value)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            self.chunked = value.to_ascii_lowercase().ends_with(b"chunked");
        }
    }
}

/// Resolves once reading a request's headers has taken `timeout`
/// (net/http/server.go `readRequest`): for the first request from the start of
/// the connection, for later ones from when the previous request has ended and
/// their first bytes are there.
async fn header_overdue(active: &mut watch::Receiver<Activity>, timeout: Duration) {
    // Returning closes the connection: here the first request has not reached
    // the handler in time, whether the client sent part of it or nothing.
    if tokio::time::timeout(timeout, active.wait_for(|a| a.started))
        .await
        .is_err()
    {
        return;
    }
    loop {
        let requests = match active.wait_for(Activity::reading_header).await {
            Ok(activity) => activity.requests,
            Err(_) => break,
        };
        let next = active.wait_for(|a| !a.reading_header() || a.requests != requests);
        match tokio::time::timeout(timeout, next).await {
            Err(_) => return,
            Ok(Ok(_)) => {}
            Ok(Err(_)) => break,
        }
    }
    std::future::pending().await
}

/// Resolves once a started connection has had no request in flight for
/// `timeout`: `IdleTimeout` between HTTP/1 requests (net/http/server.go
/// `serve`), and the `idleTimer` of golang.org/x/net/http2/server.go, stopped
/// when a stream opens and reset when the last one closes.
async fn idle_for(active: &mut watch::Receiver<Activity>, timeout: Duration) {
    loop {
        if active
            .wait_for(|a| a.started && a.in_flight == 0 && !a.reading_header())
            .await
            .is_err()
        {
            return std::future::pending().await;
        }
        match tokio::time::timeout(timeout, active.changed()).await {
            Err(_) => return,
            Ok(Ok(())) => {}
            Ok(Err(_)) => return std::future::pending().await,
        }
    }
}

/// The client preface of HTTP/2 (RFC 9113 section 3.4).
const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Watches what the client sends. The HTTP/2 preface marks the connection
/// started, as the `http2.Server` idle timer runs from the start of the
/// connection without waiting for a request; on HTTP/1, a partly received
/// request head starts the next header read.
struct RequestSniffer<I> {
    inner: I,
    /// Preface bytes matched so far; `None` once decided.
    matched: Option<usize>,
    framing: RequestFraming,
    active: Arc<watch::Sender<Activity>>,
}

impl<I> RequestSniffer<I> {
    fn new(inner: I, active: Arc<watch::Sender<Activity>>) -> Self {
        Self {
            inner,
            matched: Some(0),
            framing: RequestFraming::default(),
            active,
        }
    }

    fn sniff(&mut self, read: &[u8]) {
        let (http2, upgraded) = {
            let a = self.active.borrow();
            (a.http2, a.upgraded)
        };
        if http2 || upgraded {
            return;
        }
        self.framing.feed(read);
        let partial = self.framing.partial_head();
        self.active.send_if_modified(|a| {
            let changed = a.partial_head != partial;
            a.partial_head = partial;
            changed
        });
        let Some(matched) = self.matched else {
            return;
        };
        let rest = &HTTP2_PREFACE[matched..];
        let n = rest.len().min(read.len());
        self.matched = if read[..n] != rest[..n] {
            None
        } else if n == rest.len() {
            self.active.send_modify(|a| {
                a.started = true;
                a.http2 = true;
                a.partial_head = false;
            });
            None
        } else {
            Some(matched + n)
        };
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for RequestSniffer<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.sniff(&buf.filled()[before..]);
        polled
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for RequestSniffer<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// One request in flight, from the handler call until its response body is
/// dropped.
struct ActiveRequest(Arc<watch::Sender<Activity>>);

impl ActiveRequest {
    fn new(active: Arc<watch::Sender<Activity>>) -> Self {
        active.send_modify(|a| {
            a.started = true;
            a.in_flight += 1;
            a.requests += 1;
        });
        Self(active)
    }
}

impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.0.send_modify(|a| a.in_flight -= 1);
    }
}

/// A response body that keeps its request counted as in flight.
struct ActiveBody {
    inner: axum::body::Body,
    _active: ActiveRequest,
}

impl http_body::Body for ActiveBody {
    type Data = <axum::body::Body as http_body::Body>::Data;
    type Error = <axum::body::Body as http_body::Body>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// `x509.VerifyOptionsFn` (x509.go:229): the verifier over a CA bundle's
/// *current* content, read per connection because the CA files reload on
/// change. `None` while no bundle is loaded (`VerifyOptions` returning
/// `false`).
pub type VerifierFn = Arc<dyn Fn() -> Option<Arc<dyn ClientCertVerifier>> + Send + Sync>;

/// What the acceptor needs to split a handshake-verified chain between the two
/// authenticators that upstream keeps separate (`x509.Verifier` per CA,
/// `pkg/kubeapiserver/authenticator/config.go:113-131`).
#[derive(Clone)]
struct FrontProxyTrust {
    config: Arc<RequestHeaderConfig>,
    request_header_ca: VerifierFn,
    /// `None` when `--client-ca-file` is unset: x509 authentication is then
    /// disabled (`config.ClientCAContentProvider != nil`, config.go:128).
    client_ca: Option<VerifierFn>,
}

/// Whether `chain` (leaf first) verifies against the verifier `current`
/// returns (`Certificate.Verify` with the presented intermediates,
/// x509.go:235-250); no bundle loaded verifies nothing.
fn chain_verifies(current: &VerifierFn, chain: &[Vec<u8>]) -> bool {
    let Some(verifier) = current() else {
        return false;
    };
    let Some((leaf, rest)) = chain.split_first() else {
        return false;
    };
    let leaf = CertificateDer::from(leaf.as_slice());
    let intermediates: Vec<CertificateDer<'_>> = rest
        .iter()
        .map(|c| CertificateDer::from(c.as_slice()))
        .collect();
    verifier
        .verify_client_cert(&leaf, &intermediates, UnixTime::now())
        .is_ok()
}

static TLS_HANDSHAKE_ERRORS: LazyLock<prometheus::IntCounter> = LazyLock::new(|| {
    let counter = prometheus::IntCounter::new(
        "apiserver_tls_handshake_errors_total",
        "Number of requests dropped with 'TLS handshake error from' error",
    )
    .expect("valid metric");
    let _ = kubernetes_rs_common::observability::register_tracked(
        prometheus::default_registry(),
        &counter,
    );
    counter
});

/// A TLS acceptor that injects the verified client-cert chain as a
/// [`crate::PeerCertificates`] request extension (the equivalent of
/// `req.TLS.PeerCertificates`).
///
/// Shared by every TLS server in the workspace: the kubelet re-exports it and
/// the api-server builds on it with [`PeerCertAcceptor::with_request_header`].
/// The chain is the one rustls already verified against the configured client
/// CA; without request-header authentication this acceptor performs no
/// verification of its own. A client with no certificate gets an empty chain.
#[derive(Clone)]
pub struct PeerCertAcceptor {
    inner: RustlsAcceptor,
    front_proxy: Option<FrontProxyTrust>,
    handshake_errors: Option<prometheus::IntCounter>,
}

impl PeerCertAcceptor {
    /// Build from the same [`RustlsConfig`] you would pass to `bind_rustls`.
    pub fn new(config: RustlsConfig) -> Self {
        Self {
            inner: RustlsAcceptor::new(config),
            front_proxy: None,
            handshake_errors: None,
        }
    }

    /// Count failed handshakes in `apiserver_tls_handshake_errors_total`
    /// (endpoints/metrics/metrics.go:163-171), which upstream increments for
    /// each "http: TLS handshake error" line of its HTTP server
    /// (server/secure_serving.go:298-309).
    pub fn with_handshake_error_metric(mut self) -> Self {
        self.handshake_errors = Some(TLS_HANDSHAKE_ERRORS.clone());
        self
    }

    /// Enable request-header (front-proxy) authentication. The `RustlsConfig`
    /// must trust the union of both CA bundles (the serving controller keeps it
    /// current); this acceptor then decides, per connection, which
    /// authenticator the presented chain is valid for.
    pub fn with_request_header(
        mut self,
        config: Arc<RequestHeaderConfig>,
        request_header_ca: VerifierFn,
        client_ca: Option<VerifierFn>,
    ) -> Self {
        self.front_proxy = Some(FrontProxyTrust {
            config,
            request_header_ca,
            client_ca,
        });
        self
    }
}

impl<I, S> Accept<I, S> for PeerCertAcceptor
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Send + 'static,
{
    // Project the stream/service types through the wrapped acceptor + the
    // Extension layers so we never have to name `TlsStream` / `AddExtension`.
    type Stream = <RustlsAcceptor as Accept<I, S>>::Stream;
    type Service = <Extension<Option<FrontProxyConnection>> as Layer<
        <Extension<crate::PeerCertificates> as Layer<S>>::Service,
    >>::Service;
    type Future = Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Self::Service)>> + Send>>;

    fn accept(&self, stream: I, service: S) -> Self::Future {
        let inner = self.inner.clone();
        let front_proxy = self.front_proxy.clone();
        let handshake_errors = self.handshake_errors.clone();
        Box::pin(async move {
            let (tls_stream, service) = inner.accept(stream, service).await.inspect_err(|_| {
                if let Some(errors) = &handshake_errors {
                    errors.inc();
                }
            })?;

            // `get_ref().1` is the rustls ServerConnection post-handshake; the
            // chain it returns is already verified against the client CA. Copy
            // the DER out so the extension is `'static` and rustls-free.
            let chain: Vec<Vec<u8>> = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .map(|certs| certs.iter().map(|c| c.as_ref().to_vec()).collect())
                .unwrap_or_default();

            // With front-proxy authentication the handshake trusted the union
            // of both CA bundles, so the chain is re-verified per
            // authenticator (x509.Verifier). `PeerCertificates` then carries
            // only what the `--client-ca-file` x509 authenticator accepts.
            let (peer_chain, connection) = match &front_proxy {
                None => (chain, None),
                Some(trust) => {
                    let connection = FrontProxyConnection {
                        config: trust.config.clone(),
                        verified_by_request_header_ca: chain_verifies(
                            &trust.request_header_ca,
                            &chain,
                        ),
                        verified_by_client_ca: trust
                            .client_ca
                            .as_ref()
                            .map(|v| chain_verifies(v, &chain)),
                        presented: Arc::new(chain),
                    };
                    (connection.x509_chain(), Some(connection))
                }
            };

            let service = Extension(crate::PeerCertificates(Arc::new(peer_chain))).layer(service);
            let service = Extension(connection).layer(service);
            Ok((tls_stream, service))
        })
    }
}

/// Response extension that asks the server to end the HTTP/2 connection after
/// this response: a GOAWAY, then the connection closes once its in-flight
/// streams finish.
///
/// Go's http2 server turns a handler-set `Connection: close` response header
/// into exactly that (`http2/server.go:2601-2609`: "respect Connection ==
/// close to mean sending a GOAWAY and tearing down the TCP connection",
/// `rws.conn.startGracefulShutdown()`), and the header never reaches the
/// client. hyper does the opposite: `strip_connection_headers`
/// (`proto/h2/mod.rs`) deletes `Connection` from an HTTP/2 message and the
/// connection stays open, so a header cannot carry the intent here. The
/// filters set this marker instead; [`CloseOnResponse`] turns it into
/// `Connection::graceful_shutdown` (a GOAWAY) on the connection that served
/// the response.
#[derive(Debug, Clone, Copy, Default)]
pub struct CloseConnection;

/// Wraps the per-connection service: when a response carries
/// [`CloseConnection`], signal the connection task to shut the connection
/// down gracefully (the response itself is still delivered). It also counts
/// the requests in flight for the idle timeout.
#[derive(Clone)]
struct CloseOnResponse<S> {
    inner: S,
    close: Arc<Notify>,
    active: Arc<watch::Sender<Activity>>,
}

impl<S, B> tower::Service<axum::http::Request<B>> for CloseOnResponse<S>
where
    S: tower::Service<axum::http::Request<B>, Response = axum::response::Response>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = axum::response::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: axum::http::Request<B>) -> Self::Future {
        let active = ActiveRequest::new(self.active.clone());
        let fut = self.inner.call(req);
        let close = self.close.clone();
        let activity = self.active.clone();
        Box::pin(async move {
            let resp = fut.await?;
            if resp.status() == axum::http::StatusCode::SWITCHING_PROTOCOLS {
                activity.send_modify(|a| a.upgraded = true);
            }
            if resp.extensions().get::<CloseConnection>().is_some() {
                // `notify_one` stores a permit, so a signal raised before the
                // connection task starts waiting is not lost.
                close.notify_one();
            }
            Ok(resp.map(|inner| {
                axum::body::Body::new(ActiveBody {
                    inner,
                    _active: active,
                })
            }))
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ShutdownState {
    Running,
    /// Stop accepting; connections drain (`http.Server.Shutdown`).
    Graceful,
    /// Drop every connection now (`http.Server.Close`).
    Shutdown,
}

struct HandleInner {
    state: watch::Sender<ShutdownState>,
    listening: watch::Sender<Option<Option<std::net::SocketAddr>>>,
    connections: AtomicUsize,
    read_header_timeout: Duration,
    idle_timeout: Duration,
}

/// Control handle of a running secure server (`stoppedCh` / `listenerStoppedCh`):
/// the same surface the `axum_server::Handle` it replaces offered. The accept
/// loop is ours because a per-connection GOAWAY needs the hyper connection
/// (`Connection::graceful_shutdown`), which `axum_server` only drives from its
/// global handle.
#[derive(Clone)]
pub struct ServeHandle {
    inner: Arc<HandleInner>,
}

impl Default for ServeHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl ServeHandle {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(HandleInner {
                state: watch::channel(ShutdownState::Running).0,
                listening: watch::channel(None).0,
                connections: AtomicUsize::new(0),
                read_header_timeout: READ_HEADER_TIMEOUT,
                idle_timeout: IDLE_TIMEOUT,
            }),
        }
    }

    /// A handle with other timeouts than [`READ_HEADER_TIMEOUT`] and
    /// [`IDLE_TIMEOUT`], so tests need not wait that long.
    pub fn with_timeouts(read_header_timeout: Duration, idle_timeout: Duration) -> Self {
        let mut handle = Self::new();
        if let Some(inner) = Arc::get_mut(&mut handle.inner) {
            inner.read_header_timeout = read_header_timeout;
            inner.idle_timeout = idle_timeout;
        }
        handle
    }

    /// Connections currently being served.
    pub fn connection_count(&self) -> usize {
        self.inner.connections.load(Ordering::SeqCst)
    }

    /// Drop every connection immediately.
    pub fn shutdown(&self) {
        self.inner.state.send_replace(ShutdownState::Shutdown);
    }

    /// Stop accepting and let the connections drain; with a duration, drop
    /// whatever is left after it.
    pub fn graceful_shutdown(&self, duration: Option<Duration>) {
        self.inner.state.send_if_modified(|s| {
            let modified = *s == ShutdownState::Running;
            if modified {
                *s = ShutdownState::Graceful;
            }
            modified
        });
        if let Some(d) = duration {
            let handle = self.clone();
            tokio::spawn(async move {
                tokio::time::sleep(d).await;
                handle.shutdown();
            });
        }
    }

    /// The bound address once the server listens; `None` when it never did.
    pub async fn listening(&self) -> Option<std::net::SocketAddr> {
        let mut rx = self.inner.listening.subscribe();
        loop {
            if let Some(addr) = *rx.borrow_and_update() {
                return addr;
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    }

    fn notify_listening(&self, addr: Option<std::net::SocketAddr>) {
        self.inner.listening.send_replace(Some(addr));
    }

    /// Resolves once the state is at least `at_least`.
    async fn wait_state(&self, at_least: ShutdownState) {
        let mut rx = self.inner.state.subscribe();
        let _ = rx.wait_for(|s| *s >= at_least).await;
    }

    /// Registers a connection. Called by the accept loop BEFORE the connection
    /// task is spawned (`axum_server` does the same), so a connection that was
    /// accepted but not yet scheduled is still counted.
    fn track_connection(&self) -> ConnectionGuard {
        self.inner.connections.fetch_add(1, Ordering::SeqCst);
        ConnectionGuard(self.inner.clone())
    }
}

struct ConnectionGuard(Arc<HandleInner>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Handle on a running secure server (`stoppedCh` / `listenerStoppedCh`).
pub struct ServerHandle {
    pub handle: ServeHandle,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}

/// One connection: the TLS handshake (none without an acceptor), then hyper
/// serves it until the peer closes, the server shuts down, or a response
/// carries [`CloseConnection`] (GOAWAY).
async fn serve_connection(
    tcp: tokio::net::TcpStream,
    accepted_at: tokio::time::Instant,
    handler: Router,
    acceptor: Option<PeerCertAcceptor>,
    builder: Arc<hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>>,
    handle: ServeHandle,
    _guard: ConnectionGuard,
) {
    let local_ip = tcp.local_addr().ok().map(|a| a.ip());
    let close = Arc::new(Notify::new());
    let (active, activity) = watch::channel(Activity::default());
    let active = Arc::new(active);
    let service = CloseOnResponse {
        inner: handler,
        close: close.clone(),
        active: active.clone(),
    };
    // `http.Request.RemoteAddr`: handlers read the peer as `ConnectInfo`.
    let Ok(peer) = tcp.peer_addr() else {
        return; // the peer is already gone
    };
    let service = Extension(axum::extract::ConnectInfo(peer)).layer(service);
    let Some(acceptor) = acceptor else {
        let io = RequestSniffer::new(tcp, active);
        return drive_connection(io, service, &builder, &handle, &close, activity).await;
    };
    // `GetConfigForClient` inspects `clientHello.Conn.LocalAddr()`; scope the
    // destination IP for the certificate resolver during the handshake.
    let handshake = acceptor.accept(tcp, service);
    let handshake = async {
        match local_ip {
            Some(ip) => super::sni::CONNECTION_LOCAL_IP.scope(ip, handshake).await,
            None => handshake.await,
        }
    };
    // `http.Server.Shutdown` closes connections that never left `StateNew`
    // and `Close` drops the rest: a stalled handshake must not outlive the hard
    // shutdown, or `accept_loop` waits for it forever and the lifecycle never
    // reaches the audit flush.
    // During graceful shutdown `closeIdleConns` (net/http/server.go) treats a
    // connection still in `StateNew` for more than five seconds as idle and
    // closes it, so a stalled handshake is reaped 5s after it was accepted
    // rather than at the hard shutdown.
    let stale_new_conn = async {
        handle.wait_state(ShutdownState::Graceful).await;
        tokio::time::sleep_until(accepted_at + std::time::Duration::from_secs(5)).await;
    };
    let accepted = tokio::select! {
        biased;
        _ = handle.wait_state(ShutdownState::Shutdown) => return,
        _ = stale_new_conn => return,
        // `tlsHandshakeTimeout`.
        _ = tokio::time::sleep_until(accepted_at + handle.inner.read_header_timeout) => return,
        accepted = handshake => accepted,
    };
    let Ok((stream, service)) = accepted else {
        return;
    };
    let io = RequestSniffer::new(stream, active);
    drive_connection(io, service, &builder, &handle, &close, activity).await
}

/// Serve HTTP on an accepted stream until it ends, idles out or is shut down.
async fn drive_connection<I, S, B>(
    stream: I,
    service: S,
    builder: &hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
    handle: &ServeHandle,
    close: &Notify,
    mut active: watch::Receiver<Activity>,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: tower::Service<
            axum::http::Request<hyper::body::Incoming>,
            Response = axum::http::Response<B>,
        > + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    B: http_body::Body + Send + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let io = hyper_util::rt::TokioIo::new(stream);
    let conn = builder
        .serve_connection_with_upgrades(io, hyper_util::service::TowerToHyperService::new(service));
    tokio::pin!(conn);
    // `ReadHeaderTimeout` while request headers are read, `IdleTimeout`, and,
    // if it does not end by itself after the GOAWAY, `goAwayTimeout` with no
    // stream open.
    let mut while_reading = active.clone();
    let mut after_go_away = active.clone();
    let header_deadline = header_overdue(&mut while_reading, handle.inner.read_header_timeout);
    let idle = idle_for(&mut active, handle.inner.idle_timeout);
    // Lazy: its clock starts when first polled, after the GOAWAY.
    let go_away = idle_for(&mut after_go_away, GO_AWAY_TIMEOUT);
    tokio::pin!(header_deadline, idle, go_away);
    let mut idled_out = false;
    let mut draining = false;
    loop {
        tokio::select! {
            biased;
            _ = handle.wait_state(ShutdownState::Shutdown) => return,
            _ = handle.wait_state(ShutdownState::Graceful), if !draining => {
                conn.as_mut().graceful_shutdown();
                draining = true;
            }
            _ = close.notified(), if !draining => {
                // GOAWAY, then the connection ends when its streams do.
                conn.as_mut().graceful_shutdown();
                draining = true;
            }
            // As on any header read error, closed without a reply.
            _ = &mut header_deadline => return,
            _ = &mut idle, if !draining => {
                conn.as_mut().graceful_shutdown();
                draining = true;
                idled_out = true;
            }
            _ = &mut go_away, if idled_out => return,
            _ = &mut conn => return,
        }
    }
}

/// What `FD.Accept` retries inside `net.Listener.Accept`, never surfacing it
/// to `Serve` (internal/poll/fd_unix.go:616-628): `EINTR`, `EAGAIN` (after the
/// poller wait) and `ECONNABORTED` ("a socket on the listen queue was closed
/// before we Accept()ed it; it's a silly error, so try again").
fn is_retried_inside_accept(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock | io::ErrorKind::ConnectionAborted
    )
}

/// An accept error `Serve` backs off on (net/http/server.go:3429,
/// `ne.Temporary()`): `OpError.Temporary` (net/net.go:547-552) treats
/// `ECONNRESET` and `ECONNABORTED` from `accept` as temporary, and
/// `Errno.Temporary()` (syscall_unix.go) is `EINTR`, `EMFILE`, `ENFILE` or a
/// timeout. `ECONNRESET` is not retried inside `Accept`, so it reaches this
/// backoff. Linux errno values.
fn is_temporary_accept_error(e: &io::Error) -> bool {
    const EMFILE: i32 = 24;
    const ENFILE: i32 = 23;
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::TimedOut
    ) || matches!(e.raw_os_error(), Some(EMFILE) | Some(ENFILE))
}

/// Without an acceptor the connections are plain HTTP.
///
/// The accept loop (`http.Server.Serve`, net/http/server.go:3420-3451): one
/// task per connection, owned by a `JoinSet` so the server only finishes once
/// every connection task has. A temporary accept error backs off
/// exponentially (5ms doubling, capped at 1s, reset by a successful accept); a
/// permanent one ends the loop and is returned to [`ServerHandle::task`].
///
/// Deliberate divergence from Go: on a permanent accept error `Serve` returns
/// and leaves the accepted connections running as detached goroutines. Here the
/// connection tasks are owned by this loop (a dropped `JoinSet` would abort
/// them), so the error triggers a hard shutdown and a join, which keeps the
/// server task bounded instead of leaving a broken listener's connections
/// ownerless.
pub async fn accept_loop(
    listener: tokio::net::TcpListener,
    handler: Router,
    acceptor: impl Into<Option<PeerCertAcceptor>>,
    builder: hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
    handle: ServeHandle,
) -> io::Result<()> {
    const MAX_ACCEPT_DELAY: Duration = Duration::from_secs(1);
    let acceptor = acceptor.into();
    let builder = Arc::new(builder);
    handle.notify_listening(listener.local_addr().ok());
    let mut connections = tokio::task::JoinSet::new();
    let mut temp_delay = Duration::ZERO;
    let result = loop {
        let (tcp, accepted_at) = tokio::select! {
            biased;
            _ = handle.wait_state(ShutdownState::Graceful) => break Ok(()),
            // Reap finished connection tasks as we go.
            Some(_) = connections.join_next(), if !connections.is_empty() => continue,
            r = listener.accept() => match r {
                // `StateNew` is stamped when the connection is accepted
                // (net/http/server.go `Serve`: `c.setState(.., StateNew, ..)`),
                // not when its task is first polled.
                Ok((tcp, _addr)) => (tcp, tokio::time::Instant::now()),
                Err(e) if is_retried_inside_accept(&e) => continue,
                Err(e) if is_temporary_accept_error(&e) => {
                    temp_delay = if temp_delay.is_zero() {
                        Duration::from_millis(5)
                    } else {
                        (temp_delay * 2).min(MAX_ACCEPT_DELAY)
                    };
                    tracing::warn!("http: Accept error: {e}; retrying in {temp_delay:?}");
                    tokio::time::sleep(temp_delay).await;
                    continue;
                }
                Err(e) => break Err(e),
            },
        };
        temp_delay = Duration::ZERO;
        set_tcp_keep_alive(&tcp);
        // Registered before the task exists: a connection accepted just before
        // a shutdown signal is still counted and joined below.
        let guard = handle.track_connection();
        connections.spawn(serve_connection(
            tcp,
            accepted_at,
            handler.clone(),
            acceptor.clone(),
            builder.clone(),
            handle.clone(),
            guard,
        ));
    };
    // Refuse new connections right away instead of leaving them queued.
    drop(listener);
    // Graceful: wait for the connections to drain. A hard shutdown (or an
    // accept failure) makes every connection task return promptly, so this is
    // bounded either way.
    if result.is_err() {
        handle.shutdown();
    }
    while connections.join_next().await.is_some() {}
    result
}

/// `SecureServingInfo.Serve` (secure_serving.go:~ 150): serve `handler` over
/// TLS until the handle is shut down. Every request carries its client
/// certificate chain as [`crate::PeerCertificates`]; the serving certificate
/// and the client CA hints are reloaded when they change.
pub fn serve(handler: Router, info: SecureServingInfo) -> Result<ServerHandle, String> {
    let config = build_server_config(&info)?;
    let rustls_config = RustlsConfig::from_config(config);
    info.listener
        .set_nonblocking(true)
        .map_err(|e| format!("unable to set the listener non-blocking: {e}"))?;
    let listener = tokio::net::TcpListener::from_std(
        info.listener
            .try_clone()
            .map_err(|e| format!("unable to clone the listener: {e}"))?,
    )
    .map_err(|e| format!("unable to use the listener: {e}"))?;
    let handle = ServeHandle::new();
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    configure_http_server(
        &mut builder,
        info.disable_http2,
        info.http2_max_streams_per_connection,
    );
    let acceptor = PeerCertAcceptor::new(rustls_config.clone());
    let reload_config = rustls_config.clone();
    let serve_handle = handle.clone();
    let task = tokio::spawn(async move {
        let reload = async move {
            let mut last = info.fingerprint();
            loop {
                tokio::time::sleep(RELOAD_INTERVAL).await;
                let now = info.fingerprint();
                if now == last {
                    continue;
                }
                match build_server_config(&info) {
                    Ok(c) => {
                        reload_config.reload_from_config(c);
                        last = now;
                        tracing::info!("Reloaded the secure serving TLS configuration");
                    }
                    Err(e) => tracing::error!("Failed to reload the TLS configuration: {e}"),
                }
            }
        };
        tokio::select! {
            r = accept_loop(listener, handler, acceptor, builder, serve_handle) => r,
            _ = reload => Ok(()),
        }
    });
    Ok(ServerHandle { handle, task })
}

#[cfg(test)]
mod accept_error_tests {
    //! `http.Server.Serve` accept-error classification (net/http/server.go:3420-3451,
    //! internal/poll/fd_unix.go:616-628, net/net.go:547-552).
    use super::*;

    fn kind(k: io::ErrorKind) -> io::Error {
        io::Error::from(k)
    }

    #[test]
    fn retried_inside_accept_is_immediate() {
        for k in [
            io::ErrorKind::Interrupted,
            io::ErrorKind::WouldBlock,
            io::ErrorKind::ConnectionAborted,
        ] {
            assert!(is_retried_inside_accept(&kind(k)), "{k:?}");
            assert!(!is_temporary_accept_error(&kind(k)), "{k:?} has no backoff");
        }
    }

    #[test]
    fn connection_reset_backs_off_instead_of_spinning() {
        // ECONNRESET reaches `Serve`, which treats it as temporary.
        let e = kind(io::ErrorKind::ConnectionReset);
        assert!(!is_retried_inside_accept(&e));
        assert!(is_temporary_accept_error(&e));
    }

    #[test]
    fn fd_exhaustion_and_timeouts_back_off() {
        for e in [
            io::Error::from_raw_os_error(24), // EMFILE
            io::Error::from_raw_os_error(23), // ENFILE
            kind(io::ErrorKind::TimedOut),
        ] {
            assert!(is_temporary_accept_error(&e), "{e:?}");
            assert!(!is_retried_inside_accept(&e), "{e:?}");
        }
    }

    #[test]
    fn anything_else_is_permanent() {
        for k in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::InvalidInput,
            io::ErrorKind::NotConnected,
        ] {
            let e = kind(k);
            assert!(!is_retried_inside_accept(&e), "{k:?}");
            assert!(!is_temporary_accept_error(&e), "{k:?}");
        }
    }
}
