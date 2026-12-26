use crate::ratelimit::RateLimiter;
use anyhow::{Context, Result};
use futures::StreamExt;
use kubernetes_rs_common::signal::ShutdownContext;
use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, OnceLock};

/// List-level metadata (`metadata` on a `*List` envelope).
///
/// `resourceVersion` is what a reflector resumes its watch from after the
/// initial list.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListMeta {
    pub resource_version: Option<String>,
    #[serde(rename = "continue")]
    pub continue_token: Option<String>,
}

/// Generic Kubernetes List wrapper
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KubernetesList<T> {
    pub api_version: String,
    pub kind: String,
    pub metadata: Option<ListMeta>,
    pub items: Vec<T>,
}

/// `maxRetries: 10` (rest/request.go:166).
const MAX_RETRIES: u32 = 10;

/// `net.IsConnectionReset || net.IsProbableEOF || net.IsHTTP2ConnectionLost`
/// (apimachinery util/net/http.go:79-103), matched on the error text because
/// reqwest does not expose the Go error identities.
fn is_connection_error(e: &crate::with_retry::AttemptError) -> bool {
    let text = e.inner.as_deref().unwrap_or(&e.message).to_lowercase();
    [
        "connection reset by peer",
        "unexpected eof",
        "unexpected end of file",
        "connection closed before message completed",
        "http2: server sent goaway and closed the connection",
        "use of closed network connection",
        "broken pipe",
    ]
    .iter()
    .any(|m| text.contains(m))
}

/// Total timeout `with_tls` gives the CRUD client so a hung request cannot
/// block a component forever (#1165). Not an upstream default (client-go's
/// `Timeout` defaults to zero); kubectl overrides it via `--request-timeout`.
const DEFAULT_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

pub struct ApiClient {
    base_url: String,
    /// [`Self::with_context`].
    context: Option<ShutdownContext>,
    /// Client for normal CRUD requests. Has a total-request timeout so a
    /// stalled connection can't hang a caller forever (#1165: a controller's
    /// single worker would block on a hung GET/LIST/UPDATE and stop reconciling
    /// until process restart).
    client: Client,
    /// Client for long-lived watch streams (`get_stream`). No total timeout —
    /// a watch is meant to stay open indefinitely — but still bounded by
    /// connect-timeout + TCP keepalive so a dead connection is detected.
    stream_client: Client,
    token: Option<String>,
    /// `Config.WarningHandler` (rest/config.go): receives the `Warning` response
    /// headers; `None` uses the process default (`SetDefaultWarningHandler`).
    warning_handler: Option<Arc<dyn crate::warnings::WarningHandler>>,
    /// `Config.BearerTokenFile`: a bound ServiceAccount token re-read from disk
    /// every minute (`NewCachedFileTokenSource`, transport/token_source.go:69).
    /// When set, `token` is only the fallback if a re-read fails
    /// (`bearerAuthRoundTripper.RoundTrip`, round_trippers.go:326-334).
    token_source: Option<Arc<crate::token_source::CachingTokenSource>>,
    /// A token fetched on demand ([`Self::with_async_token_source`]).
    async_token_source: Option<Arc<dyn crate::token_source::AsyncTokenSource>>,
    /// Throttles every request EXCEPT watches (client-go `rest/request.go:763-764`).
    /// Unlimited unless the component opts in via [`Self::with_rate_limit`]. A
    /// limiter belongs to ONE client: [`Self::for_controller`] gives a clone its
    /// own fresh bucket rather than sharing this one (#1863).
    limiter: Arc<RateLimiter>,
    /// The limiter of the one discovery client built for this client's
    /// configuration ([`Self::discovery_limiter`]).
    discovery_limiter: Arc<OnceLock<Arc<RateLimiter>>>,
    /// `RESTClient.createBackoffMgr` (rest/client.go:96,124): a per-client
    /// manager read from `KUBE_CLIENT_BACKOFF_BASE` / `_DURATION`, `NoBackoff`
    /// when unset.
    backoff: Arc<dyn crate::urlbackoff::BackoffManager>,
    /// The component's default `User-Agent`
    /// (`rest.DefaultKubernetesUserAgent()`, set by
    /// [`Self::with_default_user_agent`]). [`Self::for_controller`] derives its
    /// per-controller agent from it.
    default_user_agent: Option<String>,
    /// The `User-Agent` sent on every request, none when unset.
    user_agent: Option<String>,
    /// `Authorization: Basic` credentials, used when there is no bearer token
    /// (`HTTPWrappersForConfig`, transport/round_trippers.go:49-60).
    basic_auth: Option<(String, String)>,
    /// Impersonation headers added to every request
    /// (`NewImpersonatingRoundTripper`, round_trippers.go:247-267).
    extra_headers: Vec<(String, String)>,
    /// Exec credential plugin (`exec.roundTripper`, client-go
    /// plugin/pkg/client/auth/exec/exec.go:346).
    exec_auth: Option<Arc<crate::exec_auth::Authenticator>>,
    /// The TLS trust settings the clients above were built with, so a client
    /// presenting an exec plugin's certificate trusts the same servers.
    base_tls: Arc<BaseTls>,
    /// A static client certificate/key is configured (`HasCertAuth`): it takes
    /// precedence over the exec plugin (`UpdateTransportConfig`, exec.go:312-321).
    static_cert_auth: bool,
    /// The clients built for the exec plugin's current client certificate
    /// (`UpdateTransportConfig` installs `GetCertHolder`, exec.go:176-214).
    exec_identity: Arc<std::sync::Mutex<Option<ExecIdentityClients>>>,
    /// Client certificate files to re-read ([`Self::with_client_cert_files`]).
    cert_rotation: Option<Arc<CertRotation>>,
    /// Total timeout of the CRUD client (`rest.Config.Timeout`, applied as
    /// `http.Client.Timeout`, rest/transport.go `HTTPClientFor`). `None` is no
    /// timeout (`Timeout == 0`). `with_tls` keeps the 60s safety default
    /// (#1165) for components; kubectl sets it from `--request-timeout`.
    request_timeout: Option<std::time::Duration>,
    /// Total timeout of the stream (watch) client. `None` unless
    /// `with_request_timeout` set one: client-go sends watches through the
    /// same `http.Client`, so `Config.Timeout` bounds them too
    /// (rest/request.go `Watch`: `client := r.c.Client`, `client.Do(req)`;
    /// `Client.Timeout` includes reading the body). Components that never set
    /// `Config.Timeout` keep unbounded watches, as upstream's default zero.
    stream_timeout: Option<std::time::Duration>,
    /// `rest.Config.AcceptContentTypes` / `ContentType` (see
    /// [`crate::content`]); JSON unless [`Self::with_content_config`] says
    /// otherwise.
    content: crate::content::ContentConfig,
    /// [`Self::with_debugging`].
    debugger: Option<Arc<crate::debugging::Debugger>>,
}

/// Server-trust half of the TLS settings (`insecure_skip_tls_verify`, CA),
/// plus the static client identity the clients were built with.
struct BaseTls {
    insecure_skip_tls_verify: bool,
    ca_pem: Option<Vec<u8>>,
    identity: Option<ClientIdentity>,
    /// `tls-server-name` applied without rewriting the URL (see
    /// [`ApiClient::with_tls_server_name`]): an IP literal. The certificate is
    /// verified against it.
    verify_name: Option<rustls::pki_types::ServerName<'static>>,
    /// `tls-server-name` override: the name the URL host was rewritten to and
    /// the address it is pinned to (see [`ApiClient::with_tls_server_name`]).
    pinned: Option<Arc<OriginalHostResolver>>,
    /// The proxy of a rewritten URL (see [`crate::proxy_tunnel`]), and the
    /// client certificate it presents to an `https` proxy.
    tunnel: Option<Tunnelled>,
    /// `rest.Config.DisableCompression`: no `Accept-Encoding: gzip`.
    disable_compression: bool,
    /// A non-empty `TLSClientConfig.ServerName` was given.
    server_name_set: bool,
    /// `rest.Config.Proxy`.
    proxy: Option<reqwest::Url>,
    /// Asked for the client certificate on every TLS handshake
    /// (`GetClientCertificate`), in place of a static identity.
    client_cert: Option<Arc<dyn rustls::client::ResolvesClientCert>>,
    /// `http.ProxyFromEnvironment`, which applies without one.
    env_proxy: crate::env_proxy::EnvProxy,
    /// Redirects are followed by [`ApiClient::round_trip`], so that each hop
    /// passes the debugging round tripper.
    manual_redirects: std::sync::atomic::AtomicBool,
}

impl BaseTls {
    /// The inverse of `TLSConfigFor` returning nil
    /// (client-go transport/transport.go:78: HasCA, HasCertAuth, Insecure or
    /// ServerName set). Without one, `tlsTransportCache.get` returns the shared
    /// `http.DefaultTransport` (transport/cache.go:103-105) before
    /// `DisableCompression` is applied (cache.go:140), so gzip stays on. A
    /// `Config.Proxy` also forces a dedicated transport (cache.go:103).
    ///
    /// `identity` is the effective client identity of the client being built:
    /// the static one, or an exec-plugin certificate (`HasCertCallback`).
    fn has_custom_tls_config(&self, identity: Option<&ClientIdentity>) -> bool {
        self.insecure_skip_tls_verify
            || self.ca_pem.is_some()
            || identity.is_some()
            || self.client_cert.is_some()
            || self.server_name_set
            || self.proxy.is_some()
    }
}

struct Tunnelled {
    tunnel: crate::proxy_tunnel::Tunnel,
    identity: Arc<std::sync::Mutex<Option<ClientIdentity>>>,
    spec: TunnelSpec,
}

/// What a tunnel is started from.
#[derive(Clone)]
struct TunnelSpec {
    upstream: crate::proxy_tunnel::Upstream,
    host: String,
    port: u16,
    name: rustls::pki_types::ServerName<'static>,
    insecure_skip_tls_verify: bool,
    ca_pem: Option<Vec<u8>>,
}

impl Tunnelled {
    /// A tunnel presenting `identity` until a client build replaces it, or
    /// whatever `client_cert` resolves on each handshake with an `https` proxy.
    fn start(
        spec: TunnelSpec,
        identity: Option<ClientIdentity>,
        client_cert: Option<Arc<dyn rustls::client::ResolvesClientCert>>,
    ) -> Result<Self> {
        let presented = Arc::new(std::sync::Mutex::new(identity));
        let proxy_identity = presented.clone();
        let tls = spec.clone();
        let tunnel = crate::proxy_tunnel::Tunnel::start(
            spec.upstream.clone(),
            &spec.host,
            spec.port,
            Box::new(move || {
                let identity = proxy_identity.lock().unwrap_or_else(|e| e.into_inner());
                let mut config = preconfigured_tls_config(
                    Some(tls.name.clone()),
                    tls.insecure_skip_tls_verify,
                    tls.ca_pem.as_deref(),
                    identity.as_ref(),
                    client_cert.clone(),
                )?;
                // Unlike an IP override, a DNS name is sent as SNI.
                config.enable_sni = true;
                Ok((config, tls.name.clone()))
            }),
        )?;
        Ok(Self {
            tunnel,
            identity: presented,
            spec,
        })
    }
}

impl BaseTls {
    /// The same server trust with no client identity. It has a tunnel of its
    /// own: a tunnel presents the identity of the client last built over it.
    fn without_identity(&self) -> Result<Self> {
        self.presenting(None, None)
    }

    /// The same server trust presenting `identity` or `client_cert`.
    fn presenting(
        &self,
        identity: Option<ClientIdentity>,
        client_cert: Option<Arc<dyn rustls::client::ResolvesClientCert>>,
    ) -> Result<Self> {
        let tunnel = self
            .tunnel
            .as_ref()
            .map(|t| Tunnelled::start(t.spec.clone(), identity.clone(), client_cert.clone()))
            .transpose()?;
        Ok(Self {
            insecure_skip_tls_verify: self.insecure_skip_tls_verify,
            ca_pem: self.ca_pem.clone(),
            identity,
            client_cert,
            verify_name: self.verify_name.clone(),
            pinned: self.pinned.clone(),
            tunnel,
            disable_compression: self.disable_compression,
            server_name_set: self.server_name_set,
            proxy: self.proxy.clone(),
            env_proxy: self.env_proxy.clone(),
            manual_redirects: std::sync::atomic::AtomicBool::new(
                self.manual_redirects
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        })
    }
}

/// A client certificate and key (PEM, certificate chain first) as reqwest's
/// identity, plus the PEM itself for the rustls config built for an IP-literal
/// `tls-server-name`, which `use_preconfigured_tls` requires.
#[derive(Clone)]
struct ClientIdentity {
    id: reqwest::Identity,
    pem: Vec<u8>,
}

impl ClientIdentity {
    fn from_pem(pem: &[u8]) -> reqwest::Result<Self> {
        Ok(Self {
            id: reqwest::Identity::from_pem(pem)?,
            pem: pem.to_vec(),
        })
    }
}

/// Verifies the server certificate against a fixed name instead of the one
/// the connection was made to: `tls.Config.ServerName` when it is an IP
/// address. Go sends no SNI for an IP, and neither does rustls, so only the
/// verification name differs (transport.go `TLSConfigFor`).
#[derive(Debug)]
struct FixedNameVerifier {
    inner: Arc<rustls::client::WebPkiServerVerifier>,
    name: rustls::pki_types::ServerName<'static>,
}

impl rustls::client::danger::ServerCertVerifier for FixedNameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        self.inner
            .verify_server_cert(end_entity, intermediates, &self.name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// `insecure-skip-tls-verify` with an IP-literal `tls-server-name`: accepts any
/// certificate (Go's `InsecureSkipVerify`) while the config still sends no SNI.
#[derive(Debug)]
struct AcceptAnyVerifier(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AcceptAnyVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The rustls config for what reqwest cannot express: a `tls-server-name` (an
/// IP literal, and the TLS to an `https` proxy) or a certificate chosen on
/// each handshake (`client_cert`). It has the same trust (webpki roots,
/// or the kubeconfig CA) and client identity as the reqwest builder would use,
/// with [`FixedNameVerifier`].
fn preconfigured_tls_config(
    name: Option<rustls::pki_types::ServerName<'static>>,
    insecure: bool,
    ca_pem: Option<&[u8]>,
    identity: Option<&ClientIdentity>,
    client_cert: Option<Arc<dyn rustls::client::ResolvesClientCert>>,
) -> Result<rustls::ClientConfig> {
    use rustls::pki_types::pem::PemObject;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier: Arc<dyn rustls::client::danger::ServerCertVerifier> = if insecure {
        // The CA is not even parsed, as in the non-override path.
        Arc::new(AcceptAnyVerifier(provider.clone()))
    } else {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(ca) = ca_pem {
            for cert in rustls::pki_types::CertificateDer::pem_slice_iter(ca) {
                roots
                    .add(cert.context("parsing kubeconfig CA certificate")?)
                    .context("adding kubeconfig CA certificate")?;
            }
        }
        let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .context("building the server certificate verifier")?;
        match name.clone() {
            Some(name) => Arc::new(FixedNameVerifier { inner, name }),
            None => inner,
        }
    };
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let mut cfg = match (client_cert, identity) {
        (Some(resolver), _) => builder.with_client_cert_resolver(resolver),
        (None, Some(id)) => {
            let certs = rustls::pki_types::CertificateDer::pem_slice_iter(&id.pem)
                .collect::<Result<Vec<_>, _>>()
                .context("parsing client certificate")?;
            let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(&id.pem)
                .context("parsing client key")?;
            builder
                .with_client_auth_cert(certs, key)
                .context("building client identity")?
        }
        (None, None) => builder.with_no_client_auth(),
    };
    // Go sends no SNI when `ServerName` is an IP; the URL host (possibly a DNS
    // name) must not leak into the ClientHello.
    cfg.enable_sni = name.is_none();
    // `TLSConfigFor` sets no `ClientSessionCache`, so Go never resumes. A
    // resumed session would keep the old certificate and ask for none.
    cfg.resumption = rustls::client::Resumption::disabled();
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(cfg)
}

/// DNS for the `tls-server-name` override name: it resolves the *configured*
/// server host on every dial, returning all of its addresses, as Go's dialer
/// does for the unmodified URL host (net/http Transport dial -> net.Dialer
/// tries each address). Nothing is pinned at construction, so DNS changes are
/// picked up and a dead first address falls through to the next.
struct OriginalHostResolver {
    /// The override name the URL host was rewritten to.
    name: String,
    /// The configured server host to actually resolve and dial.
    host: String,
    port: u16,
}

impl reqwest::dns::Resolve for OriginalHostResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let target = if name.as_str() == self.name {
            self.host.clone()
        } else {
            name.as_str().to_string()
        };
        let port = self.port;
        Box::pin(async move {
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((target.as_str(), port))
                .await?
                .collect();
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Runs every `dynamicClientCert.run`: upstream starts it as its own
/// goroutine (transport/cache.go), whoever builds the transport.
static ROTATION_RUNTIME: std::sync::LazyLock<std::io::Result<tokio::runtime::Runtime>> =
    std::sync::LazyLock::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("cert-rotation")
            .enable_time()
            .build()
    });

/// The state of a rotating file client certificate (`dynamicClientCert`,
/// transport/cert_rotation.go).
struct CertRotation {
    rotator: Arc<crate::cert_rotation::ClientCertRotator<CertReload>>,
    /// Signalled on rotation (`connDialer.CloseAll`).
    rotated: tokio::sync::watch::Sender<()>,
    /// The clients presenting the certificate, dropped on rotation to close
    /// their idle connections. Weak: they hold this through their TLS config.
    clients: std::sync::Weak<std::sync::Mutex<Option<ExecIdentityClients>>>,
    /// `dynamicClientCert.run`.
    task: std::sync::OnceLock<tokio::task::AbortHandle>,
}

impl Drop for CertRotation {
    fn drop(&mut self) {
        if let Some(task) = self.task.get() {
            task.abort();
        }
    }
}

type CertReload = Box<dyn Fn() -> Result<crate::cert_rotation::CertKeyPair> + Send + Sync>;

impl CertRotation {
    /// Close every connection
    /// (`connDialer.CloseAll`). `ApiClient::client` and `stream_client` hold
    /// none: while rotating, `with_exec_creds_on` moves every request onto
    /// `clients`, so dropping those empties every pool.
    fn rotate(&self) {
        if let Some(clients) = self.clients.upgrade() {
            clients.lock().unwrap().take();
        }
        self.rotated.send_replace(());
    }
}

impl std::fmt::Debug for CertRotation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CertRotation")
    }
}

/// `dynamicClientCert.GetClientCertificate`: the certificate is loaded (cached
/// for a second) and compared on every handshake.
#[derive(Debug)]
struct RotatingCert(Arc<CertRotation>);

impl rustls::client::ResolvesClientCert for RotatingCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        let loaded = self
            .0
            .rotator
            .load_client_cert()
            .and_then(|(cert, rotated)| {
                if rotated {
                    self.0.rotate();
                }
                cert.certified_key()
            });
        match loaded {
            Ok(key) => Some(Arc::new(key)),
            Err(e) => {
                tracing::error!("Loading client cert failed: {e:#}");
                let failed = Arc::new(FailedCert(format!("{e:#}")));
                // rustls signs whatever the chain holds, which fails the
                // handshake. The chain is not empty all the same: an empty one
                // is a valid anonymous reply, this one no server can accept.
                let unusable = vec![rustls::pki_types::CertificateDer::from(vec![0])];
                Some(Arc::new(rustls::sign::CertifiedKey::new(unusable, failed)))
            }
        }
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// A certificate that failed to load. Go fails the handshake with
/// `GetClientCertificate`'s error, while rustls goes on without a certificate
/// when `resolve` returns none, so this one fails to sign.
#[derive(Debug, Clone)]
struct FailedCert(String);

impl rustls::sign::SigningKey for FailedCert {
    fn choose_scheme(
        &self,
        offered: &[rustls::SignatureScheme],
    ) -> Option<Box<dyn rustls::sign::Signer>> {
        let scheme = *offered.first()?;
        Some(Box::new(FailedSigner(self.clone(), scheme)))
    }

    fn algorithm(&self) -> rustls::SignatureAlgorithm {
        rustls::SignatureAlgorithm::Unknown(0)
    }
}

#[derive(Debug)]
struct FailedSigner(FailedCert, rustls::SignatureScheme);

impl rustls::sign::Signer for FailedSigner {
    fn sign(&self, _message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        Err(rustls::Error::General(self.0 .0.clone()))
    }

    fn scheme(&self) -> rustls::SignatureScheme {
        self.1
    }
}

/// What Go reports for a connection `CloseAll` closed.
const CONNECTION_CLOSED: &str = "use of closed network connection";

/// Whether `e` is the reading of a body [`CONNECTION_CLOSED`] ended.
pub(crate) fn is_closed_connection(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source()).any(|e| e.to_string() == CONNECTION_CLOSED)
}

/// `response`, reading its body failing with `reason` once `cancel`
/// resolves.
fn fail_body_on(
    response: reqwest::Response,
    cancel: impl std::future::Future<Output = ()> + Send + 'static,
    reason: &'static str,
) -> Result<reqwest::Response> {
    let head = response_head(&response);
    let chunks = Box::pin(response.bytes_stream());
    let state = Some((chunks, Box::pin(cancel)));
    let body = futures::stream::unfold(state, move |state| async move {
        let (mut chunks, mut cancel) = state?;
        tokio::select! {
            biased;
            () = &mut cancel => Some((Err(std::io::Error::other(reason)), None)),
            chunk = chunks.next() => {
                let chunk = chunk?.map_err(std::io::Error::other);
                Some((chunk, Some((chunks, cancel))))
            }
        }
    });
    Ok(head.body(reqwest::Body::wrap_stream(body))?.into())
}

/// Resolves at the rotation `rx` has not seen yet.
async fn rotation(mut rx: tokio::sync::watch::Receiver<()>) {
    if rx.changed().await.is_err() {
        std::future::pending().await
    }
}

fn identity_pem(cert: &[u8], key: &[u8]) -> String {
    let mut pem = String::from_utf8_lossy(cert).into_owned();
    if !pem.ends_with('\n') {
        pem.push('\n');
    }
    pem.push_str(&String::from_utf8_lossy(key));
    pem
}

/// CRUD and stream clients presenting one exec-provided client certificate.
/// Replacing them on rotation drops the old connection pools, which is
/// `connTracker.CloseAll()` on a rotated certificate (exec.go:326-331).
struct ExecIdentityClients {
    /// Certificate chain followed by key, PEM: the identity they present.
    identity_pem: String,
    /// The `(request, stream)` timeouts the clients below were built with. The
    /// slot is shared by `for_controller` clones, whose timeouts may differ, so
    /// it is rebuilt when they do (otherwise the first populator would decide).
    timeouts: (Option<std::time::Duration>, Option<std::time::Duration>),
    client: Client,
    stream_client: Client,
    /// HTTP/1.1-only, no total timeout: the websocket upgrade connection
    /// (`websocket.RoundTripperFor` builds its own `tls.Config` from the same
    /// `GetCertHolder`, so the plugin's certificate is presented there too).
    upgrade_client: Client,
}

/// Which of the clients a request is sent on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ClientKind {
    Crud,
    Stream,
    Upgrade,
}

/// A reqwest client: `with_tls`'s connect timeout and keepalive, the trust
/// settings, an optional client identity and, for CRUD, a total timeout.
/// What `Client.do` reads of a redirect response before dropping it, so that
/// its connection can be reused (`maxBodySlurpSize`).
async fn slurp(mut response: reqwest::Response) {
    const MAX: u64 = 2 << 10;
    if response.content_length().is_some_and(|l| l > MAX) {
        return;
    }
    let mut read = 0;
    while read < MAX {
        match response.chunk().await {
            Ok(Some(chunk)) => read += chunk.len() as u64,
            _ => return,
        }
    }
}

fn build_reqwest_client(
    tls: &BaseTls,
    identity: Option<&ClientIdentity>,
    total_timeout: Option<std::time::Duration>,
) -> Result<Client> {
    build_reqwest_client_with(tls, identity, total_timeout, false, DIALER)
}

/// How a client's connections are dialled.
#[derive(Clone, Copy)]
struct Dialer {
    connect_timeout: std::time::Duration,
    /// `None` sends no keepalive probes.
    keepalive: Option<std::time::Duration>,
}

/// The dialer of every client but a proxy's upgrade transport.
const DIALER: Dialer = Dialer {
    connect_timeout: std::time::Duration::from_secs(15),
    keepalive: Some(std::time::Duration::from_secs(60)),
};

/// [`build_reqwest_client`], optionally HTTP/1.1 only (no ALPN `h2`): a
/// websocket upgrade cannot be carried over HTTP/2.
fn build_reqwest_client_with(
    tls: &BaseTls,
    identity: Option<&ClientIdentity>,
    total_timeout: Option<std::time::Duration>,
    http1_only: bool,
    dialer: Dialer,
) -> Result<Client> {
    let mut builder = Client::builder()
        .connect_timeout(dialer.connect_timeout)
        .tcp_keepalive(dialer.keepalive)
        .tcp_keepalive_interval(dialer.keepalive);
    if let Some(t) = &tls.tunnel {
        *t.identity.lock().unwrap_or_else(|e| e.into_inner()) = identity.cloned();
        builder =
            builder.proxy(reqwest::Proxy::all(t.tunnel.url()).context("invalid proxy tunnel URL")?);
    } else if tls.pinned.is_some() {
        // No proxy applies to the configured server: reqwest must not look
        // one up for the override name the URL now carries.
        builder = builder.no_proxy();
    } else if let Some(proxy) = &tls.proxy {
        // `http.ProxyURL`: replaces the environment's proxies, `NO_PROXY`
        // included.
        builder = builder.proxy(reqwest::Proxy::all(proxy.clone()).context("invalid proxy-url")?);
    } else if tls.env_proxy.is_empty() {
        builder = builder.no_proxy();
    } else {
        let env = tls.env_proxy.clone();
        // Go asks for a proxy per request, so a redirect onto a refused
        // combination fails too; the proxy callback cannot report that.
        let redirects = env.clone();
        builder = builder.redirect(reqwest::redirect::Policy::custom(
            move |attempt| match redirects.proxy_for(attempt.url()) {
                Err(refused) => attempt.error(refused),
                Ok(_) => reqwest::redirect::Policy::default().redirect(attempt),
            },
        ));
        builder = builder.proxy(reqwest::Proxy::custom(move |url| {
            env.proxy_for(url).ok().flatten()
        }));
    }
    if tls
        .manual_redirects
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        builder = builder.redirect(reqwest::redirect::Policy::none());
    }
    let preconfigured = tls.verify_name.is_some() || tls.client_cert.is_some();
    if preconfigured {
        let mut config = preconfigured_tls_config(
            tls.verify_name.clone(),
            tls.insecure_skip_tls_verify,
            tls.ca_pem.as_deref(),
            identity,
            tls.client_cert.clone(),
        )?;
        if tls.verify_name.is_none() && !http1_only && tls.pinned.is_none() {
            config.alpn_protocols.insert(0, b"h2".to_vec());
        }
        builder = builder.use_preconfigured_tls(config);
    } else if tls.insecure_skip_tls_verify {
        builder = builder.danger_accept_invalid_certs(true);
    } else if let Some(ref ca) = tls.ca_pem {
        let cert = reqwest::Certificate::from_pem(ca)
            .context("parsing kubeconfig CA certificate (certificate-authority-data)")?;
        builder = builder.add_root_certificate(cert);
    }
    // The IP-override rustls config above already carries the identity.
    if let Some(id) = identity.filter(|_| !preconfigured) {
        builder = builder.identity(id.id.clone());
    }
    if let Some(t) = total_timeout {
        builder = builder.timeout(t);
    }
    // Go's http.Transport requests and transparently decodes gzip unless
    // `DisableCompression` is set (client-go rest/transport.go
    // `TransportConfig` -> transport/transport.go `New`:
    // `DisableCompression: config.DisableCompression`). reqwest's `gzip`
    // feature does the same by default; `no_gzip` is the opt-out. Only a
    // dedicated (custom-TLS) transport honours it: see `has_custom_tls_config`.
    if tls.disable_compression && tls.has_custom_tls_config(identity) {
        builder = builder.no_gzip();
    }
    if let Some(resolver) = &tls.pinned {
        // The URL host is the override name, so HTTP/2's `:authority` (taken
        // from the URL, not the `Host` header) would be wrong. HTTP/1.1 only:
        // no ALPN h2, and the `Host` header keeps the original authority.
        builder = builder.dns_resolver(resolver.clone()).http1_only();
    }
    if http1_only {
        builder = builder.http1_only();
    }
    builder.build().context("Failed to build HTTP client")
}

#[derive(Debug)]
pub enum GetError {
    /// HTTP 404. Carries the typed `StatusError` client-go hands back
    /// (rest/request.go:1489-1511 `Result.Error()`): the body's `Status` when
    /// it decodes as a `Failure`, else the `NewGenericServerResponse` error
    /// (apimachinery errors.go:437-493). Query with `api_status::is_not_found`.
    NotFound(crate::api_status::ApiStatusError),
    Other(anyhow::Error),
}

impl std::fmt::Display for GetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GetError::NotFound(_) => write!(f, "Resource not found"),
            GetError::Other(e) => write!(f, "{}", e),
        }
    }
}

impl std::error::Error for GetError {}

/// Format a non-2xx HTTP response into a readable error.
///
/// The Kubernetes API server returns a `Status` object on failures, e.g.
/// `{"kind":"Status","status":"Failure","reason":"AlreadyExists","message":"...","code":409}`.
/// When the body parses as such, surface a clean upstream-`kubectl`-style
/// message: `Error from server (AlreadyExists): <message>`. Otherwise fall
/// back to the raw status + body text.
///
/// The error is a typed [`crate::api_status::ApiStatusError`] carrying the
/// `Status` code + reason (client-go `StatusError`): the body's Status wins
/// when it is a `Failure` Status (rest/request.go:1489-1511), otherwise the
/// reason is derived from the HTTP code (`NewGenericServerResponse`,
/// apimachinery errors.go:437-493).
fn response_head(response: &reqwest::Response) -> http::response::Builder {
    use reqwest::ResponseBuilderExt;
    let mut head = http::Response::builder()
        .status(response.status())
        .version(response.version())
        .url(response.url().clone());
    if let Some(headers) = head.headers_mut() {
        *headers = response.headers().clone();
    }
    head
}

/// The `ContentLength` `request` reports to `RequestSize`
/// (rest/request.go:1088-1093): 0 without a body, unknown for an empty one.
fn request_size(request: &reqwest::RequestBuilder) -> Option<usize> {
    let request = request.try_clone()?.build().ok()?;
    match request.body() {
        None => Some(0),
        Some(body) => body.as_bytes().map(<[u8]>::len).filter(|n| *n > 0),
    }
}

/// `retryAfterSeconds` (rest/request.go:1378-1385): the integer value of the
/// `Retry-After` header, 0 when absent or not an integer.
fn retry_after_seconds(response: &reqwest::Response) -> i32 {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.parse::<i32>().ok())
        .unwrap_or(0)
}

/// What a failed response contributes besides its body: `Retry-After` and
/// whether it is a text response (`isTextResponse`, rest/request.go:1364-1374).
#[derive(Clone)]
struct ErrorMeta {
    retry_after: i32,
    text_response: bool,
    /// Whether `Negotiator.Decoder` yields a decoder for the response's media
    /// type (`transformResponse`, rest/request.go): only then does
    /// `Result.Error` try to decode a `Status` from the body.
    status_decoder: Option<StatusDecoder>,
    /// `mime.ParseMediaType` failure on a non-empty `Content-Type`:
    /// `transformResponse` returns `NewInternalError(err)`.
    content_type_error: Option<&'static str>,
    /// `Request.resource` / `Request.resourceName` plus the content config's
    /// group, parsed from the request path (see [`request_target`]).
    target: RequestTarget,
}

/// The negotiated decoders this client can run on a `Status` body
/// (`Negotiator.Decoder`: JSON, YAML and protobuf serializers).
#[derive(Clone, Copy, PartialEq, Debug)]
enum StatusDecoder {
    Json,
    Yaml,
    Protobuf,
}

/// The `qualifiedResource` and `name` that `newUnstructuredResponseError`
/// (rest/request.go:1347-1356) hands to `NewGenericServerResponse`.
#[derive(Clone, Default, PartialEq, Debug)]
struct RequestTarget {
    group: String,
    resource: String,
    name: String,
}

impl RequestTarget {
    /// `GroupResource.String()` (schema/group_resource.go): `resource` or
    /// `resource.group`.
    fn qualified_resource(&self) -> String {
        if self.group.is_empty() {
            self.resource.clone()
        } else {
            format!("{}.{}", self.resource, self.group)
        }
    }
}

/// Recover what `Request.Resource(..).Name(..)` carried from the URL path
/// (`/api/v1/...` or `/apis/<group>/<version>/...`, an optional
/// `namespaces/<ns>/` prefix, then `<resource>[/<name>[/<subresource>]]`).
/// Paths that are not an API resource path yield an empty target, as a request
/// with no `Resource()` does (`len(r.resource) == 0`).
fn request_target(path: &str) -> RequestTarget {
    let segs: Vec<&str> = path.trim_matches('/').split('/').collect();
    let (group, rest) = match segs.as_slice() {
        ["api", _version, rest @ ..] => (String::new(), rest),
        ["apis", group, _version, rest @ ..] => ((*group).to_string(), rest),
        _ => return RequestTarget::default(),
    };
    // `namespaces/<ns>/<resource>`; but `namespaces/<ns>[/status|finalize]`
    // is the Namespace object itself.
    let rest = match rest {
        ["namespaces", _ns, sub, ..] if !matches!(*sub, "status" | "finalize") => &rest[2..],
        _ => rest,
    };
    match rest {
        [] | [""] => RequestTarget::default(),
        [resource, tail @ ..] => RequestTarget {
            group,
            resource: (*resource).to_string(),
            name: tail.first().map(|n| (*n).to_string()).unwrap_or_default(),
        },
    }
}

impl From<i32> for ErrorMeta {
    /// A response without a `Content-Type` is a text response.
    fn from(retry_after: i32) -> Self {
        Self {
            retry_after,
            text_response: true,
            status_decoder: Some(StatusDecoder::Json),
            content_type_error: None,
            target: RequestTarget::default(),
        }
    }
}

/// `isTextResponse`: no `Content-Type`, or a `text/*` media type. The decoder of
/// a `Status` body follows `configured` when the response names no type.
fn error_meta(
    response: &reqwest::Response,
    configured: &crate::content::ContentConfig,
) -> ErrorMeta {
    let text_response = match response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
    {
        None => response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .is_none(),
        Some("") => true,
        Some(ct) => parse_media_type(ct)
            .ok()
            .is_some_and(|m| m.starts_with("text/")),
    };
    // `transformResponse` (rest/request.go:1210-1219): an empty `Content-Type`
    // falls back to the configured `ContentType`; `ParseMediaType` failing is
    // an internal error, and the negotiator knows JSON, YAML and protobuf.
    // CBOR bodies take the generic path.
    let ct = crate::content::response_content_type(response)
        .filter(|ct| !ct.is_empty())
        .unwrap_or_else(|| configured.effective_content_type().to_string());
    let (status_decoder, content_type_error) = match parse_media_type(&ct) {
        Err(e) => (None, Some(e)),
        Ok(m) if m == "application/json" => (Some(StatusDecoder::Json), None),
        Ok(m) if m == "application/yaml" => (Some(StatusDecoder::Yaml), None),
        Ok(m) if m == crate::content::PROTOBUF => (Some(StatusDecoder::Protobuf), None),
        Ok(_) => (None, None),
    };
    ErrorMeta {
        retry_after: retry_after_seconds(response),
        text_response,
        status_decoder,
        content_type_error,
        target: request_target(response.url().path()),
    }
}

/// `mime.ErrInvalidMediaParameter`: the media type itself is well formed.
pub(crate) const INVALID_MEDIA_PARAMETER: &str = "mime: invalid media parameter";

/// `mime.ParseMediaType` (Go `mime/mediatype.go`), as `isTextResponse`
/// (rest/request.go:1363-1374), `transformResponse` and `newStreamWatcher` use
/// it: the lower-cased media type, or an error
/// where Go returns one (malformed type or parameter, duplicate
/// parameter). RFC 2231 continuation/charset decoding is not performed; it
/// cannot change whether the media type parses, bar a duplicate name.
pub(crate) fn parse_media_type(v: &str) -> Result<String, &'static str> {
    fn is_space(c: char) -> bool {
        c.is_whitespace()
    }
    fn is_tspecial(c: char) -> bool {
        "()<>@,;:\\\"/[]?=".contains(c)
    }
    fn is_token_char(c: char) -> bool {
        c > ' ' && c < '\u{7f}' && !is_tspecial(c)
    }
    fn consume_token(v: &str) -> (&str, &str) {
        let end = v.find(|c: char| !is_token_char(c)).unwrap_or(v.len());
        v.split_at(end)
    }
    fn consume_value(v: &str) -> (Option<String>, &str) {
        if v.is_empty() {
            return (None, v);
        }
        if !v.starts_with('"') {
            let (t, rest) = consume_token(v);
            return (Some(t.to_string()), rest);
        }
        let mut buf = String::new();
        let mut chars = v.char_indices().skip(1).peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '"' => return (Some(buf), &v[i + 1..]),
                // A backslash escapes only a tspecial; before anything else it
                // is literal (the MSIE case in `consumeValue`).
                '\\' => match chars.next_if(|&(_, n)| is_tspecial(n)) {
                    Some((_, n)) => buf.push(n),
                    None => buf.push(c),
                },
                '\r' | '\n' => return (None, v),
                _ => buf.push(c),
            }
        }
        (None, v)
    }
    // `consumeMediaParam`: `(key, rest)`; `None` key on a malformed parameter.
    fn consume_param(orig: &str) -> (Option<(String, String)>, &str) {
        let v = orig.trim_start_matches(is_space);
        let Some(v) = v.strip_prefix(';') else {
            return (None, orig);
        };
        let v = v.trim_start_matches(is_space);
        let (param, v) = consume_token(v);
        if param.is_empty() {
            return (None, orig);
        }
        let v = v.trim_start_matches(is_space);
        let Some(v) = v.strip_prefix('=') else {
            return (None, orig);
        };
        let v = v.trim_start_matches(is_space);
        let (value, rest) = consume_value(v);
        match value {
            Some(val) if !(val.is_empty() && rest == v) => {
                (Some((param.to_ascii_lowercase(), val)), rest)
            }
            _ => (None, orig),
        }
    }
    let end = v.find(';').unwrap_or(v.len());
    let (base, mut rest) = v.split_at(end);
    // `checkMediaTypeDisposition`.
    let base = base.trim_matches(is_space);
    let (typ, after) = consume_token(base);
    if typ.is_empty() {
        return Err("mime: no media type");
    }
    if !after.is_empty() {
        let sub = after
            .strip_prefix('/')
            .ok_or("mime: expected slash after first token")?;
        let (subtype, trailing) = consume_token(sub);
        if subtype.is_empty() {
            return Err("mime: expected token after slash");
        }
        if !trailing.is_empty() {
            return Err("mime: unexpected content after media subtype");
        }
    }
    let mut seen = std::collections::HashMap::new();
    while !rest.is_empty() {
        rest = rest.trim_start_matches(is_space);
        if rest.is_empty() {
            break;
        }
        let (key, after) = consume_param(rest);
        match key {
            None => {
                // "Ignore trailing semicolons."
                if after.trim_matches(is_space) == ";" {
                    break;
                }
                return Err(INVALID_MEDIA_PARAMETER);
            }
            Some((k, val)) => {
                // "Duplicate parameter names are incorrect, but we allow them
                // if they are equal." (mediatype.go:178-181)
                if seen.get(&k).is_some_and(|prev| *prev != val) {
                    return Err("mime: duplicate parameter name");
                }
                seen.insert(k, val);
            }
        }
        rest = after;
    }
    Ok(base.to_ascii_lowercase())
}

/// `errors.NewInternalError(err)` (errors.go:387-397) for a `Content-Type` that
/// `mime.ParseMediaType` rejects (`transformResponse`, rest/request.go).
pub(crate) fn content_type_internal_error(e: &str) -> anyhow::Error {
    anyhow::Error::new(crate::api_status::ApiStatusError {
        code: 500,
        reason: "InternalError".to_string(),
        message: format!("Error from server (InternalError): Internal error occurred: {e}"),
        retry_after_seconds: Some(0),
        causes: vec![String::new()],
        cause_messages: vec![e.to_string()],
        details: None,
    })
}

/// `StandardErrorMessage` for an `APIStatus` (kubectl cmd/util/helpers.go:
/// 251-258): `Unauthorized` gets its own text, then `Error from server
/// (<reason>): <msg>`, then `Error from server: <msg>` with no reason.
fn standard_error_message(reason: &str, message: &str) -> String {
    match reason {
        "Unauthorized" => format!("error: You must be logged in to the server ({message})"),
        "" => format!("Error from server: {message}"),
        reason => format!("Error from server ({reason}): {message}"),
    }
}

/// `maxUnstructuredResponseTextBytes` (rest/request.go:1306).
const MAX_UNSTRUCTURED_RESPONSE_TEXT_BYTES: usize = 2048;

/// The raw failure body (`io.ReadAll(resp.Body)`, rest/request.go): bytes, not
/// charset-decoded text; `format_status_error` caps and converts them.
async fn error_body(response: reqwest::Response) -> Vec<u8> {
    response
        .bytes()
        .await
        .map(|b| b.to_vec())
        .unwrap_or_default()
}

fn format_status_error(
    status: reqwest::StatusCode,
    verb: &reqwest::Method,
    body: impl AsRef<[u8]>,
    meta: impl Into<ErrorMeta>,
) -> anyhow::Error {
    let body = body.as_ref();
    use crate::api_status::{generic_message_for_code, generic_reason_for_code, ApiStatusError};
    let ErrorMeta {
        retry_after,
        text_response,
        status_decoder,
        content_type_error,
        target,
    } = meta.into();
    // `NewInternalError(err)` (errors.go:387-397) for an unparseable
    // `Content-Type` (rest/request.go `transformResponse`).
    if let Some(e) = content_type_error {
        return content_type_internal_error(e);
    }
    let decoded = match status_decoder {
        Some(StatusDecoder::Json) => serde_json::from_slice::<serde_json::Value>(body).ok(),
        Some(StatusDecoder::Yaml) => serde_yaml::from_slice::<serde_json::Value>(body).ok(),
        Some(StatusDecoder::Protobuf) => crate::content::decode_protobuf_object(body)
            .ok()
            .and_then(|json| serde_json::from_slice::<serde_json::Value>(&json).ok()),
        None => None,
    };
    if let Some(v) = decoded {
        if v.get("kind").and_then(|k| k.as_str()) == Some("Status")
            && v.get("status").and_then(|s| s.as_str()) == Some("Failure")
        {
            let reason = v.get("reason").and_then(|r| r.as_str()).unwrap_or("");
            let message = v
                .get("message")
                .and_then(|m| m.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());
            let code = v
                .get("code")
                .and_then(|c| c.as_u64())
                .and_then(|c| u16::try_from(c).ok())
                .unwrap_or(0);
            let text = standard_error_message(reason, &message);
            let (causes, cause_messages) = crate::api_status::parse_causes(&v);
            return anyhow::Error::new(ApiStatusError {
                code,
                reason: reason.to_string(),
                message: text,
                // `Status.Details.RetryAfterSeconds`; `None` when the body
                // carried no `details`.
                retry_after_seconds: v.get("details").map(|d| {
                    d.get("retryAfterSeconds")
                        .and_then(|r| r.as_i64())
                        .and_then(|r| i32::try_from(r).ok())
                        .unwrap_or(0)
                }),
                // `Status.Details.Causes[].Type` (JSON `reason`) and message.
                causes,
                cause_messages,
                details: crate::api_status::parse_details(&v),
            });
        }
    }
    // `newUnstructuredResponseError` (rest/request.go:1337-1362): the body is
    // capped, and is the server message only for a text response.
    let server_message = if text_response {
        // `string(body[:2048])`: Go converts raw bytes, invalid UTF-8 becomes
        // U+FFFD on use; the cap applies to the bytes, not to decoded text.
        let end = body.len().min(MAX_UNSTRUCTURED_RESPONSE_TEXT_BYTES);
        String::from_utf8_lossy(&body[..end]).trim().to_string()
    } else {
        "unknown".to_string()
    };
    let reason = generic_reason_for_code(status.as_u16(), verb.as_str());
    let mut message = generic_message_for_code(status.as_u16(), &server_message);
    // errors.go:495-499: ` (<verb> <resource>[ <name>])` once a resource is known.
    let verb_lower = verb.as_str().to_ascii_lowercase();
    if !target.resource.is_empty() {
        let qualified = target.qualified_resource();
        message = if target.name.is_empty() {
            format!("{message} ({verb_lower} {qualified})")
        } else {
            format!("{message} ({verb_lower} {qualified} {})", target.name)
        };
    }
    anyhow::Error::new(ApiStatusError {
        code: status.as_u16(),
        reason: reason.to_string(),
        // `StandardErrorMessage` (kubectl cmd/util/helpers.go:254-257).
        message: standard_error_message(reason, &message),
        // `NewGenericServerResponse` always sets Details, carrying the
        // `Retry-After` header (errors.go:511-523, request.go:1245-1246).
        retry_after_seconds: Some(retry_after),
        // `isUnexpectedResponse`: the `UnexpectedServerResponse` cause.
        causes: vec!["UnexpectedServerResponse".to_string()],
        cause_messages: vec![server_message],
        details: (!target.resource.is_empty()).then(|| {
            std::sync::Arc::new(crate::api_status::StatusDetails {
                kind: target.resource.clone(),
                name: target.name.clone(),
                cause_fields: Vec::new(),
            })
        }),
    })
}

/// Per-client transport settings of `rest.Config` that `with_tls` does not cover.
#[derive(Debug, Clone, Default)]
pub struct TransportOptions {
    /// `TLSClientConfig.ServerName`.
    pub tls_server_name: Option<String>,
    /// `Config.DisableCompression`.
    pub disable_compression: bool,
    /// The kubeconfig `cluster.proxy-url`, which becomes `Config.Proxy`
    /// (client-go tools/clientcmd/client_config.go:198-204). Unset or empty
    /// leaves the proxy to the environment.
    pub proxy_url: Option<String>,
}

/// `parseProxyURL` (client-go tools/clientcmd/helpers.go:38-50). `socks5` is
/// returned as reqwest's `socks5h`: Go's SOCKS5 dialer leaves resolving the
/// server name to the proxy.
fn parse_proxy_url(proxy_url: &str) -> Result<reqwest::Url> {
    let unsupported = |scheme: &str| {
        anyhow::anyhow!("unsupported scheme {scheme:?}, must be http, https, or socks5")
    };
    let mut url = match reqwest::Url::parse(proxy_url) {
        Ok(url) => url,
        Err(url::ParseError::RelativeUrlWithoutBase) => return Err(unsupported("")),
        Err(_) => anyhow::bail!("could not parse: {proxy_url}"),
    };
    match url.scheme() {
        "http" | "https" => {}
        "socks5" => url
            .set_scheme("socks5h")
            .map_err(|()| anyhow::anyhow!("could not parse: {proxy_url}"))?,
        other => return Err(unsupported(other)),
    }
    Ok(url)
}

impl ApiClient {
    /// Ergonomic constructor without a CA (system trust store / insecure).
    /// Used widely by tests; production wiring uses [`Self::with_tls`].
    pub fn new(
        base_url: &str,
        insecure_skip_tls_verify: bool,
        token: Option<String>,
    ) -> Result<Self> {
        Self::with_tls(base_url, insecure_skip_tls_verify, None, None, None, token)
    }

    /// Build a client from a resolved [`crate::config::ClientConfig`]
    /// (kubeconfig- or in-cluster-sourced), reusing the [`Self::with_tls`]
    /// CA/token path.
    pub fn from_config(config: &crate::config::ClientConfig) -> Result<Self> {
        let client = Self::with_tls(
            &config.base_url,
            config.insecure_skip_tls_verify,
            config.ca_pem.as_ref().map(|pem| pem.as_bytes().to_vec()),
            config
                .client_cert_pem
                .as_ref()
                .map(|pem| pem.as_bytes().to_vec()),
            config
                .client_key_pem
                .as_ref()
                .map(|pem| pem.as_bytes().to_vec()),
            config.token.clone(),
        )?;
        match &config.bearer_token_file {
            Some(f) => client.with_bearer_token_file(f),
            None => Ok(client),
        }
    }

    /// Build a client, optionally trusting a kubeconfig-supplied CA certificate
    /// and presenting a client certificate for mTLS auth (#1578).
    ///
    /// TLS settings, as upstream `TLSConfigFor`:
    ///   1. `insecure_skip_tls_verify` — accept any cert. Giving a CA as well
    ///      is an error.
    ///   2. `ca_pem` present — verify against that CA (added to the default
    ///      roots), which is how we trust the api-server's self-signed cert.
    ///   3. neither — verify against the system roots only.
    ///
    /// When both `client_cert_pem` and `client_key_pem` are present, they are
    /// concatenated (cert then key) and installed as a rustls `Identity` so the
    /// client authenticates via mTLS. This mirrors upstream client-go, which
    /// builds the identity from the cert+key DATA pair
    /// (`transport.go`: `tls.X509KeyPair(c.TLS.CertData, c.TLS.KeyData)`).
    /// Supplying exactly one of the two is a misconfiguration and errors, per
    /// upstream's pair guard (`config.go` `HasCertAuth`: both cert AND key).
    pub fn with_tls(
        base_url: &str,
        insecure_skip_tls_verify: bool,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        token: Option<String>,
    ) -> Result<Self> {
        Self::with_tls_server_name(
            base_url,
            insecure_skip_tls_verify,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            token,
            None,
        )
    }

    /// [`Self::with_tls`] with a `tls-server-name` override
    /// (`rest.TLSClientConfig.ServerName`, client-go rest/config.go; kubeconfig
    /// `cluster.tls-server-name`; kubectl `--tls-server-name`). client-go sets
    /// `tls.Config.ServerName` (transport/transport.go `TLSConfigFor`), which is
    /// both the SNI and the name the server certificate is verified against,
    /// while the request URL and `Host` stay the configured server's.
    ///
    /// reqwest cannot set that name independently of the URL host, so the URL
    /// host becomes `server_name`, a custom resolver maps that name back to the
    /// original host and returns all of its addresses on every dial (like Go's
    /// dialer; no address is pinned at construction) and the original
    /// authority is sent as the `Host` header. When a proxy applies to the
    /// original URL, [`crate::proxy_tunnel`] takes the resolver's place, so the
    /// proxy is still asked for the configured server. HTTP/2 takes `:authority` from
    /// the URL, so these clients speak HTTP/1.1 only (see
    /// `build_reqwest_client`): the one difference from Go, which negotiates h2.
    /// An empty `server_name` is "unset", as upstream.
    #[allow(clippy::too_many_arguments)]
    pub fn with_tls_server_name(
        base_url: &str,
        insecure_skip_tls_verify: bool,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        token: Option<String>,
        tls_server_name: Option<&str>,
    ) -> Result<Self> {
        Self::with_transport_options(
            base_url,
            insecure_skip_tls_verify,
            ca_pem,
            client_cert_pem,
            client_key_pem,
            token,
            &TransportOptions {
                tls_server_name: tls_server_name.map(str::to_string),
                disable_compression: false,
                proxy_url: None,
            },
        )
    }

    /// [`Self::with_tls_server_name`] plus `rest.Config.DisableCompression`
    /// (kubeconfig `cluster.disable-compression`; kubectl
    /// `--disable-compression`). Without it gzip is negotiated, as Go does.
    #[allow(clippy::too_many_arguments)]
    pub fn with_transport_options(
        base_url: &str,
        insecure_skip_tls_verify: bool,
        ca_pem: Option<Vec<u8>>,
        client_cert_pem: Option<Vec<u8>>,
        client_key_pem: Option<Vec<u8>>,
        token: Option<String>,
        opts: &TransportOptions,
    ) -> Result<Self> {
        // The `init` of component-base/metrics/prometheus/restclient: the
        // series exist in any process with a client, exec plugin or not.
        crate::metrics::register_exec_plugin();
        // `TLSConfigFor` (client-go transport/transport.go:81-82): a CA and
        // the insecure flag conflict. `HasCA` (transport/config.go) is "a CA
        // is configured", so `Some` counts even when the CA file was empty.
        if insecure_skip_tls_verify && ca_pem.is_some() {
            anyhow::bail!(
                "specifying a root certificates file with the insecure flag is not allowed"
            );
        }
        let tls_server_name = opts.tls_server_name.as_deref();
        let mut pinned: Option<Arc<OriginalHostResolver>> = None;
        let mut verify_name: Option<rustls::pki_types::ServerName<'static>> = None;
        let proxy = opts
            .proxy_url
            .as_deref()
            .filter(|p| !p.is_empty())
            .map(parse_proxy_url)
            .transpose()?;
        let env_proxy = crate::env_proxy::EnvProxy::from_env();
        // Go fails every request of a refused combination.
        if let (None, Ok(url)) = (&proxy, reqwest::Url::parse(base_url)) {
            env_proxy.proxy_for(&url).map_err(anyhow::Error::msg)?;
        }
        // The real proxy and configured server of a rewritten URL.
        let mut tunnelled: Option<(crate::proxy_tunnel::Upstream, String, u16)> = None;
        let mut host_header: Option<String> = None;
        let mut base_url = base_url.to_string();
        if let Some(name) = tls_server_name.filter(|n| !n.is_empty()) {
            let mut url = reqwest::Url::parse(&base_url)
                .with_context(|| format!("parsing server URL {base_url:?}"))?;
            if let Ok(ip) = name
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
            {
                // An IP is verified against the certificate's IP SANs and sent
                // as no SNI (Go, `tls.Config.ServerName`); the URL stays on the
                // configured server (see `preconfigured_tls_config`).
                verify_name = Some(rustls::pki_types::ServerName::IpAddress(ip.into()));
            } else if url.scheme() == "https" && url.host_str() != Some(name) {
                // Go applies `ServerName` to TLS only.
                // Both proxy choices are made for the configured server.
                let chosen = match &proxy {
                    Some(p) => Some(p.clone()),
                    None => env_proxy.proxy_for(&url).map_err(anyhow::Error::msg)?,
                };
                let upstream = chosen
                    .as_ref()
                    .map(crate::proxy_tunnel::Upstream::from_url)
                    .transpose()?;
                let host = url.host_str().unwrap_or_default();
                let port = url.port_or_known_default().unwrap_or(443);
                tunnelled = upstream.map(|u| (u, host.to_string(), port));
                host_header = Some(match url.port() {
                    Some(p) => format!("{host}:{p}"),
                    None => host.to_string(),
                });
                let host_for_dial = host.to_string();
                url.set_host(Some(name))
                    .with_context(|| format!("invalid tls-server-name {name:?}"))?;
                pinned = Some(Arc::new(OriginalHostResolver {
                    // The URL's canonical (lower-cased) form: what reqwest asks
                    // the resolver for.
                    name: url.host_str().unwrap_or(name).to_string(),
                    host: host_for_dial,
                    port,
                }));
                base_url = url.as_str().trim_end_matches('/').to_string();
            }
        }
        let base_url = base_url.as_str();
        // Resolve the optional client identity up front so a cert/key mismatch
        // fails fast (and only once, not per build_client call). A client cert
        // and its key must be supplied together.
        let identity = match (client_cert_pem.as_ref(), client_key_pem.as_ref()) {
            (Some(cert), Some(key)) => {
                // reqwest/rustls wants the cert PEM followed by the key PEM in a
                // single buffer (equivalent to Go's X509KeyPair(cert, key)).
                let mut combined = cert.clone();
                if !combined.ends_with(b"\n") {
                    combined.push(b'\n');
                }
                combined.extend_from_slice(key);
                let id = ClientIdentity::from_pem(&combined)
                    .context("building client identity from client cert + key PEM (mTLS)")?;
                Some(id)
            }
            (Some(_), None) => {
                anyhow::bail!("client certificate supplied without a client key (mTLS misconfig)")
            }
            (None, Some(_)) => {
                anyhow::bail!("client key supplied without a client certificate (mTLS misconfig)")
            }
            (None, None) => None,
        };

        let tunnel = match tunnelled {
            Some((upstream, host, port)) => {
                let name = tls_server_name.unwrap_or_default();
                let name = rustls::pki_types::ServerName::try_from(name.to_string())
                    .with_context(|| format!("invalid tls-server-name {name:?}"))?;
                let spec = TunnelSpec {
                    upstream,
                    host,
                    port,
                    name,
                    insecure_skip_tls_verify,
                    ca_pem: ca_pem.clone(),
                };
                Some(Tunnelled::start(spec, identity.clone(), None)?)
            }
            None => None,
        };

        // Build a reqwest client with the shared TLS config. `total_timeout`
        // is applied only to the CRUD client — the stream client must stay open
        // for long-lived watches. Both get a connect-timeout and TCP keepalive
        // so a dead connection surfaces as an error instead of hanging forever
        // (#1165).
        let base_tls = Arc::new(BaseTls {
            insecure_skip_tls_verify,
            ca_pem,
            identity,
            verify_name,
            pinned,
            tunnel,
            disable_compression: opts.disable_compression,
            server_name_set: tls_server_name.is_some_and(|n| !n.is_empty()),
            proxy,
            env_proxy,
            manual_redirects: Default::default(),
            client_cert: None,
        });
        let build_client = |total_timeout: Option<std::time::Duration>| -> Result<Client> {
            build_reqwest_client(&base_tls, base_tls.identity.as_ref(), total_timeout)
        };

        let client = build_client(Some(DEFAULT_REQUEST_TIMEOUT))?;
        let stream_client = build_client(None)?;

        Ok(Self {
            base_url: base_url.to_string(),
            context: None,
            client,
            stream_client,
            token,
            limiter: Arc::new(RateLimiter::unlimited()),
            discovery_limiter: Arc::default(),
            backoff: Arc::from(crate::urlbackoff::read_exp_backoff_config()),
            default_user_agent: None,
            user_agent: None,
            basic_auth: None,
            extra_headers: host_header
                .map(|h| vec![("Host".to_string(), h)])
                .unwrap_or_default(),
            exec_auth: None,
            warning_handler: None,
            token_source: None,
            async_token_source: None,
            static_cert_auth: base_tls.identity.is_some(),
            base_tls,
            exec_identity: Arc::new(std::sync::Mutex::new(None)),
            cert_rotation: None,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
            stream_timeout: None,
            content: crate::content::ContentConfig::default(),
            debugger: None,
        })
    }

    /// Set this client's sustained request rate and burst, as a component's
    /// `--kube-api-qps` / `--kube-api-burst` do upstream. A non-positive `qps`
    /// disables throttling (`rest/config.go:370-381`: `if qps > 0`).
    ///
    /// Watches are never throttled regardless of this setting.
    pub fn with_rate_limit(mut self, qps: f64, burst: f64) -> Self {
        self.limiter = Arc::new(RateLimiter::new(qps, burst));
        self
    }

    /// `rest.RESTClientFor`'s reading of a config's `QPS`/`Burst`
    /// (`rest/config.go:370-381`): `QPS == 0` means `DefaultQPS` (5), `Burst == 0`
    /// means `DefaultBurst` (10), and a negative `QPS` disables throttling.
    /// Components pass `--kube-api-qps`/`--kube-api-burst` (or their
    /// `clientConnection` file fields) straight through this.
    pub fn with_client_go_rate_limit(self, qps: f64, burst: f64) -> Self {
        let qps = if qps == 0.0 { 5.0 } else { qps };
        let burst = if burst == 0.0 { 10.0 } else { burst };
        self.with_rate_limit(qps, burst)
    }

    /// This client with its rate limit multiplied: QPS by `qps_factor`, burst
    /// by `burst_factor`, on a fresh limiter. An unthrottled client stays
    /// unthrottled. Upstream scales a config the same way
    /// (`nsKubeconfig.QPS *= 20; nsKubeconfig.Burst *= 100`,
    /// `cmd/kube-controller-manager/app/core.go:646-647`).
    pub fn with_scaled_rate_limit(mut self, qps_factor: f64, burst_factor: f64) -> Self {
        let (qps, burst) = (self.limiter.qps(), self.limiter.burst());
        if qps > 0.0 {
            self.limiter = Arc::new(RateLimiter::new(qps * qps_factor, burst * burst_factor));
        }
        self
    }

    /// This client's configured burst.
    pub fn burst(&self) -> f64 {
        self.limiter.burst()
    }

    /// This client's configured sustained QPS (`<= 0` means unthrottled).
    pub fn qps(&self) -> f64 {
        self.limiter.qps()
    }

    /// True when both clients draw from the same token bucket. Lets callers
    /// (and tests) assert the per-controller independence #1863 depends on.
    pub fn shares_limiter_with(&self, other: &ApiClient) -> bool {
        Arc::ptr_eq(&self.limiter, &other.limiter)
    }

    /// A client for one controller, cloned from this skeleton.
    ///
    /// Ported from upstream's `SimpleControllerClientBuilder.Config`
    /// (`staging/src/k8s.io/controller-manager/pkg/clientbuilder/client_builder.go:40-47`):
    /// `clientConfig := *b.ClientConfig` copies the skeleton, and
    /// `RESTClientFor` then builds a FRESH token bucket for every client that
    /// does not carry its own limiter (`client-go/rest/config.go:370-381`). So
    /// "QPS = 20" means 20 per controller, never 20 shared by all of them
    /// (#1856 shared one and was reverted in #1862).
    ///
    /// The HTTP connection pools (`reqwest::Client` is an `Arc` inside) are
    /// shared, as upstream shares the transport cache; only the limiter is new,
    /// with this skeleton's QPS/burst.
    ///
    /// The clone also gets its own `User-Agent`, `restclient.AddUserAgent(
    /// &clientConfig, name)` (client_builder.go:46): the default agent with
    /// `/<name>` appended (`rest/config.go:626-630`), so the api-server's audit
    /// and request logs say which controller made a call. Without a default
    /// agent ([`Self::with_default_user_agent`]) no header is sent.
    pub fn for_controller(&self, name: &str) -> Self {
        Self {
            base_url: self.base_url.clone(),
            context: self.context.clone(),
            client: self.client.clone(),
            stream_client: self.stream_client.clone(),
            token: self.token.clone(),
            limiter: Arc::new(RateLimiter::new(self.limiter.qps(), self.limiter.burst())),
            discovery_limiter: Arc::default(),
            backoff: Arc::from(crate::urlbackoff::read_exp_backoff_config()),
            default_user_agent: self.default_user_agent.clone(),
            user_agent: self
                .default_user_agent
                .as_ref()
                .map(|default| format!("{default}/{name}")),
            basic_auth: self.basic_auth.clone(),
            extra_headers: self.extra_headers.clone(),
            exec_auth: self.exec_auth.clone(),
            warning_handler: self.warning_handler.clone(),
            token_source: self.token_source.clone(),
            async_token_source: self.async_token_source.clone(),
            base_tls: self.base_tls.clone(),
            static_cert_auth: self.static_cert_auth,
            exec_identity: self.exec_identity.clone(),
            cert_rotation: self.cert_rotation.clone(),
            request_timeout: self.request_timeout,
            stream_timeout: self.stream_timeout,
            content: self.content.clone(),
            debugger: self.debugger.clone(),
        }
    }

    /// Bind every request and watch of this client, and of the clones made from
    /// it, to the context of the component that owns it: client-go takes one on
    /// each request (`rest/request.go` `Request.Do(ctx)` / `Watch(ctx)`). Once
    /// cancelled, requests fail, and so does reading a response still in
    /// flight, watches included.
    pub fn with_context(mut self, context: ShutdownContext) -> Self {
        self.context = Some(context);
        self
    }

    /// A copy of this client with the same server and CA but none of its
    /// credentials or impersonation (`rest.AnonymousClientConfig`,
    /// rest/config.go), its own rate limiter and `User-Agent` as in
    /// [`Self::for_controller`]. The per-controller clients of
    /// `--use-service-account-credentials` start from this
    /// (`cmd/kube-controller-manager/app/controllermanager.go`
    /// `createClientBuilders`).
    pub fn anonymous_for(&self, name: &str) -> Result<Self> {
        let tls = self.base_tls.without_identity()?;
        let mut out = self.for_controller(name);
        out.client = build_reqwest_client(&tls, None, out.request_timeout)?;
        out.stream_client = build_reqwest_client(&tls, None, out.stream_timeout)?;
        out.base_tls = Arc::new(tls);
        out.token = None;
        out.token_source = None;
        out.async_token_source = None;
        out.basic_auth = None;
        out.exec_auth = None;
        out.cert_rotation = None;
        out.static_cert_auth = false;
        out.exec_identity = Arc::new(std::sync::Mutex::new(None));
        out.extra_headers
            .retain(|(k, _)| k.eq_ignore_ascii_case("Host"));
        Ok(out)
    }

    /// Authenticate with a token fetched on demand, which takes precedence
    /// over any other bearer token.
    pub fn with_async_token_source(
        mut self,
        source: Arc<dyn crate::token_source::AsyncTokenSource>,
    ) -> Self {
        self.async_token_source = Some(source);
        self
    }

    /// Set the component's default `User-Agent` and send it on every request
    /// (`SetKubernetesDefaults`, `rest/config.go:484-489`). Pass
    /// `kubernetes_rs_common::compatibility::default_kubernetes_user_agent()`.
    pub fn with_default_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        let ua = user_agent.into();
        self.user_agent = Some(ua.clone());
        self.default_user_agent = Some(ua);
        self
    }

    /// `restclient.AddUserAgent(config, name)` (`rest/config.go:626-630`): the
    /// default agent with `/<name>` appended becomes this client's
    /// `User-Agent`. Without a default agent ([`Self::with_default_user_agent`])
    /// no header is sent, as in [`Self::for_controller`].
    pub fn with_added_user_agent(mut self, name: &str) -> Self {
        self.user_agent = self
            .default_user_agent
            .as_ref()
            .map(|default| format!("{default}/{name}"));
        self
    }

    /// Send `Authorization: Basic` with every request. Errors when a bearer
    /// token is also set: `HTTPWrappersForConfig` refuses both
    /// (transport/round_trippers.go:50-51).
    pub fn with_basic_auth(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<Self> {
        if self.token.is_some() {
            anyhow::bail!("username/password or bearer token may be set, but not both");
        }
        self.basic_auth = Some((username.into(), password.into()));
        Ok(self)
    }

    /// Add headers to every request, as the impersonating round tripper does
    /// (`Impersonate-User`, `Impersonate-Uid`, `Impersonate-Group`,
    /// `Impersonate-Extra-*`). Repeated names are all sent.
    pub fn with_extra_headers(mut self, headers: Vec<(String, String)>) -> Self {
        // Extend: the `tls-server-name` `Host` header must survive.
        self.extra_headers.extend(headers);
        self
    }

    /// klog's `-v` for this client's requests: the URL, status and duration at
    /// 6, headers from 7, bodies and response headers from 8, a `curl` command
    /// at 9 (`DebugWrappers`, transport/round_trippers.go, and `logBody`,
    /// rest/request.go). Lines go to `out`; below 6 nothing is logged.
    pub fn with_debugging(
        self,
        verbosity: i32,
        out: Box<dyn std::io::Write + Send>,
    ) -> Result<Self> {
        self.with_file_debugging(verbosity, verbosity, out)
    }

    /// [`Self::with_debugging`] under `--vmodule`, which klog applies per
    /// source file: the levels enabled in `transport/round_trippers.go` and in
    /// `rest/request.go`.
    pub fn with_file_debugging(
        mut self,
        round_trippers: i32,
        request: i32,
        out: Box<dyn std::io::Write + Send>,
    ) -> Result<Self> {
        self.debugger = crate::debugging::Debugger::new(round_trippers, request, out).map(Arc::new);
        if self.debugger.is_some() {
            self.base_tls
                .manual_redirects
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let identity = self.base_tls.identity.as_ref();
            self.client = build_reqwest_client(&self.base_tls, identity, self.request_timeout)?;
            self.stream_client =
                build_reqwest_client(&self.base_tls, identity, self.stream_timeout)?;
            *self.exec_identity.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
        Ok(self)
    }

    /// The request, through the debugging round tripper when `-v` asks for it.
    /// `timeout` is the sending client's: like `http.Client.Timeout` it bounds
    /// the whole redirect chain.
    async fn round_trip(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Option<std::time::Duration>,
    ) -> Result<reqwest::Response> {
        self.round_trip_following(request, timeout, true).await
    }

    /// [`Self::round_trip`]; `follow` is false for a bare transport, which
    /// has no `http.Client` to follow redirects.
    async fn round_trip_following(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Option<std::time::Duration>,
        follow: bool,
    ) -> Result<reqwest::Response> {
        let Some(debugger) = &self.debugger else {
            return Ok(request.send().await?);
        };
        let (client, request) = request.build_split();
        let mut request = request?;
        let mut redirects = crate::redirect::Redirects::new(&request);
        let began = std::time::Instant::now();
        loop {
            debugger.request(&request);
            let method = request.method().clone();
            let url = request.url().clone();
            let start = std::time::Instant::now();
            let result = client.execute(request).await;
            debugger.response(
                method.as_str(),
                url.as_str(),
                result.as_ref().ok(),
                start.elapsed(),
            );
            let response = result?;
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|l| l.to_str().ok());
            if !follow {
                return Ok(response);
            }
            let next = redirects
                .next(response.status().as_u16(), location, &method, &url)
                .map_err(|e| anyhow::anyhow!("{method} {url:?}: {e}"))?;
            let Some(next) = next else {
                return Ok(response);
            };
            slurp(response).await;
            request = next;
            *request.timeout_mut() = timeout.map(|t| t.saturating_sub(began.elapsed()));
        }
    }

    /// `rest.Config.Timeout` (`--request-timeout`, rest/config.go `Timeout`,
    /// set on `http.Client.Timeout` by rest/transport.go `HTTPClientFor`). Zero
    /// means no timeout: the clients are rebuilt without a total timeout
    /// (reqwest cannot unset a client-level timeout per request). A non-zero
    /// timeout also bounds watches, as upstream: `Request.Watch` uses the same
    /// `http.Client` (rest/request.go `Watch`), so `Client.Timeout` ends a
    /// watch too.
    pub fn with_request_timeout(mut self, t: std::time::Duration) -> Result<Self> {
        let timeout = (!t.is_zero()).then_some(t);
        self.client =
            build_reqwest_client(&self.base_tls, self.base_tls.identity.as_ref(), timeout)?;
        // Exec-certificate clients were built with the old timeout.
        *self.exec_identity.lock().unwrap() = None;
        self.stream_client =
            build_reqwest_client(&self.base_tls, self.base_tls.identity.as_ref(), timeout)?;
        self.request_timeout = timeout;
        self.stream_timeout = timeout;
        Ok(self)
    }

    /// The CRUD client's total timeout (`Config.Timeout`); `None` is zero,
    /// no timeout.
    pub fn request_timeout(&self) -> Option<std::time::Duration> {
        self.request_timeout
    }

    /// `Config.WarningHandler`: where `Warning` response headers go. Without
    /// one the process-wide default applies (`SetDefaultWarningHandler`; the
    /// logger until set).
    pub fn with_warning_handler(mut self, h: Arc<dyn crate::warnings::WarningHandler>) -> Self {
        self.warning_handler = Some(h);
        self
    }

    /// `handleWarnings(resp.Header, r.warningHandler)` (rest/request.go:842).
    fn handle_response_warnings(&self, r: &reqwest::Response) {
        let headers: Vec<String> = r
            .headers()
            .get_all(reqwest::header::WARNING)
            .iter()
            .filter_map(|v| v.to_str().ok().map(String::from))
            .collect();
        if headers.is_empty() {
            return;
        }
        crate::warnings::handle_warnings(&headers, self.warning_handler.as_deref());
    }

    /// Re-read the bearer token from `path` (`Config.BearerTokenFile`).
    /// `NewBearerAuthWithRefreshRoundTripper` (round_trippers.go:295): with no
    /// bearer token yet the file is read immediately and its content becomes
    /// the initial token (an error here fails client construction).
    pub fn with_bearer_token_file(mut self, path: impl Into<std::path::PathBuf>) -> Result<Self> {
        if self.basic_auth.is_some() {
            anyhow::bail!("username/password or bearer token may be set, but not both");
        }
        let source = crate::token_source::CachingTokenSource::new_cached_file(path);
        if self.token.as_deref().unwrap_or("").is_empty() {
            let t = source.token().map_err(anyhow::Error::msg)?;
            self.token = Some(t.access_token);
        }
        self.token_source = Some(Arc::new(source));
        Ok(self)
    }

    /// As [`Self::with_bearer_token_file`] with an explicit (cached) source,
    /// e.g. one with a short period for tests.
    pub fn with_token_source(
        mut self,
        source: Arc<crate::token_source::CachingTokenSource>,
    ) -> Self {
        self.token_source = Some(source);
        self
    }

    /// The bearer token to send now: the file's current content when a
    /// token file is configured and readable, else the fixed token.
    fn current_token(&self) -> Option<String> {
        if let Some(src) = &self.token_source {
            if let Ok(t) = src.token() {
                return Some(t.access_token);
            }
        }
        self.token.clone()
    }

    /// Present the client certificate of these files and follow its rotation
    /// (`TLSConfig.ReloadTLSFiles`, transport/cache.go: `certRotatingDialer`):
    /// the files are re-read on a TLS handshake and every
    /// `CertCallbackRefreshDuration`, at most once a second, and a new pair
    /// closes the connections made with the old one: requests in flight, bodies
    /// and watches. An upgraded stream stays open, as upstream: `CloseAll` covers what
    /// the transport dialed, while `websocket.RoundTripperFor` and
    /// `spdy.RoundTripperFor` dial on their own with only `TLSConfigFor`.
    pub fn with_client_cert_files(
        self,
        cert_file: impl Into<std::path::PathBuf>,
        key_file: impl Into<std::path::PathBuf>,
    ) -> Result<Self> {
        self.with_client_cert_files_every(
            cert_file,
            key_file,
            crate::cert_rotation::CERT_CALLBACK_REFRESH_DURATION,
        )
    }

    /// [`Self::with_client_cert_files`] with an explicit poll period (tests).
    pub fn with_client_cert_files_every(
        mut self,
        cert_file: impl Into<std::path::PathBuf>,
        key_file: impl Into<std::path::PathBuf>,
        refresh: std::time::Duration,
    ) -> Result<Self> {
        let (cert_file, key_file) = (cert_file.into(), key_file.into());
        // `loadTLSFiles` reads the files, so an unreadable one fails here. What
        // they hold is not checked until a handshake asks for the certificate.
        for file in [&cert_file, &key_file] {
            std::fs::read(file).with_context(|| format!("reading {}", file.display()))?;
        }
        let reload: CertReload = Box::new(crate::cert_rotation::caching_certificate_loader(
            crate::cert_rotation::file_reloader(cert_file, key_file),
        ));
        let rotator = Arc::new(crate::cert_rotation::ClientCertRotator::new(reload));
        // So that a pair good now is what a later one replaces. A bad one fails
        // the handshake, and `run` retries and logs it.
        let _ = rotator.load_client_cert();
        let rotation = Arc::new(CertRotation {
            rotator: rotator.clone(),
            rotated: tokio::sync::watch::channel(()).0,
            clients: Arc::downgrade(&self.exec_identity),
            task: std::sync::OnceLock::new(),
        });
        let weak = Arc::downgrade(&rotation);
        let runtime = ROTATION_RUNTIME
            .as_ref()
            .map_err(|e| anyhow::anyhow!("starting certificate rotation: {e}"))?;
        let task = runtime.spawn(async move {
            rotator
                .run(refresh, |_| {
                    if let Some(rotation) = weak.upgrade() {
                        rotation.rotate();
                    }
                })
                .await
        });
        let _ = rotation.task.set(task.abort_handle());
        let tls = self.base_tls.presenting(
            self.base_tls.identity.clone(),
            Some(Arc::new(RotatingCert(rotation.clone()))),
        )?;
        self.base_tls = Arc::new(tls);
        self.cert_rotation = Some(rotation);
        // A certificate is configured: it wins over an exec plugin.
        self.static_cert_auth = true;
        Ok(self)
    }

    /// Authenticate requests through an exec credential plugin
    /// (`UpdateTransportConfig` installs `exec.roundTripper`, exec.go:176-214).
    pub fn with_exec_authenticator(mut self, a: Arc<crate::exec_auth::Authenticator>) -> Self {
        self.exec_auth = Some(a);
        self
    }

    /// Apply the current-context user's `token`, `tokenFile`,
    /// `username`/`password`, `exec` and impersonation, what
    /// [`Self::with_tls`]'s arguments cannot carry (clientcmd
    /// `getUserIdentificationPartialConfig`, client_config.go:273-314).
    pub fn with_kubeconfig_credentials(
        mut self,
        config: &crate::kubeconfig::KubeConfig,
    ) -> Result<Self> {
        // No context or user is an empty `AuthInfo`: nothing to apply.
        let Ok(context) = config.get_current_context() else {
            return Ok(self);
        };
        let Ok(user) = config.get_user(context) else {
            return Ok(self);
        };
        // `validateAuthInfo` (clientcmd/validation.go:348-351).
        let impersonate = user.impersonate.as_deref().unwrap_or_default();
        let uid = user.impersonate_uid.as_deref().unwrap_or_default();
        if impersonate.is_empty()
            && (!uid.is_empty()
                || !user.impersonate_groups.is_empty()
                || !user.impersonate_user_extra.is_empty())
        {
            anyhow::bail!(
                "requesting uid, groups or user-extra for {} without impersonating a user",
                context.user
            );
        }
        if !impersonate.is_empty() {
            self = self.with_extra_headers(impersonation_headers(
                impersonate,
                uid,
                &user.impersonate_groups,
                &user.impersonate_user_extra,
            ));
        }
        if self.token.is_none() {
            self.token = user.token.clone().filter(|t| !t.is_empty());
        }
        let username = user.username.as_deref().unwrap_or_default();
        let password = user.password.as_deref().unwrap_or_default();
        // `validateAuthInfo` (validation.go:264-277, :343-345) counts either
        // of them as basic auth ...
        if user.token.as_deref().is_some_and(|t| !t.is_empty())
            && (!username.is_empty() || !password.is_empty())
        {
            anyhow::bail!(
                "more than one authentication method found for {}; found [token basicAuth], only one is allowed",
                context.user
            );
        }
        // ... while only a username sends it (`HasBasicAuth`,
        // transport/config.go:105-107).
        if !username.is_empty() {
            self = self.with_basic_auth(username, password)?;
        }
        // `ReloadTLSFiles` (transport/transport.go `loadTLSFiles`): every
        // client of a certificate configured as files follows its rotation.
        if let Some((cert, key)) = config.client_cert_files() {
            self = self.with_client_cert_files(cert, key)?;
        }
        if let Some(path) = user.token_file.as_deref().filter(|p| !p.is_empty()) {
            self = self.with_bearer_token_file(path)?;
        }
        let Some(mut exec) = user.exec.clone() else {
            return Ok(self);
        };
        // `SetDefaults_ExecConfig` (clientcmd/api/v1/defaults.go:27-37), then
        // `validateAuthInfo` (clientcmd/validation.go:308-335).
        if exec.interactive_mode.is_empty() {
            if exec.api_version != "client.authentication.k8s.io/v1beta1" {
                anyhow::bail!(
                    "interactiveMode must be specified to use exec authentication plugin"
                );
            }
            exec.interactive_mode = "IfAvailable".to_string();
        }
        if exec.command.is_empty() {
            anyhow::bail!("command must be specified to use exec authentication plugin");
        }
        // `ConfigToExecCluster` (rest/exec.go:31-61).
        let cluster = if exec.provide_cluster_info {
            let cluster = config.get_cluster(context)?;
            Some(crate::exec_auth::Cluster {
                server: self.base_url.clone(),
                tls_server_name: cluster.tls_server_name.clone().unwrap_or_default(),
                insecure_skip_tls_verify: cluster.insecure_skip_tls_verify.unwrap_or(false),
                certificate_authority_data: config
                    .get_ca_cert_pem()
                    .context("failed to load CA bundle for execProvider")?
                    .unwrap_or_default(),
                proxy_url: cluster.proxy_url.clone().unwrap_or_default(),
                disable_compression: cluster.disable_compression,
                // `clusterExtensionKey` (client_config.go:313).
                config: cluster
                    .extensions
                    .iter()
                    .find(|e| e.name == "client.authentication.k8s.io/exec")
                    .map(|e| e.extension.clone()),
            })
        } else {
            None
        };
        let authenticator =
            crate::exec_auth::Authenticator::new(&exec, cluster).map_err(anyhow::Error::msg)?;
        Ok(self.with_exec_authenticator(Arc::new(authenticator)))
    }

    /// `roundTripper.RoundTrip` (exec.go:346-366), request half: unless an
    /// `Authorization` header is already set, `getCreds` and send
    /// `Authorization: Bearer <token>` when the token is non-empty. The
    /// plugin is blocking, so it runs off the async worker.
    async fn with_exec_creds(
        &self,
        request: reqwest::RequestBuilder,
        stream: bool,
    ) -> Result<(
        reqwest::RequestBuilder,
        Option<Arc<crate::exec_auth::Credentials>>,
    )> {
        let kind = if stream {
            ClientKind::Stream
        } else {
            ClientKind::Crud
        };
        self.with_exec_creds_on(request, kind).await
    }

    /// [`Self::with_exec_creds`] for the client of `kind`.
    async fn with_exec_creds_on(
        &self,
        request: reqwest::RequestBuilder,
        kind: ClientKind,
    ) -> Result<(
        reqwest::RequestBuilder,
        Option<Arc<crate::exec_auth::Credentials>>,
    )> {
        // A rotating file certificate: the request goes through the client
        // that presents the current one. It wins over an exec plugin.
        if self.cert_rotation.is_some() {
            // The certificate comes from the resolver in `base_tls`.
            let client = self.identity_client(String::new(), kind)?;
            let built = request
                .build()
                .context("building request for the client certificate")?;
            return Ok((reqwest::RequestBuilder::from_parts(client, built), None));
        }
        let Some(auth) = &self.exec_auth else {
            return Ok((request, None));
        };
        // `HasTokenAuth() || HasBasicAuth() || HasCertAuth()`: explicitly
        // configured credentials win and the exec transport is not installed
        // at all (exec.go:312-321).
        if self.static_cert_auth || self.token.is_some() || self.basic_auth.is_some() {
            return Ok((request, None));
        }
        // `roundTripper.RoundTrip` (exec.go:346-366) leaves a request that
        // already carries an `Authorization` header alone, but the TLS
        // certificate callback is independent of it: the plugin still supplies
        // the client certificate for the connection.
        let has_auth = request
            .try_clone()
            .and_then(|r| r.build().ok())
            .map(|r| r.headers().contains_key(reqwest::header::AUTHORIZATION))
            .unwrap_or(false);
        let a = auth.clone();
        let creds = tokio::task::spawn_blocking(move || a.get_creds())
            .await
            .map_err(|e| anyhow::anyhow!("getting credentials: {e}"))?
            .map_err(|e| anyhow::anyhow!("getting credentials: {e}"))?;
        let request = if creds.token.is_empty() || has_auth {
            request
        } else {
            request.header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {}", creds.token),
            )
        };
        // `UpdateTransportConfig` (exec.go:176-214) presents the plugin's client
        // certificate on the connection: send the request through a client
        // whose identity is it.
        let request = match &creds.cert {
            Some(cert) => {
                let client = self.exec_identity_client_of(cert, kind)?;
                let built = request
                    .build()
                    .context("building request for the exec client certificate")?;
                reqwest::RequestBuilder::from_parts(client, built)
            }
            None => request,
        };
        // No 401 refresh for a request that carried its own `Authorization`.
        Ok((request, (!has_auth).then_some(creds)))
    }

    /// The client presenting `cert`. A changed certificate replaces the
    /// clients, closing the old connections (`connTracker.CloseAll`, exec.go:326).
    #[cfg(test)]
    fn exec_identity_client(
        &self,
        cert: &crate::exec_auth::ClientCert,
        stream: bool,
    ) -> Result<Client> {
        self.exec_identity_client_of(
            cert,
            if stream {
                ClientKind::Stream
            } else {
                ClientKind::Crud
            },
        )
    }

    fn exec_identity_client_of(
        &self,
        cert: &crate::exec_auth::ClientCert,
        kind: ClientKind,
    ) -> Result<Client> {
        self.identity_client(
            identity_pem(cert.certificate_pem.as_bytes(), cert.key_pem.as_bytes()),
            kind,
        )
    }

    /// The client presenting `identity_pem`, built on its first use.
    fn identity_client(&self, identity_pem: String, kind: ClientKind) -> Result<Client> {
        let timeouts = (self.request_timeout, self.stream_timeout);
        let mut guard = self.exec_identity.lock().unwrap();
        if guard
            .as_ref()
            .is_none_or(|c| c.identity_pem != identity_pem || c.timeouts != timeouts)
        {
            let identity = match &self.cert_rotation {
                // `RotatingCert` presents it.
                Some(_) => None,
                None => Some(
                    ClientIdentity::from_pem(identity_pem.as_bytes())
                        .context("building client identity from the client certificate")?,
                ),
            };
            *guard = Some(ExecIdentityClients {
                client: build_reqwest_client(
                    &self.base_tls,
                    identity.as_ref(),
                    self.request_timeout,
                )?,
                stream_client: build_reqwest_client(
                    &self.base_tls,
                    identity.as_ref(),
                    self.stream_timeout,
                )?,
                upgrade_client: build_reqwest_client_with(
                    &self.base_tls,
                    identity.as_ref(),
                    None,
                    true,
                    DIALER,
                )?,
                timeouts,
                identity_pem,
            });
        }
        let c = guard.as_ref().expect("just set");
        Ok(match kind {
            ClientKind::Crud => c.client.clone(),
            ClientKind::Stream => c.stream_client.clone(),
            ClientKind::Upgrade => c.upgrade_client.clone(),
        })
    }

    /// `RoundTrip` (exec.go:376-381), response half: a 401 makes
    /// `maybeRefreshCreds`; a refresh error is only logged. A 401 also drops
    /// a cached token fetched before the request was sent
    /// (`tokenSourceTransport.RoundTrip`, token_source.go:117-133).
    async fn auth_after_response(
        &self,
        creds: &Option<Arc<crate::exec_auth::Credentials>>,
        status: StatusCode,
        sent: std::time::Instant,
    ) {
        if let Some(source) = &self.async_token_source {
            if status == StatusCode::UNAUTHORIZED {
                source.reset_token_older_than(sent).await;
            }
        }
        if let (Some(auth), Some(creds)) = (&self.exec_auth, creds) {
            if status == StatusCode::UNAUTHORIZED {
                let (a, c) = (auth.clone(), creds.clone());
                match tokio::task::spawn_blocking(move || a.maybe_refresh_creds(&c)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => tracing::error!("refreshing credentials: {e}"),
                    Err(e) => tracing::error!("refreshing credentials: {e}"),
                }
            }
        }
    }

    /// Authentication and impersonation of a request: bearer token, else
    /// basic auth (`HTTPWrappersForConfig`), then the impersonation headers.
    ///
    /// A request whose token cannot be had is not sent (`oauth2.Transport`
    /// returns the source's error).
    async fn with_auth(
        &self,
        mut request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        let token = match &self.async_token_source {
            Some(source) => Some(source.token().await.map_err(|e| anyhow::anyhow!(e))?),
            None => self.current_token(),
        };
        if let Some(token) = token {
            request = request.header("Authorization", format!("Bearer {}", token));
        } else if let Some((user, password)) = &self.basic_auth {
            request = request.basic_auth(user, Some(password));
        }
        for (k, v) in &self.extra_headers {
            request = request.header(k.as_str(), v.as_str());
        }
        Ok(request)
    }

    /// Replace the backoff manager (`Config.BackoffManager`, rest/config.go).
    pub fn with_backoff_manager(mut self, m: Arc<dyn crate::urlbackoff::BackoffManager>) -> Self {
        self.backoff = m;
        self
    }

    /// Stamp the `User-Agent` on a request, when this client has one.
    /// `Request.setAcceptHeader` (rest/request.go:204-211): the configured
    /// `AcceptContentTypes`, else `<ContentType>, */*`.
    fn with_accept(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request.header(reqwest::header::ACCEPT, self.content.accept_header())
    }

    /// Decode a unary response body by the RESPONSE `Content-Type`
    /// (`transformResponse`, rest/request.go:1209-1226).
    async fn decode_response<R: DeserializeOwned>(&self, response: reqwest::Response) -> Result<R> {
        let content_type = crate::content::response_content_type(&response);
        let bytes = response.bytes().await.context("Failed to read response")?;
        let json = crate::content::decode_to_json(content_type.as_deref(), &self.content, &bytes)?;
        serde_json::from_slice(&json).context("Failed to parse response")
    }

    /// `Request.Body(obj)`: encode with the configured content type and set
    /// `Content-Type` (rest/request.go:525-537).
    fn with_encoded_body<T: Serialize>(
        &self,
        request: reqwest::RequestBuilder,
        body: &T,
    ) -> Result<reqwest::RequestBuilder> {
        let value = serde_json::to_value(body).context("Failed to serialize request body")?;
        let (bytes, content_type) = self.content.encode_body(&value)?;
        Ok(request
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(bytes))
    }

    /// Set the content negotiation of every request: client-go's
    /// `rest.Config.AcceptContentTypes` and `ContentType`
    /// (`cmd/kube-scheduler/app/options/options.go:381-394`,
    /// `cmd/kube-proxy/app/server.go:423-426`). Either may be empty: no accept
    /// list means `<content type>, */*`, no content type means JSON.
    pub fn with_content_config(
        mut self,
        accept_content_types: impl Into<String>,
        content_type: impl Into<String>,
    ) -> Self {
        self.content = crate::content::ContentConfig::new(accept_content_types, content_type);
        self
    }

    /// The content negotiation this client was configured with.
    pub fn content_config(&self) -> &crate::content::ContentConfig {
        &self.content
    }

    fn with_user_agent(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.user_agent {
            Some(ua) => request.header(reqwest::header::USER_AGENT, ua),
            None => request,
        }
    }

    /// `Request.tryThrottle(ctx)` (rest/request.go:666-697): wait for the
    /// rate limiter, for no longer than the client's context lives.
    async fn throttle(&self, verb: &reqwest::Method) -> Result<()> {
        let start = std::time::Instant::now();
        let wait = async { self.limiter.wait().await.map_err(anyhow::Error::from) };
        let result = match &self.context {
            None => wait.await,
            // `rate.Limiter.wait` checks `ctx.Done()` before reserving.
            Some(ctx) => tokio::select! {
                biased;
                () = ctx.cancelled() => Err(anyhow::anyhow!("context canceled")),
                result = wait => result,
            },
        };
        // `Config.QPS < 0` leaves no `rateLimiter`, and nothing to observe.
        if self.limiter.qps() > 0.0 {
            let host = crate::metrics::host_label(&self.base_url);
            crate::metrics::rate_limiter_latency(verb.as_str(), host, start);
        }
        result.map_err(|e| anyhow::anyhow!("client rate limiter Wait returned an error: {e}"))
    }

    /// The head of `Request.request` (rest/request.go:1031-1055): start the
    /// latency metric, then throttle. The caller holds the result until it has
    /// read the response.
    async fn begin_request(&self, verb: reqwest::Method) -> Result<crate::metrics::RequestLatency> {
        let host = crate::metrics::host_label(&self.base_url);
        let latency = crate::metrics::RequestLatency::start(verb.clone(), host);
        self.throttle(&verb).await?;
        Ok(latency)
    }

    /// `Request.request` retry loop (rest/request.go:1064-1121): send, and
    /// retry on 429 / 5xx carrying a `Retry-After` and, for GET, on a
    /// connection reset / probable EOF, up to `MAX_RETRIES` times (maxRetries
    /// :166). Each retry sleeps the `Retry-After` and is throttled by the
    /// client's rate limiter again (`withRetry.Before`, with_retry.go:195-236;
    /// the per-URL backoff manager is consulted before every attempt and
    /// updated after each, `Before`/`After` :195-279). The final error
    /// carries the previous attempt's error (`WrapPreviousError`).
    async fn send_retrying(&self, request: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        self.send_retrying_on(request, false).await
    }

    /// [`Self::send_retrying`] for a request built on the stream client when
    /// `stream` (no total timeout).
    async fn send_retrying_on(
        &self,
        request: reqwest::RequestBuilder,
        stream: bool,
    ) -> Result<reqwest::Response> {
        let send = self.send_attempts(request, stream);
        match &self.context {
            None => send.await,
            Some(ctx) => tokio::select! {
                biased;
                () = ctx.cancelled() => Err(anyhow::anyhow!("context canceled")),
                result = send => self.bind_to_context(result?),
            },
        }
    }

    /// `response`, reading its body failing once [`Self::with_context`]'s
    /// context is cancelled: the context of `http.NewRequestWithContext`
    /// (rest/request.go `newHTTPRequest`) covers the body too.
    fn bind_to_context(&self, response: reqwest::Response) -> Result<reqwest::Response> {
        let Some(ctx) = self.context.clone() else {
            return Ok(response);
        };
        fail_body_on(
            response,
            async move { ctx.cancelled().await },
            "context canceled",
        )
    }

    /// The `ResponseSize` half of `Request.Do` (rest/request.go:1141-1144):
    /// read the body, observe its size unless the request failed without one,
    /// and hand the response back with it.
    async fn observe_response_size(
        &self,
        method: &str,
        response: reqwest::Response,
    ) -> Result<reqwest::Response> {
        let head = response_head(&response);
        let success = response.status().is_success();
        let body = match response.bytes().await {
            Ok(bytes) => {
                if let Some(debugger) = &self.debugger {
                    debugger.body("Response Body", &bytes);
                }
                if success || !bytes.is_empty() {
                    let host = crate::metrics::host_label(&self.base_url);
                    crate::metrics::response_size(method, host, bytes.len());
                }
                reqwest::Body::from(bytes)
            }
            // The caller meets the read error where it reads the body.
            Err(e) => reqwest::Body::wrap_stream(futures::stream::once(async move {
                Err::<Vec<u8>, _>(std::io::Error::other(e))
            })),
        };
        Ok(head.body(body)?.into())
    }

    /// One attempt of [`Self::send_attempts`]. With a rotating certificate,
    /// `connDialer.CloseAll` fails the attempt in flight and the reading of
    /// its body; the retry loop treats that like any lost connection, on a
    /// client built after the rotation.
    async fn attempt(
        &self,
        request: reqwest::RequestBuilder,
        stream: bool,
        timeout: Option<std::time::Duration>,
    ) -> Result<reqwest::Response> {
        let Some(rotating) = &self.cert_rotation else {
            return self.round_trip(request, timeout).await;
        };
        // One subscription, taken before the client, covers the request and
        // its body: no rotation can fall between them.
        let closed = rotating.rotated.subscribe();
        let (request, _) = self.with_exec_creds(request, stream).await?;
        tokio::select! {
            biased;
            () = rotation(closed.clone()) => Err(anyhow::anyhow!(CONNECTION_CLOSED)),
            result = self.round_trip(request, timeout) => {
                fail_body_on(result?, rotation(closed), CONNECTION_CLOSED)
            }
        }
    }

    async fn send_attempts(
        &self,
        request: reqwest::RequestBuilder,
        stream: bool,
    ) -> Result<reqwest::Response> {
        use crate::with_retry::{AttemptError, RetryResponse, WithRetry, Wrapped};

        // Only requests with a replayable body can be retried (bytes/JSON
        // bodies always are; a streaming body would make try_clone fail).
        let method = request
            .try_clone()
            .and_then(|r| r.build().ok())
            .map(|r| r.method().clone());
        let url = request
            .try_clone()
            .and_then(|r| r.build().ok())
            .map(|r| r.url().clone());
        let (request, exec_creds) = self.with_exec_creds(request, stream).await?;
        if let Some(debugger) = &self.debugger {
            if let Some(body) = crate::debugging::loggable_body(&request) {
                debugger.body("Request Body", &body);
            }
        }
        let verb = method.as_ref().map_or("", reqwest::Method::as_str);
        let host = crate::metrics::host_label(&self.base_url);
        let mut is_retry = false;
        let mut retry = WithRetry::new(MAX_RETRIES);
        let mut current = request;
        // `Before` for the first attempt (with_retry.go:206-212): a backoff
        // sleep, preserving the pre-retry behaviour.
        if let Some(u) = &url {
            tokio::time::sleep(self.backoff.calculate_backoff(u)).await;
        }
        loop {
            let next = current.try_clone();
            // `Request.Watch`/`Stream` observe no sizes.
            let size = if stream { None } else { request_size(&current) };
            let sent = std::time::Instant::now();
            let timeout = if stream {
                self.stream_timeout
            } else {
                self.request_timeout
            };
            let result = self.attempt(current, stream, timeout).await;
            if let Some(size) = size {
                crate::metrics::request_size(verb, host, size);
            }
            let status = result.as_ref().ok().map(|r| r.status().as_u16());
            crate::metrics::attempt(status, verb, host, is_retry);
            is_retry = true;
            if let Ok(r) = &result {
                self.auth_after_response(&exec_creds, r.status(), sent)
                    .await;
            }
            // `After` (with_retry.go:270-278): feed the outcome (status, or 0
            // for a transport error) to the backoff manager.
            if let Some(u) = &url {
                match &result {
                    Ok(r) => self.backoff.update_backoff(u, None, r.status().as_u16()),
                    Err(e) => self.backoff.update_backoff(u, Some(&e.to_string()), 0),
                }
            }
            let (resp, err) = match &result {
                Ok(r) => (
                    Some(RetryResponse::from_headers(
                        r.status().as_u16(),
                        r.headers(),
                    )),
                    None,
                ),
                Err(e) => {
                    let mut inner = e.to_string();
                    let mut src = e.source();
                    while let Some(s) = src {
                        inner = s.to_string();
                        src = s.source();
                    }
                    (
                        None,
                        Some(AttemptError {
                            message: e.to_string(),
                            inner: Some(inner),
                        }),
                    )
                }
            };
            let is_get = method.as_ref() == Some(&reqwest::Method::GET);
            // isErrRetryableFunc (request.go:1064-1076)
            let retryable = |e: &AttemptError| is_get && is_connection_error(e);
            let again = next.is_some()
                && retry.is_next_retry(false, resp.as_ref(), err.as_ref(), Some(&retryable));
            if !again {
                return match result {
                    Ok(r) => {
                        self.handle_response_warnings(&r);
                        if stream {
                            Ok(r)
                        } else {
                            self.observe_response_size(verb, r).await
                        }
                    }
                    Err(e) => match retry.wrap_previous_error(Some(e)) {
                        Some(Wrapped::Wrapped(w)) => Err(anyhow::anyhow!("{w}")),
                        Some(Wrapped::Same(c)) => Err(c),
                        None => unreachable!("current error is set"),
                    },
                };
            }
            // `Before` for a retry (with_retry.go:214-223): sleep
            // max(backoff, Retry-After).
            let mut delay = url
                .as_ref()
                .map(|u| self.backoff.calculate_backoff(u))
                .unwrap_or_default();
            if let Some(ra) = &retry.retry_after {
                delay = delay.max(ra.wait);
            }
            tokio::time::sleep(delay).await;
            if let Some(m) = &method {
                self.throttle(m).await?;
            }
            current = match next {
                Some(n) => n,
                None => unreachable!("checked above"),
            };
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, GetError> {
        self.get_with_accept(path, "").await
    }

    /// Like [`get`](Self::get), but forwards an `Accept` header (e.g. the
    /// `meta.k8s.io` Table negotiation for human-readable `kubectl get`).
    /// The same typed `GetError` mapping applies: 404 →
    /// `GetError::NotFound(ApiStatusError)`, other non-2xx →
    /// `GetError::Other(...)`.
    pub async fn get_with_accept<T: DeserializeOwned>(
        &self,
        path: &str,
        accept: &str,
    ) -> Result<T, GetError> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self
            .begin_request(reqwest::Method::GET)
            .await
            .map_err(GetError::Other)?;
        let mut request = self.client.get(&url);
        if accept.is_empty() {
            request = self.with_accept(request);
        } else {
            request = request.header("Accept", accept);
        }
        request = self.with_user_agent(request);

        request = self.with_auth(request).await.map_err(GetError::Other)?;

        let response = self
            .send_retrying(request)
            .await
            .map_err(|e| GetError::Other(anyhow::anyhow!("Failed to send GET request: {}", e)))?;

        let status = response.status();

        if status == StatusCode::NOT_FOUND {
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            let err = format_status_error(status, &reqwest::Method::GET, &body, retry_after);
            return Err(match err.downcast::<crate::api_status::ApiStatusError>() {
                Ok(status_err) => GetError::NotFound(status_err),
                Err(other) => GetError::Other(other),
            });
        }

        if !status.is_success() {
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(GetError::Other(format_status_error(
                status,
                &reqwest::Method::GET,
                &body,
                retry_after,
            )));
        }

        self.decode_response(response)
            .await
            .map_err(GetError::Other)
    }

    /// Get a list of resources, automatically unwrapping the Kubernetes List wrapper
    pub async fn get_list<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>, GetError> {
        let list: KubernetesList<T> = self.get(path).await?;
        Ok(list.items)
    }

    /// Get a streaming response for watch mode
    pub async fn get_stream(&self, path: &str) -> Result<reqwest::Response, GetError> {
        self.get_stream_with_accept(path, "").await
    }

    /// The watch stream with an `Accept` header of the caller's; empty for the
    /// client's own.
    pub async fn get_stream_with_accept(
        &self,
        path: &str,
        accept: &str,
    ) -> Result<reqwest::Response, GetError> {
        let url = format!("{}{}", self.base_url, path);
        // Use the stream client (no total-request timeout) — a watch is a
        // long-lived stream and must not be killed by the CRUD timeout (#1165).
        let mut request = self.stream_client.get(&url);
        request = if accept.is_empty() {
            self.with_accept(request)
        } else {
            request.header("Accept", accept)
        };
        request = self.with_user_agent(request);

        request = self.with_auth(request).await.map_err(GetError::Other)?;

        let response = self
            .send_retrying_on(request, true)
            .await
            .map_err(|e| GetError::Other(anyhow::anyhow!("Failed to send GET request: {}", e)))?;

        let status = response.status();

        // `Request.Watch` non-200 -> `transformResponse` -> `StatusError`
        // (rest/request.go:Watch, :1489-1511): a typed Status error, so
        // callers can match is_gone / is_forbidden / is_expired etc.
        if !status.is_success() {
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(GetError::Other(format_status_error(
                status,
                &reqwest::Method::GET,
                &body,
                retry_after,
            )));
        }

        Ok(response)
    }

    /// Send the HTTP/1.1 upgrade request that opens a websocket to `path` (a
    /// path and query, e.g. `/api/v1/namespaces/ns/pods/p/exec?...`) and return
    /// the response, whatever its status, for the caller to complete the
    /// handshake (`Response::upgrade`).
    ///
    /// Upstream builds the websocket round tripper from the same rest config as
    /// every other request (`websocket.RoundTripperFor(config)`,
    /// `client-go/transport/websocket/roundtripper.go`: `TLSConfigFor` and
    /// `HTTPWrappersForConfig`), so the connection is verified against the
    /// kubeconfig CA, presents the client certificate and carries the
    /// credentials in the `Authorization` header, never in the URL. This does
    /// the same through this client's own trust settings, credentials,
    /// impersonation headers and `User-Agent`.
    ///
    /// A client certificate supplied by an exec credential plugin is presented
    /// as well, and follows its rotation (the connection is built per call). Like gorilla's `Dialer`, the request is sent
    /// once, without the REST retry loop or the client rate limiter.
    pub async fn websocket_upgrade_request(
        &self,
        path: &str,
        key: &str,
        protocols: &[&str],
    ) -> Result<reqwest::Response> {
        let url = format!("{}{}", self.base_url, path);
        let client = build_reqwest_client_with(
            &self.base_tls,
            self.base_tls.identity.as_ref(),
            None,
            true,
            DIALER,
        )?;
        let mut request = client
            .get(&url)
            .version(reqwest::Version::HTTP_11)
            .header(reqwest::header::CONNECTION, "Upgrade")
            .header(reqwest::header::UPGRADE, "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", key);
        if !protocols.is_empty() {
            request = request.header("Sec-WebSocket-Protocol", protocols.join(", "));
        }
        request = self.with_user_agent(request);
        request = self.with_auth(request).await?;
        // An exec plugin's client certificate is presented on the upgrade
        // connection too (`TLSConfigFor` reads the same `GetCertHolder`,
        // transport.go:149-189), over an HTTP/1.1-only client: an upgrade cannot
        // ride on h2, and gorilla's dialer never offers it (no `NextProtos`).
        let (request, creds) = self
            .with_exec_creds_on(request, ClientKind::Upgrade)
            .await?;
        let sent = std::time::Instant::now();
        let resp = self
            .round_trip(request, None)
            .await
            .context("sending the websocket upgrade request")?;
        // `roundTripper.RoundTrip` (exec.go:356-374): a 401 makes
        // `maybeRefreshCreds`.
        self.auth_after_response(&creds, resp.status(), sent).await;
        Ok(resp)
    }

    pub async fn post<T: Serialize, R: DeserializeOwned>(&self, path: &str, body: &T) -> Result<R> {
        self.post_with_status(path, body).await.1
    }

    /// `POST` that also reports the HTTP status code of the response, as the
    /// `(result, statusCode, err)` of the webhook review clients' `Create`
    /// (`rest.Result.StatusCode`, plugin/pkg/authenticator/token/webhook/
    /// webhook.go `tokenReviewV1Client.Create`). The code is 0 when no
    /// response was received.
    pub async fn post_with_status<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &T,
    ) -> (u16, Result<R>) {
        let url = format!("{}{}", self.base_url, path);
        let _latency = match self.begin_request(reqwest::Method::POST).await {
            Ok(l) => l,
            Err(e) => return (0, Err(e)),
        };
        let request = self.with_accept(self.client.post(&url));
        let mut request = match self.with_encoded_body(request, body) {
            Ok(r) => r,
            Err(e) => return (0, Err(e)),
        };
        request = self.with_user_agent(request);

        request = match self.with_auth(request).await {
            Ok(r) => r,
            Err(e) => return (0, Err(e)),
        };

        let response = match self
            .send_retrying(request)
            .await
            .context("Failed to send POST request")
        {
            Ok(r) => r,
            Err(e) => return (0, Err(e)),
        };

        let status = response.status();
        if !status.is_success() {
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return (
                status.as_u16(),
                Err(format_status_error(
                    status,
                    &reqwest::Method::POST,
                    &body,
                    retry_after,
                )),
            );
        }

        (status.as_u16(), self.decode_response(response).await)
    }

    pub async fn put<T: Serialize, R: DeserializeOwned>(&self, path: &str, body: &T) -> Result<R> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::PUT).await?;
        let request = self.with_accept(self.client.put(&url));
        let mut request = self.with_encoded_body(request, body)?;
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send PUT request")?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::PUT,
                &body,
                retry_after,
            ));
        }

        self.decode_response(response).await
    }

    /// POST `body` as it is and return the response bytes (`rawhttp.RawPost`).
    pub async fn post_raw(&self, path: &str, body: Vec<u8>) -> Result<Vec<u8>> {
        let url = format!("{}{}", self.base_url, path);
        self.limiter.wait().await?;
        let mut request = self
            .with_accept(self.client.post(&url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        request = self.with_user_agent(request);
        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send POST request")?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::POST,
                &body,
                retry_after,
            ));
        }
        Ok(response
            .bytes()
            .await
            .context("Failed to read response body")?
            .to_vec())
    }

    /// DELETE with `body` as it is, returning the response bytes
    /// (`rawhttp.RawDelete`).
    pub async fn delete_raw(&self, path: &str, body: Vec<u8>) -> Result<Vec<u8>> {
        let url = format!("{}{}", self.base_url, path);
        self.limiter.wait().await?;
        let mut request = self.with_accept(self.client.delete(&url));
        if !body.is_empty() {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        request = self.with_user_agent(request);
        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send DELETE request")?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::DELETE,
                &body,
                retry_after,
            ));
        }
        Ok(response
            .bytes()
            .await
            .context("Failed to read response body")?
            .to_vec())
    }

    /// PUT `body` as it is and return the response bytes (`rawhttp.RawPut`).
    pub async fn put_raw(&self, path: &str, body: Vec<u8>) -> Result<Vec<u8>> {
        let url = format!("{}{}", self.base_url, path);
        self.limiter.wait().await?;
        let mut request = self
            .with_accept(self.client.put(&url))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        request = self.with_user_agent(request);
        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send PUT request")?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::PUT,
                &body,
                retry_after,
            ));
        }
        Ok(response
            .bytes()
            .await
            .context("Failed to read response body")?
            .to_vec())
    }

    /// DELETE with query parameters and optional JSON body (for DeleteOptions).
    /// Returns the response status code (useful for checking 404 on wait-polling).
    pub async fn delete_with_options(
        &self,
        path: &str,
        query_params: &[(String, String)],
        body: Option<&serde_json::Value>,
    ) -> Result<StatusCode> {
        self.delete_with_options_value(path, query_params, body)
            .await
            .map(|(status, _)| status)
    }

    /// `delete_with_options` that also returns the decoded response body
    /// (the deleted object, or a `Status`), as client-go's `Helper.
    /// DeleteWithOptions` returns it; `kubectl delete --wait` reads the UID.
    pub async fn delete_with_options_value(
        &self,
        path: &str,
        query_params: &[(String, String)],
        body: Option<&serde_json::Value>,
    ) -> Result<(StatusCode, Option<serde_json::Value>)> {
        self.delete_inner(path, query_params, body, false).await
    }

    /// `DELETE` with a JSON body that, like client-go's `Request.Do(ctx).Error()`,
    /// turns every non-2xx response into a typed `StatusError`, a 404 included
    /// (`delete_with_options*` return `Ok` for a 404, as kubectl needs). Returns
    /// the decoded response body (the deleted object, or a `Status`).
    pub async fn delete_checked(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<Option<serde_json::Value>> {
        self.delete_inner(path, &[], Some(body), true)
            .await
            .map(|(_, v)| v)
    }

    /// [`Self::delete_checked`] for a request whose body is optional.
    pub async fn delete_checked_with(
        &self,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<Option<serde_json::Value>> {
        self.delete_inner(path, &[], body, true)
            .await
            .map(|(_, v)| v)
    }

    async fn delete_inner(
        &self,
        path: &str,
        query_params: &[(String, String)],
        body: Option<&serde_json::Value>,
        not_found_is_error: bool,
    ) -> Result<(StatusCode, Option<serde_json::Value>)> {
        let mut url = format!("{}{}", self.base_url, path);

        if !query_params.is_empty() {
            let qs: Vec<String> = query_params
                .iter()
                .map(|(k, v)| format!("{}={}", k, v))
                .collect();
            let separator = if url.contains('?') { "&" } else { "?" };
            url.push_str(&format!("{}{}", separator, qs.join("&")));
        }

        let _latency = self.begin_request(reqwest::Method::DELETE).await?;
        let mut request = self.with_accept(self.client.delete(&url));
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        if let Some(b) = body {
            request = self.with_encoded_body(request, b)?;
        }

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send DELETE request")?;

        let status = response.status();

        if !status.is_success() && (not_found_is_error || status != StatusCode::NOT_FOUND) {
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::DELETE,
                &body,
                retry_after,
            ));
        }

        if !status.is_success() {
            return Ok((status, None));
        }
        let content_type = crate::content::response_content_type(&response);
        let bytes = response.bytes().await.unwrap_or_default();
        // `Do(ctx).Error()` reports an unparseable `Content-Type`, but not a
        // body that only `Into` would fail to decode.
        crate::content::check_content_type(content_type.as_deref(), &self.content)?;
        let json = crate::content::decode_to_json(content_type.as_deref(), &self.content, &bytes)
            .unwrap_or_default();
        Ok((status, serde_json::from_slice(&json).ok()))
    }

    /// Check if a resource exists (GET returns 200). Returns false on 404.
    pub async fn resource_exists(&self, path: &str) -> Result<bool> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::GET).await?;
        let mut request = self.with_accept(self.client.get(&url));
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send GET request")?;

        Ok(response.status().is_success())
    }

    pub async fn patch<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        body: &T,
        content_type: &str,
    ) -> Result<R> {
        let bytes = serde_json::to_vec(body).context("Failed to serialize PATCH body")?;
        self.patch_bytes(path, bytes, content_type).await
    }

    /// `PATCH` with a raw body and the given `Content-Type`, as client-go's
    /// `Patch(pt).Body(data []byte)` sends it (`dynamic.Interface.Patch`): the
    /// bytes are not re-encoded, so a YAML or any other patch document goes out
    /// as is.
    pub async fn patch_bytes<R: DeserializeOwned>(
        &self,
        path: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> Result<R> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::PATCH).await?;
        let mut request = self
            .with_accept(self.client.patch(&url))
            .header("Content-Type", content_type)
            .body(body);
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send PATCH request")?;

        if !response.status().is_success() {
            let status = response.status();
            let retry_after = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::PATCH,
                &body,
                retry_after,
            ));
        }

        self.decode_response(response).await
    }

    /// Get a resource as plain text (for logs, etc.)
    pub async fn get_text(&self, path: &str) -> Result<String> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::GET).await?;
        let mut request = self.with_accept(self.client.get(&url));
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send GET request")?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("Request failed with status {}: {}", status, body);
        }

        response
            .text()
            .await
            .context("Failed to read response text")
    }

    pub fn get_base_url(&self) -> &str {
        &self.base_url
    }

    pub fn get_token(&self) -> Option<&String> {
        self.token.as_ref()
    }

    /// The server base URL this client was built for.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// GET `path` with arbitrary request headers, returning the raw status,
    /// headers and body without failing on 304 or non-2xx. The transport
    /// beneath the discovery `CacheRoundTripper`
    /// (client-go/discovery/cached/disk/round_tripper.go).
    pub async fn get_raw_with_headers(
        &self,
        path: &str,
        headers: &[(String, String)],
    ) -> anyhow::Result<RawResponse> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::GET).await?;
        let mut request = self.client.get(&url);
        // `setAcceptHeader` applies to every request; a caller's own `Accept`
        // replaces it, as `SetHeader` does.
        if !headers
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("accept"))
        {
            request = self.with_accept(request);
        }
        for (k, v) in headers {
            request = request.header(k.as_str(), v.as_str());
        }
        request = self.with_user_agent(request);
        request = self.with_auth(request).await?;
        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send GET request")?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_string(), v.to_str().ok()?.to_string())))
            .collect();
        let body = response
            .bytes()
            .await
            .context("Failed to read response body")?
            .to_vec();
        Ok(RawResponse {
            status,
            headers,
            body,
        })
    }

    /// A copy of this client with its own token bucket (`qps`, `burst`): the
    /// discovery client's rest config copy (`config.QPS = f.discoveryQPS`,
    /// cli-runtime config_flags.go:299-300). Connection pools and
    /// credentials are shared; the `User-Agent` is kept.
    pub fn with_independent_rate_limit(&self, qps: f64, burst: f64) -> Self {
        let mut c = self.with_rate_limiter(Arc::new(RateLimiter::new(qps, burst)));
        // Another rest config, so its discovery client is its own too.
        c.discovery_limiter = Arc::default();
        c
    }

    /// The token bucket of this configuration's discovery client, created on
    /// first use and kept: `ConfigFlags` holds one discovery client
    /// (`toPersistentDiscoveryClient`, config_flags.go), and independent
    /// configurations hold their own.
    pub fn discovery_limiter(&self, qps: f64, burst: f64) -> Arc<RateLimiter> {
        let limiter = self
            .discovery_limiter
            .get_or_init(|| Arc::new(RateLimiter::new(qps, burst)));
        Arc::clone(limiter)
    }

    /// A copy of this client drawing from `limiter`, as clients built from one
    /// `rest.Config` with a `RateLimiter` set do (rest/config.go:370-381).
    pub fn with_rate_limiter(&self, limiter: Arc<RateLimiter>) -> Self {
        let mut c = self.for_controller("");
        c.user_agent = self.user_agent.clone();
        c.limiter = limiter;
        c.discovery_limiter = Arc::clone(&self.discovery_limiter);
        c
    }

    /// The same client as an owned value, for a `'static` user such as a
    /// list-watcher: connections, credentials and the token bucket are shared.
    pub fn shared(&self) -> Self {
        let mut c = self.for_controller("");
        c.user_agent = self.user_agent.clone();
        c.limiter = Arc::clone(&self.limiter);
        c.discovery_limiter = Arc::clone(&self.discovery_limiter);
        c
    }

    /// A client for [`Self::forward`], as `rest.TransportFor` (and no
    /// `http.Client`) gives a reverse proxy: redirects are answered to the
    /// caller, not followed, and `Config.Timeout` does not apply.
    pub fn into_forwarding(mut self) -> Result<Self> {
        let tls = self.base_tls.presenting(
            self.base_tls.identity.clone(),
            self.base_tls.client_cert.clone(),
        )?;
        tls.manual_redirects
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.stream_timeout = None;
        self.stream_client = build_reqwest_client(&tls, tls.identity.as_ref(), None)?;
        self.base_tls = Arc::new(tls);
        self.exec_identity = Default::default();
        Ok(self)
    }

    /// A transport for requests that upgrade their connection, which HTTP/2
    /// cannot carry (`makeUpgradeTransport`,
    /// kubectl/pkg/proxy/proxy_server.go), for [`Self::forward_upgrade`].
    /// `keepalive` is its dialer's; `None` disables it.
    pub fn upgrade_transport(&self, keepalive: Option<std::time::Duration>) -> Result<Client> {
        build_reqwest_client_with(
            &self.base_tls,
            self.base_tls.identity.as_ref(),
            None,
            true,
            Dialer {
                connect_timeout: std::time::Duration::from_secs(30),
                keepalive,
            },
        )
    }

    /// Send another client's request to `url`, a URL of this client's server,
    /// adding what the transport's round trippers add: credentials, the client
    /// certificate, impersonation and `User-Agent`. Each leaves alone a
    /// request that already has its header (`bearerAuthRoundTripper`,
    /// `basicAuthRoundTripper`, `impersonatingRoundTripper`,
    /// `userAgentRoundTripper`, client-go transport/round_trippers.go). The
    /// request is sent once, without the REST retry loop or rate limiter.
    /// Call on the client of [`Self::into_forwarding`].
    pub async fn forward(
        &self,
        method: reqwest::Method,
        url: &str,
        headers: reqwest::header::HeaderMap,
        body: Option<reqwest::Body>,
    ) -> Result<reqwest::Response> {
        let request = self.stream_client.request(method, url);
        self.forward_on(request, ClientKind::Stream, headers, body)
            .await
    }

    /// [`Self::forward`] on a transport of [`Self::upgrade_transport`].
    pub async fn forward_upgrade(
        &self,
        transport: &Client,
        method: reqwest::Method,
        url: &str,
        headers: reqwest::header::HeaderMap,
        body: Option<reqwest::Body>,
    ) -> Result<reqwest::Response> {
        let request = transport
            .request(method, url)
            .version(reqwest::Version::HTTP_11);
        self.forward_on(request, ClientKind::Upgrade, headers, body)
            .await
    }

    async fn forward_on(
        &self,
        request: reqwest::RequestBuilder,
        kind: ClientKind,
        headers: reqwest::header::HeaderMap,
        body: Option<reqwest::Body>,
    ) -> Result<reqwest::Response> {
        let authorization = reqwest::header::AUTHORIZATION;
        let has_auth = headers.contains_key(&authorization);
        let has_user_agent = headers.contains_key(reqwest::header::USER_AGENT);
        let impersonates = headers.contains_key("impersonate-user");
        let mut request = request.headers(headers);
        if !has_user_agent {
            request = self.with_user_agent(request);
        }
        if !has_auth {
            let token = match &self.async_token_source {
                Some(source) => Some(source.token().await.map_err(|e| anyhow::anyhow!(e))?),
                None => self.current_token(),
            };
            if let Some(token) = token {
                request = request.header(authorization, format!("Bearer {token}"));
            } else if let Some((user, password)) = &self.basic_auth {
                request = request.basic_auth(user, Some(password));
            }
        }
        for (k, v) in &self.extra_headers {
            if !(impersonates && k.to_ascii_lowercase().starts_with("impersonate-")) {
                request = request.header(k.as_str(), v.as_str());
            }
        }
        let (mut request, creds) = self.with_exec_creds_on(request, kind).await?;
        // Added last: a streamed body cannot be cloned, which looking at the
        // headers of a request does.
        if let Some(body) = body {
            request = request.body(body);
        }
        let sent = std::time::Instant::now();
        let response = self.round_trip_following(request, None, false).await?;
        self.auth_after_response(&creds, response.status(), sent)
            .await;
        Ok(response)
    }

    /// GET a path with a custom `Accept` header, returning the parsed JSON.
    /// Used for aggregated API discovery (`APIGroupDiscoveryList`).
    pub async fn get_raw_with_accept(
        &self,
        path: &str,
        accept: &str,
    ) -> anyhow::Result<serde_json::Value> {
        let url = format!("{}{}", self.base_url, path);
        let _latency = self.begin_request(reqwest::Method::GET).await?;
        let mut request = self.client.get(&url).header("Accept", accept);
        request = self.with_user_agent(request);

        request = self.with_auth(request).await?;

        let response = self
            .send_retrying(request)
            .await
            .context("Failed to send GET request")?;

        let status = response.status();
        if !status.is_success() {
            let meta = error_meta(&response, &self.content);
            let body = error_body(response).await;
            return Err(format_status_error(
                status,
                &reqwest::Method::GET,
                &body,
                meta,
            ));
        }
        let text = response
            .text()
            .await
            .context("Failed to read response body")?;

        serde_json::from_str(&text)
            .with_context(|| format!("failed to parse discovery response from {url} as JSON"))
    }

    /// The `StatusError` of a failed GET of `path` that was read raw, as
    /// `Result.Error` makes it (`transformResponse`, rest/request.go).
    pub fn raw_status_error(&self, path: &str, raw: &RawResponse) -> anyhow::Error {
        use reqwest::ResponseBuilderExt;
        let mut head = http::Response::builder().status(raw.status);
        // The URL names the resource of a response without a `Status`.
        if let Ok(url) = reqwest::Url::parse(&format!("{}{path}", self.base_url)) {
            head = head.url(url);
        }
        for (k, v) in &raw.headers {
            head = head.header(k.as_str(), v.as_str());
        }
        match head.body(Vec::new()) {
            Ok(head) => {
                let response = reqwest::Response::from(head);
                format_status_error(
                    response.status(),
                    &reqwest::Method::GET,
                    &raw.body,
                    error_meta(&response, &self.content),
                )
            }
            Err(e) => anyhow::Error::new(e),
        }
    }
}

/// A raw HTTP response: status, headers (lower-case names, repeated names
/// kept) and body. Returned by [`ApiClient::get_raw_with_headers`].
#[derive(Debug, Clone, Default)]
pub struct RawResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// The headers `impersonatingRoundTripper.RoundTrip` sets
/// (transport/round_trippers.go:247-267): `Impersonate-User`,
/// `Impersonate-Uid`, one `Impersonate-Group` per group and one
/// `Impersonate-Extra-<escaped key>` per extra value.
pub fn impersonation_headers<'a>(
    user: &str,
    uid: &str,
    groups: &[String],
    extra: impl IntoIterator<Item = (&'a String, &'a Vec<String>)>,
) -> Vec<(String, String)> {
    let mut h = vec![("Impersonate-User".to_string(), user.to_string())];
    if !uid.is_empty() {
        h.push(("Impersonate-Uid".to_string(), uid.to_string()));
    }
    for g in groups {
        h.push(("Impersonate-Group".to_string(), g.clone()));
    }
    for (k, vs) in extra {
        for v in vs {
            h.push((
                format!("Impersonate-Extra-{}", header_key_escape(k)),
                v.clone(),
            ));
        }
    }
    h
}

/// `headerKeyEscape` (transport/round_trippers.go:697): %-encode every byte
/// that is not a legal header-key byte, and `%` itself.
pub fn header_key_escape(key: &str) -> String {
    let legal = |b: u8| b.is_ascii_alphanumeric() || b"!#$&'*+-.^_`|~".contains(&b);
    key.bytes()
        .map(|b| {
            if legal(b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exec-certificate clients are cached per identity in a slot the
    /// `for_controller` clones share, so each must still get its own timeout
    /// whichever populates the slot first (and the stream client likewise).
    #[tokio::test]
    async fn exec_identity_clients_honour_each_clones_timeout() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let kp = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["client".into()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let client_cert = crate::exec_auth::ClientCert {
            certificate_pem: cert.pem(),
            key_pem: kp.serialize_pem(),
            not_before: chrono::Utc::now(),
            not_after: chrono::Utc::now(),
        };
        // Answers every request after 600ms.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/x", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                    let _ = sock
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}")
                        .await;
                });
            }
        });
        for short_first in [true, false] {
            let base =
                ApiClient::with_tls("http://127.0.0.1:1", false, None, None, None, None).unwrap();
            let short = base
                .for_controller("short")
                .with_request_timeout(std::time::Duration::from_millis(100))
                .unwrap();
            let none = base
                .for_controller("none")
                .with_request_timeout(std::time::Duration::ZERO)
                .unwrap();
            let first = if short_first { &short } else { &none };
            for stream in [false, true] {
                // Populate the shared slot from `first`, then use both.
                first.exec_identity_client(&client_cert, stream).unwrap();
                let s = short.exec_identity_client(&client_cert, stream).unwrap();
                let n = none.exec_identity_client(&client_cert, stream).unwrap();
                assert!(
                    s.get(&url).send().await.is_err(),
                    "short clone must time out (short_first={short_first} stream={stream})"
                );
                assert!(
                    n.get(&url).send().await.is_ok(),
                    "zero clone must not time out (short_first={short_first} stream={stream})"
                );
            }
        }
    }

    /// An exec-plugin client certificate is `HasCertCallback`: `TLSConfigFor`
    /// is non-nil, so a dedicated transport applies `DisableCompression`
    /// (transport.go:78, cache.go:140) even with no static TLS config.
    #[tokio::test]
    async fn exec_identity_client_honours_disable_compression() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let kp = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["client".into()])
            .unwrap()
            .self_signed(&kp)
            .unwrap();
        let client_cert = crate::exec_auth::ClientCert {
            certificate_pem: cert.pem(),
            key_pem: kp.serialize_pem(),
            not_before: chrono::Utc::now(),
            not_after: chrono::Utc::now(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/x", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = s.read(&mut buf).await.unwrap();
            let _ = s
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                .await;
            String::from_utf8_lossy(&buf[..n]).to_lowercase()
        });
        let client = ApiClient::with_transport_options(
            "http://127.0.0.1:1",
            false,
            None,
            None,
            None,
            None,
            &TransportOptions {
                tls_server_name: None,
                disable_compression: true,
                proxy_url: None,
            },
        )
        .unwrap();
        let c = client.exec_identity_client(&client_cert, false).unwrap();
        c.get(&url).send().await.unwrap();
        assert!(!server.await.unwrap().contains("accept-encoding: gzip"));
    }

    /// `with_request_timeout` replaces the built-in timeout: from 100ms to
    /// zero the slow server (600ms) is answered, on the CRUD and the stream
    /// client.
    #[tokio::test]
    async fn with_request_timeout_zero_removes_a_previous_timeout() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
                        )
                        .await;
                });
            }
        });
        let c = ApiClient::with_tls(&base, false, None, None, None, None)
            .unwrap()
            .with_request_timeout(std::time::Duration::from_millis(100))
            .unwrap();
        assert!(c.get::<serde_json::Value>("/x").await.is_err());
        let c = c.with_request_timeout(std::time::Duration::ZERO).unwrap();
        assert_eq!(c.request_timeout(), None);
        let v: serde_json::Value = c.get("/x").await.unwrap();
        assert!(v.is_object());
    }

    /// `mime.ParseMediaType` cases behind `isTextResponse` (rest/request.go:1363).
    #[test]
    fn parse_media_type_matches_go() {
        let ok = |v: &str| parse_media_type(v).ok();
        assert_eq!(ok("text/plain"), Some("text/plain".into()));
        assert_eq!(ok("Text/Plain; charset=utf-8"), Some("text/plain".into()));
        assert_eq!(ok("text/plain; charset=\"a b\""), Some("text/plain".into()));
        assert_eq!(ok("text/plain;"), Some("text/plain".into()));
        assert_eq!(ok("application/json"), Some("application/json".into()));
        // `checkMediaTypeDisposition` (mime/mediatype.go:98-104) accepts a bare
        // token (a Content-Disposition value) with no subtype.
        assert_eq!(ok("application"), Some("application".into()));
        // Malformed: unterminated quote, missing value, missing '=', bad
        // subtype, duplicate parameter, empty.
        assert_eq!(ok("text/plain; charset=\"unterminated"), None);
        assert_eq!(ok("text/plain; charset"), None);
        assert_eq!(ok("text/plain; charset="), None);
        assert_eq!(ok("text/"), None);
        assert_eq!(ok("text/plain/x"), None);
        assert_eq!(ok("text/plain; a=1; a=2"), None);
        // Equal duplicates are allowed (mediatype.go:178-181).
        assert_eq!(ok("text/plain; a=1; a=1"), Some("text/plain".into()));
        // `consumeValue` quotes with `"` only; `'` is an ordinary token char.
        assert_eq!(ok("text/plain; a='bar'"), Some("text/plain".into()));
        assert_eq!(ok("text/plain; a='b c'"), None);
        assert_eq!(ok(""), None);
        // `consumeValue`: a backslash escapes a tspecial, is literal before
        // anything else, and a CR or LF ends the quoted string unsuccessfully.
        assert_eq!(
            ok("text/plain; a=\"\\\"\"; a=\"\\\"\""),
            Some("text/plain".into())
        );
        assert_eq!(ok("text/plain; a=\"\\n\"; a=\"n\""), None);
        assert_eq!(ok("text/plain; a=\"x\ny\""), None);
    }

    #[test]
    fn test_format_status_error_already_exists() {
        let body = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"AlreadyExists","message":"configmaps \"f5-cm\" already exists","code":409}"#;
        let err = format_status_error(StatusCode::CONFLICT, &reqwest::Method::POST, body, 0);
        assert_eq!(
            err.to_string(),
            "Error from server (AlreadyExists): configmaps \"f5-cm\" already exists"
        );
    }

    #[test]
    fn test_format_status_error_not_found() {
        let body = r#"{"kind":"Status","status":"Failure","reason":"NotFound","message":"pods \"x\" not found","code":404}"#;
        let err = format_status_error(StatusCode::NOT_FOUND, &reqwest::Method::POST, body, 0);
        assert_eq!(
            err.to_string(),
            "Error from server (NotFound): pods \"x\" not found"
        );
    }

    #[test]
    fn test_format_status_error_no_reason() {
        // A Status object without a reason field still surfaces the message.
        let body = r#"{"kind":"Status","status":"Failure","message":"something bad","code":500}"#;
        let err = format_status_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &reqwest::Method::POST,
            body,
            0,
        );
        assert_eq!(err.to_string(), "Error from server: something bad");
    }

    #[test]
    fn test_format_status_error_non_status_body_falls_back() {
        let body = "plain text gateway error";
        let err = format_status_error(StatusCode::BAD_GATEWAY, &reqwest::Method::POST, body, 0);
        assert_eq!(
            err.to_string(),
            "Error from server (InternalError): an error on the server (\"plain text gateway error\") has prevented the request from succeeding"
        );
    }

    #[test]
    fn test_format_status_error_non_json_body_falls_back() {
        let body = "<html>503</html>";
        let err = format_status_error(
            StatusCode::SERVICE_UNAVAILABLE,
            &reqwest::Method::POST,
            body,
            0,
        );
        assert_eq!(
            err.to_string(),
            "Error from server (ServiceUnavailable): the server is currently unable to handle the request"
        );
    }

    /// `NewGenericServerResponse` (errors.go:437-493) + `StandardErrorMessage`
    /// (kubectl helpers.go:254-257): a 404 without a decodable `Status`
    /// renders like a decoded `NotFound` Status.
    /// `NewGenericServerResponse` (errors.go:495-499): the unstructured error
    /// carries ` (<verb> <resource>[ <name>])` from `Request.resource`/`Name`.
    #[test]
    fn generic_error_carries_request_resource_and_name() {
        let t = request_target;
        let tgt = |g: &str, r: &str, n: &str| RequestTarget {
            group: g.into(),
            resource: r.into(),
            name: n.into(),
        };
        assert_eq!(
            t("/api/v1/namespaces/default/pods/example"),
            tgt("", "pods", "example")
        );
        assert_eq!(t("/api/v1/namespaces/default/pods"), tgt("", "pods", ""));
        assert_eq!(t("/api/v1/namespaces/ns"), tgt("", "namespaces", "ns"));
        assert_eq!(
            t("/api/v1/namespaces/ns/finalize"),
            tgt("", "namespaces", "ns")
        );
        assert_eq!(
            t("/apis/apps/v1/namespaces/d/deployments/web/scale"),
            tgt("apps", "deployments", "web")
        );
        assert_eq!(t("/healthz"), RequestTarget::default());
        assert_eq!(t("/api/v1"), RequestTarget::default());

        let meta = |path: &str| ErrorMeta {
            retry_after: 0,
            text_response: true,
            status_decoder: Some(StatusDecoder::Json),
            content_type_error: None,
            target: request_target(path),
        };
        let err = format_status_error(
            StatusCode::NOT_FOUND,
            &reqwest::Method::GET,
            "",
            meta("/api/v1/namespaces/default/pods/example"),
        );
        assert_eq!(
            err.to_string(),
            "Error from server (NotFound): the server could not find the requested resource (get pods example)"
        );
        let err = format_status_error(
            StatusCode::NOT_FOUND,
            &reqwest::Method::GET,
            "",
            meta("/apis/apps/v1/namespaces/d/deployments"),
        );
        assert_eq!(
            err.to_string(),
            "Error from server (NotFound): the server could not find the requested resource (get deployments.apps)"
        );
    }

    /// `string(body[:2048])`: the cap is on raw bytes and invalid UTF-8 is
    /// lossy-converted, never charset-decoded.
    #[test]
    fn generic_error_body_is_raw_bytes_capped_then_lossy() {
        let mut body = vec![0xE9u8; 10]; // Latin-1 "é" x10: invalid UTF-8
        body.extend(std::iter::repeat_n(b'a', 3000));
        let err = format_status_error(StatusCode::FORBIDDEN, &reqwest::Method::GET, &body, 0);
        let want = String::from_utf8_lossy(&body[..2048]).trim().to_string();
        assert!(err.to_string().contains(&want), "{err}");
        assert!(err.to_string().contains('\u{FFFD}'));
    }

    /// `Result.Error` decodes a `Status` only when a decoder was negotiated
    /// for the response's media type; a `text/plain` JSON body is generic.
    #[test]
    fn status_body_with_undecodable_content_type_is_generic() {
        let body = r#"{"kind":"Status","status":"Failure","reason":"Forbidden","message":"nope","code":403}"#;
        let meta = |decodable: bool| ErrorMeta {
            retry_after: 0,
            text_response: !decodable,
            status_decoder: decodable.then_some(StatusDecoder::Json),
            content_type_error: None,
            target: RequestTarget::default(),
        };
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            body,
            meta(true),
        );
        assert_eq!(err.to_string(), "Error from server (Forbidden): nope");
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            body,
            meta(false),
        );
        // Generic 403 message is the (text) server message: the raw body.
        assert!(err.to_string().ends_with(&format!("): {body}")), "{err}");
    }

    /// YAML `Status` bodies decode through the negotiated YAML serializer; an
    /// unparseable `Content-Type` is `NewInternalError(mimeErr)`.
    #[test]
    fn status_yaml_and_bad_content_type() {
        let yaml = "kind: Status\nstatus: Failure\nreason: Forbidden\nmessage: nope\ncode: 403\n";
        let meta = |d, e| ErrorMeta {
            retry_after: 0,
            text_response: false,
            status_decoder: d,
            content_type_error: e,
            target: RequestTarget::default(),
        };
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            yaml,
            meta(Some(StatusDecoder::Yaml), None),
        );
        assert_eq!(err.to_string(), "Error from server (Forbidden): nope");
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            "x",
            meta(None, parse_media_type("text/plain; a=\"b").err()),
        );
        assert_eq!(
            err.to_string(),
            "Error from server (InternalError): Internal error occurred: mime: invalid media parameter"
        );
    }

    /// `StandardErrorMessage`'s Unauthorized special case (helpers.go:252-253),
    /// for both a decoded Status and a generic 401; the error stays typed.
    #[test]
    fn unauthorized_renders_you_must_be_logged_in() {
        let typed = |e: &anyhow::Error| {
            e.downcast_ref::<crate::api_status::ApiStatusError>()
                .is_some_and(|s| s.code == 401 && s.reason == "Unauthorized")
        };
        let body = r#"{"kind":"Status","status":"Failure","reason":"Unauthorized","message":"Unauthorized","code":401}"#;
        let err = format_status_error(StatusCode::UNAUTHORIZED, &reqwest::Method::GET, body, 0);
        assert_eq!(
            err.to_string(),
            "error: You must be logged in to the server (Unauthorized)"
        );
        assert!(typed(&err));
        let err = format_status_error(StatusCode::UNAUTHORIZED, &reqwest::Method::GET, "", 0);
        assert_eq!(
            err.to_string(),
            "error: You must be logged in to the server (the server has asked for the client to provide credentials)"
        );
        assert!(typed(&err));
    }

    #[test]
    fn generic_not_found_renders_like_standard_error_message() {
        use crate::api_status::is_not_found;
        for body in ["", "<html>not here</html>", "{\"kind\":\"Other\"}"] {
            let err = format_status_error(StatusCode::NOT_FOUND, &reqwest::Method::GET, body, 0);
            assert_eq!(
                err.to_string(),
                "Error from server (NotFound): the server could not find the requested resource",
                "body {body:?}"
            );
            assert!(is_not_found(&err));
        }
        // A decoded Status keeps its own message.
        let body = r#"{"kind":"Status","status":"Failure","reason":"NotFound","message":"pods \"x\" not found","code":404}"#;
        let err = format_status_error(StatusCode::NOT_FOUND, &reqwest::Method::GET, body, 0);
        assert_eq!(
            err.to_string(),
            "Error from server (NotFound): pods \"x\" not found"
        );
    }

    /// `newUnstructuredResponseError`: a non-text response carries "unknown"
    /// as the server message, a text one its trimmed, capped body.
    #[test]
    fn generic_error_server_message_follows_response_type() {
        let non_text = ErrorMeta {
            retry_after: 0,
            text_response: false,
            status_decoder: None,
            content_type_error: None,
            target: RequestTarget::default(),
        };
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            "binary junk",
            non_text,
        );
        assert_eq!(err.to_string(), "Error from server (Forbidden): unknown");
        let err = format_status_error(
            StatusCode::FORBIDDEN,
            &reqwest::Method::GET,
            "  forbidden by proxy \n",
            0,
        );
        assert_eq!(
            err.to_string(),
            "Error from server (Forbidden): forbidden by proxy"
        );
        // An unknown code below 500 has no reason.
        let err = format_status_error(StatusCode::IM_A_TEAPOT, &reqwest::Method::GET, "", 0);
        assert_eq!(
            err.to_string(),
            "Error from server: the server responded with the status code 418 but did not return more information"
        );
        // The body is capped at 2048 bytes.
        let long = "x".repeat(5000);
        let err = format_status_error(StatusCode::FORBIDDEN, &reqwest::Method::GET, &long, 0);
        assert_eq!(
            err.to_string().len(),
            "Error from server (Forbidden): ".len() + 2048
        );
    }

    #[test]
    fn retry_after_comes_from_status_details_or_header() {
        use crate::api_status::suggests_client_delay;
        // Body Status with details.retryAfterSeconds (Result.Error() keeps it).
        let body = r#"{"kind":"Status","status":"Failure","reason":"ServerTimeout","code":500,"details":{"retryAfterSeconds":7},"message":"m"}"#;
        let e = format_status_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &reqwest::Method::GET,
            body,
            0,
        );
        assert_eq!(suggests_client_delay(&e), Some(7));
        // Body Status without details: no suggestion, header ignored (client-go
        // only uses the header for the unstructured fallback error).
        let body = r#"{"kind":"Status","status":"Failure","reason":"InternalError","code":500,"message":"m"}"#;
        let e = format_status_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &reqwest::Method::GET,
            body,
            9,
        );
        assert_eq!(suggests_client_delay(&e), None);
        // Non-Status body: Details always set, carrying the Retry-After header.
        let e = format_status_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &reqwest::Method::GET,
            "oops",
            4,
        );
        assert_eq!(suggests_client_delay(&e), Some(4));
        let e = format_status_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &reqwest::Method::GET,
            "oops",
            0,
        );
        assert_eq!(suggests_client_delay(&e), None);
    }

    // Throwaway self-signed client cert + key (RSA-2048, CN=test-client),
    // generated once with `openssl req -x509 -newkey rsa:2048 -nodes` for the
    // mTLS identity test (#1578). Not used by any live endpoint.
    const TEST_CLIENT_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIDDTCCAfWgAwIBAgIUbg0wEZz4PWxhG6150TKdtY3RToUwDQYJKoZIhvcNAQEL
BQAwFjEUMBIGA1UEAwwLdGVzdC1jbGllbnQwHhcNMjYwNzA2MjIxNzU5WhcNMzYw
NzAzMjIxNzU5WjAWMRQwEgYDVQQDDAt0ZXN0LWNsaWVudDCCASIwDQYJKoZIhvcN
AQEBBQADggEPADCCAQoCggEBALx2Re8hobRJCZXb7KE5QWGTezVNKWz2Fc2dQhl5
ep/8KwjxpRTCLFulTyKdRompRs4PJwsszG4yxujW2ORdiXENmn4Hzph5r3BIU4kc
N3yOd7ATSe2wlsQPIf2QYVR4gSOvlDRkAugUt4QnUqVVn2gkRLa4pYfqJvcusEtP
T9xqxk6bJExwkU2n2lo/AWq5zl6WVPOUORh7/eXJjWtyzln5cGVulu0w56VZHDID
DKdSA6S9D04/jBEsL7W20AYYxi+rEttb6+TiJH0GrxEuZAK+Blwid5x8XcRyQ6Tz
TsOOBouR/jshSSVIXfVWEPqkD2+EWrFqtnUBgV5mblpSH1kCAwEAAaNTMFEwHQYD
VR0OBBYEFJlz3rKIHbaw0y3IrRu0jFbrku0YMB8GA1UdIwQYMBaAFJlz3rKIHbaw
0y3IrRu0jFbrku0YMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQELBQADggEB
AJoTqX4QPacZo4DE5eLEvM5RTYfXfk7PHGNveeCOUPT/EGMWXYD/6UrIZCALkhzx
2IHmrHPhAZnGGzY6/erbztorscz1Wew94+dKgQBJH5T6oaIkli777AfK7Lpq+kiw
XTsO4gVnylljtfBvudQAXZ6dsg3zRrYO++H2YgcsWLimi7cCKP6HZHnKCKD1etx/
4MVDaXxd6gaS+O3g9rYPIcbGLsF9p4hRWFjqjKJM7kmRp4WXzdt7C/aXI+wYVhCF
NoU2uWEbSHUCaOYCC+3NNmWCXS8JKT2zvfijPiW/eLgWM9gVYVX5YQtkZaq1fTBC
Ue8KW7NRFZVYv2Rw1Pg1g0g=
-----END CERTIFICATE-----
";
    const TEST_CLIENT_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQC8dkXvIaG0SQmV
2+yhOUFhk3s1TSls9hXNnUIZeXqf/CsI8aUUwixbpU8inUaJqUbODycLLMxuMsbo
1tjkXYlxDZp+B86Yea9wSFOJHDd8jnewE0ntsJbEDyH9kGFUeIEjr5Q0ZALoFLeE
J1KlVZ9oJES2uKWH6ib3LrBLT0/casZOmyRMcJFNp9paPwFquc5ellTzlDkYe/3l
yY1rcs5Z+XBlbpbtMOelWRwyAwynUgOkvQ9OP4wRLC+1ttAGGMYvqxLbW+vk4iR9
Bq8RLmQCvgZcInecfF3EckOk807DjgaLkf47IUklSF31VhD6pA9vhFqxarZ1AYFe
Zm5aUh9ZAgMBAAECggEAK4ILgZoMTIRrCdV4krzW1vm3ATZj2KOUI4CJTLvCfzI2
Vi2BLKJqHqsycn2IFgpGDhap7xbDyDIBQSoubsQYUYjwMGXJgGJhSeTsohPpTGBQ
ic3eLJkuqSsMMA9XpOpf99bWOmUXVbBIsKHqXsB+WUq8MUm97ztzjO+SpAQ2nd4D
ZaV7s77gNQtiTnERTyeML50UblxTbkm3LDxxcFFlFqn5wXWHxNJWrfyN12Du5Lpc
wzD8KkJsjV597bIPMuyLTBZhZGM3n+/SI9B18sZdHViUaoxQMXfFmrkKHlkjjD3I
IJBUz6c6jnplWPi7qFP4nc9iL2QKVEFVmk9fodAtXQKBgQD4RPlAlJGWfA32gP0H
KfSvo9yq+J1WUVO/MgHXVGa8nikAmMIDEbTeZpbjJbwyCakG/qtuiROePUEvbvRM
HaQkKxMKajEivdwdvhcLmVdLq4rHEGak5mPix5sKvkKHUVvX44as4RXVKwVaK9gj
+QeemIxRJSMh3KgGNSJSIWBjhQKBgQDCVI65wZlPqr8P7ujNpKHANs00yGgKKYrF
xPkyLMaP7skZURMtrq+qB3JMZ+qvOJP+QmvF+3aPKHA5/hzZr5C/F+Az4WKODBVG
REDy6MG/bNNFVY984NhqKRbPvCCcg0jAfsJlyZmCFes34OQtYOmcat10oLHCloT1
0XrMMuyCxQKBgQDC2A7uOitQeSfUMENkne7k8as7m0aP+d/KDAsZ3amLmmz/hOOu
2PSkHsuIlZLvillXngMZCweUhupjuaaNHi42HIAjClhptavMw+T+O2ghgQ23UQ3d
mNsHnjP16H/6B0YXVv/ZKgWieNMIg6RsBwON2pc1D/pUlwJfbM/0uTEWqQKBgQDC
CKX96cWHm2hso1LGSlTLVKyuwE/JndMXR2a+Z6DXhEg9RAuPOHXjos3IZpYY4Lg8
TtvHch7eMDVmYkkyPi+b7l4Jz0iVppDzeSEUqb0Swrls6FJ+EQ9laKODRkeVnyxc
L/UwpwvkrLgRMjcC7Fo1uSpn0i/LqHkX7VLcYxhuNQKBgQDsVFcFNZVKSQIkR0p9
lq2scfEWl+7k3MBexUAC3xDPw2ItVOeJR1PXpJqqRUICTp8jc4MBRjzPR27ZKfBb
o2Wx1kwClW9YuBRA6HmLA3xFZqtKWCLy+LLDEMjlnGxuANyz6OeYCo9VPIiDCBHk
pYMXass1aOZuRtmE5ibX9iPpBQ==
-----END PRIVATE KEY-----
";

    // #1578: a client cert + key pair yields a usable client (reqwest parses the
    // combined cert+key PEM into a rustls Identity). Mirrors upstream client-go
    // `tls.X509KeyPair(c.TLS.CertData, c.TLS.KeyData)` (transport.go:137).
    #[test]
    fn test_with_tls_client_identity_ok() {
        let client = ApiClient::with_tls(
            "https://localhost:6443",
            false,
            None,
            Some(TEST_CLIENT_CERT_PEM.as_bytes().to_vec()),
            Some(TEST_CLIENT_KEY_PEM.as_bytes().to_vec()),
            None,
        );
        assert!(
            client.is_ok(),
            "cert+key pair must build a client: {:?}",
            client.err()
        );
    }

    // #1578: cert without key (or vice-versa) is a misconfig. Mirrors upstream's
    // pair guard (config.go `HasCertAuth`: both cert AND key must be present).
    #[test]
    fn test_with_tls_cert_without_key_errs() {
        let cert_only = ApiClient::with_tls(
            "https://localhost:6443",
            false,
            None,
            Some(TEST_CLIENT_CERT_PEM.as_bytes().to_vec()),
            None,
            None,
        );
        assert!(cert_only.is_err(), "cert without key must error");

        let key_only = ApiClient::with_tls(
            "https://localhost:6443",
            false,
            None,
            None,
            Some(TEST_CLIENT_KEY_PEM.as_bytes().to_vec()),
            None,
        );
        assert!(key_only.is_err(), "key without cert must error");
    }

    // ---- per-controller rate limiting (#1863) -------------------------------

    /// Minimal HTTP/1.1 server answering every request with `{}`; returns its
    /// base URL. Real time: the limiter's sleeps are tokio timers.
    async fn spawn_ok_server() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {
                                let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}";
                                if sock.write_all(resp.as_bytes()).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
        });
        format!("http://{addr}")
    }

    /// The whole point of #1863: two clients cloned from one skeleton must not
    /// share tokens. Upstream clones the config per controller
    /// (controller-manager clientbuilder/client_builder.go:40-47) and
    /// `RESTClientFor` builds a fresh limiter for each (rest/config.go:370-381).
    #[tokio::test(start_paused = true)]
    async fn for_controller_clients_do_not_share_tokens() {
        let skeleton = ApiClient::new("http://127.0.0.1:1", true, None)
            .unwrap()
            .with_rate_limit(10.0, 1.0);
        let a = skeleton.for_controller("a");
        let b = skeleton.for_controller("b");

        assert!(!Arc::ptr_eq(&a.limiter, &b.limiter));
        assert!(!Arc::ptr_eq(&a.limiter, &skeleton.limiter));
        assert_eq!(a.limiter.qps(), 10.0, "clone keeps the skeleton's QPS");
        assert_eq!(a.limiter.burst(), 1.0, "clone keeps the skeleton's burst");

        // Exhaust A's burst and queue a lot more behind it.
        for _ in 0..50 {
            a.limiter.acquire().await;
        }
        // B still has its full burst: no time passes.
        let start = tokio::time::Instant::now();
        b.limiter.acquire().await;
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    }

    /// An `ApiClient` that never opted in must behave exactly as before the
    /// limiter existed, so kubelet/scheduler/kubectl are untouched.
    #[tokio::test(start_paused = true)]
    async fn default_client_is_unthrottled() {
        let c = ApiClient::new("http://127.0.0.1:1", true, None).unwrap();
        let start = tokio::time::Instant::now();
        for _ in 0..1000 {
            c.limiter.acquire().await;
        }
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
        let d = c.for_controller("x");
        for _ in 0..1000 {
            d.limiter.acquire().await;
        }
        assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    }

    /// `rest.RESTClientFor` (rest/config.go:370-381): `QPS == 0` is
    /// `DefaultQPS` (5), `Burst == 0` is `DefaultBurst` (10), and only a
    /// negative QPS disables throttling.
    #[test]
    fn client_go_rate_limit_applies_the_rest_config_defaults() {
        let limits = |qps: f64, burst: f64| {
            let c = ApiClient::new("http://localhost:1", true, None)
                .unwrap()
                .with_client_go_rate_limit(qps, burst);
            (c.limiter.qps(), c.limiter.burst())
        };
        assert_eq!(limits(0.0, 0.0), (5.0, 10.0));
        assert_eq!(limits(50.0, 100.0), (50.0, 100.0));
        assert_eq!(limits(7.0, 0.0), (7.0, 10.0));
        assert_eq!(limits(0.0, 3.0), (5.0, 3.0));
        // QPS -1 is "no limiter" (the kubelet heartbeat client).
        assert!(limits(-1.0, 0.0).0 <= 0.0);
    }

    /// `Request.Do(ctx)` / `Watch(ctx)`: cancelling the context ends the open
    /// watches and fails the requests, one still reading its body included, of
    /// the client and of its clones.
    #[tokio::test]
    async fn cancelling_the_context_ends_watches_and_fails_requests() {
        use futures::StreamExt;
        use std::time::Duration;
        // `/watch` sends its headers and one chunk, then stays open.
        let app = axum::Router::new()
            .route(
                "/watch",
                axum::routing::get(|| async {
                    let chunks = futures::stream::once(async { Ok::<_, std::io::Error>("a\n") })
                        .chain(futures::stream::pending());
                    axum::body::Body::from_stream(chunks)
                }),
            )
            // Headers and a part of the body, then nothing.
            .route(
                "/stall",
                axum::routing::get(|| async {
                    let chunks = futures::stream::once(async { Ok::<_, std::io::Error>("{") })
                        .chain(futures::stream::pending());
                    let json = [(axum::http::header::CONTENT_TYPE, "application/json")];
                    (json, axum::body::Body::from_stream(chunks))
                }),
            )
            .route(
                "/x",
                axum::routing::get(|| async { axum::Json(serde_json::json!({})) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let context = kubernetes_rs_common::signal::ShutdownContext::new();
        let client = ApiClient::new(&base, true, None)
            .unwrap()
            .with_context(context.clone())
            .for_controller("a");

        let mut watch = client.get_stream("/watch").await.unwrap().bytes_stream();
        assert_eq!(watch.next().await.unwrap().unwrap(), "a\n");
        let _: serde_json::Value = client.get("/x").await.unwrap();

        let stalled = client.for_controller("b");
        let stalled =
            tokio::spawn(async move { stalled.get::<serde_json::Value>("/stall").await.is_err() });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!stalled.is_finished());

        context.cancel();
        let end = tokio::time::timeout(Duration::from_secs(5), watch.next()).await;
        assert!(end.expect("the watch ends").unwrap().is_err());
        assert!(watch.next().await.is_none());
        let stalled = tokio::time::timeout(Duration::from_secs(5), stalled).await;
        assert!(stalled.expect("the request ends").unwrap());
        let err = client.get::<serde_json::Value>("/x").await.unwrap_err();
        assert!(err.to_string().contains("context canceled"), "{err}");
        assert!(client.get_stream("/watch").await.is_err());
    }

    /// `tryThrottle(ctx)`: a request waiting for a rate limit token ends with
    /// the client's context.
    #[tokio::test]
    async fn cancelling_the_context_ends_a_rate_limit_wait() {
        use std::time::Duration;
        let context = kubernetes_rs_common::signal::ShutdownContext::new();
        // One token, the next in 1000s; nothing is ever sent.
        let client = ApiClient::new("http://127.0.0.1:1", true, None)
            .unwrap()
            .with_rate_limit(0.001, 1.0)
            .with_context(context.clone());
        client.limiter.acquire().await;

        // A clone of the client, sharing its (spent) token bucket.
        let mut waiting = client.for_controller("");
        waiting.limiter = Arc::clone(&client.limiter);
        let waiting = tokio::spawn(async move { waiting.get::<serde_json::Value>("/x").await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!waiting.is_finished());

        context.cancel();
        let result = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("the wait ends");
        let err = result.unwrap().unwrap_err().to_string();
        assert!(
            err.contains("client rate limiter Wait returned an error: context canceled"),
            "{err}"
        );
    }

    /// End to end over real HTTP: the limiter is wired into the request path,
    /// one client's wait does not delay its sibling, and watches are exempt
    /// (client-go rest/request.go:763-764).
    #[tokio::test]
    async fn requests_are_throttled_per_client_and_watches_are_exempt() {
        use std::time::{Duration, Instant};
        let base = spawn_ok_server().await;
        // 2 QPS, burst 1: the second request on one client waits ~500ms.
        let skeleton = ApiClient::new(&base, true, None)
            .unwrap()
            .with_rate_limit(2.0, 1.0);
        let a = skeleton.for_controller("a");
        let b = skeleton.for_controller("b");

        let _: serde_json::Value = a.get("/x").await.unwrap(); // spends A's burst

        let t = Instant::now();
        let _: serde_json::Value = b.get("/x").await.unwrap(); // B's own burst
        assert!(
            t.elapsed() < Duration::from_millis(300),
            "B must not wait on A's exhausted bucket: {:?}",
            t.elapsed()
        );

        // Watches take no token even from the exhausted client A.
        let t = Instant::now();
        for _ in 0..3 {
            a.get_stream("/x").await.unwrap();
        }
        assert!(
            t.elapsed() < Duration::from_millis(300),
            "watch streams must not be throttled: {:?}",
            t.elapsed()
        );

        // A's next CRUD request has to wait for a token.
        let t = Instant::now();
        let _: serde_json::Value = a.get("/x").await.unwrap();
        assert!(
            t.elapsed() >= Duration::from_millis(400),
            "A's second request must be throttled: {:?}",
            t.elapsed()
        );
    }
    /// A server that records each request head and answers `{}`.
    async fn spawn_capture_server() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rec = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let rec = rec.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = sock.read(&mut buf).await {
                        if n == 0 {
                            return;
                        }
                        rec.lock()
                            .unwrap()
                            .push(String::from_utf8_lossy(&buf[..n]).to_lowercase());
                        let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}";
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (format!("http://{addr}"), seen)
    }

    /// `impersonatingRoundTripper.RoundTrip` (round_trippers.go:247-267): the
    /// extra headers are sent on every request, repeated names included.
    #[tokio::test]
    async fn extra_headers_are_sent_on_every_request() {
        let (base, seen) = spawn_capture_server().await;
        let c = ApiClient::new(&base, true, Some("tok".into()))
            .unwrap()
            .with_extra_headers(vec![
                ("Impersonate-User".into(), "alice".into()),
                ("Impersonate-Group".into(), "g1".into()),
                ("Impersonate-Group".into(), "g2".into()),
            ]);
        let _: serde_json::Value = c.get("/x").await.unwrap();
        let _ = c.get_stream("/x").await.unwrap();
        let heads = seen.lock().unwrap().clone();
        assert_eq!(heads.len(), 2);
        for h in heads {
            assert!(h.contains("impersonate-user: alice"), "{h}");
            assert!(h.contains("impersonate-group: g1"), "{h}");
            assert!(h.contains("impersonate-group: g2"), "{h}");
            assert!(h.contains("authorization: bearer tok"), "{h}");
        }
    }

    /// `HTTPWrappersForConfig` (round_trippers.go:49-60): basic auth when
    /// there is no token, an error when both are set.
    #[tokio::test]
    async fn basic_auth_is_sent_and_conflicts_with_a_token() {
        let (base, seen) = spawn_capture_server().await;
        let c = ApiClient::new(&base, true, None)
            .unwrap()
            .with_basic_auth("u", "p")
            .unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        // base64("u:p")
        assert!(seen.lock().unwrap()[0].contains("authorization: basic dtpw"));
        let err = ApiClient::new(&base, true, Some("t".into()))
            .unwrap()
            .with_basic_auth("u", "p")
            .err()
            .unwrap();
        assert_eq!(
            err.to_string(),
            "username/password or bearer token may be set, but not both"
        );
    }
}
