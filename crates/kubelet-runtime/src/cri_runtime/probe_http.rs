//! The HTTP prober (pkg/probe/http) and the lifecycle `httpGet` request.
//! Written on hyper's connection API because the request must carry exactly the
//! headers of `newProbeRequest`, including none of a default `Accept`, and must
//! never go through a proxy.

use std::sync::Arc;

use http::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, CONNECTION, HOST, LOCATION};
use http::header::{REFERER, USER_AGENT};
use http_body_util::{BodyExt, Empty};
use hyper_util::rt::TokioIo;
use kubernetes_rs_common::resources::pod::HTTPHeader;
use tokio::io::{AsyncRead, AsyncWrite};
use url::Url;

/// `maxRespBodyLength` (pkg/probe/http/http.go).
const MAX_BODY: usize = 10 * 1024;

pub struct ProbeResponse {
    pub status: u16,
    pub body: String,
}

type Error = Box<dyn std::error::Error + Send + Sync>;

/// `newProbeRequest` (pkg/probe/http/request.go).
fn probe_headers(configured: &[HTTPHeader], purpose: &str) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    for h in configured {
        headers.append(
            HeaderName::from_bytes(h.name.as_bytes())?,
            HeaderValue::from_str(&h.value)?,
        );
    }
    if !headers.contains_key(USER_AGENT) {
        let agent = format!("kube-{purpose}/1.35");
        headers.insert(USER_AGENT, HeaderValue::from_str(&agent)?);
    } else if headers.get(USER_AGENT).is_some_and(|v| v.is_empty()) {
        // Go's transport writes no empty `User-Agent`.
        headers.remove(USER_AGENT);
    }
    if !headers.contains_key(ACCEPT) {
        headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
    } else if headers.get(ACCEPT).is_some_and(|v| v.is_empty()) {
        headers.remove(ACCEPT);
    }
    Ok(headers)
}

/// `GET url` as `DoHTTPProbe` does it: certificates are not verified, one
/// connection per request, and redirects follow `RedirectChecker` (same
/// hostname only, at most 10). `authority` is the first request's `Host`.
pub async fn get(
    url: Url,
    authority: String,
    configured: &[HTTPHeader],
) -> Result<ProbeResponse, Error> {
    let headers = probe_headers(configured, "probe")?;
    follow(url, authority, headers, Dialer::Probe).await
}

/// The request of an `httpGet` lifecycle handler (`runHTTPHandler`,
/// pkg/kubelet/lifecycle/handlers.go). Its client checks redirects like the
/// prober's, `RedirectChecker(false)` (kubelet.go:591-596).
pub async fn lifecycle_get(
    url: Url,
    authority: String,
    configured: &[HTTPHeader],
) -> Result<ProbeResponse, Error> {
    let headers = probe_headers(configured, "lifecycle")?;
    follow(url, authority, headers, Dialer::Lifecycle).await
}

/// The prober's client dials with `ProbeDialer` (pkg/probe/http/http.go:58),
/// the lifecycle handlers' client with the default dialer (kubelet.go:591).
#[derive(Clone, Copy)]
enum Dialer {
    Probe,
    Lifecycle,
}

async fn follow(
    mut url: Url,
    authority: String,
    mut headers: HeaderMap,
    dialer: Dialer,
) -> Result<ProbeResponse, Error> {
    let mut host = match headers.remove(HOST) {
        Some(v) if !v.is_empty() => v,
        _ => HeaderValue::from_str(&authority)?,
    };
    let mut previous: Vec<Url> = Vec::new();
    loop {
        let mut request_headers = headers.clone();
        request_headers.insert(HOST, host.clone());
        request_headers.insert(CONNECTION, HeaderValue::from_static("close"));
        let response = send(&url, request_headers, dialer).await?;
        let status = response.status().as_u16();
        let next = match response.headers().get(LOCATION) {
            Some(location) if matches!(status, 301 | 302 | 303 | 307 | 308) => {
                let location = location.to_str()?;
                Some((url.join(location)?, Url::parse(location).is_err()))
            }
            _ => None,
        };
        if let Some((next, relative)) = next {
            previous.push(url.clone());
            if !super::probe::redirect_is_non_local(&next, &previous) {
                if previous.len() >= 10 {
                    return Err("stopped after 10 redirects".into());
                }
                // A `Host` override survives relative redirects only.
                if !relative {
                    host = HeaderValue::from_str(
                        &next[url::Position::BeforeHost..url::Position::AfterPort],
                    )?;
                }
                if !(url.scheme() == "https" && next.scheme() == "http") {
                    headers.insert(REFERER, HeaderValue::from_str(url.as_str())?);
                }
                url = next;
                continue;
            }
        }
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while bytes.len() < MAX_BODY {
            let Some(frame) = body.frame().await else {
                break;
            };
            if let Ok(data) = frame?.into_data() {
                bytes.extend_from_slice(&data);
            }
        }
        bytes.truncate(MAX_BODY);
        return Ok(ProbeResponse {
            status,
            body: String::from_utf8_lossy(&bytes).into_owned(),
        });
    }
}

async fn send(
    url: &Url,
    headers: HeaderMap,
    dialer: Dialer,
) -> Result<http::Response<hyper::body::Incoming>, Error> {
    let host = url.host_str().ok_or("no host in probe URL")?;
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = url.port_or_known_default().ok_or("no port in probe URL")?;
    let target = &url[url::Position::BeforePath..url::Position::AfterQuery];
    let mut request = http::Request::get(target).body(Empty::<bytes::Bytes>::new())?;
    *request.headers_mut() = headers;
    match dialer {
        Dialer::Probe => {
            let tcp = super::probe_dialer::dial((host, port)).await?;
            connect(url.scheme(), host, tcp, request).await
        }
        Dialer::Lifecycle => {
            let tcp = tokio::net::TcpStream::connect((host, port)).await?;
            connect(url.scheme(), host, tcp, request).await
        }
    }
}

/// TLS for `https`, then the exchange.
async fn connect<S>(
    scheme: &str,
    host: &str,
    tcp: S,
    request: http::Request<Empty<bytes::Bytes>>,
) -> Result<http::Response<hyper::body::Incoming>, Error>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    match scheme {
        "https" => {
            let name = rustls::pki_types::ServerName::try_from(host.to_string())?;
            let tls = tokio_rustls::TlsConnector::from(insecure_tls_config()?)
                .connect(name, tcp)
                .await?;
            exchange(tls, request).await
        }
        _ => exchange(tcp, request).await,
    }
}

async fn exchange<S>(
    stream: S,
    request: http::Request<Empty<bytes::Bytes>>,
) -> Result<http::Response<hyper::body::Incoming>, Error>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    Ok(sender.send_request(request).await?)
}

/// `tls.Config{InsecureSkipVerify: true}` (pkg/probe/http/http.go `New`).
fn insecure_tls_config() -> Result<Arc<rustls::ClientConfig>, Error> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerify {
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
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
