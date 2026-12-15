//! The transport an admission or conversion webhook call goes over.
//!
//! Ported from:
//! - `staging/src/k8s.io/apiserver/pkg/util/webhook/client.go`
//!   (`ClientManager.HookClient` / `hookClientConfig`): a `clientConfig.service`
//!   is reached at `<name>.<namespace>.svc:<port>` with the TLS server name set
//!   to that host, and its `rest.Config.Dial` swaps that address for the one
//!   `ServiceResolver.ResolveEndpoint` returns; a `clientConfig.url` is dialed
//!   as given (port 443 when none).
//! - `staging/src/k8s.io/apiserver/pkg/util/webhook/authentication.go`
//!   (`NewDefaultAuthenticationInfoResolverWrapper`): with an egress selector
//!   the dial for a service is `Lookup(Cluster)` and for a URL is
//!   `Lookup(ControlPlane)`.
//!
//! The api-server installs the egress-aware transport at start-up; without one
//! the [`ReqwestTransport`] default (direct dial) is used, which is what the
//! crate's own tests run over.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// `admissionregistrationv1.ServiceReference`, with the port defaulted to 443.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRef {
    pub namespace: String,
    pub name: String,
    pub port: i32,
}

impl ServiceRef {
    /// `serverName` in `hookClientConfig`: `<name>.<namespace>.svc`.
    pub fn server_name(&self) -> String {
        format!("{}.{}.svc", self.name, self.namespace)
    }

    /// `host` in `hookClientConfig`: `net.JoinHostPort(serverName, port)`.
    pub fn host_port(&self) -> String {
        format!("{}:{}", self.server_name(), self.port)
    }
}

/// What `cfg.Dial` does with the service address.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Dial {
    /// Dial the URL's own host and port.
    #[default]
    Default,
    /// `ServiceResolver.ResolveEndpoint` returned this `host:port`.
    Resolved(String),
    /// `ServiceResolver.ResolveEndpoint` failed; `cfg.Dial` returns the error.
    Failed(String),
}

/// Which plugin's `AuthenticationInfoResolver` a call uses: each webhook plugin
/// has its own `kubeConfigFile`; other callers (CRD conversion webhooks) use an
/// empty resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Plugin {
    #[default]
    None,
    Validating,
    Mutating,
}

/// Where one webhook call goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookTarget {
    /// The request URL (for a service `https://<name>.<ns>.svc:<port><path>`).
    pub url: String,
    /// Set when the config is a `clientConfig.service`.
    pub service: Option<ServiceRef>,
    pub dial: Dial,
    pub plugin: Plugin,
}

impl WebhookTarget {
    /// A `clientConfig.url`.
    /// The `<host>:<port>` the credentials resolver is asked about: the
    /// service's `<name>.<ns>.svc:<port>`, or the URL's host and port
    /// (`ClientConfigFor(hostPort)`).
    pub fn credentials_key(&self) -> String {
        if let Some(s) = &self.service {
            return s.host_port();
        }
        let rest = self
            .url
            .split_once("://")
            .map_or(self.url.as_str(), |x| x.1);
        let authority = rest.split(['/', '?']).next().unwrap_or("");
        // `u.Host` carries no userinfo (client.go:225).
        let host = authority.rsplit('@').next().unwrap_or(authority);
        // client.go:226-228: no port means the default https port.
        let has_port = match host.strip_prefix('[') {
            Some(v6) => v6.contains("]:"),
            None => host.contains(':'),
        };
        if has_port {
            host.to_string()
        } else {
            format!("{host}:443")
        }
    }

    /// The effective cluster `hookClientConfig` builds (client.go:187-196,
    /// :225-229): the service's `https://<name>.<ns>.svc:<port>` with that
    /// service name as the TLS server name, or the URL's scheme and host, plus
    /// the `caBundle` as the CA.
    pub fn exec_cluster(&self, ca_bundle: Option<&[u8]>) -> crate::auth_info::ExecCluster {
        let (server, tls_server_name) = match &self.service {
            Some(s) => (format!("https://{}", s.host_port()), s.server_name()),
            None => {
                let (scheme, rest) = self.url.split_once("://").unwrap_or(("https", &self.url));
                let authority = rest.split(['/', '?']).next().unwrap_or("");
                (format!("{scheme}://{authority}"), String::new())
            }
        };
        crate::auth_info::ExecCluster {
            server,
            tls_server_name,
            certificate_authority_data: ca_bundle.map(<[u8]>::to_vec).unwrap_or_default(),
        }
    }

    pub fn from_url(url: String) -> Self {
        Self {
            url,
            service: None,
            dial: Dial::Default,
            plugin: Plugin::None,
        }
    }
}

impl std::fmt::Display for WebhookTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.url)
    }
}

/// One POST of a JSON body.
pub struct WebhookHttpRequest<'a> {
    /// `target.url` already carries the `?timeout=<n>s` query.
    pub target: &'a WebhookTarget,
    pub body: Vec<u8>,
    pub timeout: Duration,
    /// PEM of `clientConfig.caBundle`.
    pub ca_bundle: Option<&'a [u8]>,
    /// The kubeconfig user's credentials for this webhook
    /// (`AuthenticationInfoResolver`), anonymous by default.
    pub credentials: &'a crate::auth_info::ClientCredentials,
}

impl WebhookHttpRequest<'_> {
    /// The trust roots of the `rest.Config`: the resolved config's `CAData`
    /// followed by the `caBundle` (client.go:152-155). `None` means the
    /// system roots.
    pub fn root_ca_pem(&self) -> Option<Vec<u8>> {
        let mut pem = self.credentials.tls_ca_pem.clone().unwrap_or_default();
        if let Some(b) = self.ca_bundle {
            if !pem.is_empty() {
                pem.push(b'\n');
            }
            pem.extend_from_slice(b);
        }
        (!pem.is_empty()).then_some(pem)
    }
}

#[derive(Debug)]
pub struct WebhookHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// A failed exchange: what the dispatcher folds into `ErrCallingWebhook`.
#[derive(Debug, Default)]
pub struct WebhookHttpError {
    pub message: String,
    /// The wrapped causes, outermost first.
    pub causes: Vec<String>,
    pub timeout: bool,
    /// The failure was establishing the connection.
    pub connect: bool,
}

pub type TransportFuture<'a> =
    Pin<Box<dyn Future<Output = Result<WebhookHttpResponse, WebhookHttpError>> + Send + 'a>>;

pub trait WebhookTransport: Send + Sync {
    fn post_json<'a>(&'a self, req: WebhookHttpRequest<'a>) -> TransportFuture<'a>;
}

static TRANSPORT: OnceLock<Arc<dyn WebhookTransport>> = OnceLock::new();

/// Installs the process-wide transport; the first one wins.
pub fn set_transport(transport: Arc<dyn WebhookTransport>) {
    let _ = TRANSPORT.set(transport);
}

/// The installed transport, or the direct-dial default.
pub fn transport() -> Arc<dyn WebhookTransport> {
    TRANSPORT
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(ReqwestTransport))
}

/// The default transport: reqwest dialing directly.
pub struct ReqwestTransport;

impl WebhookTransport for ReqwestTransport {
    fn post_json<'a>(&'a self, req: WebhookHttpRequest<'a>) -> TransportFuture<'a> {
        Box::pin(async move {
            let mut builder = reqwest::Client::builder()
                .timeout(req.timeout)
                .connect_timeout(Duration::from_secs(2));
            // A CA bundle is the whole trust pool (Go's `rootCertPool(caData)`)
            // and verification stays on: the bundle adds trust, it never turns
            // verification off.
            if let Some(ca_data) = req.root_ca_pem() {
                let certs = reqwest::Certificate::from_pem_bundle(&ca_data).map_err(|e| {
                    WebhookHttpError {
                        message: format!("unable to load root certificates: {e}"),
                        ..Default::default()
                    }
                })?;
                if certs.is_empty() {
                    return Err(WebhookHttpError {
                        message: "unable to load root certificates: no valid certificates found"
                            .into(),
                        ..Default::default()
                    });
                }
                builder = builder.tls_built_in_root_certs(false);
                for cert in certs {
                    builder = builder.add_root_certificate(cert);
                }
            }
            match &req.target.dial {
                Dial::Resolved(addr) => {
                    let host = req
                        .target
                        .service
                        .as_ref()
                        .map(ServiceRef::server_name)
                        .unwrap_or_default();
                    if let Ok(sock) = addr.parse::<std::net::SocketAddr>() {
                        builder = builder.resolve(&host, sock);
                    }
                }
                Dial::Failed(e) => {
                    return Err(WebhookHttpError {
                        message: format!("Post \"{}\": {e}", req.target.url),
                        connect: true,
                        ..Default::default()
                    });
                }
                Dial::Default => {}
            }
            if let Some(pem) = &req.credentials.client_identity_pem {
                match reqwest::Identity::from_pem(pem) {
                    Ok(id) => builder = builder.identity(id),
                    Err(e) => {
                        return Err(WebhookHttpError {
                            message: format!("invalid webhook client certificate: {e}"),
                            ..Default::default()
                        })
                    }
                }
            }
            // `TLSClientConfig.ServerName`: reqwest takes SNI and the verified
            // name from the URL host, so dial the real address under the
            // override name and keep the original `Host` header.
            let mut url = req.target.url.clone();
            let mut host_header = None;
            if let Some(name) = &req.credentials.tls_server_name {
                let mut u = reqwest::Url::parse(&url).map_err(|e| WebhookHttpError {
                    message: format!("invalid webhook URL: {e}"),
                    ..Default::default()
                })?;
                let host = u.host_str().unwrap_or_default().to_string();
                let port = u.port_or_known_default().unwrap_or(443);
                let sock = match &req.target.dial {
                    Dial::Resolved(addr) => addr.parse::<std::net::SocketAddr>().ok(),
                    _ => None,
                };
                let sock = match sock {
                    Some(s) => Some(s),
                    None => tokio::net::lookup_host((host.as_str(), port))
                        .await
                        .ok()
                        .and_then(|mut a| a.next()),
                };
                if let Some(sock) = sock {
                    builder = builder.resolve(name, sock);
                }
                host_header = Some(match u.port() {
                    Some(p) => format!("{host}:{p}"),
                    None => host,
                });
                u.set_host(Some(name)).map_err(|e| WebhookHttpError {
                    message: format!("invalid TLS server name {name:?}: {e}"),
                    ..Default::default()
                })?;
                url = u.to_string();
            }
            let client = builder.build().map_err(|e| WebhookHttpError {
                message: format!("Failed to create HTTP client: {e}"),
                ..Default::default()
            })?;
            let mut post = client.post(&url).header("content-type", "application/json");
            if let Some(h) = host_header {
                post = post.header("host", h);
            }
            for (k, v) in req.credentials.request_headers() {
                post = post.header(k, v);
            }
            let resp = post.body(req.body).send().await.map_err(|e| {
                let mut causes = Vec::new();
                let mut source = std::error::Error::source(&e);
                while let Some(cause) = source {
                    causes.push(cause.to_string());
                    source = cause.source();
                }
                WebhookHttpError {
                    message: e.to_string(),
                    causes,
                    timeout: e.is_timeout(),
                    connect: e.is_connect(),
                }
            })?;
            let status = resp.status().as_u16();
            let body = resp.bytes().await.map_err(|e| WebhookHttpError {
                message: format!("Failed to read webhook response body: {e}"),
                ..Default::default()
            })?;
            Ok(WebhookHttpResponse {
                status,
                body: body.to_vec(),
            })
        })
    }
}

#[cfg(test)]
mod credentials_key_tests {
    use super::*;

    /// client.go:225-228: `u.Host` (no userinfo), default port 443.
    #[test]
    fn url_key_has_no_userinfo_and_defaults_the_port() {
        let k = |u: &str| WebhookTarget::from_url(u.into()).credentials_key();
        assert_eq!(
            k("https://user:pw@hook.example.com/x"),
            "hook.example.com:443"
        );
        assert_eq!(
            k("https://hook.example.com:8443/x?a=b"),
            "hook.example.com:8443"
        );
        assert_eq!(k("https://[::1]/x"), "[::1]:443");
        assert_eq!(k("https://[::1]:9/x"), "[::1]:9");
    }
}
