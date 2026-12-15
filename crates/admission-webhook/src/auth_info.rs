//! The webhook client's credentials: the `AuthenticationInfoResolver` of
//! `staging/src/k8s.io/apiserver/pkg/util/webhook/authentication.go`
//! (`NewDefaultAuthenticationInfoResolver`, `defaultAuthenticationInfoResolver`
//! `.clientConfig`, `restConfigFromKubeconfig`), fed by the `kubeConfigFile` of
//! the webhook plugins' configuration
//! (`admission/plugin/webhook/config/kubeconfig.go` `LoadConfig`).
//!
//! The kubeconfig's `users` are keyed by the webhook's `<service>.<ns>.svc[:port]`
//! (or a `*.` wildcard of it); the matching user's credentials are sent with
//! every call to that webhook.
//!
//! Exec credential plugins run through [`crate::exec_credential`]. The apiserver
//! wrapper's loopback client config (`NewDefaultAuthenticationInfoResolverWrapper`)
//! is [`set_loopback_credentials`]: its bearer token is accepted by the
//! authentication chain as `system:apiserver` (`system:masters`). The loopback
//! config's own TLS settings (CA, `apiserver-loopback-client` server name) are
//! not ported: the webhook's `caBundle` still verifies the server.

use crate::transport::Plugin;
use base64::Engine;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::OnceLock;

/// The credential fields of a kubeconfig user that `restConfigFromKubeconfig`
/// copies into the `rest.Config`.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case", default)]
pub struct AuthInfo {
    pub token: String,
    pub token_file: String,
    pub username: String,
    pub password: String,
    pub client_certificate: String,
    pub client_certificate_data: String,
    pub client_key: String,
    pub client_key_data: String,
    #[serde(rename = "as")]
    pub impersonate: String,
    #[serde(rename = "as-uid")]
    pub impersonate_uid: String,
    #[serde(rename = "as-groups")]
    pub impersonate_groups: Vec<String>,
    #[serde(rename = "as-user-extra")]
    pub impersonate_user_extra: HashMap<String, Vec<String>>,
    pub exec: Option<serde_json::Value>,
    pub auth_provider: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct NamedAuthInfo {
    name: String,
    #[serde(default)]
    user: AuthInfo,
}

#[derive(Debug, Deserialize)]
struct NamedContext {
    name: String,
    #[serde(default)]
    context: ContextEntry,
}

#[derive(Debug, Default, Deserialize)]
struct ContextEntry {
    #[serde(default)]
    user: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RawKubeconfig {
    #[serde(default)]
    users: Vec<NamedAuthInfo>,
    #[serde(default)]
    contexts: Vec<NamedContext>,
    #[serde(default)]
    current_context: String,
}

/// The effective cluster of a webhook client: what `ConfigToExecCluster`
/// (client-go/rest/exec.go:31-61) reads from the final `rest.Config` for an
/// exec plugin with `provideClusterInfo`. The webhook config carries no proxy,
/// no insecure flag, no compression opt-out and no cluster extension
/// (`ExecProvider.Config` is only filled by clientcmd from a cluster entry).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecCluster {
    /// `rest.Config.Host`.
    pub server: String,
    /// `rest.Config.ServerName`.
    pub tls_server_name: String,
    /// `rest.Config.CAData`: the resolved config's CA followed by `caBundle`.
    pub certificate_authority_data: Vec<u8>,
}

/// The resolved credentials of one webhook (the relevant part of the
/// `rest.Config` `restConfigFromKubeconfig` builds).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientCredentials {
    pub bearer_token: Option<String>,
    /// `rest.Config.BearerTokenFile`: client-go re-reads it (at most every
    /// minute) and falls back to `bearer_token` when it cannot be read.
    pub bearer_token_file: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    /// PEM of the client certificate and key (certificate first).
    pub client_identity_pem: Option<Vec<u8>>,
    pub impersonate: Option<Impersonation>,
    /// `rest.Config.TLSClientConfig.CAData` of the resolved config: trusted
    /// before the webhook's `caBundle` (client.go:152-155 appends the bundle
    /// to the existing `CAData`). The loopback client's CA.
    pub tls_ca_pem: Option<Vec<u8>>,
    /// `rest.Config.TLSClientConfig.ServerName`: SNI and the name the server
    /// certificate is verified against; client.go:193-196 only sets the
    /// service name when this is empty.
    pub tls_server_name: Option<String>,
    /// Set when `bearer_token` / `client_identity_pem` came from an exec
    /// plugin: lets a 401 force a rotation ([`Self::on_unauthorized`]).
    pub exec_refresh: Option<crate::exec_credential::ExecRefresh>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Impersonation {
    pub user_name: String,
    pub uid: String,
    pub groups: Vec<String>,
    pub extra: HashMap<String, Vec<String>>,
}

impl ClientCredentials {
    /// `roundTripper.RoundTrip` (exec.go:378-382): on an HTTP 401 the exec
    /// plugin is run again to rotate the credentials, unless another request
    /// already did. A failure is only logged (`klog.Errorf`); the response
    /// still goes to the caller.
    pub fn on_unauthorized(&self, status: u16) {
        if status != 401 {
            return;
        }
        if let Some(h) = &self.exec_refresh {
            if let Err(e) = crate::exec_credential::maybe_refresh_creds(h) {
                tracing::error!("refreshing credentials: {e}");
            }
        }
    }

    /// The request headers the credentials add: the bearer token, else HTTP
    /// basic auth (`transport.HTTPWrappersForConfig`: bearer wins), and the
    /// `Impersonate-*` headers (`NewImpersonatingRoundTripper`).
    pub fn request_headers(&self) -> Vec<(String, String)> {
        let mut h = Vec::new();
        let token = self
            .bearer_token_file
            .as_deref()
            .and_then(read_token_file)
            .or_else(|| self.bearer_token.clone());
        if let Some(t) = token {
            h.push(("authorization".to_string(), format!("Bearer {t}")));
        } else if let Some(u) = &self.username {
            let p = self.password.as_deref().unwrap_or("");
            let b = base64::engine::general_purpose::STANDARD.encode(format!("{u}:{p}"));
            h.push(("authorization".to_string(), format!("Basic {b}")));
        }
        if let Some(i) = &self.impersonate {
            h.push(("impersonate-user".to_string(), i.user_name.clone()));
            if !i.uid.is_empty() {
                h.push(("impersonate-uid".to_string(), i.uid.clone()));
            }
            for g in &i.groups {
                h.push(("impersonate-group".to_string(), g.clone()));
            }
            let mut extra: Vec<_> = i.extra.iter().collect();
            extra.sort();
            for (k, vs) in extra {
                for v in vs {
                    h.push((format!("impersonate-extra-{}", k.to_lowercase()), v.clone()));
                }
            }
        }
        h
    }
}

/// `transport.NewCachedFileTokenSource`: the token file is re-read at most
/// once a minute, so a rotated token is picked up without a restart.
fn read_token_file(path: &str) -> Option<String> {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    type Cache = Mutex<HashMap<String, (Instant, Option<String>)>>;
    static CACHE: OnceLock<Cache> = OnceLock::new();
    let mut c = CACHE.get_or_init(Default::default).lock().ok()?;
    if let Some((at, tok)) = c.get(path) {
        if at.elapsed() < Duration::from_secs(60) {
            return tok.clone();
        }
    }
    let tok = std::fs::read_to_string(path)
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty());
    c.insert(path.to_string(), (Instant::now(), tok.clone()));
    tok
}

const IN_CLUSTER_TOKEN: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const IN_CLUSTER_ROOT_CA: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";

/// `rest.InClusterConfig` (client-go rest/config.go `InClusterConfig`): the
/// service host/port from the environment, the service account token, and the
/// service account CA as `TLSClientConfig.CAFile` when it loads (`certutil.NewPool`).
fn in_cluster_credentials() -> Option<ClientCredentials> {
    in_cluster_credentials_from(IN_CLUSTER_TOKEN, IN_CLUSTER_ROOT_CA)
}

fn in_cluster_credentials_from(token_file: &str, root_ca_file: &str) -> Option<ClientCredentials> {
    // ErrNotInCluster when either is empty.
    for v in ["KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT"] {
        std::env::var(v).ok().filter(|h| !h.is_empty())?;
    }
    let token = read_token_file(token_file)?;
    // `certutil.NewPool(rootCAFile)`: unreadable or certificate-free is only
    // logged (`klog.Errorf`) and the config continues without a CA.
    let tls_ca_pem = match std::fs::read(root_ca_file)
        .map_err(|e| e.to_string())
        .and_then(|pem| parse_certs_pem(&pem).map(|_| pem))
    {
        Ok(pem) => Some(pem),
        Err(e) => {
            tracing::error!(
                "Expected to load root CA config from {root_ca_file}, but got err: {e}"
            );
            None
        }
    };
    Some(ClientCredentials {
        bearer_token: Some(token),
        bearer_token_file: Some(token_file.to_string()),
        tls_ca_pem,
        ..Default::default()
    })
}

/// One block found by [`pem_decode_all`]: type, whether it had headers, DER.
struct PemBlock {
    kind: String,
    has_headers: bool,
    der: Vec<u8>,
}

const LENIENT_BASE64: base64::engine::GeneralPurpose = base64::engine::GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    base64::engine::GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

/// `getLine` (encoding/pem/pem.go): the first line without its `\n` / `\r\n`
/// and with trailing spaces and tabs trimmed, and the rest after the newline.
fn pem_get_line(data: &[u8]) -> (&[u8], &[u8]) {
    let (mut i, j) = match data.iter().position(|&b| b == b'\n') {
        None => (data.len(), data.len()),
        Some(i) => (i, i + 1),
    };
    if j > i && i > 0 && data[i - 1] == b'\r' {
        i -= 1;
    }
    let mut line = &data[..i];
    while let Some((&last, head)) = line.split_last() {
        if last == b' ' || last == b'\t' {
            line = head;
        } else {
            break;
        }
    }
    (line, &data[j..])
}

fn find_sub(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// `pem.Decode` (go1.25 encoding/pem/pem.go:89-187), ported line by line: the
/// first block in `data` and the data after it. A block that does not
/// validate (type line without the closing dashes, missing or mismatched END
/// trailer, text after the END dashes, bad base64) is skipped and scanning
/// resumes from where the failed attempt stopped.
fn pem_decode(data: &[u8]) -> Option<(PemBlock, &[u8])> {
    use base64::Engine;
    const START: &[u8] = b"\n-----BEGIN ";
    const END: &[u8] = b"\n-----END ";
    const EOL: &[u8] = b"-----";
    let mut rest = data;
    loop {
        if rest.starts_with(&START[1..]) {
            rest = &rest[START.len() - 1..];
        } else {
            let i = find_sub(rest, START)?;
            rest = &rest[i + START.len()..];
        }
        let (type_line, r) = pem_get_line(rest);
        rest = r;
        if !type_line.ends_with(EOL) {
            continue;
        }
        let type_line = &type_line[..type_line.len() - EOL.len()];
        let mut has_headers = false;
        loop {
            if rest.is_empty() {
                return None;
            }
            let (line, next) = pem_get_line(rest);
            if !line.contains(&b':') {
                break;
            }
            has_headers = true;
            rest = next;
        }
        let (end_index, end_trailer_index) = if !has_headers && rest.starts_with(&END[1..]) {
            (0, END.len() - 1)
        } else {
            match find_sub(rest, END) {
                Some(i) => (i, i + END.len()),
                None => continue,
            }
        };
        // After the "-----" of the ending line: the same type, then five dashes.
        let end_trailer = &rest[end_trailer_index..];
        let end_trailer_len = type_line.len() + EOL.len();
        if end_trailer.len() < end_trailer_len {
            continue;
        }
        let rest_of_end_line = &end_trailer[end_trailer_len..];
        let end_trailer = &end_trailer[..end_trailer_len];
        if !end_trailer.starts_with(type_line) || !end_trailer.ends_with(EOL) {
            continue;
        }
        // The line must end with only whitespace.
        if !pem_get_line(rest_of_end_line).0.is_empty() {
            continue;
        }
        // removeSpacesAndTabs; Go's base64 decoder also ignores \r and \n.
        let b64: Vec<u8> = rest[..end_index]
            .iter()
            .copied()
            .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
            .collect();
        // Go's `base64.StdEncoding` is not `.Strict()`, so non-zero unused
        // trailing bits in the last quantum are accepted.
        let Ok(der) = LENIENT_BASE64.decode(&b64) else {
            continue;
        };
        let (_, after) = pem_get_line(&rest[end_index + END.len() - 1..]);
        return Some((
            PemBlock {
                kind: String::from_utf8_lossy(type_line).into_owned(),
                has_headers,
                der,
            },
            after,
        ));
    }
}

fn pem_decode_all(data: &[u8]) -> Vec<PemBlock> {
    let mut out = Vec::new();
    let mut rest = data;
    while let Some((b, r)) = pem_decode(rest) {
        out.push(b);
        rest = r;
    }
    out
}

/// `certutil.ParseCertsPEM` (client-go/util/cert/pem.go:35-62): only PEM
/// `CERTIFICATE` blocks without headers count; each must parse as X.509 with
/// no trailing data (`x509.ParseCertificate`, "x509: trailing data"), and at
/// least one is required. Returns the number of certificates.
fn parse_certs_pem(data: &[u8]) -> Result<usize, String> {
    let mut n = 0;
    for b in pem_decode_all(data) {
        if b.kind != "CERTIFICATE" || b.has_headers {
            continue;
        }
        let (rest, _) = x509_parser::parse_x509_certificate(&b.der).map_err(|e| e.to_string())?;
        if !rest.is_empty() {
            return Err("x509: trailing data".into());
        }
        n += 1;
    }
    if n == 0 {
        return Err("data does not contain any valid RSA or ECDSA certificates".into());
    }
    Ok(n)
}

/// `defaultAuthenticationInfoResolver`.
#[derive(Debug, Clone, Default)]
pub struct AuthInfoResolver {
    auth_infos: HashMap<String, AuthInfo>,
    contexts: HashMap<String, String>,
    current_context: String,
}

impl AuthInfoResolver {
    /// `NewDefaultAuthenticationInfoResolver` over the kubeconfig text.
    pub fn from_kubeconfig(yaml: &str) -> Result<Self, String> {
        Self::from_kubeconfig_in(yaml, None)
    }

    /// The kubeconfig at `path`; relative `client-certificate`, `client-key`
    /// and `token-file` paths are resolved against its directory
    /// (clientcmd `ResolveLocalPaths`).
    pub fn from_kubeconfig_path(path: &str) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("reading {path}: {e}"))?;
        Self::from_kubeconfig_in(&text, std::path::Path::new(path).parent())
    }

    fn from_kubeconfig_in(yaml: &str, base: Option<&std::path::Path>) -> Result<Self, String> {
        let mut raw: RawKubeconfig = serde_yaml::from_str(yaml).map_err(|e| e.to_string())?;
        if let Some(dir) = base {
            let abs = |p: &mut String| {
                if !p.is_empty() && !std::path::Path::new(p.as_str()).is_absolute() {
                    *p = dir.join(&*p).to_string_lossy().into_owned();
                }
            };
            for u in &mut raw.users {
                abs(&mut u.user.token_file);
                abs(&mut u.user.client_certificate);
                abs(&mut u.user.client_key);
            }
        }
        Ok(Self {
            auth_infos: raw.users.into_iter().map(|u| (u.name, u.user)).collect(),
            contexts: raw
                .contexts
                .into_iter()
                .map(|c| (c.name, c.context.user))
                .collect(),
            current_context: raw.current_context,
        })
    }

    /// `ClientConfigForService`: `clientConfig("<name>.<ns>.svc:<port>")`.
    pub fn client_config_for_service(
        &self,
        name: &str,
        namespace: &str,
        port: i32,
    ) -> Result<ClientCredentials, String> {
        self.client_config(&format!("{name}.{namespace}.svc:{port}"))
    }

    /// `defaultAuthenticationInfoResolver.clientConfig` (authentication.go:150-226).
    pub fn client_config(&self, target: &str) -> Result<ClientCredentials, String> {
        self.client_config_for_cluster(target, &ExecCluster::default())
    }

    /// [`Self::client_config`] with the effective cluster an exec plugin
    /// receives when it asks for cluster info.
    pub fn client_config_for_cluster(
        &self,
        target: &str,
        cluster: &ExecCluster,
    ) -> Result<ClientCredentials, String> {
        // exact match
        if let Some(a) = self.auth_infos.get(target) {
            return credentials_from(a, cluster);
        }
        // star prefixed match
        if let Some(a) = self.star_match(target) {
            return credentials_from(a, cluster);
        }
        // If target included the default https port (443), search again
        // without the port.
        if let Some((host, port)) = target.rsplit_once(':') {
            if port == "443" {
                if let Some(a) = self.auth_infos.get(host) {
                    return credentials_from(a, cluster);
                }
                if let Some(a) = self.star_match(host) {
                    return credentials_from(a, cluster);
                }
            }
        }
        // if we're trying to hit the kube-apiserver and there wasn't an
        // explicit config, use the in-cluster config (authentication.go:196-203)
        if target == "kubernetes.default.svc:443" {
            if let Some(c) = in_cluster_credentials() {
                return Ok(c);
            }
        }
        // star (default) match
        if let Some(a) = self.auth_infos.get("*") {
            return credentials_from(a, cluster);
        }
        // the current context's user
        if !self.current_context.is_empty() {
            if let Some(user) = self.contexts.get(&self.current_context) {
                if let Some(a) = self.auth_infos.get(user).filter(|_| !user.is_empty()) {
                    return credentials_from(a, cluster);
                }
            }
        }
        // anonymous
        Ok(ClientCredentials::default())
    }

    fn star_match(&self, target: &str) -> Option<&AuthInfo> {
        let steps: Vec<&str> = target.split('.').collect();
        (1..steps.len()).find_map(|i| self.auth_infos.get(&format!("*.{}", steps[i..].join("."))))
    }
}

/// `restConfigFromKubeconfig` (authentication.go:228-269).
fn credentials_from(a: &AuthInfo, cluster: &ExecCluster) -> Result<ClientCredentials, String> {
    let mut c = ClientCredentials::default();
    if !a.token.is_empty() {
        c.bearer_token = Some(a.token.clone());
        c.bearer_token_file = Some(a.token_file.clone()).filter(|f| !f.is_empty());
    } else if !a.token_file.is_empty() {
        let t = std::fs::read_to_string(&a.token_file).map_err(|e| e.to_string())?;
        c.bearer_token = Some(t);
        c.bearer_token_file = Some(a.token_file.clone());
    }
    if !a.impersonate.is_empty() {
        c.impersonate = Some(Impersonation {
            user_name: a.impersonate.clone(),
            uid: a.impersonate_uid.clone(),
            groups: a.impersonate_groups.clone(),
            extra: a.impersonate_user_extra.clone(),
        });
    }
    if !a.client_certificate.is_empty() || !a.client_certificate_data.is_empty() {
        let read = |file: &str, data: &str| -> Result<Vec<u8>, String> {
            if !data.is_empty() {
                base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .map_err(|e| e.to_string())
            } else {
                std::fs::read(file).map_err(|e| e.to_string())
            }
        };
        let mut pem = read(&a.client_certificate, &a.client_certificate_data)?;
        pem.push(b'\n');
        pem.extend(read(&a.client_key, &a.client_key_data)?);
        c.client_identity_pem = Some(pem);
    }
    if !a.username.is_empty() || !a.password.is_empty() {
        c.username = Some(a.username.clone());
        c.password = Some(a.password.clone());
    }
    // `rest.Config.ExecProvider` (authentication.go:267): client-go runs the
    // plugin and sends its token / client certificate.
    if let Some(exec) = &a.exec {
        if a.auth_provider.is_some() {
            return Err("execProvider and authProvider cannot be used in combination".into());
        }
        let cfg = crate::exec_credential::ExecConfig::from_value(exec)?;
        let (creds, refresh) = crate::exec_credential::get_creds_with_refresh(&cfg, cluster)?;
        if !creds.token.is_empty() && c.bearer_token.is_none() {
            c.bearer_token = Some(creds.token.clone());
        }
        if creds.identity_pem.is_some() && c.client_identity_pem.is_none() {
            c.client_identity_pem = creds.identity_pem.clone();
        }
        c.exec_refresh = Some(refresh);
    }
    if a.auth_provider.is_some() {
        return Err("auth provider not supported".into());
    }
    Ok(c)
}

/// `LoadConfig` (config/kubeconfig.go:44-71): the `kubeConfigFile` of a
/// `WebhookAdmission` configuration; it must be an absolute path.
pub fn load_kubeconfig_path(config_yaml: &str) -> Result<String, String> {
    #[derive(Deserialize, Default)]
    #[serde(rename_all = "camelCase", default)]
    struct WebhookAdmission {
        kube_config_file: String,
    }
    let cfg: WebhookAdmission = serde_yaml::from_str(config_yaml).map_err(|e| e.to_string())?;
    if !std::path::Path::new(&cfg.kube_config_file).is_absolute() {
        return Err(format!(
            "kubeConfigFile: Invalid value: {:?}: must be an absolute file path",
            cfg.kube_config_file
        ));
    }
    Ok(cfg.kube_config_file)
}

const LOOPBACK_HOST_PORT: &str = "kubernetes.default.svc:443";
static LOOPBACK: OnceLock<ClientCredentials> = OnceLock::new();

/// Installs the apiserver's `LoopbackClientConfig` credentials (the
/// `kubeapiserverClientConfig` argument of the wrapper). Set once at startup.
pub fn set_loopback_credentials(c: ClientCredentials) {
    let _ = LOOPBACK.set(c);
}

static VALIDATING: OnceLock<AuthInfoResolver> = OnceLock::new();
static MUTATING: OnceLock<AuthInfoResolver> = OnceLock::new();

/// Installs a plugin's resolver (its own `kubeConfigFile`; upstream builds one
/// per plugin, `webhook/config` + `NewDefaultAuthenticationInfoResolver`). First
/// call per plugin wins. `Plugin::None` is not configurable.
pub fn set_auth_info_resolver(plugin: Plugin, r: AuthInfoResolver) {
    match plugin {
        Plugin::Validating => {
            let _ = VALIDATING.set(r);
        }
        Plugin::Mutating => {
            let _ = MUTATING.set(r);
        }
        Plugin::None => {}
    }
}

/// The credentials for the webhook at `host_port` (`<host>:<port>`). A plugin
/// without a `kubeConfigFile` (and the CRD conversion webhooks) use an empty
/// resolver, as upstream's `NewDefaultAuthenticationInfoResolver("")`. An
/// error is `ErrCallingWebhook` "could not get REST client"
/// (validating/dispatcher.go:263-266): the call fails and failurePolicy applies.
pub fn credentials_for(plugin: Plugin, host_port: &str) -> Result<ClientCredentials, String> {
    credentials_for_cluster(plugin, host_port, &ExecCluster::default())
}

/// [`credentials_for`] with the effective cluster of the webhook client (what
/// an exec plugin with `provideClusterInfo` is handed).
pub fn credentials_for_cluster(
    plugin: Plugin,
    host_port: &str,
    cluster: &ExecCluster,
) -> Result<ClientCredentials, String> {
    // `NewDefaultAuthenticationInfoResolverWrapper` (authentication.go:55-57, :80-82):
    // `kubernetes.default.svc:443` gets the apiserver's loopback client
    // config before the delegate (kubeconfig, in-cluster) is consulted.
    if host_port == LOOPBACK_HOST_PORT {
        if let Some(c) = LOOPBACK.get() {
            return Ok(c.clone());
        }
    }
    let resolver = match plugin {
        Plugin::Validating => VALIDATING.get(),
        Plugin::Mutating => MUTATING.get(),
        Plugin::None => None,
    };
    match resolver {
        Some(r) => r.client_config_for_cluster(host_port, cluster),
        None => AuthInfoResolver::default().client_config_for_cluster(host_port, cluster),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolver(users: &[(&str, &str)], current: Option<(&str, &str)>) -> AuthInfoResolver {
        let mut y = String::from("users:\n");
        for (n, t) in users {
            y.push_str(&format!("- name: \"{n}\"\n  user: {{token: {t}}}\n"));
        }
        if let Some((ctx, user)) = current {
            y.push_str(&format!(
                "contexts:\n- name: {ctx}\n  context: {{user: \"{user}\"}}\ncurrent-context: {ctx}\n"
            ));
        }
        AuthInfoResolver::from_kubeconfig(&y).unwrap()
    }

    fn token(r: &AuthInfoResolver, target: &str) -> Option<String> {
        r.client_config(target).unwrap().bearer_token
    }

    /// authentication_test.go TestAuthenticationInfoResolver.
    #[test]
    fn matching_follows_upstream_precedence() {
        assert_eq!(token(&resolver(&[], None), "foo.com"), None);
        assert_eq!(
            token(
                &resolver(&[("bar.com", "bar")], Some(("ctx", "bar.com"))),
                "foo.com"
            )
            .as_deref(),
            Some("bar")
        );
        let r = resolver(
            &[
                ("foo.com", "foo"),
                ("*.com", "foo-star"),
                ("bar.com", "bar"),
            ],
            None,
        );
        assert_eq!(token(&r, "foo.com").as_deref(), Some("foo"));
        let r = resolver(&[("*.com", "foo-star"), ("bar.com", "bar")], None);
        assert_eq!(token(&r, "foo.com").as_deref(), Some("foo-star"));
        let r = resolver(&[("*", "star"), ("bar.com", "bar")], None);
        assert_eq!(token(&r, "foo.com").as_deref(), Some("star"));
        let r = resolver(
            &[
                ("*.two.three.com", "first"),
                ("*.three.com", "second"),
                ("*.com", "third"),
            ],
            None,
        );
        assert_eq!(token(&r, "one.two.three.com").as_deref(), Some("first"));
        // default https port: also tried without the port
        let r = resolver(&[("one.two.three.com", "a")], None);
        assert_eq!(token(&r, "one.two.three.com:443").as_deref(), Some("a"));
        assert_eq!(token(&r, "one.two.three.com:8443"), None);
        let r = resolver(&[("*.three.com", "b")], None);
        assert_eq!(token(&r, "one.two.three.com:443").as_deref(), Some("b"));
    }

    #[test]
    fn service_targets_and_credentials() {
        let r = AuthInfoResolver::from_kubeconfig(
            "users:\n- name: \"*.svc\"\n  user: {username: u, password: p, as: alice, as-groups: [g]}\n",
        )
        .unwrap();
        let c = r.client_config_for_service("hook", "ns", 443).unwrap();
        assert_eq!(c.username.as_deref(), Some("u"));
        assert_eq!(c.password.as_deref(), Some("p"));
        let i = c.impersonate.unwrap();
        assert_eq!(
            (i.user_name.as_str(), i.groups),
            ("alice", vec!["g".to_string()])
        );
        let r = AuthInfoResolver::from_kubeconfig(
            "users:\n- name: x\n  user: {auth-provider: {name: gcp}}\n- name: \"*\"\n  user: {exec: {command: c}}\n",
        )
        .unwrap();
        assert!(r.client_config("a.b").is_err());
    }

    #[test]
    fn credentials_become_headers() {
        let c = ClientCredentials {
            bearer_token: Some("t".into()),
            username: Some("ignored".into()),
            impersonate: Some(Impersonation {
                user_name: "alice".into(),
                uid: "u1".into(),
                groups: vec!["g1".into(), "g2".into()],
                extra: HashMap::from([("Foo".to_string(), vec!["bar".to_string()])]),
            }),
            ..Default::default()
        };
        let h = c.request_headers();
        assert_eq!(h[0], ("authorization".into(), "Bearer t".into()));
        assert!(h.contains(&("impersonate-group".into(), "g2".into())));
        assert!(h.contains(&("impersonate-extra-foo".into(), "bar".into())));
        let b = ClientCredentials {
            username: Some("u".into()),
            password: Some("p".into()),
            ..Default::default()
        };
        assert_eq!(b.request_headers()[0].1, "Basic dTpw");
        assert!(ClientCredentials::default().request_headers().is_empty());
    }

    /// kubeconfig.go:63-65.
    #[test]
    fn kubeconfig_file_must_be_absolute() {
        assert_eq!(
            load_kubeconfig_path("kubeConfigFile: /etc/hook.kubeconfig\n").unwrap(),
            "/etc/hook.kubeconfig"
        );
        assert!(load_kubeconfig_path("kubeConfigFile: rel.yaml\n")
            .unwrap_err()
            .contains("must be an absolute file path"));
    }

    #[test]
    fn relative_paths_resolve_against_the_kubeconfig_dir() {
        let dir = std::env::temp_dir().join(format!("kc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("tok"), "from-file\n").unwrap();
        let kc = dir.join("kubeconfig");
        std::fs::write(&kc, "users:\n- name: \"*\"\n  user: {token-file: tok}\n").unwrap();
        let r = AuthInfoResolver::from_kubeconfig_path(kc.to_str().unwrap()).unwrap();
        let c = r.client_config("a.b:443").unwrap();
        assert_eq!(
            c.bearer_token_file.as_deref(),
            Some(dir.join("tok").to_str().unwrap())
        );
        assert_eq!(c.request_headers()[0].1, "Bearer from-file");
        // A rotated token is picked up (after the cache window; here the
        // fallback to the file content proves the file wins over a stale copy).
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An unresolvable user is an error, not anonymous credentials.
    #[test]
    fn resolution_error_is_not_anonymous() {
        let r = AuthInfoResolver::from_kubeconfig(
            "users:\n- name: \"*\"\n  user: {token-file: /nonexistent/tok}\n",
        )
        .unwrap();
        assert!(r.client_config("a.b:443").is_err());
    }

    /// `restConfigFromKubeconfig` copies `ExecProvider`; the plugin's token is
    /// the bearer token.
    #[test]
    fn exec_provider_supplies_the_token() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("authinfo-exec-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sh = dir.join("p.sh");
        std::fs::write(
            &sh,
            "#!/bin/sh\necho '{\"apiVersion\":\"client.authentication.k8s.io/v1\",\"kind\":\"ExecCredential\",\"status\":{\"token\":\"from-exec\"}}'\n",
        )
        .unwrap();
        std::fs::set_permissions(&sh, std::fs::Permissions::from_mode(0o755)).unwrap();
        let y = format!(
            "users:\n- name: \"*\"\n  user:\n    exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: {}\n      interactiveMode: Never\n",
            sh.display()
        );
        let r = AuthInfoResolver::from_kubeconfig(&y).unwrap();
        assert_eq!(token(&r, "a.b:443").as_deref(), Some("from-exec"));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The wrapper answers `kubernetes.default.svc:443` with the loopback
    /// config before any kubeconfig user (authentication.go:55-57).
    #[test]
    fn loopback_wins_for_kubernetes_default_svc() {
        set_loopback_credentials(ClientCredentials {
            bearer_token: Some("loop".into()),
            ..Default::default()
        });
        let r = resolver(&[("kubernetes.default.svc:443", "kc")], None);
        set_auth_info_resolver(Plugin::Validating, r);
        let c = credentials_for(Plugin::Validating, "kubernetes.default.svc:443").unwrap();
        assert_eq!(c.bearer_token.as_deref(), Some("loop"));
        let other = credentials_for(Plugin::Validating, "x.ns.svc:443").unwrap();
        assert_eq!(other.bearer_token, None);
    }
}

#[cfg(test)]
mod in_cluster_tests {
    use super::*;

    #[test]
    fn service_account_ca_is_propagated_and_failures_are_tolerated() {
        let d = std::env::temp_dir().join(format!("incluster-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let tok = d.join("token");
        std::fs::write(&tok, "sa-token\n").unwrap();
        let ca = d.join("ca.crt");
        let (t, c) = (tok.to_str().unwrap(), ca.to_str().unwrap());
        // Env is process-global: all cases live in one test.
        std::env::set_var("KUBERNETES_SERVICE_HOST", "10.0.0.1");
        std::env::set_var("KUBERNETES_SERVICE_PORT", "443");

        let pem = rcgen::generate_simple_self_signed(vec!["ca.test".to_string()])
            .unwrap()
            .cert
            .pem();
        std::fs::write(&ca, &pem).unwrap();
        let got = in_cluster_credentials_from(t, c).unwrap();
        assert_eq!(got.bearer_token.as_deref(), Some("sa-token"));
        assert_eq!(got.tls_ca_pem.as_deref(), Some(pem.as_bytes()));

        // header present but the DER is garbage: rejected like `ParseCertsPEM`
        std::fs::write(
            &ca,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let got = in_cluster_credentials_from(t, c).unwrap();
        assert_eq!(got.bearer_token.as_deref(), Some("sa-token"));
        assert!(got.tls_ca_pem.is_none());

        // invalid CA: logged, credentials still returned without a CA
        std::fs::write(&ca, "not a cert").unwrap();
        let got = in_cluster_credentials_from(t, c).unwrap();
        assert_eq!(got.bearer_token.as_deref(), Some("sa-token"));
        assert!(got.tls_ca_pem.is_none());

        // absent CA
        std::fs::remove_file(&ca).unwrap();
        let got = in_cluster_credentials_from(t, c).unwrap();
        assert_eq!(got.bearer_token.as_deref(), Some("sa-token"));
        assert!(got.tls_ca_pem.is_none());

        // ErrNotInCluster
        std::env::remove_var("KUBERNETES_SERVICE_PORT");
        assert!(in_cluster_credentials_from(t, c).is_none());
        std::env::remove_var("KUBERNETES_SERVICE_HOST");
    }

    #[test]
    fn parse_certs_pem_follows_go_semantics() {
        use base64::Engine;
        let c = rcgen::generate_simple_self_signed(vec!["a.test".to_string()]).unwrap();
        let pem = c.cert.pem();
        let der = c.cert.der().to_vec();
        // junk after a valid cert, and junk between two certs, is skipped
        assert_eq!(parse_certs_pem(format!("{pem}garbage\n").as_bytes()), Ok(1));
        assert_eq!(
            parse_certs_pem(format!("junk\n{pem}-----BEGIN X-----\n!!!\njunk\n{pem}").as_bytes()),
            Ok(2)
        );
        // trailing bytes inside the DER: "x509: trailing data"
        let mut padded = der;
        padded.extend_from_slice(b"\x00\x01");
        let b64 = base64::engine::general_purpose::STANDARD.encode(padded);
        let bad = format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n");
        assert_eq!(
            parse_certs_pem(bad.as_bytes()),
            Err("x509: trailing data".into())
        );
        // non-zero unused bits in the final padded quantum: Go's non-strict
        // base64 accepts them
        let flipped = loop {
            let c = rcgen::generate_simple_self_signed(vec!["b.test".to_string()]).unwrap();
            let b64 = base64::engine::general_purpose::STANDARD.encode(c.cert.der().as_ref());
            if let Some(body) = b64.strip_suffix('=') {
                let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
                let body = body.trim_end_matches('=');
                let (head, last) = body.split_at(body.len() - 1);
                let idx = alphabet
                    .iter()
                    .position(|&a| a == last.as_bytes()[0])
                    .unwrap();
                let tail = &b64[body.len()..];
                break format!(
                    "-----BEGIN CERTIFICATE-----\n{head}{}{tail}\n-----END CERTIFICATE-----\n",
                    alphabet[idx ^ 1] as char
                );
            }
        };
        assert!(
            base64::engine::general_purpose::STANDARD
                .decode(flipped.lines().nth(1).unwrap())
                .is_err(),
            "the strict decoder must reject the flipped bits"
        );
        assert_eq!(parse_certs_pem(flipped.as_bytes()), Ok(1));
        // text after the END dashes: not a block, scanning continues
        let glued = pem.replacen(
            "-----END CERTIFICATE-----",
            "-----END CERTIFICATE-----garbage",
            1,
        );
        assert!(parse_certs_pem(glued.as_bytes()).is_err());
        assert_eq!(parse_certs_pem(format!("{glued}{pem}").as_bytes()), Ok(1));
        // trailing spaces/tabs after BEGIN and END lines, and CRLF, are accepted
        let spaced = pem
            .replace(
                "-----BEGIN CERTIFICATE-----",
                "-----BEGIN CERTIFICATE----- \t",
            )
            .replace("-----END CERTIFICATE-----", "-----END CERTIFICATE----- \t")
            .replace('\n', "\r\n");
        assert_eq!(parse_certs_pem(spaced.as_bytes()), Ok(1));
        // non-certificate blocks are ignored; none left means an error
        assert!(
            parse_certs_pem(b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")
                .is_err()
        );
    }
}
