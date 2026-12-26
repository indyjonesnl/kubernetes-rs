//! Global connection/identity flags and kubeconfig loading, ported from
//! upstream kubectl:
//!
//! - `cli-runtime/pkg/genericclioptions/config_flags.go` `ConfigFlags.AddFlags`
//!   (:367) and `toRawKubeConfigLoader` (:160): flag -> `ConfigOverrides`.
//! - `client-go/tools/clientcmd/loader.go` `ClientConfigLoadingRules`
//!   (`NewDefaultClientConfigLoadingRules` :159, `Load` :194, `deduplicate`
//!   :668, `ResolveLocalPaths` :509).
//! - `client-go/tools/clientcmd/client_config.go` `DirectClientConfig`
//!   (`getContextName` :464, `getContext` :498, `getAuthInfo` :520,
//!   `getCluster` :557, `Namespace` :399) and `helpers.go` `ParseTimeout`.
//! - `client-go/rest/config.go` `ImpersonationConfig` (Impersonate-User/-Uid/
//!   -Group/-Extra-* headers, `transport/round_trippers.go`).
//!
//! `main.rs` builds its client from [`build_api_client`]. The
//! kubeconfig is parsed into this module's own types so that fields the shared
//! `kubernetes_rs_client::kubeconfig` types lack (`tls-server-name`, `as`,
//! `as-groups`, `disable-compression`, ...) are not dropped.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use serde::Deserialize;

/// The kubectl global flags (`ConfigFlags.AddFlags`). Flag names, short forms
/// and help text are upstream's.
#[derive(Args, Debug, Clone, Default)]
pub struct ConfigFlags {
    /// Path to the kubeconfig file to use for CLI requests.
    #[arg(long = "kubeconfig", global = true, verbatim_doc_comment)]
    pub kubeconfig: Option<String>,
    /// Default cache directory
    #[arg(long = "cache-dir", global = true)]
    pub cache_dir: Option<String>,
    /// Path to a client certificate file for TLS
    #[arg(long = "client-certificate", global = true)]
    pub client_certificate: Option<String>,
    /// Path to a client key file for TLS
    #[arg(long = "client-key", global = true)]
    pub client_key: Option<String>,
    /// Bearer token for authentication to the API server
    #[arg(long = "token", global = true)]
    pub token: Option<String>,
    /// Username to impersonate for the operation. User could be a regular user or a service account in a namespace.
    #[arg(long = "as", global = true, verbatim_doc_comment)]
    pub impersonate: Option<String>,
    /// UID to impersonate for the operation.
    #[arg(long = "as-uid", global = true, verbatim_doc_comment)]
    pub impersonate_uid: Option<String>,
    /// Group to impersonate for the operation, this flag can be repeated to specify multiple groups.
    #[arg(long = "as-group", global = true, verbatim_doc_comment)]
    pub impersonate_group: Vec<String>,
    /// User extras to impersonate for the operation, this flag can be repeated to specify multiple values for the same key.
    #[arg(long = "as-user-extra", global = true, verbatim_doc_comment)]
    pub impersonate_user_extra: Vec<String>,
    /// Username for basic authentication to the API server
    #[arg(long = "username", global = true)]
    pub username: Option<String>,
    /// Password for basic authentication to the API server
    #[arg(long = "password", global = true)]
    pub password: Option<String>,
    /// The name of the kubeconfig cluster to use
    #[arg(long = "cluster", global = true)]
    pub cluster: Option<String>,
    /// The name of the kubeconfig user to use
    #[arg(long = "user", global = true)]
    pub user: Option<String>,
    /// If present, the namespace scope for this CLI request
    #[arg(short = 'n', long = "namespace", global = true)]
    pub namespace: Option<String>,
    /// The name of the kubeconfig context to use
    #[arg(long = "context", global = true)]
    pub context: Option<String>,
    /// The address and port of the Kubernetes API server
    #[arg(short = 's', long = "server", global = true)]
    pub server: Option<String>,
    /// Server name to use for server certificate validation. If it is not provided, the hostname used to contact the server is used
    #[arg(long = "tls-server-name", global = true)]
    pub tls_server_name: Option<String>,
    /// If true, the server's certificate will not be checked for validity. This will make your HTTPS connections insecure
    #[arg(long = "insecure-skip-tls-verify", global = true)]
    pub insecure_skip_tls_verify: bool,
    /// Path to a cert file for the certificate authority
    #[arg(long = "certificate-authority", global = true)]
    pub certificate_authority: Option<String>,
    /// The length of time to wait before giving up on a single server request. Non-zero values should contain a corresponding time unit (e.g. 1s, 2m, 3h). A value of zero means don't timeout requests.
    #[arg(
        long = "request-timeout",
        global = true,
        verbatim_doc_comment,
        default_value = "0"
    )]
    pub request_timeout: String,
    /// If true, opt-out of response compression for all requests to the server
    #[arg(long = "disable-compression", global = true)]
    pub disable_compression: bool,
}

// ---- kubeconfig model (clientcmd/api/v1 types) ----

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case", default)]
pub struct Cluster {
    pub server: String,
    pub tls_server_name: String,
    pub insecure_skip_tls_verify: bool,
    pub certificate_authority: String,
    pub certificate_authority_data: String,
    pub disable_compression: bool,
    /// `proxy-url` (clientcmd/api/v1 `Cluster.ProxyURL`): the client's proxy,
    /// also reported to exec plugins via `ConfigToExecCluster`.
    pub proxy_url: String,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case", default)]
pub struct AuthInfo {
    pub client_certificate: String,
    pub client_certificate_data: String,
    pub client_key: String,
    pub client_key_data: String,
    pub token: String,
    pub token_file: String,
    #[serde(rename = "as")]
    pub impersonate: String,
    #[serde(rename = "as-uid")]
    pub impersonate_uid: String,
    #[serde(rename = "as-groups")]
    pub impersonate_groups: Vec<String>,
    #[serde(rename = "as-user-extra")]
    pub impersonate_user_extra: BTreeMap<String, Vec<String>>,
    pub username: String,
    pub password: String,
    /// `AuthInfo.Exec`: the client.authentication.k8s.io credential plugin.
    pub exec: Option<kubernetes_rs_client::exec_auth::ExecConfig>,
    /// `AuthInfo.AuthProvider`: the legacy provider block.
    #[serde(rename = "auth-provider")]
    pub auth_provider: Option<serde_yaml::Value>,
    /// `AuthInfo.LocationOfOrigin` and the entry's name, for
    /// `PersisterForUser` (clientcmd/config.go:355). Empty when not loaded
    /// from a file.
    #[serde(skip)]
    pub origin: Option<(PathBuf, String)>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default)]
pub struct Context {
    pub cluster: String,
    pub user: String,
    pub namespace: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct NamedCluster {
    name: String,
    #[serde(default)]
    cluster: Cluster,
}
#[derive(Debug, Clone, Default, Deserialize)]
struct NamedAuthInfo {
    name: String,
    #[serde(default)]
    user: AuthInfo,
}
#[derive(Debug, Clone, Default, Deserialize)]
struct NamedContext {
    name: String,
    #[serde(default)]
    context: Context,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "kebab-case", default)]
struct RawFile {
    clusters: Vec<NamedCluster>,
    users: Vec<NamedAuthInfo>,
    contexts: Vec<NamedContext>,
    current_context: String,
}

/// `clientcmdapi.Config`: named maps (insertion order is irrelevant) plus the
/// current context.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Config {
    pub clusters: BTreeMap<String, Cluster>,
    pub auth_infos: BTreeMap<String, AuthInfo>,
    pub contexts: BTreeMap<String, Context>,
    pub current_context: String,
}

/// `LoadFromFile` + `ResolveLocalPaths` for one file: relative file references
/// are resolved against the kubeconfig's directory (`GetClusterFileReferences`:
/// certificate-authority; `GetAuthInfoFileReferences`: client-certificate,
/// client-key, token-file).
pub fn load_from_file(path: &Path) -> std::io::Result<Config> {
    let text = std::fs::read_to_string(path)?;
    let raw: RawFile = serde_yaml::from_str(&text)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
    let base = std::path::absolute(path)
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_default();
    let resolve = |p: &mut String| {
        if !p.is_empty() && !Path::new(p.as_str()).is_absolute() {
            *p = base.join(&*p).to_string_lossy().into_owned();
        }
    };
    let mut c = Config {
        current_context: raw.current_context,
        ..Config::default()
    };
    for mut n in raw.clusters {
        resolve(&mut n.cluster.certificate_authority);
        c.clusters.insert(n.name, n.cluster);
    }
    for mut n in raw.users {
        resolve(&mut n.user.client_certificate);
        resolve(&mut n.user.client_key);
        resolve(&mut n.user.token_file);
        // ResolveLocalPaths (loader.go:610): an exec command containing a path
        // separator (`filepath.Separator`) is relative to the kubeconfig directory.
        if let Some(e) = n.user.exec.as_mut() {
            if e.command.contains(std::path::MAIN_SEPARATOR) {
                resolve(&mut e.command);
            }
            // `SetDefaults_ExecConfig` (clientcmd/api/v1/defaults.go:27-37):
            // v1beta1/v1alpha1 default interactiveMode to IfAvailable; other
            // versions must declare it (validateAuthInfo then rejects "").
            if e.interactive_mode.is_empty()
                && matches!(
                    e.api_version.as_str(),
                    "client.authentication.k8s.io/v1beta1"
                        | "client.authentication.k8s.io/v1alpha1"
                )
            {
                e.interactive_mode = "IfAvailable".into();
            }
        }
        n.user.origin = Some((path.to_path_buf(), n.name.clone()));
        c.auth_infos.insert(n.name, n.user);
    }
    for n in raw.contexts {
        c.contexts.insert(n.name, n.context);
    }
    Ok(c)
}

// ---- ClientConfigLoadingRules ----

/// `ClientConfigLoadingRules` (loader.go:99-134), reduced to the fields kubectl
/// sets: `ExplicitPath` and `Precedence`.
#[derive(Debug, Clone, Default)]
pub struct LoadingRules {
    pub explicit_path: String,
    pub precedence: Vec<String>,
}

/// `deduplicate` (loader.go:668).
fn deduplicate(s: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    s.into_iter().filter(|x| seen.insert(x.clone())).collect()
}

impl LoadingRules {
    /// `NewDefaultClientConfigLoadingRules` (loader.go:159-182): the
    /// `KUBECONFIG` path list (`filepath.SplitList`, deduplicated), else
    /// `~/.kube/config`.
    pub fn new_default(kubeconfig_env: Option<&str>, home: Option<&Path>) -> Self {
        let chain = match kubeconfig_env.filter(|v| !v.is_empty()) {
            Some(v) => deduplicate(
                std::env::split_paths(v)
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect(),
            ),
            None => home
                .map(|h| {
                    vec![h
                        .join(".kube")
                        .join("config")
                        .to_string_lossy()
                        .into_owned()]
                })
                .unwrap_or_default(),
        };
        Self {
            explicit_path: String::new(),
            precedence: chain,
        }
    }

    /// `GetLoadingPrecedence` (loader.go:354).
    pub fn loading_precedence(&self) -> Vec<String> {
        if !self.explicit_path.is_empty() {
            return vec![self.explicit_path.clone()];
        }
        self.precedence.clone()
    }

    /// `Load` (loader.go:194-285). A missing explicit file is an error; empty
    /// and missing precedence entries are skipped; an unreadable or
    /// unparseable file is an error (`error loading config file "<f>": ...`).
    ///
    /// Merge: for the named maps the first file to define a name wins and the
    /// entry is never merged with later ones; `current-context` is the first
    /// non-empty value. This is the contract documented on `Load`
    /// (loader.go:186-193), the mapConfig/nonMapConfig split.
    pub fn load(&self) -> Result<Config, String> {
        let files: Vec<String> = if !self.explicit_path.is_empty() {
            if !Path::new(&self.explicit_path).exists() {
                return Err(format!(
                    "stat {}: no such file or directory",
                    self.explicit_path
                ));
            }
            vec![self.explicit_path.clone()]
        } else {
            self.precedence.clone()
        };
        let mut errs = Vec::new();
        let mut merged = Config::default();
        for f in files.iter().filter(|f| !f.is_empty()) {
            match load_from_file(Path::new(f)) {
                Ok(c) => {
                    for (k, v) in c.clusters {
                        merged.clusters.entry(k).or_insert(v);
                    }
                    for (k, v) in c.auth_infos {
                        merged.auth_infos.entry(k).or_insert(v);
                    }
                    for (k, v) in c.contexts {
                        merged.contexts.entry(k).or_insert(v);
                    }
                    if merged.current_context.is_empty() {
                        merged.current_context = c.current_context;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => errs.push(format!("error loading config file \"{f}\": {e}")),
            }
        }
        if errs.is_empty() {
            Ok(merged)
        } else {
            Err(format!("[{}]", errs.join(", ")))
        }
    }
}

// ---- ConfigOverrides and DirectClientConfig ----

/// `clientcmd.ConfigOverrides` (overrides.go), the fields `ConfigFlags` binds.
#[derive(Debug, Clone, Default)]
pub struct ConfigOverrides {
    pub auth_info: AuthInfo,
    pub cluster_info: Cluster,
    pub context: Context,
    pub current_context: String,
    pub timeout: String,
}

impl ConfigFlags {
    /// `toRawKubeConfigLoader` (config_flags.go:160-250): bind flag values to
    /// overrides. The client cert/key flags clear their `-data` twins.
    pub fn to_overrides(&self) -> ConfigOverrides {
        let s = |o: &Option<String>| o.clone().unwrap_or_default();
        let mut extra: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for e in &self.impersonate_user_extra {
            // SplitN(extra, "=", 2): entries without "=" are skipped.
            if let Some((k, v)) = e.split_once('=') {
                extra.entry(k.to_string()).or_default().push(v.to_string());
            }
        }
        ConfigOverrides {
            auth_info: AuthInfo {
                client_certificate: s(&self.client_certificate),
                client_key: s(&self.client_key),
                token: s(&self.token),
                impersonate: s(&self.impersonate),
                impersonate_user_extra: extra,
                impersonate_uid: s(&self.impersonate_uid),
                impersonate_groups: self.impersonate_group.clone(),
                username: s(&self.username),
                password: s(&self.password),
                ..AuthInfo::default()
            },
            cluster_info: Cluster {
                server: s(&self.server),
                tls_server_name: s(&self.tls_server_name),
                certificate_authority: s(&self.certificate_authority),
                insecure_skip_tls_verify: self.insecure_skip_tls_verify,
                disable_compression: self.disable_compression,
                ..Cluster::default()
            },
            context: Context {
                cluster: s(&self.cluster),
                user: s(&self.user),
                namespace: s(&self.namespace),
            },
            current_context: s(&self.context),
            timeout: self.request_timeout.clone(),
        }
    }
}

/// The result of `DirectClientConfig` resolution (the parts of
/// `restclient.Config` kubectl's flags influence).
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedConfig {
    pub cluster: Cluster,
    pub auth_info: AuthInfo,
    pub namespace: String,
    /// `clientConfig.Timeout`; `None` when the flag is empty, `Some(0)` = none.
    pub timeout: Option<Duration>,
}

fn set(dst: &mut String, src: &str) {
    if !src.is_empty() {
        *dst = src.to_string();
    }
}

/// `DirectClientConfig.ClientConfig` resolution (client_config.go:197-). The
/// error strings are upstream's.
pub fn resolve(config: &Config, ov: &ConfigOverrides) -> Result<ResolvedConfig, String> {
    // getContextName / getContext
    let (ctx_name, ctx_required) = if !ov.current_context.is_empty() {
        (ov.current_context.clone(), true)
    } else {
        (config.current_context.clone(), false)
    };
    let mut context = Context::default();
    match config.contexts.get(&ctx_name) {
        Some(c) => context = c.clone(),
        None if ctx_required => return Err(format!("context {ctx_name:?} does not exist")),
        None => {}
    }
    set(&mut context.cluster, &ov.context.cluster);
    set(&mut context.user, &ov.context.user);
    set(&mut context.namespace, &ov.context.namespace);

    // getAuthInfo
    let (user_name, user_required) = if !ov.context.user.is_empty() {
        (ov.context.user.clone(), true)
    } else {
        (context.user.clone(), false)
    };
    let mut a = match config.auth_infos.get(&user_name) {
        Some(a) => a.clone(),
        None if user_required => return Err(format!("auth info {user_name:?} does not exist")),
        None => AuthInfo::default(),
    };
    let o = &ov.auth_info;
    for (d, s) in [
        (&mut a.token, &o.token),
        (&mut a.token_file, &o.token_file),
        (&mut a.impersonate, &o.impersonate),
        (&mut a.impersonate_uid, &o.impersonate_uid),
        (&mut a.username, &o.username),
        (&mut a.password, &o.password),
    ] {
        set(d, s);
    }
    if !o.impersonate_groups.is_empty() {
        a.impersonate_groups = o.impersonate_groups.clone();
    }
    for (k, v) in &o.impersonate_user_extra {
        a.impersonate_user_extra.insert(k.clone(), v.clone());
    }
    // An override of the cert/key replaces the file AND data (client_config.go:537-550).
    if !o.client_key.is_empty() || !o.client_key_data.is_empty() {
        a.client_key = o.client_key.clone();
        a.client_key_data = o.client_key_data.clone();
    }
    if !o.client_certificate.is_empty() || !o.client_certificate_data.is_empty() {
        a.client_certificate = o.client_certificate.clone();
        a.client_certificate_data = o.client_certificate_data.clone();
    }

    // getCluster
    let (cl_name, cl_required) = if !ov.context.cluster.is_empty() {
        (ov.context.cluster.clone(), true)
    } else {
        (context.cluster.clone(), false)
    };
    let mut c = match config.clusters.get(&cl_name) {
        Some(c) => c.clone(),
        None if cl_required => return Err(format!("cluster {cl_name:?} does not exist")),
        None => Cluster::default(),
    };
    let oc = &ov.cluster_info;
    set(&mut c.server, &oc.server);
    set(&mut c.tls_server_name, &oc.tls_server_name);
    set(&mut c.certificate_authority, &oc.certificate_authority);
    set(
        &mut c.certificate_authority_data,
        &oc.certificate_authority_data,
    );
    c.insecure_skip_tls_verify |= oc.insecure_skip_tls_verify;
    c.disable_compression |= oc.disable_compression;
    // --insecure-skip-tls-verify / --certificate-authority replace the file's
    // CA settings so they cannot conflict (client_config.go:580-590).
    if oc.insecure_skip_tls_verify
        || !oc.certificate_authority.is_empty()
        || !oc.certificate_authority_data.is_empty()
    {
        c.insecure_skip_tls_verify = oc.insecure_skip_tls_verify;
        c.certificate_authority = oc.certificate_authority.clone();
        c.certificate_authority_data = oc.certificate_authority_data.clone();
    }
    // --server clears the file's tls-server-name unless --tls-server-name is set (:592-598).
    if !oc.tls_server_name.is_empty() || !oc.server.is_empty() {
        c.tls_server_name = oc.tls_server_name.clone();
    }

    // Namespace (client_config.go:399-422): the override wins, else the context's, else "default".
    let namespace = if !ov.context.namespace.is_empty() {
        ov.context.namespace.clone()
    } else if context.namespace.is_empty() {
        "default".to_string()
    } else {
        context.namespace.clone()
    };

    let timeout = if ov.timeout.is_empty() {
        None
    } else {
        Some(parse_timeout(&ov.timeout)?)
    };
    Ok(ResolvedConfig {
        cluster: c,
        auth_info: a,
        namespace,
        timeout,
    })
}

/// `ParseTimeout` (helpers.go:28): a non-negative integer is seconds, else a
/// Go duration (`1s`, `2m`, `1h30m`, `500ms`).
pub fn parse_timeout(s: &str) -> Result<Duration, String> {
    if let Ok(i) = s.parse::<i64>() {
        if i >= 0 {
            return Ok(Duration::from_secs(i as u64));
        }
    }
    if let Some(d) = parse_go_duration(s) {
        return Ok(d);
    }
    Err("Invalid timeout value. Timeout must be a single integer in seconds, or an integer followed by a corresponding time unit (e.g. 1s | 2m | 3h)".to_string())
}

/// `time.ParseDuration` for non-negative durations.
fn parse_go_duration(s: &str) -> Option<Duration> {
    let s = s.strip_prefix('+').unwrap_or(s);
    if s == "0" {
        return Some(Duration::ZERO);
    }
    if s.is_empty() {
        return None;
    }
    let mut rest = s;
    let mut total_ns: f64 = 0.0;
    while !rest.is_empty() {
        let end = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let num: f64 = rest[..end].parse().ok()?;
        rest = &rest[end..];
        let uend = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = match &rest[..uend] {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1e3,
            "ms" => 1e6,
            "s" => 1e9,
            "m" => 6e10,
            "h" => 3.6e12,
            _ => return None,
        };
        rest = &rest[uend..];
        total_ns += num * unit;
    }
    Some(Duration::from_nanos(total_ns as u64))
}

impl AuthInfo {
    /// The impersonation headers client-go adds: `HTTPWrappersForConfig`
    /// (transport/transport.go) wraps the transport when any of user, uid,
    /// groups or extra is set, and `impersonatingRoundTripper.RoundTrip`
    /// (round_trippers.go:247-267) sets the headers.
    pub fn impersonation_headers(&self) -> Vec<(String, String)> {
        if self.impersonate.is_empty()
            && self.impersonate_uid.is_empty()
            && self.impersonate_groups.is_empty()
            && self.impersonate_user_extra.is_empty()
        {
            return Vec::new();
        }
        kubernetes_rs_client::http::impersonation_headers(
            &self.impersonate,
            &self.impersonate_uid,
            &self.impersonate_groups,
            &self.impersonate_user_extra,
        )
    }
}

/// Convenience: the kubeconfig path list for the process environment.
pub fn default_loading_rules() -> LoadingRules {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    LoadingRules::new_default(std::env::var("KUBECONFIG").ok().as_deref(), home.as_deref())
}

/// `dataFromSliceOrFile` (client-go transport/transport.go): inline `-data`
/// (base64 in a kubeconfig) wins over the file.
fn data_or_file(data: &str, file: &str, what: &str) -> Result<Option<Vec<u8>>, String> {
    use base64::Engine;
    if !data.is_empty() {
        return base64::engine::general_purpose::STANDARD
            .decode(data.trim())
            .map(Some)
            .map_err(|e| format!("{what}: illegal base64 data: {e}"));
    }
    if !file.is_empty() {
        return std::fs::read(file)
            .map(Some)
            .map_err(|e| format!("open {file}: {e}"));
    }
    Ok(None)
}

/// The static bearer token (`BearerToken`). A `BearerTokenFile` is not read
/// here: `ApiClient::with_bearer_token_file` creates the cached file source
/// and, with no bearer yet, seeds the bearer from its first `Token()` call so
/// the read populates the cache (round_trippers.go:295-312).
fn bearer_token(a: &AuthInfo) -> Option<String> {
    (!a.token.is_empty()).then(|| a.token.clone())
}

/// Build the HTTP client from a resolved kubeconfig: CA, client certificate
/// and key (data or file), bearer token (or token file), basic auth, and the
/// impersonation headers. A CA together with `insecure-skip-tls-verify` is an
/// error; the client identity is presented regardless.
///
/// `--request-timeout` sets the per-request timeout. `--tls-server-name`
/// overrides the SNI and certificate-verification name
/// (`rest.TLSClientConfig.ServerName`). `--disable-compression` sets
/// `rest.Config.DisableCompression` (no `Accept-Encoding: gzip`). The
/// cluster's `proxy-url` is `rest.Config.Proxy`.
pub fn build_api_client(
    r: &ResolvedConfig,
) -> Result<kubernetes_rs_client::http::ApiClient, String> {
    let c = &r.cluster;
    let a = &r.auth_info;
    let server = if c.server.is_empty() {
        "https://localhost:6443".to_string()
    } else {
        c.server.clone()
    };
    let ca = data_or_file(
        &c.certificate_authority_data,
        &c.certificate_authority,
        "certificate-authority-data",
    )?;
    let cert = data_or_file(
        &a.client_certificate_data,
        &a.client_certificate,
        "client-certificate-data",
    )?;
    let key = data_or_file(&a.client_key_data, &a.client_key, "client-key-data")?;
    validate_exec(a)?;
    let token = bearer_token(a);
    if (token.is_some() || !a.token_file.is_empty()) && !a.username.is_empty() {
        return Err("username/password or bearer token may be set, but not both".to_string());
    }
    // clientcmd validation (validation.go:308-335, run by ClientConfig) precedes
    // transport construction, where `rest.GetAuthProvider` (rest/plugin.go:79)
    // builds the provider. Its wrapper is inside the bearer and basic ones and
    // leaves a request that has an `Authorization` header alone
    // (oidc.go:197-199), so explicit credentials win.
    let provider = a
        .auth_provider
        .as_ref()
        .map(|p| auth_provider(&server, p, a.origin.clone()))
        .transpose()?
        .filter(|_| token.is_none() && a.token_file.is_empty() && a.username.is_empty());
    let mut client = kubernetes_rs_client::http::ApiClient::with_transport_options(
        &server,
        c.insecure_skip_tls_verify,
        ca,
        cert,
        key,
        token,
        &kubernetes_rs_client::http::TransportOptions {
            tls_server_name: Some(c.tls_server_name.clone()),
            disable_compression: c.disable_compression,
            proxy_url: Some(c.proxy_url.clone()),
        },
    )
    .map_err(|e| format!("{e:#}"))?
    .with_extra_headers(a.impersonation_headers());
    if !a.username.is_empty() {
        client = client
            .with_basic_auth(&a.username, &a.password)
            .map_err(|e| e.to_string())?;
    }
    // `NewBearerAuthWithRefreshRoundTripper` (transport/round_trippers.go:
    // 290-330): whenever a `tokenFile` is set a cached file token source is
    // installed (transport/token_source.go), even next to a static `token`,
    // which then only serves as the fallback bearer. With no bearer yet the
    // file is read once, by the source itself, to seed the bearer and cache.
    if !a.token_file.is_empty() {
        client = client
            .with_bearer_token_file(&a.token_file)
            .map_err(|e| format!("{e:#}"))?;
    }
    // `--request-timeout` defaults to "0" (cli-runtime genericclioptions
    // config_flags.go:476, `Timeout: ptr.To("0")`) and zero is no timeout, so
    // an unset flag removes the client's built-in safety timeout.
    client = client
        .with_request_timeout(r.timeout.unwrap_or_default())
        .map_err(|e| format!("{e:#}"))?;
    if let Some(provider) = provider {
        client = client.with_async_token_source(provider);
    }
    if let Some(exec) = &a.exec {
        // rest/transport.go:122-137: `ConfigToExecCluster` only when
        // provideClusterInfo, then `exec.GetAuthenticator` +
        // `UpdateTransportConfig`.
        let cluster = exec
            .provide_cluster_info
            .then(|| exec_cluster(c, &server))
            .transpose()?;
        let auth = kubernetes_rs_client::exec_auth::Authenticator::new(exec, cluster)?;
        client = client.with_exec_authenticator(std::sync::Arc::new(auth));
    }
    Ok(client)
}

/// `GetAuthProvider` (rest/plugin.go:79-86) over the providers kubectl links
/// (`client-go/plugin/pkg/client/auth`): `oidc`, and the `azure` and `gcp`
/// stubs.
fn auth_provider(
    cluster_address: &str,
    block: &serde_yaml::Value,
    origin: Option<(PathBuf, String)>,
) -> Result<std::sync::Arc<kubernetes_rs_client::oidc::OidcAuthProvider>, String> {
    let name = block
        .get("name")
        .and_then(|n| n.as_str())
        .unwrap_or_default();
    match name {
        "oidc" => {
            let config = block
                .get("config")
                .filter(|c| !c.is_null())
                .map(|c| serde_yaml::from_value(c.clone()))
                .transpose()
                .map_err(|e| format!("auth-provider config: {e}"))?
                .unwrap_or_default();
            kubernetes_rs_client::oidc::new_oidc_auth_provider(
                cluster_address,
                config,
                Box::new(KubeconfigPersister(origin)),
            )
        }
        "azure" => Err("The azure auth plugin has been removed.\nPlease use the https://github.com/Azure/kubelogin kubectl/client-go credential plugin instead.\nSee https://kubernetes.io/docs/reference/access-authn-authz/authentication/#client-go-credential-plugins for further details".to_string()),
        "gcp" => Err("The gcp auth plugin has been removed.\nPlease use the \"gke-gcloud-auth-plugin\" kubectl/client-go credential plugin instead.\nSee https://cloud.google.com/blog/products/containers-kubernetes/kubectl-auth-changes-in-gke for further details".to_string()),
        _ => Err(format!("no Auth Provider found for name {name:?}")),
    }
}

/// `persister.Persist` (clientcmd/config.go:364-375): replace the user's
/// provider config in the file it came from.
struct KubeconfigPersister(Option<(PathBuf, String)>);

impl kubernetes_rs_client::oidc::ConfigPersister for KubeconfigPersister {
    fn persist(&self, config: &std::collections::HashMap<String, String>) -> Result<(), String> {
        let Some((file, user)) = &self.0 else {
            return Ok(());
        };
        let access = crate::commands::config_modify::ConfigAccess::new(file.to_str())
            .map_err(|e| format!("{e:#}"))?;
        access
            .modify(false, |kubeconfig, _| {
                if let Some(provider) = kubeconfig
                    .users
                    .iter_mut()
                    .find(|u| &u.name == user)
                    .and_then(|u| u.user.auth_provider.as_mut())
                {
                    provider.config = Some(config.clone());
                }
                Ok(())
            })
            .map_err(|e| format!("{e:#}"))
    }
}

/// `ConfigToExecCluster` (rest/exec.go:31-61): the cluster the plugin is told
/// about (`KUBERNETES_EXEC_INFO`). `server` is the effective `config.Host`
/// (the one the HTTP client dials), the CA is the resolved data (inline or
/// file) and a CA that cannot be loaded fails with upstream's message
/// (`failed to load CA bundle for execProvider`), also under
/// `insecure-skip-tls-verify`, since `dataFromSliceOrFile` runs regardless.
fn exec_cluster(
    c: &Cluster,
    server: &str,
) -> Result<kubernetes_rs_client::exec_auth::Cluster, String> {
    let ca = data_or_file(
        &c.certificate_authority_data,
        &c.certificate_authority,
        "certificate-authority-data",
    )
    .map_err(|e| format!("failed to load CA bundle for execProvider: {e}"))?;
    Ok(kubernetes_rs_client::exec_auth::Cluster {
        server: server.to_string(),
        tls_server_name: c.tls_server_name.clone(),
        insecure_skip_tls_verify: c.insecure_skip_tls_verify,
        certificate_authority_data: ca.unwrap_or_default(),
        proxy_url: c.proxy_url.clone(),
        disable_compression: c.disable_compression,
        config: None,
    })
}

/// The exec half of `validateAuthInfo` (clientcmd/validation.go:308-335).
fn validate_exec(a: &AuthInfo) -> Result<(), String> {
    let Some(e) = &a.exec else {
        return Ok(());
    };
    let mut errs: Vec<String> = Vec::new();
    if a.auth_provider.is_some() {
        errs.push("authProvider cannot be provided in combination with an exec plugin".into());
    }
    if e.command.is_empty() {
        errs.push("command must be specified to use exec authentication plugin".into());
    }
    if e.api_version.is_empty() {
        errs.push("apiVersion must be specified to use exec authentication plugin".into());
    }
    if e.env.iter().flatten().any(|v| v.name.is_empty()) {
        errs.push("env variable name must be specified to use exec authentication plugin".into());
    }
    match e.interactive_mode.as_str() {
        "" => {
            errs.push("interactiveMode must be specified to use exec authentication plugin".into())
        }
        "Never" | "IfAvailable" | "Always" => {}
        other => errs.push(format!("invalid interactiveMode: {other:?}")),
    }
    if let Err(err) = kubernetes_rs_client::exec_auth::validate_plugin_policy(&e.plugin_policy) {
        errs.push(format!("allowlist misconfiguration: {err}"));
    }
    if errs.is_empty() {
        Ok(())
    } else {
        Err(format!("[{}]", errs.join(", ")))
    }
}

/// The loading rules for a `--kubeconfig` flag (`ExplicitPath`) or, without
/// it, the `KUBECONFIG` / `~/.kube/config` chain.
pub fn loading_rules_for(flags: &ConfigFlags) -> LoadingRules {
    let mut rules = default_loading_rules();
    if let Some(p) = flags.kubeconfig.as_deref().filter(|p| !p.is_empty()) {
        rules.explicit_path = p.to_string();
    }
    rules
}

#[cfg(test)]
mod exec_cluster_tests {
    use super::*;

    /// `ConfigToExecCluster` copies the effective `config.Host`, the TLS
    /// settings and the proxy (rest/exec.go:52-60), not the raw kubeconfig
    /// `server` field.
    #[test]
    fn exec_cluster_reports_effective_server_and_settings() {
        let c = Cluster {
            tls_server_name: "sni.example".into(),
            insecure_skip_tls_verify: true,
            certificate_authority_data: "Q0E=".into(),
            disable_compression: true,
            proxy_url: "http://proxy:3128".into(),
            ..Cluster::default()
        };
        let got = exec_cluster(&c, "https://localhost:6443").unwrap();
        assert_eq!(got.server, "https://localhost:6443");
        assert_eq!(got.tls_server_name, "sni.example");
        assert!(got.insecure_skip_tls_verify);
        assert_eq!(got.certificate_authority_data, b"CA");
        assert_eq!(got.proxy_url, "http://proxy:3128");
        assert!(got.disable_compression);
    }

    /// An unreadable CA is an error even with `insecure-skip-tls-verify`
    /// (`dataFromSliceOrFile` runs regardless, rest/exec.go:32-35).
    #[test]
    fn exec_cluster_ca_load_error_is_propagated() {
        let c = Cluster {
            insecure_skip_tls_verify: true,
            certificate_authority: "/nonexistent/ca.pem".into(),
            ..Cluster::default()
        };
        let e = exec_cluster(&c, "https://h").unwrap_err();
        assert!(
            e.contains("failed to load CA bundle for execProvider"),
            "{e}"
        );
    }
}

#[cfg(test)]
mod exec_defaults_tests {
    use super::*;

    fn load(yaml: &str) -> Config {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("kubeconfig");
        std::fs::write(&p, yaml).unwrap();
        load_from_file(&p).unwrap()
    }

    fn user(api: &str, mode: &str, extra: &str) -> String {
        format!(
            "apiVersion: v1\nkind: Config\nusers:\n- name: u\n  user:\n{extra}    exec:\n      apiVersion: {api}\n      command: plugin\n{mode}"
        )
    }

    /// `SetDefaults_ExecConfig`: v1beta1 without interactiveMode is
    /// IfAvailable and valid; v1 without it is rejected.
    #[test]
    fn interactive_mode_defaults_for_v1beta1_only() {
        let c = load(&user("client.authentication.k8s.io/v1beta1", "", ""));
        let a = &c.auth_infos["u"];
        assert_eq!(a.exec.as_ref().unwrap().interactive_mode, "IfAvailable");
        assert!(validate_exec(a).is_ok());

        let c = load(&user("client.authentication.k8s.io/v1", "", ""));
        let e = validate_exec(&c.auth_infos["u"]).unwrap_err();
        assert!(e.contains("interactiveMode must be specified"), "{e}");

        let c = load(&user(
            "client.authentication.k8s.io/v1",
            "      interactiveMode: Never\n",
            "",
        ));
        assert!(validate_exec(&c.auth_infos["u"]).is_ok());

        // An explicit value is never overwritten by the default.
        let c = load(&user(
            "client.authentication.k8s.io/v1beta1",
            "      interactiveMode: Never\n",
            "",
        ));
        assert_eq!(
            c.auth_infos["u"].exec.as_ref().unwrap().interactive_mode,
            "Never"
        );
    }

    /// `validateAuthInfo` rejects auth-provider combined with exec.
    #[test]
    fn auth_provider_with_exec_is_rejected() {
        let c = load(&user(
            "client.authentication.k8s.io/v1",
            "      interactiveMode: Never\n",
            "    auth-provider:\n      name: gcp\n",
        ));
        let e = validate_exec(&c.auth_infos["u"]).unwrap_err();
        assert!(
            e.contains("authProvider cannot be provided in combination with an exec plugin"),
            "{e}"
        );
    }
}

#[cfg(test)]
mod auth_provider_tests {
    use super::*;

    fn client_for(user: &str) -> Result<(), String> {
        let auth_info: AuthInfo = serde_yaml::from_str(user).unwrap();
        build_api_client(&ResolvedConfig {
            cluster: Cluster::default(),
            auth_info,
            namespace: String::new(),
            timeout: None,
        })
        .map(|_| ())
    }

    #[test]
    fn an_unknown_auth_provider_is_refused() {
        assert_eq!(
            client_for("auth-provider:\n  name: nope\n").unwrap_err(),
            "no Auth Provider found for name \"nope\""
        );
    }

    /// The `azure` and `gcp` stubs.
    #[test]
    fn removed_auth_providers_say_so() {
        for name in ["azure", "gcp"] {
            let e = client_for(&format!("auth-provider:\n  name: {name}\n")).unwrap_err();
            assert!(
                e.starts_with(&format!("The {name} auth plugin has been removed.")),
                "{e}"
            );
        }
    }

    #[test]
    fn the_oidc_auth_provider_is_registered() {
        client_for(
            "auth-provider:\n  name: oidc\n  config:\n    idp-issuer-url: https://issuer.invalid\n    client-id: kubectl\n",
        )
        .unwrap();
        assert_eq!(
            client_for("auth-provider:\n  name: oidc\n").unwrap_err(),
            "Must provide idp-issuer-url"
        );
    }

    /// `PersisterForUser`: the refreshed tokens go back to the file the user
    /// entry came from.
    #[test]
    fn refreshed_tokens_are_written_to_the_users_kubeconfig() {
        use kubernetes_rs_client::oidc::ConfigPersister;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config");
        std::fs::write(
            &file,
            "apiVersion: v1\nkind: Config\nusers:\n- name: u\n  user:\n    auth-provider:\n      name: oidc\n      config:\n        id-token: old\n",
        )
        .unwrap();
        let origin = load_from_file(&file).unwrap().auth_infos["u"]
            .origin
            .clone();
        let config = [("id-token".to_string(), "new".to_string())].into();
        KubeconfigPersister(origin).persist(&config).unwrap();
        let written = load_from_file(&file).unwrap();
        let provider = written.auth_infos["u"].auth_provider.as_ref().unwrap();
        assert_eq!(provider["config"]["id-token"].as_str(), Some("new"));
    }

    /// exec + auth-provider reports the validation error, not the provider one
    /// (validation.go:308-310 runs before rest.GetAuthProvider).
    #[test]
    fn auth_provider_with_exec_reports_validation_error() {
        let a: AuthInfo = serde_yaml::from_str(
            "auth-provider:\n  name: gcp\nexec:\n  apiVersion: client.authentication.k8s.io/v1\n  command: plugin\n  interactiveMode: Never\n",
        )
        .unwrap();
        let r = ResolvedConfig {
            cluster: Cluster::default(),
            auth_info: a,
            namespace: String::new(),
            timeout: None,
        };
        let Err(e) = build_api_client(&r) else {
            panic!("expected error");
        };
        assert!(
            e.contains("authProvider cannot be provided in combination with an exec plugin"),
            "{e}"
        );
    }
}
