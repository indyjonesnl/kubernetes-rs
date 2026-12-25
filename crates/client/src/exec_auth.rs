//! client-go exec credential plugin runner (`client.authentication.k8s.io`).
//!
//! Port of `staging/src/k8s.io/client-go/plugin/pkg/client/auth/exec/exec.go`
//! (release-1.35): `newAuthenticator` (:165: apiVersion and plugin-policy
//! validation, `filepath.Clean(command)`, env), `isInteractive` (:236),
//! `refreshCredsLocked` (:434: `KUBERNETES_EXEC_INFO`, run, decode, status
//! validation), `wrapCmdRunErrorLocked` (:548: install hint, exit code),
//! `updateCommandAndCheckAllowlistLocked` / `checkAllowlistLocked` /
//! `resolveAllowListEntriesLocked` (:580-:640), `ValidatePluginPolicy` (:660)
//! and the `sometimes` rate limiter for the install hint.
//!
//! This slice runs the plugin and returns its status. Credential caching and
//! expiry, X.509 parsing of the returned pair, connection rotation and wiring
//! into the HTTP client are separate (backlog client-P2-15b).

use std::collections::HashSet;
use std::io::IsTerminal;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// `execInfoEnv` (exec.go:56).
pub const EXEC_INFO_ENV: &str = "KUBERNETES_EXEC_INFO";

/// `installHintVerboseHelp` (exec.go:57).
pub const INSTALL_HINT_VERBOSE_HELP: &str = "\n\nIt looks like you are trying to use a client-go credential plugin that is not installed.\n\nTo learn more about this feature, consult the documentation available at:\n      https://kubernetes.io/docs/reference/access-authn-authz/authentication/#client-go-credential-plugins";

const V1: &str = "client.authentication.k8s.io/v1";
const V1BETA1: &str = "client.authentication.k8s.io/v1beta1";

/// `api.ExecEnvVar`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecEnvVar {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub value: String,
}

/// `api.AllowlistEntry`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AllowlistEntry {
    #[serde(default)]
    pub name: String,
}

/// `api.PluginPolicy`: `"" | "AllowAll" | "DenyAll" | "Allowlist"`.
/// `allowlist: None` is a nil Go slice (distinct from an empty one).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginPolicy {
    #[serde(default)]
    pub policy_type: String,
    #[serde(default)]
    pub allowlist: Option<Vec<AllowlistEntry>>,
}

impl PluginPolicy {
    fn is_unset(&self) -> bool {
        *self == Self::default()
    }
}

/// `api.ExecConfig` (client-go/tools/clientcmd/api/types.go).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecConfig {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub api_version: String,
    #[serde(default)]
    pub command: String,
    /// `None` is Go's nil slice, distinct from `[]`: `config view` prints
    /// them as `null` and `[]`.
    #[serde(default)]
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub env: Option<Vec<ExecEnvVar>>,
    /// `Never | IfAvailable | Always`; empty is rejected, as upstream.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub interactive_mode: String,
    #[serde(default)]
    pub provide_cluster_info: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub install_hint: String,
    #[serde(default, skip_serializing_if = "PluginPolicy::is_unset")]
    pub plugin_policy: PluginPolicy,
    /// `StdinUnavailable` (set by the client, not from kubeconfig YAML).
    #[serde(skip)]
    pub stdin_unavailable: bool,
    #[serde(skip)]
    pub stdin_unavailable_message: String,
}

/// `clientauthentication.Cluster` (sent when `provideClusterInfo`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cluster {
    pub server: String,
    #[serde(
        rename = "tls-server-name",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub tls_server_name: String,
    #[serde(
        rename = "insecure-skip-tls-verify",
        skip_serializing_if = "std::ops::Not::not",
        default
    )]
    pub insecure_skip_tls_verify: bool,
    /// Raw PEM; base64 on the wire (`[]byte`).
    #[serde(
        rename = "certificate-authority-data",
        skip_serializing_if = "Vec::is_empty",
        default,
        with = "b64"
    )]
    pub certificate_authority_data: Vec<u8>,
    #[serde(
        rename = "proxy-url",
        skip_serializing_if = "String::is_empty",
        default
    )]
    pub proxy_url: String,
    #[serde(
        rename = "disable-compression",
        skip_serializing_if = "std::ops::Not::not",
        default
    )]
    pub disable_compression: bool,
    /// The cluster's `client.authentication.k8s.io/exec` extension.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub config: Option<serde_json::Value>,
}

mod b64 {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(serde::de::Error::custom)
    }
}

/// `ExecCredentialStatus`: what the plugin returned.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecCredentialStatus {
    pub token: String,
    pub client_certificate_data: String,
    pub client_key_data: String,
    /// `a.exp`: when the credentials expire (`None` is the zero time).
    pub expiration: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireStatus {
    #[serde(default)]
    expiration_timestamp: Option<String>,
    #[serde(default)]
    token: String,
    #[serde(default)]
    client_certificate_data: String,
    #[serde(default)]
    client_key_data: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireCredential {
    #[serde(default)]
    api_version: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    status: Option<WireStatus>,
}

/// The labels of one run (`incrementCallsMetric`, exec/metrics.go). The outer
/// error is `cmd.Start` failing, the inner one `cmd.Wait`: a failure to start
/// the process is upstream's `exec.Error` / `fs.PathError`, while a `Wait`
/// error that is not an exit status falls to the `default` case.
fn call_outcome(
    run: &std::io::Result<std::io::Result<std::process::Output>>,
) -> (i32, &'static str) {
    match run {
        Ok(Ok(out)) if out.status.success() => (0, "no_error"),
        // `ExitError.ExitCode` is -1 for a process ended by a signal.
        Ok(Ok(out)) => (out.status.code().unwrap_or(-1), "plugin_execution_error"),
        Err(e) if e.raw_os_error().is_some() || e.kind() == std::io::ErrorKind::NotFound => {
            (1, "plugin_not_found_error")
        }
        Err(_) | Ok(Err(_)) => (1, "client_internal_error"),
    }
}

/// `sometimes` (exec.go:100): runs a function at most `threshold` times per
/// `interval` window.
struct Sometimes {
    threshold: usize,
    interval: Duration,
    state: Mutex<(usize, Option<Instant>)>,
}

impl Sometimes {
    fn do_once(&self, f: impl FnOnce()) {
        let mut st = self.state.lock().unwrap();
        let now = Instant::now();
        let window = *st.1.get_or_insert(now);
        if now.duration_since(window) >= self.interval {
            *st = (0, Some(now));
        }
        if st.0 < self.threshold {
            st.0 += 1;
            f();
        }
    }
}

/// `filepath.Clean` for the command (lexical: `.`, `..`, repeated `/`).
fn clean_path(p: &str) -> String {
    if p.is_empty() {
        return ".".into();
    }
    let rooted = p.starts_with('/');
    let mut parts: Vec<String> = Vec::new();
    for c in Path::new(p).components() {
        match c {
            Component::Normal(s) => parts.push(s.to_string_lossy().into_owned()),
            Component::ParentDir => {
                if parts.last().is_some_and(|l| l != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..".into());
                }
            }
            _ => {}
        }
    }
    let joined = parts.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".into(),
        (false, false) => joined,
    }
}

/// `exec.LookPath`: a name with a separator is checked as is, otherwise each
/// `PATH` entry is searched for an executable file.
pub fn look_path(file: &str) -> std::io::Result<PathBuf> {
    use std::os::unix::fs::PermissionsExt;
    let executable = |p: &Path| {
        std::fs::metadata(p)
            .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    };
    let not_found = || {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("exec: {file:?}: executable file not found in $PATH"),
        )
    };
    if file.contains('/') {
        return if executable(Path::new(file)) {
            Ok(PathBuf::from(file))
        } else {
            Err(not_found())
        };
    }
    for dir in std::env::var("PATH").unwrap_or_default().split(':') {
        let dir = if dir.is_empty() { "." } else { dir };
        let p = Path::new(dir).join(file);
        if executable(&p) {
            return Ok(p);
        }
    }
    Err(not_found())
}

/// `ValidatePluginPolicy` (exec.go:660).
pub fn validate_plugin_policy(policy: &PluginPolicy) -> Result<(), String> {
    match policy.policy_type.as_str() {
        "" | "AllowAll" | "DenyAll" => {
            if policy.allowlist.is_some() {
                return Err(format!(
                    "misconfigured credential plugin allowlist: plugin policy is {:?} but allowlist is non-nil",
                    policy.policy_type
                ));
            }
            Ok(())
        }
        "Allowlist" => validate_allowlist(policy.allowlist.as_deref()),
        other => Err(format!("unknown plugin policy: {other:?}")),
    }
}

/// `validateAllowlist` (exec.go:677).
fn validate_allowlist(list: Option<&[AllowlistEntry]>) -> Result<(), String> {
    let Some(list) = list else {
        return Err(
            "credential plugin policy set to \"Allowlist\", but allowlist is unspecified".into(),
        );
    };
    if list.is_empty() {
        return Err("credential plugin policy set to \"Allowlist\", but allowlist is empty; use \"DenyAll\" policy instead".into());
    }
    for (i, item) in list.iter().enumerate() {
        if *item == AllowlistEntry::default() {
            return Err(format!(
                "misconfigured credential plugin allowlist: empty allowlist entry #{}",
                i + 1
            ));
        }
        let cleaned = clean_path(&item.name);
        if cleaned != item.name {
            return Err(format!(
                "non-normalized file path: {:?} vs {:?}",
                item.name, cleaned
            ));
        }
    }
    Ok(())
}

/// The exec plugin authenticator (`Authenticator`, exec.go:262) without the
/// credential cache.
pub struct Authenticator {
    /// Key of this authenticator in `certificateExpirationTracker`.
    id: u64,
    cmd: String,
    args: Vec<String>,
    group_version: &'static str,
    env: Vec<String>,
    cluster: Option<Cluster>,
    provide_cluster_info: bool,
    allowlist_lookup: Mutex<HashSet<String>>,
    plugin_policy: PluginPolicy,
    install_hint: String,
    sometimes: Sometimes,
    interactive_mode: String,
    stdin_unavailable: bool,
    stdin_unavailable_message: String,
    is_terminal: Box<dyn Fn() -> bool + Send + Sync>,
    /// `now` (stubbable for testing).
    now: Box<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    /// `mu`, `cachedCreds`, `exp`: the mutex also guards calling the plugin,
    /// so an interactive plugin is only run once at a time.
    state: Mutex<CredsState>,
}

/// `credentials` (exec.go:243): what the last plugin run produced.
#[derive(Debug, PartialEq, Eq)]
pub struct Credentials {
    pub token: String,
    /// The parsed client certificate/key pair, if the plugin returned one.
    pub cert: Option<ClientCert>,
}

/// `tls.Certificate` with `Leaf` populated.
#[derive(Debug, PartialEq, Eq)]
pub struct ClientCert {
    pub certificate_pem: String,
    pub key_pem: String,
    /// Leaf `NotBefore` / `NotAfter`.
    pub not_before: DateTime<Utc>,
    pub not_after: DateTime<Utc>,
}

#[derive(Default)]
struct CredsState {
    cached: Option<Arc<Credentials>>,
    exp: Option<DateTime<Utc>>,
    /// How many times a rotated client certificate replaced another one
    /// (`connTracker.CloseAll()` is called on each; the wiring that owns the
    /// connections closes them when this changes).
    cert_rotations: u64,
}

/// `tls.X509KeyPair` followed by `x509.ParseCertificate(cert.Certificate[0])`
/// (exec.go:508-525).
fn parse_client_cert(cert_pem: &str, key_pem: &str) -> Result<ClientCert, String> {
    let fail = |e: String| format!("failed parsing client key/certificate: {e}");
    let certs = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| fail(e.to_string()))?;
    if certs.is_empty() {
        return Err(fail(
            "tls: failed to find any PEM data in certificate input".into(),
        ));
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|e| fail(e.to_string()))?
        .ok_or_else(|| fail("tls: failed to find any PEM data in key input".into()))?;
    let signer = rustls::crypto::aws_lc_rs::sign::any_supported_type(&key)
        .map_err(|e| fail(format!("tls: failed to parse private key: {e}")))?;
    // X509KeyPair also rejects a key that does not match the certificate.
    rustls::sign::CertifiedKey::new(certs.clone(), signer)
        .keys_match()
        .map_err(|_| fail("tls: private key does not match public key".into()))?;
    let (_, leaf) = x509_parser::parse_x509_certificate(certs[0].as_ref())
        .map_err(|e| format!("failed parsing client leaf certificate: {e}"))?;
    let ts = |t: x509_parser::time::ASN1Time| {
        DateTime::<Utc>::from_timestamp(t.timestamp(), 0).unwrap_or_default()
    };
    Ok(ClientCert {
        certificate_pem: cert_pem.to_string(),
        key_pem: key_pem.to_string(),
        not_before: ts(leaf.validity().not_before),
        not_after: ts(leaf.validity().not_after),
    })
}

impl Authenticator {
    /// `newAuthenticator` (exec.go:165) with the real terminal check.
    pub fn new(config: &ExecConfig, cluster: Option<Cluster>) -> Result<Self, String> {
        Self::with_terminal(config, cluster, Box::new(|| std::io::stdin().is_terminal()))
    }

    /// `newAuthenticator` with an injectable `isTerminalFunc`.
    pub fn with_terminal(
        config: &ExecConfig,
        cluster: Option<Cluster>,
        is_terminal: Box<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self, String> {
        let group_version = match config.api_version.as_str() {
            V1 => V1,
            V1BETA1 => V1BETA1,
            other => return Err(format!("exec plugin: invalid apiVersion {other:?}")),
        };
        validate_plugin_policy(&config.plugin_policy)
            .map_err(|e| format!("invalid plugin policy: {e}"))?;
        let allowlist_lookup = config
            .plugin_policy
            .allowlist
            .iter()
            .flatten()
            .filter(|e| !e.name.is_empty())
            .map(|e| e.name.clone())
            .collect();
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        Ok(Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            cmd: clean_path(&config.command),
            args: config.args.clone().unwrap_or_default(),
            group_version,
            env: config
                .env
                .iter()
                .flatten()
                .map(|e| format!("{}={}", e.name, e.value))
                .collect(),
            cluster,
            provide_cluster_info: config.provide_cluster_info,
            allowlist_lookup: Mutex::new(allowlist_lookup),
            plugin_policy: config.plugin_policy.clone(),
            install_hint: config.install_hint.clone(),
            sometimes: Sometimes {
                threshold: 10,
                interval: Duration::from_secs(3600),
                state: Mutex::new((0, None)),
            },
            interactive_mode: config.interactive_mode.clone(),
            stdin_unavailable: config.stdin_unavailable,
            stdin_unavailable_message: config.stdin_unavailable_message.clone(),
            is_terminal,
            now: Box::new(Utc::now),
            state: Mutex::new(CredsState::default()),
        })
    }

    /// `isInteractive` (exec.go:236).
    fn interactive(&self) -> Result<bool, String> {
        match self.interactive_mode.as_str() {
            "Never" => Ok(false),
            "IfAvailable" => Ok(!self.stdin_unavailable && (self.is_terminal)()),
            "Always" => {
                if !(self.is_terminal)() {
                    return Err("standard input is not a terminal".into());
                }
                if self.stdin_unavailable {
                    let suffix = if self.stdin_unavailable_message.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", self.stdin_unavailable_message)
                    };
                    return Err(format!("standard input is unavailable{suffix}"));
                }
                Ok(true)
            }
            other => Err(format!("unknown interactiveMode: {other:?}")),
        }
    }

    /// `updateCommandAndCheckAllowlistLocked` (exec.go:580). Returns the
    /// (possibly resolved) command path.
    fn check_policy(&self) -> Result<String, String> {
        match self.plugin_policy.policy_type.as_str() {
            "" | "AllowAll" => Ok(self.cmd.clone()),
            "DenyAll" => Err(format!(
                "plugin {:?} not allowed: policy set to \"DenyAll\"",
                self.cmd
            )),
            "Allowlist" => self.check_allowlist(),
            other => Err(format!("unknown plugin policy {other:?}")),
        }
    }

    /// `checkAllowlistLocked` (exec.go:595). `exec.Command` resolves a bare
    /// name through `LookPath`; a name with a separator is used as is.
    fn check_allowlist(&self) -> Result<String, String> {
        let (mut path, resolve_err) = if self.cmd.contains('/') {
            (self.cmd.clone(), None)
        } else {
            match look_path(&self.cmd) {
                Ok(p) => (p.to_string_lossy().into_owned(), None),
                Err(e) => (self.cmd.clone(), Some(e)),
            }
        };
        {
            let l = self.allowlist_lookup.lock().unwrap();
            if l.contains(&self.cmd) || l.contains(&path) {
                return Ok(path);
            }
        }
        let resolved = if path != self.cmd {
            match resolve_err {
                Some(e) => Err(e),
                None => Ok(PathBuf::from(&path)),
            }
        } else {
            look_path(&path)
        };
        let resolved = match resolved {
            Ok(p) => p.to_string_lossy().into_owned(),
            Err(e) => {
                return Err(format!(
                    "plugin path {path:?} cannot be resolved for credential plugin allowlist check: {e}"
                ))
            }
        };
        path.clone_from(&resolved);
        if self.allowlist_lookup.lock().unwrap().contains(&resolved) {
            return Ok(path);
        }
        self.resolve_allow_list_entries(&path);
        if self.allowlist_lookup.lock().unwrap().contains(&resolved) {
            return Ok(path);
        }
        Err(format!(
            "plugin path {path:?} is not permitted by the credential plugin allowlist"
        ))
    }

    /// `resolveAllowListEntriesLocked` (exec.go:640): add the `LookPath`
    /// resolution of every allowlist entry that shares the command's basename.
    fn resolve_allow_list_entries(&self, command_hint: &str) {
        let base = |s: &str| {
            Path::new(s)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default()
        };
        let hint = base(command_hint);
        for entry in self.plugin_policy.allowlist.iter().flatten() {
            if !hint.is_empty() && hint != base(&entry.name) {
                continue;
            }
            if let Ok(p) = look_path(&entry.name) {
                self.allowlist_lookup
                    .lock()
                    .unwrap()
                    .insert(p.to_string_lossy().into_owned());
            }
        }
    }

    /// `wrapCmdRunErrorLocked` (exec.go:548).
    fn wrap_run_error(
        &self,
        err: &std::io::Error,
        status: Option<std::process::ExitStatus>,
    ) -> String {
        if let Some(st) = status {
            return format!(
                "exec: executable {} failed with exit code {}",
                self.cmd,
                st.code().unwrap_or(-1)
            );
        }
        if err.kind() == std::io::ErrorKind::NotFound {
            let mut b = format!("exec: executable {} not found", self.cmd);
            self.sometimes.do_once(|| {
                b.push_str(INSTALL_HINT_VERBOSE_HELP);
                if !self.install_hint.is_empty() {
                    b.push_str("\n\n");
                    b.push_str(&self.install_hint);
                }
            });
            return b;
        }
        format!("exec: {err}")
    }

    /// `refreshCredsLocked` (exec.go:434): run the plugin and return the
    /// validated status. Blocking (it waits for the child); async callers
    /// use `spawn_blocking`.
    pub fn refresh_creds(&self) -> Result<ExecCredentialStatus, String> {
        let interactive = self
            .interactive()
            .map_err(|e| format!("exec plugin cannot support interactive mode: {e}"))?;

        let mut spec = serde_json::json!({ "interactive": interactive });
        if self.provide_cluster_info {
            if let Some(c) = &self.cluster {
                spec["cluster"] =
                    serde_json::to_value(c).map_err(|e| format!("encode ExecCredentials: {e}"))?;
            }
        }
        let info = serde_json::json!({
            "kind": "ExecCredential",
            "apiVersion": self.group_version,
            "spec": spec,
        });
        let data =
            serde_json::to_string(&info).map_err(|e| format!("encode ExecCredentials: {e}"))?;

        let program = self.check_policy()?;
        let mut cmd = Command::new(&program);
        cmd.args(&self.args);
        for e in &self.env {
            if let Some((k, v)) = e.split_once('=') {
                cmd.env(k, v);
            }
        }
        cmd.env(EXEC_INFO_ENV, data);
        cmd.stdout(Stdio::piped()).stderr(Stdio::inherit());
        cmd.stdin(if interactive {
            Stdio::inherit()
        } else {
            Stdio::null()
        });

        // `cmd.Run` is `Start` then `Wait`.
        let run = cmd.spawn().map(|child| child.wait_with_output());
        // `incrementCallsMetric` (exec.go:472).
        let (code, call_status) = call_outcome(&run);
        crate::metrics::exec_plugin_call(code, call_status);
        let out = run
            .and_then(|waited| waited)
            .map_err(|e| self.wrap_run_error(&e, None))?;
        if !out.status.success() {
            return Err(self.wrap_run_error(&std::io::Error::other("exit"), Some(out.status)));
        }

        let cred: WireCredential =
            serde_json::from_slice(&out.stdout).map_err(|e| format!("decoding stdout: {e}"))?;
        if cred.kind != "ExecCredential" {
            return Err(format!(
                "decoding stdout: no kind {:?} is registered for version {:?}",
                cred.kind, cred.api_version
            ));
        }
        if cred.api_version != V1 && cred.api_version != V1BETA1 {
            return Err(format!(
                "decoding stdout: no kind \"ExecCredential\" is registered for version {:?}",
                cred.api_version
            ));
        }
        if cred.api_version != self.group_version {
            return Err(format!(
                "exec plugin is configured to use API version {}, plugin returned version {}",
                self.group_version, cred.api_version
            ));
        }
        let status = cred
            .status
            .ok_or("exec plugin didn't return a status field")?;
        if status.token.is_empty()
            && status.client_certificate_data.is_empty()
            && status.client_key_data.is_empty()
        {
            return Err("exec plugin didn't return a token or cert/key pair".into());
        }
        if status.client_certificate_data.is_empty() != status.client_key_data.is_empty() {
            return Err("exec plugin returned only certificate or key, not both".into());
        }
        let expiration = match status.expiration_timestamp.as_deref() {
            None | Some("") => None,
            Some(ts) => Some(
                DateTime::parse_from_rfc3339(ts)
                    .map_err(|e| format!("decoding stdout: parsing time {ts:?}: {e}"))?
                    .with_timezone(&Utc),
            ),
        };
        Ok(ExecCredentialStatus {
            token: status.token,
            client_certificate_data: status.client_certificate_data,
            client_key_data: status.client_key_data,
            expiration,
        })
    }

    /// Stub the clock (`Authenticator.now`).
    pub fn with_now(mut self, now: Box<dyn Fn() -> DateTime<Utc> + Send + Sync>) -> Self {
        self.now = now;
        self
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, CredsState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `credsExpired` (exec.go:386): the zero time never expires.
    fn creds_expired(&self, exp: Option<DateTime<Utc>>) -> bool {
        match exp {
            None => false,
            Some(e) => (self.now)() > e,
        }
    }

    /// `getCreds` (exec.go:401): the cached credentials unless expired,
    /// otherwise run the plugin. Blocking, like `refresh_creds`.
    pub fn get_creds(&self) -> Result<Arc<Credentials>, String> {
        let mut st = self.lock_state();
        if let Some(c) = &st.cached {
            if !self.creds_expired(st.exp) {
                return Ok(c.clone());
            }
        }
        self.refresh_creds_locked(&mut st)?;
        Ok(st.cached.clone().expect("set by refresh_creds_locked"))
    }

    /// `cert` (exec.go:393): the client certificate of the current credentials.
    pub fn cert(&self) -> Result<Option<Arc<Credentials>>, String> {
        let c = self.get_creds()?;
        Ok(c.cert.is_some().then_some(c))
    }

    /// `maybeRefreshCreds` (exec.go:418): force a rotation after a 401 unless
    /// `creds` (pointer identity, as upstream) were already replaced.
    pub fn maybe_refresh_creds(&self, creds: &Arc<Credentials>) -> Result<(), String> {
        let mut st = self.lock_state();
        match &st.cached {
            Some(c) if Arc::ptr_eq(c, creds) => {}
            // Credentials already rotated.
            _ => return Ok(()),
        }
        self.refresh_creds_locked(&mut st)
    }

    /// Number of client-certificate rotations seen so far (each is a
    /// `connTracker.CloseAll()` upstream).
    pub fn cert_rotations(&self) -> u64 {
        self.lock_state().cert_rotations
    }

    /// `refreshCredsLocked` (exec.go:434-542) tail: run the plugin, validate
    /// the pair, replace the cache, set `exp`.
    fn refresh_creds_locked(&self, st: &mut CredsState) -> Result<(), String> {
        let status = self.refresh_creds()?;
        // a.exp = cred.Status.ExpirationTimestamp (zero time when absent)
        st.exp = status.expiration;
        let cert =
            if !status.client_key_data.is_empty() && !status.client_certificate_data.is_empty() {
                Some(parse_client_cert(
                    &status.client_certificate_data,
                    &status.client_key_data,
                )?)
            } else {
                None
            };
        let new = Arc::new(Credentials {
            token: status.token,
            cert,
        });
        // Only count a rotation when the TLS cert changed, not for tokens.
        if let Some(old) = &st.cached {
            if old.cert != new.cert {
                if let Some(cert) = &old.cert {
                    crate::metrics::exec_plugin_cert_rotated(cert.not_before);
                }
                st.cert_rotations += 1;
            }
        }
        crate::metrics::exec_plugin_cert_expiry(self.id, new.cert.as_ref().map(|c| c.not_after));
        st.cached = Some(new);
        Ok(())
    }
}
