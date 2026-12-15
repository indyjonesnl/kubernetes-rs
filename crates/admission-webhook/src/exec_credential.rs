//! The client-go exec credential provider a kubeconfig user can name
//! (`staging/src/k8s.io/client-go/plugin/pkg/client/auth/exec/exec.go`:
//! `newAuthenticator`, `getCreds`, `refreshCredsLocked`, `isInteractive`,
//! `wrapCmdRunErrorLocked`), reached through `restConfigFromKubeconfig`
//! (`util/webhook/authentication.go:267` `config.ExecProvider = ..Exec.DeepCopy()`).
//!
//! The plugin runs with `KUBERNETES_EXEC_INFO` set, its stdout is decoded as an
//! `ExecCredential`, and the result is cached until `status.expirationTimestamp`
//! (`credsExpired`), after which the next resolution runs it again. Authenticators
//! are cached per exec config, as `cacheKey` does.
//!
//! A 401 from the webhook forces a rotation through [`maybe_refresh_creds`]
//! (`roundTripper.RoundTrip` -> `maybeRefreshCreds`, exec.go:379,418-432), unless
//! another request already rotated the credentials it used.
//!
//! Not ported: `ExecProvider.Config` (`spec.cluster.config`). A webhook's exec
//! stanza comes from `restConfigFromKubeconfig` (`util/webhook/authentication.go:267`,
//! over `clientcmd` `RawConfig()`), which never reads a cluster entry; only
//! `DirectClientConfig.ClientConfig` (clientcmd/client_config.go:313) copies the
//! `client.authentication.k8s.io/exec` cluster extension into `ExecProvider.Config`,
//! so for a webhook it is always nil (and omitted from `spec.cluster`). `pluginPolicy` is
//! `json:"-"` in the kubeconfig API, so a kubeconfig always gets the default
//! `AllowAll`. The apiserver has no terminal, so `IfAvailable` runs
//! non-interactively and `Always` fails as `isInteractive` does.

use crate::auth_info::ExecCluster;
use base64::Engine;
use serde::Deserialize;
use std::collections::HashMap;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};

const EXEC_INFO_ENV: &str = "KUBERNETES_EXEC_INFO";
const API_V1: &str = "client.authentication.k8s.io/v1";
const API_V1BETA1: &str = "client.authentication.k8s.io/v1beta1";

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct ExecConfig {
    pub command: String,
    pub args: Vec<String>,
    pub env: Vec<ExecEnvVar>,
    pub api_version: String,
    pub install_hint: String,
    pub provide_cluster_info: bool,
    pub interactive_mode: String,
}

impl ExecConfig {
    /// Decodes a kubeconfig `exec` stanza and applies `SetDefaults_ExecConfig`
    /// (clientcmd/api/v1/defaults.go:27-37): an empty `interactiveMode`
    /// defaults to `IfAvailable` for the v1beta1 and v1alpha1 APIs only; v1
    /// must declare it.
    pub fn from_value(v: &serde_json::Value) -> Result<Self, String> {
        let mut c: ExecConfig =
            serde_json::from_value(v.clone()).map_err(|e| format!("exec plugin: {e}"))?;
        if c.interactive_mode.is_empty()
            && matches!(
                c.api_version.as_str(),
                "client.authentication.k8s.io/v1beta1" | "client.authentication.k8s.io/v1alpha1"
            )
        {
            c.interactive_mode = "IfAvailable".to_string();
        }
        Ok(c)
    }
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct ExecEnvVar {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct ExecCredential {
    api_version: String,
    status: Option<ExecCredentialStatus>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct ExecCredentialStatus {
    token: String,
    client_certificate_data: String,
    client_key_data: String,
    expiration_timestamp: Option<String>,
}

/// What a successful plugin run yields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecCreds {
    pub token: String,
    /// PEM certificate followed by PEM key, when the plugin returned a pair.
    pub identity_pem: Option<Vec<u8>>,
    exp: Option<chrono::DateTime<chrono::Utc>>,
}

/// `Authenticator.cachedCreds` per `cacheKey`. The credentials are shared by
/// pointer (never copied on a cache hit) so that [`maybe_refresh_creds`] can
/// tell with `Arc::ptr_eq` whether they were rotated meanwhile, as exec.go:423-425
/// compares `creds != a.cachedCreds`.
static CACHE: OnceLock<Mutex<HashMap<String, Arc<ExecCreds>>>> = OnceLock::new();

/// What a request needs to ask for a forced refresh after a 401: the
/// authenticator (exec config + cluster) and the credentials it sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecRefresh {
    cfg: ExecConfig,
    cluster: ExecCluster,
    creds: Arc<ExecCreds>,
}

fn cache_key(cfg: &ExecConfig, cluster: &ExecCluster) -> String {
    // `cacheKey(config, cluster)`: the cluster only participates when it is
    // handed to the plugin (GetAuthenticator gets a nil cluster otherwise).
    format!("{cfg:?}|{:?}", cfg.provide_cluster_info.then_some(cluster))
}

/// `isInteractive` for a process that has no terminal.
fn is_interactive(cfg: &ExecConfig) -> Result<bool, String> {
    match cfg.interactive_mode.as_str() {
        "Never" | "IfAvailable" => Ok(false),
        "Always" => Err("standard input is not a terminal".into()),
        other => Err(format!("unknown interactiveMode: {other:?}")),
    }
}

/// `getCreds`: the cached credentials, or a fresh plugin run when none are
/// cached or they have expired. The `isInteractive` check runs on every
/// refresh (`refreshCredsLocked`), so an invalid mode fails resolution.
pub fn get_creds(cfg: &ExecConfig, cluster: &ExecCluster) -> Result<Arc<ExecCreds>, String> {
    check_api_version(cfg)?;
    let key = cache_key(cfg, cluster);
    let cache = CACHE.get_or_init(Default::default);
    // Held across the plugin run like `a.mu` in `getCreds`, so concurrent
    // callers share one refresh.
    let mut guard = cache.lock().unwrap();
    if let Some(c) = guard.get(&key) {
        // credsExpired: a zero expiry never expires.
        if c.exp.is_none_or(|e| chrono::Utc::now() <= e) {
            return Ok(c.clone());
        }
    }
    let creds = Arc::new(run_blocking(cfg, cluster)?);
    guard.insert(key, creds.clone());
    Ok(creds)
}

/// `apiVersions` lookup in `newAuthenticator`.
fn check_api_version(cfg: &ExecConfig) -> Result<(), String> {
    if cfg.api_version != API_V1 && cfg.api_version != API_V1BETA1 {
        return Err(format!(
            "exec plugin: invalid apiVersion {:?}",
            cfg.api_version
        ));
    }
    Ok(())
}

/// [`get_creds`] plus the handle a 401 needs.
pub fn get_creds_with_refresh(
    cfg: &ExecConfig,
    cluster: &ExecCluster,
) -> Result<(Arc<ExecCreds>, ExecRefresh), String> {
    let creds = get_creds(cfg, cluster)?;
    let handle = ExecRefresh {
        cfg: cfg.clone(),
        cluster: cluster.clone(),
        creds: creds.clone(),
    };
    Ok((creds, handle))
}

/// `maybeRefreshCreds` (exec.go:416-432): runs the plugin to force a rotation
/// of the credentials, unless they were rotated already (the cached pointer is
/// no longer the one the failed request used).
pub fn maybe_refresh_creds(h: &ExecRefresh) -> Result<(), String> {
    let key = cache_key(&h.cfg, &h.cluster);
    let cache = CACHE.get_or_init(Default::default);
    let mut guard = cache.lock().unwrap();
    match guard.get(&key) {
        Some(cur) if Arc::ptr_eq(cur, &h.creds) => {}
        // Credentials already rotated.
        _ => return Ok(()),
    }
    let creds = Arc::new(run_blocking(&h.cfg, &h.cluster)?);
    guard.insert(key, creds);
    Ok(())
}

/// The plugin is a blocking child process; on a multi-threaded runtime tell the
/// scheduler so other tasks keep running while it does.
fn run_blocking(cfg: &ExecConfig, cluster: &ExecCluster) -> Result<ExecCreds, String> {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| refresh(cfg, cluster))
        }
        _ => refresh(cfg, cluster),
    }
}

/// `refreshCredsLocked`.
fn refresh(cfg: &ExecConfig, cluster: &ExecCluster) -> Result<ExecCreds, String> {
    let interactive = is_interactive(cfg)
        .map_err(|e| format!("exec plugin cannot support interactive mode: {e}"))?;
    let mut spec = serde_json::json!({ "interactive": interactive });
    if cfg.provide_cluster_info {
        // `cred.Spec.Cluster = a.cluster` (ConfigToExecCluster, rest/exec.go:52-60);
        // `omitempty` fields are left out like the Go encoder does.
        let mut c = serde_json::json!({ "server": cluster.server });
        if !cluster.tls_server_name.is_empty() {
            c["tls-server-name"] = cluster.tls_server_name.clone().into();
        }
        if !cluster.certificate_authority_data.is_empty() {
            c["certificate-authority-data"] = base64::engine::general_purpose::STANDARD
                .encode(&cluster.certificate_authority_data)
                .into();
        }
        spec["cluster"] = c;
    }
    let info = serde_json::json!({
        "kind": "ExecCredential",
        "apiVersion": cfg.api_version,
        "spec": spec,
    });
    // filepath.Clean of the command.
    let cmd_path = clean_path(&cfg.command);
    let mut cmd = Command::new(&cmd_path);
    cmd.args(&cfg.args);
    // env = os.Environ() + config.Env + KUBERNETES_EXEC_INFO
    for e in &cfg.env {
        cmd.env(&e.name, &e.value);
    }
    cmd.env(EXEC_INFO_ENV, info.to_string());
    cmd.stdin(Stdio::null()).stderr(Stdio::inherit());
    let out = cmd.output().map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            // exec.Error: binary does not exist.
            let mut m = format!("exec: executable {cmd_path} not found");
            if !cfg.install_hint.is_empty() {
                m.push_str(&format!("\n\n{}", cfg.install_hint));
            }
            m
        } else {
            format!("exec: {e}")
        }
    })?;
    if !out.status.success() {
        // exec.ExitError.
        return Err(format!(
            "exec: executable {cmd_path} failed with exit code {}",
            out.status.code().unwrap_or(-1)
        ));
    }
    let cred: ExecCredential =
        serde_json::from_slice(&out.stdout).map_err(|e| format!("decoding stdout: {e}"))?;
    if cred.api_version != cfg.api_version {
        return Err(format!(
            "exec plugin is configured to use API version {}, plugin returned version {}",
            cfg.api_version, cred.api_version
        ));
    }
    let st = cred
        .status
        .ok_or("exec plugin didn't return a status field")?;
    if st.token.is_empty() && st.client_certificate_data.is_empty() && st.client_key_data.is_empty()
    {
        return Err("exec plugin didn't return a token or cert/key pair".into());
    }
    if st.client_certificate_data.is_empty() != st.client_key_data.is_empty() {
        return Err("exec plugin returned only certificate or key, not both".into());
    }
    let exp = match st.expiration_timestamp.as_deref() {
        None | Some("") => None,
        Some(t) => Some(
            chrono::DateTime::parse_from_rfc3339(t)
                .map_err(|e| format!("decoding stdout: {e}"))?
                .with_timezone(&chrono::Utc),
        ),
    };
    let identity_pem = if st.client_key_data.is_empty() {
        None
    } else {
        let mut pem = st.client_certificate_data.into_bytes();
        pem.push(b'\n');
        pem.extend(st.client_key_data.into_bytes());
        Some(pem)
    };
    Ok(ExecCreds {
        token: st.token,
        identity_pem,
        exp,
    })
}

/// Go `filepath.Clean` for the common cases (collapse `//`, `/./`, trailing `/`).
fn clean_path(p: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for s in p.split('/') {
        if s.is_empty() || s == "." {
            continue;
        }
        parts.push(s);
    }
    let joined = parts.join("/");
    if p.starts_with('/') {
        format!("/{joined}")
    } else if joined.is_empty() {
        ".".into()
    } else {
        joined
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn script(dir: &std::path::Path, name: &str, body: &str) -> String {
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p.to_string_lossy().into_owned()
    }

    fn cfg(cmd: String) -> ExecConfig {
        ExecConfig {
            command: cmd,
            api_version: API_V1.into(),
            interactive_mode: "Never".into(),
            ..Default::default()
        }
    }

    #[test]
    fn token_is_returned_and_cached_until_expiry() {
        let d = tempfile_dir("tok");
        let counter = d.join("n");
        let s = script(
            &d,
            "p.sh",
            &format!(
                "echo x >> {c}\necho '{{\"apiVersion\":\"{API_V1}\",\"kind\":\"ExecCredential\",\"status\":{{\"token\":\"abc\",\"expirationTimestamp\":\"2999-01-01T00:00:00Z\"}}}}'",
                c = counter.display()
            ),
        );
        let c = cfg(s);
        assert_eq!(get_creds(&c, &ExecCluster::default()).unwrap().token, "abc");
        assert_eq!(get_creds(&c, &ExecCluster::default()).unwrap().token, "abc");
        assert_eq!(std::fs::read_to_string(counter).unwrap().lines().count(), 1);
    }

    #[test]
    fn expired_credentials_run_the_plugin_again() {
        let d = tempfile_dir("exp");
        let counter = d.join("n");
        let s = script(
            &d,
            "p.sh",
            &format!(
                "echo x >> {c}\necho '{{\"apiVersion\":\"{API_V1}\",\"status\":{{\"token\":\"t\",\"expirationTimestamp\":\"2000-01-01T00:00:00Z\"}}}}'",
                c = counter.display()
            ),
        );
        let c = cfg(s);
        get_creds(&c, &ExecCluster::default()).unwrap();
        get_creds(&c, &ExecCluster::default()).unwrap();
        assert_eq!(std::fs::read_to_string(counter).unwrap().lines().count(), 2);
    }

    #[test]
    fn exec_info_env_and_config_env_reach_the_plugin() {
        let d = tempfile_dir("env");
        let s = script(
            &d,
            "p.sh",
            &format!(
                "case \"$KUBERNETES_EXEC_INFO\" in *'\"interactive\":false'*) ;; *) exit 3;; esac\necho \"{{\\\"apiVersion\\\":\\\"{API_V1}\\\",\\\"status\\\":{{\\\"token\\\":\\\"$MYVAR\\\"}}}}\""
            ),
        );
        let mut c = cfg(s);
        c.env = vec![ExecEnvVar {
            name: "MYVAR".into(),
            value: "from-env".into(),
        }];
        assert_eq!(
            get_creds(&c, &ExecCluster::default()).unwrap().token,
            "from-env"
        );
    }

    #[test]
    fn failures_match_client_go_messages() {
        let d = tempfile_dir("fail");
        let mut c = cfg(d.join("missing").to_string_lossy().into_owned());
        c.install_hint = "brew install x".into();
        let e = get_creds(&c, &ExecCluster::default()).unwrap_err();
        assert!(
            e.contains("not found") && e.contains("brew install x"),
            "{e}"
        );

        let s = script(&d, "bad.sh", "exit 7");
        let e = get_creds(&cfg(s), &ExecCluster::default()).unwrap_err();
        assert!(e.contains("failed with exit code 7"), "{e}");

        let s = script(
            &d,
            "nostatus.sh",
            &format!("echo '{{\"apiVersion\":\"{API_V1}\"}}'"),
        );
        assert_eq!(
            get_creds(&cfg(s), &ExecCluster::default()).unwrap_err(),
            "exec plugin didn't return a status field"
        );

        let s = script(
            &d,
            "ver.sh",
            "echo '{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"status\":{\"token\":\"t\"}}'",
        );
        let e = get_creds(&cfg(s), &ExecCluster::default()).unwrap_err();
        assert!(e.contains("is configured to use API version"), "{e}");

        let mut bad = cfg("x".into());
        bad.api_version = "v2".into();
        assert!(get_creds(&bad, &ExecCluster::default())
            .unwrap_err()
            .contains("invalid apiVersion"));
        let mut always = cfg("x".into());
        always.interactive_mode = "Always".into();
        assert!(get_creds(&always, &ExecCluster::default())
            .unwrap_err()
            .contains("interactive mode"));
    }

    #[test]
    fn interactive_mode_defaults_follow_set_defaults_exec_config() {
        let v = |api: &str, mode: Option<&str>| {
            let mut o = serde_json::json!({"command": "c", "apiVersion": api});
            if let Some(m) = mode {
                o["interactiveMode"] = m.into();
            }
            ExecConfig::from_value(&o).unwrap().interactive_mode
        };
        assert_eq!(
            v("client.authentication.k8s.io/v1beta1", None),
            "IfAvailable"
        );
        assert_eq!(
            v("client.authentication.k8s.io/v1alpha1", None),
            "IfAvailable"
        );
        assert_eq!(v("client.authentication.k8s.io/v1", None), "");
        assert_eq!(
            v("client.authentication.k8s.io/v1beta1", Some("Never")),
            "Never"
        );
        // a v1 plugin that does not declare it still fails, as upstream validation does
        let mut c = cfg("x".into());
        c.interactive_mode = String::new();
        assert!(get_creds(&c, &ExecCluster::default())
            .unwrap_err()
            .contains("interactiveMode"));
    }

    #[test]
    fn provide_cluster_info_carries_the_effective_cluster() {
        let d = tempfile_dir("cluster");
        let out = d.join("info");
        let s = script(
            &d,
            "p.sh",
            &format!(
                "echo \"$KUBERNETES_EXEC_INFO\" > {o}\necho '{{\"apiVersion\":\"{API_V1}\",\"status\":{{\"token\":\"t\"}}}}'",
                o = out.display()
            ),
        );
        let mut c = cfg(s);
        c.provide_cluster_info = true;
        let cluster = ExecCluster {
            server: "https://hook.ns.svc:443".into(),
            tls_server_name: "hook.ns.svc".into(),
            certificate_authority_data: b"PEMDATA".to_vec(),
        };
        get_creds(&c, &cluster).unwrap();
        let info: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(out).unwrap()).unwrap();
        let cl = &info["spec"]["cluster"];
        assert_eq!(cl["server"], "https://hook.ns.svc:443");
        assert_eq!(cl["tls-server-name"], "hook.ns.svc");
        assert_eq!(cl["certificate-authority-data"], "UEVNREFUQQ==");
        assert!(cl.get("proxy-url").is_none());
        // `ExecProvider.Config` is nil for a webhook kubeconfig (see module docs).
        assert!(cl.get("config").is_none());
    }

    /// A plugin that counts its runs and returns `token-<n>`.
    fn counting_plugin(tag: &str) -> (ExecConfig, std::path::PathBuf) {
        let d = tempfile_dir(tag);
        let counter = d.join("n");
        let s = script(
            &d,
            "p.sh",
            &format!(
                "echo x >> {c}\nn=$(wc -l < {c} | tr -d ' ')\necho \"{{\\\"apiVersion\\\":\\\"{API_V1}\\\",\\\"status\\\":{{\\\"token\\\":\\\"token-$n\\\"}}}}\"",
                c = counter.display()
            ),
        );
        (cfg(s), counter)
    }

    fn runs(counter: &std::path::Path) -> usize {
        std::fs::read_to_string(counter).unwrap().lines().count()
    }

    #[test]
    fn a_401_forces_exactly_one_rotation() {
        let (c, counter) = counting_plugin("r401");
        let cl = ExecCluster::default();
        let (creds, h) = get_creds_with_refresh(&c, &cl).unwrap();
        assert_eq!(creds.token, "token-1");
        maybe_refresh_creds(&h).unwrap();
        assert_eq!(runs(&counter), 2);
        // The next request picks up the rotated credentials without a run.
        assert_eq!(get_creds(&c, &cl).unwrap().token, "token-2");
        assert_eq!(runs(&counter), 2);
    }

    #[test]
    fn already_rotated_credentials_are_not_refreshed_again() {
        let (c, counter) = counting_plugin("rrot");
        let cl = ExecCluster::default();
        // Two concurrent requests used the same credentials and both got a 401.
        let (_, first) = get_creds_with_refresh(&c, &cl).unwrap();
        let (_, second) = get_creds_with_refresh(&c, &cl).unwrap();
        maybe_refresh_creds(&first).unwrap();
        maybe_refresh_creds(&second).unwrap();
        assert_eq!(runs(&counter), 2, "the second 401 saw rotated credentials");
        // A request holding the rotated credentials may refresh once more.
        let (_, third) = get_creds_with_refresh(&c, &cl).unwrap();
        maybe_refresh_creds(&third).unwrap();
        assert_eq!(runs(&counter), 3);
    }

    #[test]
    fn only_a_401_triggers_the_refresh() {
        let (c, counter) = counting_plugin("r403");
        let (_, h) = get_creds_with_refresh(&c, &ExecCluster::default()).unwrap();
        let creds = crate::auth_info::ClientCredentials {
            exec_refresh: Some(h),
            ..Default::default()
        };
        creds.on_unauthorized(403);
        creds.on_unauthorized(200);
        assert_eq!(runs(&counter), 1);
        creds.on_unauthorized(401);
        assert_eq!(runs(&counter), 2);
    }

    fn tempfile_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!(
            "exec-cred-{tag}-{}-{}",
            std::process::id(),
            rand::random::<u32>()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }
}
