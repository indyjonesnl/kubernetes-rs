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
//! Not ported: the 401-triggered forced refresh of `roundTripper.RoundTrip`, and
//! `spec.cluster` beyond the server (`provideClusterInfo`). `pluginPolicy` is
//! `json:"-"` in the kubeconfig API, so a kubeconfig always gets the default
//! `AllowAll`. The apiserver has no terminal, so `IfAvailable` runs
//! non-interactively and `Always` fails as `isInteractive` does.

use serde::Deserialize;
use std::collections::HashMap;
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock};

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

static CACHE: OnceLock<Mutex<HashMap<String, ExecCreds>>> = OnceLock::new();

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
pub fn get_creds(cfg: &ExecConfig, target: &str) -> Result<ExecCreds, String> {
    // `apiVersions` lookup in `newAuthenticator`.
    if cfg.api_version != API_V1 && cfg.api_version != API_V1BETA1 {
        return Err(format!(
            "exec plugin: invalid apiVersion {:?}",
            cfg.api_version
        ));
    }
    let key = format!(
        "{cfg:?}|{}",
        if cfg.provide_cluster_info { target } else { "" }
    );
    let cache = CACHE.get_or_init(Default::default);
    if let Some(c) = cache.lock().unwrap().get(&key) {
        // credsExpired: a zero expiry never expires.
        if c.exp.is_none_or(|e| chrono::Utc::now() <= e) {
            return Ok(c.clone());
        }
    }
    let creds = run_blocking(cfg, target)?;
    cache.lock().unwrap().insert(key, creds.clone());
    Ok(creds)
}

/// The plugin is a blocking child process; on a multi-threaded runtime tell the
/// scheduler so other tasks keep running while it does.
fn run_blocking(cfg: &ExecConfig, target: &str) -> Result<ExecCreds, String> {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| refresh(cfg, target))
        }
        _ => refresh(cfg, target),
    }
}

/// `refreshCredsLocked`.
fn refresh(cfg: &ExecConfig, target: &str) -> Result<ExecCreds, String> {
    let interactive = is_interactive(cfg)
        .map_err(|e| format!("exec plugin cannot support interactive mode: {e}"))?;
    let mut spec = serde_json::json!({ "interactive": interactive });
    if cfg.provide_cluster_info {
        spec["cluster"] = serde_json::json!({ "server": format!("https://{target}") });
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
        assert_eq!(get_creds(&c, "h:443").unwrap().token, "abc");
        assert_eq!(get_creds(&c, "h:443").unwrap().token, "abc");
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
        get_creds(&c, "h:443").unwrap();
        get_creds(&c, "h:443").unwrap();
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
        assert_eq!(get_creds(&c, "h:443").unwrap().token, "from-env");
    }

    #[test]
    fn failures_match_client_go_messages() {
        let d = tempfile_dir("fail");
        let mut c = cfg(d.join("missing").to_string_lossy().into_owned());
        c.install_hint = "brew install x".into();
        let e = get_creds(&c, "h:443").unwrap_err();
        assert!(
            e.contains("not found") && e.contains("brew install x"),
            "{e}"
        );

        let s = script(&d, "bad.sh", "exit 7");
        let e = get_creds(&cfg(s), "h:443").unwrap_err();
        assert!(e.contains("failed with exit code 7"), "{e}");

        let s = script(
            &d,
            "nostatus.sh",
            &format!("echo '{{\"apiVersion\":\"{API_V1}\"}}'"),
        );
        assert_eq!(
            get_creds(&cfg(s), "h:443").unwrap_err(),
            "exec plugin didn't return a status field"
        );

        let s = script(
            &d,
            "ver.sh",
            "echo '{\"apiVersion\":\"client.authentication.k8s.io/v1beta1\",\"status\":{\"token\":\"t\"}}'",
        );
        let e = get_creds(&cfg(s), "h:443").unwrap_err();
        assert!(e.contains("is configured to use API version"), "{e}");

        let mut bad = cfg("x".into());
        bad.api_version = "v2".into();
        assert!(get_creds(&bad, "h:443")
            .unwrap_err()
            .contains("invalid apiVersion"));
        let mut always = cfg("x".into());
        always.interactive_mode = "Always".into();
        assert!(get_creds(&always, "h:443")
            .unwrap_err()
            .contains("interactive mode"));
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
