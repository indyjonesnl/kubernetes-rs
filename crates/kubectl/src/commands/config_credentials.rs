//! `kubectl config set-credentials`
//! (`kubectl/pkg/cmd/config/set_credentials.go`, release-1.35).

use crate::commands::debug::read_csv_record;
use crate::commands::set::parse_pairs_with_removals;
use anyhow::{bail, Result};
use base64::Engine;
use kubernetes_rs_client::kubeconfig::{
    relativize_config_paths, resolve_local_paths, write_to_file, AuthProvider, EnvVar, ExecConfig,
    KubeConfig, User, UserEntry,
};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// The flags of `newCmdConfigSetCredentials`. `None` is a flag not
/// `Provided()`.
#[derive(clap::Args, Debug, Default)]
pub struct SetCredentialsArgs {
    /// User name
    pub name: String,
    /// Path to client-certificate file for the user entry
    #[arg(long)]
    pub client_certificate: Option<String>,
    /// Path to client-key file for the user entry
    #[arg(long)]
    pub client_key: Option<String>,
    /// Base64-encoded client certificate data (kubernetes-rs only)
    #[arg(long)]
    pub client_certificate_data: Option<String>,
    /// Base64-encoded client key data (kubernetes-rs only)
    #[arg(long)]
    pub client_key_data: Option<String>,
    /// Bearer token for the user entry
    #[arg(long)]
    pub token: Option<String>,
    /// Username for the user entry
    #[arg(long)]
    pub username: Option<String>,
    /// Password for the user entry
    #[arg(long)]
    pub password: Option<String>,
    /// Auth provider for the user entry
    #[arg(long)]
    pub auth_provider: Option<String>,
    /// 'key=value' arguments for the auth provider; 'key-' removes one
    #[arg(long)]
    pub auth_provider_arg: Vec<String>,
    /// Command for the exec credential plugin
    #[arg(long)]
    pub exec_command: Option<String>,
    /// API version of the exec credential plugin
    #[arg(long)]
    pub exec_api_version: Option<String>,
    /// New arguments for the exec credential plugin command
    #[arg(long, allow_hyphen_values = true)]
    pub exec_arg: Vec<String>,
    /// 'key=value' environment values for the exec credential plugin; 'key-'
    /// removes one
    #[arg(long)]
    pub exec_env: Vec<String>,
    /// InteractiveMode of the exec credential plugin
    #[arg(long)]
    pub exec_interactive_mode: Option<String>,
    /// ProvideClusterInfo of the exec credential plugin
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub exec_provide_cluster_info: Option<bool>,
    /// Embed the client cert/key files in the kubeconfig
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub embed_certs: Option<bool>,
}

/// `map[string]string` additions and the keys to remove, from
/// `cmdutil.ParsePairs(..., true)`.
#[derive(Default)]
struct Pairs {
    add: BTreeMap<String, String>,
    remove: Vec<String>,
}

fn non_empty(value: &str) -> Option<String> {
    Some(value.to_string()).filter(|v| !v.is_empty())
}

impl SetCredentialsArgs {
    fn embed(&self) -> bool {
        self.embed_certs == Some(true)
    }

    /// `setCredentialsOptions.validate`.
    fn validate(&self) -> Result<()> {
        if self.name.is_empty() {
            bail!("you must specify a non-empty user name");
        }
        let set = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.is_empty());
        if set(&self.token) && (set(&self.username) || set(&self.password)) {
            bail!("you cannot specify more than one authentication method at the same time: --token, --username/--password");
        }
        if self.embed() {
            let cert = self.client_certificate.as_deref().unwrap_or("");
            let key = self.client_key.as_deref().unwrap_or("");
            if cert.is_empty() && key.is_empty() {
                bail!("you must specify a --client-certificate or --client-key to embed");
            }
            for (flag, path) in [("client-certificate", cert), ("client-key", key)] {
                if !path.is_empty() {
                    if let Err(e) = std::fs::metadata(path) {
                        bail!("could not stat {flag} file {path}: {e}");
                    }
                }
            }
        }
        if let Some(mode) = &self.exec_interactive_mode {
            if !["IfAvailable", "Always", "Never"].contains(&mode.as_str()) {
                bail!("invalid interactive mode type, can be only IfAvailable, Never, Always");
            }
        }
        Ok(())
    }

    /// `setCredentialsOptions.modifyAuthInfo`.
    fn modify(
        &self,
        user: &mut User,
        provider_args: Pairs,
        exec_args: Vec<String>,
        env: Pairs,
    ) -> Result<()> {
        if let Some(path) = &self.client_certificate {
            set_file(
                path,
                self.embed(),
                &mut user.client_certificate,
                &mut user.client_certificate_data,
            )?;
        }
        if let Some(path) = &self.client_key {
            set_file(
                path,
                self.embed(),
                &mut user.client_key,
                &mut user.client_key_data,
            )?;
        }

        if let Some(data) = &self.client_certificate_data {
            user.client_certificate_data = non_empty(data);
        }
        if let Some(data) = &self.client_key_data {
            user.client_key_data = non_empty(data);
        }

        let mut set_token = false;
        let mut set_basic = false;
        if let Some(token) = &self.token {
            user.token = non_empty(token);
            set_token = !token.is_empty();
        }
        if let Some(username) = &self.username {
            user.username = non_empty(username);
            set_basic |= !username.is_empty();
        }
        if let Some(password) = &self.password {
            user.password = non_empty(password);
            set_basic |= !password.is_empty();
        }

        if let Some(name) = &self.auth_provider {
            // Only overwrite if there is none or it is another one.
            if user.auth_provider.as_ref().map(|p| &p.name) != Some(name) {
                user.auth_provider = Some(AuthProvider {
                    name: name.clone(),
                    config: None,
                });
            }
        }
        if let Some(provider) = &mut user.auth_provider {
            let config = provider.config.get_or_insert_with(HashMap::new);
            for key in &provider_args.remove {
                config.remove(key);
            }
            config.extend(provider_args.add);
        }

        if let Some(command) = &self.exec_command {
            match &mut user.exec {
                None => {
                    user.exec = Some(ExecConfig {
                        command: command.clone(),
                        ..Default::default()
                    })
                }
                Some(exec) => {
                    exec.command = command.clone();
                    exec.args = None;
                }
            }
        }
        // The other exec flags only apply to an existing exec plugin.
        if let Some(exec) = &mut user.exec {
            self.modify_exec(exec, exec_args, env);
        }

        // Setting a token or basic auth clears the other one.
        if set_token || set_basic {
            if !set_token {
                user.token = None;
            }
            if !set_basic {
                user.username = None;
                user.password = None;
            }
        }
        Ok(())
    }

    fn modify_exec(&self, exec: &mut ExecConfig, args: Vec<String>, env: Pairs) {
        if let Some(version) = &self.exec_api_version {
            exec.api_version = version.clone();
        }
        if !args.is_empty() {
            exec.args = Some(args);
        }
        if let Some(mode) = &self.exec_interactive_mode {
            exec.interactive_mode = mode.clone();
        }
        if let Some(provide) = self.exec_provide_cluster_info {
            exec.provide_cluster_info = provide;
        }
        if self.exec_env.is_empty() {
            return;
        }
        let vars = exec.env.get_or_insert_with(Vec::new);
        vars.retain(|var| !env.remove.contains(&var.name));
        for (name, value) in env.add {
            match vars.iter_mut().find(|var| var.name == name) {
                Some(var) => var.value = value,
                None => vars.push(EnvVar { name, value }),
            }
        }
    }
}

/// One of the certificate or key files: its path, or its bytes with
/// `--embed-certs`.
fn set_file(
    path: &str,
    embed: bool,
    file: &mut Option<String>,
    data: &mut Option<String>,
) -> Result<()> {
    if embed {
        // Upstream ignores the read error (`data, _ = os.ReadFile(path)`):
        // what cannot be read leaves no data.
        *data = std::fs::read(path)
            .ok()
            .filter(|bytes| !bytes.is_empty())
            .map(|bytes| base64::engine::general_purpose::STANDARD.encode(bytes));
        *file = None;
    } else {
        // `filepath.Abs("")` is the working directory.
        let absolute = if path.is_empty() {
            std::env::current_dir()?
        } else {
            std::path::absolute(path)?
        };
        *file = Some(absolute.to_string_lossy().into_owned());
        *data = None;
    }
    Ok(())
}

fn pairs(args: &[String], flag: &str) -> Result<Pairs> {
    let (add, remove) = parse_pairs_with_removals(args, flag)?;
    Ok(Pairs { add, remove })
}

/// The values of a pflag `StringSlice` flag: each occurrence is one CSV
/// record, an empty one adds nothing.
fn string_slice(values: &[String]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for value in values.iter().filter(|v| !v.is_empty()) {
        out.extend(read_csv_record(value)?);
    }
    Ok(out)
}

/// `setCredentialsOptions.run` on the file at `config_path`.
pub fn run(args: &SetCredentialsArgs, config_path: &Path) -> Result<()> {
    let provider_args = pairs(&string_slice(&args.auth_provider_arg)?, "auth-provider-arg")?;
    let env = pairs(&args.exec_env, "exec-env")?;
    let exec_args = string_slice(&args.exec_arg)?;
    args.validate()?;

    // `GetStartingConfig`: a file that does not exist yet is an empty config.
    let mut config = if config_path.exists() {
        KubeConfig::load_from_file(&config_path.to_path_buf())?
    } else {
        KubeConfig::empty()
    };
    let index = match config.users.iter().position(|u| u.name == args.name) {
        Some(index) => index,
        None => {
            config.users.push(UserEntry {
                name: args.name.clone(),
                user: User::default(),
            });
            config.users.len() - 1
        }
    };

    // As `ModifyConfig(..., relativizePaths=true)` does for the entry it
    // writes: paths are absolute while being modified and relative to the
    // kubeconfig's directory once written.
    let mut entry = KubeConfig::empty();
    entry.users.push(config.users[index].clone());
    let origin = config_path.to_string_lossy();
    resolve_local_paths(&mut entry, &origin).map_err(anyhow::Error::msg)?;
    args.modify(&mut entry.users[0].user, provider_args, exec_args, env)?;
    let absolute = std::path::absolute(config_path)?;
    let base = absolute.parent().unwrap_or(Path::new("/"));
    relativize_config_paths(&mut entry, base).map_err(anyhow::Error::msg)?;
    config.users[index] = entry.users.remove(0);

    write_to_file(&config, config_path)?;
    println!("User \"{}\" set.", args.name);
    Ok(())
}
