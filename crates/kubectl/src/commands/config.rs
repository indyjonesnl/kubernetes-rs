use crate::printers::table::tab_format;
use crate::types::ConfigCommands;
use anyhow::{Context as _, Result};
use base64::Engine;
use kubernetes_rs_client::kubeconfig::{
    relativize_path_with_no_backsteps, Cluster, ClusterEntry, Context, ContextEntry, KubeConfig,
    User, UserEntry,
};
use std::path::{Path, PathBuf};

/// Execute config commands for kubeconfig management
pub async fn execute(command: ConfigCommands, kubeconfig_path: Option<&str>) -> Result<()> {
    let config_path = if let Some(path) = kubeconfig_path {
        PathBuf::from(path)
    } else {
        KubeConfig::default_path()?
    };

    match command {
        ConfigCommands::CurrentContext {} => {
            let config = KubeConfig::load_from_file(&config_path)?;
            println!("{}", config.current_context);
        }
        ConfigCommands::View {
            minify,
            flatten,
            raw,
            merge,
            output,
        } => {
            let a = crate::commands::config_view::ViewArgs {
                kubeconfig: kubeconfig_path.map(str::to_string),
                context: None,
                minify,
                flatten,
                raw,
                merge,
                output,
            };
            crate::commands::config_view::view(&a, &mut std::io::stdout())?;
        }
        ConfigCommands::UseContext { name } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            if !config.contexts.iter().any(|ctx| ctx.name == name) {
                anyhow::bail!("Context '{}' not found in kubeconfig", name);
            }
            config.current_context = name.clone();
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!("Switched to context \"{}\"", name);
        }
        ConfigCommands::GetContexts {
            names,
            output,
            no_headers,
        } => {
            let config = KubeConfig::load_from_file(&config_path)?;
            get_contexts(&config, &names, output.as_deref(), no_headers)?;
        }
        ConfigCommands::GetClusters {} => {
            let config = KubeConfig::load_from_file(&config_path)?;
            println!("NAME");
            for cluster in &config.clusters {
                println!("{}", cluster.name);
            }
        }
        ConfigCommands::GetUsers {} => {
            let config = KubeConfig::load_from_file(&config_path)?;
            println!("NAME");
            for user in &config.users {
                println!("{}", user.name);
            }
        }
        ConfigCommands::Set { property, value } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let parts: Vec<&str> = property.split('.').collect();
            match parts.as_slice() {
                ["current-context"] => {
                    config.current_context = value.clone();
                    println!("Property \"current-context\" set");
                }
                ["contexts", ctx_name, "namespace"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.namespace = value.clone();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.namespace\" set", ctx_name);
                }
                ["contexts", ctx_name, "cluster"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.cluster = value.clone();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.cluster\" set", ctx_name);
                }
                ["contexts", ctx_name, "user"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.user = value.clone();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.user\" set", ctx_name);
                }
                ["clusters", cluster_name, "server"] => {
                    let mut found = false;
                    for cluster in &mut config.clusters {
                        if cluster.name == *cluster_name {
                            cluster.cluster.server = value.clone();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Cluster '{}' not found", cluster_name);
                    }
                    println!("Property \"clusters.{}.server\" set", cluster_name);
                }
                _ => {
                    anyhow::bail!("Unsupported property path: {}. Supported: current-context, contexts.<name>.namespace, contexts.<name>.cluster, contexts.<name>.user, clusters.<name>.server", property);
                }
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
        }
        ConfigCommands::Unset { property } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let parts: Vec<&str> = property.split('.').collect();
            match parts.as_slice() {
                ["current-context"] => {
                    config.current_context = String::new();
                    println!("Property \"current-context\" unset");
                }
                ["contexts", ctx_name, "namespace"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.namespace = String::new();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.namespace\" unset", ctx_name);
                }
                ["contexts", ctx_name, "cluster"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.cluster = String::new();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.cluster\" unset", ctx_name);
                }
                ["contexts", ctx_name, "user"] => {
                    let mut found = false;
                    for ctx in &mut config.contexts {
                        if ctx.name == *ctx_name {
                            ctx.context.user = String::new();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Context '{}' not found", ctx_name);
                    }
                    println!("Property \"contexts.{}.user\" unset", ctx_name);
                }
                ["clusters", cluster_name, "server"] => {
                    let mut found = false;
                    for cluster in &mut config.clusters {
                        if cluster.name == *cluster_name {
                            cluster.cluster.server = String::new();
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        anyhow::bail!("Cluster '{}' not found", cluster_name);
                    }
                    println!("Property \"clusters.{}.server\" unset", cluster_name);
                }
                _ => {
                    anyhow::bail!(
                        "Unsupported property path for unset: {}. Supported: current-context, contexts.<name>.namespace, contexts.<name>.cluster, contexts.<name>.user, clusters.<name>.server",
                        property
                    );
                }
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
        }
        ConfigCommands::DeleteCluster { name } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let initial_len = config.clusters.len();
            config.clusters.retain(|c| c.name != name);
            if config.clusters.len() == initial_len {
                anyhow::bail!(
                    "cannot delete cluster \"{}\", not in {}",
                    name,
                    config_path.display()
                );
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!(
                "deleted cluster \"{}\" from {}",
                name,
                config_path.display()
            );
        }
        ConfigCommands::DeleteContext { name } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let initial_len = config.contexts.len();
            config.contexts.retain(|c| c.name != name);
            if config.contexts.len() == initial_len {
                anyhow::bail!(
                    "cannot delete context \"{}\", not in {}",
                    name,
                    config_path.display()
                );
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!(
                "deleted context \"{}\" from {}",
                name,
                config_path.display()
            );
        }
        ConfigCommands::DeleteUser { name } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let initial_len = config.users.len();
            config.users.retain(|u| u.name != name);
            if config.users.len() == initial_len {
                anyhow::bail!(
                    "cannot delete user \"{}\", not in {}",
                    name,
                    config_path.display()
                );
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!("deleted user \"{}\" from {}", name, config_path.display());
        }
        ConfigCommands::RenameContext { old_name, new_name } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            if config.contexts.iter().any(|c| c.name == new_name) {
                anyhow::bail!(
                    "cannot rename context \"{}\": context \"{}\" already exists",
                    old_name,
                    new_name
                );
            }
            let mut found = false;
            for ctx in &mut config.contexts {
                if ctx.name == old_name {
                    ctx.name = new_name.clone();
                    found = true;
                    break;
                }
            }
            if !found {
                anyhow::bail!("cannot rename context \"{}\": context not found", old_name);
            }
            if config.current_context == old_name {
                config.current_context = new_name.clone();
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!("Context \"{}\" renamed to \"{}\".", old_name, new_name);
        }
        ConfigCommands::SetCluster {
            name,
            server,
            certificate_authority,
            certificate_authority_data,
            insecure_skip_tls_verify,
            tls_server_name,
            embed_certs,
            proxy_url,
        } => {
            let flags = SetCluster {
                server,
                certificate_authority,
                certificate_authority_data,
                insecure_skip_tls_verify,
                tls_server_name,
                embed_certs: embed_certs == Some(true),
                proxy_url,
            };
            if name.is_empty() {
                anyhow::bail!("you must specify a non-empty cluster name");
            }
            flags.validate()?;
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let index = match config.clusters.iter().position(|c| c.name == name) {
                Some(index) => index,
                None => {
                    config.clusters.push(ClusterEntry {
                        name: name.clone(),
                        cluster: Cluster {
                            server: String::new(),
                            certificate_authority: None,
                            certificate_authority_data: None,
                            insecure_skip_tls_verify: None,
                            tls_server_name: None,
                            proxy_url: None,
                            disable_compression: false,
                            extensions: Vec::new(),
                        },
                    });
                    config.clusters.len() - 1
                }
            };
            flags.modify(&mut config.clusters[index].cluster, &config_path)?;
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!("Cluster \"{}\" set.", name);
        }
        ConfigCommands::SetContext {
            name,
            current,
            cluster,
            user,
            namespace,
        } => {
            // `setContextOptions.validate`.
            let name = name.filter(|n| !n.is_empty());
            if name.is_none() && !current {
                anyhow::bail!("you must specify a non-empty context name or --current");
            }
            if name.is_some() && current {
                anyhow::bail!("you cannot specify both a context name and --current");
            }
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let name = match name {
                Some(name) => name,
                None if config.current_context.is_empty() => {
                    anyhow::bail!("no current context is set")
                }
                None => config.current_context.clone(),
            };
            let ctx_entry = config.contexts.iter_mut().find(|c| c.name == name);
            let exists = ctx_entry.is_some();
            if let Some(entry) = ctx_entry {
                if let Some(c) = cluster {
                    entry.context.cluster = c;
                }
                if let Some(u) = user {
                    entry.context.user = u;
                }
                if let Some(ns) = namespace {
                    entry.context.namespace = ns;
                }
            } else {
                config.contexts.push(ContextEntry {
                    name: name.clone(),
                    context: Context {
                        cluster: cluster.unwrap_or_default(),
                        user: user.unwrap_or_default(),
                        namespace: namespace.unwrap_or_default(),
                    },
                });
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            let verb = if exists { "modified" } else { "created" };
            println!("Context \"{}\" {}.", name, verb);
        }
        ConfigCommands::SetCredentials {
            name,
            token,
            username,
            password,
            client_certificate,
            client_key,
            client_certificate_data,
            client_key_data,
        } => {
            let mut config = KubeConfig::load_from_file(&config_path)?;
            let user_entry = config.users.iter_mut().find(|u| u.name == name);
            if let Some(entry) = user_entry {
                if token.is_some() {
                    entry.user.token = token;
                }
                if username.is_some() {
                    entry.user.username = username;
                }
                if password.is_some() {
                    entry.user.password = password;
                }
                if client_certificate.is_some() {
                    entry.user.client_certificate = client_certificate;
                }
                if client_key.is_some() {
                    entry.user.client_key = client_key;
                }
                if client_certificate_data.is_some() {
                    entry.user.client_certificate_data = client_certificate_data;
                }
                if client_key_data.is_some() {
                    entry.user.client_key_data = client_key_data;
                }
            } else {
                config.users.push(UserEntry {
                    name: name.clone(),
                    user: User {
                        client_certificate,
                        client_certificate_data,
                        client_key,
                        client_key_data,
                        token,
                        token_file: None,
                        username,
                        password,
                        auth_provider: None,
                        exec: None,
                        impersonate: None,
                        impersonate_uid: None,
                        impersonate_groups: Vec::new(),
                        impersonate_user_extra: Default::default(),
                    },
                });
            }
            let yaml = serde_yaml::to_string(&config)?;
            std::fs::write(&config_path, yaml)?;
            println!("User \"{}\" set.", name);
        }
    }

    Ok(())
}

/// `GetContextsOptions.RunGetContexts` (`get_contexts.go`): the contexts
/// sorted by name; a requested one that does not exist is an error, after the
/// others are printed.
fn get_contexts(
    config: &KubeConfig,
    names: &[String],
    output: Option<&str>,
    no_headers: bool,
) -> Result<()> {
    let name_only = match output.unwrap_or("") {
        "" => false,
        "name" => true,
        other => anyhow::bail!(
            "--output {other} is not available in kubectl config get-contexts; resetting to default output format"
        ),
    };
    let find = |name: &str| config.contexts.iter().find(|c| c.name == name);
    let mut missing = Vec::new();
    let mut selected: Vec<&ContextEntry> = Vec::new();
    if names.is_empty() {
        selected.extend(&config.contexts);
    } else {
        for name in names {
            match find(name) {
                Some(context) => selected.push(context),
                None => {
                    // `aggregate.Error` prints a repeated message once.
                    let message = format!("context {name} not found");
                    if !missing.contains(&message) {
                        missing.push(message);
                    }
                }
            }
        }
    }
    selected.sort_by(|a, b| a.name.cmp(&b.name));

    let mut table = String::new();
    if !no_headers && !name_only {
        table.push_str("CURRENT\tNAME\tCLUSTER\tAUTHINFO\tNAMESPACE\n");
    }
    for entry in selected {
        if name_only {
            table.push_str(&entry.name);
            table.push('\n');
            continue;
        }
        let current = if entry.name == config.current_context {
            "*"
        } else {
            " "
        };
        let c = &entry.context;
        table.push_str(&format!(
            "{current}\t{}\t{}\t{}\t{}\n",
            entry.name, c.cluster, c.user, c.namespace
        ));
    }
    print!("{}", tab_format(&table));
    match missing.as_slice() {
        [] => Ok(()),
        [one] => anyhow::bail!("{one}"),
        many => anyhow::bail!("[{}]", many.join(", ")),
    }
}

/// The flags of `kubectl config set-cluster` (`setClusterOptions`).
struct SetCluster {
    server: Option<String>,
    certificate_authority: Option<String>,
    certificate_authority_data: Option<String>,
    insecure_skip_tls_verify: Option<bool>,
    tls_server_name: Option<String>,
    embed_certs: bool,
    proxy_url: Option<String>,
}

impl SetCluster {
    /// `setClusterOptions.validate`.
    fn validate(&self) -> Result<()> {
        let ca = self.certificate_authority.as_deref().unwrap_or("");
        if self.insecure_skip_tls_verify == Some(true) && !ca.is_empty() {
            anyhow::bail!(
                "you cannot specify a certificate authority and insecure mode at the same time"
            );
        }
        if self.embed_certs {
            if ca.is_empty() {
                anyhow::bail!("you must specify a --certificate-authority to embed");
            }
            if let Err(e) = std::fs::metadata(ca) {
                anyhow::bail!("could not stat certificate-authority file {ca}: {e}");
            }
        }
        Ok(())
    }

    /// `setClusterOptions.modifyCluster`, then the path relativization of
    /// `ModifyConfig` for the written certificate authority.
    fn modify(&self, cluster: &mut Cluster, config_path: &Path) -> Result<()> {
        if let Some(server) = &self.server {
            cluster.server = server.clone();
            // A new server drops the TLS server name of the old one.
            cluster.tls_server_name = None;
        }
        if let Some(name) = &self.tls_server_name {
            cluster.tls_server_name = Some(name.clone()).filter(|n| !n.is_empty());
        }
        if let Some(insecure) = self.insecure_skip_tls_verify {
            cluster.insecure_skip_tls_verify = Some(insecure);
            if insecure {
                cluster.certificate_authority = None;
                cluster.certificate_authority_data = None;
            }
        }
        if let Some(data) = &self.certificate_authority_data {
            cluster.certificate_authority_data = Some(data.clone());
        }
        if let Some(ca) = &self.certificate_authority {
            if self.embed_certs {
                let pem = std::fs::read(ca)
                    .with_context(|| format!("could not read certificate-authority file {ca}"))?;
                cluster.certificate_authority_data =
                    Some(base64::engine::general_purpose::STANDARD.encode(pem));
                cluster.insecure_skip_tls_verify = None;
                cluster.certificate_authority = None;
            } else {
                // `filepath.Abs("")` is the working directory, so an empty
                // flag names it.
                let absolute = if ca.is_empty() {
                    std::env::current_dir()?
                } else {
                    std::path::absolute(ca)?
                };
                let mut path = absolute.to_string_lossy().into_owned();
                let base = std::path::absolute(config_path)?;
                let base = base.parent().unwrap_or(Path::new("/"));
                relativize_path_with_no_backsteps(vec![&mut path], base)
                    .map_err(anyhow::Error::msg)?;
                cluster.certificate_authority = Some(path);
                cluster.insecure_skip_tls_verify = None;
                cluster.certificate_authority_data = None;
            }
        }
        if let Some(url) = &self.proxy_url {
            cluster.proxy_url = Some(url.clone()).filter(|u| !u.is_empty());
        }
        Ok(())
    }
}
