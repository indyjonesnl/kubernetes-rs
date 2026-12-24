//! `clientcmd.PathOptions` and `ModifyConfig`
//! (`client-go/tools/clientcmd/config.go`, release-1.35): `kubectl config`
//! reads the merged config of the loading precedence and writes each changed
//! stanza back to the file it came from.

use anyhow::{bail, Context as _, Result};
use kubernetes_rs_client::kubeconfig::{
    relativize_config_paths, resolve_local_paths, write_to_file, ClusterEntry, ContextEntry,
    FileLock, KubeConfig, LoadingRules, UserEntry,
};
use serde::Serialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub struct ConfigAccess {
    rules: LoadingRules,
}

/// `LocationOfOrigin` of the named entries of the starting config.
#[derive(Default)]
pub struct Origins {
    pub clusters: HashMap<String, String>,
    pub users: HashMap<String, String>,
    pub contexts: HashMap<String, String>,
}

/// One of the three maps of `clientcmdapi.Config`.
trait Stanza: Clone + Serialize {
    fn name(&self) -> &str;
    fn list(config: &KubeConfig) -> &[Self];
    fn list_mut(config: &mut KubeConfig) -> &mut Vec<Self>;
    fn origins(origins: &Origins) -> &HashMap<String, String>;
    fn origins_mut(origins: &mut Origins) -> &mut HashMap<String, String>;
}

macro_rules! stanza {
    ($entry:ty, $field:ident) => {
        impl Stanza for $entry {
            fn name(&self) -> &str {
                &self.name
            }
            fn list(config: &KubeConfig) -> &[Self] {
                &config.$field
            }
            fn list_mut(config: &mut KubeConfig) -> &mut Vec<Self> {
                &mut config.$field
            }
            fn origins(origins: &Origins) -> &HashMap<String, String> {
                &origins.$field
            }
            fn origins_mut(origins: &mut Origins) -> &mut HashMap<String, String> {
                &mut origins.$field
            }
        }
    };
}
stanza!(ClusterEntry, clusters);
stanza!(UserEntry, users);
stanza!(ContextEntry, contexts);

fn differs<T: Serialize>(a: &T, b: &T) -> Result<bool> {
    Ok(serde_json::to_value(a)? != serde_json::to_value(b)?)
}

/// `getConfigFromFile`: a missing file is an empty config.
fn config_from_file(filename: &str) -> Result<KubeConfig> {
    if Path::new(filename).exists() {
        return KubeConfig::load_from_file(&PathBuf::from(filename));
    }
    let mut config = KubeConfig::empty();
    config.api_version = Some("v1".into());
    config.kind = Some("Config".into());
    Ok(config)
}

fn write(config: &KubeConfig, filename: &str) -> Result<()> {
    write_to_file(config, Path::new(filename))
}

impl ConfigAccess {
    /// `NewDefaultPathOptions`, with `--kubeconfig` as the explicit file.
    pub fn new(explicit: Option<&str>) -> Result<Self> {
        let mut rules = LoadingRules::new_default()?;
        rules.explicit_path = explicit.unwrap_or_default().to_string();
        rules.do_not_resolve_paths = true;
        Ok(Self { rules })
    }

    fn precedence(&self) -> Vec<String> {
        let mut files = self.rules.loading_precedence();
        files.retain(|f| !f.is_empty());
        files
    }

    /// `PathOptions.GetDefaultFilename` (config.go:112): the explicit file,
    /// else the first existing file of the precedence, else its **last**.
    pub fn default_filename(&self) -> String {
        if !self.rules.explicit_path.is_empty() {
            return self.rules.explicit_path.clone();
        }
        let files = self.precedence();
        files
            .iter()
            .find(|f| Path::new(f).exists())
            .or(files.last())
            .cloned()
            .unwrap_or_default()
    }

    /// `GetStartingConfig`: the merged config, paths unresolved; empty when
    /// the explicit file does not exist yet.
    pub fn starting_config(&self) -> Result<KubeConfig> {
        let explicit = &self.rules.explicit_path;
        if !explicit.is_empty() && !Path::new(explicit).exists() {
            return Ok(KubeConfig::empty());
        }
        self.rules.load()
    }

    fn origins(&self) -> Result<Origins> {
        let mut origins = Origins::default();
        for file in self.precedence() {
            let config = config_from_file(&file)?;
            fn record<T: Stanza>(config: &KubeConfig, file: &str, origins: &mut Origins) {
                for e in T::list(config) {
                    T::origins_mut(origins)
                        .entry(e.name().to_string())
                        .or_insert_with(|| file.to_string());
                }
            }
            record::<ClusterEntry>(&config, &file, &mut origins);
            record::<UserEntry>(&config, &file, &mut origins);
            record::<ContextEntry>(&config, &file, &mut origins);
        }
        Ok(origins)
    }

    /// Run `change` on the starting config and persist the difference as
    /// `ModifyConfig` does, holding `<file>.lock` for every file of the
    /// precedence. Nothing is written when `change` fails.
    pub fn modify<T>(
        &self,
        relativize_paths: bool,
        change: impl FnOnce(&mut KubeConfig, &mut Origins) -> Result<T>,
    ) -> Result<T> {
        // Sorted, so that every writer locks in the same order.
        let mut files = self.precedence();
        files.sort();
        files.dedup();
        let _locks = files
            .iter()
            .map(|f| FileLock::lock(Path::new(f)).with_context(|| format!("open {f}.lock")))
            .collect::<Result<Vec<_>>>()?;

        let starting = self.starting_config()?;
        let mut new = starting.clone();
        let mut origins = self.origins()?;
        let result = change(&mut new, &mut origins)?;

        if starting.current_context != new.current_context {
            self.write_current_context(&new.current_context)?;
        }
        if starting.preferences != new.preferences {
            self.write_preferences(&new)?;
        }
        self.write_changed::<ClusterEntry>(&starting, &new, &origins, relativize_paths)?;
        self.write_changed::<ContextEntry>(&starting, &new, &origins, false)?;
        self.write_changed::<UserEntry>(&starting, &new, &origins, relativize_paths)?;
        self.write_deleted::<ClusterEntry>(&starting, &new, &origins)?;
        self.write_deleted::<ContextEntry>(&starting, &new, &origins)?;
        self.write_deleted::<UserEntry>(&starting, &new, &origins)?;
        Ok(result)
    }

    fn destination<T: Stanza>(&self, origins: &Origins, name: &str) -> String {
        T::origins(origins)
            .get(name)
            .cloned()
            .unwrap_or_else(|| self.default_filename())
    }

    fn write_changed<T: Stanza>(
        &self,
        starting: &KubeConfig,
        new: &KubeConfig,
        origins: &Origins,
        relativize_paths: bool,
    ) -> Result<()> {
        for entry in T::list(new) {
            if let Some(old) = T::list(starting).iter().find(|e| e.name() == entry.name()) {
                if !differs(old, entry)? {
                    continue;
                }
            }
            let destination = self.destination::<T>(origins, entry.name());
            let mut entry = entry.clone();
            if relativize_paths {
                entry = relativize(entry, &destination)?;
            }
            let mut config = config_from_file(&destination)?;
            let list = T::list_mut(&mut config);
            match list.iter_mut().find(|e| e.name() == entry.name()) {
                Some(existing) => *existing = entry,
                None => list.push(entry),
            }
            write(&config, &destination)?;
        }
        Ok(())
    }

    fn write_deleted<T: Stanza>(
        &self,
        starting: &KubeConfig,
        new: &KubeConfig,
        origins: &Origins,
    ) -> Result<()> {
        for entry in T::list(starting) {
            if T::list(new).iter().any(|e| e.name() == entry.name()) {
                continue;
            }
            let destination = self.destination::<T>(origins, entry.name());
            let mut config = config_from_file(&destination)?;
            T::list_mut(&mut config).retain(|e| e.name() != entry.name());
            write(&config, &destination)?;
        }
        Ok(())
    }

    /// `writeCurrentContext`: a value goes to the default file; clearing it
    /// clears the first file of the precedence that sets it.
    fn write_current_context(&self, current: &str) -> Result<()> {
        if !self.rules.explicit_path.is_empty() || !current.is_empty() {
            let file = self.default_filename();
            let mut config = config_from_file(&file)?;
            config.current_context = current.to_string();
            return write(&config, &file);
        }
        for file in self.precedence() {
            let mut config = config_from_file(&file)?;
            if Path::new(&file).exists() && !config.current_context.is_empty() {
                config.current_context = String::new();
                return write(&config, &file);
            }
        }
        bail!("no config found to write context")
    }

    /// `writePreferences`: the explicit file, else the first file of the
    /// precedence whose preferences differ.
    fn write_preferences(&self, new: &KubeConfig) -> Result<()> {
        let explicit = !self.rules.explicit_path.is_empty();
        for file in self.precedence() {
            let mut config = config_from_file(&file)?;
            if explicit || config.preferences != new.preferences {
                config.preferences = new.preferences.clone();
                return write(&config, &file);
            }
        }
        bail!("no config found to write preferences")
    }
}

/// `RelativizeClusterLocalPaths` / `RelativizeAuthInfoLocalPaths`: resolve the
/// entry's file references against `destination`, then make them relative to
/// its directory where that needs no backsteps.
fn relativize<T: Stanza>(entry: T, destination: &str) -> Result<T> {
    let mut config = KubeConfig::empty();
    T::list_mut(&mut config).push(entry);
    resolve_local_paths(&mut config, destination).map_err(anyhow::Error::msg)?;
    let absolute = std::path::absolute(destination)?;
    let base = absolute.parent().unwrap_or(Path::new("/"));
    relativize_config_paths(&mut config, base).map_err(anyhow::Error::msg)?;
    Ok(T::list_mut(&mut config).remove(0))
}
