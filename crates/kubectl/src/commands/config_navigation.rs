//! `kubectl config set` and `unset`
//! (`kubectl/pkg/cmd/config/{set,unset,navigation_step_parser}.go`,
//! release-1.35).
//!
//! Upstream walks `clientcmdapi.Config` by reflection over its `json` tags.
//! The same tags are listed here; a property is one of them, or a field of a
//! named cluster, user or context. Pointer fields (`exec`, `auth-provider`)
//! and maps other than those three cannot be descended into, as upstream.

use anyhow::{anyhow, bail, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use kubernetes_rs_client::kubeconfig::{
    write_to_file, Cluster, ClusterEntry, Context, ContextEntry, KubeConfig, User, UserEntry,
};
use std::path::Path;

const CONFIG_FIELDS: &[&str] = &[
    "kind",
    "apiVersion",
    "preferences",
    "clusters",
    "users",
    "contexts",
    "current-context",
    "extensions",
];
const PREFERENCES_FIELDS: &[&str] = &["colors", "extensions"];
const CLUSTER_FIELDS: &[&str] = &[
    "server",
    "tls-server-name",
    "insecure-skip-tls-verify",
    "certificate-authority",
    "certificate-authority-data",
    "proxy-url",
    "disable-compression",
    "extensions",
];
const USER_FIELDS: &[&str] = &[
    "client-certificate",
    "client-certificate-data",
    "client-key",
    "client-key-data",
    "token",
    "tokenFile",
    "act-as",
    "act-as-uid",
    "act-as-groups",
    "act-as-user-extra",
    "username",
    "password",
    "auth-provider",
    "exec",
    "extensions",
];
const CONTEXT_FIELDS: &[&str] = &["cluster", "user", "namespace", "extensions"];

/// The fields of the values of a map field of `Config`.
fn entry_fields(map: &str) -> Option<(&'static str, &'static [&'static str])> {
    match map {
        "clusters" => Some(("api.Cluster", CLUSTER_FIELDS)),
        "users" => Some(("api.AuthInfo", USER_FIELDS)),
        "contexts" => Some(("api.Context", CONTEXT_FIELDS)),
        _ => None,
    }
}

/// A parsed `PROPERTY_NAME`.
#[derive(Debug, PartialEq, Eq)]
pub enum Property {
    /// A field of the config itself, or of its preferences.
    Config(String),
    Preferences(String),
    /// `clusters`, `users` or `contexts`; an entry of it; a field of that.
    Map {
        map: String,
        name: Option<String>,
        field: Option<String>,
    },
}

/// `newNavigationSteps`.
pub fn parse_property(path: &str) -> Result<Property> {
    let parts: Vec<&str> = path.split('.').collect();
    let unknown = |after: &[&str], kind: &str| {
        anyhow!(
            "unable to parse {path} after [{}] at {kind}",
            after.join(" ")
        )
    };
    let too_long = || anyhow!("unable to parse one or more field values of {path}");

    let first = parts[0];
    if !CONFIG_FIELDS.contains(&first) {
        return Err(unknown(&[], "api.Config"));
    }
    let rest = &parts[1..];
    if let Some((kind, fields)) = entry_fields(first) {
        if rest.is_empty() {
            return Ok(Property::Map {
                map: first.to_string(),
                name: None,
                field: None,
            });
        }
        // `findNameStep`: a name may contain dots, so it runs up to the first
        // later part that is a field.
        let length = rest[1..]
            .iter()
            .position(|part| fields.contains(part))
            .map_or(rest.len(), |i| i + 1);
        let name = rest[..length].join(".");
        let field = match &rest[length..] {
            [] => None,
            [field] => Some(field.to_string()),
            [field, extra, ..] => {
                // Only the preferences struct, and these maps, nest.
                return Err(if fields.contains(extra) {
                    unknown(&[first, &name, field], kind)
                } else {
                    too_long()
                });
            }
        };
        return Ok(Property::Map {
            map: first.to_string(),
            name: Some(name),
            field,
        });
    }
    match (first, rest) {
        (_, []) => Ok(Property::Config(first.to_string())),
        ("preferences", [field]) if PREFERENCES_FIELDS.contains(field) => {
            Ok(Property::Preferences(field.to_string()))
        }
        ("preferences", [field, ..]) if !PREFERENCES_FIELDS.contains(field) => {
            Err(unknown(&[first], "api.Preferences"))
        }
        _ => Err(too_long()),
    }
}

/// What `modifyConfig` does at the end of the path.
#[derive(Clone, Copy)]
enum Change<'a> {
    Set { value: &'a str, raw_bytes: bool },
    Unset,
}

/// `toBool`.
fn to_bool(value: &str) -> Result<bool> {
    match value {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        other => bail!("strconv.ParseBool: parsing \"{other}\": invalid syntax"),
    }
}

impl Change<'_> {
    fn string(self, field: &mut String) -> Result<()> {
        *field = match self {
            Change::Set { value, .. } => value.to_string(),
            Change::Unset => String::new(),
        };
        Ok(())
    }

    fn optional(self, field: &mut Option<String>) -> Result<()> {
        *field = match self {
            Change::Set { value, .. } => Some(value.to_string()),
            Change::Unset => None,
        };
        Ok(())
    }

    /// A `[]byte` field, held as base64.
    fn bytes(self, field: &mut Option<String>) -> Result<()> {
        *field = match self {
            Change::Set {
                value,
                raw_bytes: true,
            } => Some(STANDARD.encode(value)),
            Change::Set { value, .. } => {
                // Go's decoder skips line breaks.
                let decoded = STANDARD
                    .decode(value.replace(['\r', '\n'], ""))
                    .map_err(|e| anyhow!("error decoding input value: {e}"))?;
                Some(STANDARD.encode(decoded))
            }
            Change::Unset => None,
        };
        Ok(())
    }

    fn bool(self, field: &mut bool) -> Result<()> {
        *field = match self {
            Change::Set { value, .. } => to_bool(value)?,
            Change::Unset => false,
        };
        Ok(())
    }

    /// A field with no string form (a list, map or struct): it can only be
    /// unset.
    fn clear(self, name: &str, clear: impl FnOnce()) -> Result<()> {
        match self {
            Change::Set { .. } => bail!("can't set {name} to a value"),
            Change::Unset => clear(),
        }
        Ok(())
    }
}

fn set_cluster_field(c: &mut Cluster, field: &str, change: Change) -> Result<()> {
    match field {
        "server" => change.string(&mut c.server),
        "tls-server-name" => change.optional(&mut c.tls_server_name),
        "insecure-skip-tls-verify" => {
            let mut value = c.insecure_skip_tls_verify.unwrap_or(false);
            change.bool(&mut value)?;
            c.insecure_skip_tls_verify = Some(value).filter(|v| *v);
            Ok(())
        }
        "certificate-authority" => change.optional(&mut c.certificate_authority),
        "certificate-authority-data" => change.bytes(&mut c.certificate_authority_data),
        "proxy-url" => change.optional(&mut c.proxy_url),
        "disable-compression" => change.bool(&mut c.disable_compression),
        _ => change.clear(field, || c.extensions.clear()),
    }
}

fn set_user_field(u: &mut User, field: &str, change: Change) -> Result<()> {
    match field {
        "client-certificate" => change.optional(&mut u.client_certificate),
        "client-certificate-data" => change.bytes(&mut u.client_certificate_data),
        "client-key" => change.optional(&mut u.client_key),
        "client-key-data" => change.bytes(&mut u.client_key_data),
        "token" => change.optional(&mut u.token),
        "tokenFile" => change.optional(&mut u.token_file),
        "act-as" => change.optional(&mut u.impersonate),
        "act-as-uid" => change.optional(&mut u.impersonate_uid),
        "act-as-groups" => change.clear(field, || u.impersonate_groups.clear()),
        "act-as-user-extra" => change.clear(field, || u.impersonate_user_extra.clear()),
        "username" => change.optional(&mut u.username),
        "password" => change.optional(&mut u.password),
        "auth-provider" => change.clear(field, || u.auth_provider = None),
        "exec" => change.clear(field, || u.exec = None),
        _ => change.clear(field, || u.extensions.clear()),
    }
}

fn set_context_field(c: &mut Context, field: &str, change: Change) -> Result<()> {
    match field {
        "cluster" => change.string(&mut c.cluster),
        "user" => change.string(&mut c.user),
        "namespace" => change.string(&mut c.namespace),
        _ => change.clear(field, || c.extensions.clear()),
    }
}

/// The map branch of `modifyConfig` for one of the named lists.
fn modify_entry<E>(
    entries: &mut Vec<E>,
    name: Option<&str>,
    field: Option<&str>,
    change: Change,
    name_of: impl Fn(&E) -> &str,
    new: impl FnOnce(String) -> E,
    set: impl FnOnce(&mut E, &str, Change) -> Result<()>,
) -> Result<()> {
    let unset = matches!(change, Change::Unset);
    let Some(name) = name else {
        return change.clear("a map", || entries.clear());
    };
    let index = entries.iter().position(|e| name_of(e) == name);
    let Some(field) = field else {
        if !unset {
            bail!("can't set a map to a value");
        }
        if let Some(index) = index {
            entries.remove(index);
        }
        return Ok(());
    };
    let index = match index {
        Some(index) => index,
        None if unset => bail!("current map key `{name}` is invalid"),
        None => {
            entries.push(new(name.to_string()));
            entries.len() - 1
        }
    };
    set(&mut entries[index], field, change)
}

fn modify(config: &mut KubeConfig, property: &Property, change: Change) -> Result<()> {
    match property {
        Property::Config(field) => match field.as_str() {
            "kind" => change.optional(&mut config.kind),
            "apiVersion" => change.optional(&mut config.api_version),
            "current-context" => change.string(&mut config.current_context),
            "preferences" => change.clear(field, || config.preferences.clear()),
            _ => change.clear(field, || config.extensions.clear()),
        },
        Property::Preferences(field) => match (field.as_str(), change) {
            ("colors", Change::Set { value, .. }) => {
                // `colors` is `omitempty`.
                if to_bool(value)? {
                    config.preferences.insert(field.clone(), true.into());
                } else {
                    config.preferences.remove(field);
                }
                Ok(())
            }
            (_, Change::Unset) => {
                config.preferences.remove(field);
                Ok(())
            }
            _ => bail!("can't set a map to a value"),
        },
        Property::Map { map, name, field } => {
            let (name, field) = (name.as_deref(), field.as_deref());
            match map.as_str() {
                "clusters" => modify_entry(
                    &mut config.clusters,
                    name,
                    field,
                    change,
                    |e| &e.name,
                    |name| ClusterEntry {
                        name,
                        cluster: Cluster::default(),
                    },
                    |e, field, change| set_cluster_field(&mut e.cluster, field, change),
                ),
                "users" => modify_entry(
                    &mut config.users,
                    name,
                    field,
                    change,
                    |e| &e.name,
                    |name| UserEntry {
                        name,
                        user: User::default(),
                    },
                    |e, field, change| set_user_field(&mut e.user, field, change),
                ),
                _ => modify_entry(
                    &mut config.contexts,
                    name,
                    field,
                    change,
                    |e| &e.name,
                    |name| ContextEntry {
                        name,
                        context: Context::default(),
                    },
                    |e, field, change| set_context_field(&mut e.context, field, change),
                ),
            }
        }
    }
}

/// `GetStartingConfig`, the change, then `ModifyConfig`.
fn apply(config_path: &Path, property: &str, change: Change) -> Result<()> {
    let mut config = if config_path.exists() {
        KubeConfig::load_from_file(&config_path.to_path_buf())?
    } else {
        KubeConfig::empty()
    };
    modify(&mut config, &parse_property(property)?, change)?;
    write_to_file(&config, config_path)
}

/// `setOptions.run`.
pub fn set(config_path: &Path, property: &str, value: &str, raw_bytes: bool) -> Result<()> {
    if value.is_empty() {
        bail!("you cannot use set to unset a property");
    }
    if property.is_empty() {
        bail!("you must specify a property");
    }
    apply(config_path, property, Change::Set { value, raw_bytes })?;
    println!("Property \"{property}\" set.");
    Ok(())
}

/// `unsetOptions.run`.
pub fn unset(config_path: &Path, property: &str) -> Result<()> {
    if property.is_empty() {
        bail!("you must specify a property");
    }
    apply(config_path, property, Change::Unset)?;
    println!("Property \"{property}\" unset.");
    Ok(())
}
