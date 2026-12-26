//! `kubectl config view`, a port of
//! `staging/src/k8s.io/kubectl/pkg/cmd/config/view.go` (release-1.35) with
//! `clientcmd/api/helpers.go` (`MinifyConfig`, `FlattenConfig`,
//! `RedactSecrets`, `ShortenConfig`) and the `clientcmd/api/v1` field tags.

use crate::commands::get::{evaluate_jsonpath, evaluate_jsonpath_with, OutputFormat};
use anyhow::{bail, Context as _, Result};
use base64::Engine;
use kubernetes_rs_client::kubeconfig::{ExecConfig, KubeConfig, LoadingRules, User};
use serde::Serialize;
use serde_json::{json, Map, Value};
use std::io::Write;
use std::path::PathBuf;

/// `ViewOptions`.
#[derive(Debug, Clone, Default)]
pub struct ViewArgs {
    /// `--kubeconfig` (an explicit file).
    pub kubeconfig: Option<String>,
    /// `--context`, used by `--minify`.
    pub context: Option<String>,
    pub minify: bool,
    pub flatten: bool,
    /// `--raw`: byte data and secrets as they are.
    pub raw: bool,
    /// `--merge`; `None` when not given.
    pub merge: Option<bool>,
    /// `-o/--output`; `None` is `yaml`.
    pub output: Option<String>,
}

/// `Complete` + `Validate` + `loadConfig`: with an explicit file `--merge`
/// defaults to false, and only that file is read, unresolved.
fn load(a: &ViewArgs) -> Result<KubeConfig> {
    let explicit = a.kubeconfig.as_deref().filter(|p| !p.is_empty());
    let merge = a.merge.unwrap_or(explicit.is_none());
    if !merge {
        let Some(path) = explicit else {
            bail!("if merge==false a precise file must be specified");
        };
        return KubeConfig::load_from_file(&PathBuf::from(path));
    }
    let mut rules = LoadingRules::new_default()?;
    if let Some(path) = explicit {
        rules.explicit_path = path.to_string();
    }
    rules.load()
}

/// `MinifyConfig`: keep what the current context uses.
fn minify(config: &mut KubeConfig, context: Option<&str>) -> Result<()> {
    if let Some(c) = context.filter(|c| !c.is_empty()) {
        config.current_context = c.to_string();
    }
    let current = config.current_context.clone();
    if current.is_empty() {
        bail!("current-context must exist in order to minify");
    }
    config.contexts.retain(|c| c.name == current);
    let Some(context) = config.contexts.first().map(|c| c.context.clone()) else {
        bail!("cannot locate context {current}");
    };
    // An empty reference keeps nothing, not the entry named "".
    config
        .clusters
        .retain(|c| !context.cluster.is_empty() && c.name == context.cluster);
    if !context.cluster.is_empty() && config.clusters.is_empty() {
        bail!("cannot locate cluster {}", context.cluster);
    }
    config
        .users
        .retain(|u| !context.user.is_empty() && u.name == context.user);
    if !context.user.is_empty() && config.users.is_empty() {
        bail!("cannot locate user {}", context.user);
    }
    Ok(())
}

/// `FlattenContent`: move the file `path` names into `data`.
fn flatten_content(
    path: &mut Option<String>,
    data: &mut Option<String>,
    base: &std::path::Path,
) -> Result<()> {
    let Some(p) = path.take().filter(|p| !p.is_empty()) else {
        return Ok(());
    };
    if data.as_deref().is_some_and(|d| !d.is_empty()) {
        bail!("cannot have values for both path and contents");
    }
    let file = base.join(p);
    let bytes = std::fs::read(&file).with_context(|| format!("open {}", file.display()))?;
    *data = Some(base64::engine::general_purpose::STANDARD.encode(bytes));
    Ok(())
}

/// `FlattenConfig`. Merged configs already hold absolute paths; an unmerged
/// one resolves them against its own directory (`LocationOfOrigin`).
fn flatten(config: &mut KubeConfig, origin: Option<&str>) -> Result<()> {
    // `MakeAbs(filepath.Dir(LocationOfOrigin), "")`. Only the files read here
    // are resolved: `tokenFile` and the exec command stay as written.
    let mut base = std::env::current_dir()?;
    if let Some(dir) = origin.and_then(|o| std::path::Path::new(o).parent()) {
        base.push(dir);
    }
    for u in &mut config.users {
        let u = &mut u.user;
        flatten_content(
            &mut u.client_certificate,
            &mut u.client_certificate_data,
            &base,
        )?;
        flatten_content(&mut u.client_key, &mut u.client_key_data, &base)?;
    }
    for c in &mut config.clusters {
        let c = &mut c.cluster;
        flatten_content(
            &mut c.certificate_authority,
            &mut c.certificate_authority_data,
            &base,
        )?;
    }
    Ok(())
}

/// `RedactSecrets` (the `datapolicy` fields) then `ShortenConfig`.
fn redact(config: &mut KubeConfig) {
    let replace = |value: &mut Option<String>, with: &str| {
        if let Some(v) = value.as_mut().filter(|v| !v.is_empty()) {
            *v = with.to_string();
        }
    };
    for u in &mut config.users {
        let u = &mut u.user;
        replace(&mut u.token, "REDACTED");
        replace(&mut u.password, "REDACTED");
        replace(&mut u.client_key_data, "DATA+OMITTED");
        replace(&mut u.client_certificate_data, "DATA+OMITTED");
    }
    for c in &mut config.clusters {
        replace(&mut c.cluster.certificate_authority_data, "DATA+OMITTED");
    }
}

/// Drop the empty strings, lists and maps `omitempty` drops.
fn omit_empty(map: &mut Map<String, Value>) {
    map.retain(|_, v| match v {
        Value::Null => false,
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
        _ => true,
    });
}

fn object<T: Serialize>(value: &T) -> Result<Map<String, Value>> {
    match serde_json::to_value(value)? {
        Value::Object(o) => Ok(o),
        _ => bail!("not an object"),
    }
}

/// `v1.ExecConfig`: `command`, `args`, `env` and `provideClusterInfo` are
/// always written.
fn exec_value(e: &ExecConfig) -> Result<Value> {
    let mut out = Map::new();
    out.insert("command".into(), json!(e.command));
    out.insert("args".into(), serde_json::to_value(&e.args)?);
    out.insert("env".into(), serde_json::to_value(&e.env)?);
    out.insert("provideClusterInfo".into(), json!(e.provide_cluster_info));
    for (key, value) in [
        ("apiVersion", &e.api_version),
        ("installHint", &e.install_hint),
        ("interactiveMode", &e.interactive_mode),
    ] {
        if !value.is_empty() {
            out.insert(key.into(), json!(value));
        }
    }
    Ok(Value::Object(out))
}

fn user_value(user: &User) -> Result<Value> {
    let mut out = object(user)?;
    omit_empty(&mut out);
    if let Some(exec) = &user.exec {
        out.insert("exec".into(), exec_value(exec)?);
    }
    Ok(Value::Object(out))
}

/// A named list, sorted by name as the internal map converts back; `null`
/// when empty.
fn named(mut entries: Vec<(String, &str, Value)>) -> Value {
    if entries.is_empty() {
        return Value::Null;
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    entries
        .into_iter()
        .map(|(name, key, value)| json!({"name": name, key: value}))
        .collect()
}

/// The config as `clientcmd/api/v1.Config`.
fn to_v1(config: &KubeConfig) -> Result<Value> {
    let mut clusters = Vec::new();
    for c in &config.clusters {
        let mut value = object(&c.cluster)?;
        omit_empty(&mut value);
        // The one `Option<bool>`: `omitempty` drops an explicit false.
        value.retain(|k, v| k != "insecure-skip-tls-verify" || *v != json!(false));
        value.insert("server".into(), json!(c.cluster.server));
        clusters.push((c.name.clone(), "cluster", Value::Object(value)));
    }
    let mut users = Vec::new();
    for u in &config.users {
        users.push((u.name.clone(), "user", user_value(&u.user)?));
    }
    let contexts = config
        .contexts
        .iter()
        .map(|c| Ok((c.name.clone(), "context", serde_json::to_value(&c.context)?)))
        .collect::<Result<Vec<_>>>()?;
    let mut out = json!({
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": named(clusters),
        "contexts": named(contexts),
        "current-context": config.current_context,
        "users": named(users),
    });
    if !config.extensions.is_empty() {
        out["extensions"] = serde_json::to_value(&config.extensions)?;
    }
    // `Preferences` is `omitzero`, its `colors` and `extensions` `omitempty`;
    // the decoder keeps no other key.
    let preferences: Map<String, Value> = config
        .preferences
        .iter()
        .filter(|(k, v)| match k.as_str() {
            "colors" => **v == json!(true),
            "extensions" => v.as_array().is_some_and(|a| !a.is_empty()),
            _ => false,
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if !preferences.is_empty() {
        out["preferences"] = Value::Object(preferences);
    }
    Ok(out)
}

/// `ViewOptions.Run`.
pub fn view(a: &ViewArgs, out: &mut dyn Write) -> Result<()> {
    let o = a.output.as_deref().filter(|o| !o.is_empty());
    let format = OutputFormat::from_str(o.unwrap_or("yaml"))?;
    if !matches!(
        format,
        OutputFormat::Json
            | OutputFormat::Yaml
            | OutputFormat::Kyaml
            | OutputFormat::JsonPath(_)
            | OutputFormat::JsonPathAsJson(_)
            | OutputFormat::GoTemplate(_)
    ) {
        bail!(
            "unable to match a printer suitable for the output format \"{}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,kyaml,template,templatefile,yaml",
            o.unwrap_or("")
        );
    }
    let mut config = load(a)?;
    if a.minify {
        minify(&mut config, a.context.as_deref())?;
    }
    if a.flatten {
        let unmerged = !a.merge.unwrap_or(a.kubeconfig.is_none());
        flatten(&mut config, a.kubeconfig.as_deref().filter(|_| unmerged))?;
    } else if !a.raw {
        redact(&mut config);
    }
    print_value(&format, &to_v1(&config)?, out)
}

/// `PrintFlags.ToPrinter().PrintObj` for the configuration files kubectl keeps.
pub(crate) fn print_value(format: &OutputFormat, value: &Value, out: &mut dyn Write) -> Result<()> {
    match format {
        OutputFormat::Kyaml => {
            write!(out, "{}", crate::printers::kyaml::to_kyaml_typed(value)?)?;
        }
        OutputFormat::Json => {
            let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
            let mut ser = serde_json::Serializer::with_formatter(&mut *out, formatter);
            value.serialize(&mut ser)?;
            writeln!(out)?;
        }
        OutputFormat::GoTemplate(printer) => {
            crate::commands::get::write_go_template(&mut *out, printer, value)?
        }
        OutputFormat::JsonPath(e) => write!(out, "{}", evaluate_jsonpath(value, e)?)?,
        OutputFormat::JsonPathAsJson(e) => {
            write!(out, "{}", evaluate_jsonpath_with(value, e, true)?)?
        }
        _ => write!(out, "{}", crate::printers::go_yaml::marshal(value)?)?,
    }
    Ok(())
}
