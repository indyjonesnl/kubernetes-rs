//! `kubectl alpha kuberc view` and `set`
//! (`kubectl/pkg/cmd/kuberc/view.go`, `set.go`; `SavePreference` and
//! `CreateDefaultPreference` in `pkg/kuberc/marshal.go`).

use crate::commands::config_view::print_value;
use crate::commands::get::{kyaml_enabled, OutputFormat};
use crate::kuberc::load_kuberc;
use crate::printers::kyaml::to_kyaml_as;
use crate::types::KubercCommands;
use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};

const DEFAULTS: &str = "defaults";
const ALIASES: &str = "aliases";
const API_VERSION: &str = "kubectl.config.k8s.io/v1beta1";

/// `v1beta1.Preference` (`pkg/config/v1beta1/types.go`), in Go field order.
/// `None` is Go's nil slice, written `null`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Preference {
    #[serde(skip_serializing_if = "String::is_empty")]
    kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    api_version: String,
    defaults: Option<Vec<CommandDefaults>>,
    aliases: Option<Vec<AliasOverride>>,
    #[serde(skip_serializing_if = "String::is_empty")]
    credential_plugin_policy: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    credential_plugin_allowlist: Vec<AllowlistEntry>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct CommandDefaults {
    command: String,
    options: Option<Vec<OptionDefault>>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct AliasOverride {
    name: String,
    command: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    prepend_args: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    append_args: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    options: Vec<OptionDefault>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
struct OptionDefault {
    name: String,
    default: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct AllowlistEntry {
    name: String,
}

/// The process around the command: `IOStreams`, the environment and `$HOME`.
pub struct Env<'a> {
    /// `--kuberc`, empty when not given.
    pub kuberc: String,
    pub getenv: &'a dyn Fn(&str) -> Option<String>,
    pub home: Option<PathBuf>,
    pub input: &'a mut dyn BufRead,
    pub out: &'a mut dyn Write,
}

pub fn execute(command: &KubercCommands, env: &mut Env<'_>) -> Result<()> {
    // `Complete`: `LoadKuberc`; `Validate`: `KUBERC=off`.
    let (path, explicit) = load_kuberc(&env.kuberc, env.getenv, env.home.clone())
        .map_err(anyhow::Error::msg)?
        .ok_or_else(|| anyhow!("KUBERC is disabled via KUBERC=off environment variable"))?;
    match command {
        KubercCommands::View { output, .. } => {
            view(&path, explicit, output.as_deref(), env.input, env.out)
        }
        KubercCommands::Set(args) => set(&path, args, env.out),
    }
}

/// `ViewOptions.Run`.
fn view(
    path: &Path,
    explicit: bool,
    output: Option<&str>,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let output = output.filter(|o| !o.is_empty()).unwrap_or("yaml");
    let shown = path.display();
    let data = match std::fs::read_to_string(path) {
        Ok(data) => data,
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            bail!("error reading kuberc file: open {shown}: {e}")
        }
        Err(_) if explicit => bail!("kuberc file not found at {shown}"),
        Err(_) => {
            writeln!(out, "kuberc file not found at {shown}")?;
            write!(
                out,
                "Would you like to generate a default kuberc file with recommended options? (y/N): "
            )?;
            out.flush()?;
            let mut answer = String::new();
            // Upstream goes on to decode no data after any other answer and
            // dereferences the nil preference (view.go:126-140); stop instead.
            if input.read_line(&mut answer).is_ok() && answer.trim().eq_ignore_ascii_case("y") {
                save(&default_preference(), path, out)?;
            }
            return Ok(());
        }
    };
    let mut preference = parse(&data)?;
    preference.aliases.get_or_insert_default();
    preference.defaults.get_or_insert_default();
    // `NamePrinter.PrintObj`: an object without a name.
    if output == "name" {
        let kind = preference.kind.to_lowercase();
        let group = match preference.api_version.rsplit_once('/') {
            Some((group, _)) => format!(".{group}"),
            None => String::new(),
        };
        writeln!(out, "{kind}{group}/<unknown>")?;
        return Ok(());
    }
    let format = OutputFormat::from_str(output)?;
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
            "unable to match a printer suitable for the output format \"{output}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,{kyaml}name,template,templatefile,yaml",
            kyaml = if kyaml_enabled() { "kyaml," } else { "" }
        );
    }
    if matches!(format, OutputFormat::Kyaml) {
        let value = serde_json::to_value(&preference)?;
        write!(out, "{}", to_kyaml_as(&value, "kuberc.Preference")?)?;
        return Ok(());
    }
    // The JSON printer keeps the struct's order; `serde_json::Value` does not.
    if matches!(format, OutputFormat::Json) {
        let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
        let mut ser = serde_json::Serializer::with_formatter(&mut *out, formatter);
        preference.serialize(&mut ser)?;
        writeln!(out)?;
        return Ok(());
    }
    print_value(&format, &sorted(&preference)?, out)
}

/// `sigs.k8s.io/yaml` writes keys sorted.
fn sorted(preference: &Preference) -> Result<serde_json::Value> {
    let mut value = serde_json::to_value(preference)?;
    value.sort_all_objects();
    Ok(value)
}

/// `yaml.Unmarshal` into `v1beta1.Preference`: not strict, no GVK check.
fn parse(data: &str) -> Result<Preference> {
    serde_yaml::from_str::<Option<Preference>>(data)
        .map(Option::unwrap_or_default)
        .context("error parsing kuberc file")
}

/// `SetOptions.Validate` and `Run`.
fn set(path: &Path, args: &crate::types::KubercSetArgs, out: &mut dyn Write) -> Result<()> {
    let section = args.section.as_str();
    let name = args.name.as_deref().unwrap_or_default();
    if section != DEFAULTS && section != ALIASES {
        bail!("--section must be \"{DEFAULTS}\" or \"{ALIASES}\", got: {section}");
    }
    if section == ALIASES && name.is_empty() {
        bail!("--name is required when --section={ALIASES}");
    }
    if section == DEFAULTS && !name.is_empty() {
        bail!("--name should not be specified when --section={DEFAULTS}");
    }
    if section == DEFAULTS && !(args.prependarg.is_empty() && args.appendarg.is_empty()) {
        bail!("--prependarg and --appendarg are only valid for --section={ALIASES}");
    }

    // `loadOrCreatePreference`.
    let data = match std::fs::read_to_string(path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => bail!("error reading kuberc file: open {}: {e}", path.display()),
    };
    let mut preference = if data.is_empty() {
        empty_preference()
    } else {
        parse(&data)?
    };

    let options = parse_options(&args.option)?;
    let command = args.command.clone();
    if section == DEFAULTS {
        let defaults = preference.defaults.get_or_insert_default();
        let options = (!options.is_empty()).then_some(options);
        match defaults.iter_mut().find(|d| d.command == command) {
            Some(_) if !args.overwrite => bail!(
                "defaults for command \"{command}\" already exist, use --overwrite to replace"
            ),
            Some(existing) => existing.options = options,
            None => defaults.push(CommandDefaults { command, options }),
        }
    } else {
        let aliases = preference.aliases.get_or_insert_default();
        let alias = AliasOverride {
            name: name.to_string(),
            command,
            prepend_args: args.prependarg.clone(),
            append_args: args.appendarg.clone(),
            options,
        };
        match aliases.iter_mut().find(|a| a.name == name) {
            Some(_) if !args.overwrite => {
                bail!("alias \"{name}\" already exists, use --overwrite to replace")
            }
            Some(existing) => *existing = alias,
            None => aliases.push(alias),
        }
    }
    save(&preference, path, out)
}

/// `parseOptions`.
fn parse_options(options: &[String]) -> Result<Vec<OptionDefault>> {
    options
        .iter()
        .map(|option| {
            let (name, default) = option.split_once('=').ok_or_else(|| {
                anyhow!("invalid option format \"{option}\", expected flag=value")
            })?;
            Ok(OptionDefault {
                name: name.trim_start_matches('-').to_string(),
                default: default.to_string(),
            })
        })
        .collect()
}

fn empty_preference() -> Preference {
    Preference {
        kind: "Preference".to_string(),
        api_version: API_VERSION.to_string(),
        ..Default::default()
    }
}

/// `CreateDefaultPreference`.
fn default_preference() -> Preference {
    let defaults = [("apply", "server-side"), ("delete", "interactive")]
        .map(|(command, name)| CommandDefaults {
            command: command.to_string(),
            options: Some(vec![OptionDefault {
                name: name.to_string(),
                default: "true".to_string(),
            }]),
        })
        .into();
    Preference {
        defaults: Some(defaults),
        ..empty_preference()
    }
}

/// `SavePreference`.
fn save(preference: &Preference, path: &Path, out: &mut dyn Write) -> Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create directory {}", dir.display()))?;
    }
    let data =
        crate::printers::go_yaml::marshal(preference).context("failed to marshal preferences")?;
    std::fs::write(path, data).context("failed to write kuberc file")?;
    writeln!(out, "Updated {}", path.display())?;
    Ok(())
}
