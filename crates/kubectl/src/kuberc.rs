//! kuberc preferences: aliases, default flag values and the credential plugin
//! policy (`kubectl/pkg/kuberc/kuberc.go`, `marshal.go`). Upstream edits the
//! cobra command tree; here the command line is rewritten before clap parses it.

use kubernetes_rs_client::exec_auth::{validate_plugin_policy, AllowlistEntry, PluginPolicy};
use kubernetes_rs_validation_base::field::go_quote;
use serde_json::Value;
use std::io::Write;
use std::path::PathBuf;

/// What `Apply` leaves behind.
#[derive(Debug, Default)]
pub struct Applied {
    pub args: Vec<String>,
    /// The alias that was expanded.
    pub alias: Option<String>,
    /// `KubeRCOriginalCommandAnnotation`: the command line without its
    /// program name, when kuberc had a hand in it.
    pub original_command: Option<String>,
    /// `applyPluginPolicy`: for the exec provider of the rest config.
    pub plugin_policy: PluginPolicy,
}

#[derive(Debug, Default)]
struct Preference {
    defaults: Vec<CommandDefaults>,
    aliases: Vec<Alias>,
    policy: PluginPolicy,
}

#[derive(Debug, Default)]
struct CommandDefaults {
    command: String,
    options: Vec<(String, String)>,
}

#[derive(Debug, Default)]
struct Alias {
    name: String,
    command: String,
    prepend_args: Vec<String>,
    append_args: Vec<String>,
    options: Vec<(String, String)>,
}

/// `cmd.go`: `Apply`, unless `KUBECTL_KUBERC=false` (`cmdutil.KubeRC`).
pub fn apply(
    root: &clap::Command,
    args: Vec<String>,
    getenv: &dyn Fn(&str) -> Option<String>,
    home: Option<PathBuf>,
    err_out: &mut dyn Write,
) -> Result<Applied, String> {
    let disabled = getenv("KUBECTL_KUBERC").is_some_and(|v| v.to_lowercase() == "false");
    let unchanged = |args| Applied {
        args,
        ..Default::default()
    };
    if disabled || args.len() <= 1 {
        return Ok(unchanged(args));
    }
    // cobra's completion command: aliases expand as usual, but `Find` fails
    // on `__complete ...`, so `applyOverrides` leaves it alone.
    let mut args = args;
    let completing = args[1].starts_with("__complete").then(|| args.remove(1));
    let explicit = explicit_kuberc(&args)?;
    let preference =
        load(&explicit, getenv, home, err_out).map_err(|e| format!("kuberc error {e}"))?;
    let Some(preference) = preference else {
        if let Some(word) = completing {
            args.insert(1, word);
        }
        return Ok(unchanged(args));
    };
    validate(&preference)?;
    let mut alias_names = Vec::new();
    let (alias, mut original_command) =
        apply_aliases(root, &preference, &mut args, &mut alias_names, err_out)?.unzip();
    match completing {
        Some(word) => args.insert(1, word),
        None => {
            let defaulted = apply_defaults(
                root,
                &preference,
                &mut args,
                alias.as_deref(),
                &alias_names,
                err_out,
            )?;
            original_command = defaulted.or(original_command);
        }
    }
    Ok(Applied {
        args,
        alias,
        original_command,
        plugin_policy: preference.policy,
    })
}

/// `getExplicitKuberc`.
fn explicit_kuberc(args: &[String]) -> Result<String, String> {
    let missing = || "kuberc file is not found".to_string();
    for (i, arg) in args.iter().enumerate() {
        if arg == "--" {
            break;
        }
        if arg == "--kuberc" {
            return args.get(i + 1).cloned().ok_or_else(missing);
        }
        if arg.contains("--kuberc=") {
            return match arg.split('=').nth(1) {
                Some(path) if !path.is_empty() => Ok(path.to_string()),
                _ => Err(missing()),
            };
        }
    }
    Ok(String::new())
}

/// `LoadKuberc`: the preferences file and whether it was asked for by name;
/// `None` under `KUBERC=off`.
pub fn load_kuberc(
    flag: &str,
    getenv: &dyn Fn(&str) -> Option<String>,
    home: Option<PathBuf>,
) -> Result<Option<(PathBuf, bool)>, String> {
    let env = getenv("KUBERC").unwrap_or_default();
    if env == "off" {
        if !flag.is_empty() {
            return Err(
                "disabling kuberc via KUBERC=off and passing kuberc flag are mutually exclusive"
                    .to_string(),
            );
        }
        return Ok(None);
    }
    // `RecommendedKubeRCFile`, relative without a home directory.
    let default = home.unwrap_or_default().join(".kube").join("kuberc");
    let is_default = flag.is_empty() || default.as_path() == std::path::Path::new(flag);
    Ok(Some(if is_default && !env.is_empty() {
        (PathBuf::from(env), true)
    } else if !flag.is_empty() {
        (PathBuf::from(flag), true)
    } else {
        (default, false)
    }))
}

/// klog's line for `klog.V(1).Info(fmt.Sprintf("original command: %q", ...))`.
pub fn original_command_line(original: &str) -> String {
    format!(
        "I{} {:>7} cmd.go:367] original command: {}",
        chrono::Local::now().format("%m%d %H:%M:%S%.6f"),
        std::process::id(),
        go_quote(&format!("kubectl {original}")),
    )
}

/// `LoadKuberc` + `DefaultGetPreferences`.
fn load(
    flag: &str,
    getenv: &dyn Fn(&str) -> Option<String>,
    home: Option<PathBuf>,
    err_out: &mut dyn Write,
) -> Result<Option<Preference>, String> {
    let Some((path, explicitly)) = load_kuberc(flag, getenv, home)? else {
        return Ok(None);
    };
    let shown = path.display();
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if explicitly => return Err(format!("kuberc: open {shown}: {e}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            let _ = write!(err_out, "kuberc: no preferences loaded from {shown}: {e}");
            return Ok(None);
        }
    };
    match decode(&text, &path.to_string_lossy()) {
        Ok(Some((preference, unknown))) => {
            if !unknown.is_empty() {
                let _ = write!(
                    err_out,
                    "kuberc: ignoring strict decoding error in {shown}: strict decoding error: {}",
                    unknown.join(", ")
                );
            }
            Ok(Some(preference))
        }
        Ok(None) => Ok(None),
        Err(e) if explicitly => Err(format!("kuberc: {e}")),
        Err(e) => {
            let _ = write!(err_out, "kuberc: no preferences loaded from {shown}: {e}");
            Ok(None)
        }
    }
}

type Decoded = (Preference, Vec<String>);

/// `decodePreference`: the first YAML document that is a `Preference`, with its
/// strict decoding errors.
fn decode(text: &str, path: &str) -> Result<Option<Decoded>, String> {
    let mut attempted = false;
    let mut document = String::new();
    for line in text.lines().chain(["---"]) {
        if line.trim_end() != "---" {
            document.push_str(line);
            document.push('\n');
            continue;
        }
        let current = std::mem::take(&mut document);
        if current.trim().is_empty() {
            continue;
        }
        attempted = true;
        if let Some(decoded) = serde_yaml::from_str::<Value>(&current)
            .ok()
            .and_then(|v| preference(&v))
        {
            return Ok(Some(decoded));
        }
    }
    if attempted {
        return Err(format!(
            "no valid preferences found in {path}, use --v=5 to see details"
        ));
    }
    Ok(None)
}

/// One document as `v1beta1.Preference` or `v1alpha1.Preference`, which names
/// `defaults` "overrides" and `options` "flags".
fn preference(value: &Value) -> Option<Decoded> {
    let (defaults_key, options_key) = match value.get("apiVersion")?.as_str()? {
        "kubectl.config.k8s.io/v1beta1" => ("defaults", "options"),
        "kubectl.config.k8s.io/v1alpha1" => ("overrides", "flags"),
        _ => return None,
    };
    if value.get("kind")?.as_str()? != "Preference" {
        return None;
    }
    let mut d = Decoder::default();
    let mut top = vec!["apiVersion", "kind", defaults_key, "aliases"];
    let beta = defaults_key == "defaults";
    if beta {
        top.extend(["credentialPluginPolicy", "credentialPluginAllowlist"]);
    }
    let root = d.object(value, "", &top)?;
    let mut out = Preference::default();
    for (path, item) in d.list(root.get(defaults_key), defaults_key)? {
        let item = d.object(item, &path, &["command", options_key])?;
        out.defaults.push(CommandDefaults {
            command: string(item.get("command"))?,
            options: d.options(item.get(options_key), &format!("{path}.{options_key}"))?,
        });
    }
    for (path, item) in d.list(root.get("aliases"), "aliases")? {
        let fields = ["name", "command", "prependArgs", "appendArgs", options_key];
        let item = d.object(item, &path, &fields)?;
        out.aliases.push(Alias {
            name: string(item.get("name"))?,
            command: string(item.get("command"))?,
            prepend_args: strings(item.get("prependArgs"))?,
            append_args: strings(item.get("appendArgs"))?,
            options: d.options(item.get(options_key), &format!("{path}.{options_key}"))?,
        });
    }
    if beta {
        out.policy.policy_type = string(root.get("credentialPluginPolicy"))?;
        if let Some(list) = root
            .get("credentialPluginAllowlist")
            .filter(|v| !v.is_null())
        {
            let mut allowlist = Vec::new();
            for (path, item) in d.list(Some(list), "credentialPluginAllowlist")? {
                let item = d.object(item, &path, &["name"])?;
                allowlist.push(AllowlistEntry {
                    name: string(item.get("name"))?,
                });
            }
            out.policy.allowlist = Some(allowlist);
        }
    }
    Some((out, d.unknown))
}

/// `None` is a type error: the document does not decode, strictly or not.
#[derive(Default)]
struct Decoder {
    unknown: Vec<String>,
}

type Object = serde_json::Map<String, Value>;

impl Decoder {
    fn object<'a>(&mut self, value: &'a Value, path: &str, known: &[&str]) -> Option<&'a Object> {
        let object = value.as_object()?;
        for key in object.keys().filter(|k| !known.contains(&k.as_str())) {
            let dot = if path.is_empty() { "" } else { "." };
            self.unknown
                .push(format!("unknown field \"{path}{dot}{key}\""));
        }
        Some(object)
    }

    fn list<'a>(
        &mut self,
        value: Option<&'a Value>,
        path: &str,
    ) -> Option<Vec<(String, &'a Value)>> {
        let items = match value {
            None | Some(Value::Null) => return Some(Vec::new()),
            Some(value) => value.as_array()?,
        };
        Some(
            items
                .iter()
                .enumerate()
                .map(|(i, v)| (format!("{path}[{i}]"), v))
                .collect(),
        )
    }

    fn options(&mut self, value: Option<&Value>, path: &str) -> Option<Vec<(String, String)>> {
        let mut out = Vec::new();
        for (path, item) in self.list(value, path)? {
            let item = self.object(item, &path, &["name", "default"])?;
            out.push((string(item.get("name"))?, string(item.get("default"))?));
        }
        Some(out)
    }
}

fn string(value: Option<&Value>) -> Option<String> {
    match value {
        None | Some(Value::Null) => Some(String::new()),
        Some(value) => value.as_str().map(str::to_string),
    }
}

fn strings(value: Option<&Value>) -> Option<Vec<String>> {
    match value {
        None | Some(Value::Null) => Some(Vec::new()),
        Some(value) => value.as_array()?.iter().map(|v| string(Some(v))).collect(),
    }
}

/// `Preferences.validate`.
fn validate(preference: &Preference) -> Result<(), String> {
    let long_names =
        |options: &[(String, String)]| match options.iter().find(|(name, _)| name.starts_with('-'))
        {
            Some((name, _)) => Err(format!(
                "flag name {name} should be in long form without dashes"
            )),
            None => Ok(()),
        };
    let mut seen = Vec::new();
    for alias in &preference.aliases {
        if alias.name.is_empty() || !alias.name.chars().all(|c| c.is_ascii_alphabetic()) {
            return Err("invalid alias name, can only include alphabetical characters".to_string());
        }
        long_names(&alias.options)?;
        if seen.contains(&&alias.name) {
            return Err(format!("duplicate alias name {}", alias.name));
        }
        seen.push(&alias.name);
    }
    for default in &preference.defaults {
        long_names(&default.options)?;
    }
    validate_plugin_policy(&preference.policy)
}

/// cobra's `Find`: the commands named by `words`, and where the last of them
/// stands. Flags and their values are stepped over.
struct Found<'a> {
    /// From the root down to the command found.
    path: Vec<&'a clap::Command>,
    /// Index into `words` of the command found; `None` for the root.
    last: Option<usize>,
    /// The first word that names no command of the root.
    unknown: Option<usize>,
}

fn find<'a, S: AsRef<str>>(root: &'a clap::Command, words: &[S]) -> Found<'a> {
    let mut found = Found {
        path: vec![root],
        last: None,
        unknown: None,
    };
    let mut i = 0;
    while i < words.len() {
        let word = words[i].as_ref();
        if word == "--" {
            break;
        }
        if let Some(long) = word.strip_prefix("--") {
            let takes_next = !long.contains('=')
                && arg_on(&found.path, |a| a.get_long() == Some(long)).is_some_and(needs_value);
            i += 1 + usize::from(takes_next);
            continue;
        }
        if let Some(short) = word.strip_prefix('-').filter(|s| !s.is_empty()) {
            let takes_next = short.chars().count() == 1
                && arg_on(&found.path, |a| a.get_short() == short.chars().next())
                    .is_some_and(needs_value);
            i += 1 + usize::from(takes_next);
            continue;
        }
        let command = found.path[found.path.len() - 1];
        match command.find_subcommand(word) {
            Some(sub) => {
                found.path.push(sub);
                found.last = Some(i);
            }
            None => {
                if found.last.is_none() {
                    found.unknown = Some(i);
                }
                break;
            }
        }
        i += 1;
    }
    found
}

/// `cmd.Flag`: the command's own, else a persistent one of a parent.
fn arg_on<'a>(
    path: &[&'a clap::Command],
    matches: impl Fn(&clap::Arg) -> bool,
) -> Option<&'a clap::Arg> {
    let (leaf, parents) = path.split_last()?;
    leaf.get_arguments().find(|a| matches(a)).or_else(|| {
        parents
            .iter()
            .rev()
            .flat_map(|c| c.get_arguments())
            .find(|a| a.is_global_set() && matches(a))
    })
}

/// Whether the flag consumes the next word (pflag's empty `NoOptDefVal`).
fn needs_value(arg: &clap::Arg) -> bool {
    use clap::ArgAction;
    matches!(arg.get_action(), ArgAction::Set | ArgAction::Append)
        && !arg.is_require_equals_set()
        && arg.get_num_args().is_none_or(|n| n.min_values() > 0)
}

/// `searchInArgs`.
fn search_in_args(flag: &str, short: Option<char>, args: &[String]) -> bool {
    args.iter().any(|arg| {
        if let Some(long) = arg.strip_prefix("--") {
            if long == flag || long.starts_with(&format!("{flag}=")) {
                return true;
            }
        }
        let Some(short) = short else {
            return false;
        };
        let Some(rest) = arg.strip_prefix('-') else {
            return false;
        };
        // `-oyaml`, or combined with other shorthands: `-ito`.
        rest.starts_with(short)
            || (!rest.is_empty()
                && rest.chars().all(|c| c.is_ascii_alphabetic())
                && rest.contains(short))
    })
}

/// Why the flag's parser refuses `value`: pflag's `Set` fails the same way.
fn rejects(arg: &clap::Arg, value: &str) -> Option<String> {
    let name = arg.get_long()?;
    let alone = clap::Arg::new("value")
        .long("value")
        .value_parser(arg.get_value_parser().clone())
        .action(clap::ArgAction::Set);
    let error = clap::Command::new("flag")
        .no_binary_name(true)
        .arg(alone)
        .try_get_matches_from([format!("--value={value}")])
        .err()?;
    let cause = std::error::Error::source(&error).map(ToString::to_string);
    Some(match cause.as_deref() {
        Some("invalid digit found in string") => {
            format!("strconv.ParseInt: parsing {value:?}: invalid syntax")
        }
        Some(cause) => cause.to_string(),
        None => format!("invalid value for --{name}"),
    })
}

/// pflag's `InvalidValueError`.
fn pflag_error(arg: &clap::Arg, value: &str, cause: &str) -> String {
    let name = arg.get_long().unwrap_or_default();
    let flag = match arg.get_short() {
        Some(short) => format!("-{short}, --{name}"),
        None => format!("--{name}"),
    };
    format!("invalid argument {value:?} for {flag:?} flag: {cause}")
}

/// The words that set each option the command line does not, and upstream's
/// `originalCommand` record of them.
fn flag_words(
    path: &[&clap::Command],
    options: &[(String, String)],
    args: &[String],
    invalid: impl Fn(&str) -> String,
    rejected: impl Fn(&str, &str, String) -> String,
) -> Result<(Vec<String>, String), String> {
    let mut words: Vec<(String, String)> = Vec::new();
    let mut record = String::new();
    for (name, value) in options {
        let Some(arg) = arg_on(path, |a| a.get_long() == Some(name.as_str())) else {
            return Err(invalid(name));
        };
        if search_in_args(name, arg.get_short(), args) {
            continue;
        }
        let word = match (arg.get_action(), value.as_str()) {
            // A clap switch takes no value; `strconv.ParseBool`.
            (clap::ArgAction::SetTrue, "1" | "t" | "T" | "TRUE" | "true" | "True") => {
                format!("--{name}")
            }
            (clap::ArgAction::SetTrue, "0" | "f" | "F" | "FALSE" | "false" | "False") => {
                record.push_str(&format!(" --{name}={value}"));
                continue;
            }
            (clap::ArgAction::SetTrue, _) => {
                let cause = format!("strconv.ParseBool: parsing {value:?}: invalid syntax");
                return Err(rejected(name, value, pflag_error(arg, value, &cause)));
            }
            _ => {
                if let Some(cause) = rejects(arg, value) {
                    return Err(rejected(name, value, pflag_error(arg, value, &cause)));
                }
                format!("--{name}={value}")
            }
        };
        record.push_str(&format!(" --{name}={value}"));
        // Setting a flag twice keeps the last value, except for lists.
        if !matches!(arg.get_action(), clap::ArgAction::Append) {
            words.retain(|(n, _)| n != name);
        }
        words.push((name.clone(), word));
    }
    Ok((words.into_iter().map(|(_, word)| word).collect(), record))
}

/// `applyAliases`: the name of the alias that was expanded and the original
/// command.
fn apply_aliases(
    root: &clap::Command,
    preference: &Preference,
    args: &mut Vec<String>,
    alias_names: &mut Vec<String>,
    err_out: &mut dyn Write,
) -> Result<Option<(String, String)>, String> {
    // A command that is found needs no alias.
    let Some(index) = find(root, &args[1..]).unknown.map(|i| i + 1) else {
        return Ok(None);
    };
    let name = args[index].clone();
    for alias in &preference.aliases {
        alias_names.push(alias.name.clone());
        if alias.name != name {
            continue;
        }
        if root.find_subcommand(&alias.name).is_some() {
            let _ = writeln!(
                err_out,
                "Warning: Setting alias {:?} to a built-in command is not supported",
                alias.name
            );
            break;
        }
        let words: Vec<String> = alias
            .command
            .split_whitespace()
            .map(str::to_string)
            .collect();
        let found = find(root, &words);
        if found.unknown.is_some() {
            return Err(format!(
                "command {:?} not found to set alias {:?}: [{}]",
                alias.command,
                alias.name,
                words.join(" ")
            ));
        }
        let program = args[0].clone();
        let (flags, record) = flag_words(
            &found.path,
            &alias.options,
            args,
            |flag| format!("invalid alias flag {flag} in alias {program}"),
            |flag, value, e| {
                format!("could not apply value {value} to flag {flag} in alias {program} err: {e}")
            },
        )?;
        // `originalCommand`: the command, its flags, then the arguments with
        // every occurrence of the alias name taken out.
        let rest: Vec<&str> = args[1..=index]
            .iter()
            .chain(&alias.prepend_args)
            .chain(&args[index + 1..])
            .chain(&alias.append_args)
            .map(String::as_str)
            .collect();
        let rest = rest.join(" ").replace(&name, "");
        let mut original = format!("{}{record}", alias.command);
        if !rest.is_empty() {
            original.push(' ');
            original.push_str(&rest);
        }
        let expansion = words
            .into_iter()
            .chain(flags)
            .chain(alias.prepend_args.iter().cloned());
        args.splice(index..=index, expansion);
        args.extend(alias.append_args.iter().cloned());
        return Ok(Some((name, original)));
    }
    Ok(None)
}

/// `applyOverrides`.
fn apply_defaults(
    root: &clap::Command,
    preference: &Preference,
    args: &mut Vec<String>,
    alias: Option<&str>,
    alias_names: &[String],
    err_out: &mut dyn Write,
) -> Result<Option<String>, String> {
    let found = find(root, &args[1..]);
    let (path, Some(last), None) = (found.path, found.last, found.unknown) else {
        return Ok(None);
    };
    let mut original = None;
    // An alias is a command of its own, named after itself.
    let leaf = alias.unwrap_or_else(|| path[path.len() - 1].get_name());
    let mut added: Vec<String> = Vec::new();
    for default in &preference.defaults {
        let words: Vec<&str> = default.command.split_whitespace().collect();
        if let Some(alias) = alias.filter(|a| words == [*a]) {
            return Err(format!("alias {alias} can not be overridden"));
        }
        let target = find(root, &words);
        if target.unknown.is_some() {
            let _ = writeln!(
                err_out,
                "Warning: command {:?} not found to set kuberc override",
                default.command
            );
            continue;
        }
        // Upstream compares the command's own name only.
        if alias.is_some() || target.path[target.path.len() - 1].get_name() != leaf {
            continue;
        }
        if alias_names.iter().any(|a| a == leaf) {
            return Err(format!("alias {leaf} can not be overridden"));
        }
        let (words, record) = flag_words(
            &path,
            &default.options,
            args,
            |flag| format!("invalid flag {flag} for command {}", default.command),
            |flag, value, e| {
                format!(
                    "could not apply override value {value} to flag {flag} in command {} err: {e}",
                    default.command
                )
            },
        )?;
        added.extend(words);
        original = Some(format!("{}{record}", args[1..].join(" ")));
    }
    let at = last + 2;
    args.splice(at..at, added);
    Ok(original)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{Arg, ArgAction, Command};

    fn root() -> Command {
        Command::new("kubectl")
            .arg(
                Arg::new("namespace")
                    .short('n')
                    .long("namespace")
                    .global(true),
            )
            .subcommand(
                Command::new("get")
                    .arg(Arg::new("output").short('o').long("output"))
                    .arg(
                        Arg::new("watch")
                            .short('w')
                            .long("watch")
                            .action(ArgAction::SetTrue),
                    ),
            )
            .subcommand(Command::new("set").subcommand(Command::new("env")))
    }

    /// The rewritten command line and what went to stderr.
    fn rewrite(kuberc: &str, args: &str) -> Result<(String, String), String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kuberc");
        std::fs::write(&path, kuberc).unwrap();
        let path = path.to_str().unwrap().to_string();
        let mut err = Vec::new();
        let args = args.split(' ').map(str::to_string).collect();
        let applied = apply(
            &root(),
            args,
            &|key| (key == "KUBERC").then(|| path.clone()),
            None,
            &mut err,
        )?;
        Ok((applied.args.join(" "), String::from_utf8(err).unwrap()))
    }

    const V1ALPHA1: &str = "\
apiVersion: kubectl.config.k8s.io/v1alpha1
kind: Preference
overrides:
- command: get
  flags:
  - {name: output, default: wide}
  - {name: watch, default: \"false\"}
  - {name: namespace, default: a}
  - {name: namespace, default: b}
aliases:
- name: getn
  command: get
  prependArgs: [node]
  appendArgs: [--, x]
  flags:
  - {name: watch, default: \"true\"}
";

    #[test]
    fn defaults_follow_the_command_word() {
        let (args, err) = rewrite(V1ALPHA1, "kubectl get pods").unwrap();
        assert_eq!(args, "kubectl get --output=wide --namespace=b pods");
        assert_eq!(err, "");
        let (args, _) = rewrite(V1ALPHA1, "kubectl -n z get").unwrap();
        assert_eq!(args, "kubectl -n z get --output=wide");
        for explicit in ["-owide", "--output=json", "-wo"] {
            let (args, _) = rewrite(V1ALPHA1, &format!("kubectl get {explicit}")).unwrap();
            assert!(!args.contains("--output=wide"), "{args}");
        }
    }

    #[test]
    fn an_alias_takes_prepended_and_appended_arguments() {
        let (args, _) = rewrite(V1ALPHA1, "kubectl getn cp-1").unwrap();
        assert_eq!(args, "kubectl get --watch node cp-1 -- x");
    }

    #[test]
    fn unknown_commands_and_fields_are_reported() {
        let prefs = "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n\
                     extra: 1\ndefaults: [{command: nothing, options: []}]\n";
        let (args, err) = rewrite(prefs, "kubectl get").unwrap();
        assert_eq!(args, "kubectl get");
        assert!(
            err.contains("strict decoding error: unknown field \"extra\""),
            "{err}"
        );
        assert!(
            err.contains("Warning: command \"nothing\" not found to set kuberc override"),
            "{err}"
        );
    }

    #[test]
    fn completion_expands_aliases_and_ignores_defaults() {
        let (args, _) = rewrite(V1ALPHA1, "kubectl __complete getn cp").unwrap();
        assert_eq!(args, "kubectl __complete get --watch node cp -- x");
        let (args, _) = rewrite(V1ALPHA1, "kubectl __complete get po").unwrap();
        assert_eq!(args, "kubectl __complete get po");
    }

    #[test]
    fn a_value_the_flag_rejects_is_reported_like_pflag() {
        let prefs = "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n\
                     defaults: [{command: get, options: [{name: watch, default: maybe}]}]";
        assert_eq!(
            rewrite(prefs, "kubectl get").unwrap_err(),
            "could not apply override value maybe to flag watch in command get err: invalid \
             argument \"maybe\" for \"-w, --watch\" flag: strconv.ParseBool: parsing \"maybe\": \
             invalid syntax"
        );
    }

    #[test]
    fn invalid_preferences_are_errors() {
        let head = "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n";
        for (body, want) in [
            (
                "aliases: [{name: a-b, command: get}]",
                "invalid alias name, can only include alphabetical characters",
            ),
            (
                "aliases: [{name: a, command: get}, {name: a, command: get}]",
                "duplicate alias name a",
            ),
            (
                "defaults: [{command: get, options: [{name: -o, default: x}]}]",
                "flag name -o should be in long form without dashes",
            ),
            (
                "credentialPluginPolicy: Allowlist",
                "credential plugin policy set to \"Allowlist\", but allowlist is unspecified",
            ),
        ] {
            let err = rewrite(&format!("{head}{body}"), "kubectl get").unwrap_err();
            assert_eq!(err, want);
        }
        let err = rewrite("kind: Other", "kubectl get").unwrap_err();
        assert!(err.contains("no valid preferences found in "), "{err}");
    }
}
