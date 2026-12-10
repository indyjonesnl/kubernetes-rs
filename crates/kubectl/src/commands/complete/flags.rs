//! The flag model cobra completion works on, built from the clap definition,
//! and a parser with `pflag`'s semantics.
//!
//! Ports of `spf13/pflag` `FlagSet.parseArgs` / `parseLongArg` /
//! `parseSingleShortArg` / `parseShortArg`
//! (`vendor/github.com/spf13/pflag/flag.go`), as `cobra.Command.ParseFlags`
//! drives them with interspersed flags. A flag's `NoOptDefVal` is "takes no
//! value, or an optional one" (boolean flags and `--flag[=value]` flags).

use clap::{ArgAction, Command};
use std::collections::{HashMap, HashSet};

/// One `pflag.Flag`.
#[derive(Clone, Debug)]
pub struct Flag {
    pub id: String,
    /// `Flag.Name`: the long name.
    pub name: String,
    /// `Flag.Shorthand`.
    pub short: Option<char>,
    pub usage: String,
    /// `len(Flag.NoOptDefVal) != 0`.
    pub no_opt_def_val: bool,
    /// A slice/array flag, which may be given several times.
    pub multiple: bool,
    /// `Flag.Hidden`.
    pub hidden: bool,
    /// Annotated `BashCompOneRequiredFlag` (`MarkFlagRequired`).
    pub required: bool,
    /// The cobra-added `--help` / `--version` flags.
    pub help_or_version: bool,
    /// A persistent flag (clap's `global`), inherited by the subcommands.
    pub persistent: bool,
}

impl Flag {
    fn from_arg(arg: &clap::Arg) -> Option<Flag> {
        if arg.is_positional() {
            return None;
        }
        let name = arg.get_long()?.to_string();
        let action = arg.get_action();
        let min_values = arg.get_num_args().map(|r| r.min_values());
        let no_opt_def_val = !action.takes_values() || min_values == Some(0);
        Some(Flag {
            id: arg.get_id().to_string(),
            name,
            short: arg.get_short(),
            usage: arg
                .get_help()
                .map(|h| h.to_string())
                .unwrap_or_default()
                .lines()
                .next()
                .unwrap_or_default()
                .to_string(),
            no_opt_def_val,
            multiple: matches!(action, ArgAction::Append),
            hidden: arg.is_hide_set(),
            required: arg.is_required_set(),
            help_or_version: matches!(action, ArgAction::Help | ArgAction::Version),
            persistent: arg.is_global_set(),
        })
    }
}

/// `pflag.FlagSet` of one command, split like cobra's `InheritedFlags()` /
/// `NonInheritedFlags()`.
#[derive(Clone, Debug, Default)]
pub struct FlagSet {
    /// Persistent flags of the parent commands.
    pub inherited: Vec<Flag>,
    /// The command's own flags (including its own persistent ones).
    pub local: Vec<Flag>,
}

impl FlagSet {
    /// The flags of the last command of `path` (root first). Clap propagates
    /// global arguments into subcommands, which is cobra's
    /// `mergePersistentFlags`.
    pub fn of(path: &[&Command]) -> FlagSet {
        let Some((cmd, parents)) = path.split_last() else {
            return FlagSet::default();
        };
        let inherited_ids: HashSet<String> = parents
            .iter()
            .flat_map(|p| p.get_arguments())
            .filter(|a| a.is_global_set())
            .map(|a| a.get_id().to_string())
            .collect();
        let mut inherited = Vec::new();
        let mut local = Vec::new();
        for arg in cmd.get_arguments() {
            let Some(flag) = Flag::from_arg(arg) else {
                continue;
            };
            if inherited_ids.contains(&flag.id) {
                inherited.push(flag);
            } else {
                local.push(flag);
            }
        }
        // `VisitAll` walks the flags sorted by name.
        inherited.sort_by(|a, b| a.name.cmp(&b.name));
        local.sort_by(|a, b| a.name.cmp(&b.name));
        FlagSet { inherited, local }
    }

    pub fn all(&self) -> impl Iterator<Item = &Flag> {
        self.inherited.iter().chain(self.local.iter())
    }

    /// `FlagSet.Lookup`.
    pub fn lookup(&self, name: &str) -> Option<&Flag> {
        self.all().find(|f| f.name == name)
    }

    /// `FlagSet.ShorthandLookup`.
    pub fn lookup_short(&self, c: char) -> Option<&Flag> {
        self.all().find(|f| f.short == Some(c))
    }

    /// `hasNoOptDefVal` (command.go:654).
    pub fn has_no_opt_def_val(&self, name: &str) -> bool {
        self.lookup(name).is_some_and(|f| f.no_opt_def_val)
    }

    /// `shortHasNoOptDefVal` (command.go:662).
    pub fn short_has_no_opt_def_val(&self, name: &str) -> bool {
        name.chars()
            .next()
            .and_then(|c| self.lookup_short(c))
            .is_some_and(|f| f.no_opt_def_val)
    }
}

/// The result of `FlagSet.Parse`.
#[derive(Debug, Default, Clone)]
pub struct Parsed {
    /// `FlagSet.Args()`: what is left after the flags.
    pub args: Vec<String>,
    /// Ids of the flags that were set (`Flag.Changed`).
    pub changed: HashSet<String>,
    /// The last value of each flag that was set, by long name.
    pub values: HashMap<String, String>,
}

/// `FlagSet.Parse` with interspersed flags (the cobra default).
pub fn parse(fs: &FlagSet, args: &[String]) -> Result<Parsed, String> {
    let mut out = Parsed::default();
    let mut args: Vec<String> = args.to_vec();
    while !args.is_empty() {
        let s = args.remove(0);
        if s.is_empty() || !s.starts_with('-') || s.len() == 1 {
            out.args.push(s);
            continue;
        }
        if s.as_bytes()[1] == b'-' {
            if s.len() == 2 {
                // "--" terminates the flags.
                out.args.append(&mut args);
                break;
            }
            args = parse_long(fs, &s, args, &mut out)?;
        } else {
            args = parse_short(fs, &s, args, &mut out)?;
        }
    }
    Ok(out)
}

fn set(out: &mut Parsed, flag: &Flag, value: String) {
    out.changed.insert(flag.id.clone());
    out.values.insert(flag.name.clone(), value);
}

/// `parseLongArg` (pflag/flag.go).
fn parse_long(
    fs: &FlagSet,
    s: &str,
    mut args: Vec<String>,
    out: &mut Parsed,
) -> Result<Vec<String>, String> {
    let name = &s[2..];
    if name.is_empty() || name.starts_with('-') || name.starts_with('=') {
        return Err(format!("bad flag syntax: {s}"));
    }
    let (name, eq_value) = match name.split_once('=') {
        Some((n, v)) => (n, Some(v.to_string())),
        None => (name, None),
    };
    let Some(flag) = fs.lookup(name) else {
        return Err(format!("unknown flag: --{name}"));
    };
    let value = if let Some(v) = eq_value {
        v
    } else if flag.no_opt_def_val {
        "true".to_string()
    } else if !args.is_empty() {
        args.remove(0)
    } else {
        return Err(format!("flag needs an argument: --{name}"));
    };
    set(out, flag, value);
    Ok(args)
}

/// `parseShortArg` / `parseSingleShortArg` (pflag/flag.go). Like pflag, every
/// letter of a cluster sees the original `args`.
fn parse_short(
    fs: &FlagSet,
    s: &str,
    args: Vec<String>,
    out: &mut Parsed,
) -> Result<Vec<String>, String> {
    let mut shorthands: String = s[1..].to_string();
    let mut result = args.clone();
    while !shorthands.is_empty() {
        let c = shorthands.chars().next().unwrap();
        let rest: String = shorthands.chars().skip(1).collect();
        let Some(flag) = fs.lookup_short(c) else {
            return Err(format!("unknown shorthand flag: '{c}' in -{shorthands}"));
        };
        let mut out_args = args.clone();
        let (value, remaining) = if rest.starts_with('=') && rest.len() > 1 {
            (rest[1..].to_string(), String::new())
        } else if flag.no_opt_def_val {
            ("true".to_string(), rest.clone())
        } else if !rest.is_empty() {
            (rest.clone(), String::new())
        } else if !args.is_empty() {
            let v = out_args.remove(0);
            (v, rest.clone())
        } else {
            return Err(format!("flag needs an argument: '{c}' in -{shorthands}"));
        };
        set(out, flag, value);
        result = out_args;
        shorthands = remaining;
    }
    Ok(result)
}
