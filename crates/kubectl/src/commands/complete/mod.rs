//! `kubectl __complete`: the shell-completion protocol of cobra.
//!
//! Port of cobra's hidden `__complete` command and `getCompletions`
//! (`vendor/github.com/spf13/cobra/completions.go`) with the command
//! resolution it relies on (`command.go`: `Find`, `stripFlags`,
//! `argsMinusFirstX`, `IsAvailableCommand`), driven by the clap definition of
//! kubectl. The words after `__complete` are the command line, the last one
//! being the word to complete (possibly empty). stdout carries one candidate
//! per line (`name\tdescription`) and then `:<directive>`; stderr carries the
//! diagnostics cobra prints for humans.
//!
//! kubectl's own completion functions (`kubectl/pkg/util/completion`) are in
//! [`funcs`]; the flag model and `pflag` parser are in [`flags`].
//!
//! Plugin commands are added and completed by [`plugins`].
//!
//! Not ported: flag groups (`enforceFlagGroupsForCompletion`), `ValidArgs` /
//! `ArgAliases` and active help (kubectl uses none of these), and the
//! `completion` script generators.

pub mod env;
pub mod flags;
pub mod funcs;
mod plugins;

pub use flags::{FlagSet, Parsed};
pub use funcs::{CompletionEnv, FlagValues};

use clap::Command;
use flags::Flag;
use std::collections::HashSet;

/// `ShellCompDirectiveError`.
pub const DIRECTIVE_ERROR: u32 = 1;
/// `ShellCompDirectiveNoSpace`.
pub const DIRECTIVE_NO_SPACE: u32 = 2;
/// `ShellCompDirectiveNoFileComp`.
pub const DIRECTIVE_NO_FILE_COMP: u32 = 4;
/// `ShellCompDirectiveFilterFileExt`.
pub const DIRECTIVE_FILTER_FILE_EXT: u32 = 8;
/// `ShellCompDirectiveFilterDirs`.
pub const DIRECTIVE_FILTER_DIRS: u32 = 16;
/// `ShellCompDirectiveKeepOrder`.
pub const DIRECTIVE_KEEP_ORDER: u32 = 32;
/// `ShellCompDirectiveDefault`: the shell falls back to file completion.
pub const DIRECTIVE_DEFAULT: u32 = 0;
/// `shellCompDirectiveMaxValue`.
const DIRECTIVE_MAX_VALUE: u32 = 64;

/// `ShellCompDirective.string()` (completions.go:200).
pub fn directive_string(d: u32) -> String {
    let names = [
        (DIRECTIVE_ERROR, "ShellCompDirectiveError"),
        (DIRECTIVE_NO_SPACE, "ShellCompDirectiveNoSpace"),
        (DIRECTIVE_NO_FILE_COMP, "ShellCompDirectiveNoFileComp"),
        (DIRECTIVE_FILTER_FILE_EXT, "ShellCompDirectiveFilterFileExt"),
        (DIRECTIVE_FILTER_DIRS, "ShellCompDirectiveFilterDirs"),
        (DIRECTIVE_KEEP_ORDER, "ShellCompDirectiveKeepOrder"),
    ];
    let mut set: Vec<&str> = names
        .iter()
        .filter(|(bit, _)| d & bit != 0)
        .map(|(_, n)| *n)
        .collect();
    if set.is_empty() {
        set.push("ShellCompDirectiveDefault");
    }
    if d >= DIRECTIVE_MAX_VALUE {
        return format!("ERROR: unexpected ShellCompDirective value: {d}");
    }
    set.join(", ")
}

/// What `getCompletions` returns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Completions {
    pub candidates: Vec<String>,
    pub directive: u32,
    /// Printed to stderr as `[Debug] [Error] ...`; the run still prints the
    /// candidates and the directive.
    pub error: Option<String>,
}

/// What the `__complete` command writes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Output {
    pub stdout: String,
    pub stderr: String,
}

/// The hidden command's name and its no-descriptions alias
/// (`ShellCompRequestCmd`, `ShellCompNoDescRequestCmd`).
pub const REQUEST_CMD: &str = "__complete";
pub const REQUEST_CMD_NO_DESC: &str = "__completeNoDesc";

fn go_slice(args: &[String]) -> String {
    format!("[{}]", args.join(" "))
}

/// Cobra's help command: only the root has one, and `Short` is
/// "Help about any command".
const HELP_CMD: &str = "help";
const HELP_SHORT: &str = "Help about any command";

/// The subcommands cobra knows: the clap ones, minus clap's own `help`
/// (cobra has one only on the root, see [`HELP_CMD`]).
fn subcommands(cmd: &Command) -> impl Iterator<Item = &Command> {
    cmd.get_subcommands().filter(|s| s.get_name() != HELP_CMD)
}

/// `Command.findNext` (command.go:798), without prefix matching (cobra's
/// `EnablePrefixMatching` is off).
fn find_next<'a>(cmd: &'a Command, next: &str) -> Option<&'a Command> {
    subcommands(cmd).find(|c| c.get_name() == next || c.get_all_aliases().any(|a| a == next))
}

/// `stripFlags` (command.go:674): the non-flag arguments, flag values
/// removed.
fn strip_flags(args: &[String], fs: &FlagSet) -> Vec<String> {
    let mut args: &[String] = args;
    let mut commands = Vec::new();
    while let Some((s, rest)) = args.split_first() {
        args = rest;
        if s == "--" {
            break;
        }
        let long_value_follows =
            s.starts_with("--") && !s.contains('=') && !fs.has_no_opt_def_val(&s[2..]);
        let short_value_follows = s.starts_with('-')
            && !s.contains('=')
            && s.len() == 2
            && !fs.short_has_no_opt_def_val(&s[1..]);
        if long_value_follows || short_value_follows {
            // `--flag arg` / `-f arg`: drop arg, or stop if it was the last.
            if args.len() <= 1 {
                break;
            }
            args = &args[1..];
            continue;
        }
        if !s.is_empty() && !s.starts_with('-') {
            commands.push(s.clone());
        }
    }
    commands
}

/// `argsMinusFirstX` (command.go): `args` without the first non-flag word `x`.
fn args_minus_first_x(args: &[String], fs: &FlagSet, x: &str) -> Vec<String> {
    let mut pos = 0;
    while pos < args.len() {
        let s = &args[pos];
        if s == "--" {
            break;
        }
        let long_value_follows =
            s.starts_with("--") && !s.contains('=') && !fs.has_no_opt_def_val(&s[2..]);
        let short_value_follows = s.starts_with('-')
            && !s.contains('=')
            && s.len() == 2
            && !fs.short_has_no_opt_def_val(&s[1..]);
        if long_value_follows || short_value_follows {
            // Skip the flag's value.
            pos += 2;
            continue;
        }
        if !s.starts_with('-') && s == x {
            let mut out = args.to_vec();
            out.remove(pos);
            return out;
        }
        pos += 1;
    }
    args.to_vec()
}

/// `Command.Find` (command.go:757): the command the words select (root
/// first) and the words that remain, or the `legacyArgs` error.
fn find<'a>(root: &'a Command, args: &[String]) -> Result<(Vec<&'a Command>, Vec<String>), String> {
    let mut path = vec![root];
    let mut rest = args.to_vec();
    loop {
        let c = *path.last().unwrap();
        let fs = FlagSet::of(&path);
        let stripped = strip_flags(&rest, &fs);
        let Some(next) = stripped.first() else {
            break;
        };
        match find_next(c, next) {
            Some(sub) => {
                rest = args_minus_first_x(&rest, &fs, next);
                path.push(sub);
            }
            None => break,
        }
    }
    // `legacyArgs` (args.go:28): a root command with subcommands rejects
    // unknown words.
    if path.len() == 1 && subcommands(root).next().is_some() {
        let stripped = strip_flags(&rest, &FlagSet::of(&path));
        if let Some(first) = stripped.first() {
            return Err(format!(
                "unknown command {first:?} for {:?}",
                root.get_name()
            ));
        }
    }
    Ok((path, rest))
}

/// `IsAvailableCommand` (command.go:1607): not hidden. (Deprecated commands
/// are not offered either; clap has no notion of deprecation, so kubectl's
/// deprecated commands are the hidden ones.)
fn is_available(cmd: &Command) -> bool {
    !cmd.is_hide_set()
}

/// How cobra's `checkIfFlagCompletion` can fail.
#[derive(Debug, PartialEq, Eq)]
enum FlagCompError {
    /// `flagCompError`: the command does not support the flag.
    Unsupported(String),
}

impl FlagCompError {
    fn message(&self) -> String {
        match self {
            FlagCompError::Unsupported(m) => m.clone(),
        }
    }
}

/// `isFlagArg` (command.go:750).
fn is_flag_arg(arg: &str) -> bool {
    (arg.len() >= 3 && arg.starts_with("--"))
        || (arg.len() >= 2 && arg.starts_with('-') && !arg.starts_with("--"))
}

/// `findFlag` (completions.go:929).
fn find_flag<'a>(fs: &'a FlagSet, name: &str) -> Option<&'a Flag> {
    if name.chars().count() == 1 {
        return fs.lookup_short(name.chars().next().unwrap());
    }
    fs.lookup(name)
}

/// `checkIfFlagCompletion` (completions.go:654): is the word being completed
/// a flag value, and if so which flag. Returns the flag, the words without a
/// dangling flag name, and the word to complete.
fn check_if_flag_completion(
    fs: &FlagSet,
    cmd_name: &str,
    args: Vec<String>,
    last_arg: String,
) -> (Option<Flag>, Vec<String>, String, Option<FlagCompError>) {
    let mut flag_name = String::new();
    let mut trimmed = args.clone();
    let mut flag_with_equal = false;
    let org_last_arg = last_arg.clone();
    let mut last_arg = last_arg;

    if last_arg.starts_with('-') {
        if let Some(index) = last_arg.find('=') {
            if last_arg[..index].starts_with("--") {
                flag_name = last_arg[2..index].to_string();
            } else {
                // Shorthand: the last letter before the `=`.
                flag_name = last_arg[..index]
                    .chars()
                    .last()
                    .map(|c| c.to_string())
                    .unwrap_or_default();
            }
            last_arg = last_arg[index + 1..].to_string();
            flag_with_equal = true;
        } else {
            // Normal flag-name completion.
            return (None, args, last_arg, None);
        }
    }

    if flag_name.is_empty() {
        if let Some(prev) = args.last() {
            if is_flag_arg(prev) && !prev.contains('=') {
                flag_name = if let Some(long) = prev.strip_prefix("--") {
                    long.to_string()
                } else {
                    prev.chars()
                        .last()
                        .map(|c| c.to_string())
                        .unwrap_or_default()
                };
                // Remove the uncompleted flag so parsing does not fail on its
                // missing value.
                trimmed = args[..args.len() - 1].to_vec();
            }
        }
    }

    if flag_name.is_empty() {
        return (None, trimmed, last_arg, None);
    }

    let Some(flag) = find_flag(fs, &flag_name) else {
        return (
            None,
            args,
            org_last_arg,
            Some(FlagCompError::Unsupported(format!(
                "Subcommand '{cmd_name}' does not support flag '{flag_name}'"
            ))),
        );
    };
    let mut flag = Some(flag.clone());
    if !flag_with_equal && flag.as_ref().is_some_and(|f| f.no_opt_def_val) {
        // A boolean flag has no value: this is noun completion.
        trimmed = args;
        flag = None;
    }
    (flag, trimmed, last_arg, None)
}

/// `getFlagNameCompletions` (completions.go:596).
fn flag_name_completions(flag: &Flag, to_complete: &str) -> Vec<String> {
    // `nonCompletableFlag`: hidden or deprecated.
    if flag.hidden {
        return Vec::new();
    }
    let desc = |name: String| {
        if flag.usage.is_empty() {
            name
        } else {
            format!("{name}\t{}", flag.usage)
        }
    };
    let mut out = Vec::new();
    let long = format!("--{}", flag.name);
    if long.starts_with(to_complete) {
        out.push(desc(long));
    }
    if let Some(c) = flag.short {
        let short = format!("-{c}");
        if short.starts_with(to_complete) {
            out.push(desc(short));
        }
    }
    out
}

/// `completeRequireFlags` (completions.go:629).
fn complete_require_flags(
    fs: &FlagSet,
    changed: &HashSet<String>,
    to_complete: &str,
) -> Vec<String> {
    fs.all()
        .filter(|f| f.required && !changed.contains(&f.id))
        .flat_map(|f| flag_name_completions(f, to_complete))
        .collect()
}

/// `Command.getCompletions` (completions.go:316). `root` must be built
/// (`Command::build`) so global arguments are propagated.
pub fn get_completions(root: &Command, args: &[String], env: &dyn CompletionEnv) -> Completions {
    let path_var = env.plugin_path();
    let (root, plugin_commands) = plugins::setup(root.clone(), args, &path_var);
    let root = &root;
    let to_complete = args.last().cloned().unwrap_or_default();
    let trimmed_args = &args[..args.len().saturating_sub(1)];

    let (path, final_args) = match find(root, trimmed_args) {
        Ok(found) => found,
        Err(_) => {
            return Completions {
                candidates: Vec::new(),
                directive: DIRECTIVE_DEFAULT,
                error: Some(format!(
                    "unable to find a command for arguments: {}",
                    go_slice(trimmed_args)
                )),
            };
        }
    };
    let final_cmd = *path.last().unwrap();

    // `DisableFlagParsing`: a plugin gets every argument and completes its own
    // flags, so only its subcommand names are added to what it answers.
    let command_path = path
        .iter()
        .map(|c| c.get_name())
        .collect::<Vec<_>>()
        .join(" ");
    if plugin_commands.contains(&command_path) {
        let flag_name = to_complete.starts_with('-') && !to_complete.contains('=');
        let mut candidates = Vec::new();
        if !flag_name && final_args.is_empty() {
            let mut subs: Vec<&Command> = subcommands(final_cmd).collect();
            subs.sort_by_key(|c| c.get_name());
            candidates.extend(
                subs.iter()
                    .filter(|c| c.get_name().starts_with(&to_complete))
                    .map(|c| match c.get_about() {
                        Some(short) => format!("{}\t{short}", c.get_name()),
                        None => c.get_name().to_string(),
                    }),
            );
        }
        let (completions, directive) =
            plugins::complete(&command_path, &final_args, &to_complete, &path_var);
        candidates.extend(completions);
        return Completions {
            candidates,
            directive,
            error: None,
        };
    }
    let fs = FlagSet::of(&path);

    // Flag-value completion has to be detected before parsing, and the flag
    // name removed, or parsing could fail on the incomplete value.
    let (flag, final_args, to_complete, flag_err) =
        check_if_flag_completion(&fs, final_cmd.get_name(), final_args, to_complete);

    // Is `--` (or non-interspersed flags) already in effect? Counted by
    // parsing once with an extra `--`.
    let mut with_dash = final_args.clone();
    with_dash.push("--".into());
    let new_arg_count = flags::parse(&fs, &with_dash).map(|p| p.args.len()).ok();

    let parsed = match flags::parse(&fs, &final_args) {
        Ok(p) => p,
        Err(e) => {
            return Completions {
                candidates: Vec::new(),
                directive: DIRECTIVE_DEFAULT,
                error: Some(format!(
                    "Error while parsing flags from args {}: {e}",
                    go_slice(&final_args)
                )),
            };
        }
    };
    let flag_completion = new_arg_count.is_none_or(|n| n <= parsed.args.len());
    if let Some(err) = flag_err {
        // A flagCompError is ignored when flag completion is off.
        if flag_completion {
            return Completions {
                candidates: Vec::new(),
                directive: DIRECTIVE_DEFAULT,
                error: Some(err.message()),
            };
        }
    }

    // `--help` / `--version` on the line: nothing more to complete.
    if fs
        .all()
        .any(|f| f.help_or_version && parsed.changed.contains(&f.id))
    {
        return Completions {
            candidates: Vec::new(),
            directive: DIRECTIVE_NO_FILE_COMP,
            error: None,
        };
    }

    let final_args = parsed.args.clone();

    if let (Some(flag), true) = (&flag, flag_completion) {
        // `BashCompFilenameExt` (`AddJsonFilenameFlag`, cmd/util/helpers.go:484).
        if flag.name == "filename" {
            return Completions {
                candidates: vec!["json".into(), "yaml".into(), "yml".into()],
                directive: DIRECTIVE_FILTER_FILE_EXT,
                error: None,
            };
        }
    }

    let mut completions: Vec<String> = Vec::new();
    let mut directive;

    if flag.is_none()
        && to_complete.starts_with('-')
        && !to_complete.contains('=')
        && flag_completion
    {
        // First the required flags, only then the regular ones.
        completions = complete_require_flags(&fs, &parsed.changed, &to_complete);
        if completions.is_empty() {
            for f in fs.inherited.iter().chain(fs.local.iter()) {
                if !parsed.changed.contains(&f.id) || f.multiple {
                    completions.extend(flag_name_completions(f, &to_complete));
                }
            }
        }
        directive = DIRECTIVE_NO_FILE_COMP;
        if completions.len() == 1 && completions[0].ends_with('=') {
            directive = DIRECTIVE_NO_SPACE;
        }
        return Completions {
            candidates: completions,
            directive,
            error: None,
        };
    }

    directive = DIRECTIVE_DEFAULT;
    if flag.is_none() {
        // A local non-persistent flag on the line rules subcommands out.
        let found_local_non_persistent = fs
            .local
            .iter()
            .any(|f| !f.persistent && parsed.changed.contains(&f.id));
        if final_args.is_empty() && !found_local_non_persistent {
            let mut subs: Vec<(String, String)> = subcommands(final_cmd)
                .filter(|s| is_available(s))
                .map(|s| {
                    (
                        s.get_name().to_string(),
                        s.get_about().map(|a| a.to_string()).unwrap_or_default(),
                    )
                })
                .collect();
            if path.len() == 1 {
                subs.push((HELP_CMD.into(), HELP_SHORT.into()));
            }
            // `Commands()` is sorted by name.
            subs.sort();
            for (name, short) in subs {
                if name.starts_with(&to_complete) {
                    completions.push(if short.is_empty() {
                        name
                    } else {
                        format!("{name}\t{short}")
                    });
                }
                directive = DIRECTIVE_NO_FILE_COMP;
            }
        }
        completions.extend(complete_require_flags(&fs, &parsed.changed, &to_complete));
    }

    // The registered completion function: the flag's, or the command's.
    let command_path: Vec<&str> = path.iter().skip(1).map(|c| c.get_name()).collect();
    let ctx = funcs::FnCtx {
        env,
        flags: &parsed.values,
    };
    let comp = match (&flag, flag_completion) {
        (Some(flag), true) => funcs::flag_completion(&command_path, &flag.name),
        _ => funcs::valid_args(&command_path),
    };
    if let Some(f) = comp {
        let (comps, d) = f.run(&ctx, &final_args, &to_complete);
        completions.extend(comps);
        directive = d;
    }

    Completions {
        candidates: completions,
        directive,
        error: None,
    }
}

/// `COBRA_COMPLETION_DESCRIPTIONS` / `<PROGRAM>_COMPLETION_DESCRIPTIONS`
/// (`getEnvConfig`, completions.go:1014): `None` when unset or not a bool.
pub fn descriptions_from_env(
    program: &str,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Option<bool> {
    let program: String = program
        .to_uppercase()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let value = getenv(&format!("{program}_COMPLETION_DESCRIPTIONS"))
        .or_else(|| getenv("COBRA_COMPLETION_DESCRIPTIONS"))?;
    match value.to_lowercase().as_str() {
        "1" | "t" | "true" => Some(true),
        "0" | "f" | "false" => Some(false),
        _ => None,
    }
}

/// The `__complete` command (completions.go:231): `args` are the words after
/// it. `descriptions` is false for `__completeNoDesc`.
pub fn run(
    root: &Command,
    args: &[String],
    env: &dyn CompletionEnv,
    descriptions: bool,
) -> Result<Output, String> {
    // `Args: MinimumNArgs(1)`.
    if args.is_empty() {
        return Err("requires at least 1 arg(s), only received 0".into());
    }
    let mut root = root.clone();
    root.build();
    let c = get_completions(&root, args, env);

    let mut out = Output::default();
    if let Some(err) = &c.error {
        // `CompErrorln` -> `CompError` -> `CompDebug`, which prefixes both.
        out.stderr.push_str(&format!("[Debug] [Error] {err}\n"));
    }
    for comp in &c.candidates {
        let mut comp = comp.as_str();
        if !descriptions {
            comp = comp.split('\t').next().unwrap_or_default();
        }
        // Only the first line, trimmed.
        let comp = comp.split('\n').next().unwrap_or_default().trim();
        out.stdout.push_str(comp);
        out.stdout.push('\n');
    }
    out.stdout.push_str(&format!(":{}\n", c.directive));
    out.stderr.push_str(&format!(
        "Completion ended with directive: {}\n",
        directive_string(c.directive)
    ));
    Ok(out)
}
