//! `kubectl options`: the flags every command inherits
//! (`kubectl/pkg/cmd/options/options.go`), printed as `flagsUsages`
//! (`pkg/util/templates/templater.go`) and `HelpFlagPrinter`
//! (`help_flags_printer.go`) do.

use std::io::Write;

use anyhow::Result;
use clap::{Arg, ArgAction, Command};

/// Global here for the parser's sake; upstream they belong to the printers of
/// single commands.
const NOT_ROOT_FLAGS: [&str; 3] = ["allow-missing-template-keys", "help", "template"];

/// The flags whose pflag type is not `string`, which `getFlagFormat` leaves
/// unquoted (`klog.Level`, klog's `moduleSpec` and a `DurationVar`).
const UNQUOTED: [&str; 3] = ["log-flush-frequency", "v", "vmodule"];

/// `offset` of help_flags_printer.go.
const OFFSET: usize = 10;

/// Print the global flags of `root`. `terminal_width` is that of stdout,
/// `None` when it is not a terminal.
pub fn execute(root: &Command, terminal_width: Option<u16>, out: &mut dyn Write) -> Result<()> {
    let mut flags: Vec<(&str, &Arg)> = root
        .get_arguments()
        .filter(|a| a.is_global_set() && !a.is_hide_set())
        .filter_map(|a| Some((a.get_long()?, a)))
        .filter(|(name, _)| !NOT_ROOT_FLAGS.contains(name))
        .collect();
    flags.sort_by_key(|(name, _)| *name);

    writeln!(out, "The following options can be passed to any command:\n")?;
    let limit = wrap_limit(terminal_width);
    for (name, arg) in flags {
        let short = arg.get_short().map_or(String::new(), |s| format!("-{s}, "));
        let default = default_value(name, arg);
        let usage = arg.get_help().map(ToString::to_string).unwrap_or_default();
        let usage = match limit {
            Some(limit) => wrap(&usage, limit - OFFSET),
            None => usage,
        };
        writeln!(
            out,
            "    {short}--{name}={default}:\n\t{}\n",
            usage.replace('\n', "\n\t")
        )?;
    }
    Ok(())
}

/// `Flag.DefValue`, quoted for a `string` flag.
fn default_value(name: &str, arg: &Arg) -> String {
    let default = arg
        .get_default_values()
        .first()
        .map(|v| v.to_string_lossy().into_owned());
    if UNQUOTED.contains(&name) {
        return default.unwrap_or_default();
    }
    match arg.get_action() {
        ArgAction::SetTrue => "false".to_string(),
        // `StringArrayVar`.
        ArgAction::Append => "[]".to_string(),
        // `NewConfigFlags`: the flag's default is the directory itself.
        _ if name == "cache-dir" => {
            let dir = crate::discovery_cache::default_cache_dir().unwrap_or_default();
            format!("'{}'", dir.display())
        }
        _ => format!("'{}'", default.unwrap_or_default()),
    }
}

/// `GetWordWrapperLimit` (`util/term/term_writer.go`). Below 80 columns the
/// limit is 0, and `p.wrapLimit-offset` wraps around to no limit at all.
fn wrap_limit(terminal_width: Option<u16>) -> Option<usize> {
    match terminal_width? {
        120.. => Some(120),
        100.. => Some(100),
        80.. => Some(80),
        _ => None,
    }
}

/// `wordwrap.WrapString` (mitchellh/go-wordwrap) for one line of words
/// separated by single spaces.
fn wrap(text: &str, limit: usize) -> String {
    let mut out = String::with_capacity(text.len());
    let mut current = 0;
    for word in text.split(' ') {
        let len = word.chars().count();
        if !out.is_empty() {
            // A word longer than the limit is never moved to a new line.
            if current + 1 + len > limit && len < limit {
                out.push('\n');
                current = 0;
            } else {
                out.push(' ');
                current += 1;
            }
        }
        out.push_str(word);
        current += len;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_at_the_width_of_the_terminal() {
        assert_eq!(wrap_limit(None), None);
        assert_eq!(wrap_limit(Some(79)), None);
        assert_eq!(wrap_limit(Some(99)), Some(80));
        assert_eq!(wrap_limit(Some(200)), Some(120));
        assert_eq!(wrap("aaa bb c", 6), "aaa bb\nc");
        assert_eq!(wrap("aaa bbb c", 6), "aaa\nbbb c");
        assert_eq!(wrap("a toolongword b", 4), "a toolongword\nb");
    }
}
