//! `cli.Run`'s `cmd.SetGlobalNormalizationFunc(cliflag.WordSepNormalizeFunc)`
//! (component-base/cli/run.go:89): every Kubernetes component reads
//! `--leader_elect` as `--leader-elect`.

use clap::{Arg, Command};
use std::ffi::OsString;

/// The process arguments, as `cmd`'s flag set reads them.
pub fn args_os(cmd: &Command) -> Vec<OsString> {
    word_sep_normalize(cmd, std::env::args_os())
}

/// `WordSepNormalizeFunc` (component-base/cli/flag/flags.go) applied to the
/// name of every long flag: `_` becomes `-`. Upstream's normalizer only ever
/// sees names, so this walks the arguments as pflag parses them: the value of
/// a flag of `cmd`, and everything after `--`, stay as they are. Flags must be
/// declared with dashes.
pub fn word_sep_normalize(
    cmd: &Command,
    args: impl IntoIterator<Item = OsString>,
) -> Vec<OsString> {
    let mut cmd = cmd.clone();
    cmd.build();
    let mut flags_done = false;
    let mut is_value = false;
    args.into_iter()
        .map(|arg| {
            if flags_done || std::mem::take(&mut is_value) {
                return arg;
            }
            let Some(text) = arg.to_str() else {
                return arg;
            };
            if text == "--" {
                flags_done = true;
                return arg;
            }
            let Some(flag) = text.strip_prefix("--") else {
                is_value = short_takes_next(&cmd, text);
                return arg;
            };
            let (name, value) = match flag.split_once('=') {
                Some((name, value)) => (name, Some(value)),
                None => (flag, None),
            };
            let name = name.replace('_', "-");
            match value {
                Some(value) => format!("--{name}={value}").into(),
                None => {
                    let same = |long: &str| long.replace('_', "-") == name;
                    is_value = cmd.get_arguments().any(|a| {
                        takes_next(a)
                            && (a.get_long().is_some_and(same)
                                || a.get_all_aliases()
                                    .is_some_and(|al| al.into_iter().any(same)))
                    });
                    format!("--{name}").into()
                }
            }
        })
        .collect()
}

/// Whether `arg`, given without `=`, consumes the next argument.
fn takes_next(arg: &Arg) -> bool {
    arg.get_action().takes_values()
        && !arg.is_require_equals_set()
        && arg.get_num_args().is_none_or(|n| n.min_values() > 0)
}

/// The same for a lone `-x`.
fn short_takes_next(cmd: &Command, text: &str) -> bool {
    let mut chars = text.chars();
    let (Some('-'), Some(short), None) = (chars.next(), chars.next(), chars.next()) else {
        return false;
    };
    cmd.get_arguments()
        .any(|a| a.get_short() == Some(short) && takes_next(a))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::ArgAction;

    fn normalize(args: &[&str]) -> Vec<OsString> {
        let cmd = Command::new("c")
            .arg(
                Arg::new("leader-elect")
                    .long("leader-elect")
                    .require_equals(true),
            )
            .arg(Arg::new("hostname-override").long("hostname-override"))
            .arg(
                Arg::new("master")
                    .long("api-server-url")
                    .alias("master")
                    .alias("old_master"),
            )
            .arg(
                Arg::new("cleanup")
                    .long("cleanup")
                    .action(ArgAction::SetTrue),
            )
            .arg(Arg::new("v").short('v'));
        word_sep_normalize(&cmd, args.iter().map(OsString::from))
    }

    #[test]
    fn underscores_in_flag_names_become_dashes() {
        assert_eq!(
            normalize(&[
                "kube_proxy",
                "--leader_elect=true",
                "--hostname_override",
                "node_1"
            ]),
            [
                "kube_proxy",
                "--leader-elect=true",
                "--hostname-override",
                "node_1"
            ]
        );
        // A bool flag and a `require_equals` one consume nothing.
        assert_eq!(
            normalize(&[
                "c",
                "--cleanup",
                "--leader_elect",
                "--hostname_override=a_b"
            ]),
            [
                "c",
                "--cleanup",
                "--leader-elect",
                "--hostname-override=a_b"
            ]
        );
    }

    /// pflag hands a value-taking flag the next argument whatever it looks
    /// like; it is never a flag name.
    #[test]
    fn a_flags_value_is_not_rewritten() {
        for flag in ["--hostname-override", "--master", "--old-master", "-v"] {
            let args = ["c", flag, "--some_value"];
            assert_eq!(normalize(&args), args);
        }
        assert_eq!(
            normalize(&["c", "--hostname_override", "--a_b", "--cleanup"]),
            ["c", "--hostname-override", "--a_b", "--cleanup"]
        );
    }

    #[test]
    fn operands_and_equals_values_are_untouched() {
        let args = ["c", "--feature-gates=A_b=true", "a_b", "--", "--not_a_flag"];
        assert_eq!(normalize(&args), args);
    }
}
