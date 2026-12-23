//! `--record`, a port of
//! `staging/src/k8s.io/cli-runtime/pkg/genericclioptions/record_flags.go`
//! (release-1.35): `RecordFlags`, `ChangeCauseRecorder` and
//! `parseCommandArguments`.

use serde_json::{json, Value};

/// `ChangeCauseAnnotation`.
pub const CHANGE_CAUSE_ANNOTATION: &str = "kubernetes.io/change-cause";

/// `Recorder`: the default is `NoopRecorder`.
#[derive(Debug, Clone, Default)]
pub struct Recorder {
    change_cause: Option<String>,
}

impl Recorder {
    /// `ChangeCauseRecorder` for `change_cause`.
    pub fn change_cause(change_cause: impl Into<String>) -> Self {
        Self {
            change_cause: Some(change_cause.into()),
        }
    }

    /// `ChangeCauseRecorder.Record`: annotate `obj` with the command, or leave
    /// it alone when not recording (`NoopRecorder`).
    pub fn record(&self, obj: &mut Value) {
        if let Some(cause) = self.change_cause.as_deref() {
            obj["metadata"]["annotations"][CHANGE_CAUSE_ANNOTATION] = cause.into();
        }
    }

    /// `MakeRecordMergePatch`: the JSON merge patch that records the command on
    /// `obj`, or `None` when not recording. Like `CreateMergePatch`, it is `{}`
    /// when the annotation already has this value.
    pub fn merge_patch(&self, obj: &Value) -> Option<Value> {
        let cause = self.change_cause.as_deref()?;
        let current = obj
            .pointer("/metadata/annotations")
            .and_then(|a| a.get(CHANGE_CAUSE_ANNOTATION))
            .and_then(Value::as_str);
        if current == Some(cause) {
            return Some(json!({}));
        }
        Some(json!({"metadata": {"annotations": {CHANGE_CAUSE_ANNOTATION: cause}}}))
    }
}

/// The flag `token` names, looked up the way pflag does on the command being
/// run (`root` must be built, so that global flags are on every subcommand).
struct Flag<'a> {
    arg: &'a clap::Arg,
}

impl Flag<'_> {
    fn name(&self) -> &str {
        self.arg
            .get_long()
            .unwrap_or_else(|| self.arg.get_id().as_str())
    }

    /// pflag's `NoOptDefVal`: the value of a flag given without one.
    fn no_opt_value(&self) -> Option<&'static str> {
        if !self.arg.get_action().takes_values() {
            return Some("true");
        }
        let optional = self.arg.get_num_args().is_some_and(|n| n.min_values() == 0);
        // `--dry-run` is the only non-boolean flag with one here.
        optional.then(|| {
            if self.name() == "dry-run" {
                "unchanged"
            } else {
                "true"
            }
        })
    }
}

/// `parseCommandArguments`: the program name, then every positional word
/// (the subcommand names included), then every flag as ` --name=value` in
/// command-line order, shorthands expanded to the long name. Empty when the
/// command line does not parse. No flag of `kubectl` is annotated
/// `classified`, so every value is recorded.
pub fn parse_command_arguments(root: &clap::Command, argv: &[String]) -> String {
    try_parse(root, argv).unwrap_or_default()
}

fn try_parse(root: &clap::Command, argv: &[String]) -> Option<String> {
    let mut root = root.clone();
    root.build();
    let mut cmd = &root;
    let mut words = argv.iter();
    let program = std::path::Path::new(words.next()?)
        .file_name()?
        .to_string_lossy()
        .into_owned();
    let mut args = String::new();
    let mut flags = String::new();
    let mut push_flag = |name: &str, value: &str| {
        flags.push_str(&format!(" --{name}={value}"));
    };
    while let Some(word) = words.next() {
        if word == "--" {
            for rest in words.by_ref() {
                args.push(' ');
                args.push_str(rest);
            }
        } else if let Some(long) = word.strip_prefix("--") {
            let (name, value) = match long.split_once('=') {
                Some((n, v)) => (n, Some(v)),
                None => (long, None),
            };
            let flag = Flag {
                arg: cmd.get_arguments().find(|a| {
                    a.get_long() == Some(name)
                        || a.get_all_aliases()
                            .is_some_and(|aliases| aliases.contains(&name))
                })?,
            };
            let value = match value.or_else(|| flag.no_opt_value()) {
                Some(v) => v,
                None => words.next()?,
            };
            push_flag(flag.name(), value);
        } else if let Some(shorthands) = word.strip_prefix('-').filter(|s| !s.is_empty()) {
            let mut rest = shorthands;
            while let Some(c) = rest.chars().next() {
                rest = &rest[c.len_utf8()..];
                let flag = Flag {
                    arg: cmd.get_arguments().find(|a| a.get_short() == Some(c))?,
                };
                if let Some(v) = rest.strip_prefix('=') {
                    push_flag(flag.name(), v);
                    break;
                }
                if let Some(v) = flag.no_opt_value() {
                    push_flag(flag.name(), v);
                } else if !rest.is_empty() {
                    push_flag(flag.name(), rest);
                    break;
                } else {
                    push_flag(flag.name(), words.next()?);
                }
            }
        } else {
            if let Some(sub) = cmd.find_subcommand(word) {
                cmd = sub;
            }
            args.push(' ');
            args.push_str(word);
        }
    }
    Some(format!("{program}{args}{flags}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{Arg, ArgAction, Command};

    fn cli() -> Command {
        Command::new("kubectl")
            .arg(
                Arg::new("namespace")
                    .short('n')
                    .long("namespace")
                    .global(true),
            )
            .subcommand(
                Command::new("patch")
                    .arg(Arg::new("args").num_args(0..))
                    .arg(Arg::new("patch").short('p').long("patch"))
                    .arg(Arg::new("local").long("local").action(ArgAction::SetTrue))
                    .arg(
                        Arg::new("dry_run")
                            .long("dry-run")
                            .num_args(0..=1)
                            .require_equals(true),
                    ),
            )
    }

    fn parse(line: &[&str]) -> String {
        let argv: Vec<String> = line.iter().map(|s| s.to_string()).collect();
        parse_command_arguments(&cli(), &argv)
    }

    #[test]
    fn words_come_first_then_flags_by_long_name() {
        assert_eq!(
            parse(&[
                "/usr/bin/kubectl",
                "-n",
                "ns",
                "patch",
                "deploy",
                "-p",
                r#"{"a":1}"#,
                "web",
                "--local",
                "--dry-run",
                "--namespace=other",
            ]),
            r#"kubectl patch deploy web --namespace=ns --patch={"a":1} --local=true --dry-run=unchanged --namespace=other"#
        );
    }

    #[test]
    fn attached_shorthand_values_and_double_dash() {
        assert_eq!(
            parse(&["kubectl", "patch", "-nns", "-p={}", "--", "-x"]),
            "kubectl patch -x --namespace=ns --patch={}"
        );
    }

    #[test]
    fn an_unknown_flag_records_nothing() {
        assert_eq!(parse(&["kubectl", "patch", "--nope"]), "");
    }

    #[test]
    fn merge_patch_of_the_annotation() {
        let obj = json!({"metadata": {"annotations": {CHANGE_CAUSE_ANNOTATION: "a"}}});
        assert_eq!(Recorder::default().merge_patch(&obj), None);
        assert_eq!(
            Recorder::change_cause("a").merge_patch(&obj),
            Some(json!({}))
        );
        assert_eq!(
            Recorder::change_cause("b").merge_patch(&obj),
            Some(json!({"metadata": {"annotations": {CHANGE_CAUSE_ANNOTATION: "b"}}}))
        );
    }
}
