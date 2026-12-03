//! `__complete` protocol (cobra completions.go).

use clap::{Arg, ArgAction, Command};
use kubernetes_rs_kubectl::commands::complete::*;

fn root() -> Command {
    Command::new("kubectl")
        .arg(
            Arg::new("ns")
                .long("namespace")
                .global(true)
                .help("the namespace")
                .action(ArgAction::Set),
        )
        .subcommand(
            Command::new("get").about("Display resources").arg(
                Arg::new("o")
                    .long("output")
                    .help("format")
                    .action(ArgAction::Set),
            ),
        )
        .subcommand(Command::new("delete").about("Delete resources"))
        .subcommand(Command::new("version").about("Print version"))
        .subcommand(Command::new("secret").hide(true))
        .subcommand(
            Command::new("config")
                .subcommand(Command::new("view"))
                .subcommand(Command::new("use-context")),
        )
}

fn w(s: &[&str]) -> Vec<String> {
    s.iter().map(|x| x.to_string()).collect()
}

fn rt() -> Vec<String> {
    vec!["pods".into(), "po".into(), "services".into()]
}

#[test]
fn completes_subcommands_with_descriptions_and_hides_hidden() {
    let (c, d) = complete(&root(), &w(&["g"]), &rt);
    assert_eq!(c, vec!["get\tDisplay resources"]);
    assert_eq!(d, DIRECTIVE_NO_FILE_COMP);
    let (c, _) = complete(&root(), &w(&[""]), &rt);
    assert!(!c.iter().any(|x| x.starts_with("secret")));
    assert!(c.iter().any(|x| x.starts_with("config")));
}

#[test]
fn completes_nested_subcommands() {
    let (c, _) = complete(&root(), &w(&["config", "u"]), &rt);
    assert_eq!(c, vec!["use-context"]);
}

#[test]
fn completes_long_flags_including_global_ones() {
    let (c, d) = complete(&root(), &w(&["get", "--"]), &rt);
    assert_eq!(c, vec!["--namespace\tthe namespace", "--output\tformat"]);
    assert_eq!(d, DIRECTIVE_NO_FILE_COMP);
    let (c, _) = complete(&root(), &w(&["get", "--o"]), &rt);
    assert_eq!(c, vec!["--output\tformat"]);
}

#[test]
fn completes_resource_types_for_get_only_for_the_first_argument() {
    let (c, d) = complete(&root(), &w(&["get", "p"]), &rt);
    assert_eq!(c, vec!["po", "pods"]);
    assert_eq!(d, DIRECTIVE_NO_FILE_COMP);
    // second positional: nothing to offer, shell falls back to files
    let (c, d) = complete(&root(), &w(&["get", "pods", ""]), &rt);
    assert!(c.is_empty());
    assert_eq!(d, DIRECTIVE_DEFAULT);
    // `delete` is in the list too; `version` is not
    assert!(!complete(&root(), &w(&["delete", ""]), &rt).0.is_empty());
    assert!(complete(&root(), &w(&["version", ""]), &rt).0.is_empty());
}

#[test]
fn render_ends_with_directive() {
    assert_eq!(render(&["a".into(), "b".into()], 4), "a\nb\n:4\n");
    assert_eq!(render(&[], 0), ":0\n");
}
