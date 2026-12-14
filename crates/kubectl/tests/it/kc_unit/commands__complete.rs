//! `__complete` protocol (cobra completions.go) and kubectl's completion
//! functions (kubectl/pkg/util/completion).

use clap::{Arg, ArgAction, Command};
use kubernetes_rs_kubectl::commands::complete::funcs::{CompletionEnv, FlagValues};
use kubernetes_rs_kubectl::commands::complete::*;

struct Fake;

impl CompletionEnv for Fake {
    fn api_resources(&self, _: &FlagValues) -> Vec<String> {
        vec!["pods".into(), "services".into(), "deployments.apps".into()]
    }
    fn object_names(&self, f: &FlagValues, resource: &str, ns: Option<&str>) -> Vec<String> {
        let ns = ns
            .map(String::from)
            .or_else(|| f.get("namespace").cloned())
            .unwrap_or_else(|| "default".into());
        match (resource, ns.as_str()) {
            ("pod" | "pods", "default") => vec!["web-1".into(), "web-2".into(), "db-1".into()],
            ("pod" | "pods", "kube-system") => vec!["coredns-1".into()],
            ("namespace", _) => vec!["default".into(), "kube-system".into()],
            ("node", _) => vec!["node-1".into()],
            ("deployment" | "deployments", _) => vec!["web".into(), "db".into()],
            _ => vec![],
        }
    }
    fn containers(&self, _: &FlagValues, pod: &str) -> Vec<String> {
        if pod == "web-1" {
            vec!["init".into(), "app".into(), "sidecar".into()]
        } else {
            vec![]
        }
    }
    fn pod_ports(&self, _: &FlagValues, pod: &str) -> Vec<String> {
        if pod == "web-1" {
            vec!["8080".into(), "9090".into()]
        } else {
            vec![]
        }
    }
    fn service_ports(&self, _: &FlagValues, svc: &str) -> Vec<String> {
        if svc == "web" {
            vec!["80".into()]
        } else {
            vec![]
        }
    }
    fn pod_for_resource(&self, _: &FlagValues, r: &str) -> Option<String> {
        (r == "deployment/web").then(|| "web-1".to_string())
    }
    fn contexts(&self, _: &FlagValues) -> Vec<String> {
        vec!["dev".into(), "prod".into()]
    }
    fn clusters(&self, _: &FlagValues) -> Vec<String> {
        vec!["c1".into()]
    }
    fn users(&self, _: &FlagValues) -> Vec<String> {
        vec!["admin".into()]
    }
}

fn root() -> Command {
    Command::new("kubectl")
        .arg(
            Arg::new("namespace")
                .long("namespace")
                .short('n')
                .global(true)
                .help("If present, the namespace scope for this CLI request")
                .action(ArgAction::Set),
        )
        .arg(
            Arg::new("context")
                .long("context")
                .global(true)
                .action(ArgAction::Set),
        )
        .arg(
            // kubectl's `-v, --v`: cobra's `findFlag` looks a one-letter name
            // up as a shorthand, so the shorthand has to exist.
            Arg::new("v")
                .long("v")
                .short('v')
                .global(true)
                .num_args(0..=1)
                .require_equals(true)
                .default_missing_value("true")
                .action(ArgAction::Set),
        )
        .subcommand(
            Command::new("get")
                .about("Display one or many resources")
                .arg(
                    Arg::new("o")
                        .long("output")
                        .short('o')
                        .help("Output format")
                        .action(ArgAction::Set),
                )
                .arg(
                    Arg::new("w")
                        .long("watch")
                        .short('w')
                        .action(ArgAction::SetTrue),
                )
                .arg(
                    Arg::new("l")
                        .long("selector")
                        .short('l')
                        .action(ArgAction::Set),
                )
                .arg(Arg::new("res").num_args(0..)),
        )
        .subcommand(Command::new("describe").about("Show details"))
        .subcommand(Command::new("delete").about("Delete resources"))
        .subcommand(Command::new("version").about("Print the version"))
        .subcommand(Command::new("secret").hide(true))
        .subcommand(Command::new("logs").about("Print the logs"))
        .subcommand(
            Command::new("exec").about("Execute a command").arg(
                Arg::new("container")
                    .long("container")
                    .short('c')
                    .action(ArgAction::Set),
            ),
        )
        .subcommand(Command::new("cp").about("Copy files"))
        .subcommand(Command::new("port-forward").about("Forward ports"))
        .subcommand(
            Command::new("apply")
                .about("Apply a configuration")
                .arg(
                    Arg::new("f")
                        .long("filename")
                        .short('f')
                        .action(ArgAction::Append),
                )
                .subcommand(Command::new("view-last-applied")),
        )
        .subcommand(
            Command::new("config")
                .about("Modify kubeconfig files")
                .subcommand(Command::new("use-context"))
                .subcommand(Command::new("view")),
        )
        .subcommand(Command::new("rollout").subcommand(Command::new("status")))
}

fn w(s: &[&str]) -> Vec<String> {
    s.iter().map(|x| x.to_string()).collect()
}

fn comp(words: &[&str]) -> Completions {
    let mut r = root();
    r.build();
    get_completions(&r, &w(words), &Fake)
}

fn names(c: &Completions) -> Vec<&str> {
    c.candidates
        .iter()
        .map(|x| x.split('\t').next().unwrap())
        .collect()
}

#[test]
fn directive_strings_match_cobra() {
    assert_eq!(directive_string(0), "ShellCompDirectiveDefault");
    assert_eq!(directive_string(4), "ShellCompDirectiveNoFileComp");
    assert_eq!(
        directive_string(6),
        "ShellCompDirectiveNoSpace, ShellCompDirectiveNoFileComp"
    );
    assert_eq!(directive_string(32), "ShellCompDirectiveKeepOrder");
    assert_eq!(
        directive_string(64),
        "ERROR: unexpected ShellCompDirective value: 64"
    );
}

#[test]
fn run_prints_candidates_directive_and_stderr_diagnostic() {
    let out = run(&root(), &w(&["g"]), &Fake, true).unwrap();
    assert_eq!(out.stdout, "get\tDisplay one or many resources\n:4\n");
    assert_eq!(
        out.stderr,
        "Completion ended with directive: ShellCompDirectiveNoFileComp\n"
    );
    let out = run(&root(), &w(&["g"]), &Fake, false).unwrap();
    assert_eq!(out.stdout, "get\n:4\n");
}

#[test]
fn run_requires_an_argument() {
    assert!(run(&root(), &[], &Fake, true).is_err());
}

#[test]
fn subcommands_hide_hidden_and_offer_help() {
    let c = comp(&[""]);
    let n = names(&c);
    assert!(!n.contains(&"secret"));
    assert!(n.contains(&"help"));
    assert!(n.contains(&"config"));
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
    assert!(c
        .candidates
        .contains(&"help\tHelp about any command".to_string()));
}

#[test]
fn nested_subcommands() {
    assert_eq!(names(&comp(&["config", "u"])), vec!["use-context"]);
}

#[test]
fn flag_value_is_not_a_positional() {
    // `--namespace default get po`: `default` is the flag's value, `get` the
    // command. Names come from the `default` namespace.
    let c = comp(&["--namespace", "default", "get", "po"]);
    assert_eq!(names(&c), vec!["pods"]);
    let c = comp(&["--namespace", "kube-system", "logs", ""]);
    assert!(names(&c).contains(&"coredns-1"));
    assert!(!names(&c).contains(&"web-1"));
    // `--namespace=kube-system` and `-n kube-system` the same.
    let c = comp(&["-n", "kube-system", "logs", ""]);
    assert!(names(&c).contains(&"coredns-1"));
    let c = comp(&["--namespace=kube-system", "logs", ""]);
    assert!(names(&c).contains(&"coredns-1"));
}

#[test]
fn boolean_flag_does_not_swallow_the_next_word() {
    let c = comp(&["get", "-w", "po"]);
    assert_eq!(names(&c), vec!["pods"]);
    // `--v` takes an optional value only with `=`.
    let c = comp(&["--v", "get", "po"]);
    assert_eq!(names(&c), vec!["pods"]);
}

#[test]
fn flag_names_long_and_short_with_hidden_skipped() {
    let c = comp(&["get", "--"]);
    assert!(c.candidates.iter().any(|x| x.starts_with("--output\t")));
    assert!(c.candidates.iter().any(|x| x.starts_with("--namespace\t")));
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
    // `-` offers the shorthands too.
    let c = comp(&["get", "-"]);
    assert!(c.candidates.iter().any(|x| x.starts_with("-o\t")));
    assert!(c.candidates.iter().any(|x| x.starts_with("--output\t")));
}

#[test]
fn flags_already_given_are_not_offered_again_unless_repeatable() {
    let c = comp(&["get", "--output", "json", "--"]);
    assert!(!names(&c).contains(&"--output"));
    let c = comp(&["apply", "-f", "a.yaml", "--"]);
    assert!(names(&c).contains(&"--filename"));
}

#[test]
fn flag_value_completion() {
    let c = comp(&["get", "--output", ""]);
    assert!(names(&c).contains(&"json"));
    assert!(names(&c).contains(&"yaml"));
    assert!(names(&c).contains(&"jsonpath"));
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
    let c = comp(&["get", "-o", "js"]);
    assert_eq!(
        names(&c),
        vec!["json", "jsonpath", "jsonpath-as-json", "jsonpath-file"]
    );
    let c = comp(&["get", "--output=y"]);
    assert_eq!(names(&c), vec!["yaml"]);
    // The shorthand with `=`.
    let c = comp(&["get", "-o=n"]);
    assert_eq!(names(&c), vec!["name"]);
}

#[test]
fn global_flag_value_completion() {
    assert_eq!(
        names(&comp(&["get", "--namespace", "kube"])),
        vec!["kube-system"]
    );
    assert_eq!(names(&comp(&["--context", "p"])), vec!["prod"]);
    assert_eq!(
        names(&comp(&["get", "-n", ""])),
        vec!["default", "kube-system"]
    );
}

#[test]
fn filename_flag_filters_extensions() {
    let c = comp(&["apply", "-f", ""]);
    assert_eq!(c.candidates, vec!["json", "yaml", "yml"]);
    assert_eq!(c.directive, DIRECTIVE_FILTER_FILE_EXT);
}

#[test]
fn unsupported_flag_is_an_error_with_default_directive() {
    // The flag is on the line: the parse fails first.
    let c = comp(&["get", "--nope", ""]);
    assert!(c.candidates.is_empty());
    assert_eq!(c.directive, DIRECTIVE_DEFAULT);
    assert!(c.error.unwrap().contains("unknown flag: --nope"));
    // Being completed: `checkIfFlagCompletion` reports it.
    let c = comp(&["get", "--nope="]);
    assert_eq!(c.directive, DIRECTIVE_DEFAULT);
    assert_eq!(
        c.error.unwrap(),
        "Subcommand 'get' does not support flag 'nope'"
    );
}

#[test]
fn unknown_command_reports_to_stderr() {
    let out = run(&root(), &w(&["bogus", ""]), &Fake, true).unwrap();
    assert_eq!(out.stdout, ":0\n");
    assert!(out
        .stderr
        .contains("[Debug] [Error] unable to find a command for arguments: [bogus]"));
    assert!(out
        .stderr
        .ends_with("Completion ended with directive: ShellCompDirectiveDefault\n"));
}

#[test]
fn help_flag_stops_completion() {
    let c = comp(&["get", "--help", ""]);
    assert!(c.candidates.is_empty());
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
}

#[test]
fn resource_types_then_names_for_get() {
    let c = comp(&["get", "p"]);
    assert_eq!(names(&c), vec!["pods"]);
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
    // second word: names of the type given first.
    let c = comp(&["get", "pods", "web"]);
    assert_eq!(names(&c), vec!["web-1", "web-2"]);
    // already given names are removed.
    let c = comp(&["get", "pods", "web-1", "web"]);
    assert_eq!(names(&c), vec!["web-2"]);
    // comma list: the last element completes.
    let c = comp(&["get", "pods,se"]);
    assert_eq!(names(&c), vec!["pods,services"]);
}

#[test]
fn type_slash_name_form() {
    let c = comp(&["get", "pods/web"]);
    assert_eq!(names(&c), vec!["pods/web-1", "pods/web-2"]);
    // After a `<type>/<name>` the next word is a type again, with a `/`.
    let c = comp(&["get", "pods/web-1", "se"]);
    assert_eq!(names(&c), vec!["services/"]);
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP | DIRECTIVE_NO_SPACE);
}

#[test]
fn commands_without_a_registered_function_offer_no_resources() {
    // `version` registers nothing: the shell falls back to files.
    let c = comp(&["version", ""]);
    assert!(c.candidates.is_empty());
    assert_eq!(c.directive, DIRECTIVE_DEFAULT);
}

#[test]
fn rollout_status_is_limited_to_workload_types_without_repeat() {
    let c = comp(&["rollout", "status", ""]);
    assert_eq!(names(&c), vec!["deployment", "daemonset", "statefulset"]);
    let c = comp(&["rollout", "status", "deployment", ""]);
    assert_eq!(names(&c), vec!["web", "db"]);
    // NoRepeat: nothing after the name.
    let c = comp(&["rollout", "status", "deployment", "web", ""]);
    assert!(c.candidates.is_empty());
}

#[test]
fn logs_complete_pod_then_container() {
    let c = comp(&["logs", "w"]);
    assert_eq!(names(&c), vec!["web-1", "web-2"]);
    let c = comp(&["logs", "web-1", ""]);
    assert_eq!(names(&c), vec!["init", "app", "sidecar"]);
    // `<type>/<name>` is converted to a pod first.
    let c = comp(&["logs", "deployment/web", "a"]);
    assert_eq!(names(&c), vec!["app"]);
    // A resource with pods offers `<type>/` with no space.
    let c = comp(&["logs", "dep"]);
    assert_eq!(names(&c), vec!["deployments/"]);
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP | DIRECTIVE_NO_SPACE);
}

// cp/cp.go:103-170: NoSpace directive, and "./" "/" hints on empty input.
#[test]
fn cp_returns_no_space_and_path_hints_on_empty_input() {
    let c = comp(&["cp", ""]);
    assert_eq!(c.directive, 2);
    let n = names(&c);
    assert!(n.contains(&"./") && n.contains(&"/"));
    assert!(n.contains(&"web-1:") && n.contains(&"default/"));
}

#[test]
fn exec_completes_only_the_first_argument() {
    assert_eq!(names(&comp(&["exec", "db"])), vec!["db-1"]);
    assert!(comp(&["exec", "db-1", ""]).candidates.is_empty());
}

#[test]
fn exec_container_flag_completes_the_containers_of_the_pod() {
    let c = comp(&["exec", "web-1", "--container", "s"]);
    assert_eq!(names(&c), vec!["sidecar"]);
    assert_eq!(c.directive, DIRECTIVE_NO_FILE_COMP);
    // No pod yet: nothing to offer.
    assert!(comp(&["exec", "--container", ""]).candidates.is_empty());
}

#[test]
fn port_forward_ports() {
    let c = comp(&["port-forward", "web-1", ""]);
    assert_eq!(names(&c), vec!["8080:8080", "9090:9090"]);
    let c = comp(&["port-forward", "web-1", "80:"]);
    assert_eq!(names(&c), vec!["80:8080", "80:9090"]);
    let c = comp(&["port-forward", "services/web", ""]);
    assert_eq!(names(&c), vec!["80:80"]);
}

#[test]
fn config_use_context_completes_contexts_once() {
    assert_eq!(
        names(&comp(&["config", "use-context", ""])),
        vec!["dev", "prod"]
    );
    assert!(comp(&["config", "use-context", "dev", ""])
        .candidates
        .is_empty());
}

#[test]
fn descriptions_env_switch() {
    let env = |m: &[(&str, &str)]| {
        let m: std::collections::HashMap<String, String> = m
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k: &str| m.get(k).cloned()
    };
    assert_eq!(descriptions_from_env("kubectl", &env(&[])), None);
    assert_eq!(
        descriptions_from_env(
            "kubectl",
            &env(&[("KUBECTL_COMPLETION_DESCRIPTIONS", "false")])
        ),
        Some(false)
    );
    assert_eq!(
        descriptions_from_env("kubectl", &env(&[("COBRA_COMPLETION_DESCRIPTIONS", "1")])),
        Some(true)
    );
    assert_eq!(
        descriptions_from_env(
            "kubectl",
            &env(&[("KUBECTL_COMPLETION_DESCRIPTIONS", "maybe")])
        ),
        None
    );
}
