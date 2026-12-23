//! Completion of plugin commands: port of
//! `staging/src/k8s.io/kubectl/pkg/cmd/plugin/plugin_completion.go`
//! (`SetupPluginCompletion`, `registerPluginCommands`, `pluginCompletion`).

use std::collections::HashSet;
use std::process::{Command as Process, Stdio};

use clap::Command;

use super::{find_next, subcommands, DIRECTIVE_DEFAULT, HELP_CMD};
use crate::commands::plugin::PluginListOptions;
use crate::plugin_handler::DefaultPluginHandler;

/// `SetupPluginCompletion`: add a command for each plugin on `path_var` when
/// the line being completed could name one. Returns the tree and the command
/// paths that are plugins.
pub(super) fn setup(root: Command, args: &[String], path_var: &str) -> (Command, HashSet<String>) {
    let mut plugins = HashSet::new();
    let Some(first) = args.first() else {
        return (root, plugins);
    };
    // Plugins are not supported if the first argument is a flag.
    if first.starts_with('-') {
        return (root, plugins);
    }
    let mut root = root;
    if args.len() > 1 {
        if first == HELP_CMD || subcommands(&root).any(|c| c.get_name() == first) {
            return (root, plugins);
        }
        // Possibly a plugin: the global flags are not supported with plugins,
        // so drop them (`kubectl.ResetFlags()`) before adding the commands.
        let commands: Vec<Command> = root.get_subcommands().cloned().collect();
        root = Command::new("kubectl").subcommands(commands);
    }
    let options = PluginListOptions::new(true, path_var);
    let found = options
        .list_plugins(&mut std::io::sink())
        .unwrap_or_default();
    for plugin in found {
        let name = plugin.rsplit('/').next().unwrap_or(&plugin);
        // Underscores in the filename are replaced with dashes.
        let words: Vec<String> = name
            .split('-')
            .skip(1)
            .map(|w| w.replace('_', "-"))
            .filter(|w| !w.is_empty())
            .collect();
        // cobra's own help command.
        if words.first().is_some_and(|w| w == HELP_CMD) {
            continue;
        }
        root = add(root, &words, "kubectl", &mut plugins);
    }
    (root, plugins)
}

/// `registerPluginCommands` with `list`: descend into the commands that
/// exist, then chain a command for each remaining word.
fn add(cmd: Command, words: &[String], path: &str, plugins: &mut HashSet<String>) -> Command {
    let Some((word, rest)) = words.split_first() else {
        return cmd;
    };
    if let Some(name) = find_next(&cmd, word).map(|c| c.get_name().to_string()) {
        let path = format!("{path} {name}");
        return cmd.mut_subcommand(name, |sub| add(sub, rest, &path, plugins));
    }
    let path = format!("{path} {word}");
    plugins.insert(path.clone());
    let plugin = Command::new(word.clone()).about(format!(
        "The command {word} is a plugin installed by the user"
    ));
    cmd.subcommand(add(plugin, rest, &path, plugins))
}

/// `pluginCompletion`: ask the `kubectl_complete-<plugin>` executable.
pub(super) fn complete(
    command_path: &str,
    args: &[String],
    to_complete: &str,
    path_var: &str,
) -> (Vec<String>, u32) {
    // "kubectl get-all" is the plugin "kubectl-get_all", whose completion
    // executable is "kubectl_complete-get_all".
    let plugin_name = command_path.replace('-', "_").replace(' ', "-");
    let name = plugin_name
        .split_once('-')
        .map_or(plugin_name.as_str(), |(_, name)| name);
    let Some(executable) =
        DefaultPluginHandler::new(&["kubectl_complete"]).lookup_in(name, path_var)
    else {
        return (Vec::new(), DIRECTIVE_DEFAULT);
    };
    // `getPluginCompletions`.
    let output = Process::new(executable)
        .args(args)
        .arg(to_complete)
        .stdin(Stdio::inherit())
        .stderr(Stdio::inherit())
        .output();
    let mut directive = DIRECTIVE_DEFAULT;
    let mut completions: Vec<String> = match output {
        Ok(out) if out.status.success() => String::from_utf8_lossy(&out.stdout)
            .split('\n')
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => return (Vec::new(), directive),
    };
    // A last line of the form `:<integer>` is the ShellCompDirective.
    if let Some(value) = completions
        .last()
        .and_then(|line| line.strip_prefix(':'))
        .and_then(|n| n.parse().ok())
    {
        directive = value;
        completions.pop();
    }
    (completions, directive)
}
