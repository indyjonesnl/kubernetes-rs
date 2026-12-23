//! `kubectl plugin list`: port of
//! `staging/src/k8s.io/kubectl/pkg/cmd/plugin/plugin.go` (`PluginListOptions`,
//! `CommandOverrideVerifier`).

use std::collections::{HashMap, HashSet};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use crate::plugin_handler::VALID_PLUGIN_FILENAME_PREFIXES;

/// `PluginListOptions`.
pub struct PluginListOptions {
    pub name_only: bool,
    /// `filepath.SplitList(os.Getenv("PATH"))`.
    pub plugin_paths: Vec<String>,
}

impl PluginListOptions {
    /// `Complete`.
    pub fn new(name_only: bool, path_var: &str) -> Self {
        let plugin_paths = if path_var.is_empty() {
            Vec::new()
        } else {
            path_var.split(':').map(str::to_owned).collect()
        };
        Self {
            name_only,
            plugin_paths,
        }
    }

    /// `ListPlugins`: every non-directory with a plugin prefix, in PATH order.
    pub fn list_plugins(&self, err: &mut dyn Write) -> io::Result<Vec<String>> {
        let mut plugins = Vec::new();
        let mut seen = HashSet::new();
        for dir in &self.plugin_paths {
            // `uniquePathsList`, then blank entries are skipped.
            if !seen.insert(dir) || dir.trim().is_empty() {
                continue;
            }
            let entries =
                std::fs::read_dir(dir).and_then(|entries| entries.collect::<io::Result<Vec<_>>>());
            let mut entries = match entries {
                Ok(entries) => entries,
                Err(e) => {
                    let op = if e.kind() == ErrorKind::NotADirectory {
                        "readdirent"
                    } else {
                        "open"
                    };
                    writeln!(
                        err,
                        "Unable to read directory {dir:?} from your PATH: {op} {dir}: {}. Skipping...",
                        go_io_error(&e)
                    )?;
                    continue;
                }
            };
            // `os.ReadDir` returns the entries sorted by name.
            entries.sort_by_key(std::fs::DirEntry::file_name);
            for entry in entries {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    continue;
                }
                let name = entry.file_name();
                if !has_valid_prefix(&name.to_string_lossy()) {
                    continue;
                }
                plugins.push(Path::new(dir).join(name).to_string_lossy().into_owned());
            }
        }
        Ok(plugins)
    }

    /// `Run`. `root` is the command tree that `CommandOverrideVerifier`
    /// searches. The error is the text upstream returns, one line per problem.
    pub fn run(
        &self,
        root: &clap::Command,
        out: &mut dyn Write,
        err: &mut dyn Write,
    ) -> Result<(), String> {
        let io_err = |e: io::Error| format!("error: {e}\n");
        let plugins = self.list_plugins(err).map_err(io_err)?;
        let mut errors = Vec::new();
        if plugins.is_empty() {
            errors.push("error: unable to find any kubectl plugins in your PATH".to_string());
        } else {
            writeln!(out, "The following compatible plugins are available:\n").map_err(io_err)?;
        }

        let mut verifier = CommandOverrideVerifier {
            root,
            seen_plugins: HashMap::new(),
        };
        let mut warnings = 0;
        for path in &plugins {
            let bin_name = path.rsplit('/').next().unwrap_or(path);
            let shown = if self.name_only { bin_name } else { path };
            writeln!(out, "{shown}").map_err(io_err)?;
            for problem in verifier.verify(path) {
                writeln!(err, "  - {problem}").map_err(io_err)?;
                warnings += 1;
            }
        }
        match warnings {
            0 => {}
            1 => errors.push("error: one plugin warning was found".to_string()),
            n => errors.push(format!("error: {n} plugin warnings were found")),
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.iter().map(|e| format!("{e}\n")).collect())
        }
    }
}

/// `CommandOverrideVerifier`.
struct CommandOverrideVerifier<'a> {
    root: &'a clap::Command,
    seen_plugins: HashMap<String, String>,
}

impl CommandOverrideVerifier<'_> {
    /// `Verify`: not executable, shadowed by an earlier plugin of the same
    /// name, or shadowing a built-in command.
    fn verify(&mut self, path: &str) -> Vec<String> {
        let bin_name = path.rsplit('/').next().unwrap_or(path);
        let mut problems = Vec::new();
        match std::fs::metadata(path) {
            Ok(m) if !m.is_dir() && m.permissions().mode() & 0o111 != 0 => {}
            Ok(_) => problems.push(format!(
                "warning: {path} identified as a kubectl plugin, but it is not executable"
            )),
            Err(e) => problems.push(format!(
                "error: unable to identify {path} as an executable file: stat {path}: {}",
                go_io_error(&e)
            )),
        }
        match self.seen_plugins.get(bin_name) {
            Some(existing) => problems.push(format!(
                "warning: {path} is overshadowed by a similarly named plugin: {existing}"
            )),
            None => {
                self.seen_plugins
                    .insert(bin_name.to_owned(), path.to_owned());
            }
        }
        if let Some(command) = self.find_command(bin_name) {
            problems.push(format!(
                "warning: {bin_name} overwrites existing command: {command:?}"
            ));
        }
        problems
    }

    /// `root.Find(cmdPath)`: the deepest command reached by the words of the
    /// binary name, or nothing when the first word is not a command (cobra's
    /// `legacyArgs` "unknown command" at the root).
    fn find_command(&self, bin_name: &str) -> Option<String> {
        // cobra's `stripFlags` (command.go:674) drops empty words, so
        // `kubectl--get` finds `get`.
        let words: Vec<&str> = bin_name
            .split('-')
            .skip(1)
            .filter(|w| !w.is_empty())
            .collect();
        let mut command = self.root;
        let mut command_path = "kubectl".to_string();
        for (i, word) in words.iter().enumerate() {
            match command.find_subcommand(word) {
                Some(sub) => {
                    command = sub;
                    command_path = format!("{command_path} {}", sub.get_name());
                }
                // cobra adds `help` to the root when it executes.
                None if i == 0 && *word == "help" => return Some("kubectl help".to_string()),
                None if i == 0 => return None,
                None => break,
            }
        }
        Some(command_path)
    }
}

fn has_valid_prefix(name: &str) -> bool {
    VALID_PLUGIN_FILENAME_PREFIXES.iter().any(|prefix| {
        name.strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('-'))
    })
}

/// Go's `syscall.Errno` text: the OS message in lower case, without Rust's
/// `(os error N)` suffix.
fn go_io_error(e: &io::Error) -> String {
    let text = e.to_string();
    let text = text.split(" (os error").next().unwrap_or_default();
    let mut chars = text.chars();
    chars
        .next()
        .map(|c| c.to_lowercase().chain(chars).collect())
        .unwrap_or_default()
}
