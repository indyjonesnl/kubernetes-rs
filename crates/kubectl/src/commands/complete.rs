//! `kubectl __complete`: the shell-completion protocol of cobra.
//!
//! Port of cobra's `__complete` command (`vendor/github.com/spf13/cobra/completions.go`:
//! `getCompletions`, `ShellCompDirective*`) as used by kubectl's generated
//! completion scripts: the words after `__complete` are the command line, the
//! last one being the word to complete (possibly empty). Output is one
//! candidate per line (`name\tdescription`) followed by `:<directive>`.
//!
//! This slice completes subcommands and long flags from the clap definition,
//! and resource types for the commands that take one (cobra's
//! `ValidArgsFunction` for `get`/`describe`/... in
//! `kubectl/pkg/util/completion/completion.go: ResourceTypeAndNameCompletionFunc`
//! lists API resources from discovery). Flag values, resource names and the
//! script generators (`kubectl completion`) are not ported yet.

use clap::Command;

/// `ShellCompDirectiveNoFileComp`.
pub const DIRECTIVE_NO_FILE_COMP: u32 = 4;
/// `ShellCompDirectiveDefault`: the shell falls back to file completion.
pub const DIRECTIVE_DEFAULT: u32 = 0;

/// Commands whose first positional argument is a resource type.
const RESOURCE_TYPE_COMMANDS: &[&str] = &[
    "get",
    "describe",
    "delete",
    "edit",
    "label",
    "annotate",
    "patch",
    "scale",
    "explain",
    "wait",
    "expose",
    "autoscale",
    "logs",
    "events",
    "top",
];

fn desc(about: Option<String>) -> String {
    about
        .map(|a| format!("\t{}", a.lines().next().unwrap_or_default()))
        .unwrap_or_default()
}

/// Complete `words` (the last one is the word being completed) against
/// `root`. `resource_types` is consulted lazily, only when one is needed.
pub fn complete(
    root: &Command,
    words: &[String],
    resource_types: &dyn Fn() -> Vec<String>,
) -> (Vec<String>, u32) {
    let (to_complete, before) = match words.split_last() {
        Some((last, rest)) => (last.as_str(), rest),
        None => ("", &[][..]),
    };
    // Walk subcommands, skipping flags (and treating `--flag=value` as one word).
    let mut cur = root;
    let mut positional = 0usize;
    for w in before {
        if w.starts_with('-') {
            continue;
        }
        match cur.find_subcommand(w) {
            Some(sub) if positional == 0 => cur = sub,
            _ => positional += 1,
        }
    }
    if let Some(flag_prefix) = to_complete.strip_prefix("--") {
        let mut out: Vec<String> = cur
            .get_arguments()
            .chain(root.get_arguments().filter(|a| a.is_global_set()))
            .filter_map(|a| {
                let long = a.get_long()?;
                long.starts_with(flag_prefix)
                    .then(|| format!("--{long}{}", desc(a.get_help().map(|h| h.to_string()))))
            })
            .collect();
        out.sort();
        out.dedup();
        return (out, DIRECTIVE_NO_FILE_COMP);
    }
    if to_complete.starts_with('-') {
        return (Vec::new(), DIRECTIVE_NO_FILE_COMP);
    }
    let subs: Vec<String> = cur
        .get_subcommands()
        .filter(|s| !s.is_hide_set() && s.get_name().starts_with(to_complete))
        .map(|s| {
            format!(
                "{}{}",
                s.get_name(),
                desc(s.get_about().map(|a| a.to_string()))
            )
        })
        .collect();
    if !subs.is_empty() && positional == 0 {
        return (subs, DIRECTIVE_NO_FILE_COMP);
    }
    if positional == 0 && RESOURCE_TYPE_COMMANDS.contains(&cur.get_name()) {
        let mut r: Vec<String> = resource_types()
            .into_iter()
            .filter(|t| t.starts_with(to_complete))
            .collect();
        r.sort();
        r.dedup();
        return (r, DIRECTIVE_NO_FILE_COMP);
    }
    (Vec::new(), DIRECTIVE_DEFAULT)
}

/// The text cobra prints: candidates, then `:<directive>`.
pub fn render(candidates: &[String], directive: u32) -> String {
    let mut s = String::new();
    for c in candidates {
        s.push_str(c);
        s.push('\n');
    }
    s.push_str(&format!(":{directive}\n"));
    s
}
