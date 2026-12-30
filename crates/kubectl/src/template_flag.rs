//! `--template` on every command that carries `GoTemplatePrintFlags`
//! (`cli-runtime/pkg/genericclioptions/template_flags.go` `AddFlags`).
//!
//! `get` declares its own flag (its formats include custom-columns); the other
//! commands get it added here and folded into their `-o`.

use clap::{Arg, ArgMatches, Command};

/// Commands with an `-o` of ours but no template printer upstream (or, for
/// `get` and `edit`, one handled elsewhere / not supported here).
const WITHOUT_TEMPLATE: [&str; 7] = [
    "get",
    "edit",
    "delete",
    "api-resources",
    "version",
    "config get-contexts",
    "apply view-last-applied",
];

/// Add `--template` to every command that prints through the template printers.
pub fn add(command: Command) -> Command {
    add_to(command, "")
}

fn add_to(mut command: Command, path: &str) -> Command {
    let prints = command.get_arguments().any(|a| a.get_id() == "output")
        && !WITHOUT_TEMPLATE.contains(&path);
    if prints {
        command = command.arg(
            Arg::new("template")
                .long("template")
                .value_name("TEMPLATE")
                .help(
                    "Template string or path to template file to use when -o=go-template, \
                     -o=go-template-file. The template format is golang templates.",
                ),
        );
    }
    // `mut_subcommands` keeps their order, which help and completion show.
    command.mut_subcommands(|c| {
        let child = format!("{path} {}", c.get_name());
        add_to(c, child.trim_start())
    })
}

/// `PrintFlags.ToPrinter`'s reading of `--template` for the invoked command:
/// the argv to parse instead, with the template folded into `-o` (the last
/// `-o` wins, as in pflag), or `None` when `argv` stands as it is.
pub fn fold_into_output(
    matches: &ArgMatches,
    argv: &[String],
) -> anyhow::Result<Option<Vec<String>>> {
    let mut leaf = matches;
    let mut path = Vec::new();
    while let Some((name, sub)) = leaf.subcommand() {
        path.push(name);
        leaf = sub;
    }
    if WITHOUT_TEMPLATE.contains(&path.join(" ").as_str()) {
        return Ok(None);
    }
    let Ok(Some(template)) = leaf.try_get_one::<String>("template") else {
        return Ok(None);
    };
    let output = leaf.try_get_one::<String>("output").ok().flatten().cloned();
    // `EventsFlags.ToOptions` (events.go) builds a printer only for a non-empty
    // `-o`, so `--template` alone leaves the table.
    if path == ["events"] && output.as_deref().is_none_or(str::is_empty) {
        return Ok(None);
    }
    let merged = crate::commands::get::template_output(output.clone(), Some(template.clone()))?;
    let Some(merged) = merged.filter(|m| Some(m) != output.as_ref()) else {
        return Ok(None);
    };
    let mut argv = argv.to_vec();
    let end = argv.iter().position(|a| a == "--").unwrap_or(argv.len());
    argv.insert(end, format!("--output={merged}"));
    Ok(Some(argv))
}
