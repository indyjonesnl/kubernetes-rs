//! `kubectl completion SHELL`
//! (staging/src/k8s.io/kubectl/pkg/cmd/completion/completion.go).

use std::io::Write;

use anyhow::{bail, Result};
use kubernetes_rs_common::authz::reasons::quoted;

// The bytes `runCompletionBash`/`Zsh`/`Fish`/`Pwsh` write for a root command
// named `kubectl`: the zsh head, `defaultBoilerPlate`, then the script cobra
// generates (`GenBashCompletionV2`, `GenZshCompletion`, `GenFishCompletion`,
// `GenPowerShellCompletionWithDesc`, vendor/github.com/spf13/cobra of
// release-1.35). The scripts ask `kubectl __complete` for every completion.
// Cobra's bash and fish templates are `fmt.Sprintf` formats, so a `%%` in the
// Go source is printed as one `%` (bash: `out=${out%:*}`).
const BASH: &str = include_str!("completion/bash.txt");
const ZSH: &str = include_str!("completion/zsh.txt");
const FISH: &str = include_str!("completion/fish.txt");
const POWERSHELL: &str = include_str!("completion/powershell.txt");

/// `cmdutil.UsageErrorf`.
fn usage_error(message: &str) -> Result<&'static str> {
    bail!("{message}\nSee 'kubectl completion -h' for help and examples")
}

/// `RunCompletion`: the script for the one shell named in `args`.
pub fn script(args: &[String]) -> Result<&'static str> {
    match args {
        [] => usage_error("Shell not specified."),
        [shell] => match shell.as_str() {
            "bash" => Ok(BASH),
            "zsh" => Ok(ZSH),
            "fish" => Ok(FISH),
            "powershell" => Ok(POWERSHELL),
            other => usage_error(&format!("Unsupported shell type {}.", quoted(other))),
        },
        _ => usage_error("Too many arguments. Expected only the shell type."),
    }
}

pub fn execute(args: &[String]) -> Result<()> {
    std::io::stdout().write_all(script(args)?.as_bytes())?;
    Ok(())
}
