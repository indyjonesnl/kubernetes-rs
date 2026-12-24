//! `kubectl completion` (kubectl/pkg/cmd/completion/completion.go).

use kubernetes_rs_kubectl::commands::completion::script;

fn run(args: &[&str]) -> Result<&'static str, String> {
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    script(&args).map_err(|e| e.to_string())
}

/// Every script asks the binary for its completions.
#[test]
fn scripts_call_complete() {
    for shell in ["bash", "zsh", "fish", "powershell"] {
        let s = run(&[shell]).unwrap();
        assert!(s.contains("__complete"), "{shell}");
        assert!(
            s.contains("Copyright 2016 The Kubernetes Authors."),
            "{shell}"
        );
    }
    assert!(run(&["zsh"])
        .unwrap()
        .starts_with("#compdef kubectl\ncompdef _kubectl kubectl\n\n# Copyright"));
    assert!(run(&["bash"]).unwrap().starts_with("\n# Copyright"));
}

/// `genBashComp` (cobra bash_completionsV2.go) is a `fmt.Sprintf` format:
/// its `${out%%:*}` prints as `${out%:*}`, which strips only the trailing
/// directive, so a completion may itself contain a colon.
#[test]
fn bash_strips_only_the_directive() {
    let s = run(&["bash"]).unwrap();
    assert!(s.contains("\n    directive=${out##*:}\n"));
    assert!(s.contains("\n    out=${out%:*}\n"));
}

#[test]
fn usage_errors() {
    let help = "\nSee 'kubectl completion -h' for help and examples";
    for (args, message) in [
        (&[][..], "Shell not specified."),
        (
            &["bash", "zsh"][..],
            "Too many arguments. Expected only the shell type.",
        ),
        (&["pwsh"][..], "Unsupported shell type \"pwsh\"."),
        // Go's `%q`, not Rust's `{:?}`.
        (&["\u{1b}"][..], "Unsupported shell type \"\\x1b\"."),
    ] {
        assert_eq!(run(args).unwrap_err(), format!("{message}{help}"));
    }
}
