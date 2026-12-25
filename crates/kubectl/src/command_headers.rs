//! The request headers that name the kubectl command (KEP-859):
//! `CommandHeaderRoundTripper.ParseCommandHeaders`
//! (`cli-runtime/pkg/genericclioptions/command_headers.go`), installed by
//! `addCmdHeaderHooks` (`kubectl/pkg/cmd/cmd.go`).

/// `Kubectl-Session`, one per invocation, and `Kubectl-Command`, the command
/// path such as `kubectl create secret generic`. A kuberc `alias` is a command
/// of its own under the root (kuberc.go: `newCmd.Use = alias.Name`).
pub fn command_headers(matches: &clap::ArgMatches, alias: Option<&str>) -> Vec<(String, String)> {
    let mut path = vec!["kubectl"];
    let mut matches = matches;
    while let Some((name, sub)) = matches.subcommand() {
        path.push(name);
        matches = sub;
    }
    if let Some(alias) = alias {
        path = vec!["kubectl", alias];
    }
    vec![
        (
            "Kubectl-Session".to_string(),
            uuid::Uuid::new_v4().to_string(),
        ),
        ("Kubectl-Command".to_string(), path.join(" ")),
    ]
}
