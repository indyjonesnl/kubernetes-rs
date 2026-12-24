//! The request headers that name the kubectl command (KEP-859):
//! `CommandHeaderRoundTripper.ParseCommandHeaders`
//! (`cli-runtime/pkg/genericclioptions/command_headers.go`), installed by
//! `addCmdHeaderHooks` (`kubectl/pkg/cmd/cmd.go`).

/// `Kubectl-Session`, one per invocation, and `Kubectl-Command`, the command
/// path such as `kubectl create secret generic`.
pub fn command_headers(matches: &clap::ArgMatches) -> Vec<(String, String)> {
    let mut path = vec!["kubectl"];
    let mut matches = matches;
    while let Some((name, sub)) = matches.subcommand() {
        path.push(name);
        matches = sub;
    }
    vec![
        (
            "Kubectl-Session".to_string(),
            uuid::Uuid::new_v4().to_string(),
        ),
        ("Kubectl-Command".to_string(), path.join(" ")),
    ]
}
