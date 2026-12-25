//! kuberc preferences as the command line sees them
//! (`kubectl/pkg/kuberc/kuberc.go`).

use std::process::Output;

async fn run(kuberc: &str, env: &[(&str, &str)], args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kuberc");
    std::fs::write(&path, kuberc).unwrap();
    let kubeconfig = dir.path().join("kubeconfig");
    std::fs::write(
        &kubeconfig,
        "apiVersion: v1\nkind: Config\ncurrent-context: c\n\
         clusters: [{name: c, cluster: {server: \"https://127.0.0.1:1\"}}]\n\
         contexts: [{name: c, context: {cluster: c, user: u}}]\n\
         users: [{name: u, user: {exec: {apiVersion: client.authentication.k8s.io/v1, \
         command: \"true\", interactiveMode: Never}}}]\n",
    )
    .unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_kubectl"));
    command
        .args(args)
        .env_remove("KUBECTL_KUBERC")
        .env("KUBERC", &path)
        .env("KUBECONFIG", &kubeconfig)
        .env("HOME", dir.path());
    command.envs(env.iter().copied());
    command.output().await.unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

const PREFS: &str = "\
apiVersion: kubectl.config.k8s.io/v1beta1
kind: Preference
defaults:
- command: version
  options:
  - {name: client, default: \"true\"}
  - {name: output, default: json}
aliases:
- name: ver
  command: version
  options:
  - {name: client, default: \"true\"}
  - {name: output, default: yaml}
";

#[tokio::test]
async fn defaults_apply_and_explicit_flags_win() {
    let out = run(PREFS, &[], &["version"]).await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(text(&out.stdout).starts_with('{'), "{}", text(&out.stdout));

    let out = run(PREFS, &[], &["version", "-oyaml"]).await;
    assert!(
        text(&out.stdout).starts_with("clientVersion:"),
        "{}",
        text(&out.stdout)
    );
}

#[tokio::test]
async fn an_alias_expands_with_its_own_defaults() {
    let out = run(PREFS, &[], &["ver"]).await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).starts_with("clientVersion:"),
        "{}",
        text(&out.stdout)
    );
}

#[tokio::test]
async fn kuberc_can_be_turned_off() {
    for env in [("KUBECTL_KUBERC", "false"), ("KUBERC", "off")] {
        let out = run(PREFS, &[env], &["ver"]).await;
        assert!(!out.status.success(), "{env:?}: {}", text(&out.stdout));
    }
    let out = run(PREFS, &[("KUBERC", "off")], &["--kuberc", "x", "version"]).await;
    assert_eq!(
        text(&out.stderr),
        "error occurred while applying preferences kuberc error disabling kuberc via \
         KUBERC=off and passing kuberc flag are mutually exclusive\n"
    );
}

#[tokio::test]
async fn an_unknown_flag_in_the_preferences_stops_the_command() {
    let prefs = PREFS.replace("name: output, default: json", "name: nope, default: x");
    let out = run(&prefs, &[], &["version"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        text(&out.stderr),
        "error occurred while applying preferences invalid flag nope for command version\n"
    );
}

#[tokio::test]
async fn the_credential_plugin_policy_reaches_the_exec_provider() {
    let prefs = "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n\
                 credentialPluginPolicy: DenyAll\n";
    let out = run(prefs, &[], &["get", "--raw", "/healthz"]).await;
    assert!(!out.status.success());
    assert!(
        text(&out.stderr).contains("not allowed: policy set to \\\"DenyAll\\\"")
            || text(&out.stderr).contains("not allowed: policy set to \"DenyAll\""),
        "{}",
        text(&out.stderr)
    );
}
