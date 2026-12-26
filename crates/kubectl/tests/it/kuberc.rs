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
    let mut command = tokio::process::Command::from(crate::kubectl());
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

/// `kubectl alpha kuberc ...` against a preferences file holding `initial`,
/// named by `KUBERC`: the output and the file afterwards.
async fn kuberc_command(initial: &str, args: &[&str]) -> (Output, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kuberc");
    std::fs::write(&path, initial).unwrap();
    let out = tokio::process::Command::from(crate::kubectl())
        .args(["alpha", "kuberc"])
        .args(args)
        .env_remove("KUBECTL_KUBERC")
        .env("KUBERC", &path)
        // `view` and `set` must not need a cluster.
        .env("KUBECONFIG", dir.path().join("missing"))
        .env("HOME", dir.path())
        .output()
        .await
        .unwrap();
    (out, std::fs::read_to_string(&path).unwrap())
}

#[tokio::test]
async fn set_writes_new_defaults() {
    let (out, file) = kuberc_command(
        "",
        &[
            "set",
            "--section",
            "defaults",
            "--command",
            "set env",
            "--option",
            "--output=yaml",
            "--option",
            "local=true",
        ],
    )
    .await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).starts_with("Updated "),
        "{}",
        text(&out.stdout)
    );
    assert_eq!(
        file,
        "aliases: null\napiVersion: kubectl.config.k8s.io/v1beta1\ndefaults:\n\
         - command: set env\n  options:\n  - default: yaml\n    name: output\n\
         \x20 - default: \"true\"\n    name: local\nkind: Preference\n"
    );
}

#[tokio::test]
async fn set_needs_overwrite_for_an_existing_entry() {
    let args = [
        "set",
        "--section",
        "defaults",
        "--command",
        "version",
        "--option",
        "output=wide",
    ];
    let (out, file) = kuberc_command(PREFS, &args).await;
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        text(&out.stderr),
        "error: defaults for command \"version\" already exist, use --overwrite to replace\n"
    );
    assert_eq!(file, PREFS);

    let mut args = args.to_vec();
    args.push("--overwrite");
    let (out, file) = kuberc_command(PREFS, &args).await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(file.contains("default: wide"), "{file}");
    assert!(!file.contains("default: json"), "{file}");
    assert!(file.contains("name: ver\n"), "{file}");
}

#[tokio::test]
async fn set_writes_an_alias_with_its_arguments() {
    let (out, file) = kuberc_command(
        "",
        &[
            "set",
            "--section=aliases",
            "--name=runx",
            "--command=run",
            "--prependarg=test",
            "--appendarg",
            "--",
            "--appendarg",
            "custom-arg1",
        ],
    )
    .await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        file,
        "aliases:\n- appendArgs:\n  - --\n  - custom-arg1\n  command: run\n  name: runx\n\
         \x20 prependArgs:\n  - test\napiVersion: kubectl.config.k8s.io/v1beta1\n\
         defaults: null\nkind: Preference\n"
    );
}

#[tokio::test]
async fn set_validates_its_flags() {
    for (args, want) in [
        (
            vec!["--section", "other"],
            "--section must be \"defaults\" or \"aliases\", got: other",
        ),
        (
            vec!["--section", "aliases"],
            "--name is required when --section=aliases",
        ),
        (
            vec!["--section", "defaults", "--name", "x"],
            "--name should not be specified when --section=defaults",
        ),
        (
            vec!["--section", "defaults", "--appendarg", "x"],
            "--prependarg and --appendarg are only valid for --section=aliases",
        ),
        (
            vec!["--section", "defaults", "--option", "output"],
            "invalid option format \"output\", expected flag=value",
        ),
    ] {
        let mut all = vec!["set", "--command", "get"];
        all.extend(args);
        let (out, file) = kuberc_command("", &all).await;
        assert_eq!(out.status.code(), Some(1), "{all:?}");
        assert_eq!(text(&out.stderr), format!("error: {want}\n"));
        assert_eq!(file, "");
    }
}

#[tokio::test]
async fn view_prints_the_preferences() {
    let (out, _) = kuberc_command(PREFS, &["view"]).await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert!(
        text(&out.stdout).starts_with(
            "aliases:\n- command: version\n  name: ver\n  options:\n  - default: \"true\"\n"
        ),
        "{}",
        text(&out.stdout)
    );

    let (out, _) = kuberc_command(
        "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n",
        &["view", "-o", "json"],
    )
    .await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        "{\n    \"kind\": \"Preference\",\n    \"apiVersion\": \
         \"kubectl.config.k8s.io/v1beta1\",\n    \"defaults\": [],\n    \"aliases\": []\n}\n"
    );
}

#[tokio::test]
async fn view_offers_to_write_a_missing_default_file() {
    use tokio::io::AsyncWriteExt;
    for (answer, written) in [("y\n", true), ("n\n", false), ("\n", false)] {
        let home = tempfile::tempdir().unwrap();
        let mut child = tokio::process::Command::from(crate::kubectl())
            .args(["alpha", "kuberc", "view"])
            .env_remove("KUBECTL_KUBERC")
            .env_remove("KUBERC")
            .env("HOME", home.path())
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(answer.as_bytes()).await.unwrap();
        drop(stdin);
        let out = child.wait_with_output().await.unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
        let path = home.path().join(".kube").join("kuberc");
        assert!(
            text(&out.stdout).starts_with(&format!(
                "kuberc file not found at {}\nWould you like to generate a default kuberc file \
                 with recommended options? (y/N): ",
                path.display()
            )),
            "{}",
            text(&out.stdout)
        );
        assert_eq!(path.exists(), written, "{answer:?}");
        if written {
            let file = std::fs::read_to_string(&path).unwrap();
            assert!(file.contains("command: apply"), "{file}");
            assert!(file.contains("name: interactive"), "{file}");
        }
    }
}

#[tokio::test]
async fn view_fails_when_kuberc_is_off() {
    let out = run(PREFS, &[("KUBERC", "off")], &["alpha", "kuberc", "view"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        text(&out.stderr),
        "error: KUBERC is disabled via KUBERC=off environment variable\n"
    );
}

/// The message of the `-v=1` klog line, `cmd.go`'s `original command: %q`.
fn original_command(out: &Output) -> Option<String> {
    text(&out.stderr)
        .lines()
        .find_map(|l| l.split_once("] original command: "))
        .map(|(_, rest)| rest.to_string())
}

#[tokio::test]
async fn the_original_command_is_logged_at_v1() {
    let out = run(PREFS, &[], &["version", "-v=1"]).await;
    assert_eq!(
        original_command(&out).as_deref(),
        Some("\"kubectl version -v=1 --client=true --output=json\"")
    );
    let out = run(PREFS, &[], &["ver", "-v=1"]).await;
    assert_eq!(
        original_command(&out).as_deref(),
        // The alias name is replaced by nothing, as upstream does.
        Some("\"kubectl version --client=true --output=yaml  -v=1\"")
    );
    let out = run(PREFS, &[], &["version"]).await;
    assert_eq!(original_command(&out), None);
}

/// `NewCmdKubeRCView` takes the `PrintFlags` printers, kyaml among them, and
/// `KYAMLPrinter` keeps the Go field order of the v1beta1 types.
#[tokio::test]
async fn view_prints_kyaml_in_go_field_order() {
    let prefs = "apiVersion: kubectl.config.k8s.io/v1beta1\nkind: Preference\n\
                 aliases:\n- options:\n  - {default: \"true\", name: client}\n  command: version\n  name: ver\n";
    let (out, _) = kuberc_command(prefs, &["view", "-o", "kyaml"]).await;
    assert!(out.status.success(), "{}", text(&out.stderr));
    assert_eq!(
        text(&out.stdout),
        r#"---
{
  kind: "Preference",
  apiVersion: "kubectl.config.k8s.io/v1beta1",
  defaults: [],
  aliases: [{
    name: "ver",
    command: "version",
    options: [{
      name: "client",
      default: "true",
    }],
  }],
}
"#
    );
}
