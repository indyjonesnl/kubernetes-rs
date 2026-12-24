//! `kubectl config set-credentials`
//! (`kubectl/pkg/cmd/config/set_credentials.go` and its test), through the
//! binary.

use base64::Engine;
use kubernetes_rs_client::kubeconfig::{KubeConfig, User};
use std::process::Command;

struct Config {
    dir: tempfile::TempDir,
}

impl Config {
    fn new(users: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let yaml = format!("apiVersion: v1\nkind: Config\nusers: {users}\n");
        std::fs::write(dir.path().join("config"), yaml).unwrap();
        Self { dir }
    }

    fn user(&self, name: &str) -> User {
        let config = KubeConfig::load_from_file(&self.dir.path().join("config")).unwrap();
        config
            .users
            .into_iter()
            .find(|u| u.name == name)
            .unwrap()
            .user
    }

    /// (success, stdout, stderr) of `kubectl config set-credentials <args>`.
    fn run(&self, args: &[&str]) -> (bool, String, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
            .args(["config", "set-credentials"])
            .args(args)
            .arg("--kubeconfig=config")
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        )
    }

    fn ok(&self, args: &[&str]) {
        let (ok, stdout, stderr) = self.run(args);
        assert!(ok, "{args:?}: {stderr}");
        assert_eq!(stdout, format!("User \"{}\" set.\n", args[0]));
    }

    fn fails(&self, args: &[&str], message: &str) {
        let (ok, _, stderr) = self.run(args);
        assert!(!ok, "{args:?} succeeded");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
    }
}

fn env_of(user: &User) -> Vec<(String, String)> {
    let env = user.exec.as_ref().unwrap().env.clone().unwrap_or_default();
    env.into_iter().map(|e| (e.name, e.value)).collect()
}

#[test]
fn exec_plugin_is_created_modified_and_reset() {
    let config = Config::new("[]");
    config.ok(&[
        "me",
        "--exec-command=example-client-go-exec-plugin",
        "--exec-api-version=client.authentication.k8s.io/v1",
        "--exec-arg=arg1,arg2",
        "--exec-arg=\"arg3,with comma\"",
        "--exec-env=key1=val1",
        "--exec-env=key2=val2,with-comma",
        "--exec-interactive-mode=Never",
        "--exec-provide-cluster-info",
    ]);
    let user = config.user("me");
    let exec = user.exec.as_ref().unwrap();
    assert_eq!(exec.command, "example-client-go-exec-plugin");
    assert_eq!(exec.api_version, "client.authentication.k8s.io/v1");
    assert_eq!(
        exec.args.as_deref().unwrap(),
        ["arg1", "arg2", "arg3,with comma"]
    );
    assert_eq!(exec.interactive_mode, "Never");
    assert!(exec.provide_cluster_info);
    assert_eq!(
        env_of(&user),
        [
            ("key1".into(), "val1".into()),
            ("key2".into(), "val2,with-comma".into())
        ]
    );
    // Only the fields of `v1.ExecConfig` that are set are written.
    let written = std::fs::read_to_string(config.dir.path().join("config")).unwrap();
    assert!(!written.contains("pluginPolicy"), "{written}");
    assert!(!written.contains("installHint"), "{written}");

    config.ok(&[
        "me",
        "--exec-env=key1-",
        "--exec-env=key2=new",
        "--exec-env=k3=v3",
    ]);
    assert_eq!(
        env_of(&config.user("me")),
        [("key2".into(), "new".into()), ("k3".into(), "v3".into())]
    );
    // A new command resets the arguments.
    config.ok(&["me", "--exec-command=other"]);
    let exec = config.user("me").exec.unwrap();
    assert_eq!(exec.command, "other");
    assert_eq!(exec.args, None);
    assert_eq!(exec.api_version, "client.authentication.k8s.io/v1");
}

#[test]
fn exec_flags_without_an_exec_plugin_are_ignored() {
    let config = Config::new("[]");
    config.ok(&["me", "--exec-api-version=v1", "--exec-env=a=b"]);
    assert!(config.user("me").exec.is_none());
}

#[test]
fn auth_provider_arguments_are_merged_and_removed() {
    let config = Config::new("[]");
    config.ok(&[
        "me",
        "--auth-provider=oidc",
        "--auth-provider-arg=client-id=foo,client-secret=bar",
    ]);
    config.ok(&[
        "me",
        "--auth-provider=oidc",
        "--auth-provider-arg=client-secret-",
        "--auth-provider-arg=id-token=x",
    ]);
    let provider = config.user("me").auth_provider.unwrap();
    assert_eq!(provider.name, "oidc");
    let mut pairs: Vec<_> = provider.config.unwrap().into_iter().collect();
    pairs.sort();
    assert_eq!(
        pairs,
        [
            ("client-id".into(), "foo".into()),
            ("id-token".into(), "x".into())
        ]
    );
    // Another provider starts over.
    config.ok(&["me", "--auth-provider=gcp"]);
    let provider = config.user("me").auth_provider.unwrap();
    assert_eq!(provider.name, "gcp");
    assert!(provider.config.unwrap_or_default().is_empty());
    config.fails(
        &["me", "--auth-provider-arg=nope"],
        "invalid auth-provider-arg format: nope",
    );
}

#[test]
fn a_token_and_basic_auth_replace_each_other() {
    let config = Config::new("[{name: me, user: {token: old, client-certificate-data: Y2E=}}]");
    config.ok(&["me", "--username=jane", "--password=pw"]);
    let user = config.user("me");
    assert_eq!(user.token, None);
    assert_eq!(user.username.as_deref(), Some("jane"));
    assert_eq!(user.client_certificate_data.as_deref(), Some("Y2E="));
    config.ok(&["me", "--token=new"]);
    let user = config.user("me");
    assert_eq!(user.token.as_deref(), Some("new"));
    assert_eq!(user.username, None);
    assert_eq!(user.password, None);
    // An empty value unsets the field.
    config.ok(&["me", "--token="]);
    assert_eq!(config.user("me").token, None);
    config.fails(
        &["me", "--token=t", "--username=u"],
        "you cannot specify more than one authentication method at the same time: --token, --username/--password",
    );
}

#[test]
fn certificate_files_are_referenced_or_embedded() {
    let config = Config::new("[{name: me, user: {client-certificate-data: Y2E=}}]");
    std::fs::write(config.dir.path().join("tls.crt"), "CERT").unwrap();
    std::fs::write(config.dir.path().join("tls.key"), "KEY").unwrap();
    config.ok(&["me", "--client-certificate=tls.crt", "--client-key=tls.key"]);
    let user = config.user("me");
    assert_eq!(user.client_certificate.as_deref(), Some("tls.crt"));
    assert_eq!(user.client_certificate_data, None);
    assert_eq!(user.client_key.as_deref(), Some("tls.key"));

    config.ok(&[
        "me",
        "--client-certificate=tls.crt",
        "--client-key=tls.key",
        "--embed-certs",
    ]);
    let user = config.user("me");
    let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    assert_eq!(user.client_certificate, None);
    assert_eq!(user.client_certificate_data, Some(b64("CERT")));
    assert_eq!(user.client_key, None);
    assert_eq!(user.client_key_data, Some(b64("KEY")));
}

// `newCmdConfigSetCredentials` (set_credentials.go) has no inline-data flags.
#[test]
fn inline_certificate_data_has_no_flag() {
    let config = Config::new("[]");
    for flag in ["--client-certificate-data", "--client-key-data"] {
        config.fails(
            &["me", flag, "Y2E="],
            &format!("unexpected argument '{flag}'"),
        );
    }
}

#[test]
fn flags_are_validated() {
    let config = Config::new("[]");
    config.fails(
        &["me", "--embed-certs=true"],
        "you must specify a --client-certificate or --client-key to embed",
    );
    config.fails(
        &["me", "--embed-certs", "--client-key=missing"],
        "could not stat client-key file missing",
    );
    config.fails(
        &["me", "--exec-interactive-mode=Sometimes"],
        "invalid interactive mode type, can be only IfAvailable, Never, Always",
    );
    config.fails(&[""], "you must specify a non-empty user name");
}

/// `GetStartingConfig` is empty for a file that does not exist yet, and
/// `ModifyConfig` creates it.
#[test]
fn a_missing_kubeconfig_is_created() {
    let config = Config::new("[]");
    std::fs::remove_file(config.dir.path().join("config")).unwrap();
    config.ok(&["me", "--token=t"]);
    assert_eq!(config.user("me").token.as_deref(), Some("t"));
}

/// `modifyAuthInfo` ignores the read error of a file that passed `stat`.
#[test]
fn an_unreadable_embedded_file_leaves_no_data() {
    let config = Config::new("[{name: me, user: {client-key: old, client-key-data: a2V5}}]");
    config.ok(&["me", "--embed-certs", "--client-key=."]);
    let user = config.user("me");
    assert_eq!(user.client_key, None);
    assert_eq!(user.client_key_data, None);
}
