//! `kubectl config view` (`kubectl/pkg/cmd/config/view.go`).

use kubernetes_rs_kubectl::commands::config_view::{view, ViewArgs};
use serde_json::{json, Value};

const KUBECONFIG: &str = r#"apiVersion: v1
kind: Config
current-context: b
clusters:
- name: two
  cluster: {server: "https://two", certificate-authority-data: Q0E=}
- name: one
  cluster: {server: "https://one", certificate-authority: ca.crt}
contexts:
- name: b
  context: {cluster: one, user: alice}
- name: a
  context: {cluster: two, user: bob}
users:
- name: alice
  user: {token: s3cret, client-certificate-data: Q0VSVA==, client-key-data: S0VZ}
- name: bob
  user: {username: bob, password: hunter2}
"#;

fn setup() -> (tempfile::TempDir, ViewArgs) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config");
    std::fs::write(&path, KUBECONFIG).unwrap();
    std::fs::write(dir.path().join("ca.crt"), "CA-FILE").unwrap();
    let a = ViewArgs {
        kubeconfig: Some(path.to_string_lossy().into_owned()),
        output: Some("json".into()),
        ..ViewArgs::default()
    };
    (dir, a)
}

fn run(a: &ViewArgs) -> Value {
    let mut out = Vec::new();
    view(a, &mut out).unwrap();
    serde_json::from_slice(&out).unwrap()
}

#[test]
fn secrets_and_byte_data_are_hidden_by_default() {
    let (_dir, a) = setup();
    let v = run(&a);
    assert_eq!(v["apiVersion"], "v1");
    assert_eq!(
        v["users"][0],
        json!({"name": "alice", "user": {"token": "REDACTED",
            "client-certificate-data": "DATA+OMITTED", "client-key-data": "DATA+OMITTED"}})
    );
    assert_eq!(v["users"][1]["user"]["password"], "REDACTED");
    // Sorted by name, and the unmerged file keeps its relative path.
    assert_eq!(
        v["clusters"][0]["cluster"]["certificate-authority"],
        "ca.crt"
    );
    assert_eq!(
        v["clusters"][1]["cluster"]["certificate-authority-data"],
        "DATA+OMITTED"
    );
    assert_eq!(v["contexts"][0]["name"], "a");
}

#[test]
fn raw_shows_everything() {
    let (_dir, mut a) = setup();
    a.raw = true;
    let v = run(&a);
    assert_eq!(v["users"][0]["user"]["token"], "s3cret");
    assert_eq!(v["users"][1]["user"]["password"], "hunter2");
    assert_eq!(
        v["clusters"][1]["cluster"]["certificate-authority-data"],
        "Q0E="
    );
}

#[test]
fn flatten_embeds_files_and_keeps_secrets() {
    let (_dir, mut a) = setup();
    a.flatten = true;
    let v = run(&a);
    assert_eq!(
        v["clusters"][0]["cluster"],
        json!({"server": "https://one", "certificate-authority-data": "Q0EtRklMRQ=="})
    );
    assert_eq!(v["users"][0]["user"]["token"], "s3cret");
}

#[test]
fn minify_follows_the_context_flag() {
    let (_dir, mut a) = setup();
    a.minify = true;
    let v = run(&a);
    assert_eq!(v["current-context"], "b");
    assert_eq!(v["clusters"].as_array().unwrap().len(), 1);
    assert_eq!(v["users"][0]["name"], "alice");
    a.context = Some("a".into());
    let v = run(&a);
    assert_eq!(v["current-context"], "a");
    assert_eq!(v["users"][0]["name"], "bob");
    a.context = Some("nope".into());
    let err = view(&a, &mut Vec::new()).unwrap_err().to_string();
    assert_eq!(err, "cannot locate context nope");
}

#[test]
fn jsonpath_and_the_default_yaml() {
    let (_dir, mut a) = setup();
    a.raw = true;
    a.output = Some(r#"jsonpath={.users[?(@.name == "bob")].user.password}"#.into());
    let mut out = Vec::new();
    view(&a, &mut out).unwrap();
    assert_eq!(out, b"hunter2");
    a.output = None;
    let mut out = Vec::new();
    view(&a, &mut out).unwrap();
    assert!(out.starts_with(b"apiVersion: v1\n"));
}

#[test]
fn merge_false_needs_an_explicit_file() {
    let a = ViewArgs {
        merge: Some(false),
        ..ViewArgs::default()
    };
    let err = view(&a, &mut Vec::new()).unwrap_err().to_string();
    assert_eq!(err, "if merge==false a precise file must be specified");
}

/// `kubectl config set` and friends rewrite the whole file: the field is
/// `apiVersion` (`clientcmd/api/v1.Config`).
#[test]
fn a_rewritten_kubeconfig_keeps_api_version() {
    let config = kubernetes_rs_client::kubeconfig::KubeConfig::parse(KUBECONFIG).unwrap();
    let yaml = serde_yaml::to_string(&config).unwrap();
    assert!(yaml.starts_with("apiVersion: v1\n"), "{yaml}");
}

/// `ExecConfig.Args`/`Env` have no `omitempty`: nil is `null`, empty is `[]`.
#[test]
fn exec_lists_keep_nil_apart_from_empty() {
    let (dir, a) = setup();
    std::fs::write(
        dir.path().join("config"),
        "users:\n- name: u\n  user:\n    exec: {command: x, args: [], env: null}\n",
    )
    .unwrap();
    let exec = &run(&a)["users"][0]["user"]["exec"];
    assert_eq!(exec["args"], json!([]));
    assert_eq!(exec["env"], Value::Null);
}

#[test]
fn jsonpath_file_reads_the_expression_from_the_file() {
    let (dir, mut a) = setup();
    let template = dir.path().join("template");
    std::fs::write(&template, "{.current-context}").unwrap();
    a.output = Some(format!("jsonpath-file={}", template.display()));
    let mut out = Vec::new();
    view(&a, &mut out).unwrap();
    assert_eq!(out, b"b");
}

/// `api/v1.AuthProviderConfig.Config` has no `omitempty`.
#[test]
fn auth_provider_config_keeps_nil_apart_from_empty() {
    let (dir, a) = setup();
    std::fs::write(
        dir.path().join("config"),
        "users:\n- name: a\n  user:\n    auth-provider: {name: oidc}\n\
         - name: b\n  user:\n    auth-provider: {name: oidc, config: {}}\n",
    )
    .unwrap();
    let v = run(&a);
    assert_eq!(
        v["users"][0]["user"]["auth-provider"],
        json!({"name": "oidc", "config": null})
    );
    assert_eq!(
        v["users"][1]["user"]["auth-provider"],
        json!({"name": "oidc", "config": {}})
    );
}

/// `InsecureSkipTLSVerify` is `omitempty`: an explicit false is not printed.
#[test]
fn a_false_insecure_skip_tls_verify_is_omitted() {
    let (dir, a) = setup();
    std::fs::write(
        dir.path().join("config"),
        "clusters:\n- name: c\n  cluster: {server: s, insecure-skip-tls-verify: false}\n",
    )
    .unwrap();
    assert_eq!(run(&a)["clusters"][0]["cluster"], json!({"server": "s"}));
}

/// `Config.Preferences` is `omitzero`.
#[test]
fn zero_preferences_are_omitted() {
    let (dir, a) = setup();
    let path = dir.path().join("config");
    std::fs::write(&path, "preferences: {colors: false, extensions: []}\n").unwrap();
    assert!(run(&a).get("preferences").is_none());
    std::fs::write(&path, "preferences: {colors: true}\n").unwrap();
    assert_eq!(run(&a)["preferences"], json!({"colors": true}));
}

/// `MinifyConfig` only looks up a non-empty cluster or user.
#[test]
fn minify_keeps_nothing_for_an_empty_reference() {
    let (dir, mut a) = setup();
    std::fs::write(
        dir.path().join("config"),
        "current-context: c\ncontexts:\n- name: c\n  context: {}\n\
         clusters:\n- name: \"\"\n  cluster: {server: s}\n\
         users:\n- name: \"\"\n  user: {token: t}\n",
    )
    .unwrap();
    a.minify = true;
    let v = run(&a);
    assert_eq!(v["clusters"], Value::Null);
    assert_eq!(v["users"], Value::Null);
}

/// `FlattenConfig` touches the certificate, key and CA paths only.
#[test]
fn flatten_leaves_token_file_and_exec_command_as_written() {
    let (dir, mut a) = setup();
    std::fs::write(
        dir.path().join("config"),
        "users:\n- name: u\n  user:\n    tokenFile: tokens/access\n    \
         client-certificate: ca.crt\n    exec: {command: ./bin/plugin}\n",
    )
    .unwrap();
    a.flatten = true;
    let user = &run(&a)["users"][0]["user"];
    assert_eq!(user["tokenFile"], "tokens/access");
    assert_eq!(user["exec"]["command"], "./bin/plugin");
    assert_eq!(user["client-certificate-data"], "Q0EtRklMRQ==");
}
