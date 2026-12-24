//! `kubectl config set` and `unset`
//! (`kubectl/pkg/cmd/config/{set,unset,navigation_step_parser}.go` and their
//! tests), through the binary.

use base64::Engine;
use kubernetes_rs_client::kubeconfig::KubeConfig;
use kubernetes_rs_kubectl::commands::config_navigation::{parse_property, Property};
use std::process::Command;

const CONFIG: &str = "apiVersion: v1
kind: Config
current-context: c
clusters:
- name: 10.10.12.56
  cluster: {server: https://old}
contexts:
- name: c
  context: {cluster: 10.10.12.56, user: me, namespace: ns}
users:
- name: me
  user:
    token: t
    exec: {apiVersion: client.authentication.k8s.io/v1, command: plugin, interactiveMode: Never}
";

struct Config {
    dir: tempfile::TempDir,
}

impl Config {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config"), CONFIG).unwrap();
        Self { dir }
    }

    fn load(&self) -> KubeConfig {
        KubeConfig::load_from_file(&self.dir.path().join("config")).unwrap()
    }

    fn run(&self, args: &[&str]) -> (bool, String, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
            .arg("config")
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

    fn set(&self, args: &[&str]) {
        let (ok, stdout, stderr) = self.run(&[&["set"], args].concat());
        assert!(ok, "{args:?}: {stderr}");
        assert_eq!(stdout, format!("Property \"{}\" set.\n", args[0]));
    }

    fn unset(&self, property: &str) {
        let (ok, stdout, stderr) = self.run(&["unset", property]);
        assert!(ok, "{property}: {stderr}");
        assert_eq!(stdout, format!("Property \"{property}\" unset.\n"));
    }

    fn fails(&self, args: &[&str], message: &str) {
        let (ok, _, stderr) = self.run(args);
        assert!(!ok, "{args:?} succeeded");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
    }
}

fn b64(s: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(s)
}

#[test]
fn byte_properties_are_base64_unless_raw() {
    let config = Config::new();
    config.set(&["users.me.client-key-data", &b64("KEY")]);
    config.set(&[
        "users.me.client-certificate-data",
        "CERT",
        "--set-raw-bytes",
    ]);
    config.set(&[
        "clusters.10.10.12.56.certificate-authority-data",
        "CA",
        "--set-raw-bytes=true",
    ]);
    let written = config.load();
    let user = &written.users[0].user;
    assert_eq!(user.client_key_data, Some(b64("KEY")));
    assert_eq!(user.client_certificate_data, Some(b64("CERT")));
    assert_eq!(
        written.clusters[0].cluster.certificate_authority_data,
        Some(b64("CA"))
    );
    config.fails(
        &["set", "users.me.client-key-data", "not base64!"],
        "error decoding input value",
    );
    config.unset("users.me.client-key-data");
    assert_eq!(config.load().users[0].user.client_key_data, None);
}

#[test]
fn every_field_is_reached_and_missing_entries_are_created() {
    let config = Config::new();
    config.set(&["clusters.10.10.12.56.insecure-skip-tls-verify", "true"]);
    config.set(&["clusters.new.proxy-url", "http://proxy"]);
    config.set(&["users.other.tokenFile", "/token"]);
    config.set(&["users.other.act-as", "jane"]);
    config.set(&["contexts.d.namespace", "x"]);
    config.set(&["preferences.colors", "true"]);
    let written = config.load();
    assert_eq!(
        written.clusters[0].cluster.insecure_skip_tls_verify,
        Some(true)
    );
    assert_eq!(
        written.clusters[1].cluster.proxy_url.as_deref(),
        Some("http://proxy")
    );
    let other = &written.users[1].user;
    assert_eq!(other.token_file.as_deref(), Some("/token"));
    assert_eq!(other.impersonate.as_deref(), Some("jane"));
    assert_eq!(written.contexts[1].context.namespace, "x");
    assert_eq!(written.preferences["colors"], true);
    config.set(&["preferences.colors", "false"]);
    assert!(!config.load().preferences.contains_key("colors"));
}

#[test]
fn unset_removes_fields_entries_and_whole_maps() {
    let config = Config::new();
    config.unset("users.me.exec");
    assert!(config.load().users[0].user.exec.is_none());
    config.unset("contexts.c.namespace");
    assert_eq!(config.load().contexts[0].context.namespace, "");
    config.unset("clusters.10.10.12.56");
    assert!(config.load().clusters.is_empty());
    config.unset("contexts");
    assert!(config.load().contexts.is_empty());
    config.unset("current-context");
    assert_eq!(config.load().current_context, "");
    config.fails(
        &["unset", "contexts.foo.namespace"],
        "current map key `foo` is invalid",
    );
}

#[test]
fn what_cannot_be_set_is_refused() {
    let config = Config::new();
    for (args, message) in [
        (
            ["set", "user.bad", "x"],
            "unable to parse user.bad after [] at api.Config",
        ),
        (
            ["set", "users.me.exec.command", "x"],
            "unable to parse one or more field values of users.me.exec.command",
        ),
        (["set", "clusters.new", "x"], "can't set a map to a value"),
        (
            ["set", "clusters.10.10.12.56.disable-compression", "maybe"],
            "invalid syntax",
        ),
        (
            ["set", "current-context", ""],
            "you cannot use set to unset a property",
        ),
    ] {
        config.fails(&args, message);
    }
}

/// `navigation_step_parser_test.go`.
#[test]
fn names_may_contain_dots() {
    assert_eq!(
        parse_property("users.goo.foo.bar.token").unwrap(),
        Property::Map {
            map: "users".into(),
            name: Some("goo.foo.bar".into()),
            field: Some("token".into()),
        }
    );
    assert_eq!(
        parse_property("clusters.a.b").unwrap(),
        Property::Map {
            map: "clusters".into(),
            name: Some("a.b".into()),
            field: None,
        }
    );
}

/// `extensions` of the config, its users and its contexts survive a rewrite,
/// sorted by name, and show in `config view`.
#[test]
fn extensions_are_kept_viewed_and_unset() {
    let config = Config::new();
    let ext = "extensions: [{name: z, extension: {a: 1}}, {name: b, extension: x}]";
    std::fs::write(
        config.dir.path().join("config"),
        format!(
            "apiVersion: v1\nkind: Config\n{ext}\ncontexts:\n- name: c\n  context:\n    cluster: k\n    user: me\n    {ext}\nusers:\n- name: me\n  user:\n    {ext}\n"
        ),
    )
    .unwrap();
    let names = |list: &[kubernetes_rs_client::kubeconfig::NamedExtension]| {
        list.iter().map(|e| e.name.clone()).collect::<Vec<_>>()
    };
    config.set(&["current-context", "c"]);
    let written = config.load();
    assert_eq!(names(&written.extensions), ["b", "z"]);
    assert_eq!(names(&written.contexts[0].context.extensions), ["b", "z"]);
    assert_eq!(names(&written.users[0].user.extensions), ["b", "z"]);

    let (ok, stdout, stderr) = config.run(&["view", "-o", "json"]);
    assert!(ok, "{stderr}");
    let view: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    for object in [
        &view,
        &view["contexts"][0]["context"],
        &view["users"][0]["user"],
    ] {
        assert_eq!(object["extensions"][1]["extension"]["a"], 1, "{view}");
    }

    config.unset("extensions");
    config.unset("contexts.c.extensions");
    config.unset("users.me.extensions");
    let written = config.load();
    // `ModifyConfig` persists only current-context, preferences and the
    // named entries, so the config's own extensions stay.
    assert_eq!(names(&written.extensions), ["b", "z"]);
    assert!(written.contexts[0].context.extensions.is_empty());
    assert!(written.users[0].user.extensions.is_empty());
}

/// `ModifyConfig` takes `<file>.lock` around the read-modify-write and fails
/// when another writer holds it (clientcmd/config.go, loader.go `lockFile`).
#[test]
fn a_locked_kubeconfig_is_not_modified() {
    let config = Config::new();
    let lock = config.dir.path().join("config.lock");
    std::fs::write(&lock, "").unwrap();
    for args in [
        &["set", "current-context", "other"][..],
        &["unset", "current-context"],
        &["use-context", "c"],
        &["set-context", "d"],
    ] {
        config.fails(args, "config.lock");
    }
    assert_eq!(config.load().current_context, "c");
    // Reading does not take it, and a finished write releases it.
    assert!(config.run(&["current-context"]).0);
    std::fs::remove_file(&lock).unwrap();
    config.set(&["current-context", "other"]);
    assert!(!lock.exists());
}
