//! `kubectl config` over a `KUBECONFIG` list: every command reads the merged
//! config and writes each changed stanza back to the file it came from
//! (`client-go/tools/clientcmd/config.go` `ModifyConfig`,
//! `PathOptions.GetDefaultFilename`), through the binary.

use kubernetes_rs_client::kubeconfig::KubeConfig;
use std::path::{Path, PathBuf};

const A: &str = "apiVersion: v1
kind: Config
clusters:
- name: ca
  cluster: {server: 'https://a:6443'}
contexts:
- name: xa
  context: {cluster: ca, user: ua}
users:
- name: ua
  user: {token: ta}
";

const B: &str = "apiVersion: v1
kind: Config
current-context: xb
clusters:
- name: cb
  cluster: {server: 'https://b:6443'}
- name: ca
  cluster: {server: 'https://shadowed:6443'}
contexts:
- name: xb
  context: {cluster: cb, user: ub}
users:
- name: ub
  user: {token: tb}
";

struct Files {
    dir: tempfile::TempDir,
}

impl Files {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), A).unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/b"), B).unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn text(&self, name: &str) -> String {
        std::fs::read_to_string(self.path(name)).unwrap()
    }

    fn load(&self, name: &str) -> KubeConfig {
        KubeConfig::load_from_file(&self.path(name)).unwrap()
    }

    fn run_with(&self, kubeconfig: &[&str], args: &[&str]) -> (bool, String, String) {
        let list: Vec<String> = kubeconfig
            .iter()
            .map(|n| self.path(n).display().to_string())
            .collect();
        let out = crate::kubectl()
            .arg("config")
            .args(args)
            .env("KUBECONFIG", list.join(":"))
            .env("HOME", self.dir.path())
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        )
    }

    fn ok(&self, args: &[&str]) -> (String, String) {
        let (ok, out, err) = self.run_with(&["a", "sub/b"], args);
        assert!(ok, "{args:?}: {err}");
        (out, err)
    }
}

fn server(c: &KubeConfig, name: &str) -> String {
    let e = c.clusters.iter().find(|c| c.name == name).unwrap();
    e.cluster.server.clone()
}

fn token<'a>(c: &'a KubeConfig, name: &str) -> Option<&'a str> {
    let e = c.users.iter().find(|u| u.name == name).unwrap();
    e.user.token.as_deref()
}

#[test]
fn an_entry_is_written_to_the_file_it_came_from() {
    let f = Files::new();
    f.ok(&["set", "users.ub.token", "new"]);
    assert_eq!(token(&f.load("sub/b"), "ub"), Some("new"));
    assert_eq!(f.text("a"), A);

    let f = Files::new();
    f.ok(&["set-credentials", "ub", "--token=cred"]);
    assert_eq!(token(&f.load("sub/b"), "ub"), Some("cred"));
    assert_eq!(f.text("a"), A);

    // The first file that names an entry supplies it.
    let f = Files::new();
    f.ok(&["set-cluster", "ca", "--server=https://new:1"]);
    assert_eq!(server(&f.load("a"), "ca"), "https://new:1");
    assert_eq!(f.text("sub/b"), B);

    let f = Files::new();
    f.ok(&["set-context", "xb", "--namespace=ns"]);
    assert_eq!(f.load("sub/b").contexts[0].context.namespace, "ns");
    assert_eq!(f.text("a"), A);
}

#[test]
fn a_new_entry_goes_to_the_first_existing_file_else_the_last() {
    let f = Files::new();
    f.ok(&["set-cluster", "fresh", "--server=https://f:1"]);
    assert_eq!(server(&f.load("a"), "fresh"), "https://f:1");
    assert_eq!(f.text("sub/b"), B);

    let (ok, _, err) = f.run_with(
        &["none1", "none2"],
        &["set-cluster", "fresh", "--server=https://f:1"],
    );
    assert!(ok, "{err}");
    assert!(!f.path("none1").exists());
    assert_eq!(server(&f.load("none2"), "fresh"), "https://f:1");
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(f.path("none2")).unwrap().permissions();
    assert_eq!(mode.mode() & 0o777, 0o600);
}

#[test]
fn current_context_goes_to_the_default_file() {
    let f = Files::new();
    assert_eq!(f.ok(&["current-context"]).0, "xb\n");
    let (out, _) = f.ok(&["use-context", "xa"]);
    assert_eq!(out, "Switched to context \"xa\".\n");
    assert_eq!(f.load("a").current_context, "xa");
    assert_eq!(f.text("sub/b"), B);
    assert_eq!(f.ok(&["current-context"]).0, "xa\n");

    // Unsetting it clears the first file that sets it.
    f.ok(&["unset", "current-context"]);
    assert_eq!(f.load("a").current_context, "");
    assert_eq!(f.load("sub/b").current_context, "xb");

    let (ok, _, err) = f.run_with(&["a"], &["current-context"]);
    assert!(!ok && err.contains("current-context is not set"), "{err}");
    let (ok, _, err) = f.run_with(&["a"], &["use-context", "xb"]);
    assert!(!ok, "{err}");
    assert!(
        err.contains("no context exists with the name: \"xb\""),
        "{err}"
    );
}

#[test]
fn readers_see_the_merged_config() {
    let f = Files::new();
    let (out, _) = f.ok(&["get-contexts", "-o", "name"]);
    assert_eq!(out, "xa\nxb\n");
    assert_eq!(f.ok(&["get-clusters"]).0, "NAME\nca\ncb\n");
    assert_eq!(f.ok(&["get-users"]).0, "NAME\nua\nub\n");
}

#[test]
fn delete_and_rename_edit_the_file_of_origin() {
    let f = Files::new();
    let (out, err) = f.ok(&["delete-context", "xb"]);
    assert_eq!(
        out,
        format!("deleted context xb from {}\n", f.path("a").display())
    );
    assert!(err.contains("removed your active context"), "{err}");
    assert!(f.load("sub/b").contexts.is_empty());
    assert_eq!(f.text("a"), A);

    let f = Files::new();
    f.ok(&["delete-cluster", "cb"]);
    assert_eq!(f.load("sub/b").clusters.len(), 1);
    f.ok(&["delete-user", "ub"]);
    assert!(f.load("sub/b").users.is_empty());
    assert_eq!(f.text("a"), A);

    let f = Files::new();
    f.ok(&["rename-context", "xb", "renamed"]);
    let b = f.load("sub/b");
    assert_eq!(b.contexts[0].name, "renamed");
    assert_eq!(b.contexts.len(), 1);
    // The current context follows the rename, into the default file.
    assert_eq!(f.load("a").current_context, "renamed");
}

#[test]
fn paths_are_relative_to_the_file_of_origin() {
    let f = Files::new();
    let ca = f.path("sub/ca.crt");
    let flag = format!("--certificate-authority={}", ca.display());
    f.ok(&["set-cluster", "cb", &flag]);
    let cluster = &f.load("sub/b").clusters[0].cluster;
    assert_eq!(cluster.certificate_authority.as_deref(), Some("ca.crt"));

    let key = f.path("sub/key");
    let flag = format!("--client-key={}", key.display());
    f.ok(&["set-credentials", "ub", &flag]);
    let user = &f.load("sub/b").users[0].user;
    assert_eq!(user.client_key.as_deref(), Some("key"));
}

#[test]
fn every_file_is_locked_while_writing() {
    let f = Files::new();
    std::fs::write(f.path("sub/b.lock"), "").unwrap();
    let (ok, _, err) = f.run_with(&["a", "sub/b"], &["set-cluster", "ca", "--server=x"]);
    assert!(!ok && err.contains("b.lock"), "{err}");
    assert_eq!(f.text("a"), A);
    assert!(!Path::new(&f.path("a.lock")).exists());
}

/// `use_context.go`: `Aliases: []string{"use"}`.
#[test]
fn use_is_an_alias_of_use_context() {
    let f = Files::new();
    let (out, _) = f.ok(&["use", "xa"]);
    assert_eq!(out, "Switched to context \"xa\".\n");
    assert_eq!(f.load("a").current_context, "xa");
}

/// `RenameContextOptions.Validate` (rename_context.go) runs before the config
/// is read.
#[test]
fn rename_context_refuses_an_empty_new_name() {
    for old in ["xb", "nope"] {
        let f = Files::new();
        let (ok, out, err) = f.run_with(&["a", "sub/b"], &["rename-context", old, ""]);
        assert!(!ok, "{out}");
        assert_eq!(
            err,
            "error: You must specify a new non-empty context name\n"
        );
        assert_eq!(f.text("sub/b"), B);
    }
}
