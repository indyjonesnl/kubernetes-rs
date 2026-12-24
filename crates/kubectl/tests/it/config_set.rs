//! `kubectl config set-cluster`, `set-context` and `get-contexts`
//! (`kubectl/pkg/cmd/config/{set_cluster,set_context,get_contexts}.go` and
//! their tests), through the binary.

use base64::Engine;
use kubernetes_rs_client::kubeconfig::KubeConfig;
use std::path::PathBuf;
use std::process::Command;

const CONFIG: &str = "apiVersion: v1
kind: Config
current-context: shaker-context
clusters:
- name: big-cluster
  cluster:
    server: https://big:6443
    tls-server-name: big.example
    insecure-skip-tls-verify: true
contexts:
- name: xyz
  context: {cluster: xyz-cluster, user: blue-user, namespace: default}
- name: shaker-context
  context: {cluster: big-cluster, user: blue-user, namespace: saw-ns}
- name: abc
  context: {cluster: abc-cluster, user: blue-user, namespace: kube-system}
users: []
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

    fn path(&self) -> PathBuf {
        self.dir.path().join("config")
    }

    fn load(&self) -> KubeConfig {
        KubeConfig::load_from_file(&self.path()).unwrap()
    }

    /// (success, stdout, stderr) of `kubectl config <args>`.
    fn run(&self, args: &[&str]) -> (bool, String, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_kubectl"))
            .arg("config")
            .args(args)
            .arg(format!("--kubeconfig={}", self.path().display()))
            .current_dir(self.dir.path())
            .output()
            .unwrap();
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).to_string(),
            String::from_utf8_lossy(&out.stderr).to_string(),
        )
    }

    fn ok(&self, args: &[&str]) -> String {
        let (ok, out, err) = self.run(args);
        assert!(ok, "{args:?}: {err}");
        out
    }

    fn fails(&self, args: &[&str], message: &str) {
        let (ok, _, err) = self.run(args);
        assert!(!ok, "{args:?} succeeded");
        assert!(err.contains(message), "{args:?}: {err}");
    }
}

#[test]
fn get_contexts_prints_a_sorted_table_with_namespaces() {
    let c = Config::new();
    assert_eq!(
        c.ok(&["get-contexts"]),
        "CURRENT   NAME             CLUSTER       AUTHINFO    NAMESPACE\n          \
         abc              abc-cluster   blue-user   kube-system\n\
         *         shaker-context   big-cluster   blue-user   saw-ns\n          \
         xyz              xyz-cluster   blue-user   default\n"
    );
    assert_eq!(
        c.ok(&["get-contexts", "shaker-context", "--no-headers"]),
        "*     shaker-context   big-cluster   blue-user   saw-ns\n"
    );
    assert_eq!(
        c.ok(&["get-contexts", "-o", "name"]),
        "abc\nshaker-context\nxyz\n"
    );
    c.fails(
        &["get-contexts", "-o", "wide"],
        "--output wide is not available in kubectl config get-contexts",
    );
    let (ok, out, err) = c.run(&["get-contexts", "abc", "nope", "-o", "name"]);
    assert!(!ok);
    assert_eq!(out, "abc\n");
    assert!(err.contains("context nope not found"), "{err}");
    // `utilerrors.NewAggregate`: bracketed, each message once.
    c.fails(
        &["get-contexts", "nope", "gone", "nope"],
        "[context nope not found, context gone not found]",
    );
    let (_, _, err) = c.run(&["get-contexts", "nope", "nope"]);
    assert!(!err.contains('['), "{err}");
}

#[test]
fn set_cluster_sets_proxy_url_and_a_server_resets_the_tls_server_name() {
    let c = Config::new();
    c.ok(&[
        "set-cluster",
        "big-cluster",
        "--proxy-url=http://proxy:3128",
    ]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.proxy_url.as_deref(), Some("http://proxy:3128"));
    assert_eq!(cluster.tls_server_name.as_deref(), Some("big.example"));

    c.ok(&["set-cluster", "big-cluster", "--server=https://other:6443"]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.server, "https://other:6443");
    assert_eq!(cluster.tls_server_name, None);

    c.ok(&[
        "set-cluster",
        "big-cluster",
        "--server=https://third:6443",
        "--tls-server-name=third.example",
    ]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.tls_server_name.as_deref(), Some("third.example"));
}

#[test]
fn set_cluster_certificate_authority_is_stored_relative_or_embedded() {
    let c = Config::new();
    std::fs::write(c.dir.path().join("ca.crt"), "PEM").unwrap();

    c.ok(&[
        "set-cluster",
        "big-cluster",
        "--certificate-authority=ca.crt",
    ]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.certificate_authority.as_deref(), Some("ca.crt"));
    assert_ne!(cluster.insecure_skip_tls_verify, Some(true));

    c.ok(&[
        "set-cluster",
        "big-cluster",
        "--embed-certs",
        "--certificate-authority=ca.crt",
    ]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.certificate_authority, None);
    assert_eq!(
        cluster.certificate_authority_data,
        Some(base64::engine::general_purpose::STANDARD.encode("PEM"))
    );

    // An empty path is `filepath.Abs("")`, the working directory.
    c.ok(&["set-cluster", "big-cluster", "--certificate-authority="]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.certificate_authority.as_deref(), Some("."));
    assert_eq!(cluster.certificate_authority_data, None);

    // Insecure mode clears any certificate authority.
    c.ok(&["set-cluster", "big-cluster", "--insecure-skip-tls-verify"]);
    let cluster = c.load().clusters[0].cluster.clone();
    assert_eq!(cluster.insecure_skip_tls_verify, Some(true));
    assert_eq!(cluster.certificate_authority_data, None);
}

#[test]
fn set_cluster_validates_its_flags() {
    let c = Config::new();
    c.fails(
        &["set-cluster", "", "--server=https://x:6443"],
        "you must specify a non-empty cluster name",
    );
    c.fails(
        &[
            "set-cluster",
            "big-cluster",
            "--insecure-skip-tls-verify=true",
            "--certificate-authority=ca.crt",
        ],
        "you cannot specify a certificate authority and insecure mode at the same time",
    );
    c.fails(
        &["set-cluster", "big-cluster", "--embed-certs"],
        "you must specify a --certificate-authority to embed",
    );
    c.fails(
        &[
            "set-cluster",
            "big-cluster",
            "--embed-certs",
            "--certificate-authority=absent.crt",
        ],
        "could not stat certificate-authority file absent.crt",
    );
}

#[test]
fn set_context_modifies_the_current_context_and_reports_creation() {
    let c = Config::new();
    assert_eq!(
        c.ok(&["set-context", "--current", "-n", "other"]),
        "Context \"shaker-context\" modified.\n"
    );
    let config = c.load();
    let current = config
        .contexts
        .iter()
        .find(|x| x.name == "shaker-context")
        .unwrap();
    assert_eq!(current.context.namespace, "other");
    assert_eq!(current.context.cluster, "big-cluster");

    assert_eq!(
        c.ok(&["set-context", "new", "--cluster=big-cluster"]),
        "Context \"new\" created.\n"
    );

    c.fails(
        &["set-context"],
        "you must specify a non-empty context name or --current",
    );
    c.fails(
        &["set-context", "abc", "--current"],
        "you cannot specify both a context name and --current",
    );
    c.ok(&["unset", "current-context"]);
    c.fails(&["set-context", "--current"], "no current context is set");
}
