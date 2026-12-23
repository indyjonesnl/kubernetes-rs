//! `ApiClient::with_kubeconfig_credentials`: the current context user's
//! `token`, `tokenFile` and `exec` reach the wire, as they do through
//! clientcmd `getUserIdentificationPartialConfig` (client_config.go:273-314).

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::kubeconfig::KubeConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Answers one request with `{}` and reports its `Authorization` header.
async fn server() -> (String, tokio::task::JoinHandle<Option<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8192];
        let n = sock.read(&mut buf).await.unwrap();
        let head = String::from_utf8_lossy(&buf[..n]).to_string();
        let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
        sock.write_all(resp.as_bytes()).await.unwrap();
        head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("authorization")
                .then(|| v.trim().to_string())
        })
    });
    (url, task)
}

fn kubeconfig(server: &str, user: &str) -> KubeConfig {
    KubeConfig::parse(&format!(
        "apiVersion: v1\nkind: Config\ncurrent-context: c\nclusters:\n- name: c\n  cluster:\n    server: {server}\ncontexts:\n- name: c\n  context:\n    cluster: c\n    user: u\nusers:\n- name: u\n  user:\n{user}"
    ))
    .unwrap()
}

async fn authorization_for(user: &str) -> Option<String> {
    let (url, seen) = server().await;
    let client = ApiClient::new(&url, false, None)
        .unwrap()
        .with_kubeconfig_credentials(&kubeconfig(&url, user))
        .unwrap();
    let _: serde_json::Value = client.get("/x").await.unwrap();
    seen.await.unwrap()
}

#[tokio::test]
async fn inline_token_is_sent() {
    assert_eq!(
        authorization_for("    token: inline\n").await.as_deref(),
        Some("Bearer inline")
    );
}

#[tokio::test]
async fn token_file_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("token");
    std::fs::write(&f, "from-file\n").unwrap();
    let user = format!("    tokenFile: {}\n", f.display());
    assert_eq!(
        authorization_for(&user).await.as_deref(),
        Some("Bearer from-file")
    );
}

#[test]
fn unreadable_token_file_without_a_token_is_an_error() {
    let cfg = kubeconfig("http://h", "    tokenFile: /nonexistent/token\n");
    assert!(ApiClient::new("http://h", false, None)
        .unwrap()
        .with_kubeconfig_credentials(&cfg)
        .is_err());
}

fn exec_user(api_version: &str) -> String {
    format!(
        "    exec:\n      apiVersion: client.authentication.k8s.io/{api_version}\n      command: sh\n      args:\n      - -c\n      - 'echo ''{{\"apiVersion\":\"client.authentication.k8s.io/{api_version}\",\"kind\":\"ExecCredential\",\"status\":{{\"token\":\"from-plugin\"}}}}'''\n"
    )
}

/// `v1beta1` without `interactiveMode` defaults to `IfAvailable`
/// (`SetDefaults_ExecConfig`, clientcmd/api/v1/defaults.go:27-37).
#[tokio::test]
async fn exec_plugin_token_is_sent() {
    assert_eq!(
        authorization_for(&exec_user("v1beta1")).await.as_deref(),
        Some("Bearer from-plugin")
    );
}

/// `validateAuthInfo` (clientcmd/validation.go:327-329).
#[test]
fn v1_exec_without_interactive_mode_is_rejected() {
    let cfg = kubeconfig("http://h", &exec_user("v1"));
    let err = ApiClient::new("http://h", false, None)
        .unwrap()
        .with_kubeconfig_credentials(&cfg)
        .err()
        .unwrap();
    assert!(
        format!("{err:#}").contains("interactiveMode must be specified"),
        "{err:#}"
    );
}

/// `ConfigToExecCluster` (rest/exec.go:31-61): what the plugin reads from
/// `KUBERNETES_EXEC_INFO` with `provideClusterInfo`.
#[tokio::test]
async fn exec_plugin_is_told_about_the_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("info");
    let (url, seen) = server().await;
    let cfg = KubeConfig::parse(&format!(
        r#"
current-context: c
clusters:
- name: c
  cluster:
    server: {url}
    proxy-url: http://proxy:3128
    disable-compression: true
    extensions:
    - name: client.authentication.k8s.io/exec
      extension: {{audience: a}}
contexts:
- name: c
  context: {{cluster: c, user: u}}
users:
- name: u
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1
      interactiveMode: Never
      provideClusterInfo: true
      command: sh
      args:
      - -c
      - 'printf %s "$KUBERNETES_EXEC_INFO" > {out}; echo ''{{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential","status":{{"token":"t"}}}}'''
"#,
        out = out.display()
    ))
    .unwrap();
    let client = ApiClient::new(&url, false, None)
        .unwrap()
        .with_kubeconfig_credentials(&cfg)
        .unwrap();
    let _: serde_json::Value = client.get("/x").await.unwrap();
    seen.await.unwrap();
    let info: serde_json::Value = serde_json::from_slice(&std::fs::read(out).unwrap()).unwrap();
    let cluster = &info["spec"]["cluster"];
    assert_eq!(cluster["server"], url.as_str());
    assert_eq!(cluster["proxy-url"], "http://proxy:3128");
    assert_eq!(cluster["disable-compression"], true);
    assert_eq!(cluster["config"]["audience"], "a");
}

/// The request head the client sends with `user`'s credentials.
async fn request_head_for(user: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8192];
        let n = sock.read(&mut buf).await.unwrap();
        let resp = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
        sock.write_all(resp.as_bytes()).await.unwrap();
        String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase()
    });
    let client = ApiClient::new(&url, false, None)
        .unwrap()
        .with_kubeconfig_credentials(&kubeconfig(&url, user))
        .unwrap();
    let _: serde_json::Value = client.get("/x").await.unwrap();
    task.await.unwrap()
}

fn error_for(user: &str) -> String {
    ApiClient::new("http://h", false, None)
        .unwrap()
        .with_kubeconfig_credentials(&kubeconfig("http://h", user))
        .err()
        .expect("must be rejected")
        .to_string()
}

#[tokio::test]
async fn username_and_password_are_sent_as_basic_auth() {
    let head = request_head_for("    username: u\n    password: p\n").await;
    // base64("u:p"), lowercased with the rest of the head.
    assert!(head.contains("authorization: basic dtpw"), "{head}");
}

/// `validateAuthInfo` (clientcmd/validation.go:264-277, :343-345).
#[test]
fn basic_auth_beside_a_token_is_rejected() {
    for basic in ["    username: u\n    password: p\n", "    password: p\n"] {
        let err = error_for(&format!("    token: t\n{basic}"));
        assert!(err.contains("more than one authentication method"), "{err}");
    }
}

/// `HasBasicAuth` (transport/config.go:105-107) looks at the username only.
#[tokio::test]
async fn a_password_alone_sends_no_authorization() {
    let head = request_head_for("    password: p\n").await;
    assert!(!head.contains("authorization:"), "{head}");
}

#[test]
fn a_username_beside_a_token_file_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("token");
    std::fs::write(&f, "t\n").unwrap();
    let err = error_for(&format!(
        "    tokenFile: {}\n    username: u\n",
        f.display()
    ));
    assert!(err.contains("but not both"), "{err}");
}

#[tokio::test]
async fn the_impersonated_user_is_sent() {
    let head = request_head_for(
        "    as: alice\n    as-uid: u-1\n    as-groups:\n    - g1\n    - g2\n    as-user-extra:\n      example.com/scope:\n      - a\n",
    )
    .await;
    for want in [
        "impersonate-user: alice",
        "impersonate-uid: u-1",
        "impersonate-group: g1",
        "impersonate-group: g2",
        "impersonate-extra-example.com%2fscope: a",
    ] {
        assert!(head.contains(want), "{want}: {head}");
    }
}

/// `validateAuthInfo` (clientcmd/validation.go:348-351).
#[test]
fn impersonating_without_a_user_is_rejected() {
    for user in [
        "    as-uid: u-1\n",
        "    as-groups:\n    - g\n",
        "    as-user-extra:\n      k:\n      - v\n",
    ] {
        let err = error_for(user);
        assert!(
            err.contains("requesting uid, groups or user-extra for u without impersonating a user"),
            "{err}"
        );
    }
}
