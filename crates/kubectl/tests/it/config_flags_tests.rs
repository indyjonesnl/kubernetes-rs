//! Tests for `kubernetes_rs_kubectl::config_flags`, after client-go
//! `clientcmd/loader_test.go` (TestConflictingCurrentContext, TestDeduplicate,
//! TestLoadingGetLoadingPrecedence, TestResolveRelativePaths,
//! TestWarningMissingFiles) and `client_config_test.go` (override precedence).

mod config_flags {
    use clap::Parser;
    use kubernetes_rs_kubectl::config_flags::*;
    use std::path::Path;
    use std::time::Duration;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        flags: ConfigFlags,
    }

    fn flags(args: &[&str]) -> ConfigFlags {
        let mut v = vec!["kubectl"];
        v.extend_from_slice(args);
        Cli::try_parse_from(v).unwrap().flags
    }

    fn write(dir: &Path, name: &str, body: &str) -> String {
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        p.to_string_lossy().into_owned()
    }

    const A: &str = "
apiVersion: v1
kind: Config
current-context: ctx-a
clusters:
- name: c1
  cluster: {server: 'https://a.example:6443', certificate-authority: ca.crt, tls-server-name: from-file}
contexts:
- name: ctx-a
  context: {cluster: c1, user: u1, namespace: ns-a}
users:
- name: u1
  user: {token: file-token, client-certificate: cert.pem, client-key: key.pem, as: file-as}
";
    const B: &str = "
current-context: ctx-b
clusters:
- name: c1
  cluster: {server: 'https://b.example:6443'}
- name: c2
  cluster: {server: 'https://c2.example:6443'}
contexts:
- name: ctx-b
  context: {cluster: c2, user: u1}
";

    #[test]
    fn config_flags_parse_names_and_short_forms() {
        let f = flags(&[
            "-n",
            "ns",
            "-s",
            "https://x",
            "--as",
            "bob",
            "--as-group",
            "g1",
            "--as-group",
            "g2",
            "--as-uid",
            "u-1",
            "--client-certificate",
            "c",
            "--client-key",
            "k",
            "--certificate-authority",
            "ca",
            "--tls-server-name",
            "tls",
            "--request-timeout",
            "5s",
            "--username",
            "u",
            "--password",
            "p",
            "--cluster",
            "c",
            "--user",
            "x",
            "--context",
            "cx",
            "--insecure-skip-tls-verify",
            "--disable-compression",
            "--cache-dir",
            "/c",
            "--kubeconfig",
            "/kc",
            "--token",
            "t",
        ]);
        assert_eq!(f.namespace.as_deref(), Some("ns"));
        assert_eq!(f.impersonate_group, ["g1", "g2"]);
        assert_eq!(f.request_timeout, "5s");
        assert!(f.insecure_skip_tls_verify && f.disable_compression);
        assert_eq!(flags(&[]).request_timeout, "0");
    }

    #[test]
    fn config_flags_loading_rules_env_list_is_split_and_deduplicated() {
        let r = LoadingRules::new_default(Some("/a:/b:/a::/c"), Some(Path::new("/home/x")));
        // filepath.SplitList keeps the empty entry; Load skips it.
        assert_eq!(r.precedence, ["/a", "/b", "", "/c"]);
        let r = LoadingRules::new_default(None, Some(Path::new("/home/x")));
        assert_eq!(r.precedence, ["/home/x/.kube/config"]);
        let mut r = LoadingRules::new_default(Some("/a:/b"), None);
        assert_eq!(r.loading_precedence(), ["/a", "/b"]);
        r.explicit_path = "/explicit".into();
        assert_eq!(r.loading_precedence(), ["/explicit"]);
    }

    #[test]
    fn config_flags_load_merges_first_file_wins_and_resolves_relative_paths() {
        let d = tempfile::tempdir().unwrap();
        let a = write(d.path(), "a", A);
        let b = write(d.path(), "b", B);
        let rules = LoadingRules {
            explicit_path: String::new(),
            precedence: vec![a, String::new(), "/nonexistent/kubeconfig".into(), b],
        };
        let c = rules.load().unwrap();
        // current-context: the first file that sets one.
        assert_eq!(c.current_context, "ctx-a");
        // c1 is defined by both files: the first definition is used whole.
        assert_eq!(c.clusters["c1"].server, "https://a.example:6443");
        // c2 only exists in the second file.
        assert_eq!(c.clusters["c2"].server, "https://c2.example:6443");
        assert!(c.contexts.contains_key("ctx-a") && c.contexts.contains_key("ctx-b"));
        // Relative file references resolve against the kubeconfig's directory.
        let base = d.path().to_string_lossy();
        assert_eq!(
            c.clusters["c1"].certificate_authority,
            format!("{base}/ca.crt")
        );
        assert_eq!(
            c.auth_infos["u1"].client_certificate,
            format!("{base}/cert.pem")
        );
        assert_eq!(c.auth_infos["u1"].client_key, format!("{base}/key.pem"));
    }

    #[test]
    fn config_flags_load_explicit_path_must_exist_and_bad_files_are_errors() {
        let r = LoadingRules {
            explicit_path: "/nonexistent/kc".into(),
            precedence: vec![],
        };
        assert_eq!(
            r.load().unwrap_err(),
            "stat /nonexistent/kc: no such file or directory"
        );
        let d = tempfile::tempdir().unwrap();
        let bad = write(d.path(), "bad", "clusters: [unterminated");
        let r = LoadingRules {
            explicit_path: String::new(),
            precedence: vec![bad.clone()],
        };
        let e = r.load().unwrap_err();
        assert!(
            e.contains(&format!("error loading config file \"{bad}\"")),
            "{e}"
        );
    }

    fn loaded() -> Config {
        let d = tempfile::tempdir().unwrap();
        let a = write(d.path(), "a", A);
        let b = write(d.path(), "b", B);
        let c = LoadingRules {
            explicit_path: String::new(),
            precedence: vec![a, b],
        }
        .load()
        .unwrap();
        d.close().ok();
        c
    }

    #[test]
    fn config_flags_resolve_without_overrides_uses_current_context() {
        let r = resolve(&loaded(), &ConfigOverrides::default()).unwrap();
        assert_eq!(r.cluster.server, "https://a.example:6443");
        assert_eq!(r.namespace, "ns-a");
        assert_eq!(r.auth_info.token, "file-token");
        assert_eq!(r.timeout, None);
    }

    #[test]
    fn config_flags_resolve_overrides_win_and_server_clears_tls_server_name() {
        let ov = flags(&[
            "--server",
            "https://override:1",
            "--token",
            "flag-token",
            "--as",
            "bob",
            "--as-group",
            "g",
            "-n",
            "other",
            "--request-timeout",
            "2m",
        ])
        .to_overrides();
        let r = resolve(&loaded(), &ov).unwrap();
        assert_eq!(r.cluster.server, "https://override:1");
        // --server without --tls-server-name clears the file's value.
        assert_eq!(r.cluster.tls_server_name, "");
        assert_eq!(r.auth_info.token, "flag-token");
        assert_eq!(r.auth_info.impersonate, "bob");
        assert_eq!(r.namespace, "other");
        assert_eq!(r.timeout, Some(Duration::from_secs(120)));
        let ov = flags(&["--tls-server-name", "x"]).to_overrides();
        assert_eq!(
            resolve(&loaded(), &ov).unwrap().cluster.tls_server_name,
            "x"
        );
    }

    #[test]
    fn config_flags_resolve_insecure_clears_ca_and_ca_flag_clears_insecure() {
        let r = resolve(
            &loaded(),
            &flags(&["--insecure-skip-tls-verify"]).to_overrides(),
        )
        .unwrap();
        assert!(r.cluster.insecure_skip_tls_verify);
        assert_eq!(r.cluster.certificate_authority, "");
        let r = resolve(
            &loaded(),
            &flags(&["--certificate-authority", "/my/ca"]).to_overrides(),
        )
        .unwrap();
        assert_eq!(r.cluster.certificate_authority, "/my/ca");
        assert!(!r.cluster.insecure_skip_tls_verify);
    }

    #[test]
    fn config_flags_resolve_named_context_cluster_user_must_exist() {
        let c = loaded();
        let e = |a: &[&str]| resolve(&c, &flags(a).to_overrides()).unwrap_err();
        assert_eq!(e(&["--context", "nope"]), "context \"nope\" does not exist");
        assert_eq!(e(&["--cluster", "nope"]), "cluster \"nope\" does not exist");
        assert_eq!(e(&["--user", "nope"]), "auth info \"nope\" does not exist");
        let r = resolve(&c, &flags(&["--context", "ctx-b"]).to_overrides()).unwrap();
        assert_eq!(r.cluster.server, "https://c2.example:6443");
        assert_eq!(r.namespace, "default");
        // An invalid timeout is rejected with upstream's message.
        assert!(e(&["--request-timeout", "soon"]).starts_with("Invalid timeout value."));
    }

    #[test]
    fn config_flags_client_cert_flag_replaces_file_and_data() {
        let mut c = loaded();
        c.auth_infos.get_mut("u1").unwrap().client_certificate_data = "ZGF0YQ==".into();
        let r = resolve(
            &c,
            &flags(&["--client-certificate", "/my/cert"]).to_overrides(),
        )
        .unwrap();
        assert_eq!(r.auth_info.client_certificate, "/my/cert");
        assert_eq!(r.auth_info.client_certificate_data, "");
    }

    #[test]
    fn config_flags_parse_timeout_matches_clientcmd() {
        assert_eq!(parse_timeout("0").unwrap(), Duration::ZERO);
        assert_eq!(parse_timeout("30").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_timeout("1s").unwrap(), Duration::from_secs(1));
        assert_eq!(parse_timeout("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_timeout("1h30m").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse_timeout("500ms").unwrap(), Duration::from_millis(500));
        for bad in ["-1", "-1s", "abc", "1x", "s", ""] {
            assert!(parse_timeout(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn config_flags_impersonation_headers() {
        let r = resolve(
            &loaded(),
            &flags(&[
                "--as",
                "bob",
                "--as-uid",
                "42",
                "--as-group",
                "g1",
                "--as-group",
                "g2",
                "--as-user-extra",
                "scopes=a",
                "--as-user-extra",
                "scopes=b",
                "--as-user-extra",
                "a/b=c",
                "--as-user-extra",
                "novalue",
            ])
            .to_overrides(),
        )
        .unwrap();
        let h = r.auth_info.impersonation_headers();
        let get = |k: &str| -> Vec<&str> {
            h.iter()
                .filter(|(n, _)| n == k)
                .map(|(_, v)| v.as_str())
                .collect()
        };
        assert_eq!(get("Impersonate-User"), ["bob"]);
        assert_eq!(get("Impersonate-Uid"), ["42"]);
        assert_eq!(get("Impersonate-Group"), ["g1", "g2"]);
        assert_eq!(get("Impersonate-Extra-scopes"), ["a", "b"]);
        // the key is %-escaped like transport.headerKeyEscape
        assert_eq!(get("Impersonate-Extra-a%2Fb"), ["c"]);
        assert!(h.iter().all(|(n, _)| !n.contains("novalue")));
        // No impersonation configured: no headers at all.
        let none = resolve(&loaded(), &ConfigOverrides::default()).unwrap();
        // (the fixture's user has `as: file-as`, so strip it for the negative case)
        let mut a = none.auth_info;
        a.impersonate.clear();
        assert!(a.impersonation_headers().is_empty());
    }

    /// `main.rs` hands the resolved config to `build_api_client`: the global
    /// flags reach the wire as impersonation and bearer headers.
    #[tokio::test]
    async fn config_flags_build_api_client_sends_flags_on_the_wire() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let head = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let h = head.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            *h.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).to_lowercase();
            sock.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
            )
            .await
            .unwrap();
        });
        let server = format!("http://{addr}");
        let r = resolve(
            &Config::default(),
            &flags(&[
                "--server",
                &server,
                "--token",
                "tok",
                "--as",
                "bob",
                "--as-group",
                "g1",
            ])
            .to_overrides(),
        )
        .unwrap();
        let c = build_api_client(&r).unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        let head = head.lock().unwrap().clone();
        assert!(head.contains("authorization: bearer tok"), "{head}");
        assert!(head.contains("impersonate-user: bob"), "{head}");
        assert!(head.contains("impersonate-group: g1"), "{head}");
    }

    /// The cluster's `proxy-url` is `rest.Config.Proxy`
    /// (tools/clientcmd/client_config.go:198-204).
    #[tokio::test]
    async fn config_flags_build_api_client_uses_the_proxy_url() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            sock.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
            )
            .await
            .unwrap();
            String::from_utf8_lossy(&buf[..n]).to_string()
        });
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", "http://apiserver.invalid:6443"]).to_overrides(),
        )
        .unwrap();
        r.cluster.proxy_url = proxy;
        let c = build_api_client(&r).unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        let head = task.await.unwrap();
        assert!(
            head.starts_with("GET http://apiserver.invalid:6443/x "),
            "{head}"
        );
    }

    /// `--request-timeout` reaches the HTTP client (rest.Config.Timeout): a
    /// server that never answers fails the request instead of hanging.
    #[tokio::test]
    async fn config_flags_request_timeout_applies_to_requests() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock); // accept, never respond
            }
        });
        let server = format!("http://{addr}");
        let r = resolve(
            &Config::default(),
            &flags(&["--server", &server, "--request-timeout", "300ms"]).to_overrides(),
        )
        .unwrap();
        let c = build_api_client(&r).unwrap();
        let started = std::time::Instant::now();
        let res: Result<serde_json::Value, _> = c.get("/x").await;
        assert!(res.is_err(), "request must time out");
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert_eq!(
            c.request_timeout(),
            Some(std::time::Duration::from_millis(300))
        );
    }

    /// `--request-timeout` defaults to "0" and zero is no timeout
    /// (config_flags.go:476, rest/config.go `Timeout`): the client carries no
    /// total timeout, and a server slower than a short timeout still answers.
    #[tokio::test]
    async fn config_flags_request_timeout_zero_means_no_timeout() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for extra in [&[][..], &["--request-timeout", "0"][..]] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                sock.write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
                )
                .await
                .unwrap();
            });
            let server = format!("http://{addr}");
            let mut args = vec!["--server", server.as_str()];
            args.extend_from_slice(extra);
            let r = resolve(&Config::default(), &flags(&args).to_overrides()).unwrap();
            let c = build_api_client(&r).unwrap();
            assert_eq!(c.request_timeout(), None, "{extra:?}");
            let _: serde_json::Value = c.get("/x").await.unwrap();
        }
    }

    fn exec_cfg(command: &str) -> kubernetes_rs_client::exec_auth::ExecConfig {
        kubernetes_rs_client::exec_auth::ExecConfig {
            api_version: "client.authentication.k8s.io/v1".into(),
            command: command.into(),
            interactive_mode: "Never".into(),
            ..Default::default()
        }
    }

    /// exec_test.go TestRoundTripper: the plugin's token is sent as the bearer
    /// credential (`UpdateTransportConfig` wires the exec round tripper).
    #[tokio::test]
    async fn config_flags_build_api_client_runs_exec_plugin() {
        use std::os::unix::fs::PermissionsExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let script = write(
            dir.path(),
            "plugin.sh",
            "#!/bin/sh\necho '{\"apiVersion\":\"client.authentication.k8s.io/v1\",\"kind\":\"ExecCredential\",\"status\":{\"token\":\"exec-tok\"}}'\n",
        );
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let head = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let h = head.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap();
            *h.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).to_lowercase();
            sock.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
            )
            .await
            .unwrap();
        });
        let server = format!("http://{addr}");
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", &server]).to_overrides(),
        )
        .unwrap();
        r.auth_info.exec = Some(exec_cfg(&script));
        let c = build_api_client(&r).unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        let head = head.lock().unwrap().clone();
        assert!(head.contains("authorization: bearer exec-tok"), "{head}");
    }

    /// validation_test.go: exec needs command, apiVersion and interactiveMode.
    #[test]
    fn config_flags_build_api_client_validates_exec() {
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", "http://x"]).to_overrides(),
        )
        .unwrap();
        let mut e = exec_cfg("");
        e.interactive_mode = String::new();
        e.api_version = String::new();
        r.auth_info.exec = Some(e);
        let err = build_api_client(&r).err().unwrap();
        assert!(err.contains("command must be specified"), "{err}");
        assert!(err.contains("apiVersion must be specified"), "{err}");
        assert!(err.contains("interactiveMode must be specified"), "{err}");
    }

    /// loader.go ResolveLocalPaths: a relative exec command with a path
    /// separator is relative to the kubeconfig directory.
    #[test]
    fn config_flags_exec_command_with_separator_is_resolved_against_kubeconfig_dir() {
        let dir = tempfile::tempdir().unwrap();
        let kc = write(
            dir.path(),
            "kc",
            "users:\n- name: u\n  user:\n    exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: ./bin/plug\n      interactiveMode: Never\n",
        );
        let c = load_from_file(Path::new(&kc)).unwrap();
        let e = c.auth_infos["u"].exec.as_ref().unwrap();
        assert!(e.command.ends_with("/bin/plug") && Path::new(&e.command).is_absolute());
    }

    #[test]
    fn config_flags_build_api_client_rejects_token_with_basic_auth() {
        let r = resolve(
            &Config::default(),
            &flags(&[
                "--server",
                "http://x",
                "--token",
                "t",
                "--username",
                "u",
                "--password",
                "p",
            ])
            .to_overrides(),
        )
        .unwrap();
        assert_eq!(
            build_api_client(&r).err().unwrap(),
            "username/password or bearer token may be set, but not both"
        );
    }

    #[test]
    fn config_flags_build_api_client_reads_token_file_and_reports_bad_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let tf = write(dir.path(), "token", " from-file \n");
        let r = resolve(
            &Config::default(),
            &flags(&["--server", "http://x"]).to_overrides(),
        )
        .unwrap();
        let mut with_file = ResolvedConfig { ..r.clone() };
        with_file.auth_info.token_file = tf;
        let c = build_api_client(&with_file).unwrap();
        assert_eq!(c.get_token().map(String::as_str), Some("from-file"));

        let mut bad_data = r.clone();
        bad_data.cluster.certificate_authority_data = "!!!notbase64".into();
        assert!(build_api_client(&bad_data)
            .err()
            .unwrap()
            .starts_with("certificate-authority-data: illegal base64 data"));

        // A kubeconfig with both a CA and the insecure flag fails: an
        // unreadable file first (clientcmd `validateClusterInfo`), a readable
        // one, even empty, in `TLSConfigFor` (transport.go:81-82).
        let mut insecure = r;
        insecure.cluster.insecure_skip_tls_verify = true;
        insecure.cluster.certificate_authority = write(dir.path(), "empty.crt", "");
        assert_eq!(
            build_api_client(&insecure).err().unwrap(),
            "specifying a root certificates file with the insecure flag is not allowed"
        );
        insecure.cluster.certificate_authority = "/nonexistent/ca.crt".into();
        assert!(build_api_client(&insecure)
            .err()
            .unwrap()
            .starts_with("open /nonexistent/ca.crt"));
        insecure.cluster.insecure_skip_tls_verify = false;
        assert!(build_api_client(&insecure)
            .err()
            .unwrap()
            .starts_with("open /nonexistent/ca.crt"));
    }

    /// Answers every request with `{}` and reports its `Authorization` header.
    async fn auth_echo_server() -> (String, tokio::sync::mpsc::UnboundedReceiver<Option<String>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap();
                    let head = String::from_utf8_lossy(&buf[..n]).to_string();
                    let auth = head.lines().find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("authorization")
                            .then(|| v.trim().to_string())
                    });
                    let _ = tx.send(auth);
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                        )
                        .await;
                });
            }
        });
        (url, rx)
    }

    /// NewBearerAuthWithRefreshRoundTripper (transport/round_trippers.go:
    /// 290-330): `token` AND `tokenFile` both set still installs the refreshing
    /// file source, the static token is only the fallback bearer. Goes through
    /// `build_api_client` (the construction site), not `with_token_source`.
    #[tokio::test]
    async fn config_flags_build_api_client_token_and_token_file_keeps_refreshing() {
        use kubernetes_rs_client::token_source::{CachingTokenSource, FileTokenSource};
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let tf = write(dir.path(), "token", "old\n");
        let (url, mut seen) = auth_echo_server().await;
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", &url]).to_overrides(),
        )
        .unwrap();
        r.auth_info.token = "fixed".into();
        r.auth_info.token_file = tf.clone();
        let c = build_api_client(&r).unwrap();
        // The file token wins over the static one from the first request on.
        let _: serde_json::Value = c.get("/x").await.unwrap();
        assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer old"));
        // The built-in cache period is a minute; swap in a zero-period source
        // over the same file to observe the rotation.
        let zero = CachingTokenSource::with_parts(
            Arc::new(FileTokenSource::new(&tf, Duration::ZERO)),
            Duration::ZERO,
            Box::new(std::time::Instant::now),
        );
        let c = c.with_token_source(Arc::new(zero));
        std::fs::write(&tf, "new\n").unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer new"));
        // A file that becomes unreadable keeps the last token read
        // (cachingTokenSource.Token, token_source.go:178-190 "Unable to rotate
        // token"); the fixed token is only used while the source never read.
        std::fs::remove_file(&tf).unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer new"));
    }

    /// Both set and the file missing at construction: no initial read since a
    /// bearer exists (round_trippers.go:303), so construction succeeds and the
    /// static token is sent.
    #[tokio::test]
    async fn config_flags_build_api_client_token_with_missing_token_file_falls_back() {
        let (url, mut seen) = auth_echo_server().await;
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", &url]).to_overrides(),
        )
        .unwrap();
        r.auth_info.token = "fixed".into();
        r.auth_info.token_file = "/nonexistent/token".into();
        let c = build_api_client(&r).unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer fixed"));
    }

    /// round_trippers.go:303-312: with no static token the construction-time
    /// read seeds the bearer AND the cache, so a request within the cache
    /// period reuses it instead of reading the file again.
    #[tokio::test]
    async fn config_flags_build_api_client_token_file_read_populates_cache() {
        let dir = tempfile::tempdir().unwrap();
        let tf = write(dir.path(), "token", "A\n");
        let (url, mut seen) = auth_echo_server().await;
        let mut r = resolve(
            &Config::default(),
            &flags(&["--server", &url]).to_overrides(),
        )
        .unwrap();
        r.auth_info.token_file = tf.clone();
        let c = build_api_client(&r).unwrap();
        std::fs::write(&tf, "B\n").unwrap();
        let _: serde_json::Value = c.get("/x").await.unwrap();
        assert_eq!(seen.recv().await.unwrap().as_deref(), Some("Bearer A"));
    }
}
