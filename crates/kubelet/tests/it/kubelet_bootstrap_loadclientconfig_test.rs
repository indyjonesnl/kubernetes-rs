//! Tests for `LoadClientConfig` / `loadRESTClientConfig` /
//! `isClientConfigStillValid`, ported from
//! `pkg/kubelet/certificate/bootstrap/bootstrap_test.go` (`TestLoadClientConfig`,
//! `TestLoadRESTClientConfig`) over the upstream testdata certs.

mod kubelet_bootstrap_loadclientconfig {
    use kubernetes_rs_kubelet::certificate::bootstrap::*;

    const VALID_CRT: &str = include_str!("testdata/bootstrap/mycertvalid.crt");
    const VALID_KEY: &str = include_str!("testdata/bootstrap/mycertvalid.key");
    const INVALID_CRT: &str = include_str!("testdata/bootstrap/mycertinvalid.crt");
    const INVALID_KEY: &str = include_str!("testdata/bootstrap/mycertinvalid.key");

    fn kubeconfig(user: &str) -> String {
        format!(
            "apiVersion: v1\nkind: Config\nclusters:\n\
- cluster:\n    certificate-authority: ca-a.crt\n    server: https://cluster-a.com\n  name: cluster-a\n\
- cluster:\n    server: https://cluster-b.com\n  name: cluster-b\n\
contexts:\n\
- context:\n    cluster: cluster-a\n    namespace: ns-a\n    user: user-a\n  name: context-a\n\
- context:\n    cluster: cluster-b\n    namespace: ns-b\n    user: user-b\n  name: context-b\n\
current-context: context-b\nusers:\n\
- name: user-a\n  user:\n{user}\n- name: user-b\n  user:\n{user}\n"
        )
    }

    /// `clientcmd` flattening: `as*` and `tls-server-name` reach the rest config.
    #[test]
    fn load_rest_client_config_impersonation_and_server_name() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("kc");
        std::fs::write(
            &p,
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://c\n    tls-server-name: sni.example\n\
contexts:\n- name: x\n  context:\n    cluster: c\n    user: u\ncurrent-context: x\nusers:\n- name: u\n  user:\n    as: bob\n    as-uid: u1\n    as-groups: [g1, g2]\n    as-user-extra:\n      k: [v]\n",
        )
        .unwrap();
        let c = load_rest_client_config(&p).unwrap();
        assert_eq!(c.server_name, "sni.example");
        assert_eq!(c.impersonate_user, "bob");
        assert_eq!(c.impersonate_uid, "u1");
        assert_eq!(c.impersonate_groups, vec!["g1", "g2"]);
        assert_eq!(c.impersonate_extra["k"], vec!["v"]);
    }

    /// `AnonymousClientConfig` (rest/config.go:633-655) keeps `ServerName`
    /// and drops every credential.
    #[test]
    fn anonymous_keeps_server_name_and_drops_credentials() {
        let c = RestClientConfig {
            host: "https://h".into(),
            server_name: "sni.example".into(),
            bearer_token: "t".into(),
            impersonate_user: "bob".into(),
            ..Default::default()
        };
        let a = c.anonymous();
        assert_eq!(a.host, "https://h");
        assert_eq!(a.server_name, "sni.example");
        assert!(a.bearer_token.is_empty() && a.impersonate_user.is_empty());
    }

    /// `fileStore.recover` (certificate_store.go:112-140), as `TestRecover`:
    /// an interrupted rotation leaves `updated` and no `current`.
    #[test]
    fn file_store_new_recovers_interrupted_rotation() {
        use std::os::unix::fs::symlink;
        let d = tempfile::tempdir().unwrap();
        let target = d.path().join("kubelet-client-2020-01-01-00-00-00.pem");
        std::fs::write(&target, "x").unwrap();
        let updated = d.path().join("kubelet-client-updated.pem");
        symlink(&target, &updated).unwrap();
        let s = FileStore::new(d.path()).unwrap();
        assert!(!updated.exists() && s.current_path().exists());
        // a regular file in place of the symlink is an error
        std::fs::remove_file(s.current_path()).unwrap();
        std::fs::write(&updated, "x").unwrap();
        assert!(FileStore::new(d.path()).is_err());
    }

    fn setup() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        for (n, c) in [
            ("mycertvalid.crt", VALID_CRT),
            ("mycertvalid.key", VALID_KEY),
            ("mycertinvalid.crt", INVALID_CRT),
            ("mycertinvalid.key", INVALID_KEY),
        ] {
            std::fs::write(d.path().join(n), c).unwrap();
        }
        let cert_user =
            |n: &str| format!("    client-certificate: {n}.crt\n    client-key: {n}.key");
        std::fs::write(
            d.path().join("valid"),
            kubeconfig(&cert_user("mycertvalid")),
        )
        .unwrap();
        std::fs::write(
            d.path().join("invalid"),
            kubeconfig(&cert_user("mycertinvalid")),
        )
        .unwrap();
        std::fs::write(d.path().join("boot"), kubeconfig("    token: mytoken-b")).unwrap();
        d
    }

    fn cfg(host: &str, cert: &str, key: &str, token: &str) -> RestClientConfig {
        RestClientConfig {
            host: host.into(),
            cert_file: cert.into(),
            key_file: key.into(),
            bearer_token: token.into(),
            ..Default::default()
        }
    }

    #[test]
    fn load_client_config_cases() {
        let d = setup();
        let p = |n: &str| d.path().join(n);
        let s = |n: &str| p(n).to_string_lossy().into_owned();
        let certs = tempfile::tempdir().unwrap();
        let store_path = FileStore::new(certs.path())
            .unwrap()
            .current_path()
            .to_string_lossy()
            .into_owned();
        let valid = cfg(
            "https://cluster-b.com",
            &s("mycertvalid.crt"),
            &s("mycertvalid.key"),
            "",
        );

        // bootstrapPath is empty
        let (cert, user) = load_client_config(&p("valid"), None, certs.path()).unwrap();
        assert_eq!((cert, user), (valid.clone(), valid.clone()));

        // bootstrap path is set and the contents of kubeconfigPath are valid
        let (cert, user) = load_client_config(&p("valid"), Some(&p("boot")), certs.path()).unwrap();
        assert_eq!((cert, user), (valid.clone(), valid));

        // bootstrap path is set and the contents of kubeconfigPath are not valid
        let (cert, user) =
            load_client_config(&p("invalid"), Some(&p("boot")), certs.path()).unwrap();
        assert_eq!(cert, cfg("https://cluster-b.com", "", "", "mytoken-b"));
        assert_eq!(
            user,
            cfg("https://cluster-b.com", &store_path, &store_path, "")
        );
        // The kubeconfig on disk now points at the cert store.
        let written = load_rest_client_config(&p("invalid")).unwrap();
        assert_eq!(written, user);
    }

    #[test]
    fn load_client_config_errors() {
        let d = setup();
        let certs = tempfile::tempdir().unwrap();
        let missing = d.path().join("missing");
        let e = load_client_config(&missing, None, certs.path()).unwrap_err();
        assert!(
            e.to_string().starts_with("unable to load kubeconfig:"),
            "{e}"
        );
        // invalid kubeconfig + unreadable bootstrap kubeconfig
        let e = load_client_config(&d.path().join("invalid"), Some(&missing), certs.path())
            .unwrap_err();
        assert!(
            e.to_string()
                .starts_with("unable to load bootstrap kubeconfig:"),
            "{e}"
        );
    }

    #[test]
    fn load_rest_client_config_reads_current_context() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("kubeconfig");
        let data = "apiVersion: v1\nkind: Config\nclusters:\n\
- cluster:\n    certificate-authority: ca-a.crt\n    server: https://cluster-a.com\n  name: cluster-a\n\
- cluster:\n    certificate-authority-data: VGVzdA==\n    server: https://cluster-b.com\n  name: cluster-b\n\
contexts:\n\
- context:\n    cluster: cluster-a\n    namespace: ns-a\n    user: user-a\n  name: context-a\n\
- context:\n    cluster: cluster-b\n    namespace: ns-b\n    user: user-b\n  name: context-b\n\
current-context: context-b\nusers:\n\
- name: user-a\n  user:\n    token: mytoken-a\n\
- name: user-b\n  user:\n    token: mytoken-b\n";
        std::fs::write(&path, data).unwrap();
        let got = load_rest_client_config(&path).unwrap();
        assert_eq!(
            got,
            RestClientConfig {
                host: "https://cluster-b.com".into(),
                ca_data: b"Test".to_vec(),
                bearer_token: "mytoken-b".into(),
                ..Default::default()
            }
        );
    }

    #[test]
    fn is_client_config_still_valid_cases() {
        let d = setup();
        let p = |n: &str| d.path().join(n);
        assert!(is_client_config_still_valid(&p("valid")).unwrap());
        // expired certificate
        assert!(!is_client_config_still_valid(&p("invalid")).unwrap());
        // token-only kubeconfig has no client certificate
        assert!(!is_client_config_still_valid(&p("boot")).unwrap());
        // not exist
        assert!(!is_client_config_still_valid(&p("missing")).unwrap());
        // not a kubeconfig
        std::fs::write(p("garbage"), "{{{").unwrap();
        assert!(!is_client_config_still_valid(&p("garbage")).unwrap());
        // referenced key file missing
        std::fs::remove_file(p("mycertvalid.key")).unwrap();
        assert!(!is_client_config_still_valid(&p("valid")).unwrap());
    }

    /// `tls.X509KeyPair` (transport.go:137) rejects a key that does not belong
    /// to the certificate, so the kubeconfig is not "still valid".
    #[test]
    fn is_client_config_still_valid_rejects_mismatched_key() {
        let d = setup();
        std::fs::write(d.path().join("mycertvalid.key"), INVALID_KEY).unwrap();
        assert!(!is_client_config_still_valid(&d.path().join("valid")).unwrap());
    }
}
