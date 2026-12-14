//! Unit tests moved from `src/serving_tls.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{anyhow, Result};
    pub use kubernetes_rs_middleware::PeerCertificates;
    pub use std::sync::Arc;
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet::serving_tls::*;

    // Regression for #1644: the kubelet API port must be servable over TLS.
    // Before the fix it bound plain HTTP (`axum::serve(TcpListener)`), so a
    // vanilla api-server's HTTPS proxy to `/containerLogs` failed and cascaded
    // across NodeConformance. Assert the serving config builds from a
    // self-signed cert (cert-gen + rustls wiring intact).
    #[tokio::test]
    async fn builds_a_tls_serving_config() {
        let cfg = kubelet_serving_tls("kubernetes-rs-node");
        assert!(
            cfg.is_ok(),
            "kubelet serving TLS config must build, got {:?}",
            cfg.err()
        );
    }
    // `--tls-cert-file`/`--tls-private-key-file`: a supplied pair is served
    // instead of a generated self-signed one (cmd/kubelet/app/server.go).
    #[tokio::test]
    async fn builds_a_tls_serving_config_from_files() {
        let ck = rcgen::generate_simple_self_signed(vec!["node-1".to_string()]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("serving.crt");
        let key = dir.path().join("serving.key");
        std::fs::write(&cert, ck.cert.pem()).unwrap();
        std::fs::write(&key, ck.key_pair.serialize_pem()).unwrap();
        let cfg = kubelet_serving_tls_with_options(
            "node-1",
            None,
            Some((cert.to_str().unwrap(), key.to_str().unwrap())),
        );
        assert!(cfg.is_ok(), "got {:?}", cfg.err());
        let missing = kubelet_serving_tls_with_options(
            "node-1",
            None,
            Some(("/nonexistent.crt", "/nonexistent.key")),
        );
        assert!(missing.is_err());
    }

    // --- tlsMinVersion / tlsCipherSuites (server.go InitializeTLS) ---

    #[derive(Debug)]
    struct AcceptAny;
    impl rustls::client::danger::ServerCertVerifier for AcceptAny {
        fn verify_server_cert(
            &self,
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &[rustls::pki_types::CertificateDer<'_>],
            _: &rustls::pki_types::ServerName<'_>,
            _: &[u8],
            _: rustls::pki_types::UnixTime,
        ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error>
        {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }
        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
        {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &rustls::pki_types::CertificateDer<'_>,
            _: &rustls::DigitallySignedStruct,
        ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error>
        {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }
        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::aws_lc_rs::default_provider()
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    /// In-memory handshake; returns the negotiated (version, suite) or the error.
    async fn handshake(
        policy: Option<&kubernetes_rs_common::tls::TlsPolicy>,
        client_versions: &[&'static rustls::SupportedProtocolVersion],
        client_suites: Option<Vec<rustls::SupportedCipherSuite>>,
    ) -> std::result::Result<(rustls::ProtocolVersion, rustls::SupportedCipherSuite), rustls::Error>
    {
        let cfg = kubelet_serving_tls_with_policy("node-1", None, None, policy).unwrap();
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        if let Some(s) = client_suites {
            provider.cipher_suites = s;
        }
        let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(client_versions)
            .unwrap()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAny))
            .with_no_client_auth();
        let mut client = rustls::ClientConnection::new(
            Arc::new(client_cfg),
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = rustls::ServerConnection::new(cfg.get_inner()).unwrap();
        while client.is_handshaking() || server.is_handshaking() {
            let mut buf = Vec::new();
            client.write_tls(&mut buf).unwrap();
            if !buf.is_empty() {
                server.read_tls(&mut buf.as_slice()).unwrap();
                server.process_new_packets()?;
            }
            let mut buf = Vec::new();
            server.write_tls(&mut buf).unwrap();
            if !buf.is_empty() {
                client.read_tls(&mut buf.as_slice()).unwrap();
                client.process_new_packets()?;
            }
        }
        Ok((
            client.protocol_version().unwrap(),
            client.negotiated_cipher_suite().unwrap(),
        ))
    }

    // Ported from cliflag.TLSVersion / TLSCipherSuites usage in
    // InitializeTLS: empty means TLS 1.2, unknown names fail startup.
    #[test]
    fn tls_policy_parses_like_initialize_tls() {
        let p = tls_policy(&[], "").unwrap();
        assert!(!p.tls13_only && p.cipher_suites.is_empty());
        assert!(tls_policy(&[], "VersionTLS13").unwrap().tls13_only);
        assert!(tls_policy(&[], "VersionTLS12").is_ok());
        assert!(tls_policy(&[], "foo").is_err());
        assert!(tls_policy(&["foo".to_string()], "").is_err());
        let p = tls_policy(
            &["TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256".to_string()],
            "VersionTLS12",
        )
        .unwrap();
        assert_eq!(p.cipher_suites.len(), 1);
    }

    #[tokio::test]
    async fn min_version_tls13_rejects_tls12_clients() {
        let policy = tls_policy(&[], "VersionTLS13").unwrap();
        assert!(handshake(Some(&policy), &[&rustls::version::TLS12], None)
            .await
            .is_err());
        let (v, _) = handshake(Some(&policy), &[&rustls::version::TLS13], None)
            .await
            .unwrap();
        assert_eq!(v, rustls::ProtocolVersion::TLSv1_3);
    }

    #[tokio::test]
    async fn default_policy_accepts_tls12() {
        let (v, _) = handshake(None, &[&rustls::version::TLS12], None)
            .await
            .unwrap();
        assert_eq!(v, rustls::ProtocolVersion::TLSv1_2);
    }

    // `tlsConfig.CipherSuites` constrains TLS 1.2: a client offering only
    // other suites cannot connect, one offering the allowed suite can.
    #[tokio::test]
    async fn cipher_suites_constrain_tls12() {
        use rustls::crypto::aws_lc_rs::cipher_suite as cs;
        let policy = tls_policy(
            &["TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384".to_string()],
            "VersionTLS12",
        )
        .unwrap();
        let denied = handshake(
            Some(&policy),
            &[&rustls::version::TLS12],
            Some(vec![cs::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256]),
        )
        .await;
        assert!(denied.is_err());
        let (_, suite) = handshake(
            Some(&policy),
            &[&rustls::version::TLS12],
            Some(vec![
                cs::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
                cs::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
            ]),
        )
        .await
        .unwrap();
        assert_eq!(suite, cs::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384);
    }
}
