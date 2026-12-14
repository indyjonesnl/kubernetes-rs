//! Rotation of the kubelet client identity: upstream builds its transport with
//! `ReloadTLSFiles: true` (kubelet_client.go:118-122), so a replaced
//! certificate/key is picked up without a restart. Here every kubelet
//! connection builds its TLS config (`kubelet_tls_config`, and with it the
//! connector, `kubelet_proxy_connector`) from a fresh read of the configured
//! files. This test proves it end to end: a server requiring client
//! authentication sees identity A, the files are replaced, and the next
//! connection presents identity B.
//!
//! The in-process path configuration is a process-global `OnceLock`, so this
//! is its own integration-test binary with a single test.

use kubernetes_rs_streamproxy::*;
use std::sync::Arc;

#[tokio::test]
async fn next_connection_presents_the_replaced_identity() {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // One CA; two client identities (A, B) and a server cert, all signed by it.
    let ca_key = KeyPair::generate().unwrap();
    let mut p = CertificateParams::new(Vec::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = p.self_signed(&ca_key).unwrap();
    let leaf = |name: &str| {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .signed_by(&key, &ca, &ca_key)
            .unwrap();
        (cert, key)
    };
    let (a_cert, a_key) = leaf("client-a");
    let (b_cert, b_key) = leaf("client-b");
    let (s_cert, s_key) = leaf("localhost");

    // Server: requires a client cert from `ca`, reports the peer's leaf DER.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(ca.der().to_vec())).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .build()
    .unwrap();
    let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![CertificateDer::from(s_cert.der().to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(s_key.serialize_der())),
        )
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                if let Ok(tls) = acceptor.accept(tcp).await {
                    let peer = tls.get_ref().1.peer_certificates().unwrap()[0].to_vec();
                    let _ = tx.send(peer);
                }
            });
        }
    });

    let dir = std::env::temp_dir().join(format!("kc-rot-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("c.crt"), dir.join("c.key"));
    std::fs::write(&cert, a_cert.pem()).unwrap();
    std::fs::write(&key, a_key.serialize_pem()).unwrap();
    set_kubelet_client_paths(cert.clone(), key.clone()).unwrap();

    let connect = || async {
        let cfg = kubelet_tls_config(false).unwrap();
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        tokio_rustls::TlsConnector::from(Arc::new(cfg))
            .connect(name, tcp)
            .await
            .unwrap()
    };

    let _c1 = connect().await;
    assert_eq!(
        rx.recv().await.unwrap(),
        a_cert.der().to_vec(),
        "first: identity A"
    );

    std::fs::write(&cert, b_cert.pem()).unwrap();
    std::fs::write(&key, b_key.serialize_pem()).unwrap();
    let _c2 = connect().await;
    assert_eq!(
        rx.recv().await.unwrap(),
        b_cert.der().to_vec(),
        "after rotation: identity B"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
