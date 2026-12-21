//! `--etcd-cafile/--etcd-certfile/--etcd-keyfile` plumbing in `src/etcd.rs`
//! (`EtcdTlsConfig`), plus real TLS handshakes against an in-process rustls
//! server. Kept here, not in `src/`: the lib is built with `test = false`.

use kubernetes_rs_storage::etcd::{EtcdStorage, EtcdTlsConfig};
use std::sync::Arc;

fn pem_blob(seed: &[u8]) -> Vec<u8> {
    // Distinctive non-empty payload: from_parts/build do not parse PEM (the
    // api-server validates contents at startup).
    seed.to_vec()
}

#[test]
fn from_parts_all_absent_is_none() {
    assert!(matches!(
        EtcdTlsConfig::from_parts(None, None, None),
        Ok(None)
    ));
}

#[test]
fn from_parts_ca_only_is_some() {
    // A cafile-only flag set is a valid connection (RootCAs verified, no
    // client identity).
    let tls = EtcdTlsConfig::from_parts(None, None, Some(pem_blob(b"ca")))
        .unwrap()
        .unwrap();
    assert!(tls.cert_pem.is_none() && tls.key_pem.is_none());
    assert_eq!(tls.ca_pem.as_deref(), Some(b"ca".as_slice()));
}

#[test]
fn from_parts_half_pair_is_an_error() {
    for (c, k) in [(Some(pem_blob(b"c")), None), (None, Some(pem_blob(b"k")))] {
        let e = EtcdTlsConfig::from_parts(c, k, None).err().unwrap();
        assert!(e.to_string().contains("both be present"), "{e}");
    }
}

#[test]
fn build_reflects_present_parts() {
    let mk = |c: bool, k: bool, ca: bool| EtcdTlsConfig {
        cert_pem: c.then(|| pem_blob(b"c")),
        key_pem: k.then(|| pem_blob(b"k")),
        ca_pem: ca.then(|| pem_blob(b"ca")),
    };
    assert!(mk(false, false, false).build(None).is_none());
    assert!(mk(false, false, true).build(None).is_some());
    assert!(mk(true, true, false).build(None).is_some());
    assert!(mk(true, true, true).build(Some("kine.sock")).is_some());
}

struct Pki {
    ca_pem: String,
    ca_der: Vec<u8>,
    server: (Vec<u8>, Vec<u8>),
    client: (String, String),
}

fn pki() -> Pki {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf = |names: Vec<String>| {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(names)
            .unwrap()
            .signed_by(&key, &ca, &ca_key)
            .unwrap();
        (cert, key)
    };
    let (s_cert, s_key) = leaf(vec!["localhost".into()]);
    let (c_cert, c_key) = leaf(vec!["client".into()]);
    Pki {
        ca_pem: ca.pem(),
        ca_der: ca.der().to_vec(),
        server: (s_cert.der().to_vec(), s_key.serialize_der()),
        client: (c_cert.pem(), c_key.serialize_pem()),
    }
}

/// Accept one TCP connection and run a TLS handshake that requires a client
/// certificate signed by `pki.ca`. Reports whether the handshake succeeded.
async fn mtls_server(pki: &Pki) -> (u16, tokio::task::JoinHandle<bool>) {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(pki.ca_der.clone()))
        .unwrap();
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .build()
    .unwrap();
    let cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![CertificateDer::from(pki.server.0.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pki.server.1.clone())),
        )
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        // Judge the first connection's handshake; bounded so a client that
        // never connects fails the test instead of hanging it.
        let limit = std::time::Duration::from_secs(10);
        let Ok(Ok((tcp, _))) = tokio::time::timeout(limit, listener.accept()).await else {
            return false;
        };
        matches!(
            tokio::time::timeout(limit, acceptor.accept(tcp)).await,
            Ok(Ok(_))
        )
    });
    (port, task)
}

async fn connect(port: u16, tls: EtcdTlsConfig) {
    // No manual `install_default()` here: EtcdStorage must install the process
    // default rustls CryptoProvider itself (both aws-lc-rs and ring are linked, so
    // tonic cannot pick one), or the binaries panic on `--etcd-cafile`.
    // Fails after the handshake (the peer does not speak gRPC); what is under
    // test is whether the TLS layer authenticated.
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        EtcdStorage::new_with_compaction_interval(
            vec![format!("https://localhost:{port}")],
            std::time::Duration::from_secs(0),
            Some(tls),
        ),
    )
    .await;
}

/// CA + client identity: the mTLS handshake completes (upstream `baseConfig`
/// identity + RootCAs).
#[tokio::test]
async fn mtls_handshake_succeeds_with_ca_and_client_identity() {
    let pki = pki();
    let (port, server) = mtls_server(&pki).await;
    let tls = EtcdTlsConfig::from_parts(
        Some(pki.client.0.clone().into_bytes()),
        Some(pki.client.1.clone().into_bytes()),
        Some(pki.ca_pem.clone().into_bytes()),
    )
    .unwrap()
    .unwrap();
    connect(port, tls).await;
    assert!(
        server.await.unwrap(),
        "server must complete the mTLS handshake"
    );
}

/// A server that requires client auth rejects a CA-only client.
#[tokio::test]
async fn mtls_handshake_fails_without_client_identity() {
    let pki = pki();
    let (port, server) = mtls_server(&pki).await;
    let tls = EtcdTlsConfig::from_parts(None, None, Some(pki.ca_pem.clone().into_bytes()))
        .unwrap()
        .unwrap();
    connect(port, tls).await;
    assert!(
        !server.await.unwrap(),
        "no client cert: handshake must fail"
    );
}

/// An untrusted server certificate (client trusts a different CA) fails.
#[tokio::test]
async fn handshake_fails_when_server_cert_is_untrusted() {
    let pki = pki();
    let other = self::pki();
    let (port, server) = mtls_server(&pki).await;
    let tls = EtcdTlsConfig::from_parts(
        Some(pki.client.0.clone().into_bytes()),
        Some(pki.client.1.clone().into_bytes()),
        Some(other.ca_pem.clone().into_bytes()),
    )
    .unwrap()
    .unwrap();
    connect(port, tls).await;
    assert!(
        !server.await.unwrap(),
        "untrusted server: handshake must fail"
    );
}

/// An `https://` endpoint with no `EtcdTlsConfig` at all (no `--etcd-cafile` /
/// `--etcd-certfile` / `--etcd-keyfile`) must fail or succeed cleanly, never
/// panic for want of a process-default rustls CryptoProvider.
#[tokio::test]
async fn https_endpoint_without_tls_flags_does_not_panic() {
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        EtcdStorage::new_with_compaction_interval(
            vec!["https://127.0.0.1:1".to_string()],
            std::time::Duration::from_secs(0),
            None,
        ),
    )
    .await;
    // The outcome is irrelevant (the client connects lazily); reaching this line
    // means constructing the client did not panic.
}
