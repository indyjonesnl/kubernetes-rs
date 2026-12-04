//! `DynamicServingCertificateController.GetConfigForClient`
//! (tlsconfig.go:102-119): a client that sends no SNI gets the certificate
//! mapped to the IP it connected to, when that IP is specifically mapped by
//! name (`--tls-sni-cert-key=ip.crt,ip.key:127.0.0.1`).

use std::sync::Arc;

use axum::Router;
use kubernetes_rs_middleware::secure_serving::serve::{
    serve, SecureServingInfo, ServingCert, TlsVersion,
};
use kubernetes_rs_middleware::secure_serving::sni::NamedCertKey;
use rustls::pki_types::{CertificateDer, ServerName};

fn self_signed(cn: &str, ip: &str) -> rcgen::CertifiedKey {
    let mut p = rcgen::CertificateParams::new(vec![ip.to_string()]).unwrap();
    p.distinguished_name = rcgen::DistinguishedName::new();
    p.distinguished_name.push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = p.self_signed(&key).unwrap();
    rcgen::CertifiedKey {
        cert,
        key_pair: key,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_sni_client_gets_the_certificate_mapped_to_the_connected_ip() {
    let serving = self_signed("serving", "127.0.0.1");
    let ip_cert = self_signed("ip-cert", "127.0.0.1");
    let dir = tempfile::tempdir().unwrap();
    let cert_file = dir.path().join("ip.crt");
    let key_file = dir.path().join("ip.key");
    std::fs::write(&cert_file, ip_cert.cert.pem()).unwrap();
    std::fs::write(&key_file, ip_cert.key_pair.serialize_pem()).unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let info = SecureServingInfo {
        listener,
        cert: Some(ServingCert::Static {
            cert_pem: serving.cert.pem().into_bytes(),
            key_pem: serving.key_pair.serialize_pem().into_bytes(),
        }),
        cipher_suites: vec![],
        min_tls_version: TlsVersion::Tls12,
        disable_http2: false,
        http2_max_streams_per_connection: 0,
        client_cas: vec![],
        sni_cert_keys: vec![NamedCertKey {
            names: vec!["127.0.0.1".to_string()],
            cert_file: cert_file.to_string_lossy().into_owned(),
            key_file: key_file.to_string_lossy().into_owned(),
        }],
    };
    let server = serve(Router::new(), info).unwrap();

    // The client connects to an IP literal, so it sends no SNI.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ip_cert.cert.der().clone()).unwrap();
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let name = ServerName::try_from("127.0.0.1").unwrap();
    // Verification succeeds only if the IP-mapped certificate was served: the
    // default serving certificate is not in the client's trust store.
    let tls = connector.connect(name, tcp).await.unwrap();
    let presented: &CertificateDer<'_> = &tls.get_ref().1.peer_certificates().unwrap()[0];
    assert_eq!(presented.as_ref(), ip_cert.cert.der().as_ref());

    server.handle.shutdown();
}
