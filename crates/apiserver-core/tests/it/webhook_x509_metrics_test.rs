//! The x509 deprecation counters of the generic webhook clients
//! (`NewGenericWebhook`, `apiserver/pkg/util/webhook/webhook.go:89-92`), over
//! upstream's test certificates (`util/webhook/certs_test.go`).

use base64::Engine;
use kubernetes_rs_apiserver_core::authorization_webhook::{WebhookClientConfig, WebhookHttp};
use kubernetes_rs_apiserver_core::token_webhook::new_webhook_token_authenticator;
use kubernetes_rs_middleware::secure_serving::webhook::Backoff;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const CA: &str = include_str!("../../../apiserver-plumbing/src/testdata/x509metrics/ca.pem");
const CA_INTER: &str =
    include_str!("../../../apiserver-plumbing/src/testdata/x509metrics/ca-inter.pem");
const KEY: &str =
    include_str!("../../../apiserver-plumbing/src/testdata/x509metrics/server-key.pem");
const SERVER_NO_SAN: &str =
    include_str!("../../../apiserver-plumbing/src/testdata/x509metrics/server-no-san.pem");
const SERVER_SHA1: &str =
    include_str!("../../../apiserver-plumbing/src/testdata/x509metrics/server-sha1.pem");

fn counter(name: &str) -> u64 {
    prometheus::default_registry()
        .gather()
        .iter()
        .find(|f| f.name() == name)
        .map_or(0, |f| f.get_metric()[0].get_counter().value() as u64)
}

/// A one-answer-per-connection HTTPS server presenting `chain`.
async fn serve(chain: &[&str]) -> u16 {
    let certs = chain
        .iter()
        .flat_map(|c| rustls_pemfile::certs(&mut c.as_bytes()).collect::<Vec<_>>())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = rustls_pemfile::private_key(&mut KEY.as_bytes())
        .unwrap()
        .unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            if let Ok(mut tls) = acceptor.accept(stream).await {
                let mut buf = [0u8; 4096];
                let _ = tls.read(&mut buf).await;
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                    )
                    .await;
                let _ = tls.shutdown().await;
            }
        }
    });
    port
}

/// A webhook kubeconfig for the server on `port`.
fn kubeconfig(port: u16, cluster: &str) -> String {
    let path = std::env::temp_dir().join(format!("x509-kubeconfig-{}", uuid::Uuid::new_v4()));
    std::fs::write(
        &path,
        format!(
            "apiVersion: v1\nkind: Config\nclusters:\n- name: w\n  cluster:\n    server: https://localhost:{port}/hook\n    {cluster}\nusers:\n- name: u\n  user: {{}}\ncontexts:\n- name: c\n  context: {{cluster: w, user: u}}\ncurrent-context: c\n"
        ),
    )
    .unwrap();
    path.to_string_lossy().into_owned()
}

fn client(port: u16, cluster: &str) -> (WebhookHttp, WebhookClientConfig) {
    let config = WebhookClientConfig::load(kubeconfig(port, cluster).as_ref()).unwrap();
    (WebhookHttp::for_config(&config).unwrap(), config)
}

#[tokio::test]
async fn deprecated_serving_certificates_are_counted() {
    const MISSING_SAN: &str = "apiserver_webhooks_x509_missing_san_total";
    const INSECURE_SHA1: &str = "apiserver_webhooks_x509_insecure_sha1_total";
    let ca = format!(
        "certificate-authority-data: {}",
        base64::engine::general_purpose::STANDARD.encode(CA)
    );
    let body = serde_json::json!({});

    let (http, config) = client(serve(&[SERVER_NO_SAN]).await, &ca);
    assert!(http.post_json(&config, &body).await.is_err());
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 0));

    let (http, config) = client(serve(&[SERVER_SHA1, CA_INTER]).await, &ca);
    assert!(http.post_json(&config, &body).await.is_err());
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 1));

    // Every round trip to a server presenting a SHA-1 certificate counts
    // (`CheckPeerCertificates`), resumed TLS sessions included.
    let (http, config) = client(
        serve(&[SERVER_SHA1, CA_INTER]).await,
        "insecure-skip-tls-verify: true",
    );
    http.post_json(&config, &body).await.unwrap();
    http.post_json(&config, &body).await.unwrap();
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 3));

    // `CheckPeerCertificates` also sees a certificate without a SAN that an
    // unverified connection accepts.
    let (http, config) = client(
        serve(&[SERVER_NO_SAN]).await,
        "insecure-skip-tls-verify: true",
    );
    http.post_json(&config, &body).await.unwrap();
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (2, 3));

    // The token review webhook is a `NewGenericWebhook` too
    // (`tokenReviewInterfaceFromConfig`).
    for (chain, want) in [
        (&[SERVER_NO_SAN][..], (3, 3)),
        (&[SERVER_SHA1, CA_INTER][..], (3, 4)),
    ] {
        let port = serve(chain).await;
        let auth = new_webhook_token_authenticator(
            &kubeconfig(port, &ca),
            "v1",
            Duration::ZERO,
            Backoff::default_auth_webhook(),
            Vec::new(),
        )
        .unwrap();
        assert!(auth.authenticate_token("t").await.is_err());
        assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), want);
    }
}
