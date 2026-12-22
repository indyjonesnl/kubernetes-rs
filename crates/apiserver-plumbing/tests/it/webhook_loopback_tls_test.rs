//! The loopback client's TLS (apiserver/pkg/server/config_selfclient.go
//! `NewLoopbackClientConfig`): the loopback certificate is the CA, the server
//! name is `apiserver-loopback-client` (SNI selects the certificate and the
//! client verifies against it), and a webhook `caBundle` only adds trust: a
//! certificate that does not verify is never accepted. Both webhook transports.

use kubernetes_rs_admission_webhook::auth_info::ClientCredentials;
use kubernetes_rs_admission_webhook::transport::{
    ReqwestTransport, WebhookHttpRequest, WebhookTarget, WebhookTransport,
};
use kubernetes_rs_apiserver_plumbing::webhook_transport::EgressWebhookTransport;
use kubernetes_rs_common::tls::{install_loopback_cert, TlsConfig, LOOPBACK_CLIENT_SERVER_NAME};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A one-route TLS server built like the api-server's serving config: its
/// default certificate is for `other.example`; the loopback certificate is
/// served for SNI `apiserver-loopback-client`.
async fn serve() -> (u16, String) {
    let loopback_ca = install_loopback_cert().unwrap();
    let default = TlsConfig::generate_self_signed("other", vec!["other.example".into()]).unwrap();
    let default_pem = default.cert_pem.clone().unwrap();
    let cfg = default.into_server_config().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(sock).await else {
                    return;
                };
                let mut buf = vec![0u8; 4096];
                let _ = tls.read(&mut buf).await;
                let _ = tls
                    .write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}",
                    )
                    .await;
                let _ = tls.shutdown().await;
            });
        }
    });
    let _ = default_pem;
    (port, loopback_ca)
}

async fn post(
    t: &dyn WebhookTransport,
    port: u16,
    creds: &ClientCredentials,
    ca_bundle: Option<&[u8]>,
) -> Result<u16, String> {
    let target = WebhookTarget::from_url(format!("https://127.0.0.1:{port}/x"));
    t.post_json(WebhookHttpRequest {
        target: &target,
        body: b"{}".to_vec(),
        timeout: Duration::from_secs(5),
        ca_bundle,
        credentials: creds,
    })
    .await
    .map(|r| r.status)
    .map_err(|e| format!("{} {:?}", e.message, e.causes))
}

fn transports() -> Vec<(&'static str, Box<dyn WebhookTransport>)> {
    vec![
        ("reqwest", Box::new(ReqwestTransport)),
        ("egress", Box::new(EgressWebhookTransport::new(None))),
    ]
}

#[tokio::test]
async fn loopback_ca_and_server_name_verify() {
    let (port, ca) = serve().await;
    let creds = ClientCredentials {
        bearer_token: Some("t".into()),
        tls_ca_pem: Some(ca.into_bytes()),
        tls_server_name: Some(LOOPBACK_CLIENT_SERVER_NAME.into()),
        ..Default::default()
    };
    for (name, t) in transports() {
        assert_eq!(
            post(t.as_ref(), port, &creds, None).await,
            Ok(200),
            "{name}"
        );
    }
}

#[tokio::test]
async fn loopback_ca_without_the_server_name_is_rejected() {
    // Verification stays on: the default certificate is not signed by the
    // loopback CA and is not for this name.
    let (port, ca) = serve().await;
    let creds = ClientCredentials {
        tls_ca_pem: Some(ca.into_bytes()),
        ..Default::default()
    };
    for (name, t) in transports() {
        assert!(
            post(t.as_ref(), port, &creds, None).await.is_err(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn ca_bundle_adds_trust_but_never_disables_verification() {
    let (port, _) = serve().await;
    // An unrelated CA in the caBundle: the server certificate must be refused
    // (it used to be accepted through `danger_accept_invalid_certs`).
    let other = TlsConfig::generate_self_signed("x", vec!["x.example".into()]).unwrap();
    let bundle = other.cert_pem.unwrap();
    for (name, t) in transports() {
        assert!(
            post(
                t.as_ref(),
                port,
                &Default::default(),
                Some(bundle.as_bytes())
            )
            .await
            .is_err(),
            "{name}"
        );
    }
}
