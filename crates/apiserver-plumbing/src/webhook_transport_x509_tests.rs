//! The x509 deprecation counters and audit annotations of a webhook call,
//! over upstream's own test certificates
//! (`staging/src/k8s.io/apiserver/pkg/util/webhook/certs_test.go`), with the
//! cases of `webhook_test.go` `TestWebhookClientConfig` and
//! `x509metrics/server_cert_deprecations_test.go`.

use super::*;
use axum::body::Body;
use axum::routing::any;
use axum::Router;
use kubernetes_rs_admission_webhook::auth_info::ClientCredentials;
use kubernetes_rs_admission_webhook::transport::WebhookTarget;
use kubernetes_rs_apiserver_core::audit::{with_audit, AuditConfig, Policy};
use kubernetes_rs_common::audit::{AuditBackend, AuditEvent};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::rustls;
use tower::ServiceExt;

const MISSING_SAN: &str = "apiserver_webhooks_x509_missing_san_total";
const INSECURE_SHA1: &str = "apiserver_webhooks_x509_insecure_sha1_total";

const CA: &str = include_str!("testdata/x509metrics/ca.pem");
const CA_INTER: &str = include_str!("testdata/x509metrics/ca-inter.pem");
const CA_INTER_SHA1: &str = include_str!("testdata/x509metrics/ca-inter-sha1.pem");
const KEY: &str = include_str!("testdata/x509metrics/server-key.pem");
const SERVER: &str = include_str!("testdata/x509metrics/server.pem");
const SERVER_NO_SAN: &str = include_str!("testdata/x509metrics/server-no-san.pem");
const SERVER_SHA1: &str = include_str!("testdata/x509metrics/server-sha1.pem");
const SERVER_INTER_SHA1: &str = include_str!("testdata/x509metrics/server-inter-sha1.pem");

struct Capture(Mutex<Vec<AuditEvent>>);

#[async_trait::async_trait]
impl AuditBackend for Capture {
    async fn log(&self, event: AuditEvent) -> Result<(), String> {
        self.0.lock().unwrap().push(event);
        Ok(())
    }
    async fn flush(&self) -> Result<(), String> {
        Ok(())
    }
}

fn counter(name: &str) -> u64 {
    prometheus::default_registry()
        .gather()
        .iter()
        .find(|f| f.name() == name)
        .map_or(0, |f| f.get_metric()[0].get_counter().value() as u64)
}

/// A one-answer HTTPS server presenting `chain`.
async fn serve(chain: &[&str]) -> u16 {
    let certs = chain
        .iter()
        .map(|c| rustls::pki_types::CertificateDer::from(pem::parse(c).unwrap().into_contents()))
        .collect();
    let key =
        rustls::pki_types::PrivateKeyDer::Pkcs1(pem::parse(KEY).unwrap().into_contents().into());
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

/// Calls the webhook from inside an audited request; returns whether the call
/// succeeded and the request's audit annotations.
async fn call(chain: &[&str]) -> (bool, Vec<(String, String)>) {
    let port = serve(chain).await;
    let sink = Arc::new(Capture(Mutex::new(Vec::new())));
    let cfg = Arc::new(AuditConfig {
        policy: Policy::from_yaml(
            "apiVersion: audit.k8s.io/v1\nkind: Policy\nrules:\n- level: Metadata\n",
        )
        .unwrap(),
        sink: sink.clone(),
    });
    let ok = Arc::new(Mutex::new(false));
    let seen = ok.clone();
    let app = Router::new()
        .fallback(any(move || {
            let seen = seen.clone();
            async move {
                let target = WebhookTarget::from_url(format!("https://localhost:{port}/hook"));
                let credentials = ClientCredentials::default();
                let result = EgressWebhookTransport::new(None)
                    .post_json(WebhookHttpRequest {
                        target: &target,
                        body: b"{}".to_vec(),
                        timeout: Duration::from_secs(10),
                        ca_bundle: Some(CA.as_bytes()),
                        credentials: &credentials,
                    })
                    .await;
                *seen.lock().unwrap() = result.is_ok();
            }
        }))
        .layer(axum::middleware::from_fn(move |req, next| {
            with_audit(cfg.clone(), req, next)
        }));
    let request = axum::extract::Request::builder()
        .uri("/api/v1/namespaces/default/pods")
        .body(Body::empty())
        .unwrap();
    app.oneshot(request).await.unwrap();
    let annotations = sink
        .0
        .lock()
        .unwrap()
        .last()
        .and_then(|e| e.annotations.clone())
        .unwrap_or_default()
        .into_iter()
        .filter(|(k, _)| k.contains("invalid-cert.kubernetes.io"))
        .collect();
    let ok = *ok.lock().unwrap();
    (ok, annotations)
}

#[tokio::test]
async fn deprecated_serving_certificates_are_counted_and_annotated() {
    let san = (
        "missing-san.invalid-cert.kubernetes.io/localhost".to_string(),
        "relies on a legacy Common Name field instead of the SAN extension for subject validation"
            .to_string(),
    );
    let sha1 = (
        "insecure-sha1.invalid-cert.kubernetes.io/localhost".to_string(),
        "uses an insecure SHA-1 signature".to_string(),
    );

    let (ok, annotations) = call(&[SERVER]).await;
    assert!(ok, "a properly signed certificate is accepted");
    assert_eq!(annotations, []);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (0, 0));

    let (ok, annotations) = call(&[SERVER_NO_SAN]).await;
    assert!(!ok);
    assert_eq!(annotations, [san]);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 0));

    let (ok, annotations) = call(&[SERVER_SHA1, CA_INTER]).await;
    assert!(!ok);
    assert_eq!(annotations, std::slice::from_ref(&sha1));
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 1));

    let (ok, annotations) = call(&[SERVER_INTER_SHA1, CA_INTER_SHA1]).await;
    assert!(!ok);
    assert_eq!(annotations, [sha1]);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 2));

    // Untrusted for another reason: the SHA-1 intermediate is not presented.
    let (ok, annotations) = call(&[SERVER_INTER_SHA1]).await;
    assert!(!ok);
    assert_eq!(annotations, []);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 2));
}
