//! The aggregator's x509 deprecation counters
//! (`kube-aggregator/pkg/apiserver/handler_proxy.go:232`, `metrics.go`), over
//! upstream's test certificates (`apiserver/pkg/util/webhook/certs_test.go`).

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kubernetes_rs_apiserver_aggregator::aggregator::{proxy_request, AggregatorTarget};
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;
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

async fn proxy(port: u16, ca_bundle: Option<&str>) -> StatusCode {
    let target = AggregatorTarget {
        host: "127.0.0.1".to_string(),
        port,
        insecure_skip_tls_verify: ca_bundle.is_none(),
        ca_bundle: ca_bundle.map(|c| c.as_bytes().to_vec()),
        scheme: "https",
        server_name: Some("localhost".to_string()),
    };
    let auth = AuthContext {
        user: UserInfo {
            username: "u".to_string(),
            uid: String::new(),
            groups: Vec::new(),
            extra: Default::default(),
        },
    };
    let req = Request::builder()
        .uri("/apis/g/v1")
        .body(Body::empty())
        .unwrap();
    proxy_request(&target, &auth, req).await.status()
}

#[tokio::test]
async fn deprecated_serving_certificates_are_counted() {
    const MISSING_SAN: &str = "apiserver_kube_aggregator_x509_missing_san_total";
    const INSECURE_SHA1: &str = "apiserver_kube_aggregator_x509_insecure_sha1_total";

    let port = serve(&[SERVER_NO_SAN]).await;
    assert_eq!(proxy(port, Some(CA)).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 0));

    let port = serve(&[SERVER_SHA1, CA_INTER]).await;
    assert_eq!(proxy(port, Some(CA)).await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 1));

    // Every round trip over the cached transport counts.
    let port = serve(&[SERVER_SHA1, CA_INTER]).await;
    assert_eq!(proxy(port, None).await, StatusCode::OK);
    assert_eq!(proxy(port, None).await, StatusCode::OK);
    assert_eq!((counter(MISSING_SAN), counter(INSECURE_SHA1)), (1, 3));
}
