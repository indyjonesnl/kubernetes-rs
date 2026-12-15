//! `tls-server-name` (rest.TLSClientConfig.ServerName, client-go
//! transport/transport.go `TLSConfigFor`): the TLS SNI and the name the server
//! certificate is verified against are the override, the TCP connection goes
//! to the configured server and the request keeps the original authority.

use std::sync::{Arc, Mutex};

use kubernetes_rs_client::http::ApiClient;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Default, Debug)]
struct Seen {
    sni: Option<String>,
    alpn: Option<Vec<u8>>,
    request: String,
}

/// Server presenting a leaf certificate valid only for `leaf_names`, signed by
/// a CA. Returns (port, CA PEM, what the server saw).
async fn spawn(leaf_names: &[&str]) -> (u16, Vec<u8>, Arc<Mutex<Seen>>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    leaf_params.subject_alt_names = leaf_names
        .iter()
        .map(|n| match n.parse::<std::net::IpAddr>() {
            Ok(ip) => rcgen::SanType::IpAddress(ip),
            Err(_) => rcgen::SanType::DnsName(n.to_string().try_into().unwrap()),
        })
        .collect();
    let leaf = leaf_params.signed_by(&leaf_key, &ca, &ca_key).unwrap();
    let mut cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()).into(),
        )
        .unwrap();
    // Offer h2 so an h2-capable client would negotiate it.
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Seen::default()));
    let s2 = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let seen = s2.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                {
                    let (_, conn) = tls.get_ref();
                    let mut s = seen.lock().unwrap();
                    s.sni = conn.server_name().map(str::to_string);
                    s.alpn = conn.alpn_protocol().map(<[u8]>::to_vec);
                }
                let mut buf = vec![0u8; 4096];
                let n = tls.read(&mut buf).await.unwrap_or(0);
                seen.lock().unwrap().request = String::from_utf8_lossy(&buf[..n]).to_lowercase();
                let _ = tls
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                    .await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (port, ca.pem().into_bytes(), seen)
}

fn client(port: u16, ca: Vec<u8>, name: Option<&str>) -> ApiClient {
    ApiClient::with_tls_server_name(
        &format!("https://127.0.0.1:{port}"),
        false,
        Some(ca),
        None,
        None,
        None,
        name,
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn override_sets_sni_and_verification_name_and_keeps_host() {
    // Certificate valid only for the override name, not for 127.0.0.1.
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let c = client(port, ca, Some("kube.example.test"));
    let v: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(v, serde_json::json!({}));
    let s = seen.lock().unwrap();
    assert_eq!(s.sni.as_deref(), Some("kube.example.test"));
    // HTTP/1.1 only: HTTP/2 would send the override as `:authority`.
    assert_ne!(s.alpn.as_deref(), Some(&b"h2"[..]), "{s:?}");
    assert!(s.request.starts_with("get /version"), "{}", s.request);
    assert!(
        s.request.contains(&format!("host: 127.0.0.1:{port}")),
        "{}",
        s.request
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn certificate_matching_only_the_original_host_is_rejected() {
    // Valid for the original host only: verification must use the override.
    let (port, ca, _) = spawn(&["127.0.0.1"]).await;
    let c = client(port, ca, Some("kube.example.test"));
    let r: Result<serde_json::Value, _> = c.get("/version").await;
    assert!(
        r.is_err(),
        "verified against the original host, not the override"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_override_the_url_host_is_verified() {
    let (port, ca, _) = spawn(&["kube.example.test"]).await;
    let c = client(port, ca, None);
    let r: Result<serde_json::Value, _> = c.get("/version").await;
    assert!(r.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_host_is_resolved_per_dial_with_all_addresses() {
    // "localhost" may resolve to ::1 before 127.0.0.1; the server listens on
    // 127.0.0.1 only, so the dial must fall through to the next address.
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let c = ApiClient::with_tls_server_name(
        &format!("https://localhost:{port}"),
        false,
        Some(ca),
        None,
        None,
        None,
        Some("kube.example.test"),
    )
    .unwrap();
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let s = seen.lock().unwrap();
    assert!(
        s.request.contains(&format!("host: localhost:{port}")),
        "{}",
        s.request
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_literal_override_verifies_against_ip_and_dials_configured_server() {
    // Certificate valid only for 192.0.2.10 (the override); the server is at
    // 127.0.0.1, which the connection must still reach.
    let (port, ca, seen) = spawn(&["192.0.2.10"]).await;
    let c = client(port, ca, Some("192.0.2.10"));
    let v: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(v, serde_json::json!({}));
    let s = seen.lock().unwrap();
    assert_eq!(s.sni, None, "no SNI for an IP");
    assert!(
        s.request.contains(&format!("host: 127.0.0.1:{port}")),
        "{}",
        s.request
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_literal_override_sends_no_sni_for_a_dns_configured_host() {
    let (port, ca, seen) = spawn(&["192.0.2.10"]).await;
    let c = ApiClient::with_tls_server_name(
        &format!("https://localhost:{port}"),
        false,
        Some(ca),
        None,
        None,
        None,
        Some("192.0.2.10"),
    )
    .unwrap();
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let s = seen.lock().unwrap();
    assert_eq!(s.sni, None, "{s:?}");
    assert!(
        s.request.contains(&format!("host: localhost:{port}")),
        "{}",
        s.request
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_literal_override_with_insecure_skip_verify_sends_no_sni() {
    // Certificate for neither the override nor the host: accepted, no SNI.
    let (port, _ca, seen) = spawn(&["other.example.test"]).await;
    let c = ApiClient::with_tls_server_name(
        &format!("https://localhost:{port}"),
        true,
        // Ignored when insecure, as in the non-override path.
        Some(b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n".to_vec()),
        None,
        None,
        None,
        Some("192.0.2.10"),
    )
    .unwrap();
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let s = seen.lock().unwrap();
    assert_eq!(s.sni, None, "{s:?}");
    assert!(
        s.request.contains(&format!("host: localhost:{port}")),
        "{}",
        s.request
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_literal_override_rejects_certificate_for_the_original_host() {
    let (port, ca, _) = spawn(&["127.0.0.1"]).await;
    let c = client(port, ca, Some("192.0.2.10"));
    let r: Result<serde_json::Value, _> = c.get("/version").await;
    assert!(r.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_case_override_name_still_maps_to_the_configured_host() {
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let c = client(port, ca, Some("KUBE.Example.Test"));
    let _: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(
        seen.lock().unwrap().sni.as_deref(),
        Some("kube.example.test")
    );
}

#[test]
fn empty_server_name_is_unset() {
    assert!(ApiClient::with_tls_server_name(
        "http://127.0.0.1:1",
        false,
        None,
        None,
        None,
        None,
        Some("")
    )
    .is_ok());
}
