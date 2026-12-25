//! An exec plugin's client certificate is presented on the TLS connection
//! (`UpdateTransportConfig` installs `GetCertHolder`, client-go
//! plugin/pkg/client/auth/exec/exec.go:176-214), and a rotated certificate is
//! presented on the next request (`connTracker.CloseAll`, :326-331).

use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};

use kubernetes_rs_client::exec_auth::{Authenticator, ExecConfig};
use kubernetes_rs_client::http::ApiClient;
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const V1: &str = "client.authentication.k8s.io/v1";

struct ClientIdentity {
    der: CertificateDer<'static>,
    cert_pem: String,
    key_pem: String,
}

fn client_identity() -> ClientIdentity {
    let kp = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["client".into()])
        .unwrap()
        .self_signed(&kp)
        .unwrap();
    ClientIdentity {
        der: cert.der().clone(),
        cert_pem: cert.pem(),
        key_pem: kp.serialize_pem(),
    }
}

/// A TLS api-server that REQUIRES a client certificate chaining to one of
/// `trusted`, answers `{}` and records the DER of the certificate presented.
async fn server(trusted: Vec<CertificateDer<'static>>) -> (u16, Arc<Mutex<Vec<Vec<u8>>>>) {
    let (port, seen, _) = server_alpn(trusted, false).await;
    (port, seen)
}

/// [`server`], optionally offering `h2` next to `http/1.1`; also records the
/// ALPN protocol each connection negotiated.
async fn server_alpn(
    trusted: Vec<CertificateDer<'static>>,
    offer_h2: bool,
) -> (u16, Arc<Mutex<Vec<Vec<u8>>>>, Arc<Mutex<Vec<Vec<u8>>>>) {
    server_with(trusted, offer_h2, false).await
}

/// [`server_alpn`], optionally also accepting a client without a certificate;
/// only requests with one are recorded.
async fn server_with(
    trusted: Vec<CertificateDer<'static>>,
    offer_h2: bool,
    optional: bool,
) -> (u16, Arc<Mutex<Vec<Vec<u8>>>>, Arc<Mutex<Vec<Vec<u8>>>>) {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let server_cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let key = PrivatePkcs8KeyDer::from(server_cert.key_pair.serialize_der());
    let mut roots = rustls::RootCertStore::empty();
    for t in trusted {
        roots.add(t).unwrap();
    }
    let mut verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    );
    if optional {
        verifier = verifier.allow_unauthenticated();
    }
    let verifier = verifier.build().unwrap();
    let mut config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_client_cert_verifier(verifier)
    .with_single_cert(vec![server_cert.cert.der().clone()], key.into())
    .unwrap();
    if offer_h2 {
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    }
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen2 = seen.clone();
    let alpn = Arc::new(Mutex::new(Vec::new()));
    let alpn2 = alpn.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let seen = seen2.clone();
            let alpn = alpn2.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                if let Some(p) = tls.get_ref().1.alpn_protocol() {
                    alpn.lock().unwrap().push(p.to_vec());
                }
                let peer = tls
                    .get_ref()
                    .1
                    .peer_certificates()
                    .and_then(|c| c.first().map(|c| c.as_ref().to_vec()));
                let mut buf = [0u8; 4096];
                let _ = tls.read(&mut buf).await;
                if let Some(p) = peer {
                    seen.lock().unwrap().push(p);
                }
                let body = "{}";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.write_all(resp.as_bytes()).await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (port, seen, alpn)
}

/// A plugin that prints the certificate named by the first line of `current`.
fn plugin(dir: &std::path::Path, ids: &[&ClientIdentity]) -> Arc<Authenticator> {
    for (i, id) in ids.iter().enumerate() {
        let status = serde_json::json!({
            "clientCertificateData": id.cert_pem,
            "clientKeyData": id.key_pem,
        });
        let out =
            format!("{{\"kind\":\"ExecCredential\",\"apiVersion\":\"{V1}\",\"status\":{status}}}");
        std::fs::write(dir.join(format!("out{i}.json")), out).unwrap();
    }
    let p = dir.join("p");
    std::fs::write(
        &p,
        format!(
            "#!/bin/sh\ncat {}/out$(cat {}/current).json\n",
            dir.display(),
            dir.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(dir.join("current"), "0").unwrap();
    let c = ExecConfig {
        api_version: V1.into(),
        command: p.to_string_lossy().into_owned(),
        interactive_mode: "Never".into(),
        ..Default::default()
    };
    Arc::new(Authenticator::with_terminal(&c, None, Box::new(|| false)).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn exec_plugin_client_certificate_is_presented_on_the_connection() {
    let d = tempfile::tempdir().unwrap();
    let id = client_identity();
    let (port, seen) = server(vec![id.der.clone()]).await;
    let c = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_exec_authenticator(plugin(d.path(), &[&id]));
    c.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(seen.lock().unwrap().as_slice(), [id.der.as_ref().to_vec()]);
}

/// Without the plugin the same server rejects the handshake, so the success
/// above is the plugin's certificate and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn without_the_exec_certificate_the_server_refuses() {
    let id = client_identity();
    let (port, seen) = server(vec![id.der.clone()]).await;
    let c = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None).unwrap();
    assert!(c.get::<serde_json::Value>("/api").await.is_err());
    assert!(seen.lock().unwrap().is_empty());
}

/// The streaming client presents it too.
#[tokio::test(flavor = "multi_thread")]
async fn exec_plugin_client_certificate_is_presented_on_watch_streams() {
    let d = tempfile::tempdir().unwrap();
    let id = client_identity();
    let (port, seen) = server(vec![id.der.clone()]).await;
    let c = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_exec_authenticator(plugin(d.path(), &[&id]));
    let _ = c.get_stream("/api?watch=true").await;
    assert_eq!(seen.lock().unwrap().as_slice(), [id.der.as_ref().to_vec()]);
}

/// `UpdateTransportConfig` (exec.go:312-321): a static client certificate
/// takes precedence, the plugin is never run and the static one is presented.
#[tokio::test(flavor = "multi_thread")]
async fn static_client_certificate_takes_precedence_over_exec() {
    let d = tempfile::tempdir().unwrap();
    let static_id = client_identity();
    let exec_id = client_identity();
    let (port, seen) = server(vec![static_id.der.clone(), exec_id.der.clone()]).await;
    let auth = plugin(d.path(), &[&exec_id]);
    // The plugin records that it ran.
    let marker = d.path().join("ran");
    let script = std::fs::read_to_string(d.path().join("p")).unwrap();
    std::fs::write(
        d.path().join("p"),
        script.replacen("\n", &format!("\ntouch {}\n", marker.display()), 1),
    )
    .unwrap();
    let c = ApiClient::with_tls(
        &format!("https://127.0.0.1:{port}"),
        true,
        None,
        Some(static_id.cert_pem.clone().into_bytes()),
        Some(static_id.key_pem.clone().into_bytes()),
        None,
    )
    .unwrap()
    .with_exec_authenticator(auth);
    c.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [static_id.der.as_ref().to_vec()]
    );
    assert!(!marker.exists(), "the exec plugin must not run");
}

/// `roundTripper.RoundTrip` only skips the TOKEN for a request that carries
/// its own `Authorization`; the plugin's certificate is still presented
/// (`GetCertHolder` is independent, exec.go:312-345).
#[tokio::test(flavor = "multi_thread")]
async fn request_authorization_header_does_not_suppress_the_exec_certificate() {
    let d = tempfile::tempdir().unwrap();
    let id = client_identity();
    let (port, seen) = server(vec![id.der.clone()]).await;
    let c = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_extra_headers(vec![("Authorization".into(), "Bearer mine".into())])
        .with_exec_authenticator(plugin(d.path(), &[&id]));
    c.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(seen.lock().unwrap().as_slice(), [id.der.as_ref().to_vec()]);
}

/// The websocket upgrade connection presents the plugin's certificate too
/// (`websocket.RoundTripperFor` -> `TLSConfigFor` reads `GetCertHolder`), and
/// does so over HTTP/1.1 although the server offers h2.
#[tokio::test(flavor = "multi_thread")]
async fn exec_plugin_client_certificate_is_presented_on_the_websocket_upgrade() {
    let d = tempfile::tempdir().unwrap();
    let id = client_identity();
    let (port, seen, alpn) = server_alpn(vec![id.der.clone()], true).await;
    let c = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_exec_authenticator(plugin(d.path(), &[&id]));
    // The server answers with a plain 200, not 101: only the connection matters.
    let resp = c
        .websocket_upgrade_request("/exec", "dGhlIHNhbXBsZSBub25jZQ==", &[])
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(seen.lock().unwrap().as_slice(), [id.der.as_ref().to_vec()]);
    assert_eq!(alpn.lock().unwrap().as_slice(), [b"http/1.1".to_vec()]);
}

/// `GetClientCertificate` (cert_rotation.go): the files are reloaded on each
/// handshake, long before the periodic poll would see them.
#[tokio::test(flavor = "multi_thread")]
async fn a_rotated_certificate_file_is_presented_on_the_next_handshake() {
    let d = tempfile::tempdir().unwrap();
    let (a, b) = (client_identity(), client_identity());
    let (port, seen) = server(vec![a.der.clone(), b.der.clone()]).await;
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let write = |id: &ClientIdentity| {
        std::fs::write(&c, &id.cert_pem).unwrap();
        std::fs::write(&k, &id.key_pem).unwrap();
    };
    write(&a);
    let client = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, std::time::Duration::from_secs(3600))
        .unwrap();
    client.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(seen.lock().unwrap().last(), Some(&a.der.to_vec()));

    write(&b);
    // `cachingCertificateLoader` keeps a load for a second.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    // The handshake that notices the rotation is itself closed (`CloseAll`).
    let _ = client.get::<serde_json::Value>("/api").await;
    client.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(seen.lock().unwrap().last(), Some(&b.der.to_vec()));
}

/// `loadTLSFiles` only reads the files (transport/transport.go): a pair that
/// does not parse fails the handshake, not the construction, and is picked up
/// once it is good.
#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_that_is_bad_at_construction_fails_only_the_handshake() {
    let d = tempfile::tempdir().unwrap();
    let a = client_identity();
    let (port, seen, _) = server_with(vec![a.der.clone()], false, true).await;
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    let client = || ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None).unwrap();
    let hour = std::time::Duration::from_secs(3600);
    assert!(
        client().with_client_cert_files_every(&c, &k, hour).is_err(),
        "a missing file fails at once"
    );

    std::fs::write(&c, "not a certificate").unwrap();
    std::fs::write(&k, &a.key_pem).unwrap();
    let client = client().with_client_cert_files_every(&c, &k, hour).unwrap();
    assert!(client.get::<serde_json::Value>("/api").await.is_err());
    assert!(seen.lock().unwrap().is_empty());

    std::fs::write(&c, &a.cert_pem).unwrap();
    // `cachingCertificateLoader` keeps a failed load for a second too.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    client.get::<serde_json::Value>("/api").await.unwrap();
    assert_eq!(seen.lock().unwrap().last(), Some(&a.der.to_vec()));
}

/// `GetClientCertificate` returns `loadClientCert`'s error
/// (cert_rotation.go), which fails the handshake: no request goes out without
/// the certificate, even to a server that does not require one.
#[tokio::test(flavor = "multi_thread")]
async fn a_certificate_that_fails_to_load_fails_the_handshake() {
    let d = tempfile::tempdir().unwrap();
    let a = client_identity();
    let (port, seen, _) = server_with(vec![a.der.clone()], false, true).await;
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, &a.cert_pem).unwrap();
    std::fs::write(&k, &a.key_pem).unwrap();
    let client = ApiClient::new(&format!("https://127.0.0.1:{port}"), true, None)
        .unwrap()
        .with_client_cert_files_every(&c, &k, std::time::Duration::from_secs(3600))
        .unwrap();
    client.get::<serde_json::Value>("/api").await.unwrap();

    std::fs::write(&c, "not a certificate").unwrap();
    // `cachingCertificateLoader` keeps a load for a second.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert!(client.get::<serde_json::Value>("/api").await.is_err());
    assert_eq!(seen.lock().unwrap().len(), 1);
}
