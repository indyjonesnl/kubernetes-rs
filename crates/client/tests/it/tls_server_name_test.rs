//! `tls-server-name` (rest.TLSClientConfig.ServerName, client-go
//! transport/transport.go `TLSConfigFor`): the TLS SNI and the name the server
//! certificate is verified against are the override, the TCP connection goes
//! to the configured server and the request keeps the original authority.

use std::sync::{Arc, Mutex};

use kubernetes_rs_client::http::{ApiClient, TransportOptions};
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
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
    let (port, ca, seen, _) = spawn_with_acceptor(leaf_names).await;
    (port, ca, seen)
}

/// [`spawn`], plus the server's TLS acceptor for a second TLS endpoint.
async fn spawn_with_acceptor(
    leaf_names: &[&str],
) -> (u16, Vec<u8>, Arc<Mutex<Seen>>, tokio_rustls::TlsAcceptor) {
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
    let mut cfg = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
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
    let second = acceptor.clone();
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
    (port, ca.pem().into_bytes(), seen, second)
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
        None,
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

/// What a proxy was asked for.
#[derive(Default, Debug, Clone)]
struct Asked {
    /// The `CONNECT` request head, or the SOCKS5 `host:port`.
    target: String,
    /// SNI of the TLS to the proxy itself.
    sni: Option<String>,
}

/// Splice `client` to the test server, whatever name the proxy was given.
async fn splice(mut client: impl AsyncRead + AsyncWrite + Unpin, target: &str) {
    let port: u16 = target.rsplit(':').next().unwrap().parse().unwrap();
    let mut upstream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
}

async fn serve_connect(mut client: impl AsyncRead + AsyncWrite + Unpin, asked: Arc<Mutex<Asked>>) {
    let mut buf = vec![0u8; 4096];
    let n = client.read(&mut buf).await.unwrap_or(0);
    let head = String::from_utf8_lossy(&buf[..n]).to_string();
    let Some(target) = head.split_whitespace().nth(1).map(str::to_string) else {
        return;
    };
    asked.lock().unwrap().target = head;
    client
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .await
        .unwrap();
    splice(client, &target).await;
}

/// A CONNECT proxy, over TLS when given an acceptor.
async fn connect_proxy(tls: Option<tokio_rustls::TlsAcceptor>) -> (String, Arc<Mutex<Asked>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scheme = if tls.is_some() { "https" } else { "http" };
    let url = format!("{scheme}://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Asked::default()));
    let a2 = asked.clone();
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let asked = a2.clone();
            let tls = tls.clone();
            tokio::spawn(async move {
                match tls {
                    Some(acceptor) => {
                        let Ok(client) = acceptor.accept(client).await else {
                            return;
                        };
                        asked.lock().unwrap().sni =
                            client.get_ref().1.server_name().map(str::to_string);
                        serve_connect(client, asked).await;
                    }
                    None => serve_connect(client, asked).await,
                }
            });
        }
    });
    (url, asked)
}

/// A SOCKS5 proxy without authentication that only takes a domain name.
async fn socks5_proxy() -> (String, Arc<Mutex<Asked>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("socks5://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Asked::default()));
    let a2 = asked.clone();
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut greeting = [0u8; 3];
        client.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 1, 0]);
        client.write_all(&[5, 0]).await.unwrap();
        let mut request = [0u8; 5];
        client.read_exact(&mut request).await.unwrap();
        assert_eq!(&request[..4], &[5, 1, 0, 3]);
        let mut rest = vec![0u8; usize::from(request[4]) + 2];
        client.read_exact(&mut rest).await.unwrap();
        let (name, port) = rest.split_at(rest.len() - 2);
        let target = format!(
            "{}:{}",
            String::from_utf8_lossy(name),
            u16::from_be_bytes([port[0], port[1]])
        );
        a2.lock().unwrap().target = target.clone();
        client
            .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
            .await
            .unwrap();
        splice(client, &target).await;
    });
    (url, asked)
}

/// A client for `server.invalid`, which only a proxy can reach, with the
/// override the certificate is for.
fn proxied_client(port: u16, ca: Vec<u8>, proxy_url: Option<String>) -> ApiClient {
    ApiClient::with_transport_options(
        &format!("https://server.invalid:{port}"),
        false,
        Some(ca),
        None,
        None,
        None,
        &TransportOptions {
            tls_server_name: Some("kube.example.test".to_string()),
            proxy_url,
            ..Default::default()
        },
    )
    .unwrap()
}

/// The server saw the override as SNI and the configured server as `Host`.
fn assert_server_saw_override(seen: &Mutex<Seen>, port: u16) {
    let s = seen.lock().unwrap();
    assert_eq!(s.sni.as_deref(), Some("kube.example.test"));
    assert!(
        s.request.contains(&format!("host: server.invalid:{port}")),
        "{}",
        s.request
    );
}

/// `Config.Proxy` and `TLSClientConfig.ServerName` are independent: the proxy
/// is asked for the configured server, the override is the SNI and the
/// verified name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_proxy_is_asked_for_the_server_and_the_override_is_sent_as_sni() {
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let (proxy, asked) = connect_proxy(None).await;
    let proxy = proxy.replace("http://", "http://us%40er:secret@");
    let c = proxied_client(port, ca, Some(proxy));
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let head = asked.lock().unwrap().target.clone();
    assert!(
        head.starts_with(&format!("CONNECT server.invalid:{port} HTTP/1.1\r\n")),
        "{head}"
    );
    // base64("us@er:secret")
    assert!(
        head.contains("Proxy-Authorization: Basic dXNAZXI6c2VjcmV0"),
        "{head}"
    );
    assert_server_saw_override(&seen, port);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn socks5_proxy_resolves_the_server_and_the_override_is_sent_as_sni() {
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let (proxy, asked) = socks5_proxy().await;
    let c = proxied_client(port, ca, Some(proxy));
    let _: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(
        asked.lock().unwrap().target,
        format!("server.invalid:{port}")
    );
    assert_server_saw_override(&seen, port);
}

/// Go's transport applies `ServerName` to the TLS of an `https` proxy too
/// (net/http transport.go `addTLS`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn https_proxy_is_verified_against_the_override_name() {
    // One CA signs both the server and the proxy certificate.
    let (port, ca, seen, proxy_tls) = spawn_with_acceptor(&["kube.example.test"]).await;
    let (proxy, asked) = connect_proxy(Some(proxy_tls)).await;
    let c = proxied_client(port, ca, Some(proxy));
    let _: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(
        asked.lock().unwrap().sni.as_deref(),
        Some("kube.example.test")
    );
    assert_server_saw_override(&seen, port);
}

/// Run `test` of this binary again with `env` set: the proxy variables are
/// process-wide.
fn rerun_with_env(test: &str, env: &[(&str, &str)]) {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args([
        "--exact",
        &format!("tls_server_name_test::{test}"),
        "--nocapture",
    ]);
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
        "REQUEST_METHOD",
    ] {
        command.env_remove(name);
    }
    let output = command
        .env("ENV_PROXY_CHILD", "1")
        .envs(env.iter().copied())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// `NO_PROXY` is matched against the configured server, never the override.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn environment_proxy_is_asked_for_the_server() {
    if std::env::var_os("ENV_PROXY_CHILD").is_none() {
        // The proxy's address is only known in the child: see there.
        rerun_with_env("environment_proxy_is_asked_for_the_server", &[]);
        return;
    }
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let (proxy, asked) = connect_proxy(None).await;
    // nextest and `rerun_with_env` give this test its own process.
    std::env::set_var("HTTPS_PROXY", proxy);
    // A leading dot does not exclude the domain itself in Go.
    std::env::set_var("NO_PROXY", "kube.example.test,.server.invalid");
    let c = proxied_client(port, ca, None);
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let head = asked.lock().unwrap().target.clone();
    assert!(
        head.starts_with(&format!("CONNECT server.invalid:{port} HTTP/1.1\r\n")),
        "{head}"
    );
    assert_server_saw_override(&seen, port);
}

/// Go never proxies a loopback server from the environment, whatever name the
/// URL was rewritten to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn environment_proxy_is_not_used_for_a_loopback_server() {
    if std::env::var_os("ENV_PROXY_CHILD").is_none() {
        rerun_with_env(
            "environment_proxy_is_not_used_for_a_loopback_server",
            &[("HTTPS_PROXY", "http://127.0.0.1:1")],
        );
        return;
    }
    let (port, ca, seen) = spawn(&["kube.example.test"]).await;
    let c = client(port, ca, Some("kube.example.test"));
    let _: serde_json::Value = c.get("/version").await.unwrap();
    assert_eq!(
        seen.lock().unwrap().sni.as_deref(),
        Some("kube.example.test")
    );
}

/// Without an override the environment proxy is chosen the same way, its
/// credentials included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn environment_proxy_applies_as_go_reads_it_without_an_override() {
    if std::env::var_os("ENV_PROXY_CHILD").is_none() {
        rerun_with_env(
            "environment_proxy_applies_as_go_reads_it_without_an_override",
            &[],
        );
        return;
    }
    let (port, ca, _) = spawn(&["server.invalid"]).await;
    let (proxy, asked) = connect_proxy(None).await;
    std::env::set_var(
        "HTTPS_PROXY",
        proxy.replace("http://", "http://user:secret@"),
    );
    std::env::set_var("NO_PROXY", ".server.invalid");
    let c = client_for("server.invalid", port, ca);
    let _: serde_json::Value = c.get("/version").await.unwrap();
    let head = asked.lock().unwrap().target.to_lowercase();
    // base64("user:secret")
    assert!(
        head.contains("proxy-authorization: basic dxnlcjpzzwnyzxq="),
        "{head}"
    );
}

fn client_for(host: &str, port: u16, ca: Vec<u8>) -> ApiClient {
    ApiClient::with_tls(
        &format!("https://{host}:{port}"),
        false,
        Some(ca),
        None,
        None,
        None,
    )
    .unwrap()
}

/// Go refuses `HTTP_PROXY` in a CGI environment for every request, redirected
/// ones included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirect_onto_a_refused_cgi_proxy_fails() {
    if std::env::var_os("ENV_PROXY_CHILD").is_none() {
        rerun_with_env(
            "redirect_onto_a_refused_cgi_proxy_fails",
            &[
                ("REQUEST_METHOD", "GET"),
                ("HTTP_PROXY", "http://127.0.0.1:1"),
            ],
        );
        return;
    }
    let (_, ca, _, acceptor) = spawn_with_acceptor(&["127.0.0.1"]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let _ = tls.read(&mut [0u8; 4096]).await;
        let _ = tls
            .write_all(b"HTTP/1.1 302 Found\r\nlocation: http://other.invalid/\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await;
        let _ = tls.shutdown().await;
    });
    let c = client_for("127.0.0.1", port, ca);
    let r = c.get_raw_with_headers("/version", &[]).await;
    let error = format!("{:#}", r.map(|r| r.status).unwrap_err());
    assert!(error.contains("CGI environment"), "{error}");
}

/// `TLSConfigFor` (client-go transport/transport.go:81-82).
#[test]
fn ca_with_insecure_fails_construction() {
    let with_ca = |ca: &[u8]| {
        ApiClient::with_tls(
            "https://127.0.0.1:1",
            true,
            Some(ca.to_vec()),
            None,
            None,
            None,
        )
    };
    assert_eq!(
        with_ca(b"ca").err().unwrap().to_string(),
        "specifying a root certificates file with the insecure flag is not allowed"
    );
    // `HasCA` is true for a configured CA file that is empty.
    assert!(with_ca(b"").is_err());
}

/// `HasCA` from a kubeconfig: a configured CA file counts whatever it holds,
/// an unreadable one is an error, and an empty value is unset.
#[test]
fn kubeconfig_ca_presence() {
    use kubernetes_rs_client::kubeconfig::KubeConfig;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("empty.crt"), "").unwrap();
    let load = |cluster: &str| {
        let path = dir.path().join("kc");
        std::fs::write(
            &path,
            format!(
                "apiVersion: v1\nkind: Config\ncurrent-context: x\nclusters:\n- name: c\n  cluster:\n    server: https://127.0.0.1:1\n    {cluster}\ncontexts:\n- name: x\n  context:\n    cluster: c\n    user: u\nusers:\n- name: u\n  user: {{}}\n"
            ),
        )
        .unwrap();
        KubeConfig::load_from_file_resolved(path.to_str().unwrap()).unwrap()
    };
    let ca = load("certificate-authority: empty.crt")
        .get_ca_cert_pem()
        .unwrap();
    assert_eq!(ca, Some(Vec::new()));
    assert!(ApiClient::with_tls("https://127.0.0.1:1", true, ca, None, None, None).is_err());
    let missing = load("certificate-authority: missing.crt");
    assert!(missing.get_ca_cert_pem().is_err());
    // The insecure flag override ignores an unreadable file, and only that.
    assert!(missing.get_ca_cert_pem_under_override(false).is_err());
    assert_eq!(missing.get_ca_cert_pem_under_override(true).unwrap(), None);
    assert!(load("certificate-authority-data: '!!!'")
        .get_ca_cert_pem_under_override(true)
        .is_err());
    let mut no_context = load("certificate-authority: missing.crt");
    no_context.current_context = "absent".into();
    assert!(no_context.get_ca_cert_pem_under_override(true).is_err());
    assert_eq!(
        load("certificate-authority-data: \"\"")
            .get_ca_cert_pem()
            .unwrap(),
        None
    );
}
