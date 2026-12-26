//! `kubectl proxy` sends requests as `NewProxyHandler` does
//! (kubectl/pkg/proxy/proxy_server.go): through the rest config's transport,
//! with the server path appended only for `--append-server-path`.

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_kubectl::commands::proxy::{
    serve, server_path_warning, FilterServer, ProxyConfig,
};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

type Heads = Arc<Mutex<Vec<String>>>;

/// Record one request head and answer it.
async fn answer<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S, heads: Heads) {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).await.unwrap_or(0) == 0 {
            return;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).to_lowercase();
    let reply: &[u8] = if head.starts_with("get /redirect ") {
        b"HTTP/1.1 302 Found\r\nlocation: /elsewhere\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    } else {
        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nx-hop: 1\r\nkeep-alive: timeout=5\r\nx-kept: 1\r\nconnection: close, x-hop\r\n\r\nok"
    };
    heads.lock().unwrap().push(head);
    let _ = stream.write_all(reply).await;
    let _ = stream.shutdown().await;
}

async fn upstream() -> (String, Heads) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let heads = Heads::default();
    let h = heads.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(answer(tcp, h.clone()));
        }
    });
    (url, heads)
}

/// A server whose certificate only its own CA vouches for.
async fn tls_upstream() -> (String, Vec<u8>, Heads) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, SanType};
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let mut leaf_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    leaf_params.subject_alt_names = vec![SanType::IpAddress("127.0.0.1".parse().unwrap())];
    let leaf = leaf_params.signed_by(&leaf_key, &ca, &ca_key).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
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
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}", listener.local_addr().unwrap());
    let heads = Heads::default();
    let h = heads.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (acceptor, heads) = (acceptor.clone(), h.clone());
            tokio::spawn(async move {
                if let Ok(tls) = acceptor.accept(tcp).await {
                    answer(tls, heads).await;
                }
            });
        }
    });
    (url, ca.pem().into_bytes(), heads)
}

/// Start the proxy for `client` and send it one raw request.
async fn through_proxy(client: ApiClient, append_server_path: bool, request: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = ProxyConfig {
        address: "127.0.0.1".to_string(),
        port: 0,
        client,
        append_server_path,
        api_prefix: "/".to_string(),
        unix_socket: None,
        static_dir: None,
        static_prefix: "/static/".to_string(),
        keepalive: 0,
    };
    tokio::spawn(serve(listener, config, Some(FilterServer::with_defaults())));
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = vec![0; 4096];
    let n = stream.read(&mut response).await.unwrap();
    String::from_utf8_lossy(&response[..n]).into_owned()
}

fn get(path: &str, headers: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n{headers}\r\n")
}

#[tokio::test]
async fn the_server_is_verified_against_the_kubeconfig_ca() {
    let (url, ca, heads) = tls_upstream().await;
    let token = Some("tok".to_string());
    let client = ApiClient::with_tls(&url, false, Some(ca), None, None, token).unwrap();
    let response = through_proxy(client, false, &get("/api", "")).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(heads.lock().unwrap()[0].contains("authorization: bearer tok\r\n"));
}

#[tokio::test]
async fn the_kubeconfig_credentials_and_impersonation_are_sent() {
    let (url, heads) = upstream().await;
    let client = ApiClient::new(&url, false, None)
        .unwrap()
        .with_basic_auth("u", "p")
        .unwrap()
        .with_extra_headers(vec![("Impersonate-User".to_string(), "bob".to_string())]);
    through_proxy(client, false, &get("/api", "")).await;
    let heads = heads.lock().unwrap();
    assert!(
        heads[0].contains("authorization: basic dtpw\r\n"),
        "{}",
        heads[0]
    );
    assert!(
        heads[0].contains("impersonate-user: bob\r\n"),
        "{}",
        heads[0]
    );
}

#[tokio::test]
async fn a_callers_own_credentials_are_left_alone() {
    let (url, heads) = upstream().await;
    let client = ApiClient::new(&url, false, Some("tok".to_string())).unwrap();
    let request = get("/api", "authorization: Bearer mine\r\n");
    through_proxy(client, false, &request).await;
    let head = heads.lock().unwrap()[0].clone();
    assert!(head.contains("authorization: bearer mine\r\n"), "{head}");
    assert!(!head.contains("bearer tok"), "{head}");
}

#[tokio::test]
async fn the_server_path_is_appended_only_on_request() {
    for (append, line) in [
        (false, "get /api?x=1 http/1.1\r\n"),
        (true, "get /k8s/c1/api?x=1 http/1.1\r\n"),
    ] {
        let (url, heads) = upstream().await;
        let client = ApiClient::new(&format!("{url}/k8s/c1/"), false, None).unwrap();
        through_proxy(client, append, &get("/api?x=1", "")).await;
        let head = heads.lock().unwrap()[0].clone();
        assert!(head.starts_with(line), "{head}");
    }
}

#[tokio::test]
async fn hop_by_hop_headers_are_not_forwarded() {
    let (url, heads) = upstream().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    let request = get(
        "/api",
        "connection: x-nominated\r\nx-nominated: 1\r\nkeep-alive: timeout=5\r\n\
         proxy-connection: keep-alive\r\nproxy-authenticate: Basic\r\n\
         proxy-authorization: Basic eA==\r\nte: trailers, deflate\r\ntrailer: x-t\r\n\
         upgrade: h2c\r\nx-forwarded-for: 10.0.0.1\r\nx-kept: 1\r\n",
    );
    let response = through_proxy(client, false, &request).await.to_lowercase();
    let head = heads.lock().unwrap()[0].clone();
    for name in [
        "connection:",
        "x-nominated:",
        "keep-alive:",
        "proxy-connection:",
        "proxy-authenticate:",
        "proxy-authorization:",
        "trailer:",
        "upgrade:",
    ] {
        assert!(!head.contains(&format!("\r\n{name}")), "{name} in {head}");
    }
    assert!(head.contains("\r\nte: trailers\r\n"), "{head}");
    assert!(head.contains("\r\nx-kept: 1\r\n"), "{head}");
    assert!(
        head.contains("\r\nx-forwarded-for: 10.0.0.1, 127.0.0.1\r\n"),
        "{head}"
    );
    assert!(response.contains("\r\nx-kept: 1\r\n"), "{response}");
    assert!(!response.contains("x-hop"), "{response}");
    assert!(!response.contains("keep-alive"), "{response}");
}

#[tokio::test]
async fn redirects_are_returned_to_the_caller() {
    let (url, heads) = upstream().await;
    let client = ApiClient::new(&url, false, None).unwrap();
    let response = through_proxy(client, false, &get("/redirect", "")).await;
    assert!(response.starts_with("HTTP/1.1 302"), "{response}");
    assert_eq!(heads.lock().unwrap().len(), 1);
}

#[test]
fn a_dropped_server_path_is_warned_about() {
    assert_eq!(
        server_path_warning("https://h:6443/k8s", false).unwrap(),
        "Your kube context contains a server path /k8s, use --append-server-path to automatically append the path to each request"
    );
    assert_eq!(server_path_warning("https://h:6443/k8s", true), None);
    assert_eq!(server_path_warning("https://h:6443/", false), None);
}

/// `responder.Error` (kubectl/pkg/proxy/proxy_server.go) is `http.Error` with
/// status 500 and the error's text.
#[tokio::test]
async fn a_request_that_cannot_be_sent_answers_500_with_the_error() {
    // Nothing listens on the port once the listener is dropped.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let client = ApiClient::new(&url, false, None).unwrap();
    let response = through_proxy(client, false, &get("/api", "")).await;
    assert!(
        response.starts_with("HTTP/1.1 500 Internal Server Error\r\n"),
        "{response}"
    );
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let head = head.to_lowercase();
    assert!(
        head.contains("content-type: text/plain; charset=utf-8"),
        "{head}"
    );
    assert!(head.contains("x-content-type-options: nosniff"), "{head}");
    assert!(body.ends_with('\n'), "{body:?}");
    assert!(!body.contains("Failed to proxy"), "{body:?}");
}
