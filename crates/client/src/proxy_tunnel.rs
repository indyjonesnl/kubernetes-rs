//! The proxy half of a DNS `tls-server-name`.
//!
//! client-go sets `tls.Config.ServerName` (transport/transport.go
//! `TLSConfigFor`) and leaves the request URL, so a proxy (`Config.Proxy`,
//! else `http.ProxyFromEnvironment`, transport/cache.go:129) is asked for the
//! configured server while the override is the SNI and the verified name.
//! reqwest takes the SNI from the URL host, which is also what it asks its
//! proxy to connect to. So the client rewrites the URL host to the override
//! and is pointed at this loopback proxy, which opens a tunnel to the
//! *configured* server through the real proxy.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use base64::Engine as _;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Our client sends its `CONNECT` at once; anyone slower is dropped, so an
/// unauthenticated connection cannot hold the tunnel open.
const HEAD_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });

/// net/http transport.go `dialConn`: a `CONNECT` with no deadline of its own
/// gets one minute.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

/// The real proxy, with its credentials.
#[derive(Debug, Clone)]
pub(crate) struct Upstream {
    kind: Kind,
    host: String,
    port: u16,
}

#[derive(Debug, Clone)]
enum Kind {
    /// `Proxy-Authorization` value, if any.
    Http(Option<String>),
    Https(Option<String>),
    /// Username and password, if any.
    Socks5(Option<(String, String)>),
}

fn basic(user: &str, password: &str) -> String {
    let raw = format!("{user}:{password}");
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(raw)
    )
}

fn unbracket(host: &str) -> &str {
    host.trim_start_matches('[').trim_end_matches(']')
}

impl Upstream {
    /// The kubeconfig `proxy-url` or the environment's proxy.
    pub(crate) fn from_url(url: &reqwest::Url) -> Result<Self> {
        let decode = |s: &str| {
            percent_encoding::percent_decode_str(s)
                .decode_utf8_lossy()
                .into_owned()
        };
        let user = (!url.username().is_empty() || url.password().is_some()).then(|| {
            (
                decode(url.username()),
                decode(url.password().unwrap_or_default()),
            )
        });
        let header = user.as_ref().map(|(u, p)| basic(u, p));
        let (kind, default_port) = match url.scheme() {
            "http" => (Kind::Http(header), 80),
            "https" => (Kind::Https(header), 443),
            "socks5" | "socks5h" => (Kind::Socks5(user), 1080),
            // net/http sends `CONNECT` to any other proxy URL.
            _ => (Kind::Http(header), 80),
        };
        Ok(Self {
            kind,
            host: unbracket(url.host_str().context("proxy URL has no host")?).to_string(),
            port: url.port().unwrap_or(default_port),
        })
    }
}

/// TLS to an `https` proxy. Go's `Transport` uses `TLSClientConfig` for that
/// hop too, `ServerName` included (net/http transport.go `addTLS`), so the
/// proxy's certificate is checked against the override.
pub(crate) type ProxyTls = Box<
    dyn Fn() -> Result<(rustls::ClientConfig, rustls::pki_types::ServerName<'static>)>
        + Send
        + Sync,
>;

struct Route {
    upstream: Upstream,
    /// The configured server, never the override.
    host: String,
    port: u16,
    proxy_tls: ProxyTls,
    /// `Proxy-Authorization` our own client must send: other local users
    /// must not get to spend the real proxy's credentials.
    token: String,
}

/// A running loopback proxy. Dropping it stops accepting; tunnels already open
/// (an exec stream may outlive its client) run until they close.
pub(crate) struct Tunnel {
    url: String,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl Tunnel {
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// Serve on its own thread: clients are built outside a runtime too.
    pub(crate) fn start(
        upstream: Upstream,
        host: &str,
        port: u16,
        proxy_tls: ProxyTls,
    ) -> Result<Self> {
        let listener = std::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .context("binding the proxy tunnel")?;
        listener.set_nonblocking(true)?;
        let password = format!("{:032x}", rand::random::<u128>());
        let url = format!("http://tunnel:{password}@{}", listener.local_addr()?);
        let route = Arc::new(Route {
            upstream,
            host: unbracket(host).to_string(),
            port,
            proxy_tls,
            token: basic("tunnel", &password),
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context("starting the proxy tunnel")?;
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("proxy-tunnel".into())
            .spawn(move || runtime.block_on(serve(listener, route, stopped)))
            .context("starting the proxy tunnel")?;
        Ok(Self {
            url,
            _shutdown: shutdown,
        })
    }
}

async fn serve(
    listener: std::net::TcpListener,
    route: Arc<Route>,
    mut stopped: tokio::sync::oneshot::Receiver<()>,
) {
    let Ok(listener) = TcpListener::from_std(listener) else {
        return;
    };
    let mut tunnels = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((client, _)) = accepted else { break };
                let route = route.clone();
                tunnels.spawn(async move {
                    if let Err(error) = forward(client, &route).await {
                        tracing::debug!(%error, "proxy tunnel failed");
                    }
                });
            }
            Some(_) = tunnels.join_next() => {}
            _ = &mut stopped => break,
        }
    }
    drop(listener);
    while tunnels.join_next().await.is_some() {}
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// Read an HTTP message head, one byte at a time so nothing behind it is
/// consumed.
async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> Result<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        anyhow::ensure!(head.len() < 64 * 1024, "proxy message head too large");
        head.push(stream.read_u8().await?);
    }
    Ok(String::from_utf8_lossy(&head).into_owned())
}

async fn forward(mut client: TcpStream, route: &Route) -> Result<()> {
    let head = tokio::time::timeout(HEAD_TIMEOUT, read_head(&mut client))
        .await
        .context("no request from the tunnel's client")??;
    let authorized = head.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("proxy-authorization") && value.trim() == route.token
        })
    });
    if !authorized {
        client
            .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
            .await?;
        anyhow::bail!("unauthorized connection");
    }
    let connected = tokio::time::timeout(CONNECT_TIMEOUT, connect(route))
        .await
        .context("timed out connecting through the proxy")
        .and_then(|r| r);
    match connected {
        Ok(mut server) => {
            client
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await?;
            tokio::io::copy_bidirectional(&mut client, &mut server).await?;
            Ok(())
        }
        Err(error) => {
            client
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\n\r\n")
                .await?;
            Err(error)
        }
    }
}

/// A stream to the configured server, tunnelled through the real proxy.
async fn connect(route: &Route) -> Result<Box<dyn Stream>> {
    let upstream = &route.upstream;
    let tcp = TcpStream::connect((upstream.host.as_str(), upstream.port)).await?;
    Ok(match &upstream.kind {
        Kind::Http(auth) => Box::new(http_connect(tcp, route, auth.as_deref()).await?),
        Kind::Https(auth) => {
            let (config, name) = (route.proxy_tls)()?;
            let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
                .connect(name, tcp)
                .await
                .context("TLS handshake with the proxy")?;
            Box::new(http_connect(tls, route, auth.as_deref()).await?)
        }
        Kind::Socks5(auth) => Box::new(socks5_connect(tcp, route, auth.as_ref()).await?),
    })
}

async fn http_connect<S: Stream>(mut proxy: S, route: &Route, auth: Option<&str>) -> Result<S> {
    let authority = if route.host.contains(':') {
        format!("[{}]:{}", route.host, route.port)
    } else {
        format!("{}:{}", route.host, route.port)
    };
    let mut request = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(auth) = auth {
        request.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
    }
    request.push_str("\r\n");
    proxy.write_all(request.as_bytes()).await?;
    let head = read_head(&mut proxy).await?;
    let status = head.lines().next().unwrap_or_default();
    anyhow::ensure!(
        status.split_whitespace().nth(1) == Some("200"),
        "proxy refused CONNECT {authority}: {status}"
    );
    Ok(proxy)
}

/// RFC 1928 / 1929, leaving name resolution to the proxy as Go's dialer does.
async fn socks5_connect(
    mut proxy: TcpStream,
    route: &Route,
    auth: Option<&(String, String)>,
) -> Result<TcpStream> {
    let methods: &[u8] = if auth.is_some() { &[0, 2] } else { &[0] };
    proxy.write_all(&[5, methods.len() as u8]).await?;
    proxy.write_all(methods).await?;
    let mut chosen = [0u8; 2];
    proxy.read_exact(&mut chosen).await?;
    anyhow::ensure!(chosen[0] == 5, "not a SOCKS5 proxy");
    match (chosen[1], auth) {
        (0, _) => {}
        (2, Some((user, password))) => {
            let mut request = vec![1, u8::try_from(user.len())?];
            request.extend_from_slice(user.as_bytes());
            request.push(u8::try_from(password.len())?);
            request.extend_from_slice(password.as_bytes());
            proxy.write_all(&request).await?;
            let mut reply = [0u8; 2];
            proxy.read_exact(&mut reply).await?;
            anyhow::ensure!(reply[1] == 0, "SOCKS5 authentication failed");
        }
        _ => anyhow::bail!("no acceptable SOCKS5 authentication method"),
    }
    let mut request = vec![5, 1, 0];
    match route.host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => {
            request.push(1);
            request.extend_from_slice(&ip.octets());
        }
        Ok(IpAddr::V6(ip)) => {
            request.push(4);
            request.extend_from_slice(&ip.octets());
        }
        Err(_) => {
            request.push(3);
            request.push(u8::try_from(route.host.len())?);
            request.extend_from_slice(route.host.as_bytes());
        }
    }
    request.extend_from_slice(&route.port.to_be_bytes());
    proxy.write_all(&request).await?;
    let mut reply = [0u8; 4];
    proxy.read_exact(&mut reply).await?;
    anyhow::ensure!(reply[1] == 0, "SOCKS5 connect failed: code {}", reply[1]);
    // The bound address, which is of no use here.
    let skip = match reply[3] {
        1 => 4,
        4 => 16,
        3 => usize::from(proxy.read_u8().await?),
        other => anyhow::bail!("unknown SOCKS5 address type {other}"),
    };
    proxy.read_exact(&mut vec![0u8; skip + 2]).await?;
    Ok(proxy)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn silent_connection_is_dropped() {
        let upstream = Upstream::from_url(&"http://127.0.0.1:1".parse().unwrap()).unwrap();
        let proxy_tls: ProxyTls = Box::new(|| anyhow::bail!("unused"));
        let tunnel = Tunnel::start(upstream, "server.invalid", 443, proxy_tls).unwrap();
        let url: reqwest::Url = tunnel.url().parse().unwrap();
        let mut silent = TcpStream::connect(("127.0.0.1", url.port().unwrap()))
            .await
            .unwrap();
        silent.write_all(b"CONNECT server").await.unwrap();
        let mut buf = [0u8; 16];
        let read = tokio::time::timeout(HEAD_TIMEOUT * 5, silent.read(&mut buf)).await;
        assert!(matches!(read, Ok(Ok(0) | Err(_))), "{read:?}");
    }
}
