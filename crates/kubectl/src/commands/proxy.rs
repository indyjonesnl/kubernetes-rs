use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use std::borrow::Cow;
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener};

use hyper::body::{Body as _, Frame, Incoming};
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;

use futures::TryStreamExt;
use http_body_util::{BodyExt, StreamBody};

use super::file_server::{full, serve_file, FileRequest, ReplyBody};

/// Configuration for the kubectl proxy server
pub struct ProxyConfig {
    /// Address to bind to (default: 127.0.0.1)
    pub address: String,
    /// Port to bind to (default: 8001, 0 = random)
    pub port: u16,
    /// The client of the kubeconfig's server: requests are sent to it with
    /// its TLS settings and credentials
    pub client: ApiClient,
    /// Append the server URL's path to each request (`--append-server-path`)
    pub append_server_path: bool,
    /// Prefix to serve the proxied API under (`--api-prefix`)
    pub api_prefix: String,
    /// Unix socket to serve on instead of `address` and `port`
    pub unix_socket: Option<String>,
    /// Directory of static files to serve too (`--www`)
    pub static_dir: Option<String>,
    /// Prefix to serve them under (`--www-prefix`)
    pub static_prefix: String,
    /// `--keepalive`, a Go duration in nanoseconds: the period of the
    /// keepalive probes on an upgraded connection to the server
    pub keepalive: i64,
}

/// `net.Dialer.KeepAlive`: zero is Go's default period and a negative value
/// disables the probes.
fn dialer_keepalive(nanos: i64) -> Option<Duration> {
    match u64::try_from(nanos) {
        Ok(0) => Some(Duration::from_secs(15)),
        Ok(nanos) => Some(Duration::from_nanos(nanos)),
        Err(_) => None,
    }
}

/// `defaultAPIPrefix` (kubectl/pkg/cmd/proxy/proxy.go).
pub const DEFAULT_API_PREFIX: &str = "/";
/// `defaultStaticPrefix` (proxy.go).
pub const DEFAULT_STATIC_PREFIX: &str = "/static/";
/// `defaultPort` (proxy.go).
pub const DEFAULT_PORT: u16 = 8001;

/// The warning of `ProxyOptions.Complete` (proxy.go) about a server path that
/// is going to be dropped.
pub fn server_path_warning(server: &str, append_server_path: bool) -> Option<String> {
    let path = reqwest::Url::parse(server).ok()?.path().to_string();
    (!append_server_path && path != "/").then(|| {
        format!(
            "Your kube context contains a server path {path}, use --append-server-path to automatically append the path to each request"
        )
    })
}

/// `ProxyOptions.Validate` (proxy.go), the check that fails.
pub fn validate(port: u16, unix_socket: Option<&str>) -> Result<()> {
    if port != DEFAULT_PORT && unix_socket.is_some_and(|s| !s.is_empty()) {
        anyhow::bail!("cannot set --unix-socket and --port at the same time");
    }
    Ok(())
}

/// The check of `ProxyOptions.Validate` (proxy.go) on `--www` that only
/// warns.
pub fn static_dir_warning(dir: &str) -> Option<String> {
    if dir.is_empty() {
        return None;
    }
    match std::fs::metadata(dir) {
        Err(err) => Some(format!("Failed to stat static file directory {dir}: {err}")),
        Ok(metadata) if !metadata.is_dir() => {
            Some(format!("Static file directory {dir} is not a directory"))
        }
        Ok(_) => None,
    }
}

/// `DefaultHostAcceptRE` (kubectl/pkg/proxy/proxy_server.go:39).
pub const DEFAULT_HOST_ACCEPT_RE: &str = "^localhost$,^127\\.0\\.0\\.1$,^\\[::1\\]$";
/// `DefaultPathAcceptRE` (proxy_server.go:41).
pub const DEFAULT_PATH_ACCEPT_RE: &str = "^.*";
/// `DefaultPathRejectRE` (proxy_server.go:43, release-1.35.x incl. the
/// `nodes/.*/proxy/run` entry from `3d9d238d6fa`).
pub const DEFAULT_PATH_REJECT_RE: &str =
    "^/api/.*/pods/.*/exec,^/api/.*/pods/.*/attach,^/api/.*/nodes/.*/proxy/run";
/// `DefaultMethodRejectRE` (proxy_server.go:45).
pub const DEFAULT_METHOD_REJECT_RE: &str = "^$";

/// `MakeRegexpArray` (proxy_server.go:63): comma separated regexps; empty
/// string is no regexps.
pub fn make_regexp_array(s: &str) -> Result<Vec<regex::Regex>, regex::Error> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    s.split(',').map(regex::Regex::new).collect()
}

/// `matchesRegexp` (proxy_server.go:88).
pub fn matches_regexp(s: &str, regexps: &[regex::Regex]) -> bool {
    regexps.iter().any(|re| re.is_match(s))
}

/// `extractHost` (proxy_server.go:120): the host part of a `Host` header.
pub fn extract_host(header: &str) -> String {
    // net.SplitHostPort; on error the header is the host.
    if let Some(rest) = header.strip_prefix('[') {
        if let Some((h, port)) = rest.split_once("]:") {
            if !port.contains(':') {
                return h.to_string();
            }
        }
        return header.to_string();
    }
    match header.rsplit_once(':') {
        Some((h, _)) if !h.contains(':') => h.to_string(),
        _ => header.to_string(),
    }
}

/// `FilterServer` (proxy_server.go:50-110): accept/reject requests by path,
/// method and host before they are proxied.
#[derive(Debug, Clone)]
pub struct FilterServer {
    pub accept_paths: Vec<regex::Regex>,
    pub reject_paths: Vec<regex::Regex>,
    pub accept_hosts: Vec<regex::Regex>,
    pub reject_methods: Vec<regex::Regex>,
}

impl FilterServer {
    /// `NewFilter` fields from the `--accept-paths`, `--reject-paths`,
    /// `--accept-hosts` and `--reject-methods` strings.
    pub fn new(
        accept_paths: &str,
        reject_paths: &str,
        accept_hosts: &str,
        reject_methods: &str,
    ) -> Result<Self, regex::Error> {
        Ok(Self {
            accept_paths: make_regexp_array(accept_paths)?,
            reject_paths: make_regexp_array(reject_paths)?,
            accept_hosts: make_regexp_array(accept_hosts)?,
            reject_methods: make_regexp_array(reject_methods)?,
        })
    }

    /// The filter built from the flag defaults.
    pub fn with_defaults() -> Self {
        Self::new(
            DEFAULT_PATH_ACCEPT_RE,
            DEFAULT_PATH_REJECT_RE,
            DEFAULT_HOST_ACCEPT_RE,
            DEFAULT_METHOD_REJECT_RE,
        )
        .expect("default filter regexps compile")
    }

    /// `FilterServer.accept` (proxy_server.go:98).
    pub fn accept(&self, method: &str, path: &str, host: &str) -> bool {
        if matches_regexp(path, &self.reject_paths) {
            return false;
        }
        if matches_regexp(method, &self.reject_methods) {
            return false;
        }
        matches_regexp(path, &self.accept_paths) && matches_regexp(host, &self.accept_hosts)
    }
}

/// Go's `path.Clean`, keeping a trailing slash (`cleanPath`,
/// net/http/server.go).
fn clean_path(path: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            _ => segments.push(segment),
        }
    }
    let mut cleaned = format!("/{}", segments.join("/"));
    if path.ends_with('/') && cleaned != "/" {
        cleaned.push('/');
    }
    cleaned
}

/// Where the mux of `NewServer` sends a request.
#[derive(Debug, PartialEq)]
enum Route<'a> {
    /// 301 to this location.
    Redirect(String),
    NotFound,
    /// The file handler: the unescaped path below `--www-prefix`.
    Static(Vec<u8>),
    /// The API handler: the path its filter matches (`req.URL.Path`, which is
    /// unescaped) and the escaped path it proxies.
    Api {
        path: String,
        forward: Cow<'a, str>,
    },
}

fn unescape(s: &str) -> Cow<'_, str> {
    percent_decode_str(s).decode_utf8_lossy()
}

/// The bytes Go's `shouldEscape` escapes in `encodePath` (net/url/url.go).
pub(super) const PATH_ESCAPED: AsciiSet = NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b',')
    .remove(b'/')
    .remove(b':')
    .remove(b';')
    .remove(b'=')
    .remove(b'@');

/// Go's `url.URL.EscapedPath` of a path without a usable `RawPath`.
fn escape_path(path: &str) -> String {
    utf8_percent_encode(path, &PATH_ESCAPED).to_string()
}

/// Go's `pathUnescape` (net/http/pattern.go), which `parsePattern` applies to
/// each literal segment of a `ServeMux` pattern: a segment with an invalid
/// escape is taken as written.
fn pattern_segment(segment: &str) -> Cow<'_, str> {
    let valid = segment.split('%').skip(1).all(|escape| {
        escape
            .get(..2)
            .is_some_and(|hex| hex.bytes().all(|b| b.is_ascii_hexdigit()))
    });
    if valid {
        unescape(segment)
    } else {
        Cow::Borrowed(segment)
    }
}

/// What follows `prefix` (which ends in a slash) in the escaped `path`, if its
/// leading segments are the prefix's: `ServeMux` unescapes each segment of the
/// pattern and of the path on its own, so `%2F` does not separate two.
fn after_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let mut rest = path;
    for segment in prefix.split_inclusive('/') {
        let (head, tail) = rest.split_once('/')?;
        if unescape(head) != pattern_segment(segment.trim_end_matches('/')) {
            return None;
        }
        rest = tail;
    }
    Some(rest)
}

/// Whether `ServeMux` takes the two patterns as one, which it panics on.
fn same_pattern(a: &str, b: &str) -> bool {
    a.split('/')
        .map(pattern_segment)
        .eq(b.split('/').map(pattern_segment))
}

/// `http.StripPrefix` of the file handler (`newFileHandler`).
fn strip_static_prefix<'a>(path: &str, prefix: &str) -> Route<'a> {
    let decoded: Vec<u8> = percent_decode_str(path).collect();
    // Go sets `RawPath` when the path is not escaped its default way, and
    // then the prefix has to be on that too.
    let raw = std::str::from_utf8(&decoded).map_or(true, |d| escape_path(d) != path);
    match decoded.strip_prefix(prefix.as_bytes()) {
        Some(rest) if !raw || path.starts_with(prefix) => Route::Static(rest.to_vec()),
        _ => Route::NotFound,
    }
}

/// `http.ServeMux` with the pattern `prefix` for the API and `static_prefix`
/// for the files (both ending in a slash; `NewServer`), the longer one that
/// matches winning. The API's is followed by `stripLeaveSlash` unless the
/// prefix starts with `/api` (`NewProxyHandler`, proxy_server.go).
fn route<'a>(method: &str, path: &'a str, prefix: &str, static_prefix: Option<&str>) -> Route<'a> {
    // A CONNECT request's path is not canonicalized.
    let cleaned = (method != "CONNECT").then(|| clean_path(path));
    let asked = cleaned.as_deref().unwrap_or(path);
    let slashed = format!("{asked}/");
    let patterns = [Some(prefix), static_prefix];
    if patterns
        .iter()
        .flatten()
        .any(|p| after_prefix(&slashed, p) == Some(""))
    {
        // `matchOrRedirect`: `cleanPath(u.Path) + "/"`, from the request.
        let location = format!("{}/", clean_path(&unescape(path)));
        return Route::Redirect(escape_path(&location));
    }
    if let Some(cleaned) = cleaned.filter(|c| c != path) {
        // The redirect's `URL.Path` is the escaped path, so it is escaped
        // once more.
        return Route::Redirect(cleaned.replace('%', "%25"));
    }
    let segments = |p: &str| p.matches('/').count();
    let serves_api = after_prefix(path, prefix).is_some();
    if let Some(files) = static_prefix {
        if after_prefix(path, files).is_some()
            && (!serves_api || segments(files) > segments(prefix))
        {
            return strip_static_prefix(path, files);
        }
    }
    if !serves_api {
        return Route::NotFound;
    }
    // Nothing is stripped, so `RawPath` stays valid and is what is sent.
    if prefix == "/" || prefix.starts_with("/api") {
        return Route::Api {
            path: unescape(path).into_owned(),
            forward: Cow::Borrowed(path),
        };
    }
    // `stripLeaveSlash` trims the prefix as it was configured, not as the
    // mux read it, and answers 404 if that trims nothing. It leaves the path
    // empty for the prefix itself.
    let decoded = unescape(path);
    let Some(rest) = decoded.strip_prefix(prefix) else {
        return Route::NotFound;
    };
    let mut stripped = rest.to_string();
    if !stripped.is_empty() && !stripped.starts_with('/') {
        stripped.insert(0, '/');
    }
    let mut forward = escape_path(&stripped);
    if forward.is_empty() {
        forward.push('/');
    }
    Route::Api {
        path: stripped,
        forward: Cow::Owned(forward),
    }
}

/// A response that the proxy makes itself.
fn reply(status: u16, body: &'static str) -> Response<ReplyBody> {
    let mut response = Response::new(full(body));
    *response.status_mut() =
        hyper::StatusCode::from_u16(status).unwrap_or(hyper::StatusCode::INTERNAL_SERVER_ERROR);
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

struct ProxyState {
    /// `--api-prefix`, ending in a slash.
    api_prefix: String,
    /// `--www` and `--www-prefix`, the latter ending in a slash.
    files: Option<(PathBuf, String)>,
    filter: Option<FilterServer>,
    /// The server URL requests are appended to.
    target: String,
    client: ApiClient,
    /// `UpgradeAwareHandler.UpgradeTransport`
    upgrade_transport: reqwest::Client,
}

/// Execute the proxy command: bind, print the address, and serve forever.
pub async fn execute(config: ProxyConfig) -> Result<()> {
    execute_with_filter(config, Some(FilterServer::with_defaults())).await
}

/// [`execute`] with an explicit filter; `None` is `--disable-filter`.
pub async fn execute_with_filter(config: ProxyConfig, filter: Option<FilterServer>) -> Result<()> {
    if let Some(path) = config.unix_socket.clone().filter(|p| !p.is_empty()) {
        let listener = listen_unix(Path::new(&path))?;
        println!("Starting to serve on {path}");
        return serve_unix(listener, config, filter).await;
    }
    let listener = bind_listener(&config).await?;
    let addr = listener.local_addr()?;
    println!("Starting to serve on {}", addr);

    serve(listener, config, filter).await
}

/// Bind a TCP listener according to the config. Exposed for testing.
pub async fn bind_listener(config: &ProxyConfig) -> Result<TcpListener> {
    let addr: SocketAddr = format!("{}:{}", config.address, config.port)
        .parse()
        .context("Invalid bind address")?;
    TcpListener::bind(addr)
        .await
        .context("Failed to bind proxy listener")
}

/// `Server.ListenUnix` (proxy_server.go): replace a stale socket, and create
/// the new one for the user only.
pub fn listen_unix(path: &Path) -> Result<UnixListener> {
    if std::fs::metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
        let _ = std::fs::remove_file(path);
    }
    // SAFETY: `umask` only swaps the process's file creation mask.
    let old_mask = unsafe { libc::umask(0o077) };
    let listener = UnixListener::bind(path);
    // SAFETY: as above.
    unsafe { libc::umask(old_mask) };
    listener.with_context(|| format!("Failed to listen on unix socket {}", path.display()))
}

fn proxy_state(config: ProxyConfig, filter: Option<FilterServer>) -> Result<Arc<ProxyState>> {
    // `ProxyOptions.Complete`.
    let mut api_prefix = config.api_prefix;
    if !api_prefix.ends_with('/') {
        api_prefix.push('/');
    }

    let mut static_prefix = config.static_prefix;
    if !static_prefix.ends_with('/') {
        static_prefix.push('/');
    }
    // `NewServer`: files are served only if asked for.
    let files = config
        .static_dir
        .filter(|dir| !dir.is_empty())
        .map(|dir| (PathBuf::from(dir), static_prefix));
    if let Some((_, static_prefix)) = &files {
        if same_pattern(static_prefix, &api_prefix) {
            anyhow::bail!(
                "--www-prefix {static_prefix:?} conflicts with --api-prefix {api_prefix:?}"
            );
        }
    }

    // `AppendLocationPath` (upgradeaware.go): without it only the scheme and
    // host of the server are used.
    let server = reqwest::Url::parse(config.client.base_url()).context("invalid server URL")?;
    let target = if config.append_server_path {
        server.as_str()
    } else {
        &server[..url::Position::BeforePath]
    };
    let target = target.trim_end_matches('/').to_string();

    let client = config.client.into_forwarding()?;
    let upgrade_transport = client.upgrade_transport(dialer_keepalive(config.keepalive))?;

    Ok(Arc::new(ProxyState {
        api_prefix,
        files,
        filter,
        target,
        client,
        upgrade_transport,
    }))
}

/// `removeHopByHopHeaders` (net/http/httputil/reverseproxy.go): the headers
/// named by `Connection`, then the standard hop-by-hop set.
fn remove_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    let standard = [
        "connection",
        "proxy-connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ];
    for name in nominated.iter().map(String::as_str).chain(standard) {
        headers.remove(name);
    }
}

/// The outgoing headers as `httputil.ReverseProxy.ServeHTTP` builds them for
/// `UpgradeAwareHandler`: no hop-by-hop headers except `Te: trailers`, and the
/// caller's address appended to `X-Forwarded-For`.
fn outgoing_headers(incoming: &HeaderMap, client_ip: Option<IpAddr>) -> HeaderMap {
    let mut headers = incoming.clone();
    // The server's host is sent, not the caller's (`UseLocationHost`).
    headers.remove(header::HOST);
    remove_hop_headers(&mut headers);
    let wants_trailers = incoming
        .get_all(header::TE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("trailers"));
    if wants_trailers {
        headers.insert(header::TE, HeaderValue::from_static("trailers"));
    }
    append_forwarded_for(&mut headers, client_ip);
    headers
}

/// `utilnet.AppendForwardedForHeader`.
fn append_forwarded_for(headers: &mut HeaderMap, client_ip: Option<IpAddr>) {
    let Some(ip) = client_ip else {
        return;
    };
    let ip = ip.to_canonical().to_string();
    let mut chain: Vec<&[u8]> = headers
        .get_all("x-forwarded-for")
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    chain.push(ip.as_bytes());
    if let Ok(value) = HeaderValue::from_bytes(&chain.join(&b", "[..])) {
        headers.insert("x-forwarded-for", value);
    }
}

/// `httpstream.IsUpgradeRequest` (apimachinery/pkg/util/httpstream).
fn is_upgrade_request(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.to_ascii_lowercase().contains("upgrade"))
}

/// `http.Error` of the proxy's `responder.Error` (proxy_server.go).
fn responder_error(message: &str) -> Response<ReplyBody> {
    let mut response = Response::new(full(format!("{message}\n")));
    *response.status_mut() = hyper::StatusCode::INTERNAL_SERVER_ERROR;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

/// `UpgradeAwareHandler.tryUpgrade`
/// (apimachinery/pkg/util/proxy/upgradeaware.go): the request goes to the
/// server with all its headers, and once the server switches protocols the two
/// connections are joined until either ends.
async fn upgrade(
    mut req: Request<Incoming>,
    target_url: &str,
    state: &ProxyState,
    client_ip: Option<IpAddr>,
) -> Response<ReplyBody> {
    let mut headers = req.headers().clone();
    headers.remove(header::HOST);
    append_forwarded_for(&mut headers, client_ip);
    let method = req.method().clone();
    let client_upgrade = hyper::upgrade::on(&mut req);
    let body = (!req.body().is_end_stream()).then(|| reqwest::Body::wrap(req.into_body()));

    let sent =
        state
            .client
            .forward_upgrade(&state.upgrade_transport, method, target_url, headers, body);
    let backend = match sent.await {
        Ok(backend) => backend,
        Err(err) => return responder_error(&format!("{err:#}")),
    };
    let status = backend.status();
    if status != hyper::StatusCode::SWITCHING_PROTOCOLS && status.as_u16() < 400 {
        return responder_error(&format!(
            "invalid upgrade response: status code {}",
            status.as_u16()
        ));
    }
    let mut head = Response::builder().status(status);
    for (key, value) in backend.headers() {
        head = head.header(key, value);
    }
    if status != hyper::StatusCode::SWITCHING_PROTOCOLS {
        // The server's answer is echoed and the connection closed.
        if let Some(headers) = head.headers_mut() {
            headers.remove(header::TRANSFER_ENCODING);
            headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
        let frames = backend
            .bytes_stream()
            .map_ok(Frame::data)
            .map_err(std::io::Error::other);
        return head
            .body(StreamBody::new(frames).boxed_unsync())
            .unwrap_or_else(|err| responder_error(&err.to_string()));
    }
    tokio::spawn(async move {
        let (client, backend) = tokio::join!(client_upgrade, backend.upgrade());
        match (client, backend) {
            (Ok(client), Ok(backend)) => splice(TokioIo::new(client), backend).await,
            (client, backend) => {
                if let Some(err) = client.err() {
                    eprintln!("Unable to hijack response: {err}");
                }
                if let Some(err) = backend.err() {
                    eprintln!("Proxy connection error: {err}");
                }
            }
        }
    });
    head.body(full(""))
        .unwrap_or_else(|err| responder_error(&err.to_string()))
}

/// Copy both ways until one direction ends; dropping the halves closes both
/// connections.
async fn splice<C, B>(client: C, backend: B)
where
    C: AsyncRead + AsyncWrite,
    B: AsyncRead + AsyncWrite,
{
    let (mut client_read, mut client_write) = tokio::io::split(client);
    let (mut backend_read, mut backend_write) = tokio::io::split(backend);
    tokio::select! {
        result = tokio::io::copy(&mut client_read, &mut backend_write) => {
            if let Err(err) = result {
                eprintln!("Error proxying data from client to backend: {err}");
            }
        }
        result = tokio::io::copy(&mut backend_read, &mut client_write) => {
            if let Err(err) = result {
                eprintln!("Error proxying data from backend to client: {err}");
            }
        }
    }
}

fn serve_connection<S>(stream: S, state: Arc<ProxyState>, client_ip: Option<IpAddr>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let service = service_fn(move |req: Request<Incoming>| {
            let state = Arc::clone(&state);
            async move { handle_request(req, &state, client_ip).await }
        });

        let connection = http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades();
        if let Err(err) = connection.await {
            eprintln!("proxy connection error: {}", err);
        }
    });
}

/// Accept connections on the listener and proxy them to the API server.
pub async fn serve(
    listener: TcpListener,
    config: ProxyConfig,
    filter: Option<FilterServer>,
) -> Result<()> {
    let state = proxy_state(config, filter)?;
    loop {
        let (stream, remote_addr) = listener.accept().await?;
        serve_connection(stream, Arc::clone(&state), Some(remote_addr.ip()));
    }
}

/// [`serve`] on a unix socket.
pub async fn serve_unix(
    listener: UnixListener,
    config: ProxyConfig,
    filter: Option<FilterServer>,
) -> Result<()> {
    let state = proxy_state(config, filter)?;
    loop {
        let (stream, _remote_addr) = listener.accept().await?;
        serve_connection(stream, Arc::clone(&state), None);
    }
}

async fn handle_request(
    req: Request<Incoming>,
    state: &ProxyState,
    client_ip: Option<IpAddr>,
) -> Result<Response<ReplyBody>, hyper::Error> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let static_prefix = state.files.as_ref().map(|(_, prefix)| prefix.as_str());
    let routed = route(
        method.as_str(),
        uri.path(),
        &state.api_prefix,
        static_prefix,
    );
    let (path, forward) = match routed {
        Route::Api { path, forward } => (path, forward),
        // The filter is around the API handler only.
        Route::Static(path) => {
            let Some((root, _)) = &state.files else {
                return Ok(reply(404, "404 page not found\n"));
            };
            let root = root.clone();
            let request = FileRequest {
                method,
                path,
                query: uri.query().map(str::to_string),
                headers: req.headers().clone(),
            };
            let served = tokio::task::spawn_blocking(move || serve_file(&root, &request));
            return Ok(served
                .await
                .unwrap_or_else(|_| reply(500, "500 Internal Server Error\n")));
        }
        Route::NotFound => return Ok(reply(404, "404 page not found\n")),
        Route::Redirect(mut location) => {
            if let Some(query) = uri.query() {
                location = format!("{location}?{query}");
            }
            let mut response = reply(301, "");
            if let Ok(value) = hyper::header::HeaderValue::from_str(&location) {
                response
                    .headers_mut()
                    .insert(hyper::header::LOCATION, value);
            }
            return Ok(response);
        }
    };
    // `FilterServer.ServeHTTP` (proxy_server.go:128): 403 unless accepted.
    if let Some(filter) = &state.filter {
        let host_header = req
            .headers()
            .get(hyper::header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| uri.authority().map(|a| a.to_string()))
            .unwrap_or_default();
        let host = extract_host(&host_header);
        if !filter.accept(method.as_str(), &path, &host) {
            return Ok(reply(403, "Forbidden\n"));
        }
    }
    let query = uri.query().map(|q| format!("?{q}")).unwrap_or_default();

    let target_url = format!("{}{forward}{query}", state.target);

    // `UpgradeAwareHandler.ServeHTTP` tries this first.
    if is_upgrade_request(req.headers()) {
        return Ok(upgrade(req, &target_url, state, client_ip).await);
    }

    let headers = outgoing_headers(req.headers(), client_ip);

    // Passed on as it arrives, as `httputil.ReverseProxy` does.
    let body = (!req.body().is_end_stream()).then(|| reqwest::Body::wrap(req.into_body()));

    // Send the request to the API server
    let sent = state.client.forward(method, &target_url, headers, body);
    let upstream_response = match sent.await {
        Ok(resp) => resp,
        // `responder.Error` (kubectl/pkg/proxy/proxy_server.go), the reverse
        // proxy's `ErrorHandler`: log it and answer as `http.Error` does.
        Err(e) => {
            eprintln!("Error while proxying request: {e:#}");
            let mut response = Response::new(full(format!("{e:#}\n")));
            *response.status_mut() = hyper::StatusCode::INTERNAL_SERVER_ERROR;
            for (name, value) in [
                ("content-type", "text/plain; charset=utf-8"),
                ("x-content-type-options", "nosniff"),
            ] {
                response
                    .headers_mut()
                    .insert(name, hyper::header::HeaderValue::from_static(value));
            }
            return Ok(response);
        }
    };

    // Build the response back to the client
    let status = upstream_response.status();
    let mut headers = upstream_response.headers().clone();
    remove_hop_headers(&mut headers);
    let mut response_builder = Response::builder().status(status);
    for (key, value) in headers.iter() {
        response_builder = response_builder.header(key, value);
    }

    // Each piece is written and flushed as it comes, so a watch or a followed
    // log is delivered while it lasts (`FlushInterval`,
    // apimachinery/pkg/util/proxy/upgradeaware.go). A failure part of the way
    // ends the connection.
    let frames = upstream_response
        .bytes_stream()
        .map_ok(Frame::data)
        .map_err(std::io::Error::other);
    let response = response_builder
        .body(StreamBody::new(frames).boxed_unsync())
        .unwrap();

    Ok(response)
}
