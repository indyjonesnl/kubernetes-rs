use anyhow::{Context, Result};
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use std::borrow::Cow;
use std::net::SocketAddr;
use std::os::unix::fs::FileTypeExt;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener};

use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;

use http_body_util::{BodyExt, Full};

/// Configuration for the kubectl proxy server
pub struct ProxyConfig {
    /// Address to bind to (default: 127.0.0.1)
    pub address: String,
    /// Port to bind to (default: 8001, 0 = random)
    pub port: u16,
    /// API server URL to proxy to
    pub api_server: String,
    /// Bearer token for authentication
    pub token: Option<String>,
    /// Skip TLS verification when connecting to API server
    pub skip_tls_verify: bool,
    /// Prefix to serve the proxied API under (`--api-prefix`)
    pub api_prefix: String,
    /// Unix socket to serve on instead of `address` and `port`
    pub unix_socket: Option<String>,
}

/// `defaultAPIPrefix` (kubectl/pkg/cmd/proxy/proxy.go).
pub const DEFAULT_API_PREFIX: &str = "/";
/// `defaultPort` (proxy.go).
pub const DEFAULT_PORT: u16 = 8001;

/// `ProxyOptions.Validate` (proxy.go), the check that fails.
pub fn validate(port: u16, unix_socket: Option<&str>) -> Result<()> {
    if port != DEFAULT_PORT && unix_socket.is_some_and(|s| !s.is_empty()) {
        anyhow::bail!("cannot set --unix-socket and --port at the same time");
    }
    Ok(())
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

/// Go's `url.URL.EscapedPath` of a path without a usable `RawPath`
/// (`shouldEscape` with `encodePath`, net/url/url.go).
fn escape_path(path: &str) -> String {
    const ESCAPED: AsciiSet = NON_ALPHANUMERIC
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
    utf8_percent_encode(path, &ESCAPED).to_string()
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

/// `http.ServeMux` with the one pattern `prefix` (which ends in a slash), then
/// `stripLeaveSlash` unless the prefix starts with `/api`
/// (`NewProxyHandler`, proxy_server.go).
fn route<'a>(method: &str, path: &'a str, prefix: &str) -> Route<'a> {
    // A CONNECT request's path is not canonicalized.
    let cleaned = (method != "CONNECT").then(|| clean_path(path));
    let asked = cleaned.as_deref().unwrap_or(path);
    if after_prefix(&format!("{asked}/"), prefix) == Some("") {
        // `matchOrRedirect`: `cleanPath(u.Path) + "/"`, from the request.
        let location = format!("{}/", clean_path(&unescape(path)));
        return Route::Redirect(escape_path(&location));
    }
    if let Some(cleaned) = cleaned.filter(|c| c != path) {
        // The redirect's `URL.Path` is the escaped path, so it is escaped
        // once more.
        return Route::Redirect(cleaned.replace('%', "%25"));
    }
    if after_prefix(path, prefix).is_none() {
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
fn reply(status: u16, body: &'static str) -> Response<Full<bytes::Bytes>> {
    let mut response = Response::new(Full::new(bytes::Bytes::from_static(body.as_bytes())));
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
    filter: Option<FilterServer>,
    api_server: String,
    token: Option<String>,
    client: reqwest::Client,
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
    let client = if config.skip_tls_verify {
        reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .context("Failed to build HTTP client")?
    } else {
        reqwest::Client::new()
    };
    // `ProxyOptions.Complete`.
    let mut api_prefix = config.api_prefix;
    if !api_prefix.ends_with('/') {
        api_prefix.push('/');
    }

    Ok(Arc::new(ProxyState {
        api_prefix,
        filter,
        api_server: config.api_server.trim_end_matches('/').to_string(),
        token: config.token,
        client,
    }))
}

fn serve_connection<S>(stream: S, state: Arc<ProxyState>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let service = service_fn(move |req: Request<Incoming>| {
            let state = Arc::clone(&state);
            async move { handle_request(req, &state).await }
        });

        let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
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
        let (stream, _remote_addr) = listener.accept().await?;
        serve_connection(stream, Arc::clone(&state));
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
        serve_connection(stream, Arc::clone(&state));
    }
}

async fn handle_request(
    req: Request<Incoming>,
    state: &ProxyState,
) -> Result<Response<Full<bytes::Bytes>>, hyper::Error> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let (path, forward) = match route(method.as_str(), uri.path(), &state.api_prefix) {
        Route::Api { path, forward } => (path, forward),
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

    let target_url = format!("{}{forward}{query}", state.api_server);

    // Build the outgoing request
    let mut builder = state.client.request(method, &target_url);

    // Copy headers from the incoming request (skip host)
    for (key, value) in req.headers() {
        if key != hyper::header::HOST {
            builder = builder.header(key.clone(), value.clone());
        }
    }

    // Add authentication
    if let Some(ref token) = state.token {
        builder = builder.header("Authorization", format!("Bearer {}", token));
    }

    // Read the request body
    let body_bytes = match req.into_body().collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            let error_body = format!("Failed to read request body: {}", e);
            let resp = Response::builder()
                .status(502)
                .body(Full::new(bytes::Bytes::from(error_body)))
                .unwrap();
            return Ok(resp);
        }
    };

    if !body_bytes.is_empty() {
        builder = builder.body(body_bytes.to_vec());
    }

    // Send the request to the API server
    let upstream_response = match builder.send().await {
        Ok(resp) => resp,
        Err(e) => {
            let error_body = format!("Failed to proxy request to {}: {}", target_url, e);
            let resp = Response::builder()
                .status(502)
                .body(Full::new(bytes::Bytes::from(error_body)))
                .unwrap();
            return Ok(resp);
        }
    };

    // Build the response back to the client
    let status = upstream_response.status();
    let headers = upstream_response.headers().clone();
    let response_bytes = match upstream_response.bytes().await {
        Ok(b) => b,
        Err(e) => {
            let error_body = format!("Failed to read upstream response: {}", e);
            let resp = Response::builder()
                .status(502)
                .body(Full::new(bytes::Bytes::from(error_body)))
                .unwrap();
            return Ok(resp);
        }
    };

    let mut response_builder = Response::builder().status(status);
    for (key, value) in headers.iter() {
        response_builder = response_builder.header(key, value);
    }

    let response = response_builder.body(Full::new(response_bytes)).unwrap();

    Ok(response)
}
