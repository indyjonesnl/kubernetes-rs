//! On-disk discovery cache: a port of client-go's `discovery/cached/disk`
//! (cached_discovery.go, round_tripper.go) plus the cache-directory layout of
//! `ConfigFlags.toDiscoveryClient` (cli-runtime config_flags.go:302-327,
//! 507-514).
use anyhow::Context;
use kubernetes_rs_client::http::{ApiClient, RawResponse};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

/// TTL of the on-disk discovery cache (`config_flags.go:315`: `6*time.Hour`).
pub const DISCOVERY_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);

pub(crate) const CACHE_CORE: &str = "aggregated-api.json";
pub(crate) const CACHE_APIS: &str = "aggregated-apis.json";

/// `computeDiscoverCacheDir` (config_flags.go:507-514): the scheme is dropped
/// and every character outside `[\w/.()]` becomes `_`.
pub fn compute_discovery_cache_dir(parent: &Path, host: &str) -> PathBuf {
    let schemeless = host.replacen("https://", "", 1).replacen("http://", "", 1);
    let safe: String = schemeless
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '_' | '/' | '.' | '(' | ')') {
                c
            } else {
                '_'
            }
        })
        .collect();
    parent.join(safe)
}

/// `getDefaultCacheDir` (config_flags.go:321-327): `$KUBECACHEDIR`, else
/// `<homedir.HomeDir()>/.kube/cache`.
pub fn default_cache_dir() -> Option<PathBuf> {
    match std::env::var("KUBECACHEDIR") {
        Ok(d) if !d.is_empty() => Some(PathBuf::from(d)),
        _ => std::env::home_dir().map(|h| h.join(".kube").join("cache")),
    }
}

/// The cache directories of `toDiscoveryClient`: `<cache>/http` for the
/// E-Tag round tripper and `<cache>/discovery/<host>` for the discovery files.
pub fn cache_dirs(cache_dir: &Path, host: &str) -> (PathBuf, PathBuf) {
    (
        compute_discovery_cache_dir(&cache_dir.join("discovery"), host),
        cache_dir.join("http"),
    )
}

/// Read `name` from `dir` when younger than `ttl` (the TTL half of
/// `getCachedFile`, cached_discovery.go:143-161).
pub fn read_cached(dir: &Path, name: &str, ttl: Duration) -> Option<Value> {
    let path = dir.join(name);
    let modified = std::fs::metadata(&path).ok()?.modified().ok()?;
    if SystemTime::now() > modified + ttl {
        return None;
    }
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// `os.MkdirAll(dir, 0750)`; the mode is Unix-only, as in Go (Windows ignores it).
#[cfg(unix)]
fn mkdir_all_0750(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o750)
        .create(dir)
}

#[cfg(not(unix))]
fn mkdir_all_0750(dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)
}

/// `os.Chmod(name, 0660)`; a no-op where there are no Unix modes.
#[cfg(unix)]
fn chmod_0660(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660))
}

#[cfg(not(unix))]
fn chmod_0660(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Atomic file write shared by both caches: create `dir` 0750, write a temp
/// file in it chmod'ed 0660, then rename (`writeCachedFile`,
/// cached_discovery.go:164-198). Returns whether the file was written.
pub(crate) fn write_file_atomic(dir: &Path, name: &str, bytes: &[u8]) -> bool {
    use std::io::Write;
    if mkdir_all_0750(dir).is_err() {
        return false;
    }
    // `os.CreateTemp(dir, base+".")`.
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let tmp = dir.join(format!("{name}.{}{nanos}", std::process::id()));
    let written = (|| -> std::io::Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        chmod_0660(&tmp)?;
        drop(f);
        std::fs::rename(&tmp, dir.join(name))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written.is_ok()
}

/// Best-effort JSON variant of [`write_file_atomic`].
pub fn write_cached(dir: &Path, name: &str, v: &Value) -> bool {
    serde_json::to_vec(v).is_ok_and(|b| write_file_atomic(dir, name, &b))
}

#[derive(Default)]
struct State {
    /// Files written by this process (`ourFiles`).
    our_files: HashSet<PathBuf>,
    /// Set by `invalidate`: files not written by this process are ignored.
    invalidated: bool,
    /// True if all used cache files were ours (`fresh`).
    fresh: bool,
}

/// `CachedDiscoveryClient`'s cache lifecycle (cached_discovery.go:41-62,
/// 130-198, 253-278): `ourFiles`, `invalidated` and `fresh`.
pub struct DiskDiscoveryCache {
    dir: PathBuf,
    http_dir: Option<PathBuf>,
    ttl: Duration,
    state: Mutex<State>,
    openapi: Mutex<Option<Arc<OpenApiV3Client>>>,
    invalidations: AtomicUsize,
}

impl DiskDiscoveryCache {
    /// `newCachedDiscoveryClient` (cached_discovery.go:300): `fresh` starts true.
    pub fn new(dir: PathBuf, http_dir: Option<PathBuf>, ttl: Duration) -> Self {
        Self {
            dir,
            http_dir,
            ttl,
            state: Mutex::new(State {
                fresh: true,
                ..State::default()
            }),
            openapi: Mutex::new(None),
            invalidations: AtomicUsize::new(0),
        }
    }

    /// `Fresh()`: false = a miss is worth a retry against the server.
    pub fn fresh(&self) -> bool {
        self.state.lock().unwrap().fresh
    }

    /// `Invalidate()`: no cached data older than now is used from here on.
    pub fn invalidate(&self) {
        let mut s = self.state.lock().unwrap();
        s.our_files.clear();
        s.fresh = true;
        s.invalidated = true;
        // `d.openapiClient = nil`
        *self.openapi.lock().unwrap() = None;
        self.invalidations.fetch_add(1, Ordering::SeqCst);
    }

    /// How many times [`Self::invalidate`] ran (test observability).
    pub fn invalidations(&self) -> usize {
        self.invalidations.load(Ordering::SeqCst)
    }

    /// `getCachedFile` (cached_discovery.go:130-161).
    pub fn get_cached_file(&self, name: &str) -> Option<Value> {
        let path = self.dir.join(name);
        {
            let s = self.state.lock().unwrap();
            // after invalidation ignore cache files not created by this process
            if s.invalidated && !s.our_files.contains(&path) {
                return None;
            }
        }
        let v = read_cached(&self.dir, name, self.ttl)?;
        let mut s = self.state.lock().unwrap();
        let ours = s.our_files.contains(&path);
        s.fresh = s.fresh && ours;
        Some(v)
    }

    /// `writeCachedFile`: atomic write, then remember the file as ours.
    pub fn write_cached_file(&self, name: &str, v: &Value) {
        if write_cached(&self.dir, name, v) {
            self.state
                .lock()
                .unwrap()
                .our_files
                .insert(self.dir.join(name));
        }
    }

    /// One discovery GET through the `CacheRoundTripper` when an http cache
    /// directory is configured.
    pub async fn fetch(
        &self,
        client: &ApiClient,
        path: &str,
        accept: &str,
    ) -> anyhow::Result<Value> {
        let bytes = fetch_bytes(self.http_cache().as_deref(), client, path, accept).await?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("failed to parse discovery response from {path} as JSON"))
    }

    /// The `<cache>/http` store, when configured.
    pub fn http_cache(&self) -> Option<Arc<SumDiskCache>> {
        self.http_dir
            .as_ref()
            .map(|d| Arc::new(SumDiskCache::new(d.clone())))
    }

    /// `OpenAPIV3()` (cached_discovery.go:230-243): one memoizing client per
    /// cache, whose requests go through the http cache. Dropped by
    /// [`Self::invalidate`].
    pub fn openapi_v3(&self) -> Arc<OpenApiV3Client> {
        let mut g = self.openapi.lock().unwrap();
        g.get_or_insert_with(|| Arc::new(OpenApiV3Client::new(self.http_cache())))
            .clone()
    }
}

/// The process-wide cache of `ToDiscoveryClient`.
static DISCOVERY_CACHE: OnceLock<Arc<DiskDiscoveryCache>> = OnceLock::new();

/// Enable the disk cache for `RestMapper::from_server`: discovery files under
/// `<cache_dir>/discovery/<host>`, the E-Tag cache under `<cache_dir>/http`
/// (config_flags.go:302-318), 6h TTL.
pub fn enable_disk_cache(cache_dir: &Path, host: &str) {
    let (dir, http) = cache_dirs(cache_dir, host);
    let _ = DISCOVERY_CACHE.set(Arc::new(DiskDiscoveryCache::new(
        dir,
        Some(http),
        DISCOVERY_CACHE_TTL,
    )));
}

pub(crate) fn global_cache() -> Option<Arc<DiskDiscoveryCache>> {
    DISCOVERY_CACHE.get().cloned()
}

/// A `sumDiskCache` (round_tripper.go:70-119): entries named by the SHA256 of
/// the key, holding a SHA256 of the response followed by the response bytes.
pub struct SumDiskCache {
    dir: PathBuf,
}

impl SumDiskCache {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// `sanitize`: hex SHA256 of the key.
    fn name(key: &str) -> String {
        hex(&Sha256::digest(key.as_bytes()))
    }

    /// `Get`: a short or checksum-mismatching entry is a miss.
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        let b = std::fs::read(self.dir.join(Self::name(key))).ok()?;
        if b.len() < 32 {
            return None;
        }
        let (want, response) = b.split_at(32);
        (Sha256::digest(response).as_slice() == want).then(|| response.to_vec())
    }

    /// `Set`: errors are ignored (nothing to do with them).
    pub fn set(&self, key: &str, response: &[u8]) {
        let mut b = Sha256::digest(response).to_vec();
        b.extend_from_slice(response);
        write_file_atomic(&self.dir, &Self::name(key), &b);
    }

    /// `Delete`.
    pub fn delete(&self, key: &str) {
        let _ = std::fs::remove_file(self.dir.join(Self::name(key)));
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ---------------------------------------------------------------------------
// httpcache.Transport (github.com/gregjones/httpcache/httpcache.go) as used
// by cacheRoundTripper (round_tripper.go:36-57).
// ---------------------------------------------------------------------------

type Headers = Vec<(String, String)>;

fn hget<'a>(h: &'a Headers, name: &str) -> Option<&'a str> {
    h.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

fn hset(h: &mut Headers, name: &str, value: String) {
    h.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    h.push((name.to_ascii_lowercase(), value));
}

/// `headerAllCommaSepValues`.
fn comma_sep_values(h: &Headers, name: &str) -> Vec<String> {
    h.iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case(name))
        .flat_map(|(_, v)| v.split(',').map(|f| f.trim().to_string()))
        .collect()
}

/// `parseCacheControl`.
fn parse_cache_control(h: &Headers) -> std::collections::HashMap<String, String> {
    let mut cc = std::collections::HashMap::new();
    for part in hget(h, "cache-control").unwrap_or("").split(',') {
        let part = part.trim_matches(' ');
        if part.is_empty() {
            continue;
        }
        if part.contains('=') {
            let mut kv = part.split('=');
            let k = kv.next().unwrap_or("").trim_matches(' ');
            let v = kv.next().unwrap_or("").trim_matches(',');
            cc.insert(k.to_string(), v.to_string());
        } else {
            cc.insert(part.to_string(), String::new());
        }
    }
    cc
}

/// `Date`: an RFC 1123 header.
fn http_date(h: &Headers, name: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    let v = hget(h, name)?;
    chrono::DateTime::parse_from_rfc2822(v)
        .ok()
        .map(|d| d.with_timezone(&chrono::Utc))
}

fn parse_seconds(v: &str) -> Option<chrono::Duration> {
    v.parse::<i64>().ok().map(chrono::Duration::seconds)
}

#[derive(PartialEq, Eq, Debug)]
enum Freshness {
    Stale,
    Fresh,
    Transparent,
}

/// `getFreshness` (httpcache.go:268-345).
fn get_freshness(resp: &Headers, req: &Headers) -> Freshness {
    let resp_cc = parse_cache_control(resp);
    let req_cc = parse_cache_control(req);
    if req_cc.contains_key("no-cache") {
        return Freshness::Transparent;
    }
    if resp_cc.contains_key("no-cache") {
        return Freshness::Stale;
    }
    if req_cc.contains_key("only-if-cached") {
        return Freshness::Fresh;
    }
    let Some(date) = http_date(resp, "date") else {
        return Freshness::Stale;
    };
    let mut current_age = chrono::Utc::now() - date;
    let zero = chrono::Duration::zero();
    let mut lifetime = zero;
    // max-age overrides Expires, even if Expires is more restrictive.
    if let Some(max_age) = resp_cc.get("max-age") {
        lifetime = parse_seconds(max_age).unwrap_or(zero);
    } else if let Some(exp) = hget(resp, "expires").filter(|e| !e.is_empty()) {
        lifetime = chrono::DateTime::parse_from_rfc2822(exp)
            .map(|e| e.with_timezone(&chrono::Utc) - date)
            .unwrap_or(zero);
    }
    if let Some(max_age) = req_cc.get("max-age") {
        lifetime = parse_seconds(max_age).unwrap_or(zero);
    }
    if let Some(minfresh) = req_cc.get("min-fresh") {
        if let Some(d) = parse_seconds(minfresh) {
            current_age += d;
        }
    }
    if let Some(maxstale) = req_cc.get("max-stale") {
        if maxstale.is_empty() {
            return Freshness::Fresh;
        }
        if let Some(d) = parse_seconds(maxstale) {
            current_age -= d;
        }
    }
    if lifetime > current_age {
        Freshness::Fresh
    } else {
        Freshness::Stale
    }
}

/// `canStaleOnError` (RFC 5861 stale-if-error).
fn can_stale_on_error(resp: &Headers, req: &Headers) -> bool {
    let mut lifetime = chrono::Duration::seconds(-1);
    for cc in [parse_cache_control(resp), parse_cache_control(req)] {
        if let Some(v) = cc.get("stale-if-error") {
            if v.is_empty() {
                return true;
            }
            match parse_seconds(v) {
                Some(d) => lifetime = d,
                None => return false,
            }
        }
    }
    if lifetime >= chrono::Duration::zero() {
        let Some(date) = http_date(resp, "date") else {
            return false;
        };
        return lifetime > chrono::Utc::now() - date;
    }
    false
}

/// `canStore`: neither side said `no-store`.
fn can_store(req: &Headers, resp: &Headers) -> bool {
    !parse_cache_control(resp).contains_key("no-store")
        && !parse_cache_control(req).contains_key("no-store")
}

/// `varyMatches`: every header named by `Vary` must equal the value the
/// response was cached with (`X-Varied-<Header>`).
fn vary_matches(cached: &Headers, req: &Headers) -> bool {
    comma_sep_values(cached, "vary").iter().all(|h| {
        h.is_empty()
            || hget(req, h).unwrap_or("") == hget(cached, &format!("x-varied-{h}")).unwrap_or("")
    })
}

/// `getEndToEndHeaders`: every header that is not hop-by-hop.
fn end_to_end_names(resp: &Headers) -> Vec<String> {
    let mut hop: Vec<String> = [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    for extra in hget(resp, "connection").unwrap_or("").split(',') {
        if !extra.trim().is_empty() {
            hop.push(extra.trim().to_ascii_lowercase());
        }
    }
    let mut out: Vec<String> = Vec::new();
    for (k, _) in resp {
        let k = k.to_ascii_lowercase();
        if !hop.contains(&k) && !out.contains(&k) {
            out.push(k);
        }
    }
    out
}

fn canonical_key(k: &str) -> String {
    k.split('-')
        .map(|w| {
            let mut c = w.chars();
            c.next()
                .map(|f| f.to_ascii_uppercase().to_string() + &c.as_str().to_ascii_lowercase())
                .unwrap_or_default()
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// `httputil.DumpResponse`.
fn dump_response(r: &RawResponse) -> Vec<u8> {
    let reason = reqwest::StatusCode::from_u16(r.status)
        .ok()
        .and_then(|s| s.canonical_reason())
        .unwrap_or("");
    let mut out = format!("HTTP/1.1 {} {}\r\n", r.status, reason).into_bytes();
    for (k, v) in &r.headers {
        // The body is stored decoded; its framing headers no longer apply.
        if matches!(
            k.as_str(),
            "content-length" | "content-encoding" | "transfer-encoding"
        ) {
            continue;
        }
        out.extend_from_slice(format!("{}: {}\r\n", canonical_key(k), v).as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(&r.body);
    out
}

/// `http.ReadResponse` of a [`dump_response`].
fn parse_dump(b: &[u8]) -> Option<RawResponse> {
    let split = b.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = std::str::from_utf8(&b[..split]).ok()?;
    let mut lines = head.split("\r\n");
    let status = lines.next()?.split_whitespace().nth(1)?.parse().ok()?;
    let headers = lines
        .filter_map(|l| {
            let (k, v) = l.split_once(':')?;
            Some((k.trim().to_ascii_lowercase(), v.trim().to_string()))
        })
        .collect();
    Some(RawResponse {
        status,
        headers,
        body: b[split + 4..].to_vec(),
    })
}

/// `httpcache.Transport.RoundTrip` (httpcache.go:136-247) for a GET: serve a
/// fresh cached response without a request, add validators to a stale one and
/// answer 304 from the cache, honour `Vary`, `no-store`, `no-cache`,
/// `only-if-cached` and `stale-if-error`.
pub async fn http_cache_round_trip(
    cache: &SumDiskCache,
    client: &ApiClient,
    path: &str,
    req_headers: &[(String, String)],
) -> anyhow::Result<RawResponse> {
    let key = format!("{}{}", client.base_url(), path);
    let cached = cache.get(&key).and_then(|b| parse_dump(&b));
    let mut req = req_headers.to_vec();
    let mut resp: RawResponse;
    if let Some(mut cached) = cached {
        if vary_matches(&cached.headers, &req) {
            match get_freshness(&cached.headers, &req) {
                Freshness::Fresh => return Ok(cached),
                Freshness::Stale => {
                    // Add validators if the caller has not already done so.
                    if let Some(etag) = hget(&cached.headers, "etag").filter(|e| !e.is_empty()) {
                        if hget(&req, "etag").unwrap_or("").is_empty() {
                            hset(&mut req, "if-none-match", etag.to_string());
                        }
                    }
                    if let Some(lm) =
                        hget(&cached.headers, "last-modified").filter(|e| !e.is_empty())
                    {
                        if hget(&req, "last-modified").unwrap_or("").is_empty() {
                            hset(&mut req, "if-modified-since", lm.to_string());
                        }
                    }
                }
                Freshness::Transparent => {}
            }
        }
        match client.get_raw_with_headers(path, &req).await {
            Ok(r) if r.status == 304 => {
                // Replace the 304 with the cached response, updated with the
                // new end-to-end headers.
                for name in end_to_end_names(&r.headers) {
                    cached.headers.retain(|(k, _)| k != &name);
                    for (k, v) in &r.headers {
                        if k.eq_ignore_ascii_case(&name) {
                            cached.headers.push((k.clone(), v.clone()));
                        }
                    }
                }
                resp = cached;
            }
            Ok(RawResponse { status, .. })
                if status >= 500 && can_stale_on_error(&cached.headers, &req) =>
            {
                return Ok(cached);
            }
            Err(_) if can_stale_on_error(&cached.headers, &req) => return Ok(cached),
            Ok(r) => {
                if r.status != 200 {
                    cache.delete(&key);
                }
                resp = r;
            }
            Err(e) => {
                cache.delete(&key);
                return Err(e);
            }
        }
    } else if parse_cache_control(&req).contains_key("only-if-cached") {
        resp = RawResponse {
            status: 504,
            ..RawResponse::default()
        };
    } else {
        resp = client.get_raw_with_headers(path, &req).await?;
    }
    if can_store(&req, &resp.headers) {
        for vary_key in comma_sep_values(&resp.headers, "vary") {
            let req_value = hget(&req, &vary_key).unwrap_or("").to_string();
            if !req_value.is_empty() {
                hset(
                    &mut resp.headers,
                    &format!("x-varied-{}", vary_key.to_ascii_lowercase()),
                    req_value,
                );
            }
        }
        cache.set(&key, &dump_response(&resp));
    } else {
        cache.delete(&key);
    }
    Ok(resp)
}

/// GET `path` with `Accept`, through the http cache when one is given; a
/// non-2xx answer is an error.
pub async fn fetch_bytes(
    cache: Option<&SumDiskCache>,
    client: &ApiClient,
    path: &str,
    accept: &str,
) -> anyhow::Result<Vec<u8>> {
    let headers = vec![("accept".to_string(), accept.to_string())];
    let resp = match cache {
        Some(c) => http_cache_round_trip(c, client, path, &headers).await?,
        None => client.get_raw_with_headers(path, &headers).await?,
    };
    if !(200..300).contains(&resp.status) {
        // Typed, so callers can ask `IsNotFound` of it.
        let reason = serde_json::from_slice::<Value>(&resp.body)
            .ok()
            .and_then(|v| Some(v.get("reason")?.as_str()?.to_string()))
            .unwrap_or_default();
        return Err(anyhow::Error::new(
            kubernetes_rs_client::api_status::ApiStatusError {
                code: resp.status,
                reason,
                message: format!(
                    "request to {path} failed: {}: {}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                ),
                retry_after_seconds: None,
                causes: Vec::new(),
                cause_messages: Vec::new(),
                cause_fields: None,
            },
        ));
    }
    Ok(resp.body)
}

// ---------------------------------------------------------------------------
// OpenAPI v3 (client-go/openapi/client.go, groupversion.go and
// openapi/cached/client.go, groupversion.go): `Paths()` and each
// `Schema(contentType)` are memoized in memory; the HTTP requests go through
// the http cache (the discovery config's wrapped transport).
// ---------------------------------------------------------------------------

/// `cached.groupversion`: one document per content type, memoized.
pub struct OpenApiGroupVersion {
    url: String,
    http: Option<Arc<SumDiskCache>>,
    docs: tokio::sync::Mutex<std::collections::HashMap<String, Result<Vec<u8>, String>>>,
}

impl OpenApiGroupVersion {
    /// `ServerRelativeURL()`.
    pub fn server_relative_url(&self) -> &str {
        &self.url
    }

    /// `Schema(contentType)`: `Accept: contentType` on `ServerRelativeURL()`.
    pub async fn schema(&self, client: &ApiClient, content_type: &str) -> Result<Vec<u8>, String> {
        let mut docs = self.docs.lock().await;
        if let Some(d) = docs.get(content_type) {
            return d.clone();
        }
        let r = fetch_bytes(self.http.as_deref(), client, &self.url, content_type)
            .await
            .map_err(|e| format!("{e:#}"));
        docs.insert(content_type.to_string(), r.clone());
        r
    }
}

/// `cached.client`: `Paths()` runs once.
pub struct OpenApiV3Client {
    http: Option<Arc<SumDiskCache>>,
    paths: tokio::sync::OnceCell<
        Result<std::collections::HashMap<String, Arc<OpenApiGroupVersion>>, String>,
    >,
}

impl OpenApiV3Client {
    pub fn new(http: Option<Arc<SumDiskCache>>) -> Self {
        Self {
            http,
            paths: tokio::sync::OnceCell::new(),
        }
    }

    /// `Paths()`: `GET /openapi/v3`, group-version path -> `serverRelativeURL`.
    pub async fn paths(
        &self,
        client: &ApiClient,
    ) -> Result<&std::collections::HashMap<String, Arc<OpenApiGroupVersion>>, String> {
        self.paths
            .get_or_init(|| async {
                let body = fetch_bytes(
                    self.http.as_deref(),
                    client,
                    "/openapi/v3",
                    "application/json",
                )
                .await
                .map_err(|e| format!("{e:#}"))?;
                let v: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
                let mut out = std::collections::HashMap::new();
                for (k, gv) in v
                    .get("paths")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                {
                    let url = gv
                        .get("serverRelativeURL")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    out.insert(
                        k.clone(),
                        Arc::new(OpenApiGroupVersion {
                            url,
                            http: self.http.clone(),
                            docs: Default::default(),
                        }),
                    );
                }
                Ok(out)
            })
            .await
            .as_ref()
            .map_err(Clone::clone)
    }
}

/// The OpenAPI client of the process-wide cache; without a cache an
/// uncached memoizing client.
pub fn global_openapi_v3() -> Arc<OpenApiV3Client> {
    match global_cache() {
        Some(c) => c.openapi_v3(),
        None => Arc::new(OpenApiV3Client::new(None)),
    }
}
