//! On-disk discovery cache: a port of client-go's `discovery/cached/disk`
//! (cached_discovery.go, round_tripper.go) plus the cache-directory layout of
//! `ConfigFlags.toDiscoveryClient` (cli-runtime config_flags.go:302-327,
//! 507-514).
use kubernetes_rs_client::http::ApiClient;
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

/// Atomic file write shared by both caches: create `dir` 0750, write a temp
/// file in it chmod'ed 0660, then rename (`writeCachedFile`,
/// cached_discovery.go:164-198). Returns whether the file was written.
pub(crate) fn write_file_atomic(dir: &Path, name: &str, bytes: &[u8]) -> bool {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    if std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o750)
        .create(dir)
        .is_err()
    {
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
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o660))?;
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
        match &self.http_dir {
            Some(d) => cached_get(&SumDiskCache::new(d.clone()), client, path, accept).await,
            None => client.get_raw_with_accept(path, accept).await,
        }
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

/// `httputil.DumpResponse` of a 200 with the headers the cache needs.
fn dump_response(etag: &str, content_type: Option<&str>, body: &str) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 200 OK\r\nEtag: {etag}\r\n");
    if let Some(ct) = content_type {
        out.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    out.push_str("\r\n");
    out.push_str(body);
    out.into_bytes()
}

/// Parse a [`dump_response`] back into `(etag, body)`.
fn parse_dump(b: &[u8]) -> Option<(String, String)> {
    let s = std::str::from_utf8(b).ok()?;
    let (head, body) = s.split_once("\r\n\r\n")?;
    let etag = head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.eq_ignore_ascii_case("etag").then(|| v.trim().to_string())
    })?;
    Some((etag, body.to_string()))
}

/// `cacheRoundTripper.RoundTrip` (round_tripper.go:55-57, via
/// `httpcache.Transport`) for a discovery GET: send `If-None-Match` with the
/// cached ETag, serve the cached body on 304, store a 200 that carries an ETag.
pub async fn cached_get(
    cache: &SumDiskCache,
    client: &ApiClient,
    path: &str,
    accept: &str,
) -> anyhow::Result<Value> {
    use anyhow::Context;
    let key = format!("{}{}", client.base_url(), path);
    let cached = cache.get(&key).and_then(|b| parse_dump(&b));
    let resp = client
        .get_raw_conditional(path, accept, cached.as_ref().map(|(e, _)| e.as_str()))
        .await?;
    let body = match (resp.status, cached) {
        (304, Some((_, body))) => body,
        (s, _) if (200..300).contains(&s) => {
            match &resp.etag {
                Some(etag) => cache.set(
                    &key,
                    &dump_response(etag, resp.content_type.as_deref(), &resp.body),
                ),
                None => cache.delete(&key),
            }
            resp.body
        }
        (s, _) => anyhow::bail!("discovery request to {key} failed: {s}: {}", resp.body),
    };
    serde_json::from_str(&body)
        .with_context(|| format!("failed to parse discovery response from {key} as JSON"))
}
