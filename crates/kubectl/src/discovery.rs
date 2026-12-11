use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime};

/// TTL of the on-disk discovery cache (`config_flags.go:315`: `6*time.Hour`).
pub const DISCOVERY_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);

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
/// `~/.kube/cache`.
pub fn default_cache_dir() -> Option<PathBuf> {
    match std::env::var("KUBECACHEDIR") {
        Ok(d) if !d.is_empty() => Some(PathBuf::from(d)),
        _ => std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".kube").join("cache")),
    }
}

static DISCOVERY_CACHE_DIR: OnceLock<PathBuf> = OnceLock::new();

/// Enable the disk cache for [`RestMapper::from_server`], rooted at
/// `<cache_dir>/discovery/<host>` like `ToDiscoveryClient` (config_flags.go:302-315).
///
/// Deviation: client-go caches by default; callers here cannot yet reset the
/// cache and retry on a missing resource type (`DeferredDiscoveryRESTMapper`),
/// so a stale cache would hide a freshly created CRD for 6h. It is therefore
/// only enabled when the user passes `--cache-dir` or sets `KUBECACHEDIR`.
pub fn enable_disk_cache(cache_dir: &Path, host: &str) {
    let _ = DISCOVERY_CACHE_DIR.set(compute_discovery_cache_dir(
        &cache_dir.join("discovery"),
        host,
    ));
}

/// Read `name` from the cache when younger than `ttl` (`getCachedFile`,
/// cached_discovery.go:143-161).
pub fn read_cached(dir: &Path, name: &str, ttl: Duration) -> Option<Value> {
    let path = dir.join(name);
    let modified = std::fs::metadata(&path).ok()?.modified().ok()?;
    if SystemTime::now() > modified + ttl {
        return None;
    }
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// `writeCachedFile` (cached_discovery.go:164-): 0750 directory, 0660 file.
/// Failures are ignored; the cache is best effort.
pub fn write_cached(dir: &Path, name: &str, v: &Value) {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    if std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o750)
        .create(dir)
        .is_err()
    {
        return;
    }
    let path = dir.join(name);
    if let Ok(bytes) = serde_json::to_vec(v) {
        if std::fs::write(&path, bytes).is_ok() {
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o660));
        }
    }
}

/// A resolved mapping from a resource (by any of its names) to the
/// information every kubectl verb needs to build an API path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceMapping {
    pub group: String,   // "" for the core group
    pub version: String, // preferred version, e.g. "v1"
    pub kind: String,    // "Deployment"
    pub plural: String,  // "deployments"
    pub singular: String,
    pub namespaced: bool,
    pub verbs: Vec<String>,
    pub short_names: Vec<String>,
}

/// Parse an aggregated-discovery (`APIGroupDiscoveryList`) JSON document into a
/// flat list of resource mappings. Subresources (those whose `resource` name
/// contains '/') are skipped — they are not independently addressable kinds.
pub fn parse_aggregated_discovery(doc: &Value) -> Result<Vec<ResourceMapping>> {
    let mut out = Vec::new();
    let Some(items) = doc.get("items").and_then(|i| i.as_array()) else {
        return Ok(out);
    };
    for group in items {
        let group_name = group
            .pointer("/metadata/name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let Some(versions) = group.get("versions").and_then(|v| v.as_array()) else {
            continue;
        };
        for ver in versions {
            let version = ver.get("version").and_then(|v| v.as_str()).unwrap_or("");
            let Some(resources) = ver.get("resources").and_then(|r| r.as_array()) else {
                continue;
            };
            for r in resources {
                let plural = r.get("resource").and_then(|v| v.as_str()).unwrap_or("");
                if plural.is_empty() || plural.contains('/') {
                    continue; // skip subresources / malformed
                }
                let kind = r
                    .pointer("/responseKind/kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if kind.is_empty() {
                    continue; // skip entries with no kind (garbage mapping / empty API path)
                }
                let namespaced = r.get("scope").and_then(|v| v.as_str()) == Some("Namespaced");
                let singular = r
                    .get("singularResource")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .unwrap_or_else(|| kind.to_lowercase());
                let short_names = r
                    .get("shortNames")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| s.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                let verbs = r
                    .get("verbs")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| s.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                out.push(ResourceMapping {
                    group: group_name.clone(),
                    version: version.to_string(),
                    kind,
                    plural: plural.to_string(),
                    singular,
                    namespaced,
                    verbs,
                    short_names,
                });
            }
        }
    }
    Ok(out)
}

/// Resolves a user-supplied resource reference (plural, singular, short name,
/// or Kind) to a single `ResourceMapping`.
pub struct RestMapper {
    mappings: Vec<ResourceMapping>,
    by_key: HashMap<String, usize>, // lowercased key -> index, first writer wins
}

impl RestMapper {
    pub fn new(mut mappings: Vec<ResourceMapping>) -> Self {
        // Order so the core group is preferred on key collisions: sort with
        // core ("") first. Insertion is first-writer-wins, so core entries
        // claim shared keys (e.g. "events", "Event") ahead of grouped ones.
        mappings.sort_by(|a, b| {
            (!a.group.is_empty())
                .cmp(&(!b.group.is_empty()))
                .then_with(|| a.group.cmp(&b.group))
                .then_with(|| a.plural.cmp(&b.plural))
        });
        let mut by_key = HashMap::new();
        for (i, m) in mappings.iter().enumerate() {
            let mut keys = vec![
                m.plural.to_lowercase(),
                m.singular.to_lowercase(),
                m.kind.to_lowercase(),
            ];
            keys.extend(m.short_names.iter().map(|s| s.to_lowercase()));
            for k in keys {
                by_key.entry(k).or_insert(i); // first writer (core) wins
            }
        }
        Self { mappings, by_key }
    }

    /// Resolve by plural / singular / short-name / Kind (case-insensitive).
    pub fn resolve(&self, reference: &str) -> Option<&ResourceMapping> {
        let lower = reference.to_lowercase();
        if let Some(&i) = self.by_key.get(&lower) {
            return Some(&self.mappings[i]);
        }
        self.resolve_qualified(&lower)
    }

    /// Group-qualified references, `resource.group` and
    /// `resource.version.group`. Ported from apimachinery
    /// `schema.ParseResourceArg` (runtime/schema/group_version.go:29) and
    /// `ParseGroupResource` (:87): with two or more dots the arg is read both
    /// as `resource.version.group` (SplitN 3) and as `resource.group` (split at
    /// the first dot); the fully qualified reading is tried first.
    fn resolve_qualified(&self, lower: &str) -> Option<&ResourceMapping> {
        let names = |m: &ResourceMapping, r: &str| {
            m.plural.eq_ignore_ascii_case(r)
                || m.singular.eq_ignore_ascii_case(r)
                || m.kind.eq_ignore_ascii_case(r)
                || m.short_names.iter().any(|s| s.eq_ignore_ascii_case(r))
        };
        if lower.matches('.').count() >= 2 {
            let mut s = lower.splitn(3, '.');
            let (res, ver, grp) = (s.next()?, s.next()?, s.next()?);
            if let Some(m) = self
                .mappings
                .iter()
                .find(|m| m.group.eq_ignore_ascii_case(grp) && m.version == ver && names(m, res))
            {
                return Some(m);
            }
        }
        let (res, grp) = lower.split_once('.')?;
        self.mappings
            .iter()
            .find(|m| m.group.eq_ignore_ascii_case(grp) && names(m, res))
    }

    /// Returns all mappings in preference order (core group first).
    // Only the discovery parity test needs the full resolved set.
    pub fn all(&self) -> &[ResourceMapping] {
        &self.mappings
    }

    const AGG_ACCEPT: &'static str =
        "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList,application/json";

    /// Build a mapper from the api-server's aggregated discovery. Fetches both
    /// the core group (`/api`) and all named groups (`/apis`) — one HTTP call
    /// each — and merges them.
    pub async fn from_server(client: &ApiClient) -> anyhow::Result<Self> {
        let cache = DISCOVERY_CACHE_DIR.get();
        let cached = |name: &str| cache.and_then(|d| read_cached(d, name, DISCOVERY_CACHE_TTL));
        let core = match cached("aggregated-api.json") {
            Some(v) => v,
            None => {
                let v = client
                    .get_raw_with_accept("/api", Self::AGG_ACCEPT)
                    .await
                    .context("unable to fetch core API discovery")?;
                if let Some(d) = cache {
                    write_cached(d, "aggregated-api.json", &v);
                }
                v
            }
        };
        let apis = match cached("aggregated-apis.json") {
            Some(v) => v,
            None => {
                let v = client
                    .get_raw_with_accept("/apis", Self::AGG_ACCEPT)
                    .await
                    .context("unable to fetch API group discovery")?;
                if let Some(d) = cache {
                    write_cached(d, "aggregated-apis.json", &v);
                }
                v
            }
        };
        let mut mappings = parse_aggregated_discovery(&core)?;
        mappings.extend(parse_aggregated_discovery(&apis)?);
        Ok(Self::new(mappings))
    }
}
