use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

pub use crate::discovery_cache::*;

/// `WithDiscoveryQPS(50.0)` (kubectl/pkg/cmd/cmd.go:92).
pub const DISCOVERY_QPS: f64 = 50.0;
/// `WithDiscoveryBurst(300)` (cmd.go:92; also the `NewConfigFlags` default,
/// config_flags.go:500).
pub const DISCOVERY_BURST: f64 = 300.0;

/// The discovery client's own rest config copy (`config.Burst =
/// f.discoveryBurst; config.QPS = f.discoveryQPS`, config_flags.go:299-300):
/// a separate token bucket, so discovery is not throttled by (nor throttles)
/// the command's client. The bucket lasts as long as that client's
/// configuration, so rebuilding the mapper does not refill it.
pub fn discovery_client(client: &ApiClient) -> ApiClient {
    client.with_rate_limiter(client.discovery_limiter(DISCOVERY_QPS, DISCOVERY_BURST))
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

/// `(category, resource[.group])` of every resource of an aggregated-discovery
/// document, in discovery order.
fn parse_categories(doc: &Value) -> Vec<(String, String)> {
    let list = |v: &Value, key: &str| v.get(key).and_then(Value::as_array).cloned();
    let mut out = Vec::new();
    for group in list(doc, "items").unwrap_or_default() {
        let group_name = group
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or("");
        for version in list(&group, "versions").unwrap_or_default() {
            for r in list(&version, "resources").unwrap_or_default() {
                let Some(plural) = r.get("resource").and_then(Value::as_str) else {
                    continue;
                };
                let resource = match group_name {
                    "" => plural.to_string(),
                    g => format!("{plural}.{g}"),
                };
                for category in list(&r, "categories").unwrap_or_default() {
                    if let Some(c) = category.as_str() {
                        out.push((c.to_string(), resource.clone()));
                    }
                }
            }
        }
    }
    out
}

/// Resolves a user-supplied resource reference (plural, singular, short name,
/// or Kind) to a single `ResourceMapping`.
pub struct RestMapper {
    /// In discovery order: groups as discovery returned them (core first),
    /// versions as the group listed them (preferred first) - the order of the
    /// `MultiRESTMapper` `NewDiscoveryRESTMapper` builds (restmapper/discovery.go:43-110).
    mappings: Vec<ResourceMapping>,
    by_key: HashMap<String, usize>, // lowercased key -> index, highest priority wins
    /// `PriorityRESTMapper.ResourcePriority`: `(group, version)` patterns,
    /// `None` = `AnyVersion`.
    priority: Vec<(String, Option<String>)>,
    /// The disk cache this mapper was built from (the deferred mapper's
    /// `CachedDiscoveryInterface`); its `Fresh()` decides whether a miss retries.
    cache: Option<Arc<DiskDiscoveryCache>>,
    /// The `categories` discovery advertises: `(category, resource[.group])`.
    categories: Vec<(String, String)>,
}

/// `NewDiscoveryRESTMapper`'s `resourcePriority` (restmapper/discovery.go:43-110):
/// `/v1` first, then per group (in discovery order) the preferred version
/// followed by its other versions, then every group with any version.
/// `mappings` is in discovery order; a group's first-listed version is its
/// preferred one (aggregated discovery lists the preferred version first).
fn resource_priority(mappings: &[ResourceMapping]) -> Vec<(String, Option<String>)> {
    let mut groups: Vec<(&str, Vec<&str>)> = Vec::new();
    for m in mappings {
        match groups.iter_mut().find(|(g, _)| *g == m.group) {
            Some((_, vs)) => {
                if !vs.contains(&m.version.as_str()) {
                    vs.push(&m.version);
                }
            }
            None => groups.push((&m.group, vec![&m.version])),
        }
    }
    let mut out = vec![(String::new(), Some("v1".to_string()))];
    for (g, versions) in &groups {
        for v in versions {
            out.push((g.to_string(), Some(v.to_string())));
        }
    }
    for (g, _) in &groups {
        out.push((g.to_string(), None));
    }
    out
}

impl RestMapper {
    pub fn new(mappings: Vec<ResourceMapping>) -> Self {
        let priority = resource_priority(&mappings);
        // `resourceMatches` rank of each mapping; lower = higher priority.
        let rank = |m: &ResourceMapping| {
            priority
                .iter()
                .position(|(g, v)| *g == m.group && v.as_ref().is_none_or(|v| *v == m.version))
                .unwrap_or(usize::MAX)
        };
        let mut order: Vec<usize> = (0..mappings.len()).collect();
        order.sort_by_key(|&i| rank(&mappings[i])); // stable: discovery order on ties
        let mut by_key = HashMap::new();
        for i in order {
            let m = &mappings[i];
            let mut keys = vec![
                m.plural.to_lowercase(),
                m.singular.to_lowercase(),
                m.kind.to_lowercase(),
            ];
            keys.extend(m.short_names.iter().map(|s| s.to_lowercase()));
            for k in keys {
                by_key.entry(k).or_insert(i); // first writer (highest priority) wins
            }
        }
        Self {
            mappings,
            by_key,
            priority,
            cache: None,
            categories: Vec::new(),
        }
    }

    /// `PriorityRESTMapper.ResourceFor` (meta/priority.go:60-93): of the
    /// `ResourcesFor` matches, one match returns it; otherwise each priority
    /// pattern narrows the remaining set until a single one is left. `Err`
    /// carries the ambiguous matches (`AmbiguousResourceError`).
    pub fn resource_for(&self, name: &str) -> Result<&ResourceMapping, Vec<&ResourceMapping>> {
        let all = self.resources_for(name);
        if all.len() == 1 {
            return Ok(all[0]);
        }
        let mut remaining = all.clone();
        for (g, v) in &self.priority {
            let matched: Vec<&ResourceMapping> = remaining
                .iter()
                .copied()
                .filter(|m| m.group == *g && v.as_ref().is_none_or(|v| *v == m.version))
                .collect();
            match matched.len() {
                0 => continue,
                1 => return Ok(matched[0]),
                _ => remaining = matched,
            }
        }
        Err(all)
    }

    /// Resolve by plural / singular / short-name / Kind (case-insensitive).
    pub fn resolve(&self, reference: &str) -> Option<&ResourceMapping> {
        let lower = reference.to_lowercase();
        if let Some(&i) = self.by_key.get(&lower) {
            return Some(&self.mappings[i]);
        }
        self.resolve_qualified(&lower)
    }

    /// `Builder.ReplaceAliases` (cli-runtime resource/builder.go:646) with
    /// `discoveryCategoryExpander.Expand` (client-go
    /// restmapper/category_expansion.go): each comma-separated type naming a
    /// category becomes the resources in it.
    pub fn replace_aliases(&self, input: &str) -> String {
        let mut out: Vec<&str> = Vec::new();
        for arg in input.split(',') {
            let members: Vec<&str> = self
                .categories
                .iter()
                .filter(|(category, _)| category == arg)
                .map(|(_, resource)| resource.as_str())
                .collect();
            let members = if members.is_empty() {
                vec![arg]
            } else {
                members
            };
            // `SplitResourceArgument` drops repeats (one per served version).
            for m in members {
                if !out.contains(&m) {
                    out.push(m);
                }
            }
        }
        out.join(",")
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

    /// `RESTMapping(gvk.GroupKind(), gvk.Version)` as used by the resource
    /// builder (cli-runtime resource/mapper.go:66): resolve by the object's
    /// `apiVersion` + `kind`, not by Kind alone. Discovery here holds one
    /// (preferred) version per resource, so the requested version is carried
    /// onto the returned mapping, as upstream builds the path from it.
    pub fn resolve_gvk(&self, api_version: &str, kind: &str) -> Option<ResourceMapping> {
        let (group, version) = api_version.rsplit_once('/').unwrap_or(("", api_version));
        let mut m = self
            .mappings
            .iter()
            .find(|m| m.group == group && m.kind == kind)?
            .clone();
        if !version.is_empty() {
            m.version = version.to_string();
        }
        Some(m)
    }

    /// `ResourcesFor(GroupVersionResource{Resource: name})` (meta.RESTMapper): every
    /// mapping the partial resource names, in mapper priority order (core
    /// group first), across ALL groups. `name` matches a plural, a singular
    /// or a Kind; failing that a short name expands (ShortcutExpander) to its
    /// plural, taking every group's resource of that name.
    pub fn resources_for(&self, name: &str) -> Vec<&ResourceMapping> {
        let n = name.to_lowercase();
        let direct: Vec<&ResourceMapping> = self
            .mappings
            .iter()
            .filter(|m| {
                m.plural.to_lowercase() == n
                    || m.singular.to_lowercase() == n
                    || m.kind.to_lowercase() == n
            })
            .collect();
        if !direct.is_empty() {
            return Self::dedup_gvr(direct);
        }
        let plurals: Vec<&str> = self
            .mappings
            .iter()
            .filter(|m| m.short_names.iter().any(|s| s.to_lowercase() == n))
            .map(|m| m.plural.as_str())
            .collect();
        Self::dedup_gvr(
            self.mappings
                .iter()
                .filter(|m| plurals.contains(&m.plural.as_str()))
                .collect(),
        )
    }

    /// `MultiRESTMapper.ResourcesFor` de-duplicates identical GVRs, keeping
    /// the first.
    fn dedup_gvr(v: Vec<&ResourceMapping>) -> Vec<&ResourceMapping> {
        let mut out: Vec<&ResourceMapping> = Vec::new();
        for m in v {
            if !out
                .iter()
                .any(|o| o.group == m.group && o.version == m.version && o.plural == m.plural)
            {
                out.push(m);
            }
        }
        out
    }

    /// `Fresh()` of the backing cache; true without one.
    pub fn fresh(&self) -> bool {
        self.cache.as_ref().is_none_or(|c| c.fresh())
    }

    /// `DeferredDiscoveryRESTMapper` miss handling (restmapper/discovery.go:225-238):
    /// when a lookup fails on a mapper whose cache is not fresh, `Reset()` it
    /// (invalidate the cache, re-discover into `self`) and look up again.
    pub async fn resolve_or_refresh(
        &mut self,
        client: &ApiClient,
        reference: &str,
    ) -> Option<&ResourceMapping> {
        if self.resolve(reference).is_none() {
            self.reset(client).await;
        }
        self.resolve(reference)
    }

    /// [`Self::resolve_or_refresh`] for `resolve_gvk` (`RESTMapping(gk, versions)`).
    pub async fn resolve_gvk_or_refresh(
        &mut self,
        client: &ApiClient,
        api_version: &str,
        kind: &str,
    ) -> Option<ResourceMapping> {
        if self.resolve_gvk(api_version, kind).is_none() {
            self.reset(client).await;
        }
        self.resolve_gvk(api_version, kind)
    }

    /// Run a lookup that is not a plain `resolve`, retrying once after a
    /// `Reset()` when it misses on a stale mapper.
    pub async fn retry_on_miss<T>(
        &mut self,
        client: &ApiClient,
        lookup: impl Fn(&RestMapper) -> Option<T>,
    ) -> Option<T> {
        if let Some(v) = lookup(self) {
            return Some(v);
        }
        self.reset(client).await;
        lookup(self)
    }

    /// `Reset()`, gated by `!Fresh()`; returns whether it re-discovered.
    async fn reset(&mut self, client: &ApiClient) -> bool {
        let Some(cache) = self.cache.clone() else {
            return false;
        };
        if cache.fresh() {
            return false;
        }
        cache.invalidate();
        match Self::from_server_cached(client, Some(cache)).await {
            Ok(m) => {
                *self = m;
                true
            }
            Err(_) => false,
        }
    }

    /// Returns all mappings in discovery order (core group first).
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
        Self::from_server_cached(client, global_cache()).await
    }

    /// [`Self::from_server`] against an explicit disk cache.
    pub async fn from_server_cached(
        client: &ApiClient,
        cache: Option<Arc<DiskDiscoveryCache>>,
    ) -> anyhow::Result<Self> {
        let (core, apis) = Self::discovery_documents(client, &cache).await?;
        let mut mappings = parse_aggregated_discovery(&core)?;
        mappings.extend(parse_aggregated_discovery(&apis)?);
        let mut mapper = Self::new(mappings);
        mapper.cache = cache;
        mapper.categories = parse_categories(&core);
        mapper.categories.extend(parse_categories(&apis));
        Ok(mapper)
    }

    /// The aggregated discovery documents of `/api` and `/apis`, from the disk
    /// cache when it holds them.
    pub async fn discovery_documents(
        client: &ApiClient,
        cache: &Option<Arc<DiskDiscoveryCache>>,
    ) -> anyhow::Result<(Value, Value)> {
        let discovery = discovery_client(client);
        let client = &discovery;
        let doc = |name: &'static str, path: &'static str, what: &'static str| {
            let cache = cache.clone();
            async move {
                if let Some(v) = cache.as_ref().and_then(|c| c.get_cached_file(name)) {
                    return Ok(v);
                }
                let v = match &cache {
                    Some(c) => c.fetch(client, path, Self::AGG_ACCEPT).await,
                    None => client.get_raw_with_accept(path, Self::AGG_ACCEPT).await,
                }
                .context(what)?;
                if let Some(c) = &cache {
                    c.write_cached_file(name, &v);
                }
                anyhow::Ok(v)
            }
        };
        // `downloadLegacy` (client-go discovery_client.go): "Tolerate 404,
        // since aggregated api servers can return it."
        let core = match doc(CACHE_CORE, "/api", "unable to fetch core API discovery").await {
            Err(e) if kubernetes_rs_client::api_status::is_not_found(&e) => {
                let empty = serde_json::json!({"kind": "APIGroupDiscoveryList", "items": []});
                // The tolerated answer is cached like any other.
                if let Some(c) = &cache {
                    c.write_cached_file(CACHE_CORE, &empty);
                }
                empty
            }
            core => core?,
        };
        let apis = doc(CACHE_APIS, "/apis", "unable to fetch API group discovery").await?;
        Ok((core, apis))
    }
}
