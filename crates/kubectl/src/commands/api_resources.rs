use crate::discovery::{discovery_client, global_cache, DiskDiscoveryCache, RestMapper};
use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tabled::Tabled;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiGroupList {
    groups: Vec<ApiGroup>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiGroup {
    #[serde(default)]
    name: String,
    #[serde(default)]
    versions: Vec<GroupVersionForDiscovery>,
    preferred_version: GroupVersionForDiscovery,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GroupVersionForDiscovery {
    pub group_version: String,
    pub version: String,
}

#[derive(Deserialize, Clone, Debug, Default)]
#[serde(rename_all = "camelCase")]
pub struct ApiResourceList {
    pub group_version: String,
    pub resources: Vec<ApiResource>,
}

/// `metav1.APIResource`.
#[derive(Deserialize, Serialize, Clone, Default, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ApiResource {
    pub name: String,
    #[serde(default)]
    pub singular_name: String,
    pub namespaced: bool,
    /// Set by `run_api_resources` from the list's group/version (the
    /// APIVERSION column concatenates them).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub group: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,
    pub kind: String,
    #[serde(default)]
    pub verbs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub short_names: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub categories: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub storage_version_hash: String,
}

#[derive(Tabled, Serialize)]
pub struct ApiResourceRow {
    #[tabled(rename = "NAME")]
    pub name: String,
    #[tabled(rename = "SHORTNAMES")]
    pub short_names: String,
    #[tabled(rename = "APIVERSION")]
    pub api_version: String,
    #[tabled(rename = "NAMESPACED")]
    pub namespaced: String,
    #[tabled(rename = "KIND")]
    pub kind: String,
}

/// `APIResourceOptions` (`staging/src/k8s.io/kubectl/pkg/cmd/apiresources/apiresources.go`).
#[derive(Debug, Clone)]
pub struct ApiResourceOptions {
    pub sort_by: String,
    pub api_group: String,
    pub namespaced: bool,
    pub verbs: Vec<String>,
    /// Use the on-disk discovery cache instead of asking the server again.
    pub cached: bool,
    pub categories: Vec<String>,
    /// `cmd.Flags().Changed("api-group")`.
    pub group_changed: bool,
    /// `cmd.Flags().Changed("namespaced")`.
    pub ns_changed: bool,
    /// `--output`: "", "wide", "name", "json" or "yaml".
    pub output: String,
    pub no_headers: bool,
}

impl Default for ApiResourceOptions {
    /// `NewAPIResourceOptions`: `Namespaced: true`.
    fn default() -> Self {
        Self {
            sort_by: String::new(),
            api_group: String::new(),
            namespaced: true,
            verbs: Vec::new(),
            cached: false,
            categories: Vec::new(),
            group_changed: false,
            ns_changed: false,
            output: String::new(),
            no_headers: false,
        }
    }
}

impl ApiResourceOptions {
    /// `Validate` (apiresources.go).
    pub fn validate(&self) -> Result<()> {
        if !self.sort_by.is_empty() && self.sort_by != "name" && self.sort_by != "kind" {
            anyhow::bail!("--sort-by accepts only name or kind");
        }
        Ok(())
    }

    /// The printer lookup of `Complete` (`PrintFlags.ToPrinter`, print_flags.go):
    /// an unknown output format is an error listing the sorted allowed formats
    /// (`NoCompatiblePrinterError.Error`).
    pub fn validate_output(&self) -> Result<()> {
        match self.output.as_str() {
            "" | "wide" | "name" | "json" | "yaml" => Ok(()),
            other => anyhow::bail!(
                "unable to match a printer suitable for the output format {other:?}, allowed formats are: json,name,wide,yaml"
            ),
        }
    }

    /// `RunAPIResources` (apiresources.go) over the server's preferred
    /// resources: filter, flatten, stable sort, print. Returns the text that
    /// upstream writes to its tab writer.
    pub fn run_api_resources(&self, lists: &[ApiResourceList]) -> Result<String> {
        let mut flat: Vec<ApiResource> = Vec::new();
        for list in lists {
            if list.resources.is_empty() {
                continue;
            }
            // `schema.ParseGroupVersion`: "v1" is the core group.
            let (group, version) = match list.group_version.split_once('/') {
                None => (String::new(), list.group_version.clone()),
                Some((g, v)) if !v.contains('/') => (g.to_string(), v.to_string()),
                Some(_) => continue,
            };
            for resource in &list.resources {
                if resource.verbs.is_empty() {
                    continue;
                }
                // filter apiGroup
                if self.group_changed && self.api_group != group {
                    continue;
                }
                // filter namespaced
                if self.ns_changed && self.namespaced != resource.namespaced {
                    continue;
                }
                // filter to resources that support the specified verbs
                if !self.verbs.iter().all(|v| resource.verbs.contains(v)) {
                    continue;
                }
                // filter to resources that belong to the specified categories
                if !self
                    .categories
                    .iter()
                    .all(|c| resource.categories.contains(c))
                {
                    continue;
                }
                let mut r = resource.clone();
                r.group = group.clone();
                r.version = version.clone();
                flat.push(r);
            }
        }
        if flat.is_empty() {
            return Ok(String::new());
        }
        // `sort.Stable(sortableResource{..})`: by the sort key (group by
        // default), ties by name.
        let key = |r: &ApiResource| match self.sort_by.as_str() {
            "name" => r.name.clone(),
            "kind" => r.kind.clone(),
            _ => r.group.clone(),
        };
        flat.sort_by(|a, b| key(a).cmp(&key(b)).then_with(|| a.name.cmp(&b.name)));
        self.print_obj(&flat)
    }

    fn print_obj(&self, flat: &[ApiResource]) -> Result<String> {
        match self.output.as_str() {
            "json" | "yaml" => {
                let list = serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "APIResourceList",
                    "groupVersion": "",
                    "resources": flat,
                });
                return Ok(if self.output == "json" {
                    format!("{}\n", serde_json::to_string_pretty(&list)?)
                } else {
                    crate::printers::go_yaml::marshal(&list)?
                });
            }
            "name" => {
                // `NamePrinter.PrintObj`.
                let mut out = String::new();
                for r in flat {
                    out.push_str(&r.name);
                    if !r.group.is_empty() {
                        out.push('.');
                        out.push_str(&r.group);
                    }
                    out.push('\n');
                }
                return Ok(out);
            }
            _ => {}
        }
        // `HumanReadablePrinter.PrintObj` with `printContextHeaders`.
        let wide = self.output == "wide";
        let mut out = String::new();
        if !self.no_headers {
            let mut cols = vec!["NAME", "SHORTNAMES", "APIVERSION", "NAMESPACED", "KIND"];
            if wide {
                cols.extend(["VERBS", "CATEGORIES"]);
            }
            out.push_str(&cols.join("\t"));
            out.push('\n');
        }
        for r in flat {
            let gv = if r.group.is_empty() {
                r.version.clone()
            } else {
                format!("{}/{}", r.group, r.version)
            };
            let mut cells = vec![
                r.name.clone(),
                r.short_names.join(","),
                gv,
                r.namespaced.to_string(),
                r.kind.clone(),
            ];
            if wide {
                cells.push(r.verbs.join(","));
                cells.push(r.categories.join(","));
            }
            out.push_str(&cells.join("\t"));
            out.push('\n');
        }
        Ok(crate::printers::table::tab_format(&out))
    }
}

/// What discovery yielded: the lists, and the group versions that could not
/// be discovered, with why.
#[derive(Debug, Default)]
pub struct PreferredResources {
    pub lists: Vec<ApiResourceList>,
    pub failed: Vec<(String, String)>,
}

/// The per-group half of `ServerPreferredResources`: every resource once, at
/// the preferred version, or at another when that one does not serve it.
/// `versions` is `(version, groupVersion, resources)` in the server's order.
fn select_preferred(
    out: &mut PreferredResources,
    preferred: &str,
    versions: Vec<(String, String, Vec<ApiResource>)>,
) {
    // Resource name -> (index into `out.lists`, resource).
    let mut selected = std::collections::BTreeMap::new();
    for (version, group_version, resources) in versions {
        let index = out.lists.len();
        out.lists.push(ApiResourceList {
            group_version,
            resources: Vec::new(),
        });
        for r in resources {
            // Subresources are ignored.
            if r.name.contains('/') || (version != preferred && selected.contains_key(&r.name)) {
                continue;
            }
            selected.insert(r.name.clone(), (index, r));
        }
    }
    for (index, resource) in selected.into_values() {
        out.lists[index].resources.push(resource);
    }
}

impl PreferredResources {
    /// `ErrGroupDiscoveryFailed.Error` (discovery_client.go).
    fn failure(&self) -> Option<String> {
        if self.failed.is_empty() {
            return None;
        }
        let mut groups: Vec<String> = self
            .failed
            .iter()
            .map(|(gv, error)| format!("{gv}: {error}"))
            .collect();
        groups.sort();
        Some(format!(
            "unable to retrieve the complete list of server APIs: {}",
            groups.join(", ")
        ))
    }
}

/// `ServerPreferredResources` (client-go discovery/discovery_client.go) over
/// `APIGroupDiscoveryList` documents (converted as
/// discovery/aggregated_discovery.go does). A group's first listed version is
/// its preferred one.
pub fn preferred_resources(docs: &[&serde_json::Value]) -> PreferredResources {
    let mut out = PreferredResources::default();
    let items = |v: &serde_json::Value, key: &str| -> Vec<serde_json::Value> {
        v.get(key)
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default()
    };
    let text = |v: &serde_json::Value, pointer: &str| {
        v.pointer(pointer)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    for group in docs.iter().flat_map(|d| items(d, "items")) {
        let name = text(&group, "/metadata/name");
        let mut versions = Vec::new();
        let mut preferred = String::new();
        for version in items(&group, "versions") {
            let v = text(&version, "/version");
            let group_version = if name.is_empty() {
                v.clone()
            } else {
                format!("{name}/{v}")
            };
            // `StaleGroupVersionError`.
            if text(&version, "/freshness") == "Stale" {
                let error = format!("stale GroupVersion discovery: {group_version}");
                out.failed.push((group_version, error));
                continue;
            }
            if preferred.is_empty() {
                preferred.clone_from(&v);
            }
            let mut resources = Vec::new();
            for r in items(&version, "resources") {
                let kind = text(&r, "/responseKind/kind");
                // `convertAPIResource` drops a resource without a GVK.
                if kind.is_empty() {
                    continue;
                }
                let strings = |key: &str| {
                    items(&r, key)
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                };
                resources.push(ApiResource {
                    name: text(&r, "/resource"),
                    singular_name: text(&r, "/singularResource"),
                    namespaced: text(&r, "/scope") == "Namespaced",
                    kind,
                    verbs: strings("verbs"),
                    short_names: strings("shortNames"),
                    categories: strings("categories"),
                    ..Default::default()
                });
            }
            versions.push((v, group_version, resources));
        }
        select_preferred(&mut out, &preferred, versions);
    }
    out
}

/// The server's preferred resources. `cached` keeps the discovery cache;
/// without it the cache is invalidated first (`RunAPIResources`).
pub async fn discover(
    client: &ApiClient,
    cache: Option<Arc<DiskDiscoveryCache>>,
    cached: bool,
) -> Result<PreferredResources> {
    if let Some(c) = cache.as_ref().filter(|_| !cached) {
        c.invalidate();
    }
    let (core, apis) = RestMapper::discovery_documents(client, &cache).await?;
    let aggregated =
        |d: &serde_json::Value| d.get("kind").is_some_and(|k| k == "APIGroupDiscoveryList");
    // A server without aggregated discovery answers with `APIVersions` /
    // `APIGroupList`.
    if !aggregated(&core) || !aggregated(&apis) {
        return legacy_preferred_resources(&discovery_client(client), cache.as_deref(), apis).await;
    }
    Ok(preferred_resources(&[&core, &apis]))
}

/// `ServerResourcesForGroupVersion` through the disk cache
/// (cached/disk/cached_discovery.go): the cached list when there is one.
async fn group_version_resources(
    client: &ApiClient,
    cache: Option<&DiskDiscoveryCache>,
    group_version: &str,
) -> Result<ApiResourceList> {
    let name = format!("serverresources_{}.json", group_version.replace('/', "_"));
    let path = if group_version == "v1" {
        "/api/v1".to_string()
    } else {
        format!("/apis/{group_version}")
    };
    if let Some(v) = cache.and_then(|c| c.get_cached_file(&name)) {
        return Ok(serde_json::from_value(v)?);
    }
    let fetched: Result<serde_json::Value> = match cache {
        Some(c) => c.fetch(client, &path, "application/json").await,
        None => client.get_raw_with_accept(&path, "application/json").await,
    };
    let v = match fetched {
        // Only core/v1 tolerates a 404 (`ServerResourcesForGroupVersion`).
        Err(e) if group_version == "v1" && kubernetes_rs_client::api_status::is_not_found(&e) => {
            // Cached like any answer (cached_discovery.go).
            serde_json::json!({"groupVersion": "v1", "resources": []})
        }
        fetched => fetched?,
    };
    let list = serde_json::from_value(v.clone())?;
    if let Some(c) = cache {
        c.write_cached_file(&name, &v);
    }
    Ok(list)
}

/// Unaggregated discovery: the resources of the core group and of every
/// version of every group in `apis` (`fetchGroupVersionResources`), then
/// `ServerPreferredResources`' selection.
async fn legacy_preferred_resources(
    client: &ApiClient,
    cache: Option<&DiskDiscoveryCache>,
    apis: serde_json::Value,
) -> Result<PreferredResources> {
    let core = group_version_resources(client, cache, "v1").await?;
    let groups: ApiGroupList = serde_json::from_value(apis).context("parsing the API groups")?;
    let mut out = PreferredResources::default();
    select_preferred(
        &mut out,
        "v1",
        vec![("v1".to_string(), "v1".to_string(), core.resources)],
    );
    for group in groups.groups {
        let mut versions = Vec::new();
        for v in group.versions {
            let group_version = format!("{}/{}", group.name, v.version);
            match group_version_resources(client, cache, &group_version).await {
                Ok(list) => versions.push((v.version, v.group_version, list.resources)),
                Err(e) => out.failed.push((v.group_version, e.to_string())),
            }
        }
        select_preferred(&mut out, &group.preferred_version.version, versions);
    }
    Ok(out)
}

/// Run `kubectl api-resources` with full options.
pub async fn execute_with_options(client: &ApiClient, opts: &ApiResourceOptions) -> Result<()> {
    opts.validate()?;
    opts.validate_output()?;
    let found = discover(client, global_cache(), opts.cached).await?;
    print!("{}", opts.run_api_resources(&found.lists)?);
    // Upstream prints what it got, then returns the discovery error.
    match found.failure() {
        Some(message) => anyhow::bail!(message),
        None => Ok(()),
    }
}
