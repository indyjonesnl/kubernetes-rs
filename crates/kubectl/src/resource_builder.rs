//! The slice of `resource.Builder` (cli-runtime/pkg/resource/builder.go) that
//! the commands acting on `(-f FILENAME | TYPE NAME)` share: `FilenameParam`,
//! `ResourceTypeOrNameArgs`, `LabelSelectorParam`, `Flatten`,
//! `RequireNamespace` and `ContinueOnError`.

use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::{label_selector_query, list_value, value_name, value_namespace};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;

/// What the command line selects.
#[derive(Debug, Default)]
pub struct Selection<'a> {
    /// `TYPE NAME...` or `TYPE/NAME...`.
    pub args: &'a [String],
    pub namespace: &'a str,
    /// `--namespace` was given: manifests must not name another one
    /// (`RequireNamespace`).
    pub enforce_namespace: bool,
    /// `-f/--filename`.
    pub filenames: &'a [String],
    /// `-R/--recursive` for directories in `-f`.
    pub recursive: bool,
    /// `-k/--kustomize`.
    pub kustomize: Option<&'a str>,
    pub selector: Option<&'a str>,
    pub all: bool,
}

impl Selection<'_> {
    /// Whether the input is manifests (`-f` or `-k`), not arguments.
    pub fn from_files(&self) -> bool {
        !self.filenames.is_empty() || self.kustomize.is_some()
    }
}

/// One resource the builder yields: `info.Object` is the file's object for
/// `-f`, and is fetched lazily (`RetrieveLazy`) for name/selector targets.
pub struct Target {
    pub mapping: ResourceMapping,
    pub namespace: String,
    pub name: String,
    pub object: Option<Value>,
}

/// `utilerrors.NewAggregate`: one error is itself, several render as `[a, b]`.
pub fn aggregate(mut errs: Vec<anyhow::Error>) -> Option<anyhow::Error> {
    match errs.len() {
        0 => None,
        1 => errs.pop(),
        _ => Some(anyhow!(
            "[{}]",
            errs.iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The objects of `-f`/`-k`, lists flattened.
pub fn read_objects(s: &Selection<'_>) -> Result<Vec<Value>> {
    // `FilenameOptions.validate` (builder.go:150).
    if !s.filenames.is_empty() && s.kustomize.is_some() {
        bail!("only one of -f or -k can be specified");
    }
    if s.kustomize.is_some() && s.recursive {
        bail!("the -k flag can't be used with -f or -R");
    }
    // builder.go:1069/1127.
    if !s.args.is_empty() {
        bail!("when paths, URLs, or stdin is provided as input, you may not specify a resource by arguments as well");
    }
    if let Some(dir) = s.kustomize {
        let yaml = crate::commands::kustomize::build_yaml_preferring_external(dir.as_ref())?;
        return crate::manifest::parse_objects(&yaml);
    }
    let mut out = Vec::new();
    for f in crate::commands::apply::collect_files(s.filenames, s.recursive)? {
        out.extend(crate::manifest::parse_objects(
            &crate::manifest::read_source(&f)?,
        )?);
    }
    Ok(out)
}

/// The resources the command acts on. Per-object failures are returned apart
/// (`ContinueOnError`) so the valid targets are still processed.
pub async fn build_targets(
    client: &ApiClient,
    s: &Selection<'_>,
    mapper: &mut RestMapper,
) -> Result<(Vec<Target>, Vec<anyhow::Error>)> {
    let mut targets: Vec<Target> = Vec::new();
    let mut errs: Vec<anyhow::Error> = Vec::new();
    if s.from_files() {
        let objects = read_objects(s)?;
        // builder.go:1158-1164: `LabelSelectorParam` filters the path visitor too.
        let selector = match s.selector.map(str::trim).filter(|s| !s.is_empty()) {
            Some(sel) => Some(
                kubernetes_rs_common::label_selector::LabelSelector::parse(sel)
                    .map_err(|e| anyhow!("the provided selector \"{sel}\" is not valid: {e}"))?,
            ),
            None => None,
        };
        for doc in objects {
            if let Some(sel) = &selector {
                if !sel.matches_resource(&doc) {
                    continue;
                }
            }
            match file_target(client, s, mapper, doc).await {
                Ok(t) => targets.push(t),
                Err(e) => errs.push(e),
            }
        }
        return Ok((targets, errs));
    }
    let (first, rest) = s.args.split_first().ok_or_else(|| {
        anyhow!("You must provide one or more resources by argument or filename.")
    })?;
    let pairs: Vec<(String, Option<String>)> = if first.contains('/') {
        s.args
            .iter()
            .map(|x| {
                let (t, n) = crate::commands::get::parse_resource_slash(x);
                (t.to_string(), n.map(String::from))
            })
            .collect()
    } else if rest.is_empty() {
        first.split(',').map(|t| (t.to_string(), None)).collect()
    } else {
        rest.iter()
            .map(|n| (first.clone(), Some(n.clone())))
            .collect()
    };
    // builder.go:visitBySelector: a selector (or --all, which is the
    // everything-selector) cannot be combined with names or resource/name.
    if s.all || s.selector.is_some_and(|s| !s.trim().is_empty()) {
        if first.contains('/') {
            bail!("selectors and the all flag cannot be used when passing resource/name arguments");
        }
        if pairs.iter().any(|(_, n)| n.is_some()) {
            bail!("name cannot be provided when a selector is specified");
        }
    }
    for (t, name) in pairs {
        let m = mapper
            .resolve_or_refresh(client, &t)
            .await
            .ok_or_else(|| anyhow!("the server doesn't have a resource type \"{t}\""))?;
        match name {
            Some(n) => targets.push(Target {
                mapping: m.clone(),
                namespace: s.namespace.to_string(),
                name: n,
                object: None,
            }),
            None => {
                if !s.all && s.selector.is_none() {
                    bail!("resource(s) were provided, but no name was specified");
                }
                let q = label_selector_query(s.selector);
                for it in list_value(client, m, Some(s.namespace), false, &q).await? {
                    if let Some(n) = value_name(&it) {
                        targets.push(Target {
                            mapping: m.clone(),
                            namespace: value_namespace(&it)
                                .unwrap_or_else(|| s.namespace.to_string()),
                            name: n,
                            object: Some(it),
                        });
                    }
                }
            }
        }
    }
    Ok((targets, errs))
}

/// The `Info` of one manifest object.
async fn file_target(
    client: &ApiClient,
    s: &Selection<'_>,
    mapper: &mut RestMapper,
    doc: Value,
) -> Result<Target> {
    let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
    let api_version = doc.get("apiVersion").and_then(Value::as_str).unwrap_or("");
    let (group, version) = api_version.rsplit_once('/').unwrap_or(("", api_version));
    let no_match = || anyhow!("no matches for kind \"{kind}\" in version \"{api_version}\"");
    let found = mapper
        .all()
        .iter()
        .find(|m| m.kind == kind && m.group == group)
        .ok_or_else(no_match)?;
    // `RESTMapping(gk, version)`: the manifest's version must be served, and is
    // the version the request uses.
    let mut mapping = found.clone();
    if mapping.version != version {
        if !version_serves_kind(client, group, version, kind).await {
            return Err(no_match());
        }
        mapping.version = version.to_string();
    }
    let name = value_name(&doc).unwrap_or_default();
    if name.is_empty() {
        bail!("resource name may not be empty");
    }
    let own = value_namespace(&doc).filter(|n| !n.is_empty());
    // `RequireNamespace` (visitor.go:666).
    if let Some(ns) = own.as_deref() {
        if s.enforce_namespace && mapping.namespaced && ns != s.namespace {
            bail!(
                "the namespace from the provided object \"{ns}\" does not match the namespace \"{}\". You must pass '--namespace={ns}' to perform this operation.",
                s.namespace
            );
        }
    }
    Ok(Target {
        mapping,
        namespace: own.unwrap_or_else(|| s.namespace.to_string()),
        name,
        object: Some(doc),
    })
}

/// Whether the server serves `kind` in `group/version` (discovery
/// `APIResourceList`), the check `RESTMapping(gk, version)` makes.
async fn version_serves_kind(client: &ApiClient, group: &str, version: &str, kind: &str) -> bool {
    let path = if group.is_empty() {
        format!("/api/{version}")
    } else {
        format!("/apis/{group}/{version}")
    };
    match client.get::<Value>(&path).await {
        Ok(list) => list
            .get("resources")
            .and_then(Value::as_array)
            .is_some_and(|rs| {
                rs.iter().any(|r| {
                    r.get("kind").and_then(Value::as_str) == Some(kind)
                        && !r
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .contains('/')
                })
            }),
        Err(_) => false,
    }
}
