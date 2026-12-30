//! The slice of `resource.Builder` (cli-runtime/pkg/resource/builder.go) that
//! the commands acting on `(-f FILENAME | TYPE NAME)` share: `FilenameParam`,
//! `ResourceTypeOrNameArgs`, `LabelSelectorParam`, `Flatten`,
//! `RequireNamespace` and `ContinueOnError`.

use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::{label_selector_query, list_value, value_name, value_namespace};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::api_status::ApiStatusError;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;

/// What the command line selects.
#[derive(Debug, Default, Clone, Copy)]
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
    /// `--field-selector` (`FieldSelectorParam`).
    pub field_selector: Option<&'a str>,
    pub all: bool,
    /// `-A/--all-namespaces`.
    pub all_namespaces: bool,
    /// `RequestChunksOf`: the page size of a list; 0 asks for everything.
    pub chunk_size: i64,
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

/// `utilerrors.Aggregate` (apimachinery/pkg/util/errors/errors.go): several
/// errors, each still itself, so that `CheckErr` sees its status.
#[derive(Debug)]
pub struct Aggregate(pub Vec<anyhow::Error>);

/// `aggregate.Error()`: equal messages once, brackets around several.
impl std::fmt::Display for Aggregate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut seen: Vec<String> = Vec::new();
        for message in self.0.iter().map(|e| format!("{e:#}")) {
            if !seen.contains(&message) {
                seen.push(message);
            }
        }
        match seen.as_slice() {
            [one] => f.write_str(one),
            several => write!(f, "[{}]", several.join(", ")),
        }
    }
}

impl std::error::Error for Aggregate {}

/// `utilerrors.NewAggregate`, with the unwrapping of an aggregate of one that
/// `CheckErr` does.
pub fn aggregate(mut errs: Vec<anyhow::Error>) -> Option<anyhow::Error> {
    match errs.len() {
        0 => None,
        1 => errs.pop(),
        _ => Some(Aggregate(errs).into()),
    }
}

/// The flag combinations `-f`/`-k` refuse.
pub(crate) fn check_selection(s: &Selection<'_>) -> Result<()> {
    // `FilenameOptions.validate` (builder.go:150).
    if !s.filenames.is_empty() && s.kustomize.is_some() {
        bail!("only one of -f or -k can be specified");
    }
    if s.kustomize.is_some() && s.recursive {
        bail!("the -k flag can't be used with -f or -R");
    }
    // `visitByPaths` (builder.go:1120-1137), after `ResourceTypeOrNameArgs` has
    // sorted the arguments into resource types or resource/name tuples.
    if !s.args.is_empty() {
        resource_requests(s.args)?;
        if normalize_multiple_resources_args(s.args)
            .iter()
            .any(|a| a.contains('/'))
        {
            bail!("resource/name arguments cannot be provided when a path is specified");
        }
        bail!("when paths, URLs, or stdin is provided as input, you may not specify resource arguments as well");
    }
    Ok(())
}

/// The objects of `-f`/`-k`, lists flattened. A file that cannot be read or
/// parsed goes to `errs` and the others are still visited (`ContinueOnError`:
/// `visitByPaths` with `EagerVisitorList`).
pub fn read_objects(s: &Selection<'_>, errs: &mut Vec<anyhow::Error>) -> Result<Vec<Value>> {
    Ok(read_sources(s, errs)?
        .into_iter()
        .map(|(_, object)| object)
        .collect())
}

/// [`read_objects`], each with where it came from (`Info.Source`).
pub(crate) fn read_sources(
    s: &Selection<'_>,
    errs: &mut Vec<anyhow::Error>,
) -> Result<Vec<(String, Value)>> {
    check_selection(s)?;
    if let Some(dir) = s.kustomize {
        let yaml = crate::commands::kustomize::build_yaml_preferring_external(dir.as_ref())?;
        let objects = crate::manifest::parse_objects(&yaml)?;
        return Ok(objects.into_iter().map(|o| (dir.to_string(), o)).collect());
    }
    let mut out = Vec::new();
    for f in crate::commands::apply::collect_files(s.filenames, s.recursive)? {
        let (documents, error) = match crate::manifest::read_source(&f) {
            Ok(text) => crate::manifest::stream_documents(&text),
            Err(e) => (Vec::new(), Some(e)),
        };
        // `StreamVisitor.Visit`: the documents before a bad one are kept.
        out.extend(
            documents
                .into_iter()
                .flat_map(crate::manifest::flatten)
                .map(|object| (f.clone(), object)),
        );
        if let Some(e) = error {
            errs.push(anyhow!("error parsing {f}: {e:#}"));
        }
    }
    Ok(out)
}

/// `SplitResourceArgument` (builder.go): the comma-separated types, once each.
fn split_resource_argument(arg: &str) -> Vec<&str> {
    let mut out: Vec<&str> = Vec::new();
    for s in arg.split(',') {
        if !out.contains(&s) {
            out.push(s);
        }
    }
    out
}

/// `normalizeMultipleResourcesArgs` (builder.go): several types followed by
/// names are every `type/name` pair.
pub fn normalize_multiple_resources_args(args: &[String]) -> Vec<String> {
    if let [first, names @ ..] = args {
        let types = split_resource_argument(first);
        if types.len() > 1 && !names.is_empty() {
            return types
                .iter()
                .flat_map(|t| names.iter().map(move |n| format!("{t}/{n}")))
                .collect();
        }
    }
    args.to_vec()
}

/// `ResourceTypeOrNameArgs` (builder.go): what `TYPE NAME...`, `TYPE/NAME...`
/// and `TYPE1,TYPE2 NAME...` ask for, in order. A type without a name selects
/// the whole collection.
pub fn resource_requests(args: &[String]) -> Result<Vec<(String, Option<String>)>> {
    let args = normalize_multiple_resources_args(args);
    let Some((first, names)) = args.split_first() else {
        return Ok(Vec::new());
    };
    // `hasCombinedTypeArgs`.
    let slashed = args.iter().filter(|a| a.contains('/')).count();
    if slashed > 0 {
        if slashed != args.len() {
            bail!("there is no need to specify a resource type as a separate argument when passing arguments in resource/name form (e.g. 'kubectl get resource/<resource_name>' instead of 'kubectl get resource resource/<resource_name>'");
        }
        return args.iter().map(|a| split_resource_type_name(a)).collect();
    }
    let types = split_resource_argument(first);
    if names.is_empty() {
        return Ok(types.into_iter().map(|t| (t.to_string(), None)).collect());
    }
    // `visitByName`; several types were already paired with every name.
    Ok(names
        .iter()
        .map(|n| (types[0].to_string(), Some(n.clone())))
        .collect())
}

/// `splitResourceTypeName` (builder.go), for an argument with a slash.
pub(crate) fn split_resource_type_name(arg: &str) -> Result<(String, Option<String>)> {
    let mut segments = arg.split('/');
    let (resource, name) = (
        segments.next().unwrap_or_default(),
        segments.next().unwrap_or_default(),
    );
    if segments.next().is_some() {
        bail!("arguments in resource/name form may not have more than one slash");
    }
    if resource.is_empty() || name.is_empty() || split_resource_argument(resource).len() != 1 {
        bail!("arguments in resource/name form must have a single resource and name");
    }
    Ok((resource.to_string(), Some(name.to_string())))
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
        let objects = read_objects(s, &mut errs)?;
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
                Ok(t) if t.name.is_empty() => errs.push(anyhow!("resource name may not be empty")),
                Ok(t) => targets.push(t),
                Err(e) => errs.push(e),
            }
        }
        return Ok((targets, errs));
    }
    // `ResourceTypeOrNameArgs`: several types with names become `TYPE/NAME`;
    // otherwise categories (`all`) are expanded in the type argument.
    let mut args = normalize_multiple_resources_args(s.args);
    let slash_form = args.iter().any(|a| a.contains('/'));
    if let [first, names @ ..] = args.as_mut_slice() {
        if !slash_form {
            let replaced = mapper.replace_aliases(first);
            // `visitByName`.
            if replaced != *first && !names.is_empty() && replaced.contains(',') {
                bail!("you must specify only one resource");
            }
            *first = replaced;
        }
    }
    let pairs = resource_requests(&args)?;
    // builder.go:visitBySelector: a selector (or --all, which is the
    // everything-selector) cannot be combined with names or resource/name.
    let non_empty = |v: Option<&str>| v.is_some_and(|v| !v.trim().is_empty());
    let by_selector = s.all || non_empty(s.selector) || non_empty(s.field_selector);
    if pairs.is_empty() {
        // `visitBySelector` (builder.go:917), else `missingResourceError` (:118).
        if by_selector {
            bail!("at least one resource must be specified to use a selector");
        }
        bail!(
            "You must provide one or more resources by argument or filename.
Example resource specifications include:
   '-f rsrc.yaml'
   '--filename=rsrc.json'
   '<resource> <name>'
   '<resource>'"
        );
    }
    if by_selector {
        if slash_form {
            bail!("selectors and the all flag cannot be used when passing resource/name arguments");
        }
        if pairs.iter().any(|(_, n)| n.is_some()) {
            bail!("name cannot be provided when a selector is specified");
        }
    }
    // `resourceMappings`: a kind named twice (`pods,pod`) is listed once.
    let mut listed: Vec<(String, String)> = Vec::new();
    for (t, name) in pairs {
        let m = mapper
            .resolve_or_refresh(client, &t)
            .await
            .ok_or_else(|| anyhow!("the server doesn't have a resource type \"{t}\""))?;
        match name {
            // `visitByName` / `visitByResource` (builder.go:1035, :1096).
            Some(_) if s.all_namespaces && m.namespaced => {
                bail!("a resource cannot be retrieved by name across all namespaces");
            }
            Some(n) => targets.push(Target {
                mapping: m.clone(),
                namespace: s.namespace.to_string(),
                name: n,
                object: None,
            }),
            None => {
                // An empty `-l` is no selector (`LabelSelectorParam`).
                if !by_selector {
                    bail!("resource(s) were provided, but no name was specified");
                }
                let kind = (m.group.clone(), m.kind.clone());
                if listed.contains(&kind) {
                    continue;
                }
                listed.push(kind);
                let mut q = label_selector_query(s.selector);
                if let Some(f) = s.field_selector.map(str::trim).filter(|f| !f.is_empty()) {
                    q.push(if q.is_empty() { '?' } else { '&' });
                    q.push_str("fieldSelector=");
                    q.push_str(&crate::commands::get::urlencoding::encode(f));
                }
                if s.chunk_size > 0 {
                    q.push(if q.is_empty() { '?' } else { '&' });
                    q.push_str(&format!("limit={}", s.chunk_size));
                }
                // `ContinueOnError` / `EagerVisitorList` (visitor.go): a failed
                // list does not keep the other types from being visited.
                let items =
                    match list_value(client, m, Some(s.namespace), s.all_namespaces, &q).await {
                        Ok(items) => items,
                        Err(e) => {
                            errs.push(e);
                            continue;
                        }
                    };
                for it in items {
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

/// The `Info` of one manifest object. Its name may be empty (`generateName`).
pub(crate) async fn file_target(
    client: &ApiClient,
    s: &Selection<'_>,
    mapper: &mut RestMapper,
    doc: Value,
) -> Result<Target> {
    let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
    let api_version = doc.get("apiVersion").and_then(Value::as_str).unwrap_or("");
    let (group, version) = api_version.rsplit_once('/').unwrap_or(("", api_version));
    let no_match = || anyhow!("no matches for kind \"{kind}\" in version \"{api_version}\"");
    // `DeferredDiscoveryRESTMapper`: a miss on a cached discovery is retried
    // against the server.
    let mut mapping = mapper
        .retry_on_miss(client, |mapper| {
            mapper
                .all()
                .iter()
                .find(|m| m.kind == kind && m.group == group)
                .cloned()
        })
        .await
        .ok_or_else(no_match)?;
    // `RESTMapping(gk, version)`: the manifest's version must be served, and is
    // the version the request uses.
    if mapping.version != version {
        if !version_serves_kind(client, group, version, kind).await {
            return Err(no_match());
        }
        mapping.version = version.to_string();
    }
    let name = value_name(&doc).unwrap_or_default();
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
pub(crate) async fn version_serves_kind(
    client: &ApiClient,
    group: &str,
    version: &str,
    kind: &str,
) -> bool {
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

/// `cmdutil.AddSourceToErr` (cmd/util/helpers.go): a server status stays a
/// status, with the source named in its message.
pub fn add_source_to_err(verb: &str, source: &str, err: anyhow::Error) -> anyhow::Error {
    if source.is_empty() {
        return err;
    }
    // `FileVisitorForSTDIN` names its source.
    let source = if source == "-" { "STDIN" } else { source };
    let context = format!("error when {verb} \"{source}\"");
    let mut status = match err.downcast::<ApiStatusError>() {
        Ok(status) => status,
        Err(err) => return anyhow!("{context}: {err:#}"),
    };
    // The client has already put `StandardErrorMessage`'s text around
    // `Status.Message`.
    let prefix = match status.reason.as_str() {
        "Unauthorized" => "error: You must be logged in to the server (".to_string(),
        "" => "Error from server: ".to_string(),
        reason => format!("Error from server ({reason}): "),
    };
    status.message = match status.message.strip_prefix(&prefix) {
        Some(message) => format!("{prefix}{context}: {message}"),
        None => format!("{context}: {}", status.message),
    };
    status.into()
}
