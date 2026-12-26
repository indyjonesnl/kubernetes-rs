use super::apply_patcher::{self, Applied, DeleteSettings, Force, OpenApiPatch};
use crate::commands::apply_prune;
use crate::commands::create_common::get_validation_directive;
use crate::commands::describe::typed::status_message;
use crate::commands::edit::{preserve_on_error, resource_of, EditSession, Editor};
use crate::discovery::RestMapper;
use crate::record::Recorder;
use crate::resource_builder::{add_source_to_err, aggregate};
use crate::types::ApplyCommands;
use crate::validation::Validator;
use anyhow::{Context, Result};
use kubernetes_rs_client::csaupgrade;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::fieldmanager::fieldset::{field_path, Set};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use walkdir::WalkDir;

/// Options controlling how `kubectl apply` behaves.
#[derive(Debug, Clone)]
pub struct ApplyOptions {
    /// One or more file paths or directories.
    pub files: Vec<String>,
    /// Optional namespace override.
    pub namespace: Option<String>,
    /// Dry-run mode string (e.g. "client", "server", "none").
    pub dry_run: Option<String>,
    /// Use server-side apply.
    pub server_side: bool,
    /// `--force`: client-side delete and recreate on failed updates.
    pub force: bool,
    /// `--cascade` and `--grace-period`, of the `--force` and `--prune` deletes.
    pub delete: DeleteSettings,
    /// `--timeout` of the wait for the `--force` delete.
    pub timeout: std::time::Duration,
    /// `--overwrite`.
    pub overwrite: bool,
    /// `--openapi-patch`.
    pub openapi_patch: bool,
    /// `--force-conflicts`: take ownership of conflicting fields on a
    /// server-side apply (`PatchOptions.Force`, apply.go:583).
    pub force_conflicts: bool,
    /// Recurse into directories.
    pub recursive: bool,
    /// Field manager name for server-side apply.
    pub field_manager: String,
    /// The subresource server-side apply operates on; empty is the object.
    pub subresource: String,
    /// Output format: json, yaml, or name.
    pub output: Option<String>,
    /// Validation directive: true/strict, false/ignore, warn.
    pub validate: Option<String>,
    /// `--record` (apply.go `ApplyOptions.Recorder`).
    pub recorder: Recorder,
    /// `-l`: only the objects whose labels match are applied (and pruned).
    pub selector: Option<String>,
    /// `--all`: prune without a selector.
    pub all: bool,
    /// `--prune`.
    pub prune: bool,
    /// `--prune-allowlist`, `<group/version/kind>`.
    pub prune_allowlist: Vec<String>,
}

impl Default for ApplyOptions {
    fn default() -> Self {
        Self {
            files: Vec::new(),
            namespace: None,
            dry_run: None,
            server_side: false,
            force: false,
            delete: DeleteSettings::default(),
            timeout: std::time::Duration::ZERO,
            overwrite: true,
            openapi_patch: true,
            force_conflicts: false,
            recursive: false,
            field_manager: "kubectl-client-side-apply".to_string(),
            subresource: String::new(),
            output: None,
            validate: None,
            recorder: Recorder::default(),
            selector: None,
            all: false,
            prune: false,
            prune_allowlist: Vec::new(),
        }
    }
}

/// `cmdutil.GetDryRunStrategy` (helpers.go:712): "client" and any
/// `strconv.ParseBool` true spelling (deprecated boolean form) mean client.
fn dry_run_is_client(v: Option<&str>) -> bool {
    matches!(
        v,
        Some("client" | "1" | "t" | "T" | "TRUE" | "true" | "True")
    )
}

/// `ApplyOptions.Validate` flag conflicts (apply.go:391-424).
pub fn validate_options(o: &ApplyOptions) -> Result<(), String> {
    if o.force_conflicts && !o.server_side {
        return Err("--force-conflicts only works with --server-side".into());
    }
    if o.server_side && dry_run_is_client(o.dry_run.as_deref()) {
        return Err(
            "--dry-run=client doesn't work with --server-side (did you mean --dry-run=server instead?)"
                .into(),
        );
    }
    if o.server_side && o.force {
        return Err("--force cannot be used with --server-side".into());
    }
    if o.dry_run.as_deref() == Some("server") && o.force {
        return Err("--dry-run=server cannot be used with --force".into());
    }
    let selector = o.selector.as_deref().unwrap_or("");
    if o.all && !selector.is_empty() {
        return Err("cannot set --all and --selector at the same time".into());
    }
    if o.prune {
        if o.force {
            return Err("--force cannot be used with --prune".into());
        }
        if !o.all && selector.is_empty() {
            return Err("all resources selected for prune without explicitly passing --all. To prune all resources, pass the --all flag. If you did not mean to prune all resources, specify a label selector".into());
        }
        if o.server_side {
            return Err("--prune is in alpha and doesn't currently work on objects created by server-side apply".into());
        }
    }
    if !o.subresource.is_empty() && !o.server_side {
        return Err("--subresource can only be specified for --server-side".into());
    }
    Ok(())
}

/// Main entry point that honours all ApplyOptions.
pub async fn execute_with_options(client: &ApiClient, options: &ApplyOptions) -> Result<()> {
    validate_options(options).map_err(anyhow::Error::msg)?;
    // Build the list of file paths to process.
    let file_paths = collect_files(&options.files, options.recursive)?;

    if file_paths.is_empty() {
        anyhow::bail!("no files to apply — specify at least one file with -f");
    }

    // Build query-parameter suffix.
    let query = build_query_string(options);
    // `ToPrinter` parses the template before anything is applied.
    if let Some(o) = options
        .output
        .as_deref()
        .filter(|o| super::get::is_template_format(o))
    {
        super::get::OutputFormat::from_str(o)?;
    }

    // Build the REST mapper once, up front — discovery is a pair of HTTP
    // round-trips, so re-fetching it per document would be wasteful for
    // multi-document manifests.
    let mut mapper = RestMapper::from_server(client).await?;

    // `shouldPrintObject`: any format but `name` prints once, after every
    // object was applied (`printObjects`).
    let print_at_end = options
        .output
        .as_deref()
        .is_some_and(|o| !o.is_empty() && !o.eq_ignore_ascii_case("name"));
    let mut applied: Vec<ApplyResult> = Vec::new();

    let selector = options.selector.as_deref().filter(|s| !s.is_empty());
    let matcher = selector
        .map(|s| {
            kubernetes_rs_common::label_selector::LabelSelector::parse(s)
                .map_err(|e| anyhow::anyhow!("the provided selector \"{s}\" is not valid: {e}"))
        })
        .transpose()?;
    let prune_resources = if options.prune {
        apply_prune::resources(client, &mut mapper, &options.prune_allowlist).await?
    } else {
        Vec::new()
    };
    let mut visited = apply_prune::Visited::default();
    // `EnforceNamespace` (apply.go `Run`).
    if let Some(ns) = options.namespace.as_ref().filter(|n| !n.is_empty()) {
        visited.namespaces.insert(ns.clone());
    }
    // `GetObjects`: everything is read and passed through the builder's
    // `Schema` (apply.go:468-475) before anything is applied.
    let directive = match options.validate.as_deref() {
        Some(flag) => get_validation_directive(flag)?,
        None => "Ignore",
    };
    let mut validator = Validator::new(client, directive);
    let mut documents = Vec::new();
    let mut errs = Vec::new();
    for path in &file_paths {
        read_objects(path, &mut validator, &mut documents, &mut errs).await;
    }
    // `LabelSelectorParam` drops the objects read that do not match.
    if let Some(matcher) = &matcher {
        documents.retain(|(_, value)| matcher.matches_resource(value));
    }
    if documents.is_empty() && errs.is_empty() {
        anyhow::bail!("no objects passed to apply");
    }

    let openapi = OpenApiPatch::new(client)
        .overwrite(options.overwrite)
        .openapi_patch(options.openapi_patch);
    for (source, value) in &documents {
        let info = (source.as_str(), value);
        let result =
            match apply_resource(client, &openapi, &mut mapper, info, &query, options).await {
                Ok(result) => result,
                Err(e) => {
                    errs.push(e);
                    continue;
                }
            };
        if let Some(uid) = result.response["metadata"]["uid"].as_str() {
            visited.uids.insert(uid.to_string());
        }
        if let Some(ns) = result.response["metadata"]["namespace"].as_str() {
            visited.namespaces.insert(ns.to_string());
        }
        // Format output based on --output flag
        if print_at_end {
            applied.push(result);
        } else {
            format_output(&result, options)?;
        }
    }
    // `printObjects` is the post-processor, which `Run` skips after an error.
    if let Some(e) = aggregate(errs) {
        return Err(e);
    }

    // Several objects are printed as one `v1.List`.
    if applied.len() > 1 {
        let items: Vec<Value> = applied.iter_mut().map(|r| r.response.take()).collect();
        applied.truncate(1);
        applied[0].response =
            serde_json::json!({"apiVersion": "v1", "kind": "List", "metadata": {}, "items": items});
    }
    if let Some(result) = applied.first() {
        format_output(result, options)?;
    }

    // `PrintAndPrunePostProcessor`: print, then prune.
    if options.prune {
        if options.namespace.is_some() && options.prune_allowlist.is_empty() {
            eprintln!("Deprecated: kubectl apply will no longer prune non-namespaced resources by default when used with the --namespace flag in a future release. To preserve the current behaviour, list the resources you want to target explicitly in the --prune-allowlist flag.");
        }
        let pruner = apply_prune::Pruner {
            client,
            selector,
            delete: &options.delete,
            visited: &visited,
            dry_run_client: dry_run_is_client(options.dry_run.as_deref()),
            dry_run_server: options.dry_run.as_deref() == Some("server"),
        };
        let mut pruned = Vec::new();
        // `pruner.prune` prints each object as it deletes it, so what went
        // before a failure is still reported.
        let result = pruner.prune_all(&prune_resources, &mut pruned).await;
        for (mapping, mut object) in pruned {
            // Items of a list carry no apiVersion/kind.
            object["apiVersion"] = Value::from(if mapping.group.is_empty() {
                mapping.version.clone()
            } else {
                format!("{}/{}", mapping.group, mapping.version)
            });
            object["kind"] = Value::from(mapping.kind.clone());
            format_output(
                &ApplyResult {
                    kind: mapping.kind.clone(),
                    api_group: mapping.group.clone(),
                    name: object["metadata"]["name"]
                        .as_str()
                        .unwrap_or("")
                        .to_string(),
                    action: ApplyAction::Pruned,
                    response: object,
                },
                options,
            )?;
        }
        result?;
    }

    Ok(())
}

/// `StreamVisitor.Visit` (cli-runtime/pkg/resource/visitor.go:590-618): the
/// documents of one source up to the first that does not parse or validate.
/// Its error, or that of a source that cannot be read, goes to `errs`, and the
/// other sources are still read (`ContinueOnError`).
async fn read_objects(
    path: &str,
    validator: &mut Validator,
    documents: &mut Vec<(String, Value)>,
    errs: &mut Vec<anyhow::Error>,
) {
    let text = match crate::manifest::read_source(path) {
        Ok(text) => text,
        Err(e) => return errs.push(e),
    };
    for document in serde_yaml::Deserializer::from_str(&text) {
        let value = match Value::deserialize(document) {
            Ok(value) => value,
            Err(e) => {
                errs.push(anyhow::anyhow!("error parsing {path}: {e}"));
                break;
            }
        };
        // Empty documents (e.g. a trailing `---`) are skipped.
        if value.is_null() {
            continue;
        }
        if let Err(e) = validator.validate(path, &value).await {
            errs.push(e);
            break;
        }
        documents.push((path.to_string(), value));
    }
}

// ---------------------------------------------------------------------------
// File collection
// ---------------------------------------------------------------------------

/// The sources `-f` names (`FilenameParam`, cli-runtime/pkg/resource/
/// builder.go:255-301): `-` and URLs as given, shell patterns and directories
/// expanded to files.
pub fn collect_files(inputs: &[String], recursive: bool) -> Result<Vec<String>> {
    let mut result = Vec::new();

    for input in inputs {
        if input == "-" || crate::manifest::is_url(input) {
            result.push(input.clone());
            continue;
        }
        let matches = expand_if_file_pattern(input)?;
        for path in &matches {
            collect_path(path, recursive, &mut result)?;
        }
        // `Builder.Path` (builder.go:448-450): nothing named so far is a
        // manifest.
        if result.is_empty() {
            anyhow::bail!(
                "error reading [{}]: recognized file extensions are [.json .yaml .yml]",
                matches.join(" ")
            );
        }
    }

    Ok(result)
}

/// `expandIfFilePattern` (builder.go:1229-1241): only a path that does not
/// exist is taken as a pattern.
fn expand_if_file_pattern(pattern: &str) -> Result<Vec<String>> {
    let missing = || anyhow::anyhow!("the path {pattern:?} does not exist");
    match fs::metadata(pattern) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        _ => return Ok(vec![pattern.to_string()]),
    }
    let matches = crate::go_filepath::glob(pattern)
        .map_err(|e| anyhow::anyhow!("pattern {pattern:?} is not valid: {e}"))?;
    if matches.is_empty() {
        return Err(missing());
    }
    Ok(matches)
}

/// `ExpandPathsToFileVisitors` (visitor.go:506-537): a file named directly is
/// read whatever its extension; in a directory, everything that is not itself
/// a directory (symlinks included) is read if the extension matches.
fn collect_path(path: &str, recursive: bool, result: &mut Vec<String>) -> Result<()> {
    if !Path::new(path).is_dir() {
        result.push(path.to_string());
        return Ok(());
    }
    let depth = if recursive { usize::MAX } else { 1 };
    for entry in WalkDir::new(path).max_depth(depth).sort_by_file_name() {
        let entry =
            entry.with_context(|| format!("Failed to read directory entry under {path}"))?;
        if !entry.file_type().is_dir() && is_manifest_file(entry.path()) {
            result.push(entry.path().to_string_lossy().into_owned());
        }
    }
    Ok(())
}

/// Return true if the file extension indicates a Kubernetes manifest.
pub fn is_manifest_file(path: &Path) -> bool {
    matches!(
        path.extension().and_then(|e| e.to_str()),
        Some("yaml") | Some("yml") | Some("json")
    )
}

// ---------------------------------------------------------------------------
// Query string building
// ---------------------------------------------------------------------------

pub fn build_query_string(options: &ApplyOptions) -> String {
    let mut params: Vec<String> = Vec::new();

    if let Some(ref dr) = options.dry_run {
        if dr == "server" || dr == "client" || dr == "none" {
            // For server-side dry run we pass the query param.
            if dr == "server" {
                params.push("dryRun=All".to_string());
            }
        }
    }

    if options.server_side {
        params.extend(field_manager_param(&options.field_manager));
        if options.force_conflicts {
            params.push("force=true".to_string());
        }
    }

    if let Some(ref v) = options.validate {
        let directive = match v.as_str() {
            "true" | "strict" | "Strict" => "Strict",
            "warn" | "Warn" => "Warn",
            "false" | "ignore" | "Ignore" => "Ignore",
            other => other,
        };
        params.push(format!("fieldValidation={}", directive));
    }

    if params.is_empty() {
        String::new()
    } else {
        format!("?{}", params.join("&"))
    }
}

/// The `fieldManager` query parameter, form-encoded as `url.Values` does it.
/// An empty name sends none (cli-runtime `resource.Helper`,
/// pkg/resource/helper.go: `if m.FieldManager != ""`).
pub(crate) fn field_manager_param(field_manager: &str) -> Option<String> {
    (!field_manager.is_empty()).then(|| {
        url::form_urlencoded::Serializer::new(String::new())
            .append_pair("fieldManager", field_manager)
            .finish()
    })
}

// ---------------------------------------------------------------------------
// Output formatting
// ---------------------------------------------------------------------------

/// Information returned from a single apply operation for output formatting.
#[derive(Debug, Clone)]
pub struct ApplyResult {
    pub kind: String,
    pub api_group: String,
    pub name: String,
    pub action: ApplyAction,
    pub response: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApplyAction {
    Created,
    Configured,
    /// Client-side apply had nothing to patch.
    Unchanged,
    ServerSideApplied,
    Pruned,
}

impl ApplyResult {
    /// Return the resource label like "deployment.apps/nginx".
    pub fn resource_label(&self) -> String {
        let kind_lower = self.kind.to_lowercase();
        if self.api_group.is_empty() {
            format!("{}/{}", kind_lower, self.name)
        } else {
            format!("{}.{}/{}", kind_lower, self.api_group, self.name)
        }
    }
}

pub fn format_output(result: &ApplyResult, options: &ApplyOptions) -> Result<()> {
    let output = options.output.as_deref().map(super::get::canonical_format);
    match output.as_deref() {
        Some("json") => {
            if let Ok(pretty) = serde_json::to_string_pretty(&result.response) {
                println!("{}", pretty);
            }
        }
        Some("yaml") => {
            print!("{}", crate::printers::go_yaml::marshal(&result.response)?);
        }
        Some("name") => {
            println!("{}", result.resource_label());
        }
        // The template printers (`apply.go` `ToPrinter`).
        Some(o) if super::get::is_template_format(o) => {
            let mut object = result.response.clone();
            super::diff::omit_managed_fields(&mut object);
            // `printObjects` returns the printer's error.
            super::get::format_output(&object, &super::get::OutputFormat::from_str(o)?)?;
        }
        _ => {
            // Default: standard kubectl output
            let action = match result.action {
                ApplyAction::Created => "created",
                ApplyAction::Configured => "configured",
                ApplyAction::Unchanged => "unchanged",
                ApplyAction::ServerSideApplied => "serverside-applied",
                ApplyAction::Pruned => "pruned",
            };
            // `PrintFlagsWithDryRunStrategy`.
            let dry_run = match options.dry_run.as_deref() {
                Some("server") => " (server dry run)",
                v if dry_run_is_client(v) => " (dry run)",
                _ => "",
            };
            println!("{} {action}{dry_run}", result.resource_label());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// last-applied-configuration annotation
// ---------------------------------------------------------------------------

pub const LAST_APPLIED_ANNOTATION: &str = "kubectl.kubernetes.io/last-applied-configuration";

/// Inject the `last-applied-configuration` annotation into a JSON Value
/// representing the resource being applied.  The annotation stores the
/// *original* input config (before the annotation itself was added) serialised
/// as compact JSON, matching the behaviour of real kubectl.
pub fn set_last_applied_annotation(value: &mut Value) {
    let clean = strip_last_applied(value);
    let annotation_value = serde_json::to_string(&clean).unwrap_or_default();

    let Some(obj) = value.as_object_mut() else {
        return;
    };
    let metadata = obj.entry("metadata").or_insert_with(|| json!({}));
    let Some(meta_obj) = metadata.as_object_mut() else {
        return;
    };
    let annotations = meta_obj.entry("annotations").or_insert_with(|| json!({}));
    if let Some(ann) = annotations.as_object_mut() {
        ann.insert(
            LAST_APPLIED_ANNOTATION.to_string(),
            Value::String(annotation_value),
        );
    }
}

/// Return a copy of the value with the last-applied annotation removed
/// (used to build the annotation value without recursion).
pub fn strip_last_applied(value: &Value) -> Value {
    let mut clean = value.clone();
    if let Some(metadata) = clean.get_mut("metadata") {
        if let Some(annotations) = metadata.get_mut("annotations") {
            if let Some(ann) = annotations.as_object_mut() {
                ann.remove(LAST_APPLIED_ANNOTATION);
                if ann.is_empty() {
                    // Remove empty annotations map entirely.
                    if let Some(m) = metadata.as_object_mut() {
                        m.remove("annotations");
                    }
                }
            }
        }
    }
    clean
}

/// Outcome of `SetLastAppliedOptions.Validate` for one object.
#[derive(Debug, PartialEq)]
pub enum SetLastAppliedPlan {
    NoChange,
    /// JSON merge patch (`PatchBuffer.Patch`, type `types.MergePatchType`).
    Patch(Value),
}

/// `jsonpatch.CreateMergePatch` (RFC 7386 diff), used by `editor.GetApplyPatch`.
pub fn create_merge_patch(before: &Value, after: &Value) -> Value {
    match (before, after) {
        (Value::Object(b), Value::Object(a)) => {
            let mut patch = serde_json::Map::new();
            for (k, av) in a {
                match b.get(k) {
                    Some(bv) if bv == av => {}
                    Some(bv) => {
                        patch.insert(k.clone(), create_merge_patch(bv, av));
                    }
                    None => {
                        patch.insert(k.clone(), av.clone());
                    }
                }
            }
            for k in b.keys() {
                if !a.contains_key(k) {
                    patch.insert(k.clone(), Value::Null);
                }
            }
            Value::Object(patch)
        }
        _ => after.clone(),
    }
}

/// `editor.GetApplyPatch` (cmd/util/editor/editoptions.go:584-606): returns the
/// merge patch that sets the last-applied annotation to the JSON of `obj`
/// exactly as read (no stripping), plus that JSON (`diffBuf`).
pub fn get_apply_patch(obj: &Value) -> Result<(Value, String)> {
    let before_json = serde_json::to_string(obj)?;
    let mut copy = obj.clone();
    let root = copy
        .as_object_mut()
        .context("object is not a JSON object")?;
    let metadata = root.entry("metadata").or_insert_with(|| json!({}));
    let annotations = metadata
        .as_object_mut()
        .context("metadata is not an object")?
        .entry("annotations")
        .or_insert_with(|| json!({}));
    annotations
        .as_object_mut()
        .context("annotations is not an object")?
        .insert(
            LAST_APPLIED_ANNOTATION.to_string(),
            Value::String(before_json.clone()),
        );
    Ok((create_merge_patch(obj, &copy), before_json))
}

/// `cmdutil.StripComments` (cmd/util/helpers.go:849-874): YAML to JSON, falling
/// back to `ManualStrip` when the text does not parse.
pub fn strip_comments(file: &str) -> String {
    match serde_yaml::from_str::<Value>(file) {
        Ok(v) => serde_json::to_string(&v).unwrap_or_else(|_| manual_strip(file)),
        Err(_) => manual_strip(file),
    }
}

/// `cmdutil.ManualStrip` (cmd/util/helpers.go:858-874).
fn manual_strip(file: &str) -> String {
    let lines: Vec<&str> = file.split('\n').collect();
    let mut stripped = String::new();
    for (i, line) in lines.iter().enumerate() {
        let t = line.trim();
        if t.starts_with('#') && !t.starts_with("#!") {
            continue;
        }
        stripped.push_str(line);
        if i < lines.len() - 1 {
            stripped.push('\n');
        }
    }
    stripped
}

/// Per-object body of `SetLastAppliedOptions.Validate`
/// (apply_set_last_applied.go:148-188) after the live object was fetched:
/// no annotation on the live object needs `--create-annotation`; otherwise the
/// patch is only planned when `StripComments(original) != StripComments(diffBuf)`.
pub fn plan_set_last_applied(
    live: &Value,
    file_obj: &Value,
    create_annotation: bool,
    name: &str,
) -> Result<SetLastAppliedPlan> {
    let (patch, diff_buf) = get_apply_patch(file_obj)?;
    // util.GetOriginalConfiguration (pkg/util/apply.go:29-44).
    let original = live
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
        .and_then(|v| v.as_str());
    if original.is_none() && !create_annotation {
        anyhow::bail!(
            "no last-applied-configuration annotation found on resource: {name}, to create the annotation, run the command with --create-annotation"
        );
    }
    if strip_comments(original.unwrap_or("")) == strip_comments(&diff_buf) {
        return Ok(SetLastAppliedPlan::NoChange);
    }
    Ok(SetLastAppliedPlan::Patch(patch))
}

/// `resource.RequireNamespace` / `SetNamespace` helpers chained by the builder
/// for `NamespaceParam(ns).DefaultNamespace().FilenameParam(enforce, ..)`
/// (cli-runtime resource/builder.go:1184-1188, visitor.go:640-680): an empty
/// namespace is defaulted (and written back into the object); with
/// `enforce`, a different one is rejected. Returns the effective namespace.
pub fn default_and_require_namespace(
    obj: &mut Value,
    namespaced: bool,
    namespace: &str,
    enforce: bool,
) -> Result<Option<String>> {
    if !namespaced {
        return Ok(None);
    }
    let current = obj
        .pointer("/metadata/namespace")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if current.is_empty() {
        let root = obj.as_object_mut().context("object is not a JSON object")?;
        let meta = root.entry("metadata").or_insert_with(|| json!({}));
        if let Some(m) = meta.as_object_mut() {
            m.insert("namespace".into(), Value::String(namespace.to_string()));
        }
        return Ok(Some(namespace.to_string()));
    }
    if enforce && current != namespace {
        anyhow::bail!(
            "the namespace from the provided object {current:?} does not match the namespace {namespace:?}. You must pass '--namespace={current}' to perform this operation."
        );
    }
    Ok(Some(current))
}

/// `Flatten()` (FlattenListVisitor): expand `*List` objects into their items.
pub fn flatten_lists(docs: Vec<Value>) -> Vec<Value> {
    let mut out = Vec::new();
    for d in docs {
        let is_list = d
            .get("kind")
            .and_then(Value::as_str)
            .is_some_and(|k| k.ends_with("List"));
        match (is_list, d.get("items").and_then(Value::as_array)) {
            (true, Some(items)) => out.extend(items.iter().cloned()),
            _ => out.push(d),
        }
    }
    out
}

/// Every document of the `-f` sources (`collect_files`), unflattened.
fn read_filename_documents(filenames: &[String], recursive: bool) -> Result<Vec<(String, Value)>> {
    let mut docs = Vec::new();
    for f in filenames {
        for path in collect_files(std::slice::from_ref(f), recursive)? {
            for v in crate::manifest::read_documents(&path)? {
                docs.push((path.clone(), serde_json::to_value(&v)?));
            }
        }
    }
    Ok(docs)
}

/// An object that passed `Validate` and awaits `RunSetLastApplied`.
struct PendingSetLastApplied {
    /// `PatchBuffer.Patch` (merge patch).
    patch: Value,
    path: String,
    /// `info.Object` after `info.Get()`: the live object.
    live: Value,
}

/// `SetLastAppliedOptions.Validate` then `RunSetLastApplied`
/// (apply_set_last_applied.go:130-215). Every document is validated and
/// planned first; patches are only sent afterwards, so a later bad document
/// leaves earlier ones untouched.
#[allow(clippy::too_many_arguments)]
async fn run_set_last_applied(
    client: &ApiClient,
    filenames: &[String],
    recursive: bool,
    output: &str,
    create_annotation: bool,
    dry_run: &str,
    namespace: &str,
    enforce_namespace: bool,
) -> Result<()> {
    use crate::commands::create_common::{get_dry_run_strategy, DryRunStrategy};
    // Complete
    let dry_run = get_dry_run_strategy(dry_run)?;
    let operation = match dry_run {
        DryRunStrategy::Client => "configured (dry run)",
        DryRunStrategy::Server => "configured (server dry run)",
        DryRunStrategy::None => "configured",
    };
    // Validate
    let mut mapper = RestMapper::from_server(client).await?;
    // `Flatten`: the items of a list keep its source.
    let docs: Vec<(String, Value)> = read_filename_documents(filenames, recursive)?
        .into_iter()
        .flat_map(|(source, doc)| {
            flatten_lists(vec![doc])
                .into_iter()
                .map(move |doc| (source.clone(), doc))
        })
        .collect();
    let mut pending: Vec<PendingSetLastApplied> = Vec::new();
    for (source, mut file_obj) in docs {
        let kind = file_obj
            .get("kind")
            .and_then(|k| k.as_str())
            .context("Missing 'kind' field")?
            .to_string();
        let name = file_obj
            .pointer("/metadata/name")
            .and_then(|n| n.as_str())
            .context("Missing 'metadata.name' field")?
            .to_string();
        let api_version = file_obj
            .get("apiVersion")
            .and_then(|k| k.as_str())
            .unwrap_or("")
            .to_string();
        // mapper.go:66-73: RESTMapping(gk, version); NoKindMatchError is
        // wrapped with a CRD hint.
        let mapping = mapper.resolve_gvk_or_refresh(client, &api_version, &kind).await.ok_or_else(|| {
            anyhow::anyhow!(
                "resource mapping not found for name: {name:?} namespace: {:?}: no matches for kind {kind:?} in version {api_version:?}\nensure CRDs are installed first",
                file_obj.pointer("/metadata/namespace").and_then(|n| n.as_str()).unwrap_or("")
            )
        })?;
        let obj_ns = default_and_require_namespace(
            &mut file_obj,
            mapping.namespaced,
            namespace,
            enforce_namespace,
        )?;
        let path = crate::ops::build_path(&mapping, obj_ns.as_deref(), Some(&name));
        // "Verify the object exists in the cluster before trying to patch it".
        let mut live: Value = match client.get(&path).await {
            Ok(v) => v,
            // errors.IsNotFound is returned as is.
            Err(e @ kubernetes_rs_client::http::GetError::NotFound(_)) => {
                return Err(crate::ops::map_get_error(e));
            }
            Err(e) => {
                let namespace = obj_ns.as_deref().unwrap_or_default();
                let verb = apply_patcher::retrieving_current(&mapping, namespace, &name);
                let e = crate::ops::map_get_error(e);
                return Err(add_source_to_err(&verb, &source, e));
            }
        };
        match plan_set_last_applied(&live, &file_obj, create_annotation, &name)? {
            SetLastAppliedPlan::NoChange => {
                println!("set-last-applied {name}: no changes required.");
            }
            SetLastAppliedPlan::Patch(patch) => {
                if let Some(m) = live.as_object_mut() {
                    for k in ["apiVersion", "kind"] {
                        if !m.contains_key(k) {
                            if let Some(v) = file_obj.get(k) {
                                m.insert(k.to_string(), v.clone());
                            }
                        }
                    }
                }
                pending.push(PendingSetLastApplied { patch, path, live });
            }
        }
    }
    // RunSetLastApplied
    for p in pending {
        let mut final_obj = p.live;
        if dry_run != DryRunStrategy::Client {
            let q = if dry_run == DryRunStrategy::Server {
                "?dryRun=All"
            } else {
                ""
            };
            final_obj = client
                .patch::<Value, Value>(
                    &format!("{}{q}", p.path),
                    &p.patch,
                    "application/merge-patch+json",
                )
                .await?;
        }
        print!(
            "{}",
            crate::commands::create_common::print_obj_with_operation(
                &final_obj, output, operation
            )?
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Core apply logic
// ---------------------------------------------------------------------------

async fn apply_resource(
    client: &ApiClient,
    openapi: &OpenApiPatch,
    mapper: &mut RestMapper,
    (source, value): (&str, &Value),
    query: &str,
    options: &ApplyOptions,
) -> Result<ApplyResult> {
    let mut json = value.clone();
    // apply.go:558: before anything is sent, or saved as last applied.
    options.recorder.record(&mut json);
    let kind = json
        .get("kind")
        .and_then(|k| k.as_str())
        .context("Missing 'kind' field")?
        .to_string();

    let mapping = mapper
        .resolve_or_refresh(client, &kind)
        .await
        .ok_or_else(|| {
            anyhow::anyhow!("error: the server doesn't have a resource type \"{kind}\"")
        })?;

    // apply.go:562-567.
    let generated = json
        .pointer("/metadata/generateName")
        .and_then(Value::as_str);
    if let (None, Some(generated)) = (crate::ops::value_name(&json), generated) {
        anyhow::bail!("from {generated}: cannot use generate name with apply");
    }

    let ns = options.namespace.clone();

    let (action, response) = if options.server_side {
        let response = server_side_apply(client, mapping, &json, query, options).await?;
        apply_patcher::warn_if_deleting(&response);
        (ApplyAction::ServerSideApplied, response)
    } else if dry_run_is_client(options.dry_run.as_deref()) {
        // apply.go `applyOneObject`: the object is looked up, nothing is sent.
        // `info.Get()` replaces `info.Object` with the live object
        // (cli-runtime resource/visitor.go `Info.Get`), so that is what an
        // existing object prints.
        let name = crate::ops::value_name(&json).context("resource is missing metadata.name")?;
        let namespace = mapping.namespaced.then(|| {
            ns.or_else(|| crate::ops::value_namespace(&json))
                .unwrap_or_else(|| "default".to_string())
        });
        let path = crate::ops::build_path(mapping, namespace.as_deref(), Some(&name));
        match client.get::<Value>(&path).await {
            Ok(live) => (ApplyAction::Configured, live),
            Err(kubernetes_rs_client::http::GetError::NotFound(_)) => {
                set_last_applied_annotation(&mut json);
                crate::ops::prune_nulls_from_map(&mut json);
                if let Some(namespace) = namespace {
                    json["metadata"]["namespace"] = Value::from(namespace);
                }
                (ApplyAction::Created, json.clone())
            }
            Err(e) => {
                let namespace = namespace.as_deref().unwrap_or_default();
                let verb = apply_patcher::retrieving_current(mapping, namespace, &name);
                let e = crate::ops::map_get_error(e);
                return Err(add_source_to_err(&verb, source, e));
            }
        }
    } else {
        // last-applied-configuration annotation (client-side apply only).
        set_last_applied_annotation(&mut json);
        // `applyOneObject` and `Patcher` write under the client-side field
        // manager; the server-side query already names one.
        let mut query = query.to_string();
        if let Some(param) = field_manager_param(&options.field_manager) {
            query.push(if query.is_empty() { '?' } else { '&' });
            query.push_str(&param);
        }
        let force = options.force.then(|| Force {
            delete: options.delete.clone(),
            timeout: options.timeout,
        });
        let (applied, response) = apply_patcher::apply_object(
            client,
            openapi,
            mapping,
            ns.as_deref(),
            &json,
            &query,
            force.as_ref(),
            source,
        )
        .await?;
        let action = match applied {
            Applied::Created => ApplyAction::Created,
            Applied::Configured => ApplyAction::Configured,
            Applied::Unchanged => ApplyAction::Unchanged,
        };
        (action, response)
    };

    let name = crate::ops::value_name(&json).unwrap_or_default();

    Ok(ApplyResult {
        kind,
        api_group: mapping.group.clone(),
        name,
        action,
        response,
    })
}

// ---------------------------------------------------------------------------
// Server-side apply (apply.go:575-680, 830-975)
// ---------------------------------------------------------------------------

const APPLY_PATCH: &str = "application/apply-patch+yaml";
const JSON_PATCH: &str = "application/json-patch+json";
/// `fieldManagerServerSideApply` (apply.go:1091).
const SERVER_SIDE_MANAGER: &str = "kubectl";
/// `fieldManagerLastAppliedAnnotation` (apply.go:1093).
const LAST_APPLIED_MANAGER: &str = "kubectl-last-applied";
/// `maxPatchRetry` (patcher.go).
const MAX_PATCH_RETRY: usize = 5;

/// Sends the object as it was read as an apply patch, then moves what
/// client-side apply owned over to the server-side manager. A failed migration
/// only warns: the object was applied, and the next apply tries again.
async fn server_side_apply(
    client: &ApiClient,
    mapping: &crate::discovery::ResourceMapping,
    object: &Value,
    query: &str,
    options: &ApplyOptions,
) -> Result<Value> {
    let name = crate::ops::value_name(object).context("resource is missing metadata.name")?;
    let namespace = mapping.namespaced.then(|| {
        options
            .namespace
            .clone()
            .or_else(|| crate::ops::value_namespace(object))
            .unwrap_or_else(|| "default".to_string())
    });
    let mut item = crate::ops::build_path(mapping, namespace.as_deref(), Some(&name));
    let object_path = item.clone();
    // `helper.WithSubresource`: the migration's patches go there too.
    if !options.subresource.is_empty() {
        item = format!("{item}/{}", options.subresource);
    }
    let data = serde_json::to_vec(object)?;
    let apply_path = format!("{item}{query}");
    let mut response: Value = client
        .patch_bytes(&apply_path, data.clone(), APPLY_PATCH)
        .await
        .map_err(server_side_apply_error)?;

    if let Err(e) = save_last_applied(client, &item, object, &mut response, options).await {
        eprintln!("Warning: failed to migrate {LAST_APPLIED_ANNOTATION} for Server-Side Apply. This is non-fatal and will be retried next time you apply. Error: {e}");
        return Ok(response);
    }
    match migrate_to_server_side(client, &item, &object_path, &mut response, options).await {
        Err(e) => eprintln!("Warning: server rejected managed fields migration to Server-Side Apply. This is non-fatal and will be retried next time you apply. Error: {e}"),
        Ok(false) => {}
        // Applied again, so that dropped fields are finally removed.
        Ok(true) => match client.patch_bytes(&apply_path, data, APPLY_PATCH).await {
            Ok(applied) => response = applied,
            Err(e) => eprintln!("Warning: failed to re-apply configuration after performing Server-Side Apply migration. This is non-fatal and will be retried next time you apply. Error: {e}"),
        },
    }
    Ok(response)
}

fn server_side_apply_error(err: anyhow::Error) -> anyhow::Error {
    use kubernetes_rs_client::api_status::{is_conflict, reason_and_code_for_error};
    // `%v` in `applyOneObject` leaves `Status.Message` alone.
    let message = status_message(&err.to_string());
    // `isIncompatibleServerError`.
    if reason_and_code_for_error(&err).1 == 415 {
        return anyhow::anyhow!("Server-side apply not available on the server: ({message})");
    }
    if !is_conflict(&err) {
        return err;
    }
    anyhow::anyhow!(
        "{message}
Please review the fields above--they currently have other managers. Here
are the ways you can resolve this warning:
* If you intend to manage all of these fields, please re-run the apply
  command with the `--force-conflicts` flag.
* If you do not intend to manage all of the fields, please edit your
  manifest to remove references to the fields that should keep their
  current managers.
* You may co-own fields by updating your manifest to match the existing
  value; in this case, you'll become the manager if the other manager(s)
  stop managing the field (remove it from their configuration).
See https://kubernetes.io/docs/reference/using-api/server-side-apply/#conflicts"
    )
}

/// The query of a migration request: the apply's, under `field_manager` and
/// without `force`.
fn migration_query(options: &ApplyOptions, field_manager: &str) -> String {
    build_query_string(&ApplyOptions {
        field_manager: field_manager.to_string(),
        force_conflicts: false,
        ..options.clone()
    })
}

/// `lastAppliedAnnotationFieldPath`.
fn last_applied_field() -> Set {
    let mut fields = Set::new();
    fields.insert(&field_path(&[
        "metadata",
        "annotations",
        LAST_APPLIED_ANNOTATION,
    ]));
    fields
}

/// `saveLastApplyAnnotationIfNecessary`: gives the annotation an `Apply` owner,
/// so that the server keeps it up to date.
async fn save_last_applied(
    client: &ApiClient,
    item: &str,
    object: &Value,
    live: &mut Value,
    options: &ApplyOptions,
) -> Result<()> {
    // apply.go:816-821: the server keeps the annotation up to date for the
    // default manager only.
    if options.field_manager != SERVER_SIDE_MANAGER {
        return Ok(());
    }
    let Some(annotation) = live
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
        .cloned()
    else {
        return Ok(());
    };
    let entries = csaupgrade::managed_fields(live)?;
    if !csaupgrade::find_fields_owners(&entries, "Apply", &last_applied_field()).is_empty() {
        return Ok(());
    }
    let mut metadata = json!({
        "name": live.pointer("/metadata/name"),
        "annotations": {LAST_APPLIED_ANNOTATION: annotation},
    });
    if let Some(namespace) = live.pointer("/metadata/namespace") {
        metadata["namespace"] = namespace.clone();
    }
    let just_annotation = json!({
        "apiVersion": object.get("apiVersion"),
        "kind": object.get("kind"),
        "metadata": metadata,
    });
    let path = format!("{item}{}", migration_query(options, LAST_APPLIED_MANAGER));
    *live = client
        .patch_bytes(&path, serde_json::to_vec(&just_annotation)?, APPLY_PATCH)
        .await?;
    Ok(())
}

/// `migrateToSSAIfNecessary`: the client-side managers are the `Update` owners
/// of the last-applied annotation.
async fn migrate_to_server_side(
    client: &ApiClient,
    item: &str,
    object_path: &str,
    live: &mut Value,
    options: &ApplyOptions,
) -> Result<bool> {
    let entries = csaupgrade::managed_fields(live)?;
    let managers: BTreeSet<String> =
        csaupgrade::find_fields_owners(&entries, "Update", &last_applied_field())
            .into_iter()
            .map(|entry| entry.manager.clone().unwrap_or_default())
            .collect();
    let path = format!("{item}{}", migration_query(options, &options.field_manager));
    let mut conflict = None;
    for _ in 0..MAX_PATCH_RETRY {
        let Some(patch) =
            csaupgrade::upgrade_managed_fields_patch(live, &managers, &options.field_manager, "")?
        else {
            return Ok(false);
        };
        match client
            .patch_bytes(&path, serde_json::to_vec(&patch)?, JSON_PATCH)
            .await
        {
            Ok(migrated) => {
                *live = migrated;
                return Ok(true);
            }
            Err(e) if kubernetes_rs_client::api_status::is_conflict(&e) => conflict = Some(e),
            Err(e) => return Err(e),
        }
        *live = client
            .get(object_path)
            .await
            .map_err(crate::ops::map_get_error)?;
    }
    conflict.map_or(Ok(false), Err)
}

// ---------------------------------------------------------------------------
// Subcommand support (view-last-applied, set-last-applied, edit-last-applied)
// ---------------------------------------------------------------------------

/// Resolve an API path for a resource type and name.
pub fn resolve_api_path(resource_type: &str, name: &str, namespace: &str) -> Result<String> {
    let path = match resource_type {
        "pod" | "pods" | "po" => {
            format!("/api/v1/namespaces/{}/pods/{}", namespace, name)
        }
        "service" | "services" | "svc" => {
            format!("/api/v1/namespaces/{}/services/{}", namespace, name)
        }
        "deployment" | "deployments" | "deploy" => {
            format!(
                "/apis/apps/v1/namespaces/{}/deployments/{}",
                namespace, name
            )
        }
        "statefulset" | "statefulsets" | "sts" => {
            format!(
                "/apis/apps/v1/namespaces/{}/statefulsets/{}",
                namespace, name
            )
        }
        "daemonset" | "daemonsets" | "ds" => {
            format!("/apis/apps/v1/namespaces/{}/daemonsets/{}", namespace, name)
        }
        "configmap" | "configmaps" | "cm" => {
            format!("/api/v1/namespaces/{}/configmaps/{}", namespace, name)
        }
        "secret" | "secrets" => {
            format!("/api/v1/namespaces/{}/secrets/{}", namespace, name)
        }
        "serviceaccount" | "serviceaccounts" | "sa" => {
            format!("/api/v1/namespaces/{}/serviceaccounts/{}", namespace, name)
        }
        "job" | "jobs" => {
            format!("/apis/batch/v1/namespaces/{}/jobs/{}", namespace, name)
        }
        "cronjob" | "cronjobs" | "cj" => {
            format!("/apis/batch/v1/namespaces/{}/cronjobs/{}", namespace, name)
        }
        "role" | "roles" => {
            format!(
                "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/roles/{}",
                namespace, name
            )
        }
        "rolebinding" | "rolebindings" => {
            format!(
                "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/rolebindings/{}",
                namespace, name
            )
        }
        "clusterrole" | "clusterroles" => {
            format!("/apis/rbac.authorization.k8s.io/v1/clusterroles/{}", name)
        }
        "clusterrolebinding" | "clusterrolebindings" => {
            format!(
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{}",
                name
            )
        }
        "namespace" | "namespaces" | "ns" => {
            format!("/api/v1/namespaces/{}", name)
        }
        "node" | "nodes" => {
            format!("/api/v1/nodes/{}", name)
        }
        _ => anyhow::bail!(
            "Unsupported resource type for apply subcommands: {}",
            resource_type
        ),
    };
    Ok(path)
}

/// Execute apply subcommands (edit-last-applied, set-last-applied, view-last-applied)
pub async fn execute_subcommand(
    client: &ApiClient,
    command: ApplyCommands,
    default_namespace: &str,
    enforce_namespace: bool,
    recorder: &Recorder,
) -> Result<()> {
    match command {
        ApplyCommands::ViewLastApplied {
            resource_type,
            name,
            namespace,
            output,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let path = resolve_api_path(&resource_type, &name, ns)?;

            let resource: Value = client
                .get(&path)
                .await
                .map_err(|e| anyhow::anyhow!("{}", e))
                .context("Failed to get resource")?;

            let annotation = resource
                .get("metadata")
                .and_then(|m| m.get("annotations"))
                .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
                .and_then(|v| v.as_str());

            match annotation {
                Some(config) => {
                    let fmt = output.as_deref().unwrap_or("yaml");
                    match fmt {
                        "json" => {
                            // Parse and re-pretty-print
                            let parsed: Value = serde_json::from_str(config)
                                .unwrap_or_else(|_| Value::String(config.to_string()));
                            println!("{}", serde_json::to_string_pretty(&parsed)?);
                        }
                        _ => {
                            // Convert JSON annotation to YAML
                            let parsed: Value = serde_json::from_str(config)
                                .unwrap_or_else(|_| Value::String(config.to_string()));
                            print!("{}", crate::printers::go_yaml::marshal(&parsed)?);
                        }
                    }
                }
                None => {
                    anyhow::bail!(
                        "no last-applied-configuration annotation found on {}/{}",
                        resource_type,
                        name
                    );
                }
            }
        }
        ApplyCommands::SetLastApplied {
            filename,
            recursive,
            output,
            create_annotation,
            dry_run,
            namespace,
        } => {
            // `Complete`: `f.ToRawKubeConfigLoader().Namespace()` yields the
            // namespace and whether it was set explicitly (enforced).
            let enforce = enforce_namespace || namespace.is_some();
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            run_set_last_applied(
                client,
                &filename,
                recursive,
                output.as_deref().unwrap_or(""),
                create_annotation,
                dry_run.as_deref().unwrap_or("none"),
                ns,
                enforce,
            )
            .await?;
        }
        ApplyCommands::EditLastApplied {
            resource_type,
            name,
            namespace,
            record: _,
            validate,
        } => {
            let ns = namespace.as_deref().unwrap_or(default_namespace);
            let path = resolve_api_path(&resource_type, &name, ns)?;

            let resource: Value = client
                .get(&path)
                .await
                .map_err(|e| anyhow::anyhow!("{}", e))
                .context("Failed to get resource")?;

            let annotation = resource
                .get("metadata")
                .and_then(|m| m.get("annotations"))
                .and_then(|a| a.get(LAST_APPLIED_ANNOTATION))
                .and_then(|v| v.as_str());

            let current_config = match annotation {
                Some(config) => config.to_string(),
                None => {
                    anyhow::bail!(
                        "no last-applied-configuration annotation found on {}/{}",
                        resource_type,
                        name
                    );
                }
            };

            // Write to temp file for editing
            let parsed: Value = serde_json::from_str(&current_config)?;
            let yaml_str = crate::printers::go_yaml::marshal(&parsed)?;
            // `editor.NewDefaultEditor(editorEnvs())`.
            let editor = Editor::new_default(&["KUBE_EDITOR", "EDITOR"]);
            let directive = get_validation_directive(validate.as_deref().unwrap_or("strict"))?;
            let mut session = EditSession {
                editor: &editor,
                validator: Validator::new(client, directive),
                apply_mode: true,
                json: false,
                windows_line_endings: cfg!(windows),
                resource: resource_of(&path),
                name: &name,
            };
            let Some((edited, tmp_path)) = session.run(&yaml_str).await? else {
                return Ok(());
            };
            let saved = async {
                let mut edited_value: Value = serde_yaml::from_str(&edited)?;
                // `visitAnnotation` then `annotationPatch`: the change cause goes
                // into the configuration stored in the annotation.
                recorder.record(&mut edited_value);
                let new_annotation = serde_json::to_string(&edited_value)?;

                // Update the annotation
                let patch = json!({
                    "metadata": {
                        "annotations": {
                            LAST_APPLIED_ANNOTATION: new_annotation,
                        }
                    }
                });
                let _: Value = client
                    .patch(
                        &format!("{path}?fieldValidation={directive}"),
                        &patch,
                        "application/strategic-merge-patch+json",
                    )
                    .await
                    .context("Failed to update last-applied-configuration")?;
                anyhow::Ok(())
            }
            .await;
            preserve_on_error(saved, &tmp_path)?;

            println!(
                "{}/{} last-applied-configuration edited",
                resource_type, name
            );
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
