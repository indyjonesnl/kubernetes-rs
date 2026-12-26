use crate::resource_builder::{add_source_to_err, aggregate};
use anyhow::{Context, Result};
use kubernetes_rs_client::api_status::is_not_found;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_client::reflector::{ApiListWatch, Store};
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{
    until_with_sync, Context as WaitContext, UntilError, WatchItem,
};
use std::sync::Arc;

/// Cascade strategy for delete operations, matching Kubernetes propagation policies.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum CascadeStrategy {
    /// Delete dependents in the background (default).
    #[default]
    Background,
    /// Block until all dependents are deleted.
    Foreground,
    /// Do not delete dependents.
    Orphan,
}

impl CascadeStrategy {
    /// `parseCascadingFlag` (delete/delete_flags.go).
    pub fn from_str_value(s: &str) -> Result<Self> {
        // `strconv.ParseBool`: the deprecated boolean form.
        let boolean = match s {
            "1" | "t" | "T" | "true" | "TRUE" | "True" => Some((Self::Background, "background")),
            "0" | "f" | "F" | "false" | "FALSE" | "False" => Some((Self::Orphan, "orphan")),
            _ => None,
        };
        if let Some((strategy, name)) = boolean {
            eprintln!("warning: --cascade={s} is deprecated (boolean value) and can be replaced with --cascade={name}.");
            return Ok(strategy);
        }
        match s {
            "background" => Ok(CascadeStrategy::Background),
            "foreground" => Ok(CascadeStrategy::Foreground),
            "orphan" => Ok(CascadeStrategy::Orphan),
            _ => anyhow::bail!(
                "invalid cascade value ({s}). Must be \"background\", \"foreground\", or \"orphan\""
            ),
        }
    }

    /// Return the Kubernetes propagation policy string for the API.
    pub fn propagation_policy(&self) -> &str {
        match self {
            CascadeStrategy::Background => "Background",
            CascadeStrategy::Foreground => "Foreground",
            CascadeStrategy::Orphan => "Orphan",
        }
    }
}

/// Options controlling delete behavior, passed through to the API server.
#[derive(Debug, Clone)]
pub struct DeleteOptions {
    /// Grace period in seconds. None means use the resource default.
    pub grace_period: Option<i64>,
    /// Force deletion (sets grace_period=0, cascade=Background).
    pub force: bool,
    /// Cascade strategy (foreground, background, orphan).
    pub cascade: CascadeStrategy,
    /// Server-side dry run — no changes are persisted.
    pub dry_run: bool,
    /// `--dry-run=client`: print what would be deleted, send nothing.
    pub client_dry_run: bool,
    /// Wait for resources to be fully deleted before returning.
    pub wait: bool,
    /// Output format. When "name", prints `resource/name` only.
    pub output: Option<String>,
    /// `--ignore-not-found`: treat NotFound as a successful deletion.
    pub ignore_not_found: bool,
    /// `--timeout`: how long `--wait` may take; `None` = a week (delete.go).
    pub timeout: Option<std::time::Duration>,
}

impl Default for DeleteOptions {
    fn default() -> Self {
        Self {
            grace_period: None,
            force: false,
            cascade: CascadeStrategy::Background,
            dry_run: false,
            client_dry_run: false,
            wait: false,
            output: None,
            ignore_not_found: false,
            timeout: None,
        }
    }
}

impl DeleteOptions {
    /// The grace-period rules of `DeleteOptions.Complete` (delete.go:188-205)
    /// and `Validate` (delete.go:300-305), applied to the raw flag values.
    /// `grace_period`: the `--grace-period` value (`None` = -1, unset).
    pub fn complete_grace(
        now: bool,
        force: bool,
        grace_period: Option<i64>,
    ) -> Result<Option<i64>> {
        // `if o.GracePeriod != -1` (delete.go:187): any explicit value, even a
        // negative one other than -1, conflicts with --now.
        if now && grace_period.is_some_and(|g| g != -1) {
            anyhow::bail!("--now and --grace-period cannot be specified together");
        }
        let mut gp = grace_period.filter(|g| *g >= 0);
        if now {
            gp = Some(1);
        }
        // `--grace-period=0` becomes 1 unless --force bypasses it.
        if gp == Some(0) && !force {
            gp = Some(1);
        }
        if force && gp.is_none() {
            gp = Some(0);
        }
        if force && gp.is_some_and(|g| g > 0) {
            anyhow::bail!("--force and --grace-period greater than 0 cannot be specified together");
        }
        Ok(gp)
    }

    /// Resolve force flag: when --force, grace_period becomes 0 and cascade becomes Background.
    pub fn resolve(&mut self) {
        if self.force {
            self.grace_period = Some(0);
            self.cascade = CascadeStrategy::Background;
        }
    }

    /// Build query parameters for the DELETE request.
    pub fn query_params(&self) -> Vec<(String, String)> {
        let mut params = Vec::new();

        if let Some(gp) = self.grace_period {
            params.push(("gracePeriodSeconds".to_string(), gp.to_string()));
        }

        if self.dry_run {
            params.push(("dryRun".to_string(), "All".to_string()));
        }

        params
    }

    /// Build the JSON body containing propagationPolicy for the DELETE request.
    pub fn delete_body(&self) -> Option<serde_json::Value> {
        let policy = self.cascade.propagation_policy();
        let mut body = serde_json::json!({
            "kind": "DeleteOptions",
            "apiVersion": "v1",
            "propagationPolicy": policy,
        });

        if let Some(gp) = self.grace_period {
            body["gracePeriodSeconds"] = serde_json::json!(gp);
        }

        Some(body)
    }

    /// Format the output message for a deleted resource.
    pub fn format_output(&self, resource_type: &str, name: &str) -> String {
        self.format_output_in(resource_type, name, None)
    }

    /// `PrintObj` (delete.go): a namespaced object's operation names its
    /// namespace.
    pub fn format_output_in(
        &self,
        resource_type: &str,
        name: &str,
        namespace: Option<&str>,
    ) -> String {
        if self.output.as_deref() == Some("name") {
            format!("{}/{}", resource_type_to_kind(resource_type), name)
        } else {
            let operation = if self.force {
                "force deleted"
            } else {
                "deleted"
            };
            let from = namespace
                .map(|ns| format!(" from {ns} namespace"))
                .unwrap_or_default();
            let dry_run_suffix = if self.client_dry_run {
                " (dry run)"
            } else if self.dry_run {
                " (server dry run)"
            } else {
                ""
            };
            format!(
                "{} \"{}\" {}{}{}",
                resource_type_to_kind(resource_type),
                name,
                operation,
                from,
                dry_run_suffix,
            )
        }
    }
}

/// Map CLI resource type aliases to canonical kind strings for output.
pub fn resource_type_to_kind(resource_type: &str) -> &str {
    match resource_type {
        "pod" | "pods" => "pod",
        "service" | "services" | "svc" => "service",
        "deployment" | "deployments" | "deploy" => "deployment.apps",
        "statefulset" | "statefulsets" | "sts" => "statefulset.apps",
        "daemonset" | "daemonsets" | "ds" => "daemonset.apps",
        "replicaset" | "replicasets" | "rs" => "replicaset.apps",
        "job" | "jobs" => "job.batch",
        "cronjob" | "cronjobs" | "cj" => "cronjob.batch",
        "configmap" | "configmaps" | "cm" => "configmap",
        "secret" | "secrets" => "secret",
        "serviceaccount" | "serviceaccounts" | "sa" => "serviceaccount",
        "ingress" | "ingresses" | "ing" => "ingress.networking.k8s.io",
        "persistentvolumeclaim" | "persistentvolumeclaims" | "pvc" => "persistentvolumeclaim",
        "persistentvolume" | "persistentvolumes" | "pv" => "persistentvolume",
        "storageclass" | "storageclasses" | "sc" => "storageclass.storage.k8s.io",
        "namespace" | "namespaces" | "ns" => "namespace",
        "node" | "nodes" => "node",
        "role" | "roles" => "role.rbac.authorization.k8s.io",
        "rolebinding" | "rolebindings" => "rolebinding.rbac.authorization.k8s.io",
        "clusterrole" | "clusterroles" => "clusterrole.rbac.authorization.k8s.io",
        "clusterrolebinding" | "clusterrolebindings" => {
            "clusterrolebinding.rbac.authorization.k8s.io"
        }
        other => other,
    }
}

/// `(kind, name, namespace)` of one `-f` document.
pub fn document_target(value: &serde_yaml::Value) -> Result<(String, String, Option<String>)> {
    let kind = value
        .get("kind")
        .and_then(|k| k.as_str())
        .context("Missing 'kind' field")?;
    let metadata = value.get("metadata").context("Missing 'metadata' field")?;
    let name = metadata
        .get("name")
        .and_then(|n| n.as_str())
        .context("Missing 'name' in metadata")?;
    let ns = metadata
        .get("namespace")
        .and_then(|n| n.as_str())
        .map(String::from);
    Ok((kind.to_string(), name.to_string(), ns))
}

pub async fn execute_with_selector(
    client: &ApiClient,
    resource_type: &str,
    selector: &str,
    namespace: &str,
    opts: &DeleteOptions,
) -> Result<()> {
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let mapping = mapper
        .resolve_or_refresh(client, resource_type)
        .await
        .ok_or_else(|| {
            anyhow::anyhow!(
                "error: the server doesn't have a resource type \"{}\"",
                resource_type
            )
        })?;

    let selector_query = format!("?labelSelector={}", urlencoding::encode(selector));
    let items =
        crate::ops::list_value(client, mapping, Some(namespace), false, &selector_query).await?;

    if items.is_empty() {
        println!("No resources found matching selector: {}", selector);
        return Ok(());
    }

    // Delete each resource
    for item in &items {
        let name = item
            .get("metadata")
            .and_then(|m| m.get("name"))
            .and_then(|n| n.as_str())
            .context("Missing resource name")?;

        delete_single_resource_with_mapping(client, mapping, name, Some(namespace), opts).await?;
    }

    Ok(())
}

/// Execute --all: delete all resources of the given type in the namespace.
pub async fn execute_delete_all(
    client: &ApiClient,
    resource_type: &str,
    namespace: &str,
    opts: &DeleteOptions,
) -> Result<()> {
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let mapping = mapper
        .resolve_or_refresh(client, resource_type)
        .await
        .ok_or_else(|| {
            anyhow::anyhow!(
                "error: the server doesn't have a resource type \"{}\"",
                resource_type
            )
        })?;

    // List all resources first so we can print their names
    let items = crate::ops::list_value(client, mapping, Some(namespace), false, "").await?;

    if items.is_empty() {
        println!("No resources found");
        return Ok(());
    }

    // Delete each individually (to get per-resource output and wait behavior)
    for item in &items {
        let name = item
            .get("metadata")
            .and_then(|m| m.get("name"))
            .and_then(|n| n.as_str())
            .context("Missing resource name")?;

        delete_single_resource_with_mapping(client, mapping, name, Some(namespace), opts).await?;
    }

    Ok(())
}

pub mod urlencoding {
    pub fn encode(s: &str) -> String {
        s.chars()
            .map(|c| match c {
                'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' | '~' | '=' | ',' | '!' => {
                    c.to_string()
                }
                ' ' => "+".to_string(),
                _ => format!("%{:02X}", c as u8),
            })
            .collect()
    }
}

/// Build a query string from DeleteOptions query params (e.g. `?gracePeriodSeconds=0&dryRun=All`).
fn build_query_string(opts: &DeleteOptions) -> String {
    let params = opts.query_params();
    if params.is_empty() {
        String::new()
    } else {
        let qs: Vec<String> = params.iter().map(|(k, v)| format!("{}={}", k, v)).collect();
        format!("?{}", qs.join("&"))
    }
}

/// Core single-resource delete with full options support (RestMapper-based).
async fn delete_single_resource_with_mapping(
    client: &ApiClient,
    mapping: &crate::discovery::ResourceMapping,
    name: &str,
    namespace: Option<&str>,
    opts: &DeleteOptions,
) -> Result<()> {
    let query = build_query_string(opts);
    let body = opts.delete_body();

    let status = crate::ops::delete_value(client, mapping, namespace, name, &query, body.as_ref())
        .await
        .with_context(|| format!("Failed to delete {} {}", mapping.singular, name))?;

    if status == reqwest::StatusCode::NOT_FOUND {
        anyhow::bail!("{} \"{}\" not found", mapping.singular, name);
    }

    // Use mapping.singular as the resource_type for format_output so the
    // display is consistent with the RestMapper-resolved kind.
    let ns = mapping.namespaced.then(|| namespace.unwrap_or("default"));
    println!("{}", opts.format_output_in(&mapping.singular, name, ns));

    // --wait: poll until the resource is gone
    if opts.wait && !opts.dry_run {
        let ns = if mapping.namespaced {
            Some(namespace.unwrap_or("default").to_string())
        } else {
            None
        };
        let api_path = crate::ops::build_path(mapping, ns.as_deref(), Some(name));
        wait_for_deletion(client, &api_path).await?;
    }

    Ok(())
}

/// Core single-resource delete with full options support (legacy CLI-alias-based).
/// Used by `execute_enhanced` and `execute` which receive a string resource type alias.
pub async fn delete_single_resource(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: Option<&str>,
    opts: &DeleteOptions,
) -> Result<()> {
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let mapping = mapper
        .resolve_or_refresh(client, resource_type)
        .await
        .ok_or_else(|| {
            anyhow::anyhow!(
                "error: the server doesn't have a resource type \"{}\"",
                resource_type
            )
        })?;
    delete_single_resource_with_mapping(client, mapping, name, namespace, opts).await
}

/// Poll until the resource returns 404 (deleted).
async fn wait_for_deletion(client: &ApiClient, api_path: &str) -> Result<()> {
    let timeout = std::time::Duration::from_secs(60);
    let poll_interval = std::time::Duration::from_millis(500);
    let start = std::time::Instant::now();

    loop {
        if start.elapsed() > timeout {
            anyhow::bail!("Timed out waiting for resource to be deleted");
        }
        let exists = client
            .resource_exists(api_path)
            .await
            .context("Failed polling resource for deletion")?;
        if !exists {
            return Ok(());
        }
        tokio::time::sleep(poll_interval).await;
    }
}

pub async fn execute_enhanced(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    opts: &DeleteOptions,
) -> Result<()> {
    delete_single_resource(client, resource_type, name, Some(namespace), opts).await
}

/// Flags for [`run`] (`DeleteFlags`, delete_flags.go).
pub struct DeleteArgs {
    /// `TYPE`, `TYPE/NAME` or `TYPE1,TYPE2`.
    pub resource_type: Option<String>,
    /// Names after `TYPE`, or further `TYPE/NAME` args.
    pub names: Vec<String>,
    pub file: Option<String>,
    pub namespace: String,
    pub all_namespaces: bool,
    pub selector: Option<String>,
    pub field_selector: Option<String>,
    pub all: bool,
    /// `--ignore-not-found` as given (`None` = flag not set).
    pub ignore_not_found: Option<bool>,
}

/// `Complete`: `--ignore-not-found` defaults to true with `--all`, `-l` or
/// `--field-selector` when the user did not set it (delete.go:171-176).
pub fn effective_ignore_not_found(a: &DeleteArgs) -> bool {
    match a.ignore_not_found {
        Some(v) => v,
        None => {
            a.all
                || a.selector.as_deref().is_some_and(|s| !s.is_empty())
                || a.field_selector.as_deref().is_some_and(|s| !s.is_empty())
        }
    }
}

/// `Validate` selector rules (delete.go:285-290).
pub fn validate_selectors(a: &DeleteArgs) -> Result<()> {
    if a.all && a.selector.as_deref().is_some_and(|s| !s.is_empty()) {
        anyhow::bail!("cannot set --all and --selector at the same time");
    }
    if a.all && a.field_selector.as_deref().is_some_and(|s| !s.is_empty()) {
        anyhow::bail!("cannot set --all and --field-selector at the same time");
    }
    Ok(())
}

/// `ResourceTypeOrNameArgs` for delete: the `(type, Option<name>)` pairs.
pub fn split_type_args(a: &DeleteArgs) -> Result<Vec<(String, Option<String>)>> {
    let Some(first) = a.resource_type.as_deref() else {
        anyhow::bail!("You must provide one or more resources by argument or filename (.json|.yaml|.yml|.stdin)");
    };
    let mut out = Vec::new();
    if first.contains('/') {
        for arg in std::iter::once(first).chain(a.names.iter().map(String::as_str)) {
            let (t, n) = crate::commands::get::parse_resource_slash(arg);
            out.push((t.to_string(), n.map(String::from)));
        }
        return Ok(out);
    }
    if a.names.is_empty() {
        for t in first.split(',') {
            out.push((t.to_string(), None));
        }
    } else {
        // `visitByName` (cli-runtime builder.go:1074-1076).
        if first.contains(',') {
            anyhow::bail!("you must specify only one resource");
        }
        for n in &a.names {
            out.push((first.to_string(), Some(n.clone())));
        }
    }
    Ok(out)
}

/// The argument-shape errors `Builder.visitorResult` raises before anything is
/// visited (cli-runtime builder.go:861-901, `visitByPaths` :1122-1135,
/// `visitBySelector` :903-913).
pub fn validate_inputs(a: &DeleteArgs) -> Result<()> {
    let selector_given = a.selector.as_deref().is_some_and(|s| !s.is_empty())
        || a.field_selector.as_deref().is_some_and(|s| !s.is_empty());
    let is_tuple = a.resource_type.as_deref().is_some_and(|t| t.contains('/'));
    let has_names = !is_tuple && !a.names.is_empty();
    if a.file.is_some() {
        if a.resource_type.is_some() && !is_tuple {
            anyhow::bail!(
                "when paths, URLs, or stdin is provided as input, you may not specify resource arguments as well"
            );
        }
        if has_names {
            anyhow::bail!("name cannot be provided when a path is specified");
        }
        if is_tuple {
            anyhow::bail!("resource/name arguments cannot be provided when a path is specified");
        }
        return Ok(());
    }
    if selector_given || a.all {
        if has_names {
            anyhow::bail!("name cannot be provided when a selector is specified");
        }
        if is_tuple {
            anyhow::bail!(
                "selectors and the all flag cannot be used when passing resource/name arguments"
            );
        }
    }
    Ok(())
}

/// Where `--interactive` reads the answer and writes the question.
pub struct Prompt<'a> {
    pub input: &'a mut (dyn std::io::BufRead + Send),
    pub out: &'a mut (dyn std::io::Write + Send),
}

impl Prompt<'_> {
    /// `DeleteOptions.confirmation` (delete.go): only the one word `y`, in
    /// either case, goes on.
    fn confirm(&mut self, resources: &[String]) -> Result<bool> {
        writeln!(
            self.out,
            "You are about to delete the following {} resource(s):",
            resources.len()
        )?;
        for resource in resources {
            writeln!(self.out, "{resource}")?;
        }
        write!(self.out, "Do you want to continue? (y/N): ")?;
        self.out.flush()?;
        let mut line = String::new();
        // `fmt.Fscanln` into one string: a read error is a "no".
        if self.input.read_line(&mut line).is_err() {
            return Ok(false);
        }
        let mut words = line.split_whitespace();
        Ok(words.next().is_some_and(|w| w.eq_ignore_ascii_case("y")) && words.next().is_none())
    }
}

/// The `--raw` checks of `DeleteOptions.Validate` (delete.go).
pub fn validate_raw(
    raw: &str,
    file: Option<&str>,
    output: Option<&str>,
    interactive: bool,
) -> Result<()> {
    if interactive {
        anyhow::bail!("--interactive can not be used with --raw");
    }
    if file.is_some_and(|f| f.starts_with("http://") || f.starts_with("https://")) {
        anyhow::bail!("--raw cannot read from a url");
    }
    if output.is_some_and(|o| !o.is_empty()) {
        anyhow::bail!("--raw and --output are mutually exclusive");
    }
    crate::commands::get::raw_request_path(raw)?;
    Ok(())
}

/// `rawhttp.RawDelete` (cmd/util/rawhttp/raw.go): the file, or stdin, is the
/// body as it is, and the answer's bytes are copied out.
pub async fn raw(
    client: &ApiClient,
    uri: &str,
    file: Option<&str>,
    out: &mut (dyn std::io::Write + Send),
) -> Result<()> {
    let body = match file {
        None | Some("") => Vec::new(),
        Some("-") => {
            let mut body = Vec::new();
            std::io::Read::read_to_end(&mut std::io::stdin(), &mut body)?;
            body
        }
        Some(file) => std::fs::read(file)?,
    };
    let path = crate::commands::get::raw_request_path(uri)?;
    out.write_all(&client.delete_raw(&path, body).await?)?;
    out.flush()?;
    Ok(())
}

/// `RunDelete` / `DeleteResult` for files, names, `--all`, `-l` and
/// `--field-selector`.
pub async fn run(client: &ApiClient, a: &DeleteArgs, opts: &DeleteOptions) -> Result<()> {
    run_with_prompt(client, a, opts, None).await
}

/// [`run`], asking before anything is deleted when there is a `prompt`
/// (`--interactive`).
pub async fn run_with_prompt(
    client: &ApiClient,
    a: &DeleteArgs,
    opts: &DeleteOptions,
    prompt: Option<Prompt<'_>>,
) -> Result<()> {
    validate_selectors(a)?;
    let mut opts = opts.clone();
    opts.ignore_not_found = effective_ignore_not_found(a);

    validate_inputs(a)?;
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    let selector_given = a.selector.as_deref().is_some_and(|s| !s.is_empty())
        || a.field_selector.as_deref().is_some_and(|s| !s.is_empty());
    // Each with `Info.Source`: the file it came from, empty for arguments.
    let mut targets: Vec<(
        crate::discovery::ResourceMapping,
        Option<String>,
        String,
        String,
    )> = Vec::new();
    if let Some(f) = &a.file {
        // `visitByPaths`: every document becomes a target of the same pipeline
        // as names and selectors, so `--ignore-not-found`, `--timeout` and the
        // UID-aware `--wait` apply to `-f` too. Selectors are ignored with
        // paths (visitorResult returns visitByPaths first).
        let mut documents = Vec::new();
        for source in crate::commands::apply::collect_files(std::slice::from_ref(f), false)? {
            for value in crate::manifest::read_documents(&source)? {
                documents.push((source.clone(), value));
            }
        }
        for (source, value) in documents {
            let (kind, name, ns) = document_target(&value)?;
            let ns = ns.unwrap_or_else(|| a.namespace.clone());
            let kind = kind.as_str();
            let m = mapper
                .resolve_or_refresh(client, kind)
                .await
                .ok_or_else(|| {
                    anyhow::anyhow!("the server doesn't have a resource type \"{kind}\"")
                })?;
            targets.push((m.clone(), Some(ns), name, source));
        }
    }
    let type_args = if a.file.is_some() {
        Vec::new()
    } else {
        split_type_args(a)?
    };
    for (t, name) in type_args {
        let m = mapper
            .resolve_or_refresh(client, &t)
            .await
            .ok_or_else(|| anyhow::anyhow!("the server doesn't have a resource type \"{t}\""))?;
        match name {
            Some(n) => {
                // `visitByName` (cli-runtime builder.go:1091-1101): a namespaced
                // resource cannot be addressed by name across all namespaces.
                if m.namespaced && a.all_namespaces {
                    anyhow::bail!("a resource cannot be retrieved by name across all namespaces");
                }
                targets.push((m.clone(), Some(a.namespace.clone()), n, String::new()))
            }
            None => {
                if !a.all && !selector_given {
                    anyhow::bail!("resource(s) were provided, but no name was specified");
                }
                let mut q: Vec<String> = Vec::new();
                if let Some(s) = a.selector.as_deref().filter(|s| !s.is_empty()) {
                    q.push(format!("labelSelector={}", urlencoding::encode(s)));
                }
                if let Some(s) = a.field_selector.as_deref().filter(|s| !s.is_empty()) {
                    q.push(format!("fieldSelector={}", urlencoding::encode(s)));
                }
                let query = if q.is_empty() {
                    String::new()
                } else {
                    format!("?{}", q.join("&"))
                };
                let items =
                    crate::ops::list_value(client, m, Some(&a.namespace), a.all_namespaces, &query)
                        .await?;
                for it in &items {
                    let n = crate::ops::value_name(it).context("Missing resource name")?;
                    let ns = crate::ops::value_namespace(it).or(Some(a.namespace.clone()));
                    targets.push((m.clone(), ns, n, String::new()));
                }
            }
        }
    }
    if targets.is_empty() {
        println!("No resources found");
        return Ok(());
    }
    if let Some(mut prompt) = prompt {
        let resources: Vec<String> = targets
            .iter()
            .map(|(m, _, name, _)| {
                let kind = m.kind.to_lowercase();
                if m.group.is_empty() {
                    format!("{kind}/{name}")
                } else {
                    format!("{kind}.{}/{name}", m.group)
                }
            })
            .collect();
        if !prompt.confirm(&resources)? {
            writeln!(prompt.out, "deletion is cancelled")?;
            return Ok(());
        }
    }
    let mut found = 0;
    let mut deleted: Vec<(String, Option<String>)> = Vec::new();
    // `ContinueOnError`: a failed delete does not stop the others.
    let mut errs = Vec::new();
    for (m, ns, name, source) in &targets {
        // `DeleteResult`: a client dry run prints and returns before the
        // request, so there is nothing to wait for either.
        if opts.client_dry_run {
            let ns = m.namespaced.then(|| ns.as_deref().unwrap_or("default"));
            println!("{}", opts.format_output_in(&m.singular, name, ns));
            found += 1;
            continue;
        }
        match delete_one(client, m, name, ns.as_deref(), &opts).await {
            Ok(d) => {
                found += 1;
                deleted.push(d);
            }
            // `deleteResource` (delete.go).
            Err(e) => errs.push(add_source_to_err("deleting", source, e)),
        }
    }
    if let Some(e) = aggregate(errs) {
        return Err(e);
    }
    if found == 0 {
        println!("No resources found");
        return Ok(());
    }
    if opts.wait && !opts.dry_run {
        let timeout = opts
            .timeout
            .filter(|d| !d.is_zero())
            .unwrap_or(std::time::Duration::from_secs(168 * 3600));
        // One `WaitOptions.RunWait` over every deleted object: the timeout is
        // a single budget, and Forbidden / MethodNotSupported while waiting do
        // not fail the command (delete.go:458-478).
        let deadline = std::time::Instant::now() + timeout;
        for (path, uid) in &deleted {
            match wait_for_deletion_until(client, path, uid.as_deref(), deadline).await {
                Ok(_) => {}
                Err(e)
                    if kubernetes_rs_client::api_status::is_forbidden(&e)
                        || kubernetes_rs_client::api_status::is_method_not_supported(&e) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

/// `uidMap[resourceLocation]` of `DeleteResult` (delete.go:420-430): a `Status`
/// response with `details` carries the UID in `details.uid`, any other object in
/// `metadata.uid`.
pub fn delete_response_uid(response: &serde_json::Value) -> Option<String> {
    let is_status = response.get("kind").and_then(|k| k.as_str()) == Some("Status");
    if is_status && response.get("details").is_some_and(|d| !d.is_null()) {
        return response
            .pointer("/details/uid")
            .and_then(|u| u.as_str())
            .map(String::from);
    }
    response
        .pointer("/metadata/uid")
        .and_then(|u| u.as_str())
        .map(String::from)
}

/// Delete one object and return its API path and UID (for `--wait`).
///
/// An ignored NotFound answer to the DELETE prints nothing but is otherwise a
/// visited object: `DeleteResult`'s `IgnoreErrors(IsNotFound)` (delete.go)
/// filters what `Result.Visit` returns (cli-runtime result.go), the visitor
/// function's errors included, after `found` and `deletedInfos` were recorded.
async fn delete_one(
    client: &ApiClient,
    mapping: &crate::discovery::ResourceMapping,
    name: &str,
    namespace: Option<&str>,
    opts: &DeleteOptions,
) -> Result<(String, Option<String>)> {
    let ns = mapping
        .namespaced
        .then(|| namespace.unwrap_or("default").to_string());
    let path = crate::ops::build_path(mapping, ns.as_deref(), Some(name));
    let query = build_query_string(opts);
    let body = opts.delete_body();
    let response = match crate::ops::delete_value_checked(
        client,
        mapping,
        namespace,
        name,
        &query,
        body.as_ref(),
    )
    .await
    {
        Ok(response) => response,
        Err(e) if opts.ignore_not_found && is_not_found(&e) => return Ok((path, None)),
        Err(e) => return Err(e),
    };
    println!(
        "{}",
        opts.format_output_in(&mapping.singular, name, ns.as_deref())
    );
    // `uidMap[resourceLocation] = metadata.uid` from the delete response.
    let uid = response.as_ref().and_then(delete_response_uid);
    Ok((path, uid))
}

/// `IsDeleted` (kubectl/pkg/cmd/wait/delete.go:40-112): done when the object
/// is gone (NotFound) or its UID differs from the deleted one (it was
/// replaced); otherwise watch it with `UntilWithSync` until it is deleted.
/// The error text at `deadline` is `wait.ErrorInterrupted` extended with the
/// resource. Returns the object the first GET found, `None` when it was gone.
pub(crate) async fn wait_for_deletion_until(
    client: &ApiClient,
    api_path: &str,
    uid: Option<&str>,
    deadline: std::time::Instant,
) -> Result<Option<serde_json::Value>> {
    let obj = match client.get::<serde_json::Value>(api_path).await {
        Err(GetError::NotFound(_)) => return Ok(None),
        Err(GetError::Other(e)) => return Err(e),
        Ok(obj) => obj,
    };
    let current = obj.pointer("/metadata/uid").and_then(|u| u.as_str());
    if let (Some(want), Some(got)) = (uid, current) {
        if want != got {
            return Ok(Some(obj));
        }
    }

    let (collection, name) = api_path.rsplit_once('/').unwrap_or(("", api_path));
    let resource = collection.rsplit('/').next().unwrap_or_default();
    let timed_out = || anyhow::anyhow!("timed out waiting for the condition on {resource}/{name}");
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    if remaining.is_zero() {
        return Err(timed_out());
    }

    // `fields.OneTermEqualSelector("metadata.name", info.Name)` on list and watch.
    let lw = ApiListWatch::new(
        Arc::new(client.shared()),
        format!(
            "{collection}?fieldSelector=metadata.name%3D{}",
            urlencoding::encode(name)
        ),
    );
    let wanted = name.to_string();
    let precondition =
        Box::new(move |store: &Store<serde_json::Value>| Ok(store.get_arc(&wanted).is_none()));
    let is_deleted = Box::new(|item: &WatchItem<serde_json::Value>| {
        Ok(matches!(item, Ok(WatchEvent::Deleted(_))))
    });
    let (_, result) = until_with_sync(
        WaitContext::background().with_timeout(remaining),
        Arc::new(lw),
        // One namespace and one name are listed, so the name is the key.
        |o: &serde_json::Value| crate::ops::value_name(o).unwrap_or_default(),
        Some(precondition),
        vec![is_deleted],
    )
    .await;
    match result {
        Ok(()) => Ok(Some(obj)),
        Err(UntilError::Interrupted) => Err(timed_out()),
        Err(e) => Err(e.into()),
    }
}
