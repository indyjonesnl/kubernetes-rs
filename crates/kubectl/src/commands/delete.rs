use crate::resource_builder::{
    add_source_to_err, aggregate, build_targets, check_selection, file_target, read_sources,
    Selection,
};
use anyhow::{Context, Result};
use kubernetes_rs_client::api_status::is_not_found;
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_client::reflector::{ApiListWatch, Store};
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{
    until_with_sync, Context as WaitContext, UntilError, WatchItem,
};
use kubernetes_rs_common::label_selector::LabelSelector;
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
    /// `-f/--filename`.
    pub filenames: Vec<String>,
    /// `-R/--recursive`.
    pub recursive: bool,
    /// `-k/--kustomize`.
    pub kustomize: Option<String>,
    pub namespace: String,
    /// `--namespace` was given: manifests must not name another one.
    pub enforce_namespace: bool,
    pub all_namespaces: bool,
    pub selector: Option<String>,
    pub field_selector: Option<String>,
    pub all: bool,
    /// `--ignore-not-found` as given (`None` = flag not set).
    pub ignore_not_found: Option<bool>,
}

impl DeleteArgs {
    /// The `args` of `ResourceTypeOrNameArgs`.
    fn args(&self) -> Vec<String> {
        self.resource_type
            .iter()
            .chain(&self.names)
            .cloned()
            .collect()
    }

    /// What the flags and arguments give the builder (`DeleteOptions.Complete`).
    fn selection<'a>(&'a self, args: &'a [String]) -> Selection<'a> {
        Selection {
            args,
            namespace: &self.namespace,
            enforce_namespace: self.enforce_namespace,
            filenames: &self.filenames,
            recursive: self.recursive,
            kustomize: self.kustomize.as_deref(),
            selector: self.selector.as_deref(),
            field_selector: self.field_selector.as_deref(),
            all: self.all,
            all_namespaces: self.all_namespaces,
            ..Selection::default()
        }
    }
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
    filenames: &[String],
    recursive: bool,
    output: Option<&str>,
    interactive: bool,
) -> Result<()> {
    if interactive {
        anyhow::bail!("--interactive can not be used with --raw");
    }
    if filenames.len() > 1 {
        anyhow::bail!("--raw can only use a single local file or stdin");
    }
    let file = filenames.first();
    if file.is_some_and(|f| f.starts_with("http://") || f.starts_with("https://")) {
        anyhow::bail!("--raw cannot read from a url");
    }
    if recursive {
        anyhow::bail!("--raw and --recursive are mutually exclusive");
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

    let args = a.args();
    let files = a.selection(&args);
    // `visitByPaths` refuses arguments beside files before anything is read.
    if files.from_files() {
        check_selection(&files)?;
    }
    let mut mapper = crate::discovery::RestMapper::from_server(client).await?;
    // Each with `Info.Source`: the file it came from, empty for arguments.
    let mut targets: Vec<(
        crate::discovery::ResourceMapping,
        Option<String>,
        String,
        String,
    )> = Vec::new();
    // `ContinueOnError`: neither a bad manifest nor a failed delete stops the
    // others.
    let mut errs = Vec::new();
    if files.from_files() {
        // `visitByPaths`: every object becomes a target of the same pipeline
        // as names and selectors, so `--ignore-not-found`, `--timeout` and the
        // UID-aware `--wait` apply to `-f` too.
        let selector =
            match a.selector.as_deref().filter(|s| !s.is_empty()) {
                Some(s) => Some(LabelSelector::parse(s).map_err(|e| {
                    anyhow::anyhow!("the provided selector \"{s}\" is not valid: {e}")
                })?),
                None => None,
            };
        for (source, object) in read_sources(&files, &mut errs)? {
            if selector
                .as_ref()
                .is_some_and(|s| !s.matches_resource(&object))
            {
                continue;
            }
            match file_target(client, &files, &mut mapper, object).await {
                Ok(t) if t.name.is_empty() => {
                    errs.push(anyhow::anyhow!("resource name may not be empty"))
                }
                Ok(t) => targets.push((t.mapping, Some(t.namespace), t.name, source)),
                Err(e) => errs.push(e),
            }
        }
    }
    if !files.from_files() {
        let (built, failed) = build_targets(client, &files, &mut mapper).await?;
        errs.extend(failed);
        targets.extend(
            built
                .into_iter()
                .map(|t| (t.mapping, Some(t.namespace), t.name, String::new())),
        );
    }
    if targets.is_empty() && errs.is_empty() {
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
