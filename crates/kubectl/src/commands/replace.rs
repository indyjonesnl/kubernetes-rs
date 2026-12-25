use crate::commands::delete::{delete_response_uid, wait_for_deletion_until, CascadeStrategy};
use crate::discovery::ResourceMapping;
use crate::validation::Validator;
use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::time::Duration;

/// The `kubectl replace` flags handled here (replace.go:60-110).
#[derive(Debug, Clone, Default)]
pub struct ReplaceOptions {
    /// `--dry-run`: `none` (default), `client` or `server`.
    pub dry_run: String,
    /// `--force`: delete the resource, wait, then create it again.
    pub force: bool,
    /// `--timeout` for the deletion wait (0 = unset).
    pub timeout: Duration,
    /// `o.Namespace`: the `-n` flag or the kubeconfig context namespace
    /// (`NamespaceParam(o.Namespace).DefaultNamespace()`).
    pub namespace: String,
    /// `o.EnforceNamespace`: true when `-n` was passed explicitly.
    pub enforce_namespace: bool,
    /// `--save-config` (`o.createAnnotation`): write the object's configuration
    /// into the `last-applied-configuration` annotation
    /// (`util.CreateOrUpdateAnnotation`, replace.go:286, :396).
    pub save_config: bool,
    /// `--field-manager` (replace.go:99, :136; default `kubectl-replace`).
    pub field_manager: String,
    /// `--record` (replace.go `ReplaceOptions.Recorder`).
    pub recorder: crate::record::Recorder,
    /// `--grace-period` of the `--force` delete; `None` is -1, the server's
    /// default.
    pub grace_period: Option<i64>,
    /// `--cascade` of the `--force` delete.
    pub cascade: CascadeStrategy,
    /// `--wait`: with `--force`, wait in `DeleteResult` until the objects are
    /// gone.
    pub wait: bool,
    /// `--raw`: PUT the file to this URI and print the answer.
    pub raw: Option<String>,
    /// `--validate` as a `fieldValidation` value (`GetValidationDirective`);
    /// empty sends none and validates nothing. A server with the parameter
    /// validates; otherwise [`Validator`] does (`o.Schema`, replace.go:198).
    pub validate: String,
}

impl ReplaceOptions {
    /// `Complete` (replace.go:188-194): `--grace-period=0` becomes 1 and waits,
    /// so that data is not lost by accident.
    pub fn complete(mut self) -> Self {
        self.grace_period = self.grace_period.filter(|g| *g >= 0);
        if self.grace_period == Some(0) {
            self.grace_period = Some(1);
            self.wait = true;
        }
        self
    }
}

impl ReplaceOptions {
    /// `f.Validator(o.validationDirective)` (replace.go:198).
    fn validator(&self, client: &ApiClient) -> Validator {
        let directive = match self.validate.as_str() {
            "Strict" => "Strict",
            "Warn" => "Warn",
            _ => "Ignore",
        };
        Validator::new(client, directive)
    }
}

/// `cmdutil.AddFieldManagerFlagVar(cmd, &o.fieldManager, "kubectl-replace")`.
pub const DEFAULT_FIELD_MANAGER: &str = "kubectl-replace";

/// Query string of the replace/create write options: `fieldManager`
/// (`Helper.WithFieldManager`), for a server dry run `dryRun=All`, and
/// `fieldValidation` (`Helper.WithFieldValidation`).
pub fn replace_query(opts: &ReplaceOptions) -> String {
    let fm = if opts.field_manager.is_empty() {
        DEFAULT_FIELD_MANAGER
    } else {
        opts.field_manager.as_str()
    };
    // Query parameters are URL-encoded like client-go's `url.Values.Encode()`
    // (`Helper.WithFieldManager` -> `VersionedParams`), so reserved characters
    // in the field manager survive.
    let mut ser = url::form_urlencoded::Serializer::new(String::new());
    ser.append_pair("fieldManager", fm);
    if opts.dry_run == "server" {
        ser.append_pair("dryRun", "All");
    }
    if !opts.validate.is_empty() {
        ser.append_pair("fieldValidation", &opts.validate);
    }
    format!("?{}", ser.finish())
}

/// `util.CreateOrUpdateAnnotation(o.createAnnotation, obj, ..)`
/// (kubectl/pkg/util/apply.go:141-146): with `--save-config` create the
/// annotation; otherwise `updateApplyAnnotation` (:121-126) refreshes it only
/// when the object already carries a non-empty one.
fn create_or_update_annotation(opts: &ReplaceOptions, object: &mut Value) {
    let has_original = object
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(crate::commands::apply::LAST_APPLIED_ANNOTATION))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    if opts.save_config || has_original {
        crate::commands::apply::set_last_applied_annotation(object);
    }
}

/// The `--raw` checks of `ReplaceOptions.Validate` (replace.go:232-247).
pub fn validate_raw(raw: &str, file: &str) -> Result<(), String> {
    if file.starts_with("http://") || file.starts_with("https://") {
        return Err("--raw cannot read from a url".into());
    }
    // `url.ParseRequestURI`, as `get --raw` checks it.
    crate::commands::get::raw_request_path(raw)
        .map(drop)
        .map_err(|e| e.to_string())
}

/// `rawhttp.RawPut` (rawhttp/raw.go): the file, or stdin, as it is.
async fn raw_put(client: &ApiClient, raw: &str, file: &str) -> Result<()> {
    let body = if file == "-" {
        let mut body = Vec::new();
        std::io::Read::read_to_end(&mut std::io::stdin(), &mut body)?;
        body
    } else {
        std::fs::read(file)?
    };
    // `io.Copy`: the answer's bytes, whatever they are.
    let target = crate::commands::get::raw_request_path(raw)?;
    let answer = client.put_raw(&target, body).await?;
    let mut stdout = std::io::stdout();
    std::io::Write::write_all(&mut stdout, &answer)?;
    std::io::Write::flush(&mut stdout)?;
    Ok(())
}

/// `ReplaceOptions.Validate` (replace.go:216-230), minus the `--filename`
/// presence check (clap requires the file).
pub fn validate_options(o: &ReplaceOptions) -> Result<(), String> {
    if o.grace_period.is_some_and(|g| g >= 0) && !o.force {
        return Err("--grace-period must have --force specified".into());
    }
    // `cmdutil.GetDryRunStrategy` (cmd/util/helpers.go).
    if !matches!(o.dry_run.as_str(), "" | "none" | "client" | "server") {
        return Err(format!(
            "Invalid dry-run value ({}). Must be \"none\", \"server\", or \"client\".",
            o.dry_run
        ));
    }
    // `o.DeleteOptions.Timeout != 0 && !o.DeleteOptions.ForceDeletion`
    if !o.timeout.is_zero() && !o.force {
        return Err("--timeout must have --force specified".into());
    }
    if o.force && !matches!(o.dry_run.as_str(), "" | "none") {
        return Err("--dry-run can not be used when --force is set".into());
    }
    Ok(())
}

pub async fn execute(client: &ApiClient, file: &str) -> Result<()> {
    execute_with(client, file, &ReplaceOptions::default()).await
}

/// `ReplaceOptions.Run` (replace.go:262-300) and `forceReplace` (:303-420).
pub async fn execute_with(client: &ApiClient, file: &str, opts: &ReplaceOptions) -> Result<()> {
    if let Some(raw) = opts.raw.as_deref().filter(|r| !r.is_empty()) {
        validate_raw(raw, file).map_err(anyhow::Error::msg)?;
        return raw_put(client, raw, file).await;
    }
    // `FilenameParam` (replace.go:262-270): a directory or pattern names
    // several files.
    let mut sources = Vec::new();
    for path in crate::commands::apply::collect_files(&[file.to_string()], false)? {
        let contents = crate::manifest::read_source(&path)?;
        let source = if path == "-" { "STDIN".into() } else { path };
        sources.push((source, contents));
    }
    replace_sources(client, &sources, opts, &mut |line| println!("{line}")).await
}

/// `execute_with` on already-read manifest text. `out` receives the lines
/// `o.PrintObj` would write.
pub async fn execute_str(
    client: &ApiClient,
    contents: &str,
    source: &str,
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let sources = [(source.to_string(), contents.to_string())];
    replace_sources(client, &sources, opts, out).await
}

/// Replace the objects of each `(source, text)`.
async fn replace_sources(
    client: &ApiClient,
    sources: &[(String, String)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let mapper = crate::discovery::RestMapper::from_server(client).await?;
    if opts.force {
        force_replace(client, &mapper, sources, opts, out).await
    } else {
        run_replace(client, &mapper, sources, opts, out).await
    }
}

/// The objects of every source, with `Schema(o.Schema)` when there is a
/// `validator`, and the errors. A source stops at its first document that does
/// not parse or validate; the other sources are still read
/// (`EagerVisitorList`).
async fn read_objects(
    mut validator: Option<&mut Validator>,
    sources: &[(String, String)],
) -> (Vec<(String, Value)>, Vec<String>) {
    let mut objects = Vec::new();
    let mut errs = Vec::new();
    'sources: for (source, text) in sources {
        let (documents, parse_error) = crate::manifest::stream_documents(text);
        for document in documents {
            if let Some(validator) = validator.as_deref_mut() {
                if let Err(e) = validator.validate(source, &document).await {
                    errs.push(e.to_string());
                    continue 'sources;
                }
            }
            for object in crate::manifest::flatten(document) {
                objects.push((source.clone(), object));
            }
        }
        errs.extend(parse_error.map(|e| format!("error parsing {source}: {e}")));
    }
    (objects, errs)
}

/// One built `resource.Info`.
struct Info {
    source: String,
    mapping: ResourceMapping,
    namespace: Option<String>,
    name: String,
    object: Value,
}

impl Info {
    fn path(&self) -> String {
        crate::ops::build_path(&self.mapping, self.namespace.as_deref(), Some(&self.name))
    }
    fn label(&self) -> String {
        crate::ops::resource_label(&self.mapping, &self.name)
    }
}

/// `cmdutil.AddSourceToErr` (cmd/util/helpers.go).
fn with_source(verb: &str, source: &str, err: impl std::fmt::Display) -> String {
    format!("error when {verb} \"{source}\": {err}")
}

/// The `resource.Builder` pipeline used by `Run` and `forceReplace`, after the
/// optional `Schema()`: `Unstructured()`, `ContinueOnError()`,
/// `NamespaceParam(o.Namespace).DefaultNamespace()`,
/// `FilenameParam(o.EnforceNamespace, ..)`, `Flatten()`. Objects that fail to
/// build are reported in the second element and the rest are still returned
/// (ContinueOnError).
///
/// `name_verb`: every call except the final create requires a name (`Create`
/// accepts `generateName`); it names the request that would refuse an empty one.
fn build_infos(
    mapper: &crate::discovery::RestMapper,
    objects: &[(String, Value)],
    opts: &ReplaceOptions,
    name_verb: Option<&str>,
) -> (Vec<Info>, Vec<String>) {
    let mut infos = Vec::new();
    let mut errs = Vec::new();
    for (source, object) in objects {
        match build_info(mapper, source, object, opts, name_verb) {
            Ok(info) => infos.push(info),
            Err(e) => errs.push(e),
        }
    }
    (infos, errs)
}

fn build_info(
    mapper: &crate::discovery::RestMapper,
    source: &str,
    object: &Value,
    opts: &ReplaceOptions,
    name_verb: Option<&str>,
) -> Result<Info, String> {
    // `infoForData` (cli-runtime/pkg/resource/mapper.go).
    let decode = |e: &str| format!("unable to decode \"{source}\": {e}");
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
        .ok_or_else(|| decode("Object 'Kind' is missing"))?;
    let api_version = object
        .get("apiVersion")
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
        .ok_or_else(|| decode("apiVersion not set"))?;
    let (group, version) = match api_version.split_once('/') {
        Some((g, v)) => (g, v),
        None => ("", api_version),
    };
    let mapping = mapper
        .all()
        .iter()
        // `restMapper.RESTMapping(gvk.GroupKind(), gvk.Version)`
        // (cli-runtime/pkg/resource/mapper.go:66): group, kind and version.
        .find(|m| m.kind == kind && m.group == group && m.version == version)
        .ok_or_else(|| {
            let name = crate::ops::value_name(object).unwrap_or_default();
            let namespace = crate::ops::value_namespace(object).unwrap_or_default();
            format!("resource mapping not found for name: \"{name}\" namespace: \"{namespace}\" from \"{source}\": no matches for kind \"{kind}\" in version \"{api_version}\"\nensure CRDs are installed first")
        })?;
    let mapping = mapping.clone();

    let name = crate::ops::value_name(object).unwrap_or_default();
    if let Some(verb) = name_verb.filter(|_| name.is_empty()) {
        return Err(with_source(verb, source, "resource name may not be empty"));
    }
    let namespace = if mapping.namespaced {
        let obj_ns = crate::ops::value_namespace(object).filter(|n| !n.is_empty());
        // `FilenameParam(enforceNamespace, ..)` (resource/builder.go,
        // `SetNamespace`/`RequireNamespace`).
        if opts.enforce_namespace {
            if let Some(ns) = &obj_ns {
                if *ns != opts.namespace {
                    return Err(format!(
                        "the namespace from the provided object \"{ns}\" does not match the namespace \"{}\". You must pass '--namespace={ns}' to perform this operation.",
                        opts.namespace
                    ));
                }
            }
        }
        Some(obj_ns.unwrap_or_else(|| opts.namespace.clone()))
    } else {
        None
    };
    Ok(Info {
        source: source.to_string(),
        mapping,
        namespace,
        name,
        object: object.clone(),
    })
}

fn aggregate(errs: Vec<String>) -> Result<()> {
    if errs.is_empty() {
        Ok(())
    } else {
        Err(anyhow::anyhow!(errs.join("\n")))
    }
}

/// `ReplaceOptions.Run` after the `--force` branch (replace.go:262-300).
async fn run_replace(
    client: &ApiClient,
    mapper: &crate::discovery::RestMapper,
    sources: &[(String, String)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let mut validator = opts.validator(client);
    // `r.Err()` only holds what failed before visiting: an object that fails to
    // decode or validate is reported after the others have been replaced
    // (`Builder.Do`, `EagerVisitorList`).
    let (objects, mut errs) = read_objects(Some(&mut validator), sources).await;
    let (infos, build_errs) = build_infos(mapper, &objects, opts, Some("replacing"));
    errs.extend(build_errs);
    let client_dry_run = opts.dry_run == "client";
    let suffix = match opts.dry_run.as_str() {
        "client" => " (dry run)",
        "server" => " (server dry run)",
        _ => "",
    };
    for mut info in infos {
        create_or_update_annotation(opts, &mut info.object);
        opts.recorder.record(&mut info.object);
        // `if o.DryRunStrategy == DryRunClient { return o.PrintObj(..) }`
        if !client_dry_run {
            let path = format!("{}{}", info.path(), replace_query(opts));
            // `Helper.Replace(ns, name, true, obj)`: PUT.
            if let Err(e) = client.put::<_, Value>(&path, &info.object).await {
                errs.push(with_source("replacing", &info.source, e));
                continue;
            }
        }
        out(format!("{} replaced{suffix}", info.label()));
    }
    aggregate(errs)
}

const DEFAULT_FORCE_TIMEOUT: Duration = Duration::from_secs(5 * 60);

enum PollError {
    Timeout,
    Other(anyhow::Error),
}

/// `wait.PollUntilContextTimeout(ctx, 1s, timeout, immediate=true, ..)` with
/// the condition "GET is NotFound": the first check runs immediately, and the
/// deadline bounds both the request and the sleep between checks.
async fn poll_until_gone(
    client: &ApiClient,
    path: &str,
    timeout: Duration,
) -> Result<(), PollError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, client.get::<Value>(path)).await {
            Err(_) => return Err(PollError::Timeout),
            Ok(Err(kubernetes_rs_client::http::GetError::NotFound(_))) => return Ok(()),
            Ok(Err(e)) => return Err(PollError::Other(anyhow::anyhow!("{e}"))),
            Ok(Ok(_)) => {}
        }
        if tokio::time::timeout_at(deadline, tokio::time::sleep(Duration::from_secs(1)))
            .await
            .is_err()
        {
            return Err(PollError::Timeout);
        }
    }
}

/// `forceReplace` (replace.go:303-420).
async fn force_replace(
    client: &ApiClient,
    mapper: &crate::discovery::RestMapper,
    sources: &[(String, String)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let mut validator = opts.validator(client);
    // First builder: no Schema, resources only need an identity.
    let (objects, mut errs) = read_objects(None, sources).await;
    let (infos, build_errs) = build_infos(mapper, &objects, opts, Some("deleting"));
    errs.extend(build_errs);

    // `DeleteResult` (delete.go) with IgnoreNotFound, which `Complete` sets.
    let mut body = serde_json::json!({
        "kind": "DeleteOptions",
        "apiVersion": "v1",
        "propagationPolicy": opts.cascade.propagation_policy(),
    });
    if let Some(seconds) = opts.grace_period {
        body["gracePeriodSeconds"] = seconds.into();
    }
    // `uidMap` of `DeleteResult`, for the wait below.
    let mut deleted: Vec<(&Info, Option<String>)> = Vec::new();
    for info in &infos {
        match client
            .delete_with_options_value(&info.path(), &[], Some(&body))
            .await
        {
            // `IgnoreNotFound`: `Result.Visit` filters the NotFound that
            // `deleteResource` returned out of the aggregate
            // (`utilerrors.FilterOut`, cli-runtime/pkg/resource/result.go:99-101),
            // and `forceReplace` goes on (`TestForceReplaceObjectNotFound`).
            // `DeleteResult` added the object to `deletedInfos` before
            // deleting it, so it is waited on too.
            Ok((status, _)) if status == reqwest::StatusCode::NOT_FOUND => {
                deleted.push((info, None));
            }
            Ok((_, response)) => {
                out(format!("{} deleted", info.label()));
                deleted.push((info, response.as_ref().and_then(delete_response_uid)));
            }
            // `deleteResource` (delete.go): `AddSourceToErr("deleting", ..)`.
            Err(e) => errs.push(with_source("deleting", &info.source, e)),
        }
    }
    aggregate(errs)?;
    if infos.is_empty() {
        out("No resources found".to_string());
    } else if opts.wait {
        // `cmdwait.WaitOptions{ConditionFn: IsDeleted}`; a `--timeout` of 0 is a
        // week.
        let wait_timeout = if opts.timeout.is_zero() {
            Duration::from_secs(168 * 3600)
        } else {
            opts.timeout
        };
        let deadline = std::time::Instant::now() + wait_timeout;
        for (info, uid) in &deleted {
            // Also done when the object was recreated under another UID.
            match wait_for_deletion_until(client, &info.path(), uid.as_deref(), deadline).await {
                Ok(()) => {}
                // delete.go `DeleteResult`: a client that may not watch does
                // not wait.
                Err(e)
                    if kubernetes_rs_client::api_status::is_forbidden(&e)
                        || kubernetes_rs_client::api_status::is_method_not_supported(&e) =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
        }
    }

    // `wait.PollUntilContextTimeout(.., 1s, timeout, true, ..)` per info.
    // Only NotFound ends it (replace.go:358-366): an object recreated under
    // another UID, which the wait above accepts, is waited on until it goes.
    let timeout = if opts.timeout.is_zero() {
        DEFAULT_FORCE_TIMEOUT
    } else {
        opts.timeout
    };
    // `ContinueOnError`: every object is polled, and the errors are
    // aggregated, equal messages once.
    let mut poll_errs = Vec::new();
    for info in &infos {
        match poll_until_gone(client, &info.path(), timeout).await {
            Ok(()) => {}
            Err(PollError::Timeout) => poll_errs.push("context deadline exceeded".to_string()),
            Err(PollError::Other(e)) => poll_errs.push(e.to_string()),
        }
    }
    poll_errs.dedup();
    aggregate(poll_errs)?;

    // Second builder: with Schema; `Create` accepts generateName.
    let (objects, mut errs) = read_objects(Some(&mut validator), sources).await;
    let (infos, build_errs) = build_infos(mapper, &objects, opts, None);
    errs.extend(build_errs);
    let mut count = 0;
    for mut info in infos {
        create_or_update_annotation(opts, &mut info.object);
        opts.recorder.record(&mut info.object);
        let collection = format!(
            "{}{}",
            crate::ops::build_path(&info.mapping, info.namespace.as_deref(), None),
            replace_query(opts)
        );
        match client.post::<_, Value>(&collection, &info.object).await {
            Ok(resp) => {
                count += 1;
                let name = crate::ops::value_name(&resp).unwrap_or_else(|| info.name.clone());
                out(format!(
                    "{} replaced",
                    crate::ops::resource_label(&info.mapping, &name)
                ));
            }
            Err(e) => errs.push(e.to_string()),
        }
    }
    aggregate(errs)?;
    if count == 0 {
        anyhow::bail!("no objects passed to replace");
    }
    Ok(())
}
