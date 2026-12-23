use crate::commands::delete::CascadeStrategy;
use crate::discovery::ResourceMapping;
use anyhow::Result;
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::time::Duration;

/// Compute the API path for a given resource kind, apiVersion, namespace, and name.
/// Returns the full path including the resource name (for PUT requests).
pub fn resource_path(
    api_version: &str,
    kind: &str,
    namespace: Option<&str>,
    name: &str,
) -> Result<String> {
    let (base, resource) = match kind {
        // Core v1 namespaced resources
        "Pod" => ("/api/v1", "pods"),
        "Service" => ("/api/v1", "services"),
        "ConfigMap" => ("/api/v1", "configmaps"),
        "Secret" => ("/api/v1", "secrets"),
        "ServiceAccount" => ("/api/v1", "serviceaccounts"),
        "Endpoints" => ("/api/v1", "endpoints"),
        "PersistentVolumeClaim" => ("/api/v1", "persistentvolumeclaims"),
        "ResourceQuota" => ("/api/v1", "resourcequotas"),
        "LimitRange" => ("/api/v1", "limitranges"),
        "ReplicationController" => ("/api/v1", "replicationcontrollers"),
        "Event" => ("/api/v1", "events"),

        // Core v1 cluster-scoped resources
        "Namespace" => {
            return Ok(format!("/api/v1/namespaces/{}", name));
        }
        "Node" => {
            return Ok(format!("/api/v1/nodes/{}", name));
        }
        "PersistentVolume" => {
            return Ok(format!("/api/v1/persistentvolumes/{}", name));
        }

        // apps/v1
        "Deployment" => ("/apis/apps/v1", "deployments"),
        "StatefulSet" => ("/apis/apps/v1", "statefulsets"),
        "DaemonSet" => ("/apis/apps/v1", "daemonsets"),
        "ReplicaSet" => ("/apis/apps/v1", "replicasets"),

        // batch/v1
        "Job" => ("/apis/batch/v1", "jobs"),
        "CronJob" => ("/apis/batch/v1", "cronjobs"),

        // networking.k8s.io/v1
        "Ingress" => ("/apis/networking.k8s.io/v1", "ingresses"),
        "NetworkPolicy" => ("/apis/networking.k8s.io/v1", "networkpolicies"),

        // rbac.authorization.k8s.io/v1 namespaced
        "Role" => ("/apis/rbac.authorization.k8s.io/v1", "roles"),
        "RoleBinding" => ("/apis/rbac.authorization.k8s.io/v1", "rolebindings"),

        // rbac.authorization.k8s.io/v1 cluster-scoped
        "ClusterRole" => {
            return Ok(format!(
                "/apis/rbac.authorization.k8s.io/v1/clusterroles/{}",
                name
            ));
        }
        "ClusterRoleBinding" => {
            return Ok(format!(
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/{}",
                name
            ));
        }

        // storage.k8s.io/v1
        "StorageClass" => {
            return Ok(format!("/apis/storage.k8s.io/v1/storageclasses/{}", name));
        }

        // scheduling.k8s.io/v1
        "PriorityClass" => {
            return Ok(format!(
                "/apis/scheduling.k8s.io/v1/priorityclasses/{}",
                name
            ));
        }

        // apiextensions.k8s.io/v1
        "CustomResourceDefinition" => {
            return Ok(format!(
                "/apis/apiextensions.k8s.io/v1/customresourcedefinitions/{}",
                name
            ));
        }

        // snapshot.storage.k8s.io/v1
        "VolumeSnapshot" => ("/apis/snapshot.storage.k8s.io/v1", "volumesnapshots"),
        "VolumeSnapshotClass" => {
            return Ok(format!(
                "/apis/snapshot.storage.k8s.io/v1/volumesnapshotclasses/{}",
                name
            ));
        }

        // autoscaling/v1 or v2
        "HorizontalPodAutoscaler" => {
            let base = format!("/apis/{}", api_version);
            let ns = namespace.unwrap_or("default");
            return Ok(format!(
                "{}/namespaces/{}/horizontalpodautoscalers/{}",
                base, ns, name
            ));
        }

        // policy/v1
        "PodDisruptionBudget" => ("/apis/policy/v1", "poddisruptionbudgets"),

        // For unknown kinds, try to construct the path from apiVersion
        _ => {
            // If apiVersion contains a slash (e.g., "apps/v1"), it's an API group
            if api_version.contains('/') {
                let base = format!("/apis/{}", api_version);
                let plural = kind_to_plural(kind);
                if let Some(ns) = namespace {
                    return Ok(format!("{}/namespaces/{}/{}/{}", base, ns, plural, name));
                } else {
                    return Ok(format!("{}/{}/{}", base, plural, name));
                }
            } else {
                let plural = kind_to_plural(kind);
                if let Some(ns) = namespace {
                    return Ok(format!("/api/v1/namespaces/{}/{}/{}", ns, plural, name));
                } else {
                    return Ok(format!("/api/v1/{}/{}", plural, name));
                }
            }
        }
    };

    // Namespaced resource
    let ns = namespace.unwrap_or("default");
    Ok(format!("{}/namespaces/{}/{}/{}", base, ns, resource, name))
}

/// Simple heuristic to pluralize a Kind name.
pub fn kind_to_plural(kind: &str) -> String {
    let lower = kind.to_lowercase();
    if lower.ends_with("ss")
        || lower.ends_with("ch")
        || lower.ends_with("sh")
        || lower.ends_with('x')
    {
        format!("{}es", lower)
    } else if lower.ends_with('s') {
        lower
    } else if lower.ends_with('y')
        && !lower.ends_with("ey")
        && !lower.ends_with("ay")
        && !lower.ends_with("oy")
    {
        format!("{}ies", &lower[..lower.len() - 1])
    } else {
        format!("{}s", lower)
    }
}

/// Kind to lowercase resource name for output (e.g., "Deployment" -> "deployment.apps")
pub fn kind_to_output_name(kind: &str, api_version: &str) -> String {
    let lower = kind.to_lowercase();
    if api_version == "v1" || api_version.is_empty() {
        lower
    } else if let Some(group) = api_version.split('/').next() {
        if group == "v1" || group == api_version {
            lower
        } else {
            format!("{}.{}", lower, group)
        }
    } else {
        lower
    }
}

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

/// `cmdutil.AddFieldManagerFlagVar(cmd, &o.fieldManager, "kubectl-replace")`.
pub const DEFAULT_FIELD_MANAGER: &str = "kubectl-replace";

/// Query string of the replace/create write options: `fieldManager`
/// (`Helper.WithFieldManager`) and, for a server dry run, `dryRun=All`.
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
    let mut objects = Vec::new();
    for path in crate::commands::apply::collect_files(&[file.to_string()], false)? {
        let contents = crate::manifest::read_source(&path)?;
        let source = if path == "-" { "STDIN".into() } else { path };
        for object in crate::manifest::parse_objects(&contents)? {
            objects.push((source.clone(), object));
        }
    }
    replace_objects(client, &objects, opts, &mut |line| println!("{line}")).await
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
    let objects = crate::manifest::parse_objects(contents)?
        .into_iter()
        .map(|object| (source.to_string(), object))
        .collect::<Vec<_>>();
    replace_objects(client, &objects, opts, out).await
}

/// Replace the built objects, each with the source it was read from.
async fn replace_objects(
    client: &ApiClient,
    objects: &[(String, Value)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let mapper = crate::discovery::RestMapper::from_server(client).await?;
    if opts.force {
        force_replace(client, &mapper, objects, opts, out).await
    } else {
        run_replace(client, &mapper, objects, opts, out).await
    }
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

/// The `resource.Builder` pipeline used by `Run` and `forceReplace`:
/// `Unstructured()`, optional `Schema()`, `ContinueOnError()`,
/// `NamespaceParam(o.Namespace).DefaultNamespace()`,
/// `FilenameParam(o.EnforceNamespace, ..)`, `Flatten()`. Objects that fail to
/// build are reported in the second element and the rest are still returned
/// (ContinueOnError).
///
/// `need_name`: every call except the final create requires a name (`Create`
/// accepts `generateName`).
fn build_infos(
    mapper: &crate::discovery::RestMapper,
    objects: &[(String, Value)],
    opts: &ReplaceOptions,
    schema: bool,
    need_name: bool,
) -> (Vec<Info>, Vec<String>) {
    let mut infos = Vec::new();
    let mut errs = Vec::new();
    for (source, object) in objects {
        match build_info(mapper, source, object, opts, schema, need_name) {
            Ok(info) => infos.push(info),
            Err(e) => errs.push(format!("error validating \"{source}\": {e}")),
        }
    }
    (infos, errs)
}

fn build_info(
    mapper: &crate::discovery::RestMapper,
    source: &str,
    object: &Value,
    opts: &ReplaceOptions,
    schema: bool,
    need_name: bool,
) -> Result<Info, String> {
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
        .ok_or("Object 'Kind' is missing")?;
    let api_version = object
        .get("apiVersion")
        .and_then(Value::as_str)
        .filter(|k| !k.is_empty())
        .ok_or("apiVersion not set")?;
    if schema && !object.get("metadata").is_none_or(Value::is_object) {
        return Err(
            "ValidationError(metadata): invalid type for metadata, expected: object".into(),
        );
    }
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
            format!("no matches for kind \"{kind}\" in version \"{api_version}\"\nensure CRDs are installed first")
        })?;
    let mapping = mapping.clone();

    let name = crate::ops::value_name(object).unwrap_or_default();
    if name.is_empty() && need_name {
        return Err("resource name may not be empty".into());
    }
    let namespace = if mapping.namespaced {
        let obj_ns = crate::ops::value_namespace(object).filter(|n| !n.is_empty());
        // `FilenameParam(enforceNamespace, ..)` (resource/builder.go,
        // `SetNamespace`/`RequireNamespace`).
        if opts.enforce_namespace {
            if let Some(ns) = &obj_ns {
                if *ns != opts.namespace {
                    return Err(format!(
                        "the namespace from the provided object does not match the namespace \"{}\". You must pass '--namespace={}' to perform this operation.",
                        opts.namespace, ns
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
    objects: &[(String, Value)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    let (infos, mut errs) = build_infos(mapper, objects, opts, true, true);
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
    objects: &[(String, Value)],
    opts: &ReplaceOptions,
    out: &mut (dyn FnMut(String) + Send),
) -> Result<()> {
    // First builder: no Schema, resources only need an identity.
    let (infos, mut errs) = build_infos(mapper, objects, opts, false, true);

    // `DeleteResult` (delete.go) with IgnoreNotFound, which `Complete` sets.
    let mut body = serde_json::json!({
        "kind": "DeleteOptions",
        "apiVersion": "v1",
        "propagationPolicy": opts.cascade.propagation_policy(),
    });
    if let Some(seconds) = opts.grace_period {
        body["gracePeriodSeconds"] = seconds.into();
    }
    let mut deleted: Vec<&Info> = Vec::new();
    for info in &infos {
        match client
            .delete_with_options(&info.path(), &[], Some(&body))
            .await
        {
            Ok(status) if status == reqwest::StatusCode::NOT_FOUND => {}
            Ok(_) => {
                out(format!("{} deleted", info.label()));
                deleted.push(info);
            }
            Err(e) => errs.push(e.to_string()),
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
        for info in &deleted {
            match poll_until_gone(client, &info.path(), wait_timeout).await {
                Ok(()) => {}
                Err(PollError::Timeout) => {
                    anyhow::bail!("timed out waiting for the condition on {}", info.label())
                }
                Err(PollError::Other(e)) => return Err(e),
            }
        }
    }

    // `wait.PollUntilContextTimeout(.., 1s, timeout, true, ..)` per info.
    let timeout = if opts.timeout.is_zero() {
        DEFAULT_FORCE_TIMEOUT
    } else {
        opts.timeout
    };
    for info in &infos {
        match poll_until_gone(client, &info.path(), timeout).await {
            Ok(()) => {}
            Err(PollError::Timeout) => anyhow::bail!("context deadline exceeded"),
            Err(PollError::Other(e)) => return Err(e),
        }
    }

    // Second builder: with Schema; `Create` accepts generateName.
    let (infos, mut errs) = build_infos(mapper, objects, opts, true, false);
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
