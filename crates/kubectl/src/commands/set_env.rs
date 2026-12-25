//! `kubectl set env`: `EnvOptions` of `kubectl/pkg/cmd/set/set_env.go` and the
//! reference helpers of `cmd/set/env/env_resolve.go`.

use super::pair_command::{infos, Info, PairArgs};
use super::patch::{print_object, printer};
use super::set::{
    env_keys_contain, key_to_env_name, parse_env, select_string, split_environment_from_resources,
    update_env, validate_no_overwrites,
};
use crate::resource_builder::{aggregate, read_objects, Selection};
use anyhow::{anyhow, bail, Result};
use base64::Engine;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::strategic_diff::diff_maps;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;

/// The `set env` command line.
#[derive(Debug, Clone)]
pub struct EnvOptions {
    /// Resources first, then `KEY=VALUE`, `KEY-` and `-`.
    pub args: Vec<String>,
    /// `-e` / `--env`.
    pub env: Vec<String>,
    /// `--from`: a ConfigMap or Secret whose keys become variables.
    pub from: Option<String>,
    /// `--prefix`, prepended to every variable set.
    pub prefix: Option<String>,
    /// `--keys`: the keys of `--from` to import; all when empty.
    pub keys: Vec<String>,
    /// `--overwrite` (default true).
    pub overwrite: bool,
    pub namespace: String,
    pub enforce_namespace: bool,
    pub filenames: Vec<String>,
    pub recursive: bool,
    pub kustomize: Option<String>,
    pub selector: Option<String>,
    pub all: bool,
    pub local: bool,
    /// `none`, `client` or `server`.
    pub dry_run: String,
    pub output: Option<String>,
    pub show_managed_fields: bool,
    pub field_manager: String,
    /// `-c` / `--containers`, `*` wildcards allowed.
    pub container: String,
    pub list: bool,
    /// `--resolve`: `--list` prints the referenced values.
    pub resolve: bool,
}

impl Default for EnvOptions {
    fn default() -> Self {
        Self {
            args: Vec::new(),
            env: Vec::new(),
            from: None,
            prefix: None,
            keys: Vec::new(),
            overwrite: true,
            namespace: "default".into(),
            enforce_namespace: false,
            filenames: Vec::new(),
            recursive: false,
            kustomize: None,
            selector: None,
            all: false,
            local: false,
            dry_run: "none".into(),
            output: None,
            show_managed_fields: false,
            field_manager: "kubectl-set".into(),
            container: "*".into(),
            list: false,
            resolve: false,
        }
    }
}

fn text<'a>(obj: &'a Value, pointer: &str) -> &'a str {
    obj.pointer(pointer).and_then(Value::as_str).unwrap_or("")
}

/// `UpdatePodSpecForObject` (`polymorphichelpers/updatepodspec.go`): where the
/// pod spec of `obj` is.
pub(crate) fn pod_spec_pointer(obj: &Value) -> Result<&'static str> {
    Ok(match text(obj, "/kind") {
        "Pod" => "/spec",
        "CronJob" => "/spec/jobTemplate/spec/template/spec",
        "Deployment"
        | "DaemonSet"
        | "StatefulSet"
        | "ReplicaSet"
        | "Job"
        | "ReplicationController" => "/spec/template/spec",
        kind => bail!("the object is not a pod or does not have a pod template: *v1.{kind}"),
    })
}

/// The `patchStrategy:"merge"` lists a pod spec change touches.
fn merge_list_key(path: &str) -> Option<Option<&'static str>> {
    // Inside a container the diff's path starts over.
    let pod_spec = [
        "spec",
        "spec.template.spec",
        "spec.jobTemplate.spec.template.spec",
    ];
    let containers = path.rsplit_once('.').is_some_and(|(parent, field)| {
        pod_spec.contains(&parent) && matches!(field, "containers" | "initContainers")
    });
    (containers || path == "env").then_some(Some("name"))
}

/// `CalculatePatch`: the strategic merge patch from `original` to `modified`.
pub(crate) fn strategic_patch(original: &Value, modified: &Value) -> Result<Value> {
    let (Value::Object(original), Value::Object(modified)) = (original, modified) else {
        bail!("the object is not a JSON object");
    };
    diff_maps(original, modified, "", merge_list_key)
        .map(Value::Object)
        .map_err(anyhow::Error::msg)
}

/// `GetEnvVarRefString`.
fn ref_string(from: &Value) -> String {
    for (field, what) in [("configMapKeyRef", "configmap"), ("secretKeyRef", "secret")] {
        if let Some(r) = from.get(field) {
            return format!("{what} {}, key {}", text(r, "/name"), text(r, "/key"));
        }
    }
    if let Some(r) = from.get("fieldRef") {
        return format!("field path {}", text(r, "/fieldPath"));
    }
    if let Some(r) = from.get("resourceFieldRef") {
        let container = match text(r, "/containerName") {
            "" => String::new(),
            c => format!("{c}/"),
        };
        return format!("resource field {container}{}", text(r, "/resource"));
    }
    "invalid valueFrom".to_string()
}

/// `formatMap`: sorted `key="value"` lines.
fn format_map(map: Option<&Value>) -> String {
    let sorted: BTreeMap<&String, &str> = map
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(k, v)| (k, v.as_str().unwrap_or("")))
        .collect();
    sorted
        .iter()
        .map(|(k, v)| format!("{k}={v:?}"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `extractFieldPathAsString`.
fn field_ref(obj: &Value, field_path: &str) -> Result<String> {
    let subscripted = field_path
        .strip_suffix("']")
        .and_then(|s| s.split_once("['"))
        .filter(|(path, _)| !path.is_empty());
    if let Some((path, key)) = subscripted {
        let (field, checked) = match path {
            "metadata.annotations" => ("annotations", key.to_lowercase()),
            "metadata.labels" => ("labels", key.to_string()),
            _ => bail!("fieldPath {field_path:?} does not support subscript"),
        };
        let errs = kubernetes_rs_validation_base::metav1::is_qualified_name(&checked);
        if !errs.is_empty() {
            bail!("invalid key subscript in {field_path}: {}", errs.join(";"));
        }
        let value = obj
            .pointer(&format!("/metadata/{field}"))
            .and_then(|m| m.get(key));
        return Ok(value.and_then(Value::as_str).unwrap_or("").to_string());
    }
    Ok(match field_path {
        "metadata.annotations" => format_map(obj.pointer("/metadata/annotations")),
        "metadata.labels" => format_map(obj.pointer("/metadata/labels")),
        "metadata.name" => text(obj, "/metadata/name").to_string(),
        "metadata.namespace" => text(obj, "/metadata/namespace").to_string(),
        "metadata.uid" => text(obj, "/metadata/uid").to_string(),
        _ => bail!("unsupported fieldPath: {field_path}"),
    })
}

/// `ResourceStore` and `GetEnvVarRefValue`.
struct Resolver<'a> {
    client: &'a ApiClient,
    namespace: &'a str,
    /// ConfigMaps and Secrets already read, by path.
    store: HashMap<String, Value>,
}

impl Resolver<'_> {
    /// The `data[key]` of the object `selector` names.
    async fn key(&mut self, plural: &str, kind: &str, selector: &Value) -> Result<String> {
        let (name, key) = (text(selector, "/name"), text(selector, "/key"));
        let path = format!("/api/v1/namespaces/{}/{plural}/{name}", self.namespace);
        if !self.store.contains_key(&path) {
            let object: Value = self.client.get(&path).await.map_err(|e| anyhow!("{e}"))?;
            self.store.insert(path.clone(), object);
        }
        self.store[&path]
            .get("data")
            .and_then(|d| d.get(key))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| anyhow!("key {key} not found in {kind} {name}"))
    }

    async fn value(&mut self, from: &Value, obj: &Value, container: &Value) -> Result<String> {
        if let Some(r) = from.get("secretKeyRef") {
            let encoded = self.key("secrets", "secret", r).await?;
            let bytes = base64::engine::general_purpose::STANDARD.decode(encoded)?;
            return Ok(String::from_utf8_lossy(&bytes).into_owned());
        }
        if let Some(r) = from.get("configMapKeyRef") {
            return self.key("configmaps", "config map", r).await;
        }
        if let Some(r) = from.get("fieldRef") {
            return field_ref(obj, text(r, "/fieldPath"));
        }
        if let Some(r) = from.get("resourceFieldRef") {
            return super::describe::workloads::extract_container_resource_value(r, container)
                .ok_or_else(|| {
                    anyhow!("Unsupported container resource : {}", text(r, "/resource"))
                });
        }
        bail!("invalid valueFrom")
    }
}

/// The `--list` block of one container.
async fn print_container(
    out: &mut dyn Write,
    resolver: Option<&mut Resolver<'_>>,
    obj: &Value,
    container: &Value,
    env: &[Value],
) -> Result<()> {
    writeln!(
        out,
        "# {} {}, container {}",
        text(obj, "/kind"),
        text(obj, "/metadata/name"),
        text(container, "/name")
    )?;
    let mut resolver = resolver;
    let mut failed: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for e in env {
        let name = text(e, "/name");
        let Some(from) = e.get("valueFrom").filter(|f| !f.is_null()) else {
            writeln!(out, "{name}={}", text(e, "/value"))?;
            continue;
        };
        if let Some(resolver) = resolver.as_deref_mut() {
            match resolver.value(from, obj, container).await {
                Ok(value) => {
                    writeln!(out, "{name}={value}")?;
                    continue;
                }
                Err(error) => failed
                    .entry(error.to_string())
                    .or_default()
                    .push(name.to_string()),
            }
        }
        writeln!(out, "# {name} from {}", ref_string(from))?;
    }
    let mut errors: Vec<String> = failed
        .into_iter()
        .map(|(error, mut names)| {
            names.sort();
            format!(
                "error retrieving reference for {}: {error}",
                names.join(", ")
            )
        })
        .collect();
    errors.sort();
    for error in errors {
        eprintln!("{error}");
    }
    Ok(())
}

/// One variable per selected key of a ConfigMap or Secret (`RunEnv`).
fn env_from_object(source: &Value, keys: &[String]) -> Result<Vec<Value>> {
    let reference = match text(source, "/kind") {
        "Secret" => "secretKeyRef",
        "ConfigMap" => "configMapKeyRef",
        _ => bail!("unsupported resource specified in --from"),
    };
    let name = text(source, "/metadata/name");
    let mut env = Vec::new();
    for (key, _) in source
        .get("data")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        if !env_keys_contain(key, keys) {
            continue;
        }
        let env_name = key_to_env_name(key);
        if env_name != *key {
            eprintln!("Warning: key {key} transferred to {env_name}");
        }
        env.push(json!({"name": env_name,
            "valueFrom": {reference: {"name": name, "key": key}}}));
    }
    Ok(env)
}

/// The variables `--from` imports, from every object the builder yields for
/// it (`ResourceTypeOrNameArgs(o.All, o.From)` with `-l`). With `--local`
/// they come from the `-f` objects.
async fn env_from(client: &ApiClient, o: &EnvOptions, from: &str) -> Result<Vec<Value>> {
    let sources = if o.local {
        let mut errors = Vec::new();
        let selection = Selection {
            filenames: &o.filenames,
            recursive: o.recursive,
            kustomize: o.kustomize.as_deref(),
            ..Selection::default()
        };
        let objects = read_objects(&selection, &mut errors)?;
        aggregate(errors).map_or(Ok(()), Err)?;
        objects
    } else {
        let args = [from.to_string()];
        let builder = PairArgs {
            namespace: o.namespace.clone(),
            enforce_namespace: o.enforce_namespace,
            filenames: o.filenames.clone(),
            recursive: o.recursive,
            kustomize: o.kustomize.clone(),
            selector: o.selector.clone(),
            // `--all` is ignored for the `TYPE/NAME` form.
            all: o.all && !from.contains('/'),
            ..Default::default()
        };
        let found = infos(client, &builder, &args).await?;
        aggregate(found.errors).map_or(Ok(()), Err)?;
        found.infos.into_iter().map(|i| i.object).collect()
    };
    let mut env = Vec::new();
    for source in &sources {
        env.extend(env_from_object(source, &o.keys)?);
    }
    Ok(env)
}

/// Applies the changes to `object`, or prints them with `--list`.
async fn update_object(
    out: &mut dyn Write,
    mut resolver: Option<&mut Resolver<'_>>,
    o: &EnvOptions,
    object: &mut Value,
    env: &[Value],
    remove: &[String],
) -> Result<()> {
    let spec_ptr = pod_spec_pointer(object)?;
    let original = object.clone();
    let pod_spec = original.pointer(spec_ptr).cloned().unwrap_or(Value::Null);
    // containers = selectContainers(spec.Containers) + selectContainers(spec.InitContainers)
    let mut selected = Vec::new();
    for field in ["containers", "initContainers"] {
        for (i, c) in pod_spec
            .get(field)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            if select_string(text(c, "/name"), &o.container) {
                selected.push((field, i, c));
            }
        }
    }
    if selected.is_empty() {
        eprintln!(
            "Warning: {}/{} does not have any containers matching {:?}",
            text(&original, "/kind"),
            text(&original, "/metadata/name"),
            o.container
        );
    }

    for (field, i, container) in selected {
        let existing: Vec<Value> = container
            .get("env")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if !o.overwrite {
            validate_no_overwrites(&existing, env)?;
        }
        let updated = update_env(&existing, env, remove);
        if o.list {
            print_container(out, resolver.as_deref_mut(), &original, container, &updated).await?;
            continue;
        }
        if updated == existing {
            continue;
        }
        if let Some(Value::Object(c)) = object.pointer_mut(&format!("{spec_ptr}/{field}/{i}")) {
            if updated.is_empty() {
                c.remove("env");
            } else {
                c.insert("env".into(), Value::Array(updated));
            }
        }
    }
    Ok(())
}

/// `EnvOptions.Complete`, `Validate` and `RunEnv`.
pub async fn run(client: &ApiClient, o: &EnvOptions, out: &mut dyn Write) -> Result<()> {
    if o.all && o.selector.as_deref().is_some_and(|s| !s.is_empty()) {
        bail!("cannot set --all and --selector at the same time");
    }
    let Some((resources, env_args)) = split_environment_from_resources(&o.args) else {
        bail!(
            "all resources must be specified before environment changes: {}",
            o.args.join(" ")
        );
    };
    let dry_run = super::label::validate_dry_run(&o.dry_run).map_err(anyhow::Error::msg)?;
    let format = printer(o.output.as_deref())?.map(super::get::OutputFormat::typed);
    if o.local && dry_run == "server" {
        bail!("cannot specify --local and --dry-run=server - did you mean --dry-run=client?");
    }
    if o.filenames.is_empty() && o.kustomize.is_none() && resources.is_empty() {
        bail!("one or more resources must be specified as <resource> <name> or <resource>/<name>");
    }
    if o.list && o.output.as_deref().is_some_and(|f| !f.is_empty()) {
        bail!("--list and --output may not be specified together");
    }
    let from = o.from.as_deref().filter(|f| !f.is_empty());
    if !o.keys.is_empty() && from.is_none() {
        bail!("when specifying --keys, a configmap or secret must be provided with --from");
    }

    // ParseEnv(append(o.EnvParams, o.envArgs...), o.In)
    let spec: Vec<String> = o.env.iter().chain(&env_args).cloned().collect();
    let mut stdin = std::io::stdin();
    let (mut env, remove, _used_stdin) = parse_env(&spec, Some(&mut stdin))?;
    if let Some(from) = from {
        env.extend(env_from(client, o, from).await?);
    }
    if let Some(prefix) = o.prefix.as_deref().filter(|p| !p.is_empty()) {
        for e in &mut env {
            e["name"] = json!(format!("{prefix}{}", text(e, "/name")));
        }
    }

    let builder = PairArgs {
        // `--local` does not look at the resource arguments.
        args: if o.local { Vec::new() } else { resources },
        namespace: o.namespace.clone(),
        enforce_namespace: o.enforce_namespace,
        filenames: o.filenames.clone(),
        recursive: o.recursive,
        kustomize: o.kustomize.clone(),
        selector: o.selector.clone(),
        all: o.all,
        local: o.local,
        ..Default::default()
    };
    let found = infos(client, &builder, &builder.args).await?;
    aggregate(found.errors).map_or(Ok(()), Err)?;

    let mut resolver = o.resolve.then(|| Resolver {
        client,
        namespace: &o.namespace,
        store: HashMap::new(),
    });
    let mut errors = Vec::new();
    for Info { path, mut object } in found.infos {
        let original = object.clone();
        let updated = update_object(out, resolver.as_mut(), o, &mut object, &env, &remove).await;
        // `--list` ignores the per object errors.
        if o.list {
            continue;
        }
        let patch = match updated.and_then(|()| strategic_patch(&original, &object)) {
            Ok(patch) => patch,
            Err(e) => {
                // `Info.ObjectName`.
                let resource = match &path {
                    Some(path) => path.rsplit('/').nth(1).unwrap_or_default().to_string(),
                    None => text(&object, "/kind").to_lowercase(),
                };
                let name = text(&object, "/metadata/name");
                errors.push(anyhow!("error: {resource}/{name} {e}"));
                continue;
            }
        };
        // no changes
        if patch == json!({}) {
            continue;
        }
        if env.is_empty() && remove.is_empty() {
            bail!("at least one environment variable must be provided");
        }
        if let Some(path) = path.filter(|_| dry_run != "client") {
            let url = super::label::patch_url(&path, dry_run == "server", &o.field_manager);
            match client
                .patch::<_, Value>(&url, &patch, "application/strategic-merge-patch+json")
                .await
            {
                Ok(patched) => object = patched,
                Err(e) => {
                    errors.push(anyhow!("failed to patch env update to pod template: {e}"));
                    continue;
                }
            }
        }
        print_object(
            out,
            format.as_ref(),
            object,
            "env updated",
            dry_run,
            o.show_managed_fields,
        )?;
    }
    aggregate(errors).map_or(Ok(()), Err)
}
