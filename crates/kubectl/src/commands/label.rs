//! `kubectl label`.
//!
//! Port of `staging/src/k8s.io/kubectl/pkg/cmd/label/label.go` (release-1.35):
//! `parseLabels` (:423), `validateNoOverwrites` (:411), `labelFunc` (:446),
//! `updateDataChangeMsg` (:401) and the patch step of `RunLabel` (:262-350):
//! the object is read, edited by `labelFunc`, and a JSON merge patch of the
//! difference is sent. `--resource-version`, `--dry-run` and `--list` are
//! supported for one named object. The flags that need the resource builder
//! (`-f`, `-R`, `-l`, `--all`, `-A`, `--field-selector`, `--local`, `-o`,
//! several resources) are tracked in #4957.

use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::validation::metav1::is_valid_label_value;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

/// `MsgNotLabeled` / `MsgLabeled` / `MsgUnLabeled` (label.go:50-52).
pub const MSG_NOT_LABELED: &str = "not labeled";
pub const MSG_LABELED: &str = "labeled";
pub const MSG_UNLABELED: &str = "unlabeled";

/// `parseLabels` (label.go:423): `(labels to set, labels to remove)`.
pub fn parse_labels(spec: &[String]) -> Result<(BTreeMap<String, String>, Vec<String>), String> {
    let mut labels = BTreeMap::new();
    let mut remove = Vec::new();
    for label_spec in spec {
        if label_spec.contains('=') {
            let parts: Vec<&str> = label_spec.split('=').collect();
            if parts.len() != 2 {
                return Err(format!("invalid label spec: {label_spec}"));
            }
            let errs = is_valid_label_value(parts[1]);
            if !errs.is_empty() {
                return Err(format!(
                    "invalid label value: {label_spec:?}: {}",
                    errs.join(";")
                ));
            }
            labels.insert(parts[0].to_string(), parts[1].to_string());
        } else if let Some(key) = label_spec.strip_suffix('-') {
            remove.push(key.to_string());
        } else {
            return Err(format!("unknown label spec: {label_spec}"));
        }
    }
    for remove_label in &remove {
        if labels.contains_key(remove_label) {
            return Err("can not both modify and remove a label in the same command".into());
        }
    }
    Ok((labels, remove))
}

/// The `metadata.<field>` string map of an object (`accessor.GetLabels()`).
pub(crate) fn string_map(obj: &Value, field: &str) -> BTreeMap<String, String> {
    obj.pointer(&format!("/metadata/{field}"))
        .and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// `accessor.SetLabels` / `SetAnnotations`: an empty map is dropped from the
/// serialised object (`omitempty`).
pub(crate) fn set_string_map(obj: &mut Value, field: &str, map: BTreeMap<String, String>) {
    let meta = obj
        .as_object_mut()
        .map(|o| o.entry("metadata").or_insert_with(|| json!({})));
    if let Some(Value::Object(m)) = meta {
        if map.is_empty() {
            m.remove(field);
        } else {
            let v: Map<String, Value> = map
                .into_iter()
                .map(|(k, v)| (k, Value::String(v)))
                .collect();
            m.insert(field.to_string(), Value::Object(v));
        }
    }
}

/// `errors.NewAggregate(...).Error()`: one message as is, several as `[a, b]`.
pub(crate) fn aggregate(errs: Vec<String>) -> Option<String> {
    match errs.len() {
        0 => None,
        1 => Some(errs.into_iter().next().unwrap()),
        _ => Some(format!("[{}]", errs.join(", "))),
    }
}

/// `validateNoOverwrites` (label.go:411).
pub fn validate_no_overwrites(
    obj: &Value,
    labels: &BTreeMap<String, String>,
) -> Result<(), String> {
    let current = string_map(obj, "labels");
    let errs: Vec<String> = labels
        .iter()
        .filter_map(|(k, v)| match current.get(k) {
            Some(cur) if cur != v => Some(format!(
                "'{k}' already has a value ({cur}), and --overwrite is false"
            )),
            _ => None,
        })
        .collect();
    aggregate(errs).map_or(Ok(()), Err)
}

/// `labelFunc` (label.go:446).
pub fn label_func(
    obj: &mut Value,
    overwrite: bool,
    resource_version: &str,
    labels: &BTreeMap<String, String>,
    remove: &[String],
) -> Result<(), String> {
    if !overwrite {
        validate_no_overwrites(obj, labels)?;
    }
    let mut obj_labels = string_map(obj, "labels");
    for (k, v) in labels {
        obj_labels.insert(k.clone(), v.clone());
    }
    for label in remove {
        obj_labels.remove(label);
    }
    set_string_map(obj, "labels", obj_labels);
    if !resource_version.is_empty() {
        if let Some(Value::Object(m)) = obj.get_mut("metadata") {
            m.insert(
                "resourceVersion".into(),
                Value::String(resource_version.into()),
            );
        }
    }
    Ok(())
}

/// `updateDataChangeMsg` (label.go:401): compares the serialised objects.
pub fn update_data_change_msg(old: &[u8], new: &[u8], overwrite: bool) -> &'static str {
    if old == new {
        return MSG_NOT_LABELED;
    }
    if !overwrite && new.len() < old.len() {
        MSG_UNLABELED
    } else {
        MSG_LABELED
    }
}

/// `jsonpatch.CreateMergePatch(old, new)` (RFC 7386): changed or added keys
/// carry the new value, removed keys are `null`, objects recurse, anything
/// else (arrays included) is replaced.
pub fn create_merge_patch(old: &Value, new: &Value) -> Value {
    match (old, new) {
        (Value::Object(o), Value::Object(n)) => {
            let mut patch = Map::new();
            for (k, nv) in n {
                match o.get(k) {
                    None => {
                        patch.insert(k.clone(), nv.clone());
                    }
                    Some(ov) if ov != nv => {
                        patch.insert(k.clone(), create_merge_patch(ov, nv));
                    }
                    _ => {}
                }
            }
            for k in o.keys() {
                if !n.contains_key(k) {
                    patch.insert(k.clone(), Value::Null);
                }
            }
            Value::Object(patch)
        }
        _ => new.clone(),
    }
}

/// The API path pieces and name-printer prefix for a resource type.
pub(crate) struct Target {
    pub api_path: &'static str,
    pub resource: &'static str,
    /// `pod`, `deployment.apps`: what the name printer shows before `/name`.
    pub print_name: &'static str,
}

/// The resource types this command resolves.
pub(crate) fn resolve_target(resource_type: &str) -> Result<Target> {
    let t = |api_path, resource, print_name| Target {
        api_path,
        resource,
        print_name,
    };
    Ok(match resource_type {
        "pod" | "pods" => t("api/v1", "pods", "pod"),
        "service" | "services" | "svc" => t("api/v1", "services", "service"),
        "deployment" | "deployments" | "deploy" => {
            t("apis/apps/v1", "deployments", "deployment.apps")
        }
        "daemonset" | "daemonsets" | "ds" => t("apis/apps/v1", "daemonsets", "daemonset.apps"),
        "statefulset" | "statefulsets" | "sts" => {
            t("apis/apps/v1", "statefulsets", "statefulset.apps")
        }
        "replicaset" | "replicasets" | "rs" => t("apis/apps/v1", "replicasets", "replicaset.apps"),
        "configmap" | "configmaps" | "cm" => t("api/v1", "configmaps", "configmap"),
        "secret" | "secrets" => t("api/v1", "secrets", "secret"),
        "node" | "nodes" => t("api/v1", "nodes", "node"),
        _ => anyhow::bail!("Unsupported resource type: {}", resource_type),
    })
}

pub(crate) fn object_path(t: &Target, namespace: &str, name: &str) -> String {
    if t.resource == "nodes" {
        format!("/{}/{}/{}", t.api_path, t.resource, name)
    } else {
        format!(
            "/{}/namespaces/{}/{}/{}",
            t.api_path, namespace, t.resource, name
        )
    }
}

/// The per-run flags of `LabelOptions` (label.go:64-90) supported here.
#[derive(Debug, Clone, Default)]
pub struct LabelOptions {
    pub overwrite: bool,
    /// `--resource-version`: sent in the patch as an optimistic lock.
    pub resource_version: String,
    /// `--dry-run`: `none` (default), `client` or `server`
    /// (`cmdutil.GetDryRunStrategy`).
    pub dry_run: String,
    /// `--list`: print the object's labels instead of the change message.
    pub list: bool,
    /// `--field-manager` (default `kubectl-label`, label.go:164).
    pub field_manager: String,
}

/// `cmdutil.GetDryRunStrategy` (cmd/util/helpers.go:712): maps the flag value
/// to `none`, `client` or `server`. A bare `--dry-run` arrives as
/// `NoOptDefVal` ("unchanged", `AddDryRunFlag`, helpers.go:505) and, like
/// `--dry-run=true`, means client; `--dry-run=false` means none.
pub fn validate_dry_run(v: &str) -> Result<&'static str, String> {
    match v {
        // strconv.ParseBool: true values, then false values.
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok("client"),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok("none"),
        "unchanged" | "client" => Ok("client"),
        "server" => Ok("server"),
        "none" => Ok("none"),
        other => Err(format!(
            "Invalid dry-run value ({other}). Must be \"none\", \"server\", or \"client\"."
        )),
    }
}

/// PATCH URL with `dryRun` / `fieldManager`, serialized like
/// `VersionedParams(options, metav1.ParameterCodec)` (URL-encoded).
pub fn patch_url(path: &str, server_dry_run: bool, field_manager: &str) -> String {
    let mut q = url::form_urlencoded::Serializer::new(String::new());
    if server_dry_run {
        q.append_pair("dryRun", "All");
    }
    // Helper.Patch only sets options.FieldManager when non-empty
    // (cli-runtime/pkg/resource/helper.go:256), so an explicit
    // `--field-manager=` sends no fieldManager parameter.
    if !field_manager.is_empty() {
        q.append_pair("fieldManager", field_manager);
    }
    let query = q.finish();
    if query.is_empty() {
        return path.to_string();
    }
    format!("{path}?{query}")
}

/// Update labels on a resource (`RunLabel`, label.go:262, for one named object).
pub async fn execute(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    labels: &[String],
    overwrite: bool,
) -> Result<()> {
    let opts = LabelOptions {
        overwrite,
        dry_run: "none".to_string(),
        field_manager: "kubectl-label".to_string(),
        ..Default::default()
    };
    execute_with(client, resource_type, name, namespace, labels, &opts).await
}

/// `RunLabel` with the `--resource-version`, `--dry-run` and `--list` flags.
pub async fn execute_with(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    labels: &[String],
    opts: &LabelOptions,
) -> Result<()> {
    let dry_run = validate_dry_run(&opts.dry_run).map_err(anyhow::Error::msg)?;
    let (new_labels, remove_labels) = parse_labels(labels).map_err(anyhow::Error::msg)?;
    // Validate (label.go:213): at least one update, unless --list.
    if new_labels.is_empty() && remove_labels.is_empty() && !opts.list {
        anyhow::bail!("at least one label update is required");
    }
    let target = resolve_target(resource_type)?;
    let path = object_path(&target, namespace, name);

    let mut obj: Value = client
        .get(&path)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))
        .with_context(|| format!("Failed to get {}/{name}", target.print_name))?;
    if !opts.resource_version.is_empty() {
        // Clear it from the starting JSON so it is always in the patch
        // (label.go:309-317).
        if let Some(Value::Object(m)) = obj.get_mut("metadata") {
            m.insert("resourceVersion".into(), Value::String(String::new()));
        }
    }
    let old_data = serde_json::to_vec(&obj)?;
    let old = obj.clone();

    let local_only = dry_run == "client" || opts.list;
    if !local_only {
        let current = string_map(&obj, "labels");
        for label in &remove_labels {
            if !current.contains_key(label) {
                println!("label {label:?} not found.");
            }
        }
    }
    label_func(
        &mut obj,
        opts.overwrite,
        &opts.resource_version,
        &new_labels,
        &remove_labels,
    )
    .map_err(anyhow::Error::msg)?;
    let new_data = serde_json::to_vec(&obj)?;
    let msg = update_data_change_msg(&old_data, &new_data, opts.overwrite);

    let result = if local_only {
        obj
    } else {
        let patch = create_merge_patch(&old, &obj);
        // resource.Helper.WithFieldManager (label.go:348); dryRun=All for the
        // server strategy (WithDryRun).
        // The "kubectl-label" default comes from the flag (main.rs); an
        // explicit empty value is passed through and omits the parameter.
        let patch_path = patch_url(&path, dry_run == "server", &opts.field_manager);
        client
            .patch(&patch_path, &patch, "application/merge-patch+json")
            .await
            .context("Failed to update labels")?
    };

    if opts.list {
        // Single item: no indent or header (label.go:369-385).
        for (k, v) in string_map(&result, "labels") {
            println!("{k}={v}");
        }
        return Ok(());
    }
    // The name printer's dry-run suffix (printers/name.go).
    let suffix = match dry_run {
        "client" => " (dry run)",
        "server" => " (server dry run)",
        _ => "",
    };
    println!("{}/{} {}{}", target.print_name, name, msg, suffix);
    Ok(())
}
