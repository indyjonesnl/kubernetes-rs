//! `kubectl label`.
//!
//! Port of `staging/src/k8s.io/kubectl/pkg/cmd/label/label.go` (release-1.35):
//! `parseLabels` (:423), `validateNoOverwrites` (:411), `labelFunc` (:446),
//! `updateDataChangeMsg` (:401), `Complete`, `Validate` and `RunLabel`: each
//! object the resource builder yields is edited by `labelFunc` and a JSON merge
//! patch of the difference is sent.

use super::pair_command::{
    get_resources_and_pairs, infos, print_list, validate, Info, Infos, PairArgs,
};
use super::patch::{print_object, printer};
use crate::resource_builder::aggregate;
use anyhow::{bail, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_validation_base::metav1::is_valid_label_value;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::Write;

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
fn join_errors(errs: Vec<String>) -> Option<String> {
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
    join_errors(errs).map_or(Ok(()), Err)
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

/// `LabelOptions.Complete`, `Validate` and `RunLabel` (label.go:175-397).
pub async fn execute(client: &ApiClient, a: &PairArgs, out: &mut dyn Write) -> Result<()> {
    let mut a = a.clone();
    a.dry_run = validate_dry_run(&a.dry_run)
        .map_err(anyhow::Error::msg)?
        .to_string();
    let format = printer(a.output.as_deref())?;
    let (resources, label_args) = get_resources_and_pairs(&a.args, "label")?;
    let (new_labels, remove_labels) = parse_labels(&label_args).map_err(anyhow::Error::msg)?;
    if a.list && a.output.as_deref().is_some_and(|o| !o.is_empty()) {
        bail!("--list and --output may not be specified together");
    }
    validate(&a, &resources, "pod")?;
    if new_labels.is_empty() && remove_labels.is_empty() && !a.list {
        bail!("at least one label update is required");
    }

    let Infos {
        infos,
        mut errors,
        single,
    } = infos(client, &a, &resources).await?;
    if !single && !a.resource_version.is_empty() {
        bail!("--resource-version may only be used with a single resource");
    }

    for Info { path, mut object } in infos {
        if !a.resource_version.is_empty() {
            // Cleared from the starting JSON so it is always in the patch.
            if let Some(Value::Object(m)) = object.get_mut("metadata") {
                m.insert("resourceVersion".into(), Value::String(String::new()));
            }
        }
        let old = object.clone();
        let old_data = serde_json::to_vec(&old)?;
        let server = path.filter(|_| a.dry_run != "client" && !a.list);
        if server.is_some() {
            let current = string_map(&object, "labels");
            for label in &remove_labels {
                if !current.contains_key(label) {
                    writeln!(out, "label {label:?} not found.")?;
                }
            }
        }
        if let Err(e) = label_func(
            &mut object,
            a.overwrite,
            &a.resource_version,
            &new_labels,
            &remove_labels,
        ) {
            errors.push(anyhow::Error::msg(e));
            continue;
        }
        if server.is_some() {
            a.recorder.record(&mut object);
        }
        let msg = update_data_change_msg(&old_data, &serde_json::to_vec(&object)?, a.overwrite);
        // The server's answer, when there is one.
        let response = match server {
            Some(path) => {
                let patch = create_merge_patch(&old, &object);
                let url = patch_url(&path, a.dry_run == "server", &a.field_manager);
                match client
                    .patch::<_, Value>(&url, &patch, "application/merge-patch+json")
                    .await
                {
                    Ok(response) => Some(response),
                    Err(e) => {
                        errors.push(e);
                        continue;
                    }
                }
            }
            None => None,
        };
        if a.list {
            let listed = response.as_ref().unwrap_or(&object);
            print_list(out, "labels", "labels", &object, listed, single)?;
            continue;
        }
        // Upstream prints `info.Object`, not the response.
        print_object(
            out,
            format.as_ref(),
            object,
            msg,
            &a.dry_run,
            a.show_managed_fields,
        )?;
    }
    aggregate(errors).map_or(Ok(()), Err)
}
