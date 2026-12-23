//! `kubectl annotate`.
//!
//! Port of `staging/src/k8s.io/kubectl/pkg/cmd/annotate/annotate.go`
//! (release-1.35): `parseAnnotations` (`cmdutil.ParsePairs`),
//! `validateAnnotations` (:445), `validateNoAnnotationOverwrites` (:459),
//! `updateAnnotations` (:477), `ToOptions` and `RunAnnotate`.

use super::label::{create_merge_patch, set_string_map, string_map};
use super::pair_command::{
    get_resources_and_pairs, infos, print_list, validate, Info, Infos, PairArgs,
};
use super::patch::{print_object, printer};
use crate::resource_builder::aggregate;
use anyhow::{bail, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Write;

/// `polymorphichelpers.ChangeCauseAnnotation` (history.go:45).
pub const CHANGE_CAUSE_ANNOTATION: &str = "kubernetes.io/change-cause";

/// `cmdutil.ParsePairs(args, "annotation", true)` (helpers.go:778).
pub fn parse_annotations(
    args: &[String],
) -> Result<(BTreeMap<String, String>, Vec<String>), String> {
    let mut new_pairs = BTreeMap::new();
    let mut remove = Vec::new();
    let mut invalid: Vec<&str> = Vec::new();
    for arg in args {
        if arg.contains('=') && !arg.starts_with('=') {
            let (k, v) = arg.split_once('=').unwrap();
            new_pairs.insert(k.to_string(), v.to_string());
        } else if arg.ends_with('-') && arg != "-" {
            remove.push(arg[..arg.len() - 1].to_string());
        } else {
            invalid.push(arg);
        }
    }
    if !invalid.is_empty() {
        return Err(format!("invalid annotation format: {}", invalid.join(", ")));
    }
    Ok((new_pairs, remove))
}

/// `validateAnnotations` (annotate.go:445).
pub fn validate_annotations(
    remove: &[String],
    new_annotations: &BTreeMap<String, String>,
) -> Result<(), String> {
    let both: Vec<&str> = remove
        .iter()
        .filter(|r| new_annotations.contains_key(*r))
        .map(String::as_str)
        .collect();
    if both.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "can not both modify and remove the following annotation(s) in the same command: {}",
            both.join(", ")
        ))
    }
}

/// `validateNoAnnotationOverwrites` (annotate.go:459).
pub fn validate_no_annotation_overwrites(
    obj: &Value,
    annotations: &BTreeMap<String, String>,
) -> Result<(), String> {
    let current = string_map(obj, "annotations");
    let found: Vec<String> = annotations
        .iter()
        .filter(|(k, _)| k.as_str() != CHANGE_CAUSE_ANNOTATION)
        .filter_map(|(k, v)| match current.get(k) {
            Some(cur) if cur != v => Some(format!("'{k}' already has a value ({cur})")),
            _ => None,
        })
        .collect();
    if found.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "--overwrite is false but found the following declared annotation(s): {}",
            found.join("; ")
        ))
    }
}

/// `AnnotateOptions.updateAnnotations` (annotate.go:477).
pub fn update_annotations(
    obj: &mut Value,
    overwrite: bool,
    resource_version: &str,
    new_annotations: &BTreeMap<String, String>,
    remove: &[String],
) -> Result<(), String> {
    if !overwrite {
        validate_no_annotation_overwrites(obj, new_annotations)?;
    }
    let mut annotations = string_map(obj, "annotations");
    for (k, v) in new_annotations {
        annotations.insert(k.clone(), v.clone());
    }
    for a in remove {
        annotations.remove(a);
    }
    set_string_map(obj, "annotations", annotations);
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

/// `AnnotateFlags.ToOptions` and `RunAnnotate` (annotate.go:196-420).
pub async fn execute(client: &ApiClient, a: &PairArgs, out: &mut dyn Write) -> Result<()> {
    let mut a = a.clone();
    a.dry_run = super::label::validate_dry_run(&a.dry_run)
        .map_err(anyhow::Error::msg)?
        .to_string();
    let format = printer(a.output.as_deref())?;
    let (resources, annotation_args) = get_resources_and_pairs(&a.args, "annotation")?;
    let (new_annotations, remove) =
        parse_annotations(&annotation_args).map_err(anyhow::Error::msg)?;
    if a.list && a.output.as_deref().is_some_and(|o| !o.is_empty()) {
        bail!("--list and --output may not be specified together");
    }
    validate(&a, &resources, "rsrc")?;
    if new_annotations.is_empty() && remove.is_empty() && !a.list {
        bail!("at least one annotation update is required");
    }
    validate_annotations(&remove, &new_annotations).map_err(anyhow::Error::msg)?;

    let Infos {
        infos,
        mut errors,
        single,
    } = infos(client, &a, &resources).await?;
    if !single && !a.resource_version.is_empty() {
        bail!("--resource-version may only be used with a single resource");
    }

    for Info { path, mut object } in infos {
        let server = path.filter(|_| a.dry_run != "client" && !a.list);
        if server.is_some() && !a.resource_version.is_empty() {
            // Cleared from the starting JSON so it is always in the patch.
            if let Some(Value::Object(m)) = object.get_mut("metadata") {
                m.insert("resourceVersion".into(), Value::String(String::new()));
            }
        }
        let old = object.clone();
        if server.is_some() {
            a.recorder.record(&mut object);
        }
        if let Err(e) = update_annotations(
            &mut object,
            a.overwrite,
            &a.resource_version,
            &new_annotations,
            &remove,
        ) {
            errors.push(anyhow::Error::msg(e));
            continue;
        }
        let output = match server {
            Some(path) => {
                let patch = create_merge_patch(&old, &object);
                let url = super::label::patch_url(&path, a.dry_run == "server", &a.field_manager);
                match client
                    .patch::<_, Value>(&url, &patch, "application/merge-patch+json")
                    .await
                {
                    Ok(response) => response,
                    Err(e) => {
                        errors.push(e);
                        continue;
                    }
                }
            }
            None => object.clone(),
        };
        if a.list {
            print_list(out, "annotations", "annotations", &object, &output, single)?;
            continue;
        }
        print_object(
            out,
            format.as_ref(),
            output,
            "annotated",
            &a.dry_run,
            a.show_managed_fields,
        )?;
    }
    aggregate(errors).map_or(Ok(()), Err)
}
