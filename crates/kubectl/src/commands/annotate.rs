//! `kubectl annotate`.
//!
//! Port of `staging/src/k8s.io/kubectl/pkg/cmd/annotate/annotate.go`
//! (release-1.35): `parseAnnotations` (`cmdutil.ParsePairs`),
//! `validateAnnotations` (:445), `validateNoAnnotationOverwrites` (:459),
//! `updateAnnotations` (:477) and the patch step of `RunAnnotate`.
//! `--resource-version`, `--dry-run` and `--list` are supported for one named
//! object; the flags that need the resource builder are tracked in #4957.

use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use serde_json::Value;
use std::collections::BTreeMap;

use super::label::{create_merge_patch, object_path, resolve_target, set_string_map, string_map};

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

/// Update annotations on a resource (`RunAnnotate`, for one named object).
pub async fn execute(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    annotations: &[String],
    overwrite: bool,
) -> Result<()> {
    let opts = AnnotateOptions {
        overwrite,
        dry_run: "none".to_string(),
        field_manager: "kubectl-annotate".to_string(),
        ..Default::default()
    };
    execute_with(client, resource_type, name, namespace, annotations, &opts).await
}

/// The per-run flags of `AnnotateOptions` (annotate.go:84-108) supported here.
#[derive(Debug, Clone, Default)]
pub struct AnnotateOptions {
    pub overwrite: bool,
    /// `--resource-version`: sent in the patch as an optimistic lock.
    pub resource_version: String,
    /// `--dry-run`: `none` (default), `client` or `server`
    /// (`cmdutil.GetDryRunStrategy`).
    pub dry_run: String,
    /// `--list`: print the object's annotations instead of the change message.
    pub list: bool,
    /// `--field-manager` (default `kubectl-annotate`, annotate.go:163).
    pub field_manager: String,
}

/// `RunAnnotate` with the `--resource-version`, `--dry-run` and `--list` flags.
pub async fn execute_with(
    client: &ApiClient,
    resource_type: &str,
    name: &str,
    namespace: &str,
    annotations: &[String],
    opts: &AnnotateOptions,
) -> Result<()> {
    let dry_run = super::label::validate_dry_run(&opts.dry_run).map_err(anyhow::Error::msg)?;
    let (new_annotations, remove) = parse_annotations(annotations).map_err(anyhow::Error::msg)?;
    // Validate (annotate.go:276): at least one update (unless --list), no
    // modify+remove clash.
    if new_annotations.is_empty() && remove.is_empty() && !opts.list {
        anyhow::bail!("at least one annotation update is required");
    }
    validate_annotations(&remove, &new_annotations).map_err(anyhow::Error::msg)?;
    let target = resolve_target(resource_type)?;
    let path = object_path(&target, namespace, name);

    let mut obj: Value = client
        .get(&path)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))
        .with_context(|| format!("Failed to get {}/{name}", target.print_name))?;
    let local_only = dry_run == "client" || opts.list;
    if !local_only && !opts.resource_version.is_empty() {
        // Clear it from the starting JSON so it is always in the patch
        // (annotate.go:338-345).
        if let Some(Value::Object(m)) = obj.get_mut("metadata") {
            m.insert("resourceVersion".into(), Value::String(String::new()));
        }
    }
    let old = obj.clone();
    update_annotations(
        &mut obj,
        opts.overwrite,
        &opts.resource_version,
        &new_annotations,
        &remove,
    )
    .map_err(anyhow::Error::msg)?;

    let result = if local_only {
        obj
    } else {
        let patch = create_merge_patch(&old, &obj);
        // resource.Helper.WithFieldManager (annotate.go:362) and dryRun=All for
        // the server strategy; an explicit empty manager omits the parameter
        // (helper.go:256).
        let patch_path = super::label::patch_url(&path, dry_run == "server", &opts.field_manager);
        client
            .patch(&patch_path, &patch, "application/merge-patch+json")
            .await
            .context("Failed to update annotations")?
    };

    if opts.list {
        for (k, v) in string_map(&result, "annotations") {
            println!("{k}={v}");
        }
        return Ok(());
    }
    let suffix = match dry_run {
        "client" => " (dry run)",
        "server" => " (server dry run)",
        _ => "",
    };
    println!("{}/{} annotated{}", target.print_name, name, suffix);
    Ok(())
}
