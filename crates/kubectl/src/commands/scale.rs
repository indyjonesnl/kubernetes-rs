//! `kubectl scale` — port of `kubectl/pkg/cmd/scale/scale.go` (`RunScale`) and
//! `kubectl/pkg/scale/scale.go` (`genericScaler.Scale` / `ScaleSimple`).

use crate::discovery::{ResourceMapping, RestMapper};
use crate::ops::{
    build_path, label_selector_query, list_value, resource_label, value_name, value_namespace,
};
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::api_status::is_conflict;
use kubernetes_rs_client::http::{ApiClient, GetError};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

/// Flags of `kubectl scale` (`ScaleOptions`).
#[derive(Debug, Clone)]
pub struct ScaleArgs {
    /// `TYPE NAME...` or `TYPE/NAME...`.
    pub args: Vec<String>,
    pub namespace: String,
    pub replicas: i32,
    /// `--current-replicas`; `-1` = no condition.
    pub current_replicas: i32,
    pub resource_version: String,
    pub all: bool,
    pub selector: Option<String>,
    /// `--timeout`: wait for the new size; zero = don't wait.
    pub timeout: Duration,
    /// `None`, `Some("client")` or `Some("server")` (`--dry-run`).
    pub dry_run: Option<String>,
    /// `-f/--filename` (`FilenameOptions`): manifests identifying the resources.
    pub filenames: Vec<String>,
    /// `-R/--recursive` for directories in `-f`.
    pub recursive: bool,
    /// `-o/--output` (`PrintFlags`); `None` prints `<resource> scaled`.
    pub output: Option<String>,
}

/// One resource the builder yields: `info.Object` is the file's object for
/// `-f`, and is fetched lazily (`RetrieveLazy`) for name/selector targets.
struct Target {
    mapping: ResourceMapping,
    namespace: String,
    name: String,
    object: Option<Value>,
}

/// `ScaleOptions.Validate` (scale.go:155).
pub fn validate(a: &ScaleArgs) -> Result<()> {
    if a.replicas < 0 {
        bail!(
            "The --replicas=COUNT flag is required, and COUNT must be greater than or equal to 0"
        );
    }
    if a.current_replicas < -1 {
        bail!("The --current-replicas must specify an integer of -1 or greater");
    }
    Ok(())
}

/// `ScalePrecondition.validate` (pkg/scale/scale.go:111); the error text is
/// `PreconditionError.Error`.
pub fn check_precondition(
    size: i32,
    resource_version: &str,
    scale: &Value,
) -> std::result::Result<(), String> {
    let replicas = scale
        .pointer("/spec/replicas")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if size != -1 && replicas != i64::from(size) {
        return Err(format!("Expected replicas to be {size}, was {replicas}"));
    }
    let rv = scale
        .pointer("/metadata/resourceVersion")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !resource_version.is_empty() && rv != resource_version {
        return Err(format!(
            "Expected resource version to be {resource_version}, was {rv}"
        ));
    }
    Ok(())
}

fn scale_path(m: &ResourceMapping, ns: &str, name: &str) -> String {
    format!("{}/scale", crate::ops::build_path(m, Some(ns), Some(name)))
}

fn dry_run_query(a: &ScaleArgs) -> &'static str {
    if a.dry_run.as_deref() == Some("server") {
        "?dryRun=All"
    } else {
        ""
    }
}

/// `ScaleSimple`: one attempt. Returns after the PUT/PATCH.
async fn scale_simple(
    client: &ApiClient,
    a: &ScaleArgs,
    m: &ResourceMapping,
    ns: &str,
    name: &str,
) -> Result<()> {
    let path = format!("{}{}", scale_path(m, ns, name), dry_run_query(a));
    let preconditions = a.current_replicas != -1 || !a.resource_version.is_empty();
    if preconditions {
        let mut scale: Value = client
            .get(&scale_path(m, ns, name))
            .await
            .map_err(|e| match e {
                GetError::NotFound(s) => anyhow::Error::from(s),
                GetError::Other(e) => e,
            })?;
        check_precondition(a.current_replicas, &a.resource_version, &scale)
            .map_err(|e| anyhow!(e))?;
        scale["spec"]["replicas"] = json!(a.replicas);
        let _: Value = client.put(&path, &scale).await?;
        return Ok(());
    }
    let patch = json!({"spec": {"replicas": a.replicas}});
    let _: Value = client
        .patch(&path, &patch, "application/merge-patch+json")
        .await?;
    Ok(())
}

/// `genericScaler.Scale`: retry on update conflicts (1s / 5m), then optionally
/// wait for `status.replicas` to reach the new size (`WaitForScaleHasDesiredReplicas`).
async fn scale_one(
    client: &ApiClient,
    a: &ScaleArgs,
    m: &ResourceMapping,
    ns: &str,
    name: &str,
) -> Result<()> {
    let start = Instant::now();
    loop {
        match scale_simple(client, a, m, ns, name).await {
            Ok(()) => break,
            Err(e) if is_conflict(&e) && start.elapsed() < Duration::from_secs(300) => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => return Err(e),
        }
    }
    if !a.timeout.is_zero() && a.dry_run.is_none() {
        let start = Instant::now();
        loop {
            let s: Value = client
                .get(&scale_path(m, ns, name))
                .await
                .map_err(|e| match e {
                    GetError::NotFound(s) => anyhow::Error::from(s),
                    GetError::Other(e) => e,
                })?;
            let spec = s
                .pointer("/spec/replicas")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let status = s
                .pointer("/status/replicas")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            // scaleHasDesiredReplicas: someone else changed the target -> done.
            if spec != i64::from(a.replicas) || (spec == status && status == i64::from(a.replicas))
            {
                break;
            }
            if start.elapsed() >= a.timeout {
                bail!("timed out waiting for {name:?} to be synced");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    Ok(())
}

/// `FilenameParam` + `ResourceTypeOrNameArgs` + `LabelSelectorParam`: the
/// resources `kubectl scale` acts on.
async fn build_targets(
    client: &ApiClient,
    a: &ScaleArgs,
    mapper: &mut RestMapper,
) -> Result<(Vec<Target>, Vec<anyhow::Error>)> {
    let mut targets: Vec<Target> = Vec::new();
    // `ContinueOnError`: per-object failures are kept apart so the valid
    // targets are still processed (scale.go:RunScale `infos, infoErr`).
    let mut errs: Vec<anyhow::Error> = Vec::new();
    if !a.filenames.is_empty() {
        // builder.go:1069/1127.
        if !a.args.is_empty() {
            bail!("when paths, URLs, or stdin is provided as input, you may not specify a resource by arguments as well");
        }
        // builder.go:1158-1164: `LabelSelectorParam` filters the path visitor too.
        let selector = match a
            .selector
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(sel) => Some(
                kubernetes_rs_common::label_selector::LabelSelector::parse(sel)
                    .map_err(|e| anyhow!("the provided selector \"{sel}\" is not valid: {e}"))?,
            ),
            None => None,
        };
        for f in crate::commands::apply::collect_files(&a.filenames, a.recursive)? {
            for doc in crate::manifest::read_documents(&f)? {
                let doc: Value = serde_json::to_value(doc)?;
                if let Some(sel) = &selector {
                    if !sel.matches_resource(&doc) {
                        continue;
                    }
                }
                let resolved: Result<(ResourceMapping, String, String)> = async {
                    let kind = doc.get("kind").and_then(Value::as_str).unwrap_or("");
                    let api_version = doc.get("apiVersion").and_then(Value::as_str).unwrap_or("");
                    let (group, version) =
                        api_version.rsplit_once('/').unwrap_or(("", api_version));
                    let no_match =
                        || anyhow!("no matches for kind \"{kind}\" in version \"{api_version}\"");
                    let found = mapper
                        .all()
                        .iter()
                        .find(|m| m.kind == kind && m.group == group)
                        .ok_or_else(no_match)?;
                    // `RESTMapping(gk, version)`: the manifest's version must be
                    // served, and is the version the request uses.
                    let mut mapping = found.clone();
                    if mapping.version != version {
                        if !version_serves_kind(client, group, version, kind).await {
                            return Err(no_match());
                        }
                        mapping.version = version.to_string();
                    }
                    let name = doc
                        .pointer("/metadata/name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    if name.is_empty() {
                        bail!("resource name may not be empty");
                    }
                    let namespace = doc
                        .pointer("/metadata/namespace")
                        .and_then(Value::as_str)
                        .filter(|n| !n.is_empty())
                        .unwrap_or(&a.namespace)
                        .to_string();
                    Ok((mapping, name, namespace))
                }
                .await;
                let (mapping, name, namespace) = match resolved {
                    Ok(v) => v,
                    Err(e) => {
                        errs.push(e);
                        continue;
                    }
                };
                targets.push(Target {
                    mapping,
                    namespace,
                    name,
                    object: Some(doc),
                });
            }
        }
        return Ok((targets, errs));
    }
    let (first, rest) = a.args.split_first().ok_or_else(|| {
        anyhow!("You must provide one or more resources by argument or filename.")
    })?;
    let pairs: Vec<(String, Option<String>)> = if first.contains('/') {
        a.args
            .iter()
            .map(|x| {
                let (t, n) = crate::commands::get::parse_resource_slash(x);
                (t.to_string(), n.map(String::from))
            })
            .collect()
    } else if rest.is_empty() {
        first.split(',').map(|t| (t.to_string(), None)).collect()
    } else {
        rest.iter()
            .map(|n| (first.clone(), Some(n.clone())))
            .collect()
    };
    // builder.go:visitBySelector: a selector (or --all, which is the
    // everything-selector) cannot be combined with names or resource/name.
    if a.all || a.selector.as_deref().is_some_and(|s| !s.trim().is_empty()) {
        if first.contains('/') {
            bail!("selectors and the all flag cannot be used when passing resource/name arguments");
        }
        if pairs.iter().any(|(_, n)| n.is_some()) {
            bail!("name cannot be provided when a selector is specified");
        }
    }
    for (t, name) in pairs {
        let m = mapper
            .resolve_or_refresh(client, &t)
            .await
            .ok_or_else(|| anyhow!("the server doesn't have a resource type \"{t}\""))?;
        match name {
            Some(n) => targets.push(Target {
                mapping: m.clone(),
                namespace: a.namespace.clone(),
                name: n,
                object: None,
            }),
            None => {
                if !a.all && a.selector.is_none() {
                    bail!("resource(s) were provided, but no name was specified");
                }
                let q = label_selector_query(a.selector.as_deref());
                for it in list_value(client, m, Some(&a.namespace), false, &q).await? {
                    if let Some(n) = value_name(&it) {
                        targets.push(Target {
                            mapping: m.clone(),
                            namespace: value_namespace(&it).unwrap_or_else(|| a.namespace.clone()),
                            name: n,
                            object: Some(it),
                        });
                    }
                }
            }
        }
    }
    Ok((targets, errs))
}

/// Whether the server serves `kind` in `group/version` (discovery
/// `APIResourceList`), the check `RESTMapping(gk, version)` makes.
async fn version_serves_kind(client: &ApiClient, group: &str, version: &str, kind: &str) -> bool {
    let path = if group.is_empty() {
        format!("/api/{version}")
    } else {
        format!("/apis/{group}/{version}")
    };
    match client.get::<Value>(&path).await {
        Ok(list) => list
            .get("resources")
            .and_then(Value::as_array)
            .is_some_and(|rs| {
                rs.iter().any(|r| {
                    r.get("kind").and_then(Value::as_str) == Some(kind)
                        && !r
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .contains('/')
                })
            }),
        Err(_) => false,
    }
}

/// `RunScale`.
pub async fn execute(client: &ApiClient, a: &ScaleArgs) -> Result<()> {
    validate(a)?;
    // `PrintFlags.ToPrinter`: an unknown `-o` is an error before any work.
    // scale's `NewPrintFlags("scaled")` has only the JSON/YAML, name and
    // template printers, no human-readable one (print_flags.go:161-171).
    let format = match a.output.as_deref() {
        None | Some("") => None,
        Some(o) => {
            let f = crate::commands::get::OutputFormat::from_str(o)?;
            if matches!(
                f,
                crate::commands::get::OutputFormat::Table
                    | crate::commands::get::OutputFormat::Wide
                    | crate::commands::get::OutputFormat::CustomColumns(_)
                    | crate::commands::get::OutputFormat::CustomColumnsFile(_)
            ) {
                bail!(
                    "unable to match a printer suitable for the output format \"{o}\", allowed formats are: go-template,go-template-file,json,jsonpath,jsonpath-as-json,jsonpath-file,name,template,templatefile,yaml"
                );
            }
            Some(f)
        }
    };
    let mut mapper = RestMapper::from_server(client).await?;
    let (resolved, mut info_errs) = build_targets(client, a, &mut mapper).await?;
    // `Infos()` runs `RetrieveLazy` (builder.go:1191, requireObject): every
    // target not read from a file or a list is fetched, and a failure is an
    // accumulated `infoErr`, not an abort (`ContinueOnError`).
    let mut targets: Vec<Target> = Vec::with_capacity(resolved.len());
    for mut t in resolved {
        if t.object.is_none() {
            match client
                .get::<Value>(&build_path(&t.mapping, Some(&t.namespace), Some(&t.name)))
                .await
            {
                Ok(o) => t.object = Some(o),
                Err(GetError::NotFound(s)) => {
                    info_errs.push(anyhow::Error::from(s));
                    continue;
                }
                Err(GetError::Other(e)) => {
                    info_errs.push(e);
                    continue;
                }
            }
        }
        targets.push(t);
    }
    if !a.resource_version.is_empty() && targets.len() > 1 {
        bail!("cannot use --resource-version with multiple resources");
    }
    if targets.is_empty() {
        return Err(aggregate(info_errs).unwrap_or_else(|| anyhow!("no objects passed to scale")));
    }
    let suffix = match a.dry_run.as_deref() {
        Some("client") => " (dry run)",
        Some("server") => " (server dry run)",
        _ => "",
    };
    for t in &targets {
        let (m, ns, name) = (&t.mapping, &t.namespace, &t.name);
        // `DryRunClient`: print `info.Object` and do not scale.
        if a.dry_run.as_deref() != Some("client") {
            scale_one(client, a, m, ns, name).await?;
        }
        match (&format, &t.object) {
            (Some(f), Some(obj)) => crate::commands::get::format_output(obj, f)?,
            _ => println!("{} scaled{suffix}", resource_label(m, name)),
        }
    }
    // `return infoErr`.
    match aggregate(info_errs) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// `utilerrors.NewAggregate`: one error is itself, several render as `[a, b]`.
fn aggregate(mut errs: Vec<anyhow::Error>) -> Option<anyhow::Error> {
    match errs.len() {
        0 => None,
        1 => errs.pop(),
        _ => Some(anyhow!(
            "[{}]",
            errs.iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}
