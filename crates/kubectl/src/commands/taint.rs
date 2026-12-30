//! `kubectl taint` (`staging/src/k8s.io/kubectl/pkg/cmd/taint/{taint,utils}.go`,
//! release-1.35).

use super::create_common::get_validation_directive;
use super::explain::split_and_parse_resource_request;
use super::pair_command::{infos, PairArgs};
use super::patch::{print_object, printer};
use crate::discovery::RestMapper;
use crate::resource_builder::aggregate;
use anyhow::{anyhow, bail, Result};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::patch::PatchSchema;
use kubernetes_rs_validation_base::metav1::{is_qualified_name, is_valid_label_value};
use serde_json::{json, Value};
use std::io::Write;

/// `corev1.Taint` as given on the command line.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Taint {
    pub key: String,
    pub value: String,
    pub effect: String,
}

/// `Taint.ToString`.
impl std::fmt::Display for Taint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Taint { key, value, effect } = self;
        match (value.is_empty(), effect.is_empty()) {
            (true, true) => write!(f, "{key}"),
            (true, false) => write!(f, "{key}:{effect}"),
            (false, true) => write!(f, "{key}={value}:"),
            (false, false) => write!(f, "{key}={value}:{effect}"),
        }
    }
}

/// `parseTaint`: `<key>=<value>:<effect>`, `<key>:<effect>` or `<key>`.
fn parse_taint(spec: &str) -> Result<Taint> {
    let mut taint = Taint::default();
    let parts: Vec<&str> = spec.split(':').collect();
    match parts.as_slice() {
        [key] => taint.key = key.to_string(),
        [key_value, effect] => {
            if !["NoSchedule", "PreferNoSchedule", "NoExecute"].contains(effect) {
                bail!("invalid taint effect: {effect}, unsupported taint effect");
            }
            taint.effect = effect.to_string();
            let kv: Vec<&str> = key_value.split('=').collect();
            if kv.len() > 2 {
                bail!("invalid taint spec: {spec}");
            }
            taint.key = kv[0].to_string();
            if let Some(value) = kv.get(1) {
                let errs = is_valid_label_value(value);
                if !errs.is_empty() {
                    bail!("invalid taint spec: {spec}, {}", errs.join("; "));
                }
                taint.value = value.to_string();
            }
        }
        _ => bail!("invalid taint spec: {spec}"),
    }
    let errs = is_qualified_name(&taint.key);
    if !errs.is_empty() {
        bail!("invalid taint spec: {spec}, {}", errs.join("; "));
    }
    Ok(taint)
}

/// `parseTaints`: the taints to add and the ones to remove.
pub fn parse_taints(specs: &[String]) -> Result<(Vec<Taint>, Vec<Taint>)> {
    let (mut add, mut remove): (Vec<Taint>, Vec<Taint>) = Default::default();
    for spec in specs {
        if let Some(spec) = spec.strip_suffix('-') {
            let mut taint = parse_taint(spec)?;
            taint.value.clear();
            remove.push(taint);
        } else {
            let taint = parse_taint(spec)?;
            if taint.effect.is_empty() {
                bail!("invalid taint spec: {spec}");
            }
            if add
                .iter()
                .any(|t| t.key == taint.key && t.effect == taint.effect)
            {
                bail!("duplicated taints with the same key and effect: {taint}");
            }
            add.push(taint);
        }
    }
    Ok((add, remove))
}

fn field<'a>(taint: &'a Value, name: &str) -> &'a str {
    taint.get(name).and_then(Value::as_str).unwrap_or("")
}

/// `Taint.MatchTaint`: same key and effect.
fn matches(a: &Value, b: &Value) -> bool {
    field(a, "key") == field(b, "key") && field(a, "effect") == field(b, "effect")
}

/// `reorganizeTaints`: the node's new taints and the printer's operation.
pub fn reorganize_taints(
    old: &[Value],
    overwrite: bool,
    add: &[Taint],
    remove: &[Taint],
) -> Result<(&'static str, Vec<Value>)> {
    let mut new: Vec<Value> = add
        .iter()
        .map(|t| {
            let mut v = json!({"key": t.key, "effect": t.effect});
            if !t.value.is_empty() {
                v["value"] = t.value.clone().into();
            }
            v
        })
        .collect();
    // `addTaints`: keep the old ones that are not replaced.
    for old_taint in old {
        if !new.iter().any(|t| matches(t, old_taint)) {
            new.push(old_taint.clone());
        }
    }
    let added = old.len() != new.len();
    // `deleteTaints`: upstream reports whether the last removal matched.
    let mut deleted = false;
    let mut errors = Vec::new();
    for taint in remove {
        let before = new.len();
        new.retain(|t| {
            field(t, "key") != taint.key
                || (!taint.effect.is_empty() && field(t, "effect") != taint.effect)
        });
        deleted = new.len() != before;
        if !deleted {
            errors.push(anyhow!("taint \"{taint}\" not found"));
        }
    }
    if let Some(e) = aggregate(errors) {
        return Err(e);
    }
    let operation = if (added && deleted) || overwrite {
        "modified"
    } else if added {
        "tainted"
    } else {
        "untainted"
    };
    Ok((operation, new))
}

/// `TaintOptions`.
#[derive(Debug, Clone, Default)]
pub struct TaintArgs {
    /// `TYPE [NAME...] TAINT...`.
    pub args: Vec<String>,
    pub selector: Option<String>,
    pub all: bool,
    pub overwrite: bool,
    /// `none`, `client` or `server`.
    pub dry_run: String,
    pub output: Option<String>,
    pub field_manager: String,
    /// `--validate`.
    pub validate: String,
    pub show_managed_fields: bool,
}

/// `TaintOptions.updateTaints`: the changed node and the operation.
fn update_taints(
    a: &TaintArgs,
    node: &Value,
    add: &[Taint],
    remove: &[Taint],
) -> Result<(&'static str, Value)> {
    let old = node
        .pointer("/spec/taints")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !a.overwrite {
        // `checkIfTaintsAlreadyExists`
        let existing: Vec<&str> = add
            .iter()
            .filter(|t| {
                old.iter()
                    .any(|o| field(o, "key") == t.key && field(o, "effect") == t.effect)
            })
            .map(|t| t.key.as_str())
            .collect();
        if !existing.is_empty() {
            bail!(
                "node {} already has {} taint(s) with same effect(s) and --overwrite is false",
                node.pointer("/metadata/name")
                    .and_then(Value::as_str)
                    .unwrap_or(""),
                existing.join(",")
            );
        }
    }
    let (operation, taints) = reorganize_taints(&old, a.overwrite, add, remove)?;
    let mut new = node.clone();
    if !new["spec"].is_object() {
        new["spec"] = json!({});
    }
    if let Some(spec) = new["spec"].as_object_mut() {
        if taints.is_empty() {
            spec.remove("taints");
        } else {
            spec.insert("taints".into(), taints.into());
        }
    }
    Ok((operation, new))
}

/// `TaintOptions.Validate`: the first argument must name the `Node` kind, as
/// `explain.SplitAndParseResourceRequest` and `Mapper.KindFor` resolve it.
async fn validate_resource_type(client: &ApiClient, resource_type: &str) -> Result<()> {
    let mut mapper = RestMapper::from_server(client).await?;
    let found = mapper
        .retry_on_miss(client, |m| {
            split_and_parse_resource_request(resource_type, m).ok()
        })
        .await;
    let (gvr, _) = match found {
        Some(found) => found,
        None => split_and_parse_resource_request(resource_type, &mapper)?,
    };
    let is_node = mapper
        .resources_for(&gvr.resource)
        .iter()
        .any(|m| m.group == gvr.group && m.version == gvr.version && m.kind == "Node");
    if !is_node {
        bail!("invalid resource type {resource_type}, only node types are supported");
    }
    Ok(())
}

/// The builder decodes with kubectl's typed scheme (`taint.go` `Complete`,
/// `WithScheme(scheme.Scheme, ...)`), then `updateTaints` asserts
/// `obj.(*v1.Node)`: a `RESOURCE/NAME` argument can fetch something else. A
/// kind the scheme lacks fails to decode; its groups are those of
/// `k8s.io/client-go/kubernetes/scheme`, without apiextensions and
/// apiregistration (`kubectl/pkg/scheme/install.go`).
fn expect_node(object: &Value) -> Result<()> {
    let get = |name: &str| object.get(name).and_then(Value::as_str).unwrap_or("");
    let (kind, api_version) = (get("kind"), get("apiVersion"));
    if (api_version, kind) == ("v1", "Node") {
        return Ok(());
    }
    let (group, version) = api_version.split_once('/').unwrap_or(("", api_version));
    let typed = !matches!(group, "apiextensions.k8s.io" | "apiregistration.k8s.io")
        && PatchSchema::for_object(object).is_some();
    if !typed {
        // `runtime.NewNotRegisteredErrForKind`.
        bail!("no kind {kind:?} is registered for version {api_version:?} in scheme \"k8s.io/kubectl/pkg/scheme/scheme.go:28\"");
    }
    bail!("unexpected type *{version}.{kind}, expected Node")
}

/// `TaintOptions.Complete`, `Validate` and `RunTaint`.
pub async fn execute(
    client: &ApiClient,
    namespace: &str,
    a: &TaintArgs,
    out: &mut dyn Write,
) -> Result<()> {
    let format = printer(a.output.as_deref())?.map(super::get::OutputFormat::typed);
    let validation = get_validation_directive(&a.validate)?;

    let is_taint = |s: &str| s.contains('=') || s.contains(':') || s.ends_with('-');
    let split = a.args.iter().position(|s| is_taint(s));
    let (resources, specs) = a.args.split_at(split.unwrap_or(a.args.len()));
    if let Some(resource) = specs.iter().find(|s| !is_taint(s)) {
        bail!("all resources must be specified before taint changes: {resource}");
    }
    let Some(kind) = resources.first() else {
        bail!("one or more resources must be specified as <resource> <name>");
    };
    if specs.is_empty() {
        bail!("at least one taint update is required");
    }
    let (add, remove) = parse_taints(specs)?;

    validate_resource_type(client, &kind.to_lowercase()).await?;
    let conflicts: Vec<String> = add
        .iter()
        .flat_map(|new| {
            remove
                .iter()
                .filter(|r| r.key == new.key && (r.effect.is_empty() || r.effect == new.effect))
        })
        .map(|r| format!("{}={}", r.key, r.effect))
        .collect();
    if !conflicts.is_empty() {
        bail!(
            "can not both modify and remove the following taint(s) in the same command: {}",
            conflicts.join(", ")
        );
    }
    let selector = a.selector.as_deref().filter(|s| !s.is_empty());
    if a.all && selector.is_some() {
        bail!("setting 'all' parameter with a non empty selector is prohibited");
    }
    let every = a.all || selector.is_some();
    if !every && resources.len() < 2 {
        bail!("at least one resource name must be specified since 'all' parameter is not set");
    }

    // With --all or a selector the names are not used.
    // `ResourceNames("node", resources[1:]...)`: a name may be `RESOURCE/NAME`.
    let builder_args = if every {
        vec!["nodes".to_string()]
    } else {
        resources[1..]
            .iter()
            .map(|n| match n.contains('/') {
                true => n.clone(),
                false => format!("node/{n}"),
            })
            .collect()
    };
    let pair = PairArgs {
        args: builder_args.clone(),
        namespace: namespace.to_string(),
        selector: selector.map(str::to_string),
        all: a.all,
        ..Default::default()
    };
    let found = infos(client, &pair, &builder_args).await?;
    let mut errors = found.errors;
    for info in found.infos {
        let result: Result<()> = async {
            expect_node(&info.object)?;
            let (operation, new) = update_taints(a, &info.object, &add, &remove)?;
            let printed = if a.dry_run == "client" {
                new
            } else {
                // Taints are an atomic list, so the strategic merge patch is
                // the merge patch of `spec.taints`.
                let patch = match new.pointer("/spec/taints") {
                    Some(t) if info.object.pointer("/spec/taints") != Some(t) => {
                        json!({"spec": {"taints": t}})
                    }
                    None if info.object.pointer("/spec/taints").is_some() => {
                        json!({"spec": {"taints": null}})
                    }
                    _ => json!({}),
                };
                let path = info.path.as_deref().unwrap_or_default();
                let mut url =
                    super::label::patch_url(path, a.dry_run == "server", &a.field_manager);
                if !validation.is_empty() {
                    url.push(if url.contains('?') { '&' } else { '?' });
                    url.push_str(&format!("fieldValidation={validation}"));
                }
                client
                    .patch::<_, Value>(&url, &patch, "application/strategic-merge-patch+json")
                    .await?
            };
            print_object(
                out,
                format.as_ref(),
                printed,
                operation,
                &a.dry_run,
                a.show_managed_fields,
            )
        }
        .await;
        errors.extend(result.err());
    }
    aggregate(errors).map_or(Ok(()), Err)
}
