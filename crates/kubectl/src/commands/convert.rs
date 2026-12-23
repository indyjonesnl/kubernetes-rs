//! `kubectl convert` (the `kubectl-convert` plugin binary).
//!
//! Port of `ConvertOptions.RunConvert`, `asVersionedObject(s)` and `tryConvert`
//! of `pkg/kubectl/cmd/convert/convert.go` (release-1.35).
//!
//! Reduction: upstream converts through `legacyscheme.Scheme` (every group's
//! conversion functions, via the internal version). The Rust tree has no
//! scheme-wide conversion machinery, so [`Scheme::legacy`] supplies the
//! registered kinds and the version priority
//! (`PrioritizedVersionsForGroup`, from each `pkg/apis/<group>/install`),
//! and the per-kind conversion functions that exist are `autoscaling/v1` <->
//! `autoscaling/v2` `HorizontalPodAutoscaler`
//! ([`kubernetes_rs_common::resources::autoscaling_v1`], a port of
//! `pkg/apis/autoscaling/v1/conversion.go`). A conversion between two
//! registered versions that has no function yet fails with
//! [`ConvertError::Unsupported`] instead of emitting an unconverted object.

use anyhow::{bail, Result};
use kubernetes_rs_common::resource_encoding::{GroupVersion, Scheme};
use kubernetes_rs_common::resources::autoscaling_v1::{hpa_v1_to_v2, hpa_v2_to_v1};
use serde_json::{json, Value};
use std::io::Write;

/// `schema.ParseGroupVersion`: `"v1"` is core, `"apps/v1"` has a group.
pub fn parse_group_version(gv: &str) -> Result<GroupVersion> {
    match gv.split('/').collect::<Vec<_>>().as_slice() {
        [v] if !v.is_empty() => Ok(GroupVersion::new("", v)),
        [g, v] if !g.is_empty() && !v.is_empty() => Ok(GroupVersion::new(g, v)),
        _ => bail!("unexpected GroupVersion string: {gv}"),
    }
}

fn gv_string(gv: &GroupVersion) -> String {
    if gv.group.is_empty() {
        gv.version.clone()
    } else {
        format!("{}/{}", gv.group, gv.version)
    }
}

/// Errors of `Scheme.ConvertToVersion`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConvertError {
    /// `runtime.IsNotRegisteredError`: `convert.go` warns and continues.
    NotRegistered(String),
    /// Both versions are registered but the Rust tree has no conversion
    /// function between them yet. Fatal, like any non-not-registered error.
    Unsupported(String),
}

impl std::fmt::Display for ConvertError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConvertError::NotRegistered(m) | ConvertError::Unsupported(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ConvertError {}

/// `runtime.NewNotRegisteredErrForKind(scheme.name, gvk)`.
fn not_registered(kind: &str, gv: &GroupVersion) -> ConvertError {
    ConvertError::NotRegistered(format!(
        "no kind {kind:?} is registered for version {:?} in scheme \"k8s.io/kubernetes/pkg/api/legacyscheme/scheme.go:30\"",
        gv_string(gv)
    ))
}

fn gvk_of(obj: &Value) -> Result<(GroupVersion, String)> {
    let api_version = obj
        .get("apiVersion")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let kind = obj.get("kind").and_then(|v| v.as_str()).unwrap_or_default();
    if kind.is_empty() {
        bail!("Object 'Kind' is missing in '{obj}'");
    }
    let gv = if api_version.is_empty() {
        GroupVersion::default()
    } else {
        parse_group_version(api_version)?
    };
    Ok((gv, kind.to_string()))
}

/// `Scheme.ConvertToVersion(obj, target)` for one object.
pub fn convert_to_version(
    scheme: &Scheme,
    obj: &Value,
    target: &GroupVersion,
) -> Result<Value, ConvertError> {
    let (src, kind) = gvk_of(obj).map_err(|e| ConvertError::Unsupported(e.to_string()))?;
    if !scheme.recognizes(&src.group, &src.version, &kind) {
        return Err(not_registered(&kind, &src));
    }
    // `target.KindForGroupVersionKinds`: the kind must exist in the target.
    if !scheme.recognizes(&target.group, &target.version, &kind) {
        return Err(not_registered(&kind, target));
    }
    if &src == target {
        return Ok(obj.clone());
    }
    let mut out = match (
        kind.as_str(),
        gv_string(&src).as_str(),
        gv_string(target).as_str(),
    ) {
        // pkg/apis/autoscaling/v1/conversion.go:280 and :375
        ("HorizontalPodAutoscaler", "autoscaling/v1", "autoscaling/v2") => hpa_v1_to_v2(obj),
        ("HorizontalPodAutoscaler", "autoscaling/v2", "autoscaling/v1") => hpa_v2_to_v1(obj),
        _ => {
            return Err(ConvertError::Unsupported(format!(
                "converting {kind} from {} to {} is not implemented",
                gv_string(&src),
                gv_string(target)
            )))
        }
    };
    out["apiVersion"] = json!(gv_string(target));
    Ok(out)
}

/// `tryConvert` (convert.go:281-300): candidates are tried in order, the first
/// success wins, and the last error is returned when none does. Upstream
/// converts from the internal version (`RunConvert` uses
/// `WithScheme(scheme.Scheme)`, convert.go:143; "this function assumes the
/// object is in internal version", :283), so an object at an older registered
/// version really becomes the newest candidate. Here the object is versioned
/// JSON, so a registered candidate we have no conversion function for
/// ([`ConvertError::Unsupported`]) is an explicit error: falling through to a
/// later candidate (the object's own version) would report success for an
/// unconverted object. Candidates where the kind is not registered
/// ([`ConvertError::NotRegistered`]) are skipped, as upstream, and the
/// object's own version succeeds as identity only when it is reached first.
/// An empty list yields `Ok(None)` (Go returns `nil, nil`).
fn try_convert(
    scheme: &Scheme,
    obj: &Value,
    versions: &[GroupVersion],
) -> Result<Option<Value>, ConvertError> {
    let mut last = None;
    for v in versions {
        match convert_to_version(scheme, obj, v) {
            Ok(o) => return Ok(Some(o)),
            Err(e @ ConvertError::Unsupported(_)) => return Err(e),
            Err(e) => last = Some(e),
        }
    }
    last.map_or(Ok(None), Err)
}

/// Convert one object to `target` (`group/version`) in the legacy scheme.
pub fn convert_object(obj: &Value, target: &str) -> Result<Value, ConvertError> {
    let gv = parse_group_version(target).map_err(|e| ConvertError::Unsupported(e.to_string()))?;
    convert_to_version(&Scheme::legacy(), obj, &gv)
}

/// `FlattenListVisitor` (cli-runtime visitor.go:406-480): a list object
/// (`meta.IsListType`) is replaced by its items, recursively. Items of a typed
/// list (`PodList`) carry no `kind`; the object typer gives them the list's
/// version and the list kind minus `List`.
pub fn flatten(objs: Vec<Value>) -> Vec<Value> {
    flatten_with(&Scheme::legacy(), objs)
}

fn flatten_with(scheme: &Scheme, objs: Vec<Value>) -> Vec<Value> {
    let mut out = Vec::new();
    for obj in objs {
        let list_kind = obj.get("kind").and_then(|k| k.as_str()).map(str::to_owned);
        let items = match obj.get("items") {
            Some(Value::Array(items)) => Some(items.clone()),
            // A registered list type is a list through its `Items` field,
            // so `null` or absent items is an empty list.
            None | Some(Value::Null) if is_typed_list(scheme, &obj) => Some(Vec::new()),
            _ => None,
        };
        match (list_kind, items) {
            (Some(lk), Some(items)) if lk.ends_with("List") => {
                let item_kind = lk.strip_suffix("List").filter(|k| !k.is_empty());
                let api_version = obj.get("apiVersion").cloned();
                let mut flat = Vec::new();
                for mut item in items {
                    if let (Some(m), Some(k)) = (item.as_object_mut(), item_kind) {
                        if !m.contains_key("kind") {
                            m.insert("kind".into(), json!(k));
                            if let Some(av) = &api_version {
                                m.entry("apiVersion").or_insert(av.clone());
                            }
                        }
                    }
                    flat.push(item);
                }
                out.extend(flatten_with(scheme, flat));
            }
            _ => out.push(obj),
        }
    }
    out
}

/// Whether `obj` is the core `List` or the list of a kind the scheme knows.
fn is_typed_list(scheme: &Scheme, obj: &Value) -> bool {
    let Ok((gv, kind)) = gvk_of(obj) else {
        return false;
    };
    match kind.strip_suffix("List") {
        Some("") => gv.group.is_empty() && gv.version == "v1",
        Some(item) => scheme.recognizes(&gv.group, &gv.version, item),
        None => false,
    }
}

/// `asVersionedObjects` (convert.go:234-280). Not-registered conversion
/// errors are written to `err_out` and skipped; other errors abort.
fn as_versioned_objects(
    scheme: &Scheme,
    objs: &[Value],
    specified: Option<&GroupVersion>,
    err_out: &mut dyn Write,
) -> Result<Vec<Value>> {
    let mut objects = Vec::new();
    for obj in objs {
        let (gvk_gv, kind) = gvk_of(obj)?;
        let registered = scheme.recognizes(&gvk_gv.group, &gvk_gv.version, &kind);
        let targets: Vec<GroupVersion> = match specified {
            Some(sv) => {
                if !registered {
                    // Not part of the scheme: encoded as runtime.Unknown (its
                    // raw JSON), i.e. passed through unchanged (:157-166).
                    objects.push(obj.clone());
                    continue;
                }
                vec![sv.clone()]
            }
            // PrioritizedVersionsForGroup for each gvk of the object (:168-173).
            None if registered => scheme.prioritized_versions_for_group(&gvk_gv.group),
            None => Vec::new(),
        };
        match try_convert(scheme, obj, &targets) {
            // `tryConvert` with no versions returns a nil object; nothing to print.
            Ok(None) => {}
            Ok(Some(o)) => objects.push(o),
            Err(ConvertError::NotRegistered(m)) => writeln!(err_out, "{m}")?,
            Err(e) => bail!("{e}"),
        }
    }
    Ok(objects)
}

/// `asVersionedObject` (convert.go:108-138): a single object stays one object
/// unless `force_list`; otherwise a `v1` `List`.
pub fn convert_all(
    objs: &[Value],
    output_version: &str,
    force_list: bool,
    err_out: &mut dyn Write,
) -> Result<Value> {
    // convert.go:171-173, before the output version is parsed.
    if objs.is_empty() {
        bail!("no objects passed to convert");
    }
    let specified = if output_version.is_empty() {
        None
    } else {
        Some(parse_group_version(output_version)?)
    };
    let scheme = Scheme::legacy();
    let mut objects = as_versioned_objects(&scheme, objs, specified.as_ref(), err_out)?;
    if objects.len() == 1 && !force_list {
        return Ok(objects.remove(0));
    }
    // tryConvert(List, [specified, v1]): List only exists in core v1, so the
    // specified version is tried first and falls through to v1.
    Ok(json!({"apiVersion": "v1", "kind": "List", "items": objects}))
}
