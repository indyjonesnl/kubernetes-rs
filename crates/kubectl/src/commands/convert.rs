//! `kubectl convert` (the `kubectl-convert` plugin binary).
//!
//! Port of `ConvertOptions.RunConvert`, `asVersionedObject(s)` and the version
//! selection of `pkg/kubectl/cmd/convert/convert.go`. Upstream converts via the
//! legacy scheme's conversion functions; the Rust tree has no scheme-wide
//! conversion machinery, so this slice supports the conversions that exist as
//! explicit functions: identity (object already at the target version) and
//! `autoscaling/v1` <-> `autoscaling/v2` `HorizontalPodAutoscaler` for the CPU
//! utilization target. Anything else fails like an unregistered kind rather
//! than being passed through unconverted.

use anyhow::{bail, Result};
use serde_json::{json, Value};

/// `schema.ParseGroupVersion`: `"v1"` is core, `"apps/v1"` has a group.
pub fn parse_group_version(gv: &str) -> Result<(String, String)> {
    match gv.split('/').collect::<Vec<_>>().as_slice() {
        [v] if !v.is_empty() => Ok((String::new(), (*v).to_string())),
        [g, v] if !g.is_empty() && !v.is_empty() => Ok(((*g).to_string(), (*v).to_string())),
        _ => bail!("unexpected GroupVersion string: {gv}"),
    }
}

fn not_registered(kind: &str, gv: &str) -> anyhow::Error {
    // runtime.NewNotRegisteredErrForKind(scheme.name, gvk)
    anyhow::anyhow!("no kind {kind:?} is registered for version {gv:?} in scheme \"k8s.io/kubernetes/pkg/api/legacyscheme/scheme.go:30\"")
}

/// Convert one object to `target` (`group/version`).
pub fn convert_object(obj: &Value, target: &str) -> Result<Value> {
    let (api_version, kind) = (
        obj.get("apiVersion")
            .and_then(|v| v.as_str())
            .unwrap_or_default(),
        obj.get("kind").and_then(|v| v.as_str()).unwrap_or_default(),
    );
    if kind.is_empty() {
        bail!("Object 'Kind' is missing in '{obj}'");
    }
    if api_version == target {
        return Ok(obj.clone());
    }
    match (kind, api_version, target) {
        ("HorizontalPodAutoscaler", "autoscaling/v1", "autoscaling/v2") => hpa_v1_to_v2(obj),
        ("HorizontalPodAutoscaler", "autoscaling/v2", "autoscaling/v1") => hpa_v2_to_v1(obj),
        _ => Err(not_registered(kind, target)),
    }
}

fn hpa_v1_to_v2(obj: &Value) -> Result<Value> {
    let mut out = obj.clone();
    out["apiVersion"] = json!("autoscaling/v2");
    if let Some(spec) = out.get_mut("spec").and_then(|s| s.as_object_mut()) {
        if let Some(cpu) = spec.remove("targetCPUUtilizationPercentage") {
            spec.insert(
                "metrics".into(),
                json!([{"type": "Resource", "resource": {"name": "cpu",
                    "target": {"type": "Utilization", "averageUtilization": cpu}}}]),
            );
        }
    }
    if let Some(status) = out.get_mut("status").and_then(|s| s.as_object_mut()) {
        if let Some(cur) = status.remove("currentCPUUtilizationPercentage") {
            status.insert(
                "currentMetrics".into(),
                json!([{"type": "Resource", "resource": {"name": "cpu",
                    "current": {"averageUtilization": cur}}}]),
            );
        }
    }
    Ok(out)
}

fn hpa_v2_to_v1(obj: &Value) -> Result<Value> {
    let mut out = obj.clone();
    out["apiVersion"] = json!("autoscaling/v1");
    if let Some(spec) = out.get_mut("spec").and_then(|s| s.as_object_mut()) {
        if let Some(Value::Array(metrics)) = spec.remove("metrics") {
            for m in &metrics {
                let is_cpu_util = m.get("type").and_then(|t| t.as_str()) == Some("Resource")
                    && m.pointer("/resource/name").and_then(|n| n.as_str()) == Some("cpu")
                    && m.pointer("/resource/target/type").and_then(|t| t.as_str())
                        == Some("Utilization");
                if !is_cpu_util {
                    // v1 can only carry the metrics in an alpha annotation.
                    bail!("cannot convert HorizontalPodAutoscaler metrics other than cpu utilization to autoscaling/v1");
                }
                if let Some(v) = m.pointer("/resource/target/averageUtilization") {
                    spec.insert("targetCPUUtilizationPercentage".into(), v.clone());
                }
            }
        }
        spec.remove("behavior");
    }
    if let Some(status) = out.get_mut("status").and_then(|s| s.as_object_mut()) {
        if let Some(Value::Array(cur)) = status.remove("currentMetrics") {
            if let Some(v) = cur
                .iter()
                .find_map(|m| m.pointer("/resource/current/averageUtilization"))
            {
                status.insert("currentCPUUtilizationPercentage".into(), v.clone());
            }
        }
    }
    Ok(out)
}

/// `asVersionedObject`: a single object stays one object unless `force_list`
/// (several inputs or a list-shaped input); otherwise a `v1` `List`.
/// `output_version` empty means "latest", which for the supported kinds is the
/// object's own version.
pub fn convert_all(objs: &[Value], output_version: &str, force_list: bool) -> Result<Value> {
    if objs.is_empty() {
        bail!("no objects passed to convert");
    }
    if !output_version.is_empty() {
        parse_group_version(output_version)?;
    }
    let mut converted = Vec::new();
    for o in objs {
        converted.push(if output_version.is_empty() {
            o.clone()
        } else {
            convert_object(o, output_version)?
        });
    }
    if converted.len() == 1 && !force_list {
        return Ok(converted.remove(0));
    }
    Ok(json!({"apiVersion": "v1", "kind": "List", "items": converted}))
}
