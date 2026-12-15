//! How the OpenAPI documents of CRDs are assembled and merged.
//!
//! Port of apiextensions-apiserver:
//! - `pkg/controller/openapi/builder/merge.go` (`MergeSpecs`, `mergeSpec`,
//!   `MergeSpecsV3`, `mergeSpecV3`);
//! - `pkg/controller/openapi/controller.go` (`createSpecCache`'s
//!   `mergedVersionSpec`, `updateSpecLocked`): the OpenAPI v2 document is the
//!   static spec merged with every CRD's served-version specs, defaults pruned;
//! - `pkg/controller/openapiv3/controller.go` (`buildV3Spec`, `updateCRDSpec`,
//!   `updateGroupVersion`): one v3 document per group version, the merge of its
//!   CRDs' specs.
//!
//! The per-version documents come from
//! [`kubernetes_rs_common::crd_openapi_spec`] (`builder.go`).
//!
//! Oracle for the builder: `conformance/oracle/crdopenapi`.

use std::collections::BTreeMap;

use kubernetes_rs_common::crd_openapi::Options;
use kubernetes_rs_common::crd_openapi_spec::{build_openapi_v2, build_openapi_v3};
use serde_json::{json, Map, Value};

use crate::kube_openapi::{
    merge_specs_ignore_path_conflict_renaming_definitions_and_parameters, prune_defaults,
};

const METADATA_GV: &str = "io.k8s.apimachinery.pkg.apis.meta.v1";
const AUTOSCALING_GV: &str = "io.k8s.api.autoscaling.v1";

/// `IsCRDConditionTrue(crd, Established)`: both controllers only publish
/// established CRDs.
pub fn is_established(crd: &Value) -> bool {
    crd.pointer("/status/conditions")
        .and_then(Value::as_array)
        .is_some_and(|cs| {
            cs.iter().any(|c| {
                c.get("type").and_then(Value::as_str) == Some("Established")
                    && c.get("status").and_then(Value::as_str) == Some("True")
            })
        })
}

/// The served versions of a CRD.
fn served_versions(crd: &Value) -> impl Iterator<Item = &str> {
    crd.pointer("/spec/versions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|v| v.get("served").and_then(Value::as_bool).unwrap_or(false))
        .filter_map(|v| v.get("name").and_then(Value::as_str))
}

fn options(v2: bool) -> Options {
    Options {
        v2,
        // utilfeature.DefaultFeatureGate.Enabled(CustomResourceFieldSelectors): GA, on.
        include_selectable_fields: true,
        ..Default::default()
    }
}

/// `MergeSpecs`: aggregates all OpenAPI specs, reusing the metadata of the
/// first, static spec as the basis. The static spec has the highest priority:
/// its paths and definitions are not overlapped by user-defined CRDs. None of
/// the input is mutated.
pub fn merge_specs(static_spec: &Value, crd_specs: &[Value]) -> Result<Value, String> {
    let mut to_return = static_spec.clone();
    let mut crd_spec = json!({});
    for s in crd_specs {
        // merge specs without checking conflicts, since the naming controller
        // prevents conflicts between user-defined CRDs
        merge_spec(&mut crd_spec, s);
    }
    // The static spec has the highest priority. Resolve conflicts to prevent
    // user-defined CRDs potentially overlapping the built-in apiextensions API.
    merge_specs_ignore_path_conflict_renaming_definitions_and_parameters(
        &mut to_return,
        &crd_spec,
    )?;
    Ok(to_return)
}

/// `mergeSpec`: copies paths, parameters and definitions from `source` to
/// `dest`; conflicts do not matter.
fn merge_spec(dest: &mut Value, source: &Value) {
    if source.get("paths").is_none_or(Value::is_null) {
        return;
    }
    if dest.get("paths").is_none_or(Value::is_null) {
        dest["paths"] = json!({});
    }
    for field in ["definitions", "parameters", "paths"] {
        let Some(src) = source.get(field).and_then(Value::as_object) else {
            continue;
        };
        if src.is_empty() && field != "paths" {
            continue;
        }
        let d = dest
            .as_object_mut()
            .expect("object")
            .entry(field)
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(d) = d.as_object_mut() {
            for (k, v) in src {
                d.insert(k.clone(), v.clone());
            }
        }
    }
}

/// `MergeSpecsV3`: merges the OpenAPI v3 specs of CRDs. Conflicts in the
/// meta.v1 or autoscaling.v1 group versions are skipped, as all CRDs reference
/// those types; other conflicts are an error.
pub fn merge_specs_v3(specs: &[Value]) -> Result<Value, String> {
    let mut out = Map::new();
    if let Some(first) = specs.first() {
        for k in ["openapi", "info"] {
            if let Some(v) = first.get(k) {
                out.insert(k.into(), v.clone());
            }
        }
    }
    let mut paths: Option<Map<String, Value>> = None;
    let mut schemas: Option<Map<String, Value>> = None;
    for source in specs {
        // mergeSpecV3
        if source.get("paths").is_none_or(Value::is_null) {
            continue;
        }
        let dest_paths = paths.get_or_insert_with(Map::new);
        if let Some(src) = source
            .pointer("/components/schemas")
            .and_then(Value::as_object)
        {
            for (k, v) in src {
                let dest = schemas.get_or_insert_with(Map::new);
                if dest.contains_key(k) {
                    if k.starts_with(METADATA_GV) || k.starts_with(AUTOSCALING_GV) {
                        continue;
                    }
                    return Err(format!("OpenAPI V3 merge schema conflict on {k}"));
                }
                dest.insert(k.clone(), v.clone());
            }
        }
        if let Some(src) = source.get("paths").and_then(Value::as_object) {
            for (k, v) in src {
                dest_paths.insert(k.clone(), v.clone());
            }
        }
    }
    if let Some(p) = paths {
        out.insert("paths".into(), Value::Object(p));
    }
    if let Some(s) = schemas {
        out.insert("components".into(), json!({ "schemas": s }));
    }
    Ok(Value::Object(out))
}

/// `createSpecCache`'s `mergedVersionSpec`: the v2 specs of every served
/// version of the CRD, merged.
fn merged_version_spec(crd: &Value) -> Result<Value, String> {
    let mut merged = json!({});
    for version in served_versions(crd) {
        let mut s = build_openapi_v2(crd, version, &options(true))?;
        // Defaults must be pruned here for CRDs to cleanly merge with the
        // static spec that already has defaults pruned.
        prune_defaults(&mut s["definitions"]);
        merged = merge_specs(&merged, &[s])?;
    }
    Ok(merged)
}

/// The OpenAPI v2 document: `static_spec` merged with the spec of every CRD
/// given, which the caller restricts to the established ones
/// (`updateSpecLocked`). A CRD whose spec fails to build is
/// left out, as upstream does.
pub fn crd_swagger(static_spec: &Value, crds: &[Value]) -> Result<Value, String> {
    let mut crds: Vec<&Value> = crds.iter().collect();
    crds.sort_by_key(|c| c.pointer("/metadata/name").and_then(Value::as_str));
    let local: Vec<Value> = crds
        .into_iter()
        .filter_map(|crd| merged_version_spec(crd).ok())
        .collect();
    merge_specs(static_spec, &local).map_err(|e| format!("failed to merge specs: {e}"))
}

/// The OpenAPI v3 documents of the CRDs given (the caller restricts them to the
/// established ones), one per group version:
/// the merge of the specs of the CRDs serving it (`updateGroupVersion`).
/// A group version whose merge fails has no document.
pub fn crd_v3_documents(crds: &[Value]) -> BTreeMap<(String, String), Value> {
    let mut crds: Vec<&Value> = crds.iter().collect();
    crds.sort_by_key(|c| c.pointer("/metadata/name").and_then(Value::as_str));
    let mut by_gv: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
    for crd in crds {
        let group = crd
            .pointer("/spec/group")
            .and_then(Value::as_str)
            .unwrap_or("");
        for version in served_versions(crd) {
            // buildV3Spec: an error leaves the group version without this CRD
            if let Ok(spec) = build_openapi_v3(crd, version, &options(false)) {
                by_gv
                    .entry((group.to_string(), version.to_string()))
                    .or_default()
                    .push(spec);
            }
        }
    }
    by_gv
        .into_iter()
        .filter_map(|(gv, specs)| merge_specs_v3(&specs).ok().map(|d| (gv, d)))
        .collect()
}
