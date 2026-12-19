//! Differential test against the real upstream field manager
//! (`k8s.io/apimachinery/pkg/util/managedfields`, structured-merge-diff
//! underneath). Inputs, expected outputs and known divergences live in
//! `conformance/oracle/fieldmanager/` (see its ORACLE.md); `expected.json` is
//! produced by real Go via `conformance/oracle/regen.sh fieldmanager`.
//!
//! Every case is a sequence of `create` / `update` / `apply` steps against one
//! object. After each step the oracle records the `managedFields` entries, the
//! object (without `managedFields`) and, for a failed step, the error. The
//! Rust side runs the same steps through the code the api-server runs:
//!
//! - `apply`  -> `common::fieldmanager::FieldManager::apply_value`
//!   (`ssa::apply_legacy`), with the schema `apply_legacy` picks
//!   (`fieldmanager::schemas::builtin`, or a custom resource's structural
//!   schema as `customresource::Strategy::field_schema` builds it);
//! - `update` / `create` -> the Update path of `fieldmanager::FieldManager::update`
//!   (`decodeLiveOrNew`, `update_managed`, `encode`), over `serde_json::Value`
//!   because the oracle's objects are unstructured.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch (case, steps, upstream,
//! rust) as JSON instead of failing, to triage new divergences.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use kubernetes_rs_common::fieldmanager::apply::retain_live_system_metadata;
use kubernetes_rs_common::fieldmanager::schema::Type;
use kubernetes_rs_common::fieldmanager::versionconverter::UpdateFailure;
use kubernetes_rs_common::fieldmanager::{
    is_reset_managed_fields, remove_managed_fields, FieldManager, Managed, ResetFields,
};
use kubernetes_rs_common::resources::CustomResourceDefinition;
use kubernetes_rs_common::types::ManagedFieldsEntry;
use serde_json::{json, Map, Value};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/fieldmanager")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// JSON numbers that are integral compare equal whatever their spelling
/// (`1` and `1.0`), as unstructured objects hold them.
fn canon(v: &Value) -> Value {
    match v {
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() && f.fract() == 0.0 && f.abs() < 9e15 => json!(f as i64),
            _ => v.clone(),
        },
        Value::Array(a) => Value::Array(a.iter().map(canon).collect()),
        Value::Object(o) => Value::Object(o.iter().map(|(k, v)| (k.clone(), canon(v))).collect()),
        _ => v.clone(),
    }
}

fn str_of<'a>(v: &'a Value, k: &str) -> &'a str {
    v.get(k).and_then(Value::as_str).unwrap_or_default()
}

/// The `managedFields` of an object as the oracle reports them: times as
/// `<time>`, ordered by every key but the time (wall-clock seconds are not
/// reproducible, see `oracle.go` normManaged).
fn managed_view(obj: &Value) -> Vec<Value> {
    let mut out: Vec<Value> = obj
        .pointer("/metadata/managedFields")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|e| {
                    let mut m = Map::new();
                    for k in ["manager", "operation", "apiVersion", "fieldsType"] {
                        m.insert(k.into(), json!(str_of(e, k)));
                    }
                    if !str_of(e, "subresource").is_empty() {
                        m.insert("subresource".into(), json!(str_of(e, "subresource")));
                    }
                    if e.get("time").is_some_and(|t| !t.is_null()) {
                        m.insert("time".into(), json!("<time>"));
                    }
                    if let Some(f) = e.get("fieldsV1").filter(|f| !f.is_null()) {
                        m.insert("fieldsV1".into(), f.clone());
                    }
                    Value::Object(m)
                })
                .collect()
        })
        .unwrap_or_default();
    out.sort_by(|a, b| {
        let key = |v: &Value| {
            ["operation", "manager", "apiVersion", "subresource"]
                .map(|k| str_of(v, k).to_string())
                .to_vec()
        };
        key(a).cmp(&key(b))
    });
    out
}

fn object_view(obj: &Value) -> Value {
    let mut o = obj.clone();
    remove_managed_fields(&mut o);
    canon(&o)
}

/// Go `strconv.Unquote` of the first `"..."` in `s` (`\"` and `\\` only: what
/// `%q` of a manager name yields for the names the cases use).
fn first_quoted(s: &str) -> String {
    let start = s.find('"').map(|i| i + 1).unwrap_or(0);
    let mut out = String::new();
    let mut chars = s[start..].chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.extend(chars.next()),
            '"' => break,
            c => out.push(c),
        }
    }
    out
}

/// A failed step, as both sides are compared: the conflicting
/// (manager, path) pairs when it is a `FieldManagerConflict`, otherwise the
/// message cut before Go's `%v` rendering of a Go value (`, got &{...}`).
fn upstream_err_view(err: &Value) -> Value {
    let causes = err["causes"].as_array().cloned().unwrap_or_default();
    if !causes.is_empty() && causes.iter().all(|c| c["type"] == "FieldManagerConflict") {
        let mut pairs: Vec<Value> = causes
            .iter()
            .map(|c| {
                json!([
                    first_quoted(str_of(c, "message")),
                    str_of(c, "field").to_string()
                ])
            })
            .collect();
        pairs.sort_by_key(|p| p.to_string());
        return json!({"conflicts": pairs});
    }
    let msg = str_of(err, "message");
    json!({"error": msg.split(", got ").next().unwrap_or(msg)})
}

fn rust_err_view(e: &UpdateFailure) -> Value {
    match e {
        UpdateFailure::Conflicts(c) => {
            let mut pairs: Vec<Value> = c.iter().map(|c| json!([c.manager, c.path])).collect();
            pairs.sort_by_key(|p| p.to_string());
            json!({"conflicts": pairs})
        }
        // Cut as `upstream_err_view` cuts it: Go's `%v` of a Go value is not
        // reproduced.
        UpdateFailure::Convert(m) | UpdateFailure::BadRequest(m) => {
            json!({"error": m.split(", got ").next().unwrap_or(m)})
        }
    }
}

/// The field manager the api-server builds for the case's served resource.
fn field_manager(case: &Value) -> FieldManager {
    let api_version = str_of(case, "apiVersion");
    let kind = str_of(case, "kind");
    let subresource = str_of(case, "subresource");
    let schema: Option<Arc<Type>> = match str_of(case, "schema") {
        "builtin" => kubernetes_rs_api_server::fieldmanager::schemas::builtin(api_version, kind),
        "crd" => {
            let crd: CustomResourceDefinition = serde_json::from_value(case["crd"].clone())
                .unwrap_or_else(|e| panic!("{}: crd: {e}", case["name"]));
            let version = api_version.rsplit('/').next().unwrap();
            kubernetes_rs_api_server::handlers::custom_resource::serving_structural_schema(
                &crd, version,
            )
            .map(|s| {
                Arc::new(Type::from_structural_preserving(
                    &s,
                    crd.spec.preserve_unknown_fields == Some(true),
                ))
            })
        }
        // `NewDeducedTypeConverter`: a custom resource without a schema.
        "deduced" => Some(Arc::new(Type::Deduced)),
        other => panic!("unknown schema {other}"),
    };
    let mut reset = ResetFields::new();
    if let Some(r) = case.get("resetFields").and_then(Value::as_object) {
        for (version, paths) in r {
            let paths: Vec<Vec<String>> = paths
                .as_array()
                .unwrap()
                .iter()
                .map(|p| {
                    p.as_array()
                        .unwrap()
                        .iter()
                        .map(|s| s.as_str().unwrap().to_string())
                        .collect()
                })
                .collect();
            let refs: Vec<Vec<&str>> = paths
                .iter()
                .map(|p| p.iter().map(String::as_str).collect())
                .collect();
            let slices: Vec<&[&str]> = refs.iter().map(Vec::as_slice).collect();
            reset = reset.with(version, &slices);
        }
    }
    FieldManager::new(
        api_version,
        Some(subresource).filter(|s| !s.is_empty()),
        reset,
    )
    .with_schema(schema)
    .with_gvk(api_version, kind)
}

fn entries_of(obj: Option<&Value>) -> Option<Vec<ManagedFieldsEntry>> {
    obj?.pointer("/metadata/managedFields")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// `FieldManager.Update` (fieldmanager.go:94-137) over JSON, as
/// `fieldmanager::FieldManager::update` does it for a typed object.
fn rust_update(
    fm: &FieldManager,
    live: Option<&Value>,
    new: &Value,
    manager: &str,
) -> Result<Value, String> {
    let live_managed = || {
        entries_of(live)
            .map(|e| Managed::decode(&e).unwrap_or_default())
            .unwrap_or_default()
    };
    let new_entries = entries_of(Some(new));
    let managed = if !fm.subresource().is_empty() {
        live_managed()
    } else if is_reset_managed_fields(&new_entries) {
        Managed::default()
    } else {
        match new_entries.as_ref().map(|e| Managed::decode(e)) {
            Some(Ok(m)) if !m.fields.is_empty() => m,
            _ => live_managed(),
        }
    };
    let mut new_json = new.clone();
    let mut live_json = live.cloned().unwrap_or_else(|| json!({}));
    remove_managed_fields(&mut new_json);
    remove_managed_fields(&mut live_json);
    let live_is_new = live.is_none_or(|l| str_of(&l["metadata"], "uid").is_empty());
    let managed = fm.update_managed(&live_json, &new_json, managed, manager, live_is_new)?;
    let mut out = new_json;
    if let Some(entries) = managed.encode() {
        out["metadata"]["managedFields"] = serde_json::to_value(entries).unwrap();
    }
    Ok(out)
}

/// One case through the Rust field manager: the `steps` array the oracle emits.
fn run_case(case: &Value) -> Vec<Value> {
    let fm = field_manager(case);
    let mut live: Option<Value> = None;
    let mut out = Vec::new();
    for st in case["steps"].as_array().unwrap() {
        let manager = str_of(st, "manager");
        let mut obj = st["object"].clone();
        let force = st["force"] == json!(true);
        let result: Result<Value, Value> = match str_of(st, "op") {
            // create.go:199 UpdateNoErrors: a failure leaves the object
            // without managedFields.
            "create" => Ok(
                rust_update(&fm, live.as_ref(), &obj, manager).unwrap_or_else(|_| {
                    let mut o = obj.clone();
                    remove_managed_fields(&mut o);
                    o
                }),
            ),
            "update" => {
                // update.go: the body carries the live uid.
                if let Some(uid) = live
                    .as_ref()
                    .map(|l| str_of(&l["metadata"], "uid").to_string())
                    .filter(|u| !u.is_empty())
                {
                    if str_of(&obj["metadata"], "uid").is_empty() {
                        obj["metadata"]["uid"] = json!(uid);
                    }
                }
                rust_update(&fm, live.as_ref(), &obj, manager).map_err(|e| json!({"error": e}))
            }
            "apply" => match fm.apply_value(live.as_ref(), &obj, manager, force) {
                Ok(mut applied) => {
                    retain_live_system_metadata(&mut applied, live.as_ref());
                    Ok(applied)
                }
                Err(e) => Err(rust_err_view(&e)),
            },
            other => panic!("unknown op {other}"),
        };
        match result {
            Ok(mut o) => {
                if live.is_none() && str_of(&o["metadata"], "uid").is_empty() {
                    o["metadata"]["uid"] = json!("uid-1");
                }
                live = Some(o);
                let l = live.as_ref().unwrap();
                out.push(json!({"ok": true, "managed": managed_view(l), "object": object_view(l)}));
            }
            Err(err) => {
                let managed = live.as_ref().map(managed_view).unwrap_or_default();
                out.push(json!({"ok": false, "err": err, "managed": managed}));
            }
        }
    }
    out
}

/// The oracle's step result projected to what Rust reports.
fn upstream_step_view(s: &Value) -> Value {
    if s["ok"] == json!(true) {
        json!({"ok": true, "managed": s["managed"], "object": canon(&s["object"])})
    } else {
        json!({"ok": false, "err": upstream_err_view(&s["err"]), "managed": s["managed"]})
    }
}

/// Wall-clock second of "now": cases whose result depends on the second a
/// manager's time falls in (`capUpdateManagers` sorts by it) are re-run until
/// they do not straddle one, as the oracle does.
fn now_second() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[test]
fn fieldmanager_matches_upstream_oracle() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    let exp = expected.as_array().unwrap();
    assert_eq!(cases.len(), exp.len());
    assert!(cases.len() >= 100, "corpus too small: {}", cases.len());

    // case name -> { step index -> pinned rust step output }
    let known: HashMap<String, &Value> = known
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["id"].as_str().unwrap().to_string(), k))
        .collect();

    let mut dump = Vec::new();
    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (case, e) in cases.iter().zip(exp) {
        let name = case["name"].as_str().unwrap();
        // cases.json and expected.json are an integrity-checked pair.
        assert_eq!(
            e["name"], case["name"],
            "cases.json/expected.json out of sync"
        );
        let got = (0..50)
            .find_map(|_| {
                let start = now_second();
                let r = run_case(case);
                (case["sameSecond"] != json!(true) || start == now_second()).then_some(r)
            })
            .expect("case kept straddling a second boundary");
        let want: Vec<Value> = e["steps"]
            .as_array()
            .unwrap()
            .iter()
            .map(upstream_step_view)
            .collect();
        assert_eq!(got.len(), want.len(), "{name}: step count");

        let mut diff: BTreeMap<String, Value> = BTreeMap::new();
        let mut upstream_diff: BTreeMap<String, Value> = BTreeMap::new();
        for (i, (g, w)) in got.iter().zip(&want).enumerate() {
            if g != w {
                diff.insert(i.to_string(), g.clone());
                upstream_diff.insert(i.to_string(), w.clone());
            }
        }
        if diff.is_empty() {
            continue;
        }
        let diff = json!(diff);
        dump.push(json!({"id": name, "upstream": upstream_diff, "rust": diff}));
        match known.get(name) {
            // Narrow exception: Rust must still produce exactly the pinned output.
            Some(k) if k["rust"] == diff => {
                seen.insert(name.to_string());
            }
            Some(k) => {
                seen.insert(name.to_string());
                failures.push(format!(
                    "{name}: known divergence ({}) changed\n  upstream {upstream_diff:?}\n  rust     {diff}\n  pinned   {}",
                    k["reason"], k["rust"]
                ));
            }
            None => failures.push(format!(
                "{name}\n  upstream {}\n  rust     {diff}",
                json!(upstream_diff)
            )),
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&dump).unwrap()).unwrap();
        return;
    }

    for id in known.keys() {
        if !seen.contains(id) {
            failures.push(format!(
                "{id}: now matches upstream, remove it from known-divergences.json"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} unexpected divergence(s):\n{}",
        failures.len(),
        failures.join("\n")
    );
}
