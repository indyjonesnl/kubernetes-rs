//! Differential test against upstream apiextensions-apiserver
//! `pkg/controller/openapi/builder` (`BuildOpenAPIV2` / `BuildOpenAPIV3`): the
//! documents published for a CRD version, in both OpenAPI v2 and v3 form: the
//! kind and List schemas, the names of all definitions and, for the `paths`
//! cases, the generated paths, info, the other definitions and (v2) the shared
//! parameters. Inputs, expected outputs and known divergences live in
//! `conformance/oracle/crdopenapi/`; expected.json is produced by real Go via
//! `conformance/oracle/regen.sh crdopenapi`.
//!
//! Set `ORACLE_DUMP=<path>` (with known-divergences.json blanked) to write
//! every mismatch as JSON instead of failing.

use kubernetes_rs_common::crd_openapi::{gvk_to_model_name, Options};
use kubernetes_rs_common::crd_openapi_spec::{build_openapi_v2, build_openapi_v3};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/crdopenapi")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// The part of a Go result this test compares: the error, or the schemas,
/// the definition names and (for `paths` cases) the rest of the document.
fn view(e: &Value) -> Value {
    match e.get("error") {
        Some(err) if !err.is_null() => json!({ "error": err }),
        _ => {
            let mut v = json!({
                "kind": e["kind"],
                "list": e["list"],
                "definitions": e["definitions"],
            });
            for f in ["paths", "info", "otherDefinitions", "parameters"] {
                if let Some(x) = e.get(f) {
                    v[f] = x.clone();
                }
            }
            v
        }
    }
}

fn rust_view(case: &Value, v2: bool, with_paths: bool) -> Value {
    let crd = &case["crd"];
    let version = case["version"].as_str().unwrap();
    let opts = Options {
        v2,
        include_selectable_fields: true,
        ..Default::default()
    };
    let doc = if v2 {
        build_openapi_v2(crd, version, &opts)
    } else {
        build_openapi_v3(crd, version, &opts)
    };
    let doc = match doc {
        Ok(d) => d,
        Err(e) => return json!({ "error": e }),
    };
    let defs = if v2 {
        &doc["definitions"]
    } else {
        &doc["components"]["schemas"]
    };
    let str_at = |p: &str| crd.pointer(p).and_then(Value::as_str).unwrap_or("");
    let group = str_at("/spec/group");
    let kind = gvk_to_model_name(group, version, str_at("/spec/names/kind"));
    let list = gvk_to_model_name(group, version, str_at("/spec/names/listKind"));
    let defs = defs.as_object().unwrap();
    let mut names: Vec<&String> = defs.keys().collect();
    names.sort();
    let mut v = json!({
        "kind": defs[&kind],
        "list": defs[&list],
        "definitions": names,
    });
    if with_paths {
        v["paths"] = doc["paths"].clone();
        v["info"] = doc["info"].clone();
        v["otherDefinitions"] = Value::Object(
            defs.iter()
                .filter(|(k, _)| **k != kind && **k != list)
                .map(|(k, x)| (k.clone(), x.clone()))
                .collect(),
        );
        if v2 {
            v["parameters"] = doc["parameters"].clone();
        }
    }
    v
}

#[test]
fn crd_openapi_schemas_match_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known: BTreeMap<String, Value> =
        serde_json::from_value(read("known-divergences.json")).unwrap();
    let results = expected["results"].as_array().unwrap();
    let mut mismatches = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for case in cases["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let exp = results.iter().find(|r| r["id"] == id).expect(id);
        for (label, v2) in [("v2", true), ("v3", false)] {
            let key = format!("{id}/{label}");
            let want = view(&exp[label]);
            let got = rust_view(case, v2, exp[label].get("paths").is_some());
            if want == got {
                assert!(
                    !known.contains_key(&key),
                    "{key} is pinned in known-divergences.json but now matches: remove it"
                );
                continue;
            }
            if known.get(&key).is_some_and(|k| k["rust"] == got) {
                seen.insert(key);
                continue;
            }
            mismatches.push(json!({ "id": key, "go": want, "rust": got }));
        }
    }
    for k in known.keys() {
        assert!(
            seen.contains(k),
            "known divergence {k} no longer reproduces"
        );
    }
    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }
    assert!(
        mismatches.is_empty(),
        "{} mismatches, first: {}",
        mismatches.len(),
        serde_json::to_string_pretty(&mismatches[0]).unwrap()
    );
}
