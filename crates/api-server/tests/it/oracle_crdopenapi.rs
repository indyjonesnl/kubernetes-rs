//! Differential test against upstream apiextensions-apiserver
//! `pkg/controller/openapi/builder` (`BuildOpenAPIV2` / `BuildOpenAPIV3`): the
//! kind and List schemas published for a CRD version, in both OpenAPI v2 and v3
//! form. Inputs, expected outputs and known divergences live in
//! `conformance/oracle/crdopenapi/`; expected.json is produced by real Go via
//! `conformance/oracle/regen.sh crdopenapi`.
//!
//! Set `ORACLE_DUMP=<path>` (with known-divergences.json blanked) to write
//! every mismatch as JSON instead of failing.

use kubernetes_rs_common::crd_openapi::{build_schemas, Options};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/crdopenapi")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// The part of a Go result this test compares: the schemas, or the error.
fn view(e: &Value) -> Value {
    match e.get("error") {
        Some(err) if !err.is_null() => json!({ "error": err }),
        _ => json!({ "kind": e["kind"], "list": e["list"] }),
    }
}

fn rust_view(crd: &Value, version: &str, v2: bool) -> Value {
    let opts = Options {
        v2,
        include_selectable_fields: true,
        ..Default::default()
    };
    match build_schemas(crd, version, &opts) {
        Ok(s) => json!({ "kind": s.kind, "list": s.list }),
        Err(e) => json!({ "error": e }),
    }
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
        let version = case["version"].as_str().unwrap();
        let exp = results.iter().find(|r| r["id"] == id).expect(id);
        for (label, v2) in [("v2", true), ("v3", false)] {
            let key = format!("{id}/{label}");
            let want = view(&exp[label]);
            let got = rust_view(&case["crd"], version, v2);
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
