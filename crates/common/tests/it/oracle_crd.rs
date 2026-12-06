//! Differential test against upstream apiextensions-apiserver structural
//! schema code: `NewStructural`, `PruneWithOptions`, `Default`,
//! `PruneNonNullableNullsWithoutDefaults`, `ValidateListSetsAndMaps` and the
//! custom-resource schema validator (decision only). Inputs, expected outputs
//! and known divergences live in `conformance/oracle/crd/`; expected.json is
//! produced by real Go via `conformance/oracle/regen.sh crd`.
//!
//! Set `ORACLE_DUMP=<path>` (with known-divergences.json blanked) to write
//! every mismatch as JSON instead of failing.

use kubernetes_rs_common::resources::crd::JSONSchemaProps;
use kubernetes_rs_common::schema_validation::SchemaValidator;
use kubernetes_rs_common::validation::field::Path;
use kubernetes_rs_common::validation::structural::{
    defaulting, listtype, new_structural, prune, prunenulls,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/crd")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn rust_result(case: &Value) -> Value {
    let id = case["id"].clone();
    let schema: JSONSchemaProps = match serde_json::from_value(case["schema"].clone()) {
        Ok(s) => s,
        Err(e) => return json!({"id": id, "ok": false, "error": format!("decode: {e}")}),
    };
    let s = match new_structural(&schema) {
        Ok(s) => s,
        Err(e) => return json!({"id": id, "ok": false, "error": e}),
    };
    let obj = &case["object"];
    let root = case["root"].as_bool().unwrap_or(false);

    let mut pruned = obj.clone();
    let paths = prune::prune_with_options(&mut pruned, Some(&s), root, true);

    let mut defaulted = obj.clone();
    defaulting::default(&mut defaulted, Some(&s));

    let mut null_pruned = obj.clone();
    prunenulls::prune_non_nullable_nulls_without_defaults(&mut null_pruned, Some(&s));

    let list_type: Vec<String> =
        listtype::validate_list_sets_and_maps(&Path::default(), Some(&s), obj.as_object())
            .iter()
            .map(|e| e.to_string())
            .collect();

    let valid = SchemaValidator::validate_no_unknown_check(&schema, obj).is_ok();

    let mut r = json!({
        "id": id, "ok": true, "pruned": pruned, "defaulted": defaulted,
        "nullPruned": null_pruned, "listType": list_type, "valid": valid,
    });
    if !paths.is_empty() {
        r["prunedPaths"] = json!(paths);
    }
    r
}

/// Normalise Go's expected record to the Rust shape: `validation` becomes a
/// decision, and absent/empty fields line up.
fn expected_view(e: &Value) -> Value {
    let mut m = e.as_object().unwrap().clone();
    let v = m.remove("validation").unwrap_or(json!([]));
    // Go omits nil results (`omitempty`): a null object round-trips as null.
    if m["ok"] == json!(false) {
        m.remove("listType");
    } else {
        for k in ["pruned", "defaulted", "nullPruned"] {
            m.entry(k.to_string()).or_insert(Value::Null);
        }
    }
    if m["ok"] == json!(true) {
        m.insert(
            "valid".into(),
            json!(v.as_array().is_none_or(|a| a.is_empty())),
        );
    }
    Value::Object(m)
}

#[test]
fn crd_structural_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known: BTreeMap<String, Value> =
        serde_json::from_value(read("known-divergences.json")).unwrap();
    let cases = cases["cases"].as_array().unwrap();
    let expected = expected.as_array().unwrap();
    assert_eq!(cases.len(), expected.len());

    let mut mismatches = Vec::new();
    let mut unpinned = Vec::new();
    for (c, e) in cases.iter().zip(expected) {
        let id = c["id"].as_str().unwrap().to_string();
        let want = expected_view(e);
        let got = rust_result(c);
        // Schema rejection: only compare the decision plus error text.
        let equal = want == got;
        match (known.get(&id), equal) {
            (None, true) => {}
            (None, false) => {
                mismatches.push(json!({"id": id, "upstream": want, "rust": got}));
                unpinned.push(id);
            }
            (Some(pin), true) => panic!("{id} is pinned as a divergence but now matches: {pin}"),
            (Some(pin), false) => assert_eq!(pin, &got, "{id}: pinned Rust output changed"),
        }
    }
    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }
    assert!(
        unpinned.is_empty(),
        "{} unpinned divergences: {:?}",
        unpinned.len(),
        unpinned
    );
}
