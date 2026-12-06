//! Differential test against upstream CRD update validation with ratcheting
//! (`customResourceStrategy.ValidateUpdate` -> `ValidateCustomResourceUpdate`
//! with `WithRatcheting(NewCorrelatedObject(new, old, structural))`); port in
//! `kubernetes_rs_common::openapi_validate::validate_custom_resource_update`.
//! Inputs, expected outputs and known divergences live in
//! `conformance/oracle/crdratchet/`; expected.json is produced by real Go via
//! `conformance/oracle/regen.sh crdratchet`.
//!
//! Set `ORACLE_DUMP=<path>` (with known-divergences.json blanked) to write
//! every mismatch as JSON instead of failing.

use kubernetes_rs_common::openapi_validate::validate_custom_resource_update;
use kubernetes_rs_common::resources::crd::JSONSchemaProps;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/crdratchet")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn rust_errors(case: &Value) -> Vec<String> {
    let schema: JSONSchemaProps = serde_json::from_value(case["schema"].clone()).unwrap();
    let mut errs: Vec<String> =
        validate_custom_resource_update(&schema, &case["new"], &case["old"])
            .iter()
            .map(|e| e.to_string())
            .collect();
    errs.sort();
    errs
}

#[test]
fn crd_update_validation_matches_upstream() {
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
        if e.get("panic").is_some() {
            continue;
        }
        let want: Vec<String> = serde_json::from_value(e["errors"].clone()).unwrap();
        let got = rust_errors(c);
        let equal = want == got;
        match (known.get(&id), equal) {
            (None, true) => {}
            (None, false) => {
                mismatches.push(json!({"id": id, "upstream": want, "rust": got}));
                unpinned.push(id);
            }
            (Some(pin), true) => panic!("{id} is pinned as a divergence but now matches: {pin}"),
            (Some(pin), false) => assert_eq!(pin, &json!(got), "{id}: pinned Rust output changed"),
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
        &unpinned[..unpinned.len().min(40)]
    );
}
