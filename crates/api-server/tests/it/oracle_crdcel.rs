//! Differential test against upstream apiextensions-apiserver
//! `schema/cel.Validator.Validate` (x-kubernetes-validations): error strings,
//! ratcheting warnings and the remaining cost budget. Inputs, expected outputs
//! and known divergences live in `conformance/oracle/crdcel/`; expected.json
//! is produced by real Go via `conformance/oracle/regen.sh crdcel`.
//!
//! Set `ORACLE_DUMP=<path>` (with known-divergences.json blanked) to write
//! every mismatch as JSON instead of failing.

use kubernetes_rs_api_server::handlers::cel_validation::validate_cel_expressions;
use kubernetes_rs_cel::cel_cost::RUNTIME_CEL_COST_BUDGET;
use kubernetes_rs_common::resources::crd::JSONSchemaProps;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/crdcel")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn rust_result(case: &Value) -> Value {
    let id = case["id"].clone();
    let schema: JSONSchemaProps = serde_json::from_value(case["schema"].clone()).unwrap();
    let budget = case["budget"].as_i64().unwrap_or(RUNTIME_CEL_COST_BUDGET);
    let old = case.get("oldObject");
    // `NewValidator` is nil without rules (`hasXValidations`): nothing runs and
    // nothing is charged (oracle.go). The gate does not look at `allOf`.
    if !kubernetes_rs_api_server::handlers::cel_validation::schema_has_rules(&schema) {
        return json!({
            "id": id, "ok": true, "errors": [], "warnings": [],
            "remainingBudget": budget,
        });
    }
    let r = validate_cel_expressions(&schema, "root", &case["object"], old, budget);
    let mut out = json!({
        "id": id, "ok": true, "errors": r.errors, "warnings": r.warnings,
        "remainingBudget": r.remaining_budget,
    });
    normalize_errors(&mut out);
    out
}

/// `generateUniqueSelfTypeName` (compilation.go:301-303) is
/// `selfType<time.Now().Nanosecond()>`: a different number every run on both
/// sides, so it is compared as `selfType<n>`.
fn normalize_self_type(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some(p) = rest.find("selfType") {
        let after = p + "selfType".len();
        out.push_str(&rest[..after]);
        let digits = rest[after..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .count();
        if digits > 0 {
            out.push_str("<n>");
        }
        rest = &rest[after + digits..];
    }
    out.push_str(rest);
    out
}

fn normalize_errors(v: &mut Value) {
    if let Some(errs) = v.get_mut("errors").and_then(|e| e.as_array_mut()) {
        for e in errs {
            if let Some(s) = e.as_str() {
                *e = Value::String(normalize_self_type(s));
            }
        }
    }
}

fn expected_view(e: &Value) -> Value {
    let mut m = e.as_object().unwrap().clone();
    if let Some(errs) = m.get("errors").cloned() {
        let mut holder = json!({ "errors": errs });
        normalize_errors(&mut holder);
        m.insert("errors".into(), holder["errors"].clone());
    }
    if m.get("warnings") == Some(&Value::Null) {
        m.insert("warnings".into(), json!([]));
    }
    Value::Object(m)
}

#[test]
fn crd_cel_matches_upstream() {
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
