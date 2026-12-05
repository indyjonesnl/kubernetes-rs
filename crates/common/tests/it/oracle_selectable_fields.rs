//! Differential test against upstream per-resource field selector support.
//! Inputs and expected outputs live in `conformance/oracle/selectable-fields/`
//! (see its ORACLE.md); expected.json is produced by real Go via
//! `conformance/oracle/regen.sh selectable-fields`.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch instead of failing.

use kubernetes_rs_common::field_label::{convert_field_label, selectable_fields};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn read(name: &str) -> Value {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../conformance/oracle/selectable-fields")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap()
}

fn st<'a>(v: &'a Value, k: &str) -> &'a str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

#[test]
fn field_labels_and_selectable_fields_match_upstream() {
    let expected = read("expected.json");
    let cases = read("cases.json");
    let known = read("known-divergences.json");
    let mut mismatches: Vec<Value> = Vec::new();

    for e in expected["labels"].as_array().unwrap() {
        let (g, v, k, l) = (
            st(e, "group"),
            st(e, "version"),
            st(e, "kind"),
            st(e, "label"),
        );
        let got = match convert_field_label(g, v, k, l) {
            Ok(r) => json!({"ok": true, "resolved": r}),
            Err(m) => json!({"ok": false, "error": m}),
        };
        let want = if e["ok"] == json!(true) {
            json!({"ok": true, "resolved": e["resolved"]})
        } else {
            json!({"ok": false, "error": e["error"]})
        };
        if got != want {
            mismatches.push(
                json!({"id": format!("label:{g}/{v}/{k}:{l}"), "upstream": want, "rust": got}),
            );
        }
    }

    let objects = cases["objects"].as_array().unwrap();
    for (e, c) in expected["objects"].as_array().unwrap().iter().zip(objects) {
        let (k, name) = (st(e, "kind"), st(e, "name"));
        assert_eq!(st(c, "name"), name, "case order");
        let want: BTreeMap<String, String> = e["fields"]
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let got = selectable_fields(k, &c["object"]).unwrap_or_default();
        if got != want {
            mismatches
                .push(json!({"id": format!("object:{k}:{name}"), "upstream": want, "rust": got}));
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }
    let known: Vec<&str> = known
        .as_array()
        .unwrap()
        .iter()
        .map(|k| st(k, "id"))
        .collect();
    let unexpected: Vec<&Value> = mismatches
        .iter()
        .filter(|m| !known.contains(&m["id"].as_str().unwrap()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "{} mismatches vs upstream, e.g.:\n{}",
        unexpected.len(),
        serde_json::to_string_pretty(&unexpected.iter().take(8).collect::<Vec<_>>()).unwrap()
    );
    assert!(
        known.is_empty(),
        "zero-divergence policy: known-divergences.json must be empty"
    );
}
