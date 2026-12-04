//! Differential test against upstream `k8s.io/apimachinery` label and field
//! selectors. Inputs, expected outputs and known divergences live in
//! `conformance/oracle/selectors/` (see its ORACLE.md); expected.json is
//! produced by real Go via `conformance/oracle/regen.sh selectors`.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch (id, upstream, rust) as
//! JSON instead of failing, to triage new divergences.

use kubernetes_rs_common::field_selector::FieldSelector;
use kubernetes_rs_common::label_selector::LabelSelector;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/selectors")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// `{"metadata.name": "x"}` -> `{"metadata": {"name": "x"}}`.
fn nest(set: &Map<String, Value>) -> Value {
    let mut root = Map::new();
    for (path, v) in set {
        let mut cur = &mut root;
        let parts: Vec<&str> = path.split('.').collect();
        for p in &parts[..parts.len() - 1] {
            cur = cur
                .entry(p.to_string())
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .unwrap();
        }
        cur.insert(parts[parts.len() - 1].to_string(), v.clone());
    }
    Value::Object(root)
}

fn rust_result(kind: &str, selector: &str, label_sets: &[Value], field_sets: &[Value]) -> Value {
    match kind {
        "label" => match LabelSelector::parse(selector) {
            Err(e) => {
                json!({"ok": false, "error": e.to_string(), "requirements": [], "matches": []})
            }
            Ok(sel) => {
                let reqs: Vec<Value> = sel
                    .requirements()
                    .iter()
                    .map(|r| {
                        let mut vals: Vec<String> = r.values().unwrap_or(&[]).to_vec();
                        vals.sort();
                        json!({"key": r.key(), "op": r.operator().to_string(), "values": vals})
                    })
                    .collect();
                let matches: Vec<bool> = label_sets
                    .iter()
                    .map(|s| {
                        let m: HashMap<String, String> = s
                            .as_object()
                            .unwrap()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                            .collect();
                        sel.matches(&m)
                    })
                    .collect();
                json!({"ok": true, "string": sel.to_string(), "requirements": reqs, "matches": matches})
            }
        },
        "field" => match FieldSelector::parse(selector) {
            Err(e) => {
                json!({"ok": false, "error": e.to_string(), "requirements": [], "matches": []})
            }
            Ok(sel) => {
                let reqs: Vec<Value> = sel
                    .requirements()
                    .iter()
                    .map(|r| json!({"key": r.field(), "op": r.operator().to_string(), "values": [r.value()]}))
                    .collect();
                let matches: Vec<bool> = field_sets
                    .iter()
                    .map(|s| sel.matches(&nest(s.as_object().unwrap())))
                    .collect();
                json!({"ok": true, "string": sel.to_string(), "requirements": reqs, "matches": matches})
            }
        },
        other => panic!("unknown kind {other}"),
    }
}

/// Upstream result projected to the fields Rust reports (drops `kind` and
/// `selector`, and `string`/`error` when empty, to mirror `rust_result`).
fn upstream_view(e: &Value) -> Value {
    let mut m = Map::new();
    m.insert("ok".into(), e["ok"].clone());
    if e["ok"] == json!(true) {
        m.insert(
            "string".into(),
            e.get("string").cloned().unwrap_or(json!("")),
        );
    } else {
        m.insert("error".into(), e["error"].clone());
    }
    m.insert("requirements".into(), e["requirements"].clone());
    m.insert("matches".into(), e["matches"].clone());
    Value::Object(m)
}

#[test]
fn selectors_match_upstream_oracle() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let label_sets = cases["labelSets"].as_array().unwrap().clone();
    let field_sets = cases["fieldSets"].as_array().unwrap().clone();
    let exp = expected.as_array().unwrap();
    let case_list = cases["cases"].as_array().unwrap();
    assert_eq!(exp.len(), case_list.len());
    // cases.json and expected.json are an integrity-checked pair.
    for (c, e) in case_list.iter().zip(exp) {
        assert_eq!(c["kind"], e["kind"], "cases.json/expected.json out of sync");
        assert_eq!(
            c["selector"], e["selector"],
            "cases.json/expected.json out of sync"
        );
    }
    assert!(exp.len() > 1000, "corpus too small: {}", exp.len());

    let mut mismatches: Vec<Value> = Vec::new();
    for e in exp {
        let kind = e["kind"].as_str().unwrap();
        let selector = e["selector"].as_str().unwrap();
        let got = rust_result(kind, selector, &label_sets, &field_sets);
        let mut want = upstream_view(e);
        // Go omits an empty `string` for a selector that parses to "".
        if want["ok"] == json!(true) && want.get("string").is_none() {
            want["string"] = json!("");
        }
        if got != want {
            mismatches.push(json!({
                "id": format!("{kind}|{selector}"),
                "upstream": want,
                "rust": got,
            }));
        }
    }

    if let Ok(path) = std::env::var("ORACLE_DUMP") {
        std::fs::write(path, serde_json::to_string_pretty(&mismatches).unwrap()).unwrap();
        return;
    }

    let known: HashMap<String, &Value> = known
        .as_array()
        .unwrap()
        .iter()
        .map(|k| (k["id"].as_str().unwrap().to_string(), k))
        .collect();
    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for m in &mismatches {
        let id = m["id"].as_str().unwrap();
        match known.get(id) {
            // Narrow exception: Rust must still produce exactly the pinned output.
            Some(k) if k["rust"] == m["rust"] => {
                seen.insert(id.to_string());
            }
            Some(k) => failures.push(format!(
                "{id}: known divergence ({}) changed\n  upstream {}\n  rust     {}\n  pinned   {}",
                k["reason"], m["upstream"], m["rust"], k["rust"]
            )),
            None => failures.push(format!(
                "{id}\n  upstream {}\n  rust     {}",
                m["upstream"], m["rust"]
            )),
        }
    }
    for id in known.keys() {
        if !seen.contains(id) && !failures.iter().any(|f| f.starts_with(id)) {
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
