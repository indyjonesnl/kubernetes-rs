//! Differential test against upstream the pod condition generators
//! (pkg/kubelet/status/generate.go). Inputs, expected outputs and known
//! divergences live in `conformance/oracle/podconditions/`; expected.json is
//! produced by real Go via `conformance/oracle/regen.sh podconditions`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (set
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Value};

use kubernetes_rs_common::resources::PodCondition;
use kubernetes_rs_common::resources::{ContainerStatus, Pod};
use kubernetes_rs_kubelet::pod_conditions::{
    generate_containers_ready_condition, generate_pod_initialized_condition,
    generate_pod_ready_condition,
};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/podconditions")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn run(c: &Value) -> Value {
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let conditions: Vec<PodCondition> = serde_json::from_value(c["conditions"].clone()).unwrap();
    let statuses: Option<Vec<ContainerStatus>> =
        serde_json::from_value(c["container_statuses"].clone()).unwrap();
    let phase = serde_json::from_value(c["phase"].clone()).unwrap();
    let cs = statuses.as_deref();
    json!({
        "id": c["id"],
        "containers_ready": cond(generate_containers_ready_condition(&pod, cs, &phase)),
        "ready": cond(generate_pod_ready_condition(&pod, &conditions, cs, &phase)),
        "initialized": cond(generate_pod_initialized_condition(&pod, cs, &phase)),
    })
}

/// Go serialises unset `metav1.Time` as `null`; drop null object fields.
fn strip_nulls(v: &Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k.clone(), strip_nulls(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Go omits zero reason/message/observedGeneration; compare the same fields.
fn cond(c: PodCondition) -> Value {
    let mut v = json!({"type": c.condition_type, "status": c.status});
    if let Some(r) = c.reason {
        v["reason"] = json!(r);
    }
    if let Some(m) = c.message {
        v["message"] = json!(m);
    }
    if let Some(g) = c.observed_generation {
        if g != 0 {
            v["observedGeneration"] = json!(g);
        }
    }
    v
}

#[test]
fn podconditions_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 1000, "corpus too small: {}", cases.len());
    let want: HashMap<String, &Value> = expected
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["id"].as_str().unwrap().to_string(), e))
        .collect();

    let mut mismatches: Vec<Value> = Vec::new();
    for c in cases {
        let id = c["id"].as_str().unwrap();
        let got = run(c);
        if got != strip_nulls(want[id]) {
            mismatches.push(json!({"id": id, "upstream": want[id], "rust": got}));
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
    let mut seen = HashSet::new();
    for m in &mismatches {
        let id = m["id"].as_str().unwrap();
        match known.get(id) {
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
        failures.join("\n").chars().take(20000).collect::<String>()
    );
}
