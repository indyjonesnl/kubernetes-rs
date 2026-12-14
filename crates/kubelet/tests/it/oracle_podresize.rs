//! Differential test against upstream `computePodResizeAction`
//! (pkg/kubelet/kuberuntime/kuberuntime_manager.go:681). Inputs, expected outputs and known
//! divergences live in `conformance/oracle/podresize/`; expected.json is
//! produced by real Go via `conformance/oracle/regen.sh podresize`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (set
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Value};

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::ResourceRequirements;
use kubernetes_rs_kubelet::resize_action::{compute_pod_resize_action, PodActions};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/podresize")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn step(pod: &Pod, c: &Value, changes: &mut PodActions) -> bool {
    let actuated: ResourceRequirements = serde_json::from_value(c["actuated"].clone()).unwrap();
    compute_pod_resize_action(
        pod,
        c["container_idx"].as_u64().unwrap() as usize,
        c["restartable_init"].as_bool().unwrap(),
        c["running"].as_bool().unwrap(),
        c["container_id"].as_str().unwrap(),
        c["actuated_found"].as_bool().unwrap().then_some(&actuated),
        changes,
    )
}

fn run(c: &Value) -> Value {
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let mut changes = PodActions::default();
    // Earlier containers of the same pod accumulate into the same podActions.
    for p in c["prior"].as_array().unwrap() {
        step(&pod, p, &mut changes);
    }
    let keep = step(&pod, c, &mut changes);
    let mut out = changes.to_json();
    out["id"] = c["id"].clone();
    out["keep"] = json!(keep);
    out
}

#[test]
fn podresize_matches_upstream() {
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
        if got != *want[id] {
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
