//! Differential test against the runtime-free part of upstream
//! `generateAPIPodStatus` (pkg/kubelet/kubelet_pods.go:1889): phase merge,
//! reason/message preservation, ShouldEvict, terminal guard, condition
//! preservation, resize conditions, PodScheduled. Inputs, expected outputs and
//! known divergences live in `conformance/oracle/podstatus/`; expected.json is
//! produced by real Go via `conformance/oracle/regen.sh podstatus`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (set
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Value};

use kubernetes_rs_common::resources::{Pod, PodCondition};
use kubernetes_rs_common::types::Phase;
use kubernetes_rs_kubelet::pod_status::{
    generate_api_pod_status_with_resize, ApiPodStatusInput, ShouldEvictResponse,
};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/podstatus")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn conds(v: &Value) -> Vec<PodCondition> {
    serde_json::from_value(v.clone()).unwrap_or_default()
}

/// Go serialises a zero `metav1.Time` as `null`; Rust omits it. Same value.
fn norm(v: &Value) -> Value {
    let mut v = v.clone();
    if let Some(cs) = v["conditions"].as_array_mut() {
        for c in cs {
            let o = c.as_object_mut().unwrap();
            for k in ["lastProbeTime", "lastTransitionTime"] {
                if o.get(k) == Some(&Value::Null) {
                    o.remove(k);
                }
            }
        }
    }
    v
}

fn run(c: &Value) -> Value {
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let phase: Phase = serde_json::from_value(c["generated_phase"].clone()).unwrap();
    let evict = c["evict"]
        .as_object()
        .filter(|e| e["evict"].as_bool() == Some(true))
        .map(|e| ShouldEvictResponse {
            reason: e["reason"].as_str().unwrap().to_string(),
            message: e["message"].as_str().unwrap().to_string(),
        });
    let input = ApiPodStatusInput {
        phase,
        message: None,
        reason: None,
        host_ip: None,
        host_ips: None,
        pod_ip: None,
        pod_ips: None,
        conditions: conds(&c["generated_conditions"]),
        container_statuses: None,
        init_container_statuses: None,
        ephemeral_container_statuses: None,
        qos_class: None,
        start_time: chrono::Utc::now(),
        should_evict: evict,
        resize_conditions: Vec::new(),
    };
    let s = generate_api_pod_status_with_resize(
        &pod,
        input,
        &conds(&c["resize_conditions"]),
        c["pod_is_terminal"].as_bool().unwrap(),
    );
    // Go prints "" for an absent string; its conditions drop empty fields
    // through omitempty exactly as ours do, so compare the JSON.
    json!({
        "id": c["id"],
        "phase": s.phase.as_ref().map(|p| serde_json::to_value(p).unwrap()).unwrap_or(json!("")),
        "reason": s.reason.clone().unwrap_or_default(),
        "message": s.message.clone().unwrap_or_default(),
        "conditions": s.conditions.as_ref().map(|c| serde_json::to_value(c).unwrap()).unwrap_or(json!([])),
    })
}

#[test]
fn podstatus_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 250, "corpus too small: {}", cases.len());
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
        if got != norm(want[id]) {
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
