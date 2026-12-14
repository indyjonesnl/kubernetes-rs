//! Differential test against upstream `nodestatus.MachineInfo` (capacity,
//! allocatable, huge pages) fed by `GetNodeAllocatableReservation`. Inputs,
//! expected outputs and known divergences live in
//! `conformance/oracle/nodealloc/`; expected.json is produced by real Go via
//! `conformance/oracle/regen.sh nodealloc`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (blank
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Map, Value};

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::NodeStatus;
use kubernetes_rs_kubelet::eviction::{EvictionSignal, EvictionThreshold, EvictionValue};
use kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity;
use kubernetes_rs_kubelet::machine_info::{
    set_machine_info, HugePagesInfo, MachineInfo, NodeCapacityInfo,
};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/nodealloc")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn strmap(v: &Value) -> Option<HashMap<String, String>> {
    v.as_object().map(|o| {
        o.iter()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
            .collect()
    })
}

/// The kubelet already writes canonical strings; do not re-parse them (a
/// re-parse loses the BinarySI format and would hide formatting bugs).
fn canon(m: &HashMap<String, String>) -> Value {
    let mut out = Map::new();
    for (k, v) in m {
        out.insert(k.clone(), Value::String(v.clone()));
    }
    Value::Object(out)
}

/// The reservation is compared by value, not format: `EvictionValue::Absolute`
/// stores bytes, so `5G` becomes a BinarySI `5000000000` where Go keeps the
/// parsed DecimalSI `5G`. Allocatable inherits its format from capacity, so
/// the difference never reaches the Node; the allocatable strings ARE compared
/// exactly.
fn reservation_values(m: &HashMap<String, String>) -> Value {
    let mut out = Map::new();
    for (k, v) in m {
        let q = Quantity::parse(v).unwrap();
        out.insert(k.clone(), Value::String(q.value().to_string()));
    }
    Value::Object(out)
}

fn thresholds(c: &Value) -> Vec<EvictionThreshold> {
    c["thresholds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let value = match t["quantity"].as_str() {
                Some(q) => {
                    EvictionValue::Absolute(Quantity::parse(q).unwrap().value().max(0) as u64)
                }
                None => EvictionValue::Percentage(t["percent"].as_f64().unwrap_or(0.0)),
            };
            EvictionThreshold {
                signal: EvictionSignal::from_upstream_name(t["signal"].as_str().unwrap()).unwrap(),
                hard: Some(value),
                soft: None,
                grace_period: None,
            }
        })
        .collect()
}

fn run(c: &Value) -> Value {
    let machine = (!c["machine_error"].as_bool().unwrap()).then(|| MachineInfo {
        num_cores: c["num_cores"].as_u64().unwrap(),
        memory_capacity: c["memory"].as_u64().unwrap(),
        huge_pages: c["huge_pages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| HugePagesInfo {
                page_size: h["page_size"].as_u64().unwrap(),
                num_pages: h["num_pages"].as_u64().unwrap(),
            })
            .collect(),
        ..Default::default()
    });
    let mut info = NodeCapacityInfo {
        machine_info: machine,
        ..Default::default()
    };
    if let Some(e) = c["ephemeral"].as_str().filter(|e| !e.is_empty()) {
        info.capacity.insert("ephemeral-storage".into(), e.into());
    }
    let mut status = NodeStatus {
        capacity: strmap(&c["old_capacity"]),
        allocatable: strmap(&c["old_allocatable"]),
        ..Default::default()
    };
    set_machine_info(
        &mut status,
        &info,
        c["max_pods"].as_i64().unwrap(),
        c["pods_per_core"].as_i64().unwrap(),
    );
    let capacity = status.capacity.clone().unwrap_or_default();
    let reservation = reservation_for(c, &capacity);
    sync_allocatable_with_capacity(&mut status, &reservation);
    json!({
        "id": c["id"],
        "reservation": reservation_values(&reservation.iter().map(|(k, v)| (k.clone(), v.canonical_string())).collect()),
        "capacity": canon(&capacity),
        "allocatable": canon(&status.allocatable.unwrap_or_default()),
    })
}

fn reservation_for(c: &Value, capacity: &HashMap<String, String>) -> HashMap<String, Quantity> {
    let (sys, kube) = (strmap(&c["system_reserved"]), strmap(&c["kube_reserved"]));
    kubernetes_rs_kubelet::reservation::node_allocatable_reservation(
        &thresholds(c),
        capacity,
        sys.as_ref(),
        kube.as_ref(),
    )
}

#[test]
fn nodealloc_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 100, "corpus too small: {}", cases.len());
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
        let mut want_v = want[id].clone();
        if let Some(r) = strmap(&want_v["reservation"]) {
            want_v["reservation"] = reservation_values(&r);
        }
        if got != want_v {
            mismatches.push(json!({"id": id, "upstream": want_v, "rust": got}));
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
