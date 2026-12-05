//! Differential test against upstream `Kubelet.sortPodIPs`
//! (pkg/kubelet/kubelet_pods.go:2051) and the host-IP block of
//! `generateAPIPodStatus` (:2005-2040). Inputs, expected outputs and known
//! divergences live in `conformance/oracle/podips/`; expected.json is
//! produced by real Go via `conformance/oracle/regen.sh podips`.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (set
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::path::PathBuf;

use serde_json::{json, Value};

use kubernetes_rs_common::resources::pod::PodStatus;
use kubernetes_rs_common::resources::NodeAddress;
use kubernetes_rs_kubelet::node_ip::{
    apply_host_ips, get_node_host_ips, parse_ip_sloppy, sort_pod_ips,
};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/podips")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn run(c: &Value) -> Value {
    let id = &c["id"];
    match c["kind"].as_str().unwrap() {
        "sort" => {
            let node_ips: Vec<IpAddr> = c["node_ips"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|s| parse_ip_sloppy(s.as_str().unwrap()))
                .collect();
            let pod_ips: Vec<String> = serde_json::from_value(c["pod_ips"].clone()).unwrap();
            // Go's `omitempty` drops an empty list.
            let ips = sort_pod_ips(&node_ips, &pod_ips);
            if ips.is_empty() {
                json!({"id": id})
            } else {
                json!({"id": id, "ips": ips})
            }
        }
        _ => {
            let addrs: Vec<NodeAddress> = serde_json::from_value(c["addresses"].clone()).unwrap();
            let mut status: PodStatus = serde_json::from_value(c["status"].clone()).unwrap();
            let Ok(host_ips) = get_node_host_ips(&addrs) else {
                return json!({"id": id, "error": true});
            };
            let mismatch =
                apply_host_ips(c["host_network"].as_bool().unwrap(), &mut status, &host_ips);
            let mut o = serde_json::Map::new();
            o.insert("id".into(), id.clone());
            if let Some(m) = mismatch {
                o.insert("mismatch".into(), json!(m));
            }
            let s = serde_json::to_value(&status).unwrap();
            for (from, to) in [
                ("hostIP", "hostIP"),
                ("hostIPs", "hostIPs"),
                ("podIP", "podIP"),
                ("podIPs", "podIPs"),
            ] {
                if let Some(v) = s.get(from).filter(|v| !v.is_null()) {
                    o.insert(to.into(), v.clone());
                }
            }
            Value::Object(o)
        }
    }
}

#[test]
fn podips_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 3000, "corpus too small: {}", cases.len());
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
