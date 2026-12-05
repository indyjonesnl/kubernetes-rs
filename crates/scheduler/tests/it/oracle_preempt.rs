//! Differential test of preemption against the real DefaultPreemption plugin
//! (`conformance/oracle/preempt/oracle.go`): per node the victims
//! `SelectVictimsOnNode` picks (in order) with the PDB-violation count or the
//! failing status, the node `pickOneNodeForPreemption` chooses, and
//! `PodEligibleToPreemptOthers`. NodeResourcesFit and NodePorts are the
//! Filters (the default profile's other plugins pass for these pods).
//!
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use kubernetes_rs_common::resources::{Node, Pod, PodDisruptionBudget};
use kubernetes_rs_scheduler::advanced::{
    pick_one_node_for_preemption, pod_eligible_to_preempt_others, PreemptionCandidate,
};
use kubernetes_rs_scheduler::default_preemption::select_victims_on_node;
use kubernetes_rs_scheduler::fwk::{Code, NoHandle};
use kubernetes_rs_scheduler::profile::Profile;
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/preempt")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn full_name(p: &Pod) -> String {
    format!(
        "{}/{}",
        p.metadata.namespace.as_deref().unwrap_or("default"),
        p.metadata.name
    )
}

fn rust(c: &Value) -> Value {
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let nodes: Vec<Node> = serde_json::from_value(c["nodes"].clone()).unwrap();
    let pods: Vec<Pod> = serde_json::from_value(c["pods"].clone()).unwrap();
    let pdbs: Vec<PodDisruptionBudget> = serde_json::from_value(c["pdbs"].clone()).unwrap();
    let profile = Profile::named("default-scheduler");
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut node_out = Vec::new();
    let mut candidates = Vec::new();
    for n in &nodes {
        let r = rt.block_on(select_victims_on_node(
            &profile.framework,
            &NoHandle,
            &pod,
            n,
            &pods,
            &nodes,
            &pdbs,
        ));
        let mut m = Map::new();
        m.insert("name".into(), json!(n.metadata.name));
        match r {
            // `DryRunPreemption`: success with no victims is an Error status.
            Ok(v) if v.victims.is_empty() => {
                m.insert("candidate".into(), json!(false));
                m.insert(
                    "status".into(),
                    json!({"code": "Error", "reasons": [format!(
                        "expected at least one victim pod on node {:?}",
                        n.metadata.name
                    )]}),
                );
            }
            Ok(v) => {
                m.insert("candidate".into(), json!(true));
                m.insert(
                    "victims".into(),
                    json!(v.victims.iter().map(full_name).collect::<Vec<_>>()),
                );
                m.insert("numPDBViolations".into(), json!(v.num_pdb_violations));
                candidates.push(PreemptionCandidate {
                    node_name: n.metadata.name.clone(),
                    victims: v.victims,
                    num_pdb_violations: v.num_pdb_violations,
                });
            }
            Err(s) => {
                m.insert("candidate".into(), json!(false));
                m.insert(
                    "status".into(),
                    json!({"code": s.code().as_str(), "reasons": s.reasons()}),
                );
            }
        }
        node_out.push(Value::Object(m));
    }
    // `findCandidates` lists non-violating candidates first.
    let (mut ordered, violating): (Vec<_>, Vec<_>) = candidates
        .into_iter()
        .partition(|c| c.num_pdb_violations == 0);
    ordered.extend(violating);
    let selected = if ordered.len() == 1 {
        Some(ordered[0].node_name.clone())
    } else {
        pick_one_node_for_preemption(&ordered)
    };
    // `PodEligibleToPreemptOthers`: preemptionPolicy=Never, then the
    // nominated node's terminating victims.
    let never = pod
        .spec
        .as_ref()
        .and_then(|s| s.preemption_policy.as_deref())
        == Some("Never");
    let code = match c["nominatedCode"].as_str().unwrap_or("") {
        "UnschedulableAndUnresolvable" => Code::UnschedulableAndUnresolvable,
        "Unschedulable" => Code::Unschedulable,
        _ => Code::Success,
    };
    let eligible = !never && pod_eligible_to_preempt_others(&pod, &pods, code);
    let mut out = Map::new();
    out.insert("nodes".into(), Value::Array(node_out));
    out.insert("selected".into(), json!(selected.unwrap_or_default()));
    out.insert("eligible".into(), json!(eligible));
    Value::Object(out)
}

/// Drop empty values so an omitted and an empty field compare equal, as the
/// Go side's `omitempty` does.
fn canon(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut o = Map::new();
            for (k, x) in m {
                let c = canon(x);
                if !matches!(&c, Value::Null | Value::Bool(false))
                    && c != json!({})
                    && c != json!([])
                    && c != json!("")
                    && c != json!(0)
                {
                    o.insert(k.clone(), c);
                }
            }
            Value::Object(o)
        }
        Value::Array(a) => Value::Array(a.iter().map(canon).collect()),
        o => o.clone(),
    }
}

fn parts(v: &Value) -> Vec<(String, Value)> {
    let mut out = vec![
        (
            "selected".to_string(),
            if v["selected"] == json!("") {
                Value::Null
            } else {
                v["selected"].clone()
            },
        ),
        ("eligible".to_string(), v["eligible"].clone()),
    ];
    for n in v["nodes"].as_array().into_iter().flatten() {
        out.push((format!("node/{}", n["name"].as_str().unwrap()), canon(n)));
    }
    out
}

#[test]
fn preemption_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    for (c, x) in cases
        .as_array()
        .unwrap()
        .iter()
        .zip(expected.as_array().unwrap())
    {
        let id = c["id"].as_str().unwrap();
        assert_eq!(x["id"], c["id"]);
        assert!(x["error"].is_null(), "oracle error in {id}: {}", x["error"]);
        let got = rust(c);
        let (up, rs) = (parts(x), parts(&got));
        for ((k, u), (_, r)) in up.iter().zip(rs.iter()) {
            if u == r {
                continue;
            }
            let key = format!("{id}#{k}");
            if let Some(kn) = known.get(&key) {
                assert_eq!(r, &kn["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(json!({"id": key, "upstream": u, "rust": r}));
            }
        }
    }
    for k in known.keys() {
        assert!(seen.contains(k), "stale known divergence: {k}");
    }
    if let Ok(p) = std::env::var("ORACLE_DUMP") {
        std::fs::write(p, serde_json::to_string_pretty(&failures).unwrap()).unwrap();
        return;
    }
    assert!(
        failures.is_empty(),
        "{} divergences; first: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures[0]).unwrap()
    );
}
