//! Differential test of the scheduling queue against the real
//! `PriorityQueue` + `queuesort.PrioritySort`
//! (`conformance/oracle/schedqueue/oracle.go`): scripted add / update /
//! delete / pop on a fake clock, the order Pop returns pods in, the pods left
//! pending, and `PrioritySort.Less` over a (priority, timestamp) matrix.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch (blank `known-divergences.json`
//! first) instead of failing.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::queue::scheduling_queue::{
    priority_sort_less, FakeClock, PriorityQueue, PriorityQueueOptions, QueuedPodInfo,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/schedqueue")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn name(p: &Pod) -> String {
    format!(
        "{}/{}",
        p.metadata.namespace.as_deref().unwrap_or("default"),
        p.metadata.name
    )
}

fn pod(v: &Value) -> Pod {
    serde_json::from_value(v.clone()).unwrap()
}

fn rust(c: &Value) -> Value {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let epoch = UNIX_EPOCH + Duration::from_secs(1_767_225_600);
        let clock = Arc::new(FakeClock::new(epoch));
        let q = PriorityQueue::new(
            priority_sort_less(),
            PriorityQueueOptions {
                clock: clock.clone(),
                ..Default::default()
            },
        );
        let mut popped = Vec::new();
        let mut less = Vec::new();
        for op in c["ops"].as_array().unwrap() {
            match op["op"].as_str().unwrap() {
                "add" => q.add(pod(&op["pod"])),
                "update" => q.update(Some(&pod(&op["old"])), &pod(&op["pod"])),
                "delete" => q.delete(&pod(&op["pod"])),
                "step" => clock.step(Duration::from_millis(op["ms"].as_u64().unwrap())),
                "pop" => {
                    let p = q.pop().await.expect("pop");
                    popped.push(name(&p.pod));
                    q.done(&p.pod.metadata.uid);
                }
                "less" => {
                    let mk = |i: &Value| {
                        let mut info = QueuedPodInfo::for_lookup(pod(&i["pod"]), &[]);
                        info.timestamp = epoch + Duration::from_millis(i["ms"].as_u64().unwrap());
                        info
                    };
                    less.push(kubernetes_rs_scheduler::fwk::QueueSortPlugin::less(
                        &kubernetes_rs_scheduler::queue::scheduling_queue::PrioritySort,
                        &mk(&op["a"]),
                        &mk(&op["b"]),
                    ));
                }
                o => panic!("unknown op {o}"),
            }
        }
        let mut pending: Vec<String> = q.pending_pods().0.iter().map(name).collect();
        pending.sort();
        let mut out = json!({"popped": popped, "pending": pending});
        if !less.is_empty() {
            out["less"] = json!(less);
        }
        out
    })
}

fn parts(v: &Value) -> Vec<(String, Value)> {
    ["popped", "less", "pending"]
        .iter()
        .map(|k| {
            let x = &v[*k];
            let x = if x.is_null() || x == &json!([]) {
                Value::Null
            } else {
                x.clone()
            };
            (k.to_string(), x)
        })
        .collect()
}

#[test]
fn scheduling_queue_matches_upstream() {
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
        let got = rust(c);
        for ((k, u), (_, r)) in parts(x).iter().zip(parts(&got).iter()) {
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
