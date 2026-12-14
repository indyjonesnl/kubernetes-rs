//! Differential test against upstream `Kubelet.convertToAPIContainerStatuses`
//! (pkg/kubelet/kubelet_pods.go:2259). Inputs, expected outputs and known
//! divergences live in `conformance/oracle/containerstatus/`; expected.json
//! is produced by real Go via `conformance/oracle/regen.sh containerstatus`.
//!
//! The wire forms differ in representation only: Go always emits `lastState`
//! / `resources` as `{}` and empty image fields as `""`, Rust omits them, so
//! both sides are normalised before comparing.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch instead of failing (set
//! known-divergences.json to `[]` first).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use serde_json::{json, Value};

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::resources::pod::{ContainerStatus, LinuxContainerUser};
use kubernetes_rs_common::resources::{Container, Pod};
use kubernetes_rs_kubelet::container_statuses::{
    convert_to_api_container_statuses, ConvertContext, RuntimeResources, RuntimeStatus,
    StartFailure,
};
use kubernetes_rs_kubelet::lifecycle::RuntimeContainerState;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/containerstatus")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn quantity(v: &Value) -> Option<Quantity> {
    v.as_str().map(|s| Quantity::parse(s).unwrap())
}

fn time_str(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

fn runtime_status(s: &Value) -> RuntimeStatus {
    let created = chrono::DateTime::parse_from_rfc3339(s["created_at"].as_str().unwrap()).unwrap();
    RuntimeStatus {
        id: format!(
            "{}://{}",
            s["id_type"].as_str().unwrap(),
            s["id"].as_str().unwrap()
        ),
        name: s["name"].as_str().unwrap().to_string(),
        state: match s["state"].as_str().unwrap() {
            "running" => RuntimeContainerState::Running,
            "created" => RuntimeContainerState::Created,
            "exited" => RuntimeContainerState::Exited,
            _ => RuntimeContainerState::Unknown,
        },
        created_at: created.timestamp_nanos_opt().unwrap() as i128,
        started_at: time_str(&s["started_at"]),
        finished_at: time_str(&s["finished_at"]),
        exit_code: s["exit_code"].as_i64().unwrap() as i32,
        image: s["image"].as_str().unwrap().to_string(),
        image_ref: s["image_ref"].as_str().unwrap().to_string(),
        restart_count: s["restart_count"].as_u64().unwrap() as u32,
        reason: s["reason"].as_str().unwrap().to_string(),
        message: s["message"].as_str().unwrap().to_string(),
        resources: s
            .get("resources")
            .filter(|r| !r.is_null())
            .map(|r| RuntimeResources {
                cpu_request: quantity(&r["CPURequest"]),
                cpu_limit: quantity(&r["CPULimit"]),
                memory_request: quantity(&r["MemoryRequest"]),
                memory_limit: quantity(&r["MemoryLimit"]),
            }),
        user: s.get("user").filter(|u| !u.is_null()).map(|u| {
            u.get("Linux")
                .filter(|l| !l.is_null())
                .map(|l| LinuxContainerUser {
                    uid: l["UID"].as_i64().unwrap(),
                    gid: l["GID"].as_i64().unwrap(),
                    supplemental_groups: Some(
                        l["SupplementalGroups"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|g| g.as_i64().unwrap())
                            .collect(),
                    ),
                })
        }),
    }
}

/// Drop what only differs in representation: `{}` for `lastState` /
/// `resources`, empty image fields, null lists.
fn normalise(v: &mut Value) {
    match v {
        Value::Array(a) => a.iter_mut().for_each(normalise),
        Value::Object(m) => {
            // Go emits a zero metav1.Time as an explicit `null`.
            m.retain(|_, x| !x.is_null());
            for key in ["lastState", "resources"] {
                if m.get(key).is_some_and(|x| x == &json!({})) {
                    m.remove(key);
                }
            }
            for key in ["image", "imageID", "containerID"] {
                if m.get(key).is_some_and(|x| x == &json!("")) {
                    m.remove(key);
                }
            }
            m.values_mut().for_each(normalise);
        }
        _ => {}
    }
}

fn statuses(v: &Value) -> Vec<ContainerStatus> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|s| serde_json::from_value(s.clone()).unwrap())
                .collect()
        })
        .unwrap_or_default()
}

fn run(c: &Value) -> Value {
    let pod: Pod = serde_json::from_value(c["pod"].clone()).unwrap();
    let spec = pod.spec.clone().unwrap();
    let runtime: Vec<RuntimeStatus> = c["statuses"]
        .as_array()
        .unwrap()
        .iter()
        .map(runtime_status)
        .collect();
    let prev = &c["previous"];
    let reasons: HashMap<String, StartFailure> = c["reasons"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                StartFailure {
                    err: v["err"].as_str().unwrap().to_string(),
                    message: v["msg"].as_str().unwrap().to_string(),
                },
            )
        })
        .collect();
    let lookup = |name: &str| reasons.get(name).cloned();
    let ephemeral: Vec<Container> = c["pod"]["spec"]["ephemeralContainers"]
        .as_array()
        .map(|a| {
            a.iter()
                .map(|e| serde_json::from_value(e.clone()).unwrap())
                .collect()
        })
        .unwrap_or_default();
    let init = spec.init_containers.clone().unwrap_or_default();
    let has_init = !init.is_empty();
    let call = |previous: &Vec<ContainerStatus>, containers: &[Container], is_init: bool| {
        let ctx = ConvertContext {
            pod: &pod,
            runtime_statuses: &runtime,
            previous,
            start_failure: &lookup,
            supports_rro: c["supports_rro"].as_bool().unwrap(),
            ephemeral: &ephemeral,
        };
        serde_json::to_value(convert_to_api_container_statuses(
            &ctx, containers, has_init, is_init,
        ))
        .unwrap()
    };
    let mut out = json!({
        "id": c["id"],
        "containerStatuses": call(&statuses(&prev["containerStatuses"]), &spec.containers, false),
        "initContainerStatuses": call(&statuses(&prev["initContainerStatuses"]), &init, true),
        "ephemeralContainerStatuses": call(&statuses(&prev["ephemeralContainerStatuses"]), &ephemeral, false),
    });
    normalise(&mut out);
    out
}

fn norm_expected(e: &Value) -> Value {
    let mut e = e.clone();
    for k in [
        "containerStatuses",
        "initContainerStatuses",
        "ephemeralContainerStatuses",
    ] {
        if e[k].is_null() {
            e[k] = json!([]);
        }
    }
    normalise(&mut e);
    e
}

#[test]
fn containerstatus_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() >= 3000, "corpus too small: {}", cases.len());
    let want: HashMap<String, &Value> = expected
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["id"].as_str().unwrap().to_string(), e))
        .collect();

    let want_n: HashMap<String, Value> = want
        .iter()
        .map(|(k, v)| (k.clone(), norm_expected(v)))
        .collect();
    let mut mismatches: Vec<Value> = Vec::new();
    for c in cases {
        let id = c["id"].as_str().unwrap();
        let got = run(c);
        if got != want_n[id] {
            mismatches.push(json!({"id": id, "upstream": want_n[id], "rust": got}));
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
