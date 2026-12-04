//! Differential test against upstream `pkg/kubelet/allocation`, the status
//! manager's resize conditions and `pkg/kubelet/events` resize messages.
//! Inputs, expected outputs and known divergences live in
//! `conformance/oracle/allocation/` (see its ORACLE.md); expected.json is
//! produced by real Go via `conformance/oracle/regen.sh allocation`.
//!
//! Set `ORACLE_DUMP=<path>` to write every mismatch (id, upstream, rust) as
//! JSON instead of failing, to triage new divergences.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Map, Value};

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::ResourceList;
use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference, Pod, PodCondition};
use kubernetes_rs_common::types::ResourceRequirements as PodRR;
use kubernetes_rs_kubelet::allocation::manager::{
    Gates, Manager, PodAdmitHandler, ResizeConfig, ResizeDeps, SwapBehavior,
    TRIGGER_REASON_POD_UPDATED,
};
use kubernetes_rs_kubelet::allocation::resize_status::{
    InMemoryResizeConditionManager, ResizeConditionManager, POD_RESIZE_IN_PROGRESS,
    POD_RESIZE_PENDING,
};
use kubernetes_rs_kubelet::events::{self, EventSink};
use kubernetes_rs_kubelet::lifecycle_predicate::{PodAdmitAttributes, PodAdmitResult};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/allocation")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

fn pod(v: &Value) -> Pod {
    serde_json::from_value(v.clone()).unwrap()
}

fn canon(m: &Option<HashMap<String, String>>) -> Value {
    let mut out = Map::new();
    for (k, v) in m.iter().flatten() {
        let c = Quantity::parse(v)
            .map(|q| q.canonical_string())
            .unwrap_or_else(|_| v.clone());
        out.insert(k.clone(), json!(c));
    }
    Value::Object(out)
}

fn res(r: &PodRR) -> Value {
    json!({"requests": canon(&r.requests), "limits": canon(&r.limits)})
}

fn summarize(p: &Pod) -> Value {
    let mut containers = Map::new();
    if let Some(spec) = p.spec.as_ref() {
        for c in spec
            .containers
            .iter()
            .chain(spec.init_containers.iter().flatten())
        {
            containers.insert(
                c.name.clone(),
                c.resources
                    .as_ref()
                    .map(res)
                    .unwrap_or_else(|| json!({"requests": {}, "limits": {}})),
            );
        }
    }
    let pod_level = p
        .spec
        .as_ref()
        .and_then(|s| s.resources.as_ref())
        .map(res)
        .unwrap_or(Value::Null);
    json!({"containers": containers, "pod_level": pod_level})
}

fn conds(cs: &[PodCondition]) -> Value {
    Value::Array(
        cs.iter()
            .map(|c| {
                json!({
                    "type": c.condition_type,
                    "status": c.status,
                    "reason": c.reason.clone().unwrap_or_default(),
                    "message": c.message.clone().unwrap_or_default(),
                    "observed_generation": c.observed_generation.unwrap_or(0),
                })
            })
            .collect(),
    )
}

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<Value>>,
}

#[async_trait]
impl EventSink for Recorder {
    async fn event(
        &self,
        _involved: &ObjectReference,
        _source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> kubernetes_rs_common::Result<()> {
        let t = match event_type {
            EventType::Normal => "Normal",
            EventType::Warning => "Warning",
        };
        self.events
            .lock()
            .unwrap()
            .push(json!({"type": t, "reason": reason, "message": message}));
        Ok(())
    }
}

struct CpuLimitHandler(i64);

impl PodAdmitHandler for CpuLimitHandler {
    fn admit(&self, attrs: &PodAdmitAttributes<'_>) -> PodAdmitResult {
        let milli = |p: &Pod| -> i64 {
            p.spec
                .iter()
                .flat_map(|s| s.containers.iter())
                .filter_map(|c| c.resources.as_ref()?.requests.as_ref()?.get("cpu").cloned())
                .filter_map(|v| Quantity::parse(&v).ok())
                .map(|q| q.milli_value() as i64)
                .sum()
        };
        let total: i64 = milli(attrs.pod) + attrs.other_pods.iter().map(milli).sum::<i64>();
        if total > self.0 {
            return PodAdmitResult {
                admit: false,
                reason: "OutOfcpu".into(),
                message: format!("total cpu {total} > {}", self.0),
            };
        }
        PodAdmitResult {
            admit: true,
            ..Default::default()
        }
    }
}

fn rl(v: &Value) -> ResourceList {
    v.as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), Quantity::parse(v.as_str().unwrap()).unwrap()))
        .collect()
}

async fn run_scenario(c: &Value) -> Value {
    let g = &c["gates"];
    let gates = Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: g["plr"].as_bool().unwrap_or(false),
    };
    let mut m = Manager::new_in_memory(gates);
    m.set_resize_config(ResizeConfig {
        cpu_manager_policy: c["cpu_policy"].as_str().unwrap().to_string(),
        memory_manager_policy: c["memory_policy"].as_str().unwrap().to_string(),
        node_allocatable_absolute: rl(&c["allocatable"]),
        in_place_pod_vertical_scaling_exclusive_cpus: g["exclusive_cpus"]
            .as_bool()
            .unwrap_or(false),
        in_place_pod_vertical_scaling_exclusive_memory: g["exclusive_memory"]
            .as_bool()
            .unwrap_or(false),
        // `MemoryManager` is GA (locked on) in 1.35.
        memory_manager: true,
    });
    if let Some(limit) = c["cpu_admit_limit_milli"].as_i64() {
        m.add_pod_admit_handlers(vec![Arc::new(CpuLimitHandler(limit))]);
    }

    let pods: Vec<Pod> = c["pods"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| pod(&p["pod"]))
        .collect();
    let by_uid: Arc<HashMap<String, Pod>> = Arc::new(
        pods.iter()
            .map(|p| (p.metadata.uid.clone(), p.clone()))
            .collect(),
    );
    let status = Arc::new(InMemoryResizeConditionManager::new());
    let recorder = Arc::new(Recorder::default());
    let triggers: Arc<Mutex<Vec<String>>> = Default::default();
    let swap: HashMap<String, String> = c["swap"]
        .as_object()
        .map(|o| {
            o.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                .collect()
        })
        .unwrap_or_default();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: Some(recorder.clone()),
        trigger_pod_sync: Some({
            let t = triggers.clone();
            Arc::new(move |p: &Pod| t.lock().unwrap().push(p.metadata.uid.clone()))
        }),
        get_active_pods: Some({
            let pods = pods.clone();
            Arc::new(move || pods.clone())
        }),
        get_pod_by_uid: Some({
            let b = by_uid.clone();
            Arc::new(move |u: &str| b.get(u).cloned())
        }),
        sources_ready: Some(Arc::new(|| true)),
        swap_behavior: Some(Arc::new(move |_p, container| {
            match swap.get(&container.name).map(String::as_str) {
                Some("LimitedSwap") => SwapBehavior::LimitedSwap,
                _ => SwapBehavior::NoSwap,
            }
        })),
    });

    for pc in c["pods"].as_array().unwrap() {
        if pc["no_allocation"].as_bool().unwrap_or(false) {
            continue;
        }
        let a = if pc["allocated"].is_null() {
            pod(&pc["pod"])
        } else {
            pod(&pc["allocated"])
        };
        m.set_allocated_resources(&a).unwrap();
    }
    let mut before = Map::new();
    for p in &pods {
        let (out, updated) = m.update_pod_from_allocation(p);
        before.insert(
            p.metadata.uid.clone(),
            json!({"updated": updated, "resources": summarize(&out)}),
        );
    }
    for uid in c["pending_order"].as_array().into_iter().flatten() {
        let p = &by_uid[uid.as_str().unwrap()];
        status.set_pod_resize_pending_condition(
            &p.metadata.uid,
            "Deferred",
            "pending",
            p.metadata.generation.unwrap_or(0),
        );
        std::thread::sleep(Duration::from_millis(3));
    }
    for uid in c["push"].as_array().into_iter().flatten() {
        m.push_pending_resize(uid.as_str().unwrap());
    }
    let has_pending_after_push = m.has_pending_resizes();
    if c["retry"].as_bool().unwrap_or(false) {
        m.retry_pending_resizes(TRIGGER_REASON_POD_UPDATED).await;
    }

    let mut after = Map::new();
    for p in &pods {
        let uid = &p.metadata.uid;
        let mut allocated = Map::new();
        if let Some(spec) = p.spec.as_ref() {
            for ctr in spec
                .containers
                .iter()
                .chain(spec.init_containers.iter().flatten())
            {
                if let Some(r) = m.get_container_resource_allocation(uid, &ctr.name) {
                    allocated.insert(ctr.name.clone(), res(&r));
                }
            }
        }
        let (pod_level, found) = match m.get_pod_level_resource_allocation(uid) {
            Some(Some(r)) => (res(&r), true),
            Some(None) => (Value::Null, true),
            None => (Value::Null, false),
        };
        after.insert(
            uid.clone(),
            json!({
                "conditions": conds(&status.get_pod_resize_conditions(uid)),
                "allocated": allocated,
                "pod_level": pod_level,
                "pod_level_found": found,
                "deferred": status.is_pod_resize_deferred(uid),
                "infeasible": status.is_pod_resize_infeasible(uid),
            }),
        );
    }
    let events = recorder.events.lock().unwrap().clone();
    let triggers = triggers.lock().unwrap().clone();
    json!({
        "before": before,
        "has_pending_after_push": has_pending_after_push,
        "triggers": triggers,
        "events": events,
        "after": after,
        "has_pending_after": m.has_pending_resizes(),
    })
}

/// Mutable kubelet view shared with the manager's injected closures.
#[derive(Default)]
struct World {
    by_uid: HashMap<String, Pod>,
    active: Vec<Pod>,
    known: BTreeMap<String, Pod>,
    ready: bool,
}

impl World {
    fn set(&mut self, p: Pod) {
        let uid = p.metadata.uid.clone();
        self.by_uid.insert(uid.clone(), p.clone());
        self.known.insert(uid.clone(), p.clone());
        match self.active.iter_mut().find(|a| a.metadata.uid == uid) {
            Some(slot) => *slot = p,
            None => self.active.push(p),
        }
    }
}

fn pod_snapshot(m: &Manager, status: &InMemoryResizeConditionManager, p: &Pod) -> Value {
    let uid = &p.metadata.uid;
    let mut allocated = Map::new();
    if let Some(spec) = p.spec.as_ref() {
        for ctr in spec
            .containers
            .iter()
            .chain(spec.init_containers.iter().flatten())
        {
            if let Some(r) = m.get_container_resource_allocation(uid, &ctr.name) {
                allocated.insert(ctr.name.clone(), res(&r));
            }
        }
    }
    let (pod_level, found) = match m.get_pod_level_resource_allocation(uid) {
        Some(Some(r)) => (res(&r), true),
        Some(None) => (Value::Null, true),
        None => (Value::Null, false),
    };
    json!({
        "conditions": conds(&status.get_pod_resize_conditions(uid)),
        "allocated": allocated,
        "pod_level": pod_level,
        "pod_level_found": found,
        "deferred": status.is_pod_resize_deferred(uid),
        "infeasible": status.is_pod_resize_infeasible(uid),
    })
}

/// Multi-step manager lifecycle (see `runLifecycle` in oracle.go).
async fn run_lifecycle(c: &Value) -> Value {
    let g = &c["gates"];
    let gates = Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: g["plr"].as_bool().unwrap_or(false),
    };
    let mut m = Manager::new_in_memory(gates);
    m.set_resize_config(ResizeConfig {
        cpu_manager_policy: c["cpu_policy"].as_str().unwrap().to_string(),
        memory_manager_policy: c["memory_policy"].as_str().unwrap().to_string(),
        node_allocatable_absolute: rl(&c["allocatable"]),
        in_place_pod_vertical_scaling_exclusive_cpus: false,
        in_place_pod_vertical_scaling_exclusive_memory: false,
        memory_manager: true,
    });
    if let Some(limit) = c["cpu_admit_limit_milli"].as_i64() {
        m.add_pod_admit_handlers(vec![Arc::new(CpuLimitHandler(limit))]);
    }
    let world = Arc::new(Mutex::new(World {
        ready: true,
        ..Default::default()
    }));
    for pc in c["pods"].as_array().unwrap() {
        world.lock().unwrap().set(pod(&pc["pod"]));
    }
    let status = Arc::new(InMemoryResizeConditionManager::new());
    let recorder = Arc::new(Recorder::default());
    let triggers: Arc<Mutex<Vec<String>>> = Default::default();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: Some(recorder.clone()),
        trigger_pod_sync: Some({
            let t = triggers.clone();
            Arc::new(move |p: &Pod| t.lock().unwrap().push(p.metadata.uid.clone()))
        }),
        get_active_pods: Some({
            let w = world.clone();
            Arc::new(move || w.lock().unwrap().active.clone())
        }),
        get_pod_by_uid: Some({
            let w = world.clone();
            Arc::new(move |u: &str| w.lock().unwrap().by_uid.get(u).cloned())
        }),
        sources_ready: Some({
            let w = world.clone();
            Arc::new(move || w.lock().unwrap().ready)
        }),
        swap_behavior: Some(Arc::new(|_p, _c| SwapBehavior::NoSwap)),
    });
    for pc in c["pods"].as_array().unwrap() {
        let a = if pc["allocated"].is_null() {
            pod(&pc["pod"])
        } else {
            pod(&pc["allocated"])
        };
        m.set_allocated_resources(&a).unwrap();
    }
    for uid in c["pending_order"].as_array().into_iter().flatten() {
        let p = world.lock().unwrap().by_uid[uid.as_str().unwrap()].clone();
        status.set_pod_resize_pending_condition(
            &p.metadata.uid,
            "Deferred",
            "pending",
            p.metadata.generation.unwrap_or(0),
        );
        std::thread::sleep(Duration::from_millis(3));
    }

    let mut steps = Vec::new();
    for st in c["steps"].as_array().unwrap() {
        triggers.lock().unwrap().clear();
        recorder.events.lock().unwrap().clear();
        let op = st["op"].as_str().unwrap();
        let uid = st["uid"].as_str().unwrap_or("");
        let mut extra = Map::new();
        match op {
            "set_ready" => world.lock().unwrap().ready = st["ready"].as_bool().unwrap_or(false),
            "push" => m.push_pending_resize(uid),
            "retry" => {
                m.retry_pending_resizes(TRIGGER_REASON_POD_UPDATED).await;
            }
            "set_pod" => world.lock().unwrap().set(pod(&st["pod"])),
            "set_allocated" => m.set_allocated_resources(&pod(&st["pod"])).unwrap(),
            "drop_pod" => {
                let mut w = world.lock().unwrap();
                w.by_uid.remove(uid);
                w.active.retain(|p| p.metadata.uid != uid);
            }
            "remove_pod" => m.remove_pod(uid),
            "remove_orphaned" => {
                let rem: HashSet<String> = st["remaining"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|u| u.as_str().unwrap().to_string())
                    .collect();
                m.remove_orphaned_pods(&rem);
            }
            "add_pod" => {
                let act: Vec<Pod> = {
                    let w = world.lock().unwrap();
                    st["active"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|u| w.by_uid.get(u.as_str().unwrap()).cloned())
                        .collect()
                };
                let p = pod(&st["pod"]);
                let (ok, reason, message) = m.add_pod(&act, &p);
                extra.insert(
                    "admit".into(),
                    json!({"ok": ok, "reason": reason, "message": message}),
                );
                let mut w = world.lock().unwrap();
                if ok {
                    w.set(p);
                } else {
                    w.known.insert(p.metadata.uid.clone(), p);
                }
            }
            other => panic!("bad step {other}"),
        }
        let pods: Map<String, Value> = {
            let w = world.lock().unwrap();
            w.known
                .iter()
                .map(|(u, p)| (u.clone(), pod_snapshot(&m, &status, p)))
                .collect()
        };
        steps.push(json!({
            "op": op,
            "extra": extra,
            "triggers": triggers.lock().unwrap().clone(),
            "events": recorder.events.lock().unwrap().clone(),
            "has_pending": m.has_pending_resizes(),
            "pods": pods,
        }));
    }
    json!({"steps": steps})
}

fn find(cs: &[PodCondition], t: &str) -> Option<PodCondition> {
    cs.iter().find(|c| c.condition_type == t).cloned()
}

fn transition(prev: &Option<PodCondition>, cur: &Option<PodCondition>) -> &'static str {
    match (prev, cur) {
        (_, None) => "none",
        (Some(p), Some(c)) if p.last_transition_time == c.last_transition_time => "same",
        _ => "new",
    }
}

fn run_conditions(c: &Value) -> Value {
    let sm = InMemoryResizeConditionManager::new();
    let mut steps = Vec::new();
    let mut uids: HashSet<String> = HashSet::new();
    for op in c["ops"].as_array().unwrap() {
        let uid = op["uid"].as_str().unwrap();
        uids.insert(uid.to_string());
        let prev_p = find(&sm.get_pod_resize_conditions(uid), POD_RESIZE_PENDING);
        let prev_i = find(&sm.get_pod_resize_conditions(uid), POD_RESIZE_IN_PROGRESS);
        std::thread::sleep(Duration::from_millis(3));
        let reason = op["reason"].as_str().unwrap_or("");
        let message = op["message"].as_str().unwrap_or("");
        let gen = op["gen"].as_i64().unwrap_or(0);
        let ret: Vec<Value> = match op["op"].as_str().unwrap() {
            "set_pending" => vec![json!(
                sm.set_pod_resize_pending_condition(uid, reason, message, gen)
            )],
            "set_in_progress" => {
                let (g, ch) = sm.set_pod_resize_in_progress_condition(uid, reason, message, gen);
                vec![json!(g), json!(ch)]
            }
            "clear_pending" => {
                sm.clear_pod_resize_pending_condition(uid);
                vec![]
            }
            "clear_in_progress" => {
                let (g, ok) = sm.clear_pod_resize_in_progress_condition(uid);
                vec![json!(g), json!(ok)]
            }
            "backfill" => {
                let pods: Vec<Pod> = op["pods"].as_array().unwrap().iter().map(pod).collect();
                for p in &pods {
                    uids.insert(p.metadata.uid.clone());
                }
                sm.backfill_pod_resize_conditions(&pods);
                vec![]
            }
            other => panic!("bad op {other}"),
        };
        let cs = sm.get_pod_resize_conditions(uid);
        steps.push(json!({
            "ret": ret,
            "conditions": conds(&cs),
            "pending_transition": transition(&prev_p, &find(&cs, POD_RESIZE_PENDING)),
            "in_progress_transition": transition(&prev_i, &find(&cs, POD_RESIZE_IN_PROGRESS)),
            "deferred": sm.is_pod_resize_deferred(uid),
            "infeasible": sm.is_pod_resize_infeasible(uid),
        }));
    }
    let mut ids: Vec<_> = uids.into_iter().collect();
    ids.sort();
    let final_: BTreeMap<String, Value> = ids
        .into_iter()
        .map(|u| {
            let v = conds(&sm.get_pod_resize_conditions(&u));
            (u, v)
        })
        .collect();
    json!({"steps": steps, "final": final_})
}

fn run_event_msgs(c: &Value) -> Value {
    let p = pod(&c["pod"]);
    let gen = c["generation"].as_i64().unwrap_or(0);
    let reason = c["reason"].as_str().unwrap_or("");
    let message = c["message"].as_str().unwrap_or("");
    json!({
        "completed": events::pod_resize_completed_msg(&p, gen),
        "started": events::pod_resize_started_msg(&p, gen),
        "error": events::pod_resize_error_msg(&p, gen, message),
        "pending": events::pod_resize_pending_msg(&p, reason, message, gen),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn allocation_matches_upstream() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let cases = cases.as_array().unwrap();
    assert!(cases.len() > 300, "corpus too small: {}", cases.len());

    let mut mismatches: Vec<Value> = Vec::new();
    for c in cases {
        let id = c["id"].as_str().unwrap();
        let got = match c["kind"].as_str().unwrap() {
            "scenario" => run_scenario(c).await,
            "lifecycle" => run_lifecycle(c).await,
            "conditions" => run_conditions(c),
            "event_msgs" => run_event_msgs(c),
            k => panic!("bad kind {k}"),
        };
        let want = expected[id].clone();
        // Go omits nothing here, but normalise through JSON so `null` and
        // numeric forms compare the same way on both sides.
        if got != want {
            mismatches.push(json!({"id": id, "upstream": want, "rust": got}));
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
        failures.join("\n").chars().take(20000).collect::<String>()
    );
}
