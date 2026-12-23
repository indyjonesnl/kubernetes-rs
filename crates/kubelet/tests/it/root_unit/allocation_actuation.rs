//! Tests for in-place resize actuation (`allocation::actuation` and
//! `ResizeLifecycle::sync_pod_resize`), ported from the resize cases of
//! `TestComputePodActions` / `TestDoPodResizeAction` /
//! `TestIsPodResizeInProgress` (pkg/kubelet/kuberuntime/kuberuntime_manager_test.go)
//! and the in-progress/completed/error flow of `syncPod`
//! (pkg/kubelet/kubelet_test.go).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::json;

use kubernetes_rs_common::resources::{Container, EventSource, EventType, ObjectReference, Pod};
use kubernetes_rs_kubelet::allocation::actuation::*;
use kubernetes_rs_kubelet::allocation::manager::{Gates, Manager, ResizeConfig, ResizeDeps};
use kubernetes_rs_kubelet::allocation::resize_status::{
    InMemoryResizeConditionManager, ResizeConditionManager, POD_RESIZE_IN_PROGRESS,
};
use kubernetes_rs_kubelet::allocation::state::StateMemory;
use kubernetes_rs_kubelet::allocation::wiring::ResizeLifecycle;
use kubernetes_rs_kubelet::events::EventSink;

fn pod_with(containers: serde_json::Value) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": "u1", "name": "p", "namespace": "ns", "generation": 3},
        "spec": {"containers": containers}
    }))
    .unwrap()
}

fn c(name: &str, cpu_req: &str, cpu_lim: &str, mem_req: &str, mem_lim: &str) -> serde_json::Value {
    json!({"name": name, "image": "i", "resources": {
        "requests": {"cpu": cpu_req, "memory": mem_req},
        "limits": {"cpu": cpu_lim, "memory": mem_lim}}})
}

fn running(names: &[&str]) -> HashSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

/// Records what the runtime was asked to apply, optionally failing.
#[derive(Default)]
struct FakeRuntime {
    calls: Mutex<Vec<(String, ContainerResources)>>,
    fail: Mutex<bool>,
    ids: Mutex<Vec<Option<String>>>,
    usage: Mutex<HashMap<String, u64>>,
}

#[async_trait]
impl ContainerResizer for FakeRuntime {
    async fn update_container_resources(
        &self,
        _pod: &Pod,
        container: &Container,
        container_id: Option<&str>,
    ) -> Result<(), String> {
        self.ids
            .lock()
            .unwrap()
            .push(container_id.map(str::to_string));
        if *self.fail.lock().unwrap() {
            return Err("runtime said no".to_string());
        }
        self.calls.lock().unwrap().push((
            container.name.clone(),
            container_resources_from_requirements(container.resources.as_ref()),
        ));
        Ok(())
    }
    async fn kill_container_for_resize(
        &self,
        _pod: &Pod,
        _container_name: &str,
        _container_id: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }
    async fn container_memory_usage(&self, _pod: &Pod) -> Result<HashMap<String, u64>, String> {
        Ok(self.usage.lock().unwrap().clone())
    }
}

fn actuated_with(pod: &Pod) -> StateMemory {
    let st = StateMemory::new(None);
    init_actuated_for_new_pod(&st, pod);
    st
}

// --- compute_pod_resize_actions ------------------------------------------------

#[test]
fn no_difference_means_no_actions() {
    let p = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&p);
    assert!(
        compute_pod_resize_actions(&p, true, &running(&["a"]), &HashMap::new(), &st).is_empty()
    );
}

#[test]
fn only_running_resizable_containers_are_considered() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    assert!(compute_pod_resize_actions(&new, true, &running(&[]), &HashMap::new(), &st).is_empty());
    // A plain init container is not resizable even when running.
    let mut init = new.clone();
    init.spec.as_mut().unwrap().containers.clear();
    init.spec.as_mut().unwrap().init_containers = Some(vec![serde_json::from_value(c(
        "i1", "2", "2", "1Gi", "1Gi",
    ))
    .unwrap()]);
    assert!(
        compute_pod_resize_actions(&init, true, &running(&["i1"]), &HashMap::new(), &st).is_empty()
    );
}

#[test]
fn static_pods_and_disabled_scaling_get_no_actions() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    assert!(
        compute_pod_resize_actions(&new, false, &running(&["a"]), &HashMap::new(), &st).is_empty()
    );
}

#[test]
fn cpu_increase_is_a_cpu_update_with_current_actuated_values() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    let a = compute_pod_resize_actions(&new, true, &running(&["a"]), &HashMap::new(), &st);
    assert!(a.memory.is_empty() && a.restart.is_empty());
    assert_eq!(a.cpu.len(), 1);
    assert_eq!(a.cpu[0].desired.cpu_limit, 2000);
    assert_eq!(a.cpu[0].current().cpu_limit, 1000);
}

/// `markContainerForUpdate`: decreases are prepended, increases appended, so
/// decreases are applied first.
#[test]
fn decreases_sort_before_increases() {
    let old = pod_with(json!([
        c("up", "1", "1", "1Gi", "1Gi"),
        c("down", "2", "2", "1Gi", "1Gi")
    ]));
    let st = actuated_with(&old);
    let new = pod_with(json!([
        c("up", "2", "2", "1Gi", "1Gi"),
        c("down", "1", "1", "1Gi", "1Gi")
    ]));
    let a = compute_pod_resize_actions(&new, true, &running(&["up", "down"]), &HashMap::new(), &st);
    let names: Vec<_> = a.cpu.iter().map(|u| u.container.name.as_str()).collect();
    assert_eq!(names, ["down", "up"]);
}

#[test]
fn restart_container_policy_restarts_instead_of_updating() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let mut new = pod_with(json!([c("a", "1", "1", "2Gi", "2Gi")]));
    new.spec.as_mut().unwrap().containers[0].resize_policy = Some(vec![serde_json::from_value(
        json!({"resourceName": "memory", "restartPolicy": "RestartContainer"}),
    )
    .unwrap()]);
    let a = compute_pod_resize_actions(&new, true, &running(&["a"]), &HashMap::new(), &st);
    assert_eq!(a.restart, ["a"]);
    assert!(a.memory.is_empty());
}

#[test]
fn missing_actuated_record_is_treated_as_zero() {
    let p = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = StateMemory::new(None);
    let a = compute_pod_resize_actions(&p, true, &running(&["a"]), &HashMap::new(), &st);
    assert_eq!(a.cpu.len(), 1);
    assert_eq!(a.memory.len(), 1);
}

// --- is_pod_resize_in_progress ---------------------------------------------------

#[test]
fn in_progress_until_actuated_matches_allocated() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    assert!(is_pod_resize_in_progress(&new, &running(&["a"]), &st));
    // Not running: sized correctly when (re)started.
    assert!(!is_pod_resize_in_progress(&new, &running(&[]), &st));
    set_actuated_container_resources(&st, "u1", &new.spec.as_ref().unwrap().containers[0]).unwrap();
    assert!(!is_pod_resize_in_progress(&new, &running(&["a"]), &st));
}

/// `PodResizeDurationMilliseconds` observations (nextest runs one test per
/// process).
fn resize_durations(success: &str) -> u64 {
    kubernetes_rs_kubelet::allocation::resize_metrics::POD_RESIZE_DURATION_MILLISECONDS
        .with_label_values(&[success])
        .get_sample_count()
}

// --- do_pod_resize_action -----------------------------------------------------------

#[tokio::test]
async fn memory_is_resized_before_cpu_and_actuated_follows_each_step() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "2Gi", "2Gi")]));
    let mut actions =
        compute_pod_resize_actions(&new, true, &running(&["a"]), &HashMap::new(), &st);
    let rt = FakeRuntime::default();
    do_pod_resize_action(&st, &rt, &new, &mut actions)
        .await
        .unwrap();
    assert_eq!(resize_durations("true"), 1);

    let calls = rt.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    // Memory step: new memory, old cpu (updatePodContainerResources).
    assert_eq!(calls[0].1.memory_limit, 2 << 30);
    assert_eq!(calls[0].1.cpu_limit, 1000);
    // CPU step: new cpu, now-current (new) memory.
    assert_eq!(calls[1].1.cpu_limit, 2000);
    assert_eq!(calls[1].1.memory_limit, 2 << 30);
    // Everything actuated at the end.
    assert!(!is_pod_resize_in_progress(&new, &running(&["a"]), &st));
}

#[tokio::test]
async fn the_runtime_is_given_the_container_id_of_the_pod_status() {
    // doPodResizeAction passes kubeContainerStatus.ID (kuberuntime_manager.go
    // :738, :1106): the exact container the status reports, never a lookup.
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    let ids = HashMap::from([("a".to_string(), "cid-live".to_string())]);
    let mut actions = compute_pod_resize_actions(&new, true, &running(&["a"]), &ids, &st);
    let rt = FakeRuntime::default();
    do_pod_resize_action(&st, &rt, &new, &mut actions)
        .await
        .unwrap();
    assert_eq!(
        rt.ids.lock().unwrap().clone(),
        vec![Some("cid-live".to_string())]
    );
}

#[tokio::test]
async fn runtime_error_aborts_and_leaves_actuated_untouched() {
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    let mut actions =
        compute_pod_resize_actions(&new, true, &running(&["a"]), &HashMap::new(), &st);
    let rt = FakeRuntime::default();
    *rt.fail.lock().unwrap() = true;
    let err = do_pod_resize_action(&st, &rt, &new, &mut actions)
        .await
        .unwrap_err();
    assert_eq!(err, "runtime said no");
    assert_eq!(resize_durations("false"), 1);
    assert!(is_pod_resize_in_progress(&new, &running(&["a"]), &st));
}

/// `validateMemoryResizeAction`: a limit below current usage is refused
/// before anything is applied.
#[tokio::test]
async fn memory_limit_below_usage_is_refused_up_front() {
    let old = pod_with(json!([c("a", "1", "1", "2Gi", "2Gi")]));
    let st = actuated_with(&old);
    let new = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    let mut actions =
        compute_pod_resize_actions(&new, true, &running(&["a"]), &HashMap::new(), &st);
    let rt = FakeRuntime::default();
    rt.usage.lock().unwrap().insert("a".into(), 1_500_000_000);
    let err = do_pod_resize_action(&st, &rt, &new, &mut actions)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        "cannot decrease memory limits: attempting to set container \"a\" memory limit (1073741824) below current usage (1500000000)"
    );
    assert!(rt.calls.lock().unwrap().is_empty());
}

// --- ResizeLifecycle::sync_pod_resize ------------------------------------------------

#[derive(Default)]
struct LogSink(Mutex<Vec<(EventType, String)>>);

#[async_trait]
impl EventSink for LogSink {
    async fn event(
        &self,
        _i: &ObjectReference,
        _s: &EventSource,
        t: EventType,
        reason: &str,
        _m: &str,
    ) -> kubernetes_rs_common::Result<()> {
        self.0.lock().unwrap().push((t, reason.to_string()));
        Ok(())
    }
}

struct Fx {
    lc: ResizeLifecycle,
    sink: Arc<LogSink>,
}

fn fx() -> Fx {
    let gates = Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: false,
    };
    let sink = Arc::new(LogSink::default());
    let conditions: Arc<dyn ResizeConditionManager> =
        Arc::new(InMemoryResizeConditionManager::new());
    let mut m = Manager::new_in_memory(gates);
    m.set_resize_config(ResizeConfig::default());
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(conditions.clone()),
        recorder: Some(sink.clone()),
        ..Default::default()
    });
    let lc = ResizeLifecycle::new(
        Arc::new(m),
        conditions,
        Arc::new(StateMemory::new(None)),
        sink.clone(),
        Default::default(),
        gates,
    );
    Fx { lc, sink }
}

#[tokio::test]
async fn resize_is_applied_then_completed_on_the_next_sync() {
    let f = fx();
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    f.lc.init_actuated_if_new(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    // handle_pod_resources_resize set the in-progress condition.
    f.lc.conditions
        .set_pod_resize_in_progress_condition("u1", "", "", 3);
    let rt = FakeRuntime::default();

    // First sync: actions applied; the pod is still reported in progress.
    f.lc.sync_pod_resize(&new, &running(&["a"]), &HashMap::new(), &rt)
        .await
        .unwrap();
    assert_eq!(rt.calls.lock().unwrap().len(), 1);
    assert!(f.sink.0.lock().unwrap().is_empty());

    // Next sync: actuated == allocated, so the resize completes.
    f.lc.sync_pod_resize(&new, &running(&["a"]), &HashMap::new(), &rt)
        .await
        .unwrap();
    assert_eq!(rt.calls.lock().unwrap().len(), 1, "no second update");
    assert!(f.lc.conditions.get_pod_resize_conditions("u1").is_empty());
    assert_eq!(
        *f.sink.0.lock().unwrap(),
        vec![(EventType::Normal, "ResizeCompleted".to_string())]
    );
}

#[tokio::test]
async fn failed_resize_reports_error_once() {
    let f = fx();
    let old = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    f.lc.init_actuated_if_new(&old);
    let new = pod_with(json!([c("a", "2", "2", "1Gi", "1Gi")]));
    let rt = FakeRuntime::default();
    *rt.fail.lock().unwrap() = true;

    f.lc.sync_pod_resize(&new, &running(&["a"]), &HashMap::new(), &rt)
        .await
        .unwrap();
    f.lc.sync_pod_resize(&new, &running(&["a"]), &HashMap::new(), &rt)
        .await
        .unwrap();

    let conds = f.lc.conditions.get_pod_resize_conditions("u1");
    let ip = conds
        .iter()
        .find(|c| c.condition_type == POD_RESIZE_IN_PROGRESS)
        .expect("in progress");
    assert_eq!(ip.reason.as_deref(), Some("Error"));
    assert_eq!(ip.message.as_deref(), Some("runtime said no"));
    assert_eq!(
        *f.sink.0.lock().unwrap(),
        vec![(EventType::Warning, "ResizeError".to_string())],
        "the second failure does not repeat the event"
    );
}

#[tokio::test]
async fn pod_without_resize_does_nothing() {
    let f = fx();
    let p = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    f.lc.init_actuated_if_new(&p);
    let rt = FakeRuntime::default();
    f.lc.sync_pod_resize(&p, &running(&["a"]), &HashMap::new(), &rt)
        .await
        .unwrap();
    assert!(rt.calls.lock().unwrap().is_empty());
    assert!(f.sink.0.lock().unwrap().is_empty());
}

#[test]
fn running_pod_without_record_is_not_initialised() {
    let f = fx();
    let mut p = pod_with(json!([c("a", "1", "1", "1Gi", "1Gi")]));
    p.status = Some(
        serde_json::from_value(json!({"phase": "Running", "containerStatuses": [
            {"name": "a", "ready": true, "restartCount": 0, "image": "i", "imageID": "x",
             "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}}}]}))
        .unwrap(),
    );
    f.lc.init_actuated_if_new(&p);
    assert!(f.lc.actuated.get_pod_resource_info("u1").is_none());
}

// --- HandlePodReconcile: shrink-triggered retry ---------------------------------

fn spec_pod(uid: &str, cpu: &str, status_cpu: Option<&str>) -> Pod {
    let mut p: Pod = serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": uid, "name": uid, "namespace": "ns", "generation": 1},
        "spec": {"nodeName": "n", "containers": [
            {"name": "c", "image": "i", "resources": {"requests": {"cpu": cpu, "memory": "1Gi"}}}]},
        "status": {"phase": "Running"}
    }))
    .unwrap();
    if let Some(s) = status_cpu {
        p.status = Some(
            serde_json::from_value(json!({"phase": "Running", "containerStatuses": [
                {"name": "c", "ready": true, "restartCount": 0, "image": "i", "imageID": "x",
                 "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}},
                 "allocatedResources": {"cpu": s, "memory": "1Gi"},
                 "resources": {"requests": {"cpu": s, "memory": "1Gi"}}}]}))
            .unwrap(),
        );
    }
    p
}

/// Rejects a pod when the cpu requests of it and the other pods exceed 4 cpu
/// (a stand-in for the predicate handler's resource-fit check).
struct CpuFitHandler;

impl kubernetes_rs_kubelet::allocation::manager::PodAdmitHandler for CpuFitHandler {
    fn admit(
        &self,
        attrs: &kubernetes_rs_kubelet::lifecycle_predicate::PodAdmitAttributes<'_>,
    ) -> kubernetes_rs_kubelet::lifecycle_predicate::PodAdmitResult {
        let total: i128 = std::iter::once(attrs.pod)
            .chain(attrs.other_pods.iter())
            .map(|p| kubernetes_rs_kubelet::allocation::manager::get_resource_request(p, "cpu"))
            .sum();
        kubernetes_rs_kubelet::lifecycle_predicate::PodAdmitResult {
            admit: total <= 4000,
            reason: "OutOfcpu".into(),
            message: "not enough cpu".into(),
        }
    }
}

/// A deferred resize is retried when a status-only update shows another pod's
/// requests shrinking, and not for an unchanged status.
#[tokio::test]
async fn status_update_that_shrinks_requests_retries_deferred_resizes() {
    let gates = Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: false,
    };
    let sink = Arc::new(LogSink::default());
    let conditions: Arc<dyn ResizeConditionManager> =
        Arc::new(InMemoryResizeConditionManager::new());
    let pods: Arc<Mutex<HashMap<String, Pod>>> = Default::default();
    let mut m = Manager::new_in_memory(gates);
    m.set_resize_config(ResizeConfig {
        node_allocatable_absolute: [
            (
                "cpu".to_string(),
                kubernetes_rs_common::quantity::Quantity::parse("4").unwrap(),
            ),
            (
                "memory".to_string(),
                kubernetes_rs_common::quantity::Quantity::parse("32Gi").unwrap(),
            ),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    });
    m.add_pod_admit_handlers(vec![Arc::new(CpuFitHandler)]);
    let (p1, p2) = (pods.clone(), pods.clone());
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(conditions.clone()),
        recorder: Some(sink.clone()),
        get_active_pods: Some(Arc::new(move || {
            p1.lock().unwrap().values().cloned().collect()
        })),
        get_pod_by_uid: Some(Arc::new(move |u: &str| p2.lock().unwrap().get(u).cloned())),
        ..Default::default()
    });
    let lc = ResizeLifecycle::new(
        Arc::new(m),
        conditions,
        Arc::new(StateMemory::new(None)),
        sink,
        Default::default(),
        gates,
    );

    // B holds 3 cpu; A wants to grow from 1 to 3 cpu: 3 + 3 > 4 => deferred.
    let b_big = spec_pod("b", "3", Some("3"));
    let a_old = spec_pod("a", "1", None);
    let a_want = spec_pod("a", "3", None);
    lc.manager.set_allocated_resources(&b_big).unwrap();
    lc.manager.set_allocated_resources(&a_old).unwrap();
    pods.lock().unwrap().insert("a".into(), a_want.clone());
    pods.lock().unwrap().insert("b".into(), b_big.clone());
    lc.manager.push_pending_resize("a");
    lc.manager.retry_pending_resizes("test").await;
    assert!(lc.manager.has_pending_resizes(), "deferred");

    // B's allocation shrinks to 1 cpu while its status still reports 3.
    let b_small_alloc = spec_pod("b", "1", Some("3"));
    lc.manager.set_allocated_resources(&b_small_alloc).unwrap();
    let b_status_same = spec_pod("b", "1", Some("3"));
    lc.handle_pod_updated(&b_small_alloc, &b_status_same).await;
    assert!(
        lc.manager.has_pending_resizes(),
        "unchanged status: no retry"
    );

    // The status catches up (3 -> 1): requests shrank, so A's resize is retried.
    let b_status_small = spec_pod("b", "1", Some("1"));
    pods.lock()
        .unwrap()
        .insert("b".into(), b_status_small.clone());
    lc.handle_pod_updated(&b_small_alloc, &b_status_small).await;
    assert!(!lc.manager.has_pending_resizes(), "retried and accepted");
    assert!(!lc.manager.update_pod_from_allocation(&a_want).1);
}
