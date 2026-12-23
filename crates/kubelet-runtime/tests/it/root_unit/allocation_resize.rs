//! Tests for the allocation manager's pending-resize queue, resize conditions
//! and the resize flow (`handle_pod_resources_resize`, `retry_pending_resizes`),
//! ported from `TestSortPendingResizes`, `TestRetryPendingResizes`,
//! `TestHandlePodResourcesResize*` and `TestHandlePodResourcesResizeBind*`
//! (pkg/kubelet/allocation/allocation_manager_test.go) and the resize-status
//! half of the `status` manager (`TestSetPodResizePendingCondition` etc.,
//! pkg/kubelet/status/status_manager_test.go).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::json;

use kubernetes_rs_common::quantity::Quantity;
use kubernetes_rs_common::quota::ResourceList;
use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference, Pod, PodCondition};
use kubernetes_rs_kubelet_core::events::{EventSink, RESIZE_DEFERRED, RESIZE_STARTED};
use kubernetes_rs_kubelet_runtime::allocation::manager::{
    Gates, Manager, PodAdmitHandler, ResizeConfig, ResizeDeps, SwapBehavior, POD_REASON_DEFERRED,
    POD_REASON_INFEASIBLE,
};
use kubernetes_rs_kubelet_runtime::allocation::resize_status::{
    InMemoryResizeConditionManager, ResizeConditionManager, POD_RESIZE_IN_PROGRESS,
    POD_RESIZE_PENDING,
};
use kubernetes_rs_kubelet_runtime::lifecycle_predicate::{PodAdmitAttributes, PodAdmitResult};

// --- Shared helpers ---------------------------------------------------------

fn pod(v: &serde_json::Value) -> Pod {
    serde_json::from_value(v.clone()).unwrap()
}

fn mkpod(uid: &str, name: &str, ns: &str, cpu: &str, mem: &str) -> Pod {
    pod(&json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": uid, "name": name, "namespace": ns},
        "spec": {"containers": [
            {"name": "c1", "image": "i1", "resources": {"requests": {"cpu": cpu, "memory": mem}}}]}
    }))
}

fn node_allocatable(cpu: &str, mem: &str) -> ResourceList {
    [("cpu", cpu), ("memory", mem)]
        .into_iter()
        .map(|(k, v)| (k.to_string(), Quantity::parse(v).unwrap()))
        .collect()
}

fn resize_config() -> ResizeConfig {
    ResizeConfig {
        node_allocatable_absolute: node_allocatable("8", "32Gi"),
        ..Default::default()
    }
}

fn gates(plr: bool) -> Gates {
    Gates {
        in_place_pod_vertical_scaling: true,
        in_place_pod_level_resources_vertical_scaling: plr,
    }
}

fn resize_manager(plr: bool) -> (Manager, Arc<InMemoryResizeConditionManager>) {
    let mut m = Manager::new_in_memory(gates(plr));
    m.set_resize_config(resize_config());
    let status = Arc::new(InMemoryResizeConditionManager::new());
    (m, status)
}

/// Records emitted resize events.
#[derive(Default)]
struct LogSink {
    events: Mutex<Vec<(EventType, String, String)>>,
}

#[async_trait]
impl EventSink for LogSink {
    async fn event(
        &self,
        _involved: &ObjectReference,
        _source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> kubernetes_rs_common::Result<()> {
        self.events
            .lock()
            .unwrap()
            .push((event_type, reason.to_string(), message.to_string()));
        Ok(())
    }
}

fn log_sink() -> (Arc<LogSink>, ResizeDeps) {
    let sink = Arc::new(LogSink::default());
    let deps = ResizeDeps {
        recorder: Some(sink.clone()),
        ..Default::default()
    };
    (sink, deps)
}

/// Admission handler that rejects the pod whenever its first container's
/// memory request exceeds 1Gi.
struct MemoryLimitHandler;

impl PodAdmitHandler for MemoryLimitHandler {
    fn admit(&self, attrs: &PodAdmitAttributes<'_>) -> PodAdmitResult {
        let mem = attrs
            .pod
            .spec
            .as_ref()
            .and_then(|s| s.containers.first())
            .and_then(|c| c.resources.as_ref())
            .and_then(|r| r.requests.as_ref())
            .and_then(|m| m.get("memory"))
            .and_then(|v| Quantity::parse(v).ok())
            .unwrap_or_else(|| {
                Quantity::from_value(0, kubernetes_rs_common::quantity::Format::DecimalSI)
            });
        let limit = Quantity::parse("1Gi").unwrap().value();
        if mem.value() > limit && mem.value() > 0 {
            return PodAdmitResult {
                admit: false,
                reason: "OutOfmemory".into(),
                message: format!(
                    "not enough memory available for pod {}/{}, requested: {}, available: 1Gi",
                    attrs.pod.metadata.namespace.as_deref().unwrap_or(""),
                    attrs.pod.metadata.name,
                    mem.value()
                ),
            };
        }
        PodAdmitResult {
            admit: true,
            ..Default::default()
        }
    }
}

// --- Resize-condition backfill ----------------------------------------------

#[test]
fn resize_status_backfill_restores_pending_and_in_progress() {
    let manager = InMemoryResizeConditionManager::new();
    let pods = vec![
        pod(&json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"uid": "1111", "name": "p", "namespace": "ns"},
            "spec": {"containers": [{"name": "c1", "image": "i"}]},
            "status": {
                "conditions": [
                    {"type": "PodResizePending", "status": "True", "reason": "Deferred",
                     "message": "some-message", "lastTransitionTime": "2026-11-01T00:00:00Z",
                     "observedGeneration": 1},
                    {"type": "PodResizeInProgress", "status": "True", "reason": "",
                     "message": "in-progress", "lastTransitionTime": "2026-11-01T00:00:00Z",
                     "observedGeneration": 1},
                    {"type": "Ready", "status": "True"}
                ]
            }
        })),
        pod(&json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"uid": "2222", "name": "q", "namespace": "ns"},
            "spec": {"containers": [{"name": "c1", "image": "i"}]}
        })),
    ];
    manager.backfill_pod_resize_conditions(&pods);

    // Pending comes first, then in-progress.
    let conditions = manager.get_pod_resize_conditions("1111");
    assert_eq!(conditions.len(), 2);
    assert_eq!(conditions[0].condition_type, POD_RESIZE_PENDING);
    assert_eq!(conditions[0].status, "True");
    assert_eq!(conditions[0].reason.as_deref(), Some("Deferred"));
    assert_eq!(conditions[0].message.as_deref(), Some("some-message"));
    assert_eq!(conditions[0].observed_generation, Some(1));
    assert_eq!(conditions[1].condition_type, POD_RESIZE_IN_PROGRESS);
    assert_eq!(conditions[1].status, "True");
    assert_eq!(conditions[1].reason, None);
    assert_eq!(conditions[1].message.as_deref(), Some("in-progress"));

    // Pod without status conditions: empty.
    assert!(manager.get_pod_resize_conditions("2222").is_empty());
    // Unrelated conditions are ignored.
    assert!(manager
        .get_pod_resize_conditions("1111")
        .iter()
        .all(|c| c.condition_type != "Ready"));
}

#[test]
fn resize_status_backfill_is_independent_per_condition_type() {
    let manager = InMemoryResizeConditionManager::new();
    let pods = vec![pod(&json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"uid": "1111", "name": "p", "namespace": "ns"},
        "spec": {"containers": [{"name": "c1", "image": "i"}]},
        "status": {"conditions": [
            {"type": "PodResizeInProgress", "status": "True", "reason": "",
             "message": "in-progress", "observedGeneration": 3}
        ]}
    }))];
    // Seed a pending condition out of band; the backfill must preserve it.
    manager.set_pod_resize_pending_condition("1111", "Deferred", "original", 1);
    manager.backfill_pod_resize_conditions(&pods);

    let conditions = manager.get_pod_resize_conditions("1111");
    assert_eq!(conditions.len(), 2);
    assert_eq!(conditions[0].condition_type, POD_RESIZE_PENDING);
    assert_eq!(conditions[0].observed_generation, Some(1));
    assert_eq!(conditions[1].condition_type, POD_RESIZE_IN_PROGRESS);
    assert_eq!(conditions[1].observed_generation, Some(3));
}

// --- Pending-resize queue ordering -------------------------------------------

#[test]
fn push_pending_resize_sorts_queue() {
    // Mirror TestSortPendingResizes:
    //   pod0: pod-level resize, non-increasing requests
    //   pod1: container-level resize, non-increasing requests
    //   pod2: increasing requests, priority 100
    //   pod3: increasing requests, Guaranteed
    //   pod4: increasing requests, pending longer than pod5
    //   pod5: increasing requests, pending shorter than pod4
    //   pod6: increasing requests, no pending condition yet
    let pods: Vec<Pod> = (0..7)
        .map(|i| {
            mkpod(
                &i.to_string(),
                &format!("pod{i}"),
                &format!("ns{i}"),
                "1000m",
                "1Gi",
            )
        })
        .collect();

    let mut m = Manager::new_in_memory(gates(true));
    for p in &pods {
        m.set_allocated_resources(p).unwrap();
    }

    // Desired (pre-allocated) specs.
    let mut desired: Vec<Pod> = pods.clone();

    // pod0: pod-level resources shrunk.
    desired[0].spec.as_mut().unwrap().resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "500m", "memory": "500Mi"}})).unwrap(),
    );
    // pod1: container request shrunk.
    desired[1].spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "500m", "memory": "500Mi"}})).unwrap(),
    );
    // pods 2-6: requests increased.
    for d in desired.iter_mut().skip(2) {
        d.spec.as_mut().unwrap().containers[0].resources = Some(
            serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1500Mi"}}))
                .unwrap(),
        );
    }
    desired[2].spec.as_mut().unwrap().priority = Some(100);
    desired[3].status = Some(kubernetes_rs_common::resources::PodStatus {
        qos_class: Some("Guaranteed".to_string()),
        ..Default::default()
    });

    let status = Arc::new(InMemoryResizeConditionManager::new());
    status.set_pod_resize_pending_condition("4", "Deferred", "some-message", 1);
    std::thread::sleep(std::time::Duration::from_millis(10));
    status.set_pod_resize_pending_condition("5", "Deferred", "some-message", 1);

    let snapshot = desired.clone();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        get_pod_by_uid: Some(Arc::new(move |uid: &str| {
            snapshot.iter().find(|p| p.metadata.uid == uid).cloned()
        })),
        ..Default::default()
    });

    let expected: Vec<&str> = vec!["0", "1", "2", "3", "4", "5", "6"];

    // Up-front push.
    for p in &desired {
        m.push_pending_resize(&p.metadata.uid);
    }
    assert_eq!(
        m.pending_uids(),
        expected.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        "up-front push"
    );

    // Reverse push, re-sorting on every push.
    m.clear_pending_resizes();
    for p in desired.iter().rev() {
        m.push_pending_resize(&p.metadata.uid);
    }
    assert_eq!(
        m.pending_uids(),
        expected.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        "reverse push"
    );
}

#[test]
fn push_pending_resize_drops_unknown_pods() {
    let mut m = Manager::new_in_memory(gates(false));
    m.push_pending_resize("ghost");
    assert_eq!(m.pending_uids(), vec!["ghost".to_string()]);

    let status = Arc::new(InMemoryResizeConditionManager::new());
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status),
        get_pod_by_uid: Some(Arc::new(|_| None)),
        ..Default::default()
    });
    // Push a different UID: the sort then re-resolves every queued pod and
    // drops the unknown ones (ghost included, since it is not in the pods).
    m.push_pending_resize("b");
    assert!(m.pending_uids().is_empty());
}

// --- handle_pod_resources_resize ---------------------------------------------

/// Mirrors the upstream "Request CPU increase - expect InProgress" case:
/// a pod whose requests grew within capacity is allocated successfully.
#[tokio::test]
async fn handle_pod_resources_resize_success_path() {
    let (mut m, status) = resize_manager(false);

    let original = mkpod("1111", "pod1", "ns1", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}})).unwrap(),
    );

    let (sink, deps_base) = log_sink();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: deps_base.recorder,
        get_active_pods: Some(Arc::new({
            let p = original.clone();
            move || vec![p.clone()]
        })),
        ..Default::default()
    });

    let allocated = m.handle_pod_resources_resize(&desired).await.unwrap();
    assert!(allocated, "resize should be accepted");

    // The allocation moved to the desired resources.
    let c1 = m.get_container_resource_allocation("1111", "c1").unwrap();
    assert_eq!(c1.requests.as_ref().unwrap()["cpu"], "1500m");
    assert_eq!(c1.requests.as_ref().unwrap()["memory"], "1Gi");

    // Pending is clear; in-progress is set.
    let conditions = status.get_pod_resize_conditions("1111");
    let pending: Vec<&PodCondition> = conditions
        .iter()
        .filter(|c| c.condition_type == POD_RESIZE_PENDING)
        .collect();
    assert!(
        pending.is_empty(),
        "pending condition should be cleared: {conditions:?}"
    );
    assert!(
        conditions
            .iter()
            .any(|c| c.condition_type == POD_RESIZE_IN_PROGRESS),
        "in-progress condition should be set"
    );

    // One Normal ResizeStarted event, naming the pod.
    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1, "expected a single ResizeStarted event");
    let (event_type, reason, message) = &events[0];
    assert_eq!(*event_type, EventType::Normal);
    assert_eq!(reason, RESIZE_STARTED);
    assert!(
        message.starts_with("Pod resize started"),
        "message: {message}"
    );
}

/// An unadmitted resize is recorded as a pending Deferred condition with a
/// Warning event.
#[tokio::test]
async fn handle_pod_resources_resize_deferred_path() {
    let (mut m, status) = resize_manager(false);

    let original = mkpod("2222", "pod2", "ns2", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1000m", "memory": "2Gi"}})).unwrap(),
    );

    m.add_pod_admit_handlers(vec![Arc::new(MemoryLimitHandler)]);

    let (sink, deps_base) = log_sink();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: deps_base.recorder,
        get_active_pods: Some(Arc::new({
            let p = original.clone();
            move || vec![p.clone()]
        })),
        ..Default::default()
    });

    let allocated = m.handle_pod_resources_resize(&desired).await.unwrap();
    assert!(!allocated, "resize should not be accepted");

    let conditions = status.get_pod_resize_conditions("2222");
    assert_eq!(
        conditions.len(),
        1,
        "only the pending condition should be set"
    );
    assert_eq!(conditions[0].condition_type, POD_RESIZE_PENDING);
    assert_eq!(conditions[0].reason.as_deref(), Some(POD_REASON_DEFERRED));
    assert!(conditions[0].message.is_some());

    let events = sink.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, EventType::Warning);
    assert_eq!(events[0].1, RESIZE_DEFERRED);
}

/// An In-place resize gate off → the pending condition is marked Infeasible
/// with the feature-gate-off reason and message. No event is recorded
/// (matching upstream, which records only the metric).
#[tokio::test]
async fn handle_pod_resources_resize_infeasible_gate_off() {
    let mut m = Manager::new_in_memory(Gates {
        in_place_pod_vertical_scaling: false,
        in_place_pod_level_resources_vertical_scaling: false,
    });
    m.set_resize_config(resize_config());
    let original = mkpod("3333", "pod3", "ns3", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}})).unwrap(),
    );

    let status = Arc::new(InMemoryResizeConditionManager::new());
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        get_active_pods: Some(Arc::new({
            let p = original.clone();
            move || vec![p.clone()]
        })),
        ..Default::default()
    });

    let allocated = m.handle_pod_resources_resize(&desired).await.unwrap();
    assert!(!allocated);

    let conditions = status.get_pod_resize_conditions("3333");
    assert_eq!(conditions.len(), 1);
    assert_eq!(conditions[0].condition_type, POD_RESIZE_PENDING);
    assert_eq!(conditions[0].reason.as_deref(), Some(POD_REASON_INFEASIBLE));
    assert_eq!(
        conditions[0].message.as_deref(),
        Some("InPlacePodVerticalScaling is disabled")
    );
}

/// A resize whose memory request changes on a LimitedSwap container is
/// infeasible (no RestartContainer resize policy on the allocated container).
#[tokio::test]
async fn handle_pod_resources_resize_infeasible_for_swap() {
    let (mut m, status) = resize_manager(false);

    let original = mkpod("4444", "pod4", "ns4", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1000m", "memory": "2Gi"}})).unwrap(),
    );

    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        get_active_pods: Some(Arc::new({
            let p = original.clone();
            move || vec![p.clone()]
        })),
        swap_behavior: Some(Arc::new(
            |_pod: &Pod, _c: &kubernetes_rs_common::resources::Container| SwapBehavior::LimitedSwap,
        )),
        ..Default::default()
    });

    let allocated = m.handle_pod_resources_resize(&desired).await.unwrap();
    assert!(!allocated);

    let conditions = status.get_pod_resize_conditions("4444");
    assert_eq!(conditions.len(), 1);
    assert_eq!(conditions[0].condition_type, POD_RESIZE_PENDING);
    assert_eq!(conditions[0].reason.as_deref(), Some(POD_REASON_INFEASIBLE));
    assert_eq!(
        conditions[0].message.as_deref(),
        Some("In-place resize of containers with swap is not supported.")
    );
}

// --- retry_pending_resizes ---------------------------------------------------

/// A deferred resize stays queued and is not retried away; an admitted resize
/// is cleared and reported. Events and trigger calls track upstream.
#[tokio::test]
async fn retry_pending_resizes_keeps_deferred_and_clears_successes() {
    let (mut m, status) = resize_manager(false);

    let original = mkpod("5555", "pod5", "ns5", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1000m", "memory": "2Gi"}})).unwrap(),
    );

    m.add_pod_admit_handlers(vec![Arc::new(MemoryLimitHandler)]);

    let sync_calls = Arc::new(Mutex::new(0usize));
    let (sink, deps_base) = log_sink();
    let sync_calls_clone = sync_calls.clone();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: deps_base.recorder,
        get_active_pods: Some(Arc::new({
            let p = desired.clone();
            move || vec![p.clone()]
        })),
        get_pod_by_uid: Some(Arc::new({
            let p = desired.clone();
            move |uid: &str| (uid == p.metadata.uid).then(|| p.clone())
        })),
        trigger_pod_sync: Some(Arc::new(move |_pod: &Pod| {
            *sync_calls_clone.lock().unwrap() += 1;
        })),
        ..Default::default()
    });

    let queued: Vec<String> = vec!["5555".to_string()];
    m.push_pending_resize("5555");
    assert_eq!(m.pending_uids(), queued);

    let mut successful = m.retry_pending_resizes("pod_resized").await;
    assert!(
        successful.is_empty(),
        "deferred resize should not be accepted"
    );
    assert_eq!(m.pending_uids(), queued, "deferred resize must stay queued");
    // The trigger fires because the conditions list changed (pending condition set).
    assert_eq!(*sync_calls.lock().unwrap(), 1);
    // Exactly one Warning ResizeDeferred event, on the first retry only.
    {
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, EventType::Warning);
        assert_eq!(events[0].1, RESIZE_DEFERRED);
    }

    // A retry with a satisfied queue returns nothing new and keeps the queue.
    successful = m.retry_pending_resizes("pod_resized").await;
    assert!(successful.is_empty());
    assert_eq!(m.pending_uids(), queued);
    // The second pass emits no new event (the pending condition already exists).
    {
        let events = sink.events.lock().unwrap();
        assert_eq!(events.len(), 1);
    }
}

/// When get_pod_by_uid is missing the retry is a no-op and the queue is kept.
#[tokio::test]
async fn retry_pending_resizes_without_get_pod_by_uid_keeps_queue() {
    let m = Manager::new_in_memory(gates(false));
    m.push_pending_resize("ghost");
    let successful = m.retry_pending_resizes("periodic_retry").await;
    assert!(successful.is_empty());
    assert_eq!(m.pending_uids(), vec!["ghost".to_string()]);
}

/// Successful resize through the queue is removed from the queue and reported;
/// the trigger fires because the condition list changed.
#[tokio::test]
async fn retry_pending_resizes_clears_success() {
    let (mut m, status) = resize_manager(false);

    let original = mkpod("6666", "pod6", "ns6", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();

    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}})).unwrap(),
    );

    let sync_calls = Arc::new(Mutex::new(0usize));
    let sync_calls_clone = sync_calls.clone();
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        get_active_pods: Some(Arc::new({
            let p = desired.clone();
            move || vec![p.clone()]
        })),
        get_pod_by_uid: Some(Arc::new({
            let p = desired.clone();
            move |uid: &str| (uid == p.metadata.uid).then(|| p.clone())
        })),
        trigger_pod_sync: Some(Arc::new(move |_pod: &Pod| {
            *sync_calls_clone.lock().unwrap() += 1;
        })),
        ..Default::default()
    });

    m.push_pending_resize("6666");
    let successful = m.retry_pending_resizes("periodic_retry").await;
    assert_eq!(successful.len(), 1);
    assert_eq!(successful[0].metadata.uid, "6666");
    assert!(!m.pending_uids().contains(&"6666".to_string()));
    assert_eq!(*sync_calls.lock().unwrap(), 1);
}

/// Concurrent retries are serialised: a second overlapping call is a no-op.
///
/// The recorder blocks inside the first pass's `event` call, so the second
/// call genuinely starts while the first pass is in flight.
#[tokio::test]
async fn retry_pending_resizes_is_reentrant_safe() {
    let (mut m, status) = resize_manager(false);
    let original = mkpod("7777", "pod7", "ns7", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();
    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}})).unwrap(),
    );

    /// Recorder that pauses on the first event so the second retry overlaps.
    struct PauseRecorder {
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl EventSink for PauseRecorder {
        async fn event(
            &self,
            _involved: &ObjectReference,
            _source: &EventSource,
            _event_type: EventType,
            _reason: &str,
            _message: &str,
        ) -> kubernetes_rs_common::Result<()> {
            self.release.notified().await;
            Ok(())
        }
    }

    let release = Arc::new(tokio::sync::Notify::new());
    let release_clone = release.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        release_clone.notify_one();
    });

    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        recorder: Some(Arc::new(PauseRecorder {
            release: release.clone(),
        })),
        get_active_pods: Some(Arc::new({
            let p = desired.clone();
            move || vec![p.clone()]
        })),
        get_pod_by_uid: Some(Arc::new({
            let p = desired.clone();
            move |uid: &str| (uid == p.metadata.uid).then(|| p.clone())
        })),
        ..Default::default()
    });

    m.push_pending_resize("7777");
    let (a, b) = tokio::join!(
        m.retry_pending_resizes("pod_resized"),
        m.retry_pending_resizes("pod_resized")
    );
    // Exactly one of the two callers got the full pass done.
    let total = a.len() + b.len();
    assert_eq!(
        total, 1,
        "one retry must run, the other skipped: {a:?} {b:?}"
    );
}

/// `run` exits promptly when cancelled.
#[tokio::test]
async fn run_exits_on_cancel() {
    use kubernetes_rs_kubelet_core::podcertificate::tokio_util_cancel::Token;
    let m = std::sync::Arc::new(Manager::new_in_memory(gates(false)));
    let token = Token::new();
    let clone = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        clone.cancel();
    });
    m.run(token).await;
}

// --- Sort tie-break helpers --------------------------------------------------

#[test]
fn pending_last_transition_time_sorts_nil_last() {
    let mut m = Manager::new_in_memory(gates(false));
    let status = Arc::new(InMemoryResizeConditionManager::new());
    let old_uid = "uid-old";
    let new_uid = "uid-new";
    status.set_pod_resize_pending_condition(old_uid, "Deferred", "some-message", 1);

    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status.clone()),
        get_pod_by_uid: Some(Arc::new(move |uid: &str| {
            if uid == old_uid || uid == new_uid {
                let mut p = mkpod(
                    uid,
                    if uid == old_uid { "old" } else { "new" },
                    "ns",
                    "1000m",
                    "1Gi",
                );
                // Both pods grew vs the seed: increasing, priority 0, same QoS.
                p.spec.as_mut().unwrap().containers[0].resources = Some(
                    serde_json::from_value(
                        json!({"requests": {"cpu": "1500m", "memory": "1500Mi"}}),
                    )
                    .unwrap(),
                );
                Some(p)
            } else {
                None
            }
        })),
        ..Default::default()
    });
    m.set_allocated_resources(&mkpod(old_uid, "old", "ns", "1000m", "1Gi"))
        .unwrap();
    m.set_allocated_resources(&mkpod(new_uid, "new", "ns", "1000m", "1Gi"))
        .unwrap();

    m.push_pending_resize(new_uid);
    m.push_pending_resize(old_uid);
    // new_uid has no pending condition; old_uid does — old first, new last.
    assert_eq!(
        m.pending_uids(),
        vec![old_uid.to_string(), new_uid.to_string()]
    );
}

/// Sorting drops UIDs whose pods no longer exist.
#[test]
fn push_pending_resize_drops_missing_pods_from_queue() {
    let mut m = Manager::new_in_memory(gates(false));
    let status = Arc::new(InMemoryResizeConditionManager::new());
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status),
        get_pod_by_uid: Some(Arc::new(|_| None)),
        ..Default::default()
    });
    m.push_pending_resize("a");
    m.push_pending_resize("b");
    assert!(
        m.pending_uids().is_empty(),
        "unknown UIDs are dropped on push"
    );
}

// --- PR #4735 review regressions ---------------------------------------------

/// Recorder whose first `event` call parks until `release` is notified;
/// later calls return at once. Counts every call.
struct ParkFirstRecorder {
    release: Arc<tokio::sync::Notify>,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl EventSink for ParkFirstRecorder {
    async fn event(
        &self,
        _involved: &ObjectReference,
        _source: &EventSource,
        _event_type: EventType,
        _reason: &str,
        _message: &str,
    ) -> kubernetes_rs_common::Result<()> {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n == 0 {
            self.release.notified().await;
        }
        Ok(())
    }
}

/// A manager with one pod (`uid`) whose desired CPU grew, so a retry pass
/// accepts the resize and emits an event.
fn growing_pod_manager(uid: &str, recorder: Arc<ParkFirstRecorder>) -> Manager {
    let (mut m, status) = resize_manager(false);
    let original = mkpod(uid, "pod", "ns", "1000m", "1Gi");
    m.set_allocated_resources(&original).unwrap();
    let mut desired = original.clone();
    desired.spec.as_mut().unwrap().containers[0].resources = Some(
        serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}})).unwrap(),
    );
    m.set_resize_dependencies(ResizeDeps {
        status_manager: Some(status),
        recorder: Some(recorder),
        get_active_pods: Some(Arc::new({
            let p = desired.clone();
            move || vec![p.clone()]
        })),
        get_pod_by_uid: Some(Arc::new({
            let p = desired.clone();
            move |u: &str| (u == p.metadata.uid).then(|| p.clone())
        })),
        ..Default::default()
    });
    m
}

/// Finding 1: a push of an already-queued UID while its retry is in flight
/// must survive the pass that classifies (and drops) the old request.
#[tokio::test]
async fn requeue_of_queued_uid_during_retry_is_not_lost() {
    let release = Arc::new(tokio::sync::Notify::new());
    let recorder = Arc::new(ParkFirstRecorder {
        release: release.clone(),
        calls: Default::default(),
    });
    let m = growing_pod_manager("8888", recorder);
    m.push_pending_resize("8888");

    let (successful, ()) = tokio::join!(m.retry_pending_resizes("pod_resized"), async {
        // The pass is parked inside the recorder; push the same UID again.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        m.push_pending_resize("8888");
        release.notify_one();
    });
    assert_eq!(successful.len(), 1, "the first request was accepted");
    assert_eq!(
        m.pending_uids(),
        vec!["8888".to_string()],
        "the re-push during the pass must stay queued"
    );
}

/// Finding 2: aborting a retry mid-flight must not wedge later retries.
#[tokio::test]
async fn aborted_retry_does_not_block_later_retries() {
    let release = Arc::new(tokio::sync::Notify::new());
    let recorder = Arc::new(ParkFirstRecorder {
        release,
        calls: Default::default(),
    });
    let m = Arc::new(growing_pod_manager("9999", recorder.clone()));
    m.push_pending_resize("9999");

    let task = {
        let m = m.clone();
        tokio::spawn(async move { m.retry_pending_resizes("pod_resized").await })
    };
    while recorder.calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    // A later pass must actually run (and report the pod) rather than be
    // skipped by a stuck in-progress flag, which returns an empty list.
    m.push_pending_resize("9999");
    let successful = m.retry_pending_resizes("pod_resized").await;
    assert_eq!(successful.len(), 1, "retry after abort was skipped");
}

/// Resize-condition manager reporting the same pending transition time for
/// every pod.
struct FixedTimeConditions;

impl ResizeConditionManager for FixedTimeConditions {
    fn get_pod_resize_conditions(&self, _uid: &str) -> Vec<PodCondition> {
        vec![serde_json::from_value(json!({
            "type": POD_RESIZE_PENDING, "status": "True", "reason": "Deferred",
            "message": "m", "lastTransitionTime": "2026-01-01T00:00:00Z"
        }))
        .unwrap()]
    }
    fn set_pod_resize_pending_condition(&self, _: &str, _: &str, _: &str, _: i64) -> bool {
        false
    }
    fn set_pod_resize_in_progress_condition(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: i64,
    ) -> (i64, bool) {
        (0, false)
    }
    fn clear_pod_resize_pending_condition(&self, _: &str) {}
    fn clear_pod_resize_in_progress_condition(&self, _: &str) -> (i64, bool) {
        (0, false)
    }
    fn delete_pod_resize_conditions(&self, _: &str) -> bool {
        false
    }
    fn backfill_pod_resize_conditions(&self, _: &[Pod]) {}
    fn is_pod_resize_deferred(&self, _: &str) -> bool {
        true
    }
    fn is_pod_resize_infeasible(&self, _: &str) -> bool {
        false
    }
}

/// Finding 3: equal pending timestamps compare Equal (then by UID), so the
/// queue order does not depend on push order.
#[test]
fn equal_pending_timestamps_sort_deterministically() {
    let uids = ["a", "b", "c", "d"];
    let build = |order: &[&str]| {
        let mut m = Manager::new_in_memory(gates(false));
        m.set_resize_dependencies(ResizeDeps {
            status_manager: Some(Arc::new(FixedTimeConditions)),
            get_pod_by_uid: Some(Arc::new(|uid: &str| {
                let mut p = mkpod(uid, uid, "ns", "1000m", "1Gi");
                p.spec.as_mut().unwrap().containers[0].resources = Some(
                    serde_json::from_value(json!({"requests": {"cpu": "1500m", "memory": "1Gi"}}))
                        .unwrap(),
                );
                Some(p)
            })),
            ..Default::default()
        });
        for u in uids {
            m.set_allocated_resources(&mkpod(u, u, "ns", "1000m", "1Gi"))
                .unwrap();
        }
        for u in order {
            m.push_pending_resize(u);
        }
        m.pending_uids()
    };
    let forward = build(&["a", "b", "c", "d"]);
    assert_eq!(forward, vec!["a", "b", "c", "d"]);
    assert_eq!(build(&["d", "c", "b", "a"]), forward);
    assert_eq!(build(&["c", "a", "d", "b"]), forward);
}
