//! Exact assertions on process-wide scheduler metrics.
//!
//! SEPARATE-TEST-BINARY: it asserts exact values of process-wide Prometheus
//! metrics (`metrics()` is one registry per process), so it needs a process of
//! its own; in the shared `it` binary concurrent tests would race those series.
//!
//! `metrics()` is one process-wide registry (as upstream's package-level
//! collectors), and the unlabelled / shared-label series below are written by
//! every test that runs a queue or a framework. In the shared `it` binary those
//! tests run concurrently, so exact (`==`) assertions on them are racy and only
//! monotonic ones are possible there. This target is its own process and holds
//! tests that all take `SERIAL` for their whole body (`pending_pods{queue=
//! "active"}`, `permit_wait_duration_seconds`, `goroutines{operation="binding"}`;
//! the binding test also drives a queue and a permit wait), so absolute
//! assertions are safe here. This is a deliberate exception to the
//! single-binary layout described in `tests/it/main.rs`; every test added here
//! must hold `SERIAL`.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::framework_runtime::Framework;
use kubernetes_rs_scheduler::metrics::metrics;
use kubernetes_rs_storage::{MemoryStorage, Storage};
use std::sync::Arc;

/// Serialises the tests of this binary: they share series (see above).
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `ActivePods` (metrics.go): `unlockedActiveQueue.add` increments the gauge
/// and `pop` decrements it, via the heap's `metricRecorder`
/// (heap.go, scheduling_queue.go `newActiveQueue`).
#[test]
fn active_pods_gauge_follows_the_active_queue() {
    let _serial = SERIAL.blocking_lock();
    use kubernetes_rs_scheduler::queue::scheduling_queue::*;
    let m = metrics();
    let before = m.active_pods().get();
    let q = PriorityQueue::new(
        std::sync::Arc::new(|a: &QueuedPodInfo, b: &QueuedPodInfo| {
            a.pod.metadata.name < b.pod.metadata.name
        }),
        PriorityQueueOptions::default(),
    );
    for n in ["a", "b", "c"] {
        let mut p = Pod::new(n.to_string(), Default::default());
        p.metadata.uid = n.to_string();
        p.metadata.namespace = Some("default".into());
        q.add(p);
    }
    assert_eq!(m.active_pods().get(), before + 3.0);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let popped = rt.block_on(q.pop()).unwrap();
    assert_eq!(popped.pod.metadata.name, "a");
    assert_eq!(m.active_pods().get(), before + 2.0);
}

/// `WaitOnPermit` returns immediately for a pod that is not waiting
/// (framework.go:1741-1745) and observes no `PermitWaitDuration`.
#[tokio::test]
async fn wait_on_permit_of_a_non_waiting_pod_records_nothing() {
    let _serial = SERIAL.lock().await;
    let m = metrics();
    let count = |l: &str| {
        m.permit_wait_duration
            .with_label_values(&[l])
            .get_sample_count()
    };
    let labels = ["Success", "Unschedulable", "Error"];
    let before: Vec<u64> = labels.iter().map(|l| count(l)).collect();
    let mut pod = Pod::new("p".to_string(), Default::default());
    pod.metadata.uid = "p".to_string();
    pod.metadata.namespace = Some("default".into());
    assert!(Framework::default().wait_on_permit(&pod).await.is_success());
    let after: Vec<u64> = labels.iter().map(|l| count(l)).collect();
    assert_eq!(before, after);
}

/// `Goroutines.WithLabelValues(Binding).Inc()` / `defer ... .Dec()` around the
/// binding goroutine (schedule_one.go:127-128; `Goroutines` is the
/// `scheduler_goroutines{operation}` GaugeVec, metrics.go:126,257-263): the
/// gauge returns to where it was once the binding cycle has completed.
#[tokio::test]
async fn binding_goroutines_gauge_returns_to_where_it_was() {
    use kubernetes_rs_scheduler::metrics::BINDING;
    use kubernetes_rs_scheduler::queue::scheduling_queue::{
        priority_sort_less, PriorityQueue, PriorityQueueOptions,
    };
    use kubernetes_rs_scheduler::scheduler::{ScheduleOutcome, Scheduler};

    let _serial = SERIAL.lock().await;
    let gauge = || metrics().goroutines.with_label_values(&[BINDING]).get();
    let before = gauge();

    let storage = Arc::new(MemoryStorage::new());
    let node: kubernetes_rs_common::resources::Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "node-1", "labels": {
            "kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64",
            "kubernetes.io/hostname": "node-1"}},
        "status": {
            "conditions": [{"type": "Ready", "status": "True"}],
            "capacity": {"cpu": "4", "memory": "8Gi", "pods": "110"},
            "allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"}
        }
    }))
    .unwrap();
    storage
        .create("/registry/nodes/node-1", &node)
        .await
        .unwrap();
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "pod-1", "namespace": "default"},
        "spec": {"containers": [{"name": "c", "image": "busybox",
            "resources": {"requests": {"cpu": "1"}}}]},
        "status": {"phase": "Pending"}
    }))
    .unwrap();
    storage
        .create("/registry/pods/default/pod-1", &pod)
        .await
        .unwrap();

    let scheduler = Arc::new(Scheduler::new_with_name(
        storage.clone(),
        1,
        "default-scheduler".to_string(),
    ));
    scheduler.weak_self.set(Arc::downgrade(&scheduler)).unwrap();
    let queue = PriorityQueue::new(priority_sort_less(), PriorityQueueOptions::default());
    let pod: Pod = storage.get("/registry/pods/default/pod-1").await.unwrap();
    queue.add(pod);
    let p_info = queue.pop().await.unwrap();
    let ScheduleOutcome::Assumed(assumed) = scheduler
        .try_schedule_pod(&queue, "pods/default/pod-1")
        .await
        .unwrap()
    else {
        panic!("expected Assumed");
    };
    scheduler.spawn_binding_cycle(&queue, p_info, *assumed);
    scheduler.bindings.wait_idle().await;

    assert_eq!(scheduler.bindings.running(), 0);
    assert_eq!(gauge(), before);
}
