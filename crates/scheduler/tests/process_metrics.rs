//! Exact assertions on process-wide scheduler metrics.
//!
//! `metrics()` is one process-wide registry (as upstream's package-level
//! collectors), and the unlabelled / shared-label series below are written by
//! every test that runs a queue or a framework. In the shared `it` binary those
//! tests run concurrently, so exact (`==`) assertions on them are racy and only
//! monotonic ones are possible there. This target is its own process and holds
//! two tests that write disjoint series (`pending_pods{queue="active"}` and
//! `permit_wait_duration_seconds`), so absolute assertions are safe here. This
//! is a deliberate exception to the single-binary layout described in
//! `tests/it/main.rs`; do not add tests here that touch the same series, and do
//! not add tests that run a scheduler.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::framework_runtime::Framework;
use kubernetes_rs_scheduler::metrics::metrics;

/// `ActivePods` (metrics.go): `unlockedActiveQueue.add` increments the gauge
/// and `pop` decrements it, via the heap's `metricRecorder`
/// (heap.go, scheduling_queue.go `newActiveQueue`).
#[test]
fn active_pods_gauge_follows_the_active_queue() {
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
