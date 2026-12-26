//! `plugin_evaluation_total` and `plugin_execution_duration_seconds` from the
//! framework of a running scheduler
//! (`pkg/scheduler/framework/runtime/framework.go:455-483`, :926-1400,
//! `pkg/scheduler/schedule_one.go:106-107`).

use std::sync::Arc;
use std::time::Duration;

use kubernetes_rs_common::resources::{Node, Pod};
use kubernetes_rs_scheduler::fwk::{CycleState, NodeInfo};
use kubernetes_rs_scheduler::metrics::metrics;
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_storage::MemoryStorage;
use serde_json::json;

fn node() -> Node {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"},
        "status": {
            "allocatable": {"cpu": "4", "memory": "8Gi", "pods": "110"},
            "conditions": [{"type": "Ready", "status": "True"}]
        }
    }))
    .expect("node")
}

fn pod() -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "default", "uid": "u1"},
        "spec": {"containers": [{"name": "c", "image": "pause"}]}
    }))
    .expect("pod")
}

fn scheduler(profile: &str) -> Arc<Scheduler<MemoryStorage>> {
    Arc::new(Scheduler::new_with_name(
        Arc::new(MemoryStorage::new()),
        3600,
        profile.to_string(),
    ))
}

async fn run_filters(s: &Scheduler<MemoryStorage>, record: bool) {
    let profile = s.profiles.profiles().next().expect("profile");
    let mut state = CycleState::new();
    state.set_record_plugin_metrics(record);
    // NodeUnschedulable runs first and ends the run, so no other Filter needs
    // the state of a PreFilter.
    let mut node = node();
    node.spec = Some(serde_json::from_value(json!({"unschedulable": true})).expect("spec"));
    let info = NodeInfo::new(&node, &[]);
    let status = profile
        .framework
        .run_filter_plugins(&state, &pod(), &info)
        .await;
    assert!(status.is_rejected(), "{status:?}");
}

fn filter_duration_count() -> u64 {
    metrics()
        .plugin_execution_duration
        .with_label_values(&[
            "NodeUnschedulable",
            "Filter",
            "UnschedulableAndUnresolvable",
        ])
        .get_sample_count()
}

#[tokio::test]
async fn scheduler_metrics_plugins_counts_every_evaluation() {
    let s = scheduler("metrics-evaluation");
    run_filters(&s, false).await;
    run_filters(&s, false).await;
    let count = metrics()
        .plugin_evaluation_total
        .with_label_values(&["NodeUnschedulable", "Filter", "metrics-evaluation"])
        .get();
    assert_eq!(count, 2.0);
}

#[tokio::test]
async fn scheduler_metrics_plugins_records_durations_of_sampled_cycles_only() {
    let s = scheduler("metrics-duration");
    let _queue = s.start_informers().await;

    run_filters(&s, false).await;
    // The recorder flushes every second.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(filter_duration_count(), 0);

    run_filters(&s, true).await;
    for _ in 0..50 {
        if filter_duration_count() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(filter_duration_count(), 1);
}

/// `pluginMetricsSamplePercent = 10` (schedule_one.go:51).
#[tokio::test]
async fn scheduler_metrics_plugins_samples_some_scheduling_cycles() {
    let s = scheduler("metrics-sampling");
    let nodes = [node()];
    let mut sampled = 0;
    for _ in 0..300 {
        let mut diagnosis = Default::default();
        let (_, state) = s
            .select_node_cycle(
                &pod(),
                &nodes,
                &[],
                &Default::default(),
                &mut diagnosis,
                None,
            )
            .await
            .expect("feasible");
        sampled += u32::from(state.should_record_plugin_metrics());
    }
    assert!((1..150).contains(&sampled), "{sampled}");
}
