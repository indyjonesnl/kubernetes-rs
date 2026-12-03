//! Queue metrics recorded by the scheduling queue
//! (`pkg/scheduler/backend/queue`, release-1.35): PreEnqueue plugin durations
//! sampled by `pluginMetricsSamplePercent` (`TestPriorityQueue_Metrics`,
//! scheduling_queue_test.go:3604-3625), the `FrameworkExtensionPointDuration`
//! of `runPreEnqueuePlugins` (:569-571), `ObserveQueueingHintDurationAsync`
//! (:516) and the in-flight events gauge (`active_queue.go:130,321,425,486-493`;
//! `metric_recorder_test.go` for the recorder side).

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_scheduler::fwk::Status;
use kubernetes_rs_scheduler::metrics::{metrics, MetricAsyncRecorder, POD_POPPED_IN_FLIGHT_EVENT};
use kubernetes_rs_scheduler::queue::scheduling_queue::{
    LessFn, PreEnqueuePlugin, PreEnqueuePluginMap, PriorityQueue, PriorityQueueOptions,
    QueuedPodInfo, SharedMetricRecorder,
};
use kubernetes_rs_scheduler::queue::{
    ActionType, ClusterEvent, EventResource, QueueingHint, QueueingHintFunction, QueueingHintMap,
    QueueingHintMapPerProfile,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const NODE_ADD: ClusterEvent = ClusterEvent::new(EventResource::Node, ActionType::ADD);

fn pod(name: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "metadata": {"name": name, "namespace": "ns", "uid": name},
        "spec": {}
    }))
    .unwrap()
}

/// The tests that read an absolute sample count from the process-wide
/// metrics use their own profile and plugin names, so pods queued by the other
/// tests of this binary (which run concurrently) cannot change the series.
fn own_pod(name: &str, profile: &str) -> Pod {
    let mut p = pod(name);
    p.spec.as_mut().unwrap().scheduler_name = Some(profile.to_string());
    p
}

fn less() -> LessFn {
    Arc::new(|a: &QueuedPodInfo, b: &QueuedPodInfo| a.timestamp < b.timestamp)
}

struct Allow(&'static str);
impl PreEnqueuePlugin for Allow {
    fn name(&self) -> &str {
        self.0
    }
    fn pre_enqueue(&self, _pod: &Pod) -> Status {
        Status::success()
    }
}

fn recorder() -> SharedMetricRecorder {
    Arc::new(Mutex::new(MetricAsyncRecorder::new_manual(
        metrics().clone(),
        100,
        Duration::from_secs(3600),
    )))
}

fn queue(
    rec: &SharedMetricRecorder,
    percent: i32,
    hint_map: QueueingHintMapPerProfile,
) -> Arc<PriorityQueue> {
    queue_for(
        rec,
        percent,
        hint_map,
        kubernetes_rs_scheduler::profile::DEFAULT_SCHEDULER_NAME,
        "preEnqueuePlugin",
    )
}

fn queue_for(
    rec: &SharedMetricRecorder,
    percent: i32,
    hint_map: QueueingHintMapPerProfile,
    profile: &str,
    plugin: &'static str,
) -> Arc<PriorityQueue> {
    let pre_enqueue: PreEnqueuePluginMap = HashMap::from([(
        profile.to_string(),
        vec![Arc::new(Allow(plugin)) as Arc<dyn PreEnqueuePlugin>],
    )]);
    PriorityQueue::new(
        less(),
        PriorityQueueOptions {
            pre_enqueue_plugin_map: pre_enqueue,
            queueing_hint_map: hint_map,
            metrics_recorder: Some(rec.clone()),
            plugin_metrics_sample_percent: percent,
            ..Default::default()
        },
    )
}

fn plugin_count(plugin: &str) -> u64 {
    metrics()
        .plugin_execution_duration
        .with_label_values(&[plugin, "PreEnqueue", "Success"])
        .get_sample_count()
}

#[test]
fn scheduler_metrics_queue_plugin_sample_percent_zero_records_nothing() {
    let rec = recorder();
    let q = queue_for(
        &rec,
        0,
        HashMap::new(),
        "queue-metrics-zero",
        "queueMetricsZero",
    );
    q.add(own_pod("p", "queue-metrics-zero"));
    rec.lock().unwrap().flush_metrics();
    assert_eq!(plugin_count("queueMetricsZero"), 0);
}

#[test]
fn scheduler_metrics_queue_plugin_sample_percent_hundred_records() {
    let rec = recorder();
    let q = queue_for(
        &rec,
        100,
        HashMap::new(),
        "queue-metrics-hundred",
        "queueMetricsHundred",
    );
    q.add(own_pod("p", "queue-metrics-hundred"));
    rec.lock().unwrap().flush_metrics();
    assert_eq!(plugin_count("queueMetricsHundred"), 1);
}

#[test]
fn scheduler_metrics_queue_extension_point_duration_is_always_recorded() {
    let rec = recorder();
    let q = queue_for(
        &rec,
        0,
        HashMap::new(),
        "queue-metrics-ext",
        "queueMetricsExt",
    );
    q.add(own_pod("p", "queue-metrics-ext"));
    // The status label is always Success: upstream's deferred closure reads an
    // outer `s` that is shadowed inside the function and stays nil.
    let h = metrics()
        .framework_extension_point_duration
        .with_label_values(&["PreEnqueue", "Success", "queue-metrics-ext"]);
    assert_eq!(h.get_sample_count(), 1);
}

fn in_flight(label: &str) -> f64 {
    metrics().in_flight_events.with_label_values(&[label]).get()
}

#[tokio::test]
async fn scheduler_metrics_queue_in_flight_events_follow_pop_event_done() {
    let rec = recorder();
    let hint: kubernetes_rs_scheduler::queue::QueueingHintFn =
        Arc::new(|_, _, _| Ok(QueueingHint::QueueSkip));
    let mut m: QueueingHintMap = HashMap::new();
    m.insert(
        NODE_ADD,
        vec![QueueingHintFunction {
            plugin_name: "foo".to_string(),
            queueing_hint_fn: hint,
        }],
    );
    let hint_map = HashMap::from([(
        kubernetes_rs_scheduler::profile::DEFAULT_SCHEDULER_NAME.to_string(),
        m,
    )]);
    let q = queue(&rec, 0, hint_map);
    q.add(pod("p"));
    let p_info = q.pop().await.unwrap();
    // An event while the pod is in flight is recorded under its label.
    q.move_all_to_active_or_backoff_queue(&NODE_ADD, None, None, None);
    rec.lock().unwrap().flush_metrics();
    // Aggregated locally: nothing reaches the buffer until forced or the
    // interval elapses.
    assert_eq!(in_flight(POD_POPPED_IN_FLIGHT_EVENT), 0.0);

    // Done: the pruned event is subtracted and, as this was the last in-flight
    // pod, everything is force-flushed (net zero for both labels).
    q.done(&p_info.pod.metadata.uid);
    rec.lock().unwrap().flush_metrics();
    assert_eq!(in_flight(POD_POPPED_IN_FLIGHT_EVENT), 0.0);
    assert_eq!(in_flight(&NODE_ADD.label()), 0.0);
    let r = rec.lock().unwrap();
    assert!(r.aggregated_in_flight_events().is_empty());
}

#[tokio::test]
async fn scheduler_metrics_queue_in_flight_pod_is_visible_after_a_forced_flush() {
    let rec = recorder();
    let q = queue(&rec, 0, HashMap::new());
    q.add(pod("a"));
    q.add(pod("b"));
    let a = q.pop().await.unwrap();
    let b = q.pop().await.unwrap();
    // Finish one pod while another is in flight: no force flush, so the
    // aggregate stays local.
    q.done(&a.pod.metadata.uid);
    assert_eq!(
        rec.lock()
            .unwrap()
            .aggregated_in_flight_events()
            .get(POD_POPPED_IN_FLIGHT_EVENT),
        Some(&1)
    );
    // The last pod finishing forces the flush: the gauge nets out to 0.
    q.done(&b.pod.metadata.uid);
    rec.lock().unwrap().flush_metrics();
    assert_eq!(in_flight(POD_POPPED_IN_FLIGHT_EVENT), 0.0);
}

#[tokio::test]
async fn scheduler_metrics_queue_queueing_hint_duration_is_observed() {
    let rec = recorder();
    let hint: kubernetes_rs_scheduler::queue::QueueingHintFn =
        Arc::new(|_, _, _| Ok(QueueingHint::Queue));
    let mut m: QueueingHintMap = HashMap::new();
    m.insert(
        NODE_ADD,
        vec![QueueingHintFunction {
            plugin_name: "foo".to_string(),
            queueing_hint_fn: hint,
        }],
    );
    let hint_map = HashMap::from([(
        kubernetes_rs_scheduler::profile::DEFAULT_SCHEDULER_NAME.to_string(),
        m,
    )]);
    let q = queue(&rec, 0, hint_map);
    q.add(pod("p"));
    let mut p_info = q.pop().await.unwrap();
    p_info.unschedulable_plugins = ["foo".to_string()].into_iter().collect();
    let cycle = q.scheduling_cycle();
    q.add_unschedulable_if_not_present(p_info.clone(), cycle)
        .unwrap();
    q.done(&p_info.pod.metadata.uid);
    q.move_all_to_active_or_backoff_queue(&NODE_ADD, None, None, None);
    rec.lock().unwrap().flush_metrics();
    let h = metrics()
        .queueing_hint_execution_duration
        .with_label_values(&["foo", &NODE_ADD.label(), "Queue"]);
    assert_eq!(h.get_sample_count(), 1);
}
