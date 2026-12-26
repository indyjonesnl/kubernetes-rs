//! `pkg/kubelet/util/pod_startup_latency_tracker_test.go` (release-1.35), and
//! the kubelet's wiring of the tracker.

use chrono::{DateTime, TimeDelta, Utc};
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_kubelet::pod_startup_latency_tracker::{
    calculate_image_pulling_time, is_stateful_pod, ImagePullSession, PodStartupLatencyTracker,
    PodStartupMetrics,
};
use kubernetes_rs_kubelet_runtime::image_manager::PodPullingTimeRecorder;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

fn frozen() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2025-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn at(seconds: i64) -> DateTime<Utc> {
    frozen() + TimeDelta::seconds(seconds)
}

struct Fixture {
    tracker: PodStartupLatencyTracker,
    metrics: PodStartupMetrics,
    now: Arc<Mutex<DateTime<Utc>>>,
}

fn fixture() -> Fixture {
    let metrics = PodStartupMetrics::default();
    let now = Arc::new(Mutex::new(frozen()));
    let clock = now.clone();
    Fixture {
        tracker: PodStartupLatencyTracker::new(
            metrics.clone(),
            Arc::new(move || *clock.lock().unwrap()),
        ),
        metrics,
        now,
    }
}

impl Fixture {
    fn set_time(&self, seconds: i64) {
        *self.now.lock().unwrap() = at(seconds);
    }

    /// (count, sum) of the SLI and of the total duration histogram.
    fn observed(&self) -> ((u64, f64), (u64, f64)) {
        let read = |h: &prometheus::HistogramVec| {
            let h = h.with_label_values(&[] as &[&str]);
            (h.get_sample_count(), h.get_sample_sum())
        };
        (
            read(&self.metrics.sli_duration),
            read(&self.metrics.total_duration),
        )
    }
}

fn pod(uid: &str, spec: Value, status: Value) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "uid": uid,
                     "creationTimestamp": "2025-01-01T00:00:00Z"},
        "spec": spec,
        "status": status,
    }))
    .unwrap()
}

fn spec() -> Value {
    json!({"containers": [{"name": "c", "image": "x"}]})
}

fn initializing(uid: &str, spec: Value) -> Pod {
    pod(
        uid,
        spec,
        json!({"containerStatuses": [{"name": "c", "ready": false, "restartCount": 0,
            "state": {"waiting": {"reason": "PodInitializing"}}}]}),
    )
}

fn running(uid: &str, spec: Value) -> Pod {
    pod(
        uid,
        spec,
        json!({"containerStatuses": [{"name": "c", "ready": true, "restartCount": 0,
            "state": {"running": {"startedAt": "2025-01-01T00:00:00Z"}}}]}),
    )
}

/// `TestPodsRunningBeforeKubeletStarted`.
#[test]
fn a_pod_started_before_the_kubelet_is_not_tracked() {
    let f = fixture();
    let p = pod("u", spec(), json!({"startTime": "2024-12-31T23:50:00Z"}));
    f.tracker.observed_pod_on_watch(&p, frozen());
    assert_eq!(f.tracker.tracked_pods(), 0);
}

/// `TestSinglePodOneImageDownloadRecorded`.
#[test]
fn image_pulling_is_excluded_from_the_sli_duration() {
    let f = fixture();
    f.tracker
        .observed_pod_on_watch(&initializing("u", spec()), frozen());
    f.tracker.record_image_started_pulling("u");
    *f.now.lock().unwrap() = frozen() + TimeDelta::milliseconds(100);
    f.tracker.record_image_finished_pulling("u");
    f.tracker.record_status_updated(&running("u", spec()));
    f.tracker
        .observed_pod_on_watch(&running("u", spec()), at(3));

    let (sli, total) = f.observed();
    assert_eq!((sli.0, total.0), (1, 1));
    assert!((sli.1 - 2.9).abs() < 1e-9, "{sli:?}");
    assert!((total.1 - 3.0).abs() < 1e-9, "{total:?}");
    f.tracker.delete_pod_startup_state("u");
    assert_eq!(f.tracker.tracked_pods(), 0);
}

/// `TestSinglePodMultipleDownloadsAndRestartsRecorded`.
#[test]
fn overlapping_pulls_count_once_and_a_pod_is_recorded_once() {
    let f = fixture();
    f.tracker
        .observed_pod_on_watch(&initializing("u", spec()), frozen());
    for t in [10, 11, 14] {
        f.set_time(t);
        f.tracker.record_image_started_pulling("u");
    }
    for t in [16, 18, 20] {
        f.set_time(t);
        f.tracker.record_image_finished_pulling("u");
    }
    f.tracker.record_status_updated(&running("u", spec()));
    for t in [30, 150, 200] {
        f.tracker
            .observed_pod_on_watch(&running("u", spec()), at(t));
    }
    assert_eq!(f.observed(), ((1, 20.0), (1, 30.0)));
}

/// `TestPodWithInitContainersAndMainContainers`.
#[test]
fn init_container_runtime_is_excluded_from_the_sli_duration() {
    let f = fixture();
    f.tracker
        .observed_pod_on_watch(&initializing("u", spec()), frozen());
    f.tracker.record_init_container_started("u", at(1));
    f.tracker.record_init_container_finished("u", at(3));
    f.tracker.record_init_container_started("u", at(4));
    f.tracker.record_init_container_finished("u", at(8));
    f.tracker.record_status_updated(&running("u", spec()));
    f.tracker
        .observed_pod_on_watch(&running("u", spec()), at(10));
    assert_eq!(f.observed(), ((1, 4.0), (1, 10.0)));
}

/// `TestImmediatelySchedulablePods`.
#[test]
fn an_unschedulable_pod_is_never_tracked() {
    let f = fixture();
    let unschedulable = pod(
        "u",
        spec(),
        json!({"conditions": [{"type": "PodScheduled", "status": "False"}]}),
    );
    f.tracker.observed_pod_on_watch(&unschedulable, frozen());
    f.tracker
        .observed_pod_on_watch(&initializing("u", spec()), frozen());
    f.tracker.record_status_updated(&running("u", spec()));
    f.tracker
        .observed_pod_on_watch(&running("u", spec()), at(3));
    assert_eq!(f.tracker.tracked_pods(), 0);
    assert_eq!(f.observed(), ((0, 0.0), (0, 0.0)));
}

/// The apiserver source selects on `spec.nodeName`, so the unschedulable state
/// of a still unbound pod is never seen and does not exclude it.
#[test]
fn a_pod_is_observed_only_once_bound_to_this_node() {
    let f = fixture();
    let unbound = pod(
        "u",
        spec(),
        json!({"conditions": [{"type": "PodScheduled", "status": "False"}]}),
    );
    assert!(!f
        .tracker
        .observe_api_source_pod(&unbound, "node-test", frozen()));

    let mut bound = spec();
    bound["nodeName"] = json!("node-test");
    let pending = initializing("u", bound.clone());
    assert!(f
        .tracker
        .observe_api_source_pod(&pending, "node-test", frozen()));
    f.tracker
        .record_status_updated(&running("u", bound.clone()));
    f.tracker
        .observe_api_source_pod(&running("u", bound), "node-test", at(3));
    assert_eq!(f.observed(), ((1, 3.0), (1, 3.0)));
}

/// A mirror pod keeps its file source annotation in storage, but the apiserver
/// source overwrites it with `api` before `IsStaticPod`: it is observed.
#[test]
fn a_mirror_pod_from_the_apiserver_source_is_tracked() {
    let f = fixture();
    let mut bound = spec();
    bound["nodeName"] = json!("node-test");
    let mut mirror = initializing("u", bound);
    mirror.metadata.annotations = serde_json::from_value(json!({
        "kubernetes.io/config.source": "file",
        "kubernetes.io/config.mirror": "hash",
    }))
    .unwrap();
    assert!(f
        .tracker
        .observe_api_source_pod(&mirror, "node-test", frozen()));
    assert_eq!(f.tracker.tracked_pods(), 1);
}

/// `TestStatefulPodExclusion` and `TestIsStatefulPod`.
#[test]
fn a_stateful_pod_counts_only_in_the_total_duration() {
    let with =
        |volume: Value| json!({"containers": [{"name": "c", "image": "x"}], "volumes": [volume]});
    let pvc = with(json!({"name": "v", "persistentVolumeClaim": {"claimName": "c"}}));
    for stateless in [
        json!({"name": "v", "emptyDir": {}}),
        json!({"name": "v", "secret": {"secretName": "s"}}),
        json!({"name": "v", "configMap": {"name": "c"}}),
        json!({"name": "v", "downwardAPI": {}}),
        json!({"name": "v", "projected": {"sources": []}}),
    ] {
        assert!(!is_stateful_pod(&running("u", with(stateless))));
    }
    assert!(is_stateful_pod(&running(
        "u",
        with(json!({"name": "v", "hostPath": {"path": "/"}}))
    )));

    let f = fixture();
    f.tracker
        .observed_pod_on_watch(&initializing("u", pvc.clone()), frozen());
    f.tracker.record_status_updated(&running("u", pvc.clone()));
    f.tracker.observed_pod_on_watch(&running("u", pvc), at(3));
    assert_eq!(f.observed(), ((0, 0.0), (1, 3.0)));
}

/// `TestFirstNetworkPodMetrics`.
#[test]
fn the_first_pod_network_pod_sets_the_gauge() {
    let f = fixture();
    let host = json!({"containers": [{"name": "c", "image": "x"}], "hostNetwork": true});
    for (uid, spec, t) in [
        ("host", host, 5),
        ("first", spec(), 30),
        ("next", spec(), 60),
    ] {
        f.tracker
            .observed_pod_on_watch(&initializing(uid, spec.clone()), frozen());
        f.tracker.record_status_updated(&running(uid, spec.clone()));
        f.tracker.observed_pod_on_watch(&running(uid, spec), at(t));
    }
    assert_eq!(f.metrics.first_network_pod_sli_duration.get(), 30.0);
}

/// (start, end) of each session, and the total pulling time, in seconds.
type PullingCase<'a> = (&'a [(i64, Option<i64>)], i64);

/// `TestCalculateImagePullingTime`.
#[test]
fn image_pulling_time_merges_overlaps() {
    let cases: &[PullingCase] = &[
        (&[], 0),
        (&[(0, Some(3)), (5, None), (10, Some(12))], 5),
        (&[(0, Some(2)), (5, Some(8)), (10, Some(15))], 10),
        (&[(0, Some(5)), (3, Some(8)), (7, Some(12))], 12),
        (&[(0, Some(10)), (2, Some(8)), (3, Some(5))], 10),
        (&[(0, Some(10)), (2, Some(5)), (3, Some(7))], 10),
        (
            &[
                (0, Some(8)),
                (2, Some(6)),
                (3, Some(5)),
                (15, Some(20)),
                (16, Some(18)),
                (17, Some(21)),
            ],
            14,
        ),
    ];
    for (sessions, want) in cases {
        let sessions: Vec<ImagePullSession> = sessions
            .iter()
            .map(|(start, end)| ImagePullSession {
                start: at(*start),
                end: end.map(at),
            })
            .collect();
        assert_eq!(
            calculate_image_pulling_time(&sessions),
            TimeDelta::seconds(*want)
        );
    }
}

fn total_duration_count() -> u64 {
    prometheus::default_registry()
        .gather()
        .iter()
        .find(|f| f.name() == "kubelet_pod_start_total_duration_seconds")
        .map_or(0, |f| {
            f.get_metric()
                .iter()
                .map(|m| m.get_histogram().get_sample_count())
                .sum()
        })
}

/// The kubelet's status writes and image pulls reach its tracker, and the next
/// delivery from the watch records the pod's startup.
#[tokio::test]
#[serial_test::serial]
async fn a_synced_pod_records_its_startup() {
    use kubernetes_rs_cri::fake::FakeCri;
    use kubernetes_rs_kubelet::kubelet::Kubelet;
    use kubernetes_rs_storage::{Storage, StorageBackend};

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let storage = Arc::new(StorageBackend::new_memory());
    let kubelet = Kubelet::new(
        "node-test".into(),
        storage.clone(),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    let mut spec = spec();
    spec["hostNetwork"] = json!(true);
    spec["nodeName"] = json!("node-test");
    let new_pod = pod("startup-uid", spec, json!({"phase": "Pending"}));
    let key = "/registry/pods/ns/p";
    let new_pod: Pod = storage.create(key, &new_pod).await.unwrap();
    kubelet
        .startup_latency
        .observed_pod_on_watch(&new_pod, Utc::now());
    let before = total_duration_count();

    assert!(kubelet.admit_pod(&new_pod).await);
    kubelet.sync_pod(&new_pod).await.unwrap();
    let written: Pod = storage.get(key).await.unwrap();
    kubelet
        .startup_latency
        .observed_pod_on_watch(&written, Utc::now());

    assert_eq!(total_duration_count(), before + 1, "{:?}", written.status);
}
