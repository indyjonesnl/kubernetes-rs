//! `pkg/kubelet/util/node_startup_latency_tracker_test.go`, and where the
//! kubelet records each event (`kubelet_node_status.go`).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use kubernetes_rs_cri::fake::FakeCri;
use kubernetes_rs_cri::v1;
use kubernetes_rs_kubelet::kubelet::Kubelet;
use kubernetes_rs_kubelet::node_startup_latency_tracker::{
    boot_time_from_proc_stat, NodeStartupLatencyTracker, Time, NODE_STARTUP_DURATION,
    NODE_STARTUP_POST_REGISTRATION_DURATION, NODE_STARTUP_PRE_KUBELET_DURATION,
    NODE_STARTUP_PRE_REGISTRATION_DURATION, NODE_STARTUP_REGISTRATION_DURATION,
};
use kubernetes_rs_kubelet::runtime_state::{NETWORK_READY, RUNTIME_READY};
use kubernetes_rs_storage::StorageBackend;

/// Pre-kubelet, pre-registration, registration, post-registration, total.
fn gauges() -> [f64; 5] {
    [
        &NODE_STARTUP_PRE_KUBELET_DURATION,
        &NODE_STARTUP_PRE_REGISTRATION_DURATION,
        &NODE_STARTUP_REGISTRATION_DURATION,
        &NODE_STARTUP_POST_REGISTRATION_DURATION,
        &NODE_STARTUP_DURATION,
    ]
    .map(|g| g.get())
}

/// A tracker started 100ms after boot, and the step of its clock.
fn tracker() -> (NodeStartupLatencyTracker, impl Fn(u64)) {
    for g in [
        &NODE_STARTUP_PRE_KUBELET_DURATION,
        &NODE_STARTUP_PRE_REGISTRATION_DURATION,
        &NODE_STARTUP_REGISTRATION_DURATION,
        &NODE_STARTUP_POST_REGISTRATION_DURATION,
        &NODE_STARTUP_DURATION,
    ] {
        g.set(0.0);
    }
    let start = Time {
        wall: SystemTime::UNIX_EPOCH + Duration::from_secs(1000),
        monotonic: Instant::now(),
    };
    let now = Arc::new(Mutex::new(start));
    let clock = now.clone();
    let tracker = NodeStartupLatencyTracker::with_clock(
        Some(start.wall - Duration::from_millis(100)),
        Box::new(move || *clock.lock().unwrap()),
    );
    let step = move |ms| {
        let mut now = now.lock().unwrap();
        now.wall += Duration::from_millis(ms);
        now.monotonic += Duration::from_millis(ms);
    };
    (tracker, step)
}

/// `TestRecordAllTimestamps`, with the repeated events of the
/// `TestRecord*` tests: only the first of each counts.
#[test]
#[serial_test::serial]
fn each_first_event_sets_its_gauges() {
    let (tracker, step) = tracker();
    step(800);
    tracker.record_attempt_register_node();
    assert_eq!(gauges(), [0.0; 5]);
    step(400);
    tracker.record_attempt_register_node();
    tracker.record_registered_new_node();
    assert_eq!(gauges(), [0.1, 0.8, 0.4, 0.0, 0.0]);
    step(1100);
    tracker.record_registered_new_node();
    tracker.record_node_ready();
    assert_eq!(gauges(), [0.1, 0.8, 0.4, 1.1, 2.4]);
    step(500);
    tracker.record_node_ready();
    assert_eq!(gauges(), [0.1, 0.8, 0.4, 1.1, 2.4]);
}

/// A node that was not newly registered (a restart) records nothing.
#[test]
#[serial_test::serial]
fn events_out_of_order_record_nothing() {
    let (tracker, step) = tracker();
    step(100);
    tracker.record_registered_new_node();
    tracker.record_attempt_register_node();
    tracker.record_node_ready();
    assert_eq!(gauges(), [0.0; 5]);
}

#[test]
fn boot_time_is_the_btime_of_proc_stat() {
    let stat = "cpu 1 2 3\nintr 4\nbtime 1700000000\nprocesses 5\n";
    assert_eq!(
        boot_time_from_proc_stat(stat),
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
    );
    assert_eq!(boot_time_from_proc_stat("cpu 1 2 3\n"), None);
}

#[tokio::test]
#[serial_test::serial]
async fn registering_and_becoming_ready_records_the_node_startup() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("fake-cri.sock");
    let fake = FakeCri::new();
    let _server = fake.serve(&sock);
    std::env::set_var(
        "CONTAINER_RUNTIME_ENDPOINT",
        format!("unix://{}", sock.display()),
    );
    let kubelet = Kubelet::new(
        "node-test".into(),
        Arc::new(StorageBackend::new_memory()),
        10,
        dir.path().join("vols").display().to_string(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "bridge".into(),
        String::new(),
    )
    .await
    .unwrap();
    for g in [
        &NODE_STARTUP_POST_REGISTRATION_DURATION,
        &NODE_STARTUP_DURATION,
    ] {
        g.set(0.0);
    }

    kubelet.register_node().await.unwrap();
    let [pre_kubelet, pre_registration, registration, post, total] = gauges();
    assert!(pre_kubelet > 0.0 && pre_registration > 0.0 && registration > 0.0);
    assert_eq!((post, total), (0.0, 0.0));

    // A status written while the runtime is unchecked is NotReady.
    kubelet.update_node_status().await.unwrap();
    assert_eq!(gauges()[3..], [0.0, 0.0]);
    // The fake runtime has no `Status`.
    let conditions = [RUNTIME_READY, NETWORK_READY]
        .map(|r#type| v1::RuntimeCondition {
            r#type: r#type.to_string(),
            status: true,
            ..Default::default()
        })
        .to_vec();
    kubelet
        .runtime_state
        .update_from_status(Ok(v1::StatusResponse {
            status: Some(v1::RuntimeStatus { conditions }),
            ..Default::default()
        }));
    kubelet.update_node_status().await.unwrap();
    let [.., post, total] = gauges();
    assert!(post > 0.0 && total > 0.0, "{post} {total}");
}
