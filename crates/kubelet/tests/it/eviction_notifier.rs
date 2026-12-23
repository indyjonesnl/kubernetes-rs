//! Ports of `pkg/kubelet/eviction/memory_threshold_notifier_test.go`
//! (TestUpdateThreshold, TestUpdateThresholdWithInvalidSummary, TestStart,
//! TestThresholdDescription) plus mountinfo and v1 cgroup-file checks.

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use kubernetes_rs_kubelet::eviction::{EvictionSignal, EvictionThreshold, EvictionValue};
use kubernetes_rs_kubelet::eviction_notifier::*;
use tokio::sync::mpsc;

const GI: u64 = 1 << 30;
const TEST_CGROUP_PATH: &str = "/sys/fs/cgroups/memory";

struct FakeNotifier {
    events: usize,
    stopped: AtomicUsize,
}
impl CgroupNotifier for FakeNotifier {
    fn start(&self, tx: mpsc::Sender<()>) {
        for _ in 0..self.events {
            tx.blocking_send(()).unwrap();
        }
    }
    fn stop(&self) {
        self.stopped.fetch_add(1, Ordering::SeqCst);
    }
}

struct FakeFactory {
    calls: Mutex<Vec<(String, String, i64)>>,
    fail: bool,
    notifier: Arc<FakeNotifier>,
}
impl FakeFactory {
    fn new(fail: bool, events: usize) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(vec![]),
            fail,
            notifier: Arc::new(FakeNotifier {
                events,
                stopped: AtomicUsize::new(0),
            }),
        })
    }
}
impl NotifierFactory for FakeFactory {
    fn new_cgroup_notifier(
        &self,
        path: &str,
        attr: &str,
        threshold: i64,
    ) -> io::Result<Arc<dyn CgroupNotifier>> {
        self.calls
            .lock()
            .unwrap()
            .push((path.into(), attr.into(), threshold));
        if self.fail {
            return Err(io::Error::other("unexpected error"));
        }
        Ok(self.notifier.clone())
    }
}

fn stats(available: u64, working_set: u64, usage: u64) -> MemoryStats {
    MemoryStats {
        available_bytes: Some(available),
        working_set_bytes: Some(working_set),
        usage_bytes: Some(usage),
    }
}

fn summary(m: MemoryStats, allocatable: bool) -> MemorySummary {
    if allocatable {
        MemorySummary {
            pods_container_memory: Some(m),
            ..Default::default()
        }
    } else {
        MemorySummary {
            node_memory: Some(m),
            ..Default::default()
        }
    }
}

fn threshold(allocatable: bool, hard: bool, value: EvictionValue) -> MemoryThreshold {
    MemoryThreshold {
        allocatable,
        hard,
        value,
    }
}

fn notifier(
    t: MemoryThreshold,
    f: Arc<FakeFactory>,
    handler: Arc<dyn Fn(String) + Send + Sync>,
) -> MemoryThresholdNotifier {
    MemoryThresholdNotifier::with_cgroup_path(t, TEST_CGROUP_PATH.into(), f, handler)
}

fn noop() -> Arc<dyn Fn(String) + Send + Sync> {
    Arc::new(|_| {})
}

#[test]
fn update_threshold() {
    // (description, available, working_set, usage, allocatable, expected, err)
    let cases = [
        (
            "node level threshold",
            3 * GI,
            GI,
            2 * GI,
            false,
            4 * GI,
            false,
        ),
        (
            "allocatable threshold",
            4 * GI,
            GI,
            3 * GI,
            true,
            6 * GI,
            false,
        ),
        (
            "error updating node level threshold",
            3 * GI,
            GI,
            2 * GI,
            false,
            4 * GI,
            true,
        ),
    ];
    for (desc, avail, ws, usage, alloc, expected, err) in cases {
        let f = FakeFactory::new(err, 0);
        let m = notifier(
            threshold(alloc, true, EvictionValue::bytes(GI)),
            f.clone(),
            noop(),
        );
        let res = m.update_threshold(&summary(stats(avail, ws, usage), alloc));
        assert_eq!(res.is_err(), err, "{desc}: {res:?}");
        assert_eq!(
            *f.calls.lock().unwrap(),
            vec![(
                TEST_CGROUP_PATH.to_string(),
                MEMORY_USAGE_ATTRIBUTE.to_string(),
                expected as i64
            )],
            "{desc}"
        );
    }
}

#[test]
fn update_threshold_stops_previous_notifier_and_uses_percentage() {
    let f = FakeFactory::new(false, 0);
    let m = notifier(
        threshold(false, true, EvictionValue::Percentage(25.0)),
        f.clone(),
        noop(),
    );
    m.update_threshold(&summary(stats(3 * GI, GI, GI), false))
        .unwrap();
    m.update_threshold(&summary(stats(3 * GI, GI, GI), false))
        .unwrap();
    // capacity 4Gi, 25% => 3Gi memcg threshold; inactive_file 0.
    assert_eq!(f.calls.lock().unwrap()[1].2, (3 * GI) as i64);
    assert_eq!(f.notifier.stopped.load(Ordering::SeqCst), 1);
}

#[test]
fn percentage_memcg_threshold_is_a_float32_quantity() {
    let f = FakeFactory::new(false, 0);
    let m = notifier(
        threshold(false, true, EvictionValue::Percentage(5.0)),
        f.clone(),
        noop(),
    );
    m.update_threshold(&summary(
        stats(9_000_000_000, 1_000_000_000, 1_000_000_000),
        false,
    ))
    .unwrap();
    assert_eq!(f.calls.lock().unwrap()[0].2, 9_499_999_993);
}

#[test]
fn update_threshold_with_invalid_summary() {
    let t = || threshold(false, true, EvictionValue::bytes(0));
    let f = FakeFactory::new(false, 0);
    let m = notifier(t(), f.clone(), noop());
    assert!(m
        .update_threshold(&MemorySummary {
            node_memory: Some(MemoryStats::default()),
            ..Default::default()
        })
        .is_err());
    let m = notifier(
        threshold(true, true, EvictionValue::bytes(0)),
        f.clone(),
        noop(),
    );
    assert!(m
        .update_threshold(&MemorySummary {
            node_memory: Some(MemoryStats::default()),
            pods_container_memory: None,
        })
        .is_err());
    assert!(f.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn start() {
    let f = FakeFactory::new(false, 4);
    let count = Arc::new(AtomicUsize::new(0));
    let c = count.clone();
    let m = notifier(
        threshold(false, true, EvictionValue::bytes(0)),
        f.clone(),
        Arc::new(move |_| {
            c.fetch_add(1, Ordering::SeqCst);
        }),
    );
    m.update_threshold(&summary(stats(0, 0, 0), false)).unwrap();
    assert_eq!(f.calls.lock().unwrap()[0].2, 0);
    let _ = tokio::time::timeout(std::time::Duration::from_millis(500), m.start()).await;
    assert_eq!(count.load(Ordering::SeqCst), 4);
}

#[test]
fn threshold_description() {
    let cases = [
        (false, true, vec!["hard"], vec!["allocatable", "soft"]),
        (false, false, vec!["soft"], vec!["allocatable", "hard"]),
        (true, false, vec!["soft", "allocatable"], vec!["hard"]),
        (true, true, vec!["hard", "allocatable"], vec!["soft"]),
    ];
    for (alloc, hard, want, omit) in cases {
        let m = notifier(
            threshold(alloc, hard, EvictionValue::bytes(2 * GI)),
            FakeFactory::new(false, 0),
            noop(),
        );
        let d = m.description();
        for w in want {
            assert!(d.contains(w), "{d} should contain {w}");
        }
        for o in omit {
            assert!(!d.contains(o), "{d} should not contain {o}");
        }
    }
}

#[test]
fn memory_mount_point_from_mountinfo() {
    let mi = "25 24 0:22 / /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu\n\
              26 24 0:23 / /sys/fs/cgroup/memory rw,nosuid shared:11 - cgroup cgroup rw,memory\n";
    assert_eq!(
        memory_cgroup_mount_point(mi).as_deref(),
        Some("/sys/fs/cgroup/memory")
    );
    let v2 = "30 24 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw,memory\n";
    assert_eq!(memory_cgroup_mount_point(v2), None);
}

#[test]
fn new_cgroup_notifier_missing_path_errors_or_is_disabled() {
    // On cgroup v1 a missing attribute file is an error; on v2 the notifier
    // is the disabled no-op, as upstream.
    let r = new_cgroup_notifier("/nonexistent-cgroup", MEMORY_USAGE_ATTRIBUTE, 1);
    if let Ok(n) = r {
        let (tx, _rx) = mpsc::channel(1);
        n.start(tx);
        n.stop();
    }
}

/// eviction_manager.go:195-207: one notifier per memory.available value.
#[test]
fn memory_thresholds_split_hard_and_soft() {
    let threshold = |signal, hard, soft| EvictionThreshold {
        signal,
        hard,
        soft,
        grace_period: None,
    };
    let got = memory_thresholds(&[
        threshold(
            EvictionSignal::MemoryAvailable,
            Some(EvictionValue::Percentage(5.0)),
            Some(EvictionValue::Percentage(10.0)),
        ),
        threshold(
            EvictionSignal::NodeFsAvailable,
            Some(EvictionValue::Percentage(5.0)),
            None,
        ),
    ]);
    let hard: Vec<bool> = got.iter().map(|t| t.hard).collect();
    assert_eq!(hard, [true, false]);
}

/// stats/helper.go `cadvisorInfoToMemoryStats`.
#[test]
fn root_memory_stats_subtract_inactive_file() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("memory.usage_in_bytes"), "700\n").unwrap();
    std::fs::write(
        dir.path().join("memory.stat"),
        "cache 9\ntotal_inactive_file 200\n",
    )
    .unwrap();
    assert_eq!(
        root_memory_stats(dir.path(), 1000),
        MemoryStats {
            usage_bytes: Some(700),
            working_set_bytes: Some(500),
            available_bytes: Some(500),
        }
    );
}
