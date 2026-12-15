//! Ported from client-go `synctrack_test.go` (TestBasicLogic, TestAsyncLocking,
//! TestSingleFileCounting, TestSingleFileNegativeCounter).

use kubernetes_rs_client::synctrack::{AsyncTracker, SingleFileTracker};
use std::sync::Arc;

const TABLE: [(bool, bool, bool, bool); 4] = [
    // (synced, start, finish, expect_synced)
    (false, true, true, false),
    (true, true, false, false),
    (false, true, false, false),
    (true, true, true, true),
];

#[test]
fn basic_logic_single_file_and_async() {
    for (synced, start, finish, expect) in TABLE {
        let sft = SingleFileTracker::new(move || synced);
        let at = AsyncTracker::<&str>::new(move || synced);
        if start {
            sft.start();
            at.start("key");
        }
        if finish {
            sft.finished();
            at.finished(&"key");
        }
        assert_eq!(
            sft.has_synced(),
            expect,
            "single file {synced} {start} {finish}"
        );
        assert_eq!(at.has_synced(), expect, "async {synced} {start} {finish}");
    }
}

#[test]
fn async_tracker_is_thread_safe() {
    let at = Arc::new(AsyncTracker::<i32>::new(|| true));
    let handles: Vec<_> = (0..=10)
        .map(|i| {
            let at = Arc::clone(&at);
            std::thread::spawn(move || {
                at.start(i);
                at.finished(&i);
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert!(at.has_synced());
}

#[test]
fn single_file_counting() {
    let sft = SingleFileTracker::new(|| true);
    for _ in 0..100 {
        sft.start();
    }
    assert!(!sft.has_synced());
    for _ in 0..99 {
        sft.finished();
    }
    assert!(!sft.has_synced());
    sft.finished();
    assert!(sft.has_synced());
}

#[test]
#[should_panic(expected = "negative counter")]
fn single_file_negative_counter_panics() {
    SingleFileTracker::new(|| true).finished();
}
