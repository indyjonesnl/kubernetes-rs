//! Ported from client-go `synctrack_test.go` (TestBasicLogic, TestAsyncLocking,
//! TestSingleFileCounting, TestSingleFileNegativeCounter, TestNoStaleValue).

use kubernetes_rs_client::synctrack::{AsyncTracker, SingleFileTracker};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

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

/// `TestAsyncLocking`: each key is finished by another thread than the one
/// that started it. The barriers make all the starts, then all the finishes,
/// overlap.
#[test]
fn async_locking_with_start_and_finish_on_different_threads() {
    const KEYS: i32 = 11;
    let at = Arc::new(AsyncTracker::<i32>::new(|| true));
    let start = Arc::new(Barrier::new(KEYS as usize));
    let started = Arc::new(Barrier::new(KEYS as usize + 1));
    let finish = Arc::new(Barrier::new(KEYS as usize + 1));
    let finishers: Vec<_> = (0..KEYS)
        .map(|i| {
            let (at, start, started, finish) = (
                Arc::clone(&at),
                Arc::clone(&start),
                Arc::clone(&started),
                Arc::clone(&finish),
            );
            std::thread::spawn(move || {
                start.wait();
                at.start(i);
                std::thread::spawn(move || {
                    started.wait();
                    finish.wait();
                    at.finished(&i);
                })
            })
        })
        // Collect before joining: every starter must exist to pass `start`.
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect();
    started.wait();
    assert!(!at.has_synced());
    finish.wait();
    for h in finishers {
        h.join().unwrap();
    }
    assert!(at.has_synced());
}

/// `TestNoStaleValue`: while the upstream callback is blocked, a `start` that
/// happens before it returns must be seen by `has_synced`, which therefore
/// must ask upstream before it reads its own state.
fn no_stale_value<T: Send + Sync + 'static>(
    new: impl FnOnce(Box<dyn Fn() -> bool + Send + Sync>) -> T,
    start: fn(&T),
    finished: fn(&T),
    has_synced: fn(&T) -> bool,
) {
    let lock = Arc::new(Mutex::new(()));
    let upstream = Arc::clone(&lock);
    let tracker = Arc::new(new(Box::new(move || {
        let _held = upstream.lock().unwrap();
        true
    })));

    assert!(has_synced(&tracker));
    start(&tracker);
    assert!(!has_synced(&tracker));
    finished(&tracker);
    assert!(has_synced(&tracker));

    let held = lock.lock().unwrap();
    let reader = {
        let tracker = Arc::clone(&tracker);
        std::thread::spawn(move || has_synced(&tracker))
    };
    // Bias the schedule so that the reader is already blocked in upstream,
    // the ordering more likely to be buggy.
    std::thread::sleep(Duration::from_millis(10));
    start(&tracker);
    drop(held);
    assert!(!reader.join().unwrap(), "stale HasSynced");
}

#[test]
fn single_file_tracker_returns_no_stale_value() {
    no_stale_value(
        SingleFileTracker::new,
        SingleFileTracker::start,
        SingleFileTracker::finished,
        SingleFileTracker::has_synced,
    );
}

#[test]
fn async_tracker_returns_no_stale_value() {
    no_stale_value(
        AsyncTracker::<&str>::new,
        |t| t.start("key"),
        |t| t.finished(&"key"),
        AsyncTracker::has_synced,
    );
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
