//! Port of client-go's `synctrack` package
//! (`staging/src/k8s.io/client-go/tools/cache/synctrack/synctrack.go`):
//! helpers for propagating `HasSynced` to a controller, so it only reports
//! synced once every key from the informer's initial list has been processed,
//! not merely listed.

use std::collections::HashSet;
use std::hash::Hash;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

/// `AsyncTracker`: tracks individual keys across multiple worker threads.
pub struct AsyncTracker<T: Eq + Hash> {
    upstream_has_synced: Box<dyn Fn() -> bool + Send + Sync>,
    waiting: Mutex<HashSet<T>>,
}

impl<T: Eq + Hash> AsyncTracker<T> {
    pub fn new(upstream_has_synced: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            upstream_has_synced: Box::new(upstream_has_synced),
            waiting: Mutex::new(HashSet::new()),
        }
    }

    /// `Start`: call before processing each key of the initial list.
    pub fn start(&self, key: T) {
        self.waiting.lock().unwrap().insert(key);
    }

    /// `Finished`: call when done with a key; harmless without a matching
    /// `start` (synctrack.go:53-60).
    pub fn finished(&self, key: &T) {
        self.waiting.lock().unwrap().remove(key);
    }

    /// `HasSynced`: upstream synced and no initial-list key outstanding.
    pub fn has_synced(&self) -> bool {
        // Upstream is asked first, without holding our lock (synctrack.go:69-72).
        if !(self.upstream_has_synced)() {
            return false;
        }
        self.waiting.lock().unwrap().is_empty()
    }
}

/// `SingleFileTracker`: for events processed in order (a queue).
pub struct SingleFileTracker {
    count: AtomicI64,
    upstream_has_synced: Box<dyn Fn() -> bool + Send + Sync>,
}

impl SingleFileTracker {
    pub fn new(upstream_has_synced: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self {
            count: AtomicI64::new(0),
            upstream_has_synced: Box::new(upstream_has_synced),
        }
    }

    /// `Start`.
    pub fn start(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    /// `Finished`: panics if called without a matching `start`, exactly as
    /// upstream does (a logic error that would make `HasSynced` lie).
    pub fn finished(&self) {
        let result = self.count.fetch_sub(1, Ordering::SeqCst) - 1;
        assert!(
            result >= 0,
            "synctrack: negative counter; this logic error means HasSynced may return incorrect value"
        );
    }

    /// `HasSynced`.
    pub fn has_synced(&self) -> bool {
        if !(self.upstream_has_synced)() {
            return false;
        }
        self.count.load(Ordering::SeqCst) <= 0
    }
}
