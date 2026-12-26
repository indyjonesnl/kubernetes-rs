//! Kubernetes-style rate-limited work queue with deduplication.
//!
//! Modeled after client-go's `workqueue.RateLimitingInterface`. Controllers
//! enqueue resource keys from watch events; worker tasks pull keys and
//! reconcile one resource at a time. The queue provides:
//!
//! - **Deduplication**: a key already queued or being processed is not re-added
//! - **Rate limiting**: exponential backoff on failures (1s → 2s → 4s → ... → 5min cap)
//! - **Fair FIFO**: keys processed in arrival order
//! - **Shutdown**: graceful drain via `shutdown()`

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

use crate::ratelimiter::{
    BucketRateLimiter, ItemExponentialFailureRateLimiter, MaxOfRateLimiter, RateLimiter,
};
use crate::workqueue_metrics::{QueueMetrics, UNFINISHED_WORK_UPDATE_PERIOD};
use crate::WatchEvent;

/// Sentinel key that triggers a full `reconcile_all()` instead of
/// per-resource reconciliation. Used by controllers that don't
/// have a `reconcile_one()` method.
pub const RECONCILE_ALL_SENTINEL: &str = "__reconcile_all__";

/// Extract the resource identity key from a WatchEvent's storage key.
///
/// Storage keys follow `/registry/{resource_type}/{namespace}/{name}` for
/// namespaced resources or `/registry/{resource_type}/{name}` for
/// cluster-scoped resources.
///
/// Returns the key with the `/registry/` prefix stripped, e.g.
/// `deployments/default/my-deploy` or `namespaces/kube-system`.
pub fn extract_key(event: &WatchEvent) -> String {
    let storage_key = match event {
        WatchEvent::Added(key, _) => key,
        WatchEvent::Modified(key, _) => key,
        WatchEvent::Deleted(key, _) => key,
    };
    storage_key
        .strip_prefix("/registry/")
        .unwrap_or(storage_key)
        .to_string()
}

/// Configuration for work queue rate limiting.
pub struct WorkQueueConfig {
    /// Initial backoff duration after first failure. Default: 1 second.
    pub base_delay: Duration,
    /// Maximum backoff duration. Default: 5 minutes.
    pub max_delay: Duration,
}

impl Default for WorkQueueConfig {
    fn default() -> Self {
        Self {
            // Match K8s client-go defaults: 5ms base, 1000s max
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_secs(1000),
        }
    }
}

/// A rate-limited work queue with deduplication.
#[derive(Clone)]
pub struct WorkQueue {
    pub inner: Arc<Mutex<WorkQueueInner>>,
    pub notify: Arc<Notify>,
    pub config: Arc<WorkQueueConfig>,
    /// Signalled by `done()` when `processing` empties; awaited by
    /// `shut_down_with_drain`.
    drained: Arc<Notify>,
    /// `stopCh` of `updateUnfinishedWorkLoop` (queue.go:175-179): signalled by
    /// `shutdown`/`shut_down_with_drain`, which then wait for the task
    /// (`wg.Wait()`, queue.go:307-319, :327-342).
    metrics_stop: Arc<Notify>,
    /// `true` once the loop has exited (or never ran): every shutdown caller
    /// waits on it, as every caller runs `wg.Wait()`.
    metrics_exited: Arc<tokio::sync::watch::Sender<bool>>,
    /// `FixedItemIntervalRateLimiter` (kubernetes `pkg/controller/podautoscaler/rate_limiters.go:25-51`):
    /// when set, `requeue_rate_limited` always delays by this interval
    /// (`When` returns the interval), `num_requeues` reports 1 and `forget`
    /// is a no-op, instead of the default per-item exponential backoff.
    pub fixed_interval: Option<Duration>,
    /// Per-item back-off plus overall bucket, `DefaultTypedControllerRateLimiter`
    /// (default_rate_limiters.go:44-52) with the config's exponential bounds.
    limiter: Arc<dyn RateLimiter<String>>,
}

pub struct WorkQueueInner {
    /// Keys waiting to be processed (FIFO).
    pub queue: VecDeque<String>,
    /// Set of keys currently in `queue` (O(1) dedup check).
    pub dirty: HashSet<String>,
    /// Keys currently being processed by a worker.
    pub processing: HashSet<String>,
    /// Keys delayed until a deadline (waiting for backoff).
    pub delayed: HashMap<String, Instant>,
    /// Min-heap over `delayed` deadlines (`waitForPriorityQueue`,
    /// delaying_queue.go:38-84), so promotion pops only matured entries
    /// instead of scanning every delayed key on each `get()`. Entries are
    /// removed lazily: one is live only while `delayed[key]` still holds the
    /// same deadline (a later `add`/earlier re-insert leaves a stale twin).
    delayed_heap: BinaryHeap<Reverse<(Instant, String)>>,
    /// Whether the queue has been shut down.
    pub shutdown: bool,
    /// `q.drain` (queue.go): set by `ShutDownWithDrain`, cleared by a later
    /// `ShutDown`, which forces the drain wait to stop.
    pub drain: bool,
    /// `workqueue_*` metrics; `None` for an unnamed queue (client-go
    /// `newQueueMetrics`: an empty name selects `noMetrics`).
    pub metrics: Option<QueueMetrics>,
}

impl Default for WorkQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkQueue {
    /// Create a new work queue with default rate limiting.
    pub fn new() -> Self {
        Self::with_config(WorkQueueConfig::default())
    }

    /// A queue that records the `workqueue_*` metrics under `name`
    /// (`workqueue.TypedRateLimitingQueueConfig{Name: name}`), see
    /// [`crate::workqueue_metrics`]. Must be created inside a tokio runtime
    /// to refresh the unfinished-work gauges; outside one they stay at 0.
    pub fn named(name: &str) -> Self {
        Self::named_with_config(name, WorkQueueConfig::default())
    }

    /// [`Self::named`] with custom rate limiting configuration.
    pub fn named_with_config(name: &str, config: WorkQueueConfig) -> Self {
        let q = Self::build(config, (!name.is_empty()).then(|| QueueMetrics::new(name)));
        // `updateUnfinishedWorkLoop` is only started for a queue with metrics
        // (queue.go:175-179).
        if q.inner.try_lock().is_ok_and(|i| i.metrics.is_some()) {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let weak = Arc::downgrade(&q.inner);
                let stop = q.metrics_stop.clone();
                let exited = q.metrics_exited.clone();
                exited.send_replace(false);
                handle.spawn(async move {
                    let mut tick = tokio::time::interval(UNFINISHED_WORK_UPDATE_PERIOD);
                    loop {
                        tokio::select! {
                            _ = tick.tick() => {}
                            _ = stop.notified() => break,
                        }
                        let Some(inner) = weak.upgrade() else { break };
                        let mut inner = inner.lock().await;
                        if inner.shutdown {
                            break;
                        }
                        if let Some(m) = inner.metrics.as_mut() {
                            m.update_unfinished_work();
                        }
                    }
                    // Also reached when the queue was dropped (`weak` dead).
                    exited.send_replace(true);
                });
            }
        }
        q
    }

    /// A named queue whose rate limiter is the upstream HPA one:
    /// `workqueue.NewTypedRateLimitingQueueWithConfig(NewDefaultHPARateLimiter(interval), ...)`
    /// (`horizontal.go:156-161`), a `FixedItemIntervalRateLimiter`
    /// (`rate_limiters.go:53-57`). A zero interval requeues immediately.
    pub fn named_with_fixed_interval(name: &str, interval: Duration) -> Self {
        let mut q = Self::named(name);
        q.fixed_interval = Some(interval);
        q
    }

    /// A named queue whose only rate limiter is
    /// `NewTypedItemExponentialFailureRateLimiter(base_delay, max_delay)`,
    /// without the overall token bucket the other constructors add.
    pub fn named_with_item_exponential(
        name: &str,
        base_delay: Duration,
        max_delay: Duration,
    ) -> Self {
        let mut q = Self::named(name);
        q.limiter = Arc::new(ItemExponentialFailureRateLimiter::<String>::new(
            base_delay, max_delay,
        ));
        q
    }

    /// Create a new work queue with custom rate limiting configuration.
    pub fn with_config(config: WorkQueueConfig) -> Self {
        Self::build(config, None)
    }

    fn build(config: WorkQueueConfig, metrics: Option<QueueMetrics>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(WorkQueueInner {
                queue: VecDeque::new(),
                dirty: HashSet::new(),
                processing: HashSet::new(),
                delayed: HashMap::new(),
                delayed_heap: BinaryHeap::new(),
                shutdown: false,
                drain: false,
                metrics,
            })),
            notify: Arc::new(Notify::new()),
            limiter: Arc::new(MaxOfRateLimiter::new(vec![
                Box::new(ItemExponentialFailureRateLimiter::<String>::new(
                    config.base_delay,
                    config.max_delay,
                )),
                Box::new(BucketRateLimiter::new(10.0, 100)),
            ])),
            config: Arc::new(config),
            drained: Arc::new(Notify::new()),
            metrics_stop: Arc::new(Notify::new()),
            metrics_exited: Arc::new(tokio::sync::watch::channel(true).0),
            fixed_interval: None,
        }
    }

    /// Add a key to the queue. If the key is already queued or being
    /// processed, this is a no-op (deduplication).
    pub async fn add(&self, key: String) {
        let mut inner = self.inner.lock().await;
        if inner.shutdown {
            return;
        }
        // If already queued, nothing to do
        if inner.dirty.contains(&key) {
            return;
        }
        // `q.metrics.add(item)` follows the dirty check (queue.go:230-235).
        if let Some(m) = inner.metrics.as_mut() {
            m.add(&key);
        }
        // Mark as dirty. If the key is currently being processed,
        // done() will see the dirty flag and re-queue it.
        inner.dirty.insert(key.clone());
        if inner.processing.contains(&key) {
            // Will be re-queued when done() is called
            return;
        }
        inner.queue.push_back(key);
        drop(inner);
        self.notify.notify_one();
    }

    /// `AddAfter` (delaying_queue.go:248-269): `Add` the key once `delay` has
    /// passed. A pending `add` or a run in progress does not cancel it.
    pub async fn add_after(&self, key: String, delay: Duration) {
        let mut inner = self.inner.lock().await;
        if inner.shutdown {
            return;
        }
        // `q.metrics.retry()` precedes everything else in `AddAfter`
        // (delaying_queue.go:255).
        if let Some(m) = inner.metrics.as_ref() {
            m.retry();
        }
        // "immediately add things with no delay" (:257-261).
        if delay.is_zero() {
            drop(inner);
            self.add(key).await;
            return;
        }
        let deadline = Instant::now() + delay;
        // delaying_queue.go `insert`: "if the entry already exists, update
        // the time only if it would cause the item to be queued sooner".
        // A heap entry is pushed only for a new key or an earlier deadline;
        // otherwise nothing changes (upstream returns without touching the
        // heap), so repeated AddAfter calls cannot grow `delayed_heap`.
        let push = match inner.delayed.entry(key.clone()) {
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(deadline);
                true
            }
            std::collections::hash_map::Entry::Occupied(mut e) => {
                if deadline < *e.get() {
                    e.insert(deadline);
                    true
                } else {
                    false
                }
            }
        };
        if push {
            inner.delayed_heap.push(Reverse((deadline, key)));
        }
        drop(inner);
        // Wake up get() so it can recalculate its sleep deadline
        self.notify.notify_one();
    }

    /// Get the next key to process. Blocks until a key is available
    /// or the queue is shut down. Returns `None` on shutdown.
    ///
    /// Safe for any number of concurrent callers, which is what lets a
    /// controller run a worker pool over one queue. Two properties carry that:
    ///
    /// 1. A key moves into `processing` under the same lock that pops it, so no
    ///    two workers ever hold the same key, and `add()` for a key already in
    ///    `processing` only marks it dirty — `done()` re-queues it afterwards.
    ///    That is client-go's dirty/processing split: `Add` returns early on
    ///    `processing.Has(item)`
    ///    (staging/src/k8s.io/client-go/util/workqueue/queue.go:227, early
    ///    return at 245-247) and `Done` re-pushes only then (queue.go:289,
    ///    push at 297).
    ///
    /// 2. No wake-up is lost. `add()` and `done()` each notify for the single
    ///    key they enqueue, matching upstream's `cond.Signal()` (queue.go:250
    ///    and 298). The delayed-item promotion below is the one path that
    ///    enqueues MANY keys while notifying none — and it does not need to:
    ///    a worker parks on `tokio::select!` over `notified()` AND a sleep to
    ///    the earliest `delayed` deadline, so every parked worker wakes on that
    ///    deadline by itself and re-checks the queue. Upstream reaches the same
    ///    place differently: its delaying queue promotes ready items from a
    ///    separate `waitingLoop` goroutine
    ///    (util/workqueue/delaying_queue.go:276) by calling `q.Add(entry.data)`
    ///    (drain loop 298-307, `Add` at 305), so each promoted item signals
    ///    once. Both designs guarantee a promoted batch gets drained; ours does
    ///    it with per-worker timers instead of a promoter goroutine.
    ///
    /// The tests `worker_pool_drains_every_promoted_delayed_key` and
    /// `a_key_re_added_while_processing_is_not_handed_to_a_second_worker` pin
    /// both properties, since a pool over this queue depends on them.
    pub async fn get(&self) -> Option<String> {
        loop {
            // Register for wake-ups BEFORE taking the lock and keep the
            // registration across the unlock: `shutdown()` uses
            // `notify_waiters()`, which stores no permit, so a `Notified`
            // created after the lock was released could miss it and park the
            // worker forever. client-go gets this for free because
            // `cond.Wait` releases the same mutex `ShutDown` holds
            // (queue.go Get :265-285, ShutDown :307).
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let next_deadline = {
                let mut inner = self.inner.lock().await;
                if inner.shutdown && inner.queue.is_empty() {
                    return None;
                }

                // Promote delayed items that are now ready (`waitingLoop`,
                // delaying_queue.go:276-307: pop the heap while the head is due).
                let now = Instant::now();
                while let Some(Reverse((deadline, _))) = inner.delayed_heap.peek() {
                    if *deadline > now {
                        break;
                    }
                    let Reverse((deadline, key)) = inner.delayed_heap.pop().expect("peeked");
                    // Stale twin: the key was promoted, re-added or moved earlier.
                    if inner.delayed.get(&key) != Some(&deadline) {
                        continue;
                    }
                    inner.delayed.remove(&key);
                    // `waitingLoop` hands the matured entry to `Add`
                    // (delaying_queue.go:305): a key being processed is only
                    // marked dirty, and `done()` re-queues it.
                    if inner.dirty.insert(key.clone()) {
                        if let Some(m) = inner.metrics.as_mut() {
                            m.add(&key);
                        }
                        if !inner.processing.contains(&key) {
                            inner.queue.push_back(key);
                        }
                    }
                }

                // Try to dequeue
                if let Some(key) = inner.queue.pop_front() {
                    inner.dirty.remove(&key);
                    inner.processing.insert(key.clone());
                    if let Some(m) = inner.metrics.as_mut() {
                        m.get(&key);
                    }
                    return Some(key);
                }
                if inner.shutdown {
                    return None;
                }
                // Skip stale heap heads so the sleep targets a live deadline.
                loop {
                    let Some(Reverse((deadline, key))) = inner.delayed_heap.peek() else {
                        break None;
                    };
                    if inner.delayed.get(key) == Some(deadline) {
                        break Some(*deadline);
                    }
                    inner.delayed_heap.pop();
                }
            };

            // Nothing ready — wait for notification or next delayed deadline
            match next_deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if deadline > now {
                        tokio::select! {
                            _ = &mut notified => {}
                            _ = tokio::time::sleep(deadline - now) => {}
                        }
                    }
                    // Loop back to check/promote
                }
                None => {
                    notified.await;
                }
            }
        }
    }

    /// `Done` (queue.go:289-305): must be called after `get()`. A key re-added
    /// while it was being processed is queued again at once.
    pub async fn done(&self, key: &str) {
        let mut inner = self.inner.lock().await;
        // `q.metrics.done(item)` is the first thing `Done` does (queue.go:288).
        if let Some(m) = inner.metrics.as_mut() {
            m.done(key);
        }
        inner.processing.remove(key);
        let requeue = inner.dirty.contains(key);
        if requeue {
            inner.queue.push_back(key.to_string());
        }
        let drained = inner.processing.is_empty();
        drop(inner);
        if requeue {
            self.notify.notify_one();
        }
        // `ShutDownWithDrain` waits on `cond.Wait` until processing is empty
        // (queue.go:327-342). Upstream's `Done` signals that same condition
        // for a re-queued key too (:297-300).
        if drained {
            self.drained.notify_waiters();
        }
    }

    /// `AddRateLimited`: re-queue a key after `limiter.When(key)`, the max of
    /// its exponential back-off and the overall bucket. Called when
    /// reconciliation fails.
    pub async fn requeue_rate_limited(&self, key: String) {
        // `AddRateLimited` is `AddAfter(item, limiter.When(item))`; the fixed
        // limiter's `When` is its interval and it keeps no per-item state.
        if let Some(interval) = self.fixed_interval {
            self.add_after(key, interval).await;
            return;
        }
        let delay = self.limiter.when(&key);
        self.add_after(key, delay).await;
    }

    /// `NumRequeues`: how many times the key has been rate-limit requeued
    /// since the last `forget`.
    pub async fn num_requeues(&self, key: &str) -> u32 {
        // `FixedItemIntervalRateLimiter.NumRequeues` is always 1.
        if self.fixed_interval.is_some() {
            return 1;
        }
        self.limiter.num_requeues(&key.to_string()) as u32
    }

    /// `Forget`: clear the failure counter for a key. Called after successful
    /// reconciliation.
    pub async fn forget(&self, key: &str) {
        // `FixedItemIntervalRateLimiter.Forget` does nothing.
        if self.fixed_interval.is_some() {
            return;
        }
        self.limiter.forget(&key.to_string());
    }

    /// Signal shutdown. After this, `get()` returns `None` once the
    /// queue is drained.
    pub async fn shutdown(&self) {
        let mut inner = self.inner.lock().await;
        // `ShutDown` (queue.go:307-319): `q.drain = false`, which also
        // releases any `ShutDownWithDrain` still waiting.
        inner.drain = false;
        inner.shutdown = true;
        drop(inner);
        self.notify.notify_waiters();
        self.drained.notify_waiters();
        self.stop_metrics_task();
        self.wait_metrics_task().await;
    }

    /// Ask the unfinished-work loop to stop (`close(q.stopCh)`).
    fn stop_metrics_task(&self) {
        self.metrics_stop.notify_one();
    }

    /// `defer q.wg.Wait()`: every shutdown caller waits for the loop to exit.
    async fn wait_metrics_task(&self) {
        let mut rx = self.metrics_exited.subscribe();
        let _ = rx.wait_for(|exited| *exited).await;
    }

    /// `ShuttingDown` (queue.go:344).
    pub async fn shutting_down(&self) -> bool {
        self.inner.lock().await.shutdown
    }

    /// `ShutDownWithDrain` (queue.go:327-342): shut down, then block until
    /// every key a worker is processing has been `done()`, or until a later
    /// `shutdown()` clears the drain flag (`for q.processing.Len() != 0 &&
    /// q.drain`).
    pub async fn shut_down_with_drain(&self) {
        {
            let mut inner = self.inner.lock().await;
            inner.drain = true;
            inner.shutdown = true;
        }
        self.notify.notify_waiters();
        self.stop_metrics_task();
        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            {
                let inner = self.inner.lock().await;
                if inner.processing.is_empty() || !inner.drain {
                    break;
                }
            }
            drained.await;
        }
        self.wait_metrics_task().await;
    }

    /// Returns the number of keys currently waiting in the queue.
    pub async fn len(&self) -> usize {
        let inner = self.inner.lock().await;
        inner.queue.len()
    }

    /// Returns true if the queue is empty.
    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }
}

#[cfg(test)]
mod delay_heap_tests {
    use super::*;

    /// delaying_queue.go `insert`: an existing key with an earlier-or-equal
    /// deadline leaves the heap untouched; an earlier deadline adds one entry.
    #[tokio::test]
    async fn repeated_add_after_does_not_grow_heap() {
        let q = WorkQueue::new();
        for _ in 0..50 {
            q.add_after("k".to_string(), Duration::from_secs(60)).await;
        }
        assert_eq!(q.inner.lock().await.delayed_heap.len(), 1);
        q.add_after("k".to_string(), Duration::from_secs(30)).await;
        assert_eq!(q.inner.lock().await.delayed_heap.len(), 2);
        q.add_after("k".to_string(), Duration::from_secs(90)).await;
        assert_eq!(q.inner.lock().await.delayed_heap.len(), 2);
    }
}
