//! Unit tests moved from `src/workqueue.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use kubernetes_rs_storage::WatchEvent;
    pub use std::collections::{HashMap, HashSet, VecDeque};
    pub use std::sync::Arc;
    pub use std::time::{Duration, Instant};
    pub use tokio::sync::{Mutex, Notify};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_storage::workqueue::*;

    /// Many parked workers and a shutdown racing their park must all return
    /// `None` (queue.go ShutDown :307 wakes every `cond.Wait`er).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_wakes_every_worker_even_when_racing_the_park() {
        for _ in 0..200 {
            let q = WorkQueue::new();
            let mut hs = Vec::new();
            for _ in 0..8 {
                let q = q.clone();
                hs.push(tokio::spawn(async move { q.get().await }));
            }
            tokio::task::yield_now().await;
            q.shutdown().await;
            for h in hs {
                let r = tokio::time::timeout(Duration::from_secs(5), h)
                    .await
                    .expect("worker hung after shutdown")
                    .unwrap();
                assert!(r.is_none());
            }
        }
    }

    /// `TestShutDownWithDrain`: drain blocks until in-flight items are done.
    #[tokio::test]
    async fn shut_down_with_drain_waits_for_processing() {
        let q = WorkQueue::new();
        q.add("a".into()).await;
        let k = q.get().await.unwrap();
        let q2 = q.clone();
        let h = tokio::spawn(async move { q2.shut_down_with_drain().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(q.shutting_down().await);
        assert!(!h.is_finished());
        q.done(&k).await;
        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("drain never finished")
            .unwrap();
    }

    /// `ShutDown` after `ShutDownWithDrain` forces the drain wait to stop
    /// (queue.go:321-324, `for q.processing.Len() != 0 && q.drain`).
    #[tokio::test]
    async fn shutdown_cancels_active_drain() {
        let q = WorkQueue::new();
        q.add("a".into()).await;
        let _k = q.get().await.unwrap();
        let q2 = q.clone();
        let h = tokio::spawn(async move { q2.shut_down_with_drain().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!h.is_finished());
        q.shutdown().await;
        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("shutdown did not release the drain")
            .unwrap();
    }

    /// `TestQueueDrainageUsingShutDownWithDrainWithDirtyItem`: a key re-added
    /// while processing is handed out again after `done`, and the queue only
    /// reports shut down once that second run is done too. The drain itself
    /// returns as soon as `processing` empties (queue.go:339-341).
    #[tokio::test]
    async fn shut_down_with_drain_with_dirty_item() {
        let q = WorkQueue::new();
        q.add("foo".into()).await;
        let gotten = q.get().await.unwrap();
        q.add("foo".into()).await;
        let q2 = q.clone();
        let mut h = tokio::spawn(async move { q2.shut_down_with_drain().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(q.shutting_down().await);
        q.done(&gotten).await;
        // `ShutDownWithDrain` returns once `processing` is empty
        // (queue.go:339-341), even though `Done` re-queued the dirty key; the
        // key stays available to `get()` after shutdown.
        tokio::time::timeout(Duration::from_secs(5), &mut h)
            .await
            .expect("drain never finished")
            .unwrap();
        let again = tokio::time::timeout(Duration::from_secs(5), q.get())
            .await
            .expect("dirty item was not handed out again")
            .expect("should not have been done");
        q.done(&again).await;
        let r = tokio::time::timeout(Duration::from_secs(5), q.get())
            .await
            .expect("get hung after drain");
        assert!(r.is_none(), "should have been done");
    }

    /// A key re-added while processing whose cooldown is still running when the
    /// queue shuts down is not something a drain can wait for (nothing promotes
    /// `delayed` after shutdown, as upstream's waitingLoop `Add` is ignored
    /// once shut down): the drain finishes when `processing` empties.
    #[tokio::test]
    async fn shut_down_with_drain_ignores_a_cooling_down_key() {
        let q = WorkQueue::new();
        q.add("foo".into()).await;
        let gotten = q.get().await.unwrap();
        q.add("foo".into()).await;
        q.done(&gotten).await; // within the cooldown: delayed
        tokio::time::timeout(Duration::from_secs(5), q.shut_down_with_drain())
            .await
            .expect("drain hung on a cooling-down key");
    }

    /// Several drain callers are all released once processing empties.
    #[tokio::test]
    async fn shut_down_with_drain_releases_every_caller() {
        let q = WorkQueue::new();
        q.add("foo".into()).await;
        let gotten = q.get().await.unwrap();
        let hs: Vec<_> = (0..3)
            .map(|_| {
                let q = q.clone();
                tokio::spawn(async move { q.shut_down_with_drain().await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(hs.iter().all(|h| !h.is_finished()));
        q.done(&gotten).await;
        for h in hs {
            tokio::time::timeout(Duration::from_secs(5), h)
                .await
                .expect("a drain caller was not released")
                .unwrap();
        }
    }

    /// `ShutDown`/`ShutDownWithDrain` stop and wait for the unfinished-work
    /// loop of a named queue (queue.go:307-319 `wg.Wait()`).
    #[tokio::test]
    async fn named_queue_shutdown_stops_the_metrics_loop() {
        let q = WorkQueue::named("wq-shutdown-join");
        tokio::time::timeout(Duration::from_secs(5), q.shutdown())
            .await
            .expect("shutdown did not return");
        let q = WorkQueue::named("wq-drain-join");
        tokio::time::timeout(Duration::from_secs(5), q.shut_down_with_drain())
            .await
            .expect("drain did not return");
    }

    /// A key that finished processing leaves no `last_dequeued` entry
    /// (queue.go `Done` :289-305 cleans per-key state).
    #[tokio::test]
    async fn workqueue_last_dequeued_is_cleared_by_done() {
        let q = WorkQueue::new();
        for i in 0..50 {
            q.add(format!("k{i}")).await;
        }
        for _ in 0..50 {
            let k = q.get().await.unwrap();
            assert!(q.inner.lock().await.last_dequeued.contains_key(&k));
            q.done(&k).await;
        }
        assert_eq!(q.inner.lock().await.last_dequeued.len(), 0);
    }

    /// `TestReinsert`: a key re-added while processing is re-queued by
    /// `done`, and the entry is again cleaned once that run completes.
    #[tokio::test]
    async fn workqueue_last_dequeued_reinsert_still_requeues() {
        let q = WorkQueue::new();
        q.add("a".into()).await;
        let k = q.get().await.unwrap();
        q.add("a".into()).await; // dirtied while processing
        q.done(&k).await;
        // re-queued (possibly delayed by the reprocess interval)
        let again = tokio::time::timeout(Duration::from_secs(2), q.get())
            .await
            .expect("re-queued key must come back")
            .unwrap();
        assert_eq!(again, "a");
        q.done(&again).await;
        assert_eq!(q.inner.lock().await.last_dequeued.len(), 0);
    }

    #[tokio::test]
    async fn test_add_and_get() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        q.add("key2".into()).await;
        assert_eq!(q.get().await, Some("key1".into()));
        assert_eq!(q.get().await, Some("key2".into()));
    }

    #[tokio::test]
    async fn test_deduplication_while_queued() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        q.add("key1".into()).await; // duplicate — should be no-op
        q.add("key2".into()).await;
        assert_eq!(q.get().await, Some("key1".into()));
        assert_eq!(q.get().await, Some("key2".into()));
    }

    #[tokio::test]
    async fn test_requeue_on_done_when_dirty() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        let key = q.get().await.unwrap();
        assert_eq!(key, "key1");

        // Adding same key while processing marks it dirty
        q.add("key1".into()).await;
        // Not in queue yet (still processing)
        assert_eq!(q.len().await, 0);

        // done() delays re-queue by MIN_REPROCESS_INTERVAL to prevent
        // self-write feedback loops. The key goes into the delayed map
        // rather than immediately into the queue.
        q.done(&key).await;

        // Wait for MIN_REPROCESS_INTERVAL to elapse so the key becomes available
        tokio::time::sleep(Duration::from_millis(1100)).await;

        // Should be able to get it after the cooldown
        let key2 = q.get().await.unwrap();
        assert_eq!(key2, "key1");
        q.done(&key2).await;
    }

    /// With `min_reprocess_interval = 0` a key re-dirtied while processing is
    /// re-queued by `done()` at once, as client-go's `Done` (queue.go:289-305).
    #[tokio::test]
    async fn test_zero_min_reprocess_interval_requeues_immediately() {
        let q = WorkQueue::with_config(WorkQueueConfig {
            min_reprocess_interval: Duration::ZERO,
            ..WorkQueueConfig::default()
        });
        q.add("key1".into()).await;
        let key = q.get().await.unwrap();
        q.add("key1".into()).await;
        q.done(&key).await;
        assert_eq!(q.len().await, 1);
    }

    #[tokio::test]
    async fn test_done_removes_from_processing() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        let key = q.get().await.unwrap();
        q.done(&key).await;

        // Now we can add it again
        q.add("key1".into()).await;
        assert_eq!(q.len().await, 1);
    }

    #[tokio::test]
    async fn test_forget_clears_failures() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        let key = q.get().await.unwrap();

        // Simulate failure
        q.requeue_rate_limited(key.clone()).await;
        q.done(&key).await;

        // Forget should clear the failure count
        q.forget(&key).await;

        // Verify by checking that a new requeue uses base delay (not 2x)
        let inner = q.inner.lock().await;
        assert!(!inner.failures.contains_key(&key));
    }

    #[tokio::test]
    async fn test_shutdown() {
        let q = WorkQueue::new();
        q.shutdown().await;
        assert_eq!(q.get().await, None);
    }

    #[tokio::test]
    async fn test_shutdown_drains_existing() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        q.shutdown().await;
        // Should still be able to get items already in queue
        assert_eq!(q.get().await, Some("key1".into()));
        q.done("key1").await;
        // Then returns None
        assert_eq!(q.get().await, None);
    }

    #[tokio::test]
    async fn test_backoff_duration() {
        let base = Duration::from_millis(5);
        let max = Duration::from_secs(1000);
        assert_eq!(backoff_duration(0, base, max), Duration::ZERO);
        assert_eq!(backoff_duration(1, base, max), Duration::from_millis(5));
        assert_eq!(backoff_duration(2, base, max), Duration::from_millis(10));
        assert_eq!(backoff_duration(3, base, max), Duration::from_millis(20));
        assert_eq!(backoff_duration(4, base, max), Duration::from_millis(40));
        assert_eq!(backoff_duration(10, base, max), Duration::from_millis(2560));
        assert_eq!(backoff_duration(20, base, max), Duration::from_secs(1000)); // capped
    }

    /// delaying_queue.go `insert`: "if the entry already exists, update the
    /// time only if it would cause the item to be queued sooner".
    #[tokio::test]
    async fn add_after_keeps_the_earlier_deadline() {
        let q = WorkQueue::new();
        q.add_after("key1".into(), Duration::from_millis(100)).await;
        q.add_after("key1".into(), Duration::from_secs(60)).await;
        let got = tokio::time::timeout(Duration::from_secs(3), q.get())
            .await
            .expect("the earlier deadline must stand");
        assert_eq!(got.as_deref(), Some("key1"));
    }

    /// delaying_queue.go `waitingLoop` hands a ready entry to `Add`, which
    /// marks a key being processed dirty so `Done` re-queues it; the wake-up
    /// must not be dropped.
    #[tokio::test]
    async fn a_delayed_key_that_matures_while_processing_is_not_lost() {
        let q = WorkQueue::new();
        q.add("key1".into()).await;
        let key = q.get().await.unwrap();
        q.add_after(key.clone(), Duration::from_millis(50)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        // Promotion happens inside get(); nothing else is queued, so poll once.
        assert!(tokio::time::timeout(Duration::from_millis(100), q.get())
            .await
            .is_err());
        q.done(&key).await;
        let got = tokio::time::timeout(Duration::from_secs(3), q.get())
            .await
            .expect("re-queued by done()");
        assert_eq!(got.as_deref(), Some("key1"));
    }

    #[tokio::test]
    async fn test_add_after_delay() {
        let q = WorkQueue::new();
        q.add_after("key1".into(), Duration::from_millis(50)).await;

        // Should not be available immediately
        assert_eq!(q.len().await, 0);

        // Wait for it to become available
        tokio::time::sleep(Duration::from_millis(100)).await;

        // get() should promote it
        let key = q.get().await.unwrap();
        assert_eq!(key, "key1");
        q.done(&key).await;
    }

    #[tokio::test]
    async fn test_extract_key_namespaced() {
        let event = WatchEvent::Modified(
            "/registry/deployments/default/my-deploy".into(),
            "{}".into(),
        );
        assert_eq!(extract_key(&event), "deployments/default/my-deploy");
    }

    #[tokio::test]
    async fn test_extract_key_cluster_scoped() {
        let event = WatchEvent::Added("/registry/namespaces/kube-system".into(), "{}".into());
        assert_eq!(extract_key(&event), "namespaces/kube-system");
    }

    #[tokio::test]
    async fn test_extract_key_deleted() {
        let event = WatchEvent::Deleted("/registry/pods/test-ns/test-pod".into(), "{}".into());
        assert_eq!(extract_key(&event), "pods/test-ns/test-pod");
    }

    #[tokio::test]
    async fn test_concurrent_get_blocks() {
        let q = WorkQueue::new();
        let q2 = q.clone();

        // Spawn a task that waits for an item
        let handle = tokio::spawn(async move { q2.get().await });

        // Give the task time to block
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Add an item — should unblock the waiting get()
        q.add("key1".into()).await;

        let result = handle.await.unwrap();
        assert_eq!(result, Some("key1".into()));
    }

    #[tokio::test]
    async fn test_requeue_rate_limited_escalates() {
        let q = WorkQueue::with_config(WorkQueueConfig {
            base_delay: Duration::from_millis(10),
            max_delay: Duration::from_millis(100),
            ..WorkQueueConfig::default()
        });

        q.add("key1".into()).await;
        let key = q.get().await.unwrap();

        // First failure: 10ms delay
        q.requeue_rate_limited(key.clone()).await;
        q.done(&key).await;

        // Should be available after delay
        tokio::time::sleep(Duration::from_millis(20)).await;
        let key = q.get().await.unwrap();
        assert_eq!(key, "key1");

        // Second failure: 20ms delay
        q.requeue_rate_limited(key.clone()).await;
        q.done(&key).await;

        tokio::time::sleep(Duration::from_millis(30)).await;
        let key = q.get().await.unwrap();
        assert_eq!(key, "key1");
        q.done(&key).await;
    }

    /// A pool of workers must drain every key promoted out of `delayed` in one
    /// pass. Before the promotion path woke the pool, the promoting worker took
    /// one key and the remaining N-1 sat unclaimed while every other worker
    /// stayed parked in `get()`'s unbounded `notified().await` — no further
    /// `add()` was coming, so the queue simply stalled with work in it.
    #[tokio::test]
    async fn worker_pool_drains_every_promoted_delayed_key() {
        const KEYS: usize = 8;
        const WORKERS: usize = 5;

        let q = WorkQueue::new();
        // Land all keys in `delayed` with a deadline that has passed by the
        // time the workers look, so ONE `get()` promotes the whole batch.
        for i in 0..KEYS {
            q.add_after(format!("key{i}"), Duration::from_millis(50))
                .await;
        }

        let processed = Arc::new(Mutex::new(Vec::<String>::new()));
        let mut handles = Vec::new();
        for _ in 0..WORKERS {
            let q = q.clone();
            let processed = Arc::clone(&processed);
            handles.push(tokio::spawn(async move {
                while let Some(key) = q.get().await {
                    processed.lock().await.push(key.clone());
                    q.forget(&key).await;
                    q.done(&key).await;
                }
            }));
        }

        // Generous relative to the 50ms delay: the point is that the keys
        // arrive at all, not how fast. A stall here never completes.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if processed.lock().await.len() >= KEYS {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "only {} of {KEYS} promoted keys were processed — the pool stalled",
                processed.lock().await.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        q.shutdown().await;
        for h in handles {
            let _ = h.await;
        }

        let mut seen = processed.lock().await.clone();
        seen.sort();
        seen.dedup();
        assert_eq!(
            seen.len(),
            KEYS,
            "every promoted key should be processed exactly once, got {seen:?}"
        );
    }

    /// The `processing` set is what makes a pool safe: two workers must never
    /// hold the same key at once. Ports client-go's dirty/processing split
    /// (queue.go:227 `Add` returns early when `processing.Has(item)`, and
    /// queue.go:289 `Done` re-pushes only then).
    #[tokio::test]
    async fn a_key_re_added_while_processing_is_not_handed_to_a_second_worker() {
        let q = WorkQueue::new();
        q.add("key1".to_string()).await;

        let held = q.get().await.unwrap();
        assert_eq!(held, "key1");

        // Re-add while the first worker still holds it.
        q.add("key1".to_string()).await;

        // A second worker must not receive the same key.
        let second = tokio::time::timeout(Duration::from_millis(200), q.get()).await;
        assert!(
            second.is_err(),
            "a key in `processing` was handed to a second worker: {second:?}"
        );

        // Once released, the re-add is honoured.
        q.done(&held).await;
        let again = tokio::time::timeout(Duration::from_secs(2), q.get())
            .await
            .expect("the re-added key should be requeued by done()")
            .expect("queue should not be shut down");
        assert_eq!(again, "key1");
    }

    // `FixedItemIntervalRateLimiter` (pkg/controller/podautoscaler/rate_limiters.go:25-51):
    // `When` is the interval for every item and every requeue, `NumRequeues` is
    // always 1 and `Forget` does nothing, so the delay never escalates.
    #[tokio::test]
    async fn test_fixed_interval_limiter_requeues_at_the_interval() {
        let interval = Duration::from_millis(60);
        let q = WorkQueue::named_with_fixed_interval("", interval);

        for _ in 0..3 {
            q.requeue_rate_limited("a".into()).await;
            assert_eq!(q.num_requeues("a").await, 1);
            q.forget("a").await;
            assert_eq!(q.num_requeues("a").await, 1);
            let start = std::time::Instant::now();
            assert_eq!(q.get().await.as_deref(), Some("a"));
            let waited = start.elapsed();
            assert!(waited >= interval - Duration::from_millis(15), "{waited:?}");
            assert!(waited < interval * 3, "{waited:?}");
            q.done("a").await;
        }
    }

    // A zero interval is not special in upstream: `When` returns 0, so the item
    // is requeued immediately.
    #[tokio::test]
    async fn test_fixed_interval_limiter_zero_interval_requeues_immediately() {
        let q = WorkQueue::named_with_fixed_interval("", Duration::ZERO);
        q.requeue_rate_limited("a".into()).await;
        let got = tokio::time::timeout(Duration::from_secs(2), q.get()).await;
        assert_eq!(got.unwrap().as_deref(), Some("a"));
    }

    // A fixed-interval requeue that matures while its key is still being
    // processed is re-queued by `Done` at once, as client-go does
    // (queue.go:289-305); the generic 200ms re-process cooldown must not add to
    // the limiter's interval (here zero: "requeue immediately").
    #[tokio::test]
    async fn test_fixed_interval_requeue_maturing_while_processing_skips_cooldown() {
        let q = WorkQueue::named_with_fixed_interval("", Duration::ZERO);
        q.add("k".into()).await;
        assert_eq!(q.get().await.as_deref(), Some("k"));

        // The worker requeues before Done (processNextWorkItem); a second
        // consumer promotes the matured entry into dirty while k is processing.
        q.requeue_rate_limited("k".into()).await;
        let q2 = q.clone();
        let next = tokio::spawn(async move { q2.get().await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        q.done("k").await;
        let got = tokio::time::timeout(Duration::from_millis(100), next)
            .await
            .expect("requeue must not wait out the 200ms re-process cooldown")
            .unwrap();
        assert_eq!(got.as_deref(), Some("k"));
    }
}
