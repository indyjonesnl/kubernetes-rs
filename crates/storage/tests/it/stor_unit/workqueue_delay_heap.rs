//! Delaying-queue ordering of `WorkQueue::add_after`, after
//! `staging/src/k8s.io/client-go/util/workqueue/delaying_queue_test.go`
//! (`TestAddTwoFireEarly`, `TestDeduping`) for the deadline min-heap.

use kubernetes_rs_storage::WorkQueue;
use std::time::{Duration, Instant};

async fn get_within(q: &WorkQueue, d: Duration) -> Option<String> {
    tokio::time::timeout(d, q.get()).await.ok().flatten()
}

#[tokio::test]
async fn delayed_keys_fire_in_deadline_order() {
    let q = WorkQueue::new();
    q.add_after("late".into(), Duration::from_millis(240)).await;
    q.add_after("early".into(), Duration::from_millis(40)).await;
    q.add_after("mid".into(), Duration::from_millis(140)).await;
    for want in ["early", "mid", "late"] {
        let got = get_within(&q, Duration::from_secs(2)).await.unwrap();
        assert_eq!(got, want);
        q.done(&got).await;
    }
}

// delaying_queue.go `insert`: only an earlier time replaces an existing entry.
#[tokio::test]
async fn earlier_deadline_wins_later_is_ignored() {
    let q = WorkQueue::new();
    q.add_after("a".into(), Duration::from_secs(30)).await;
    q.add_after("a".into(), Duration::from_millis(40)).await;
    let t = Instant::now();
    assert_eq!(
        get_within(&q, Duration::from_secs(2)).await.as_deref(),
        Some("a")
    );
    assert!(t.elapsed() < Duration::from_secs(2));
    q.done("a").await;

    q.add_after("b".into(), Duration::from_millis(40)).await;
    q.add_after("b".into(), Duration::from_secs(30)).await;
    assert_eq!(
        get_within(&q, Duration::from_secs(2)).await.as_deref(),
        Some("b")
    );
}

// A promoted key is delivered once, even though the heap kept a stale twin.
#[tokio::test]
async fn key_is_delivered_once() {
    let q = WorkQueue::new();
    q.add_after("a".into(), Duration::from_millis(80)).await;
    q.add_after("a".into(), Duration::from_millis(30)).await;
    assert_eq!(
        get_within(&q, Duration::from_secs(2)).await.as_deref(),
        Some("a")
    );
    q.done("a").await;
    assert_eq!(get_within(&q, Duration::from_millis(250)).await, None);
}

// An immediate add supersedes a pending delay for the same key.
#[tokio::test]
async fn immediate_add_supersedes_delay() {
    let q = WorkQueue::new();
    q.add_after("a".into(), Duration::from_millis(100)).await;
    q.add("a".into()).await;
    assert_eq!(
        get_within(&q, Duration::from_millis(50)).await.as_deref(),
        Some("a")
    );
    q.done("a").await;
    assert_eq!(get_within(&q, Duration::from_millis(300)).await, None);
}
