//! Ports of client-go tools/watch/until_test.go (`TestUntil`,
//! `TestUntilMultipleConditions`, `TestUntilMultipleConditionsFail`,
//! `TestUntilTimeout`, `TestUntilErrorCondition`, `TestUntilWatchClosed`).
use kubernetes_rs_client::api_status::ApiStatusError;
use kubernetes_rs_client::reflector::{ListWatch, WatchItem as ReflectorItem};
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{
    until_with_sync, until_without_retry, ConditionFunc, Context, UntilError, WatchItem, Watcher,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

type Ev = WatchItem<u32>;

fn cond_msg(res: Result<(), UntilError>) -> String {
    match res {
        Err(UntilError::Condition(e)) => e.to_string(),
        other => panic!("expected condition error, got {other:?}"),
    }
}

fn added() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, Ok(WatchEvent::Added(_)))))
}
fn modified() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, Ok(WatchEvent::Modified(_)))))
}
fn deleted() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, Ok(WatchEvent::Deleted(_)))))
}

#[tokio::test]
async fn until_runs_conditions_in_order() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    tx.send(Ok(WatchEvent::Modified(1))).await.unwrap();
    let (last, res) = until_without_retry(
        Context::background().with_timeout(Duration::from_secs(60)),
        Watcher::new(rx, || {}),
        vec![added(), modified()],
    )
    .await;
    assert!(res.is_ok());
    assert!(matches!(last, Some(Ok(WatchEvent::Modified(1)))));
}

#[tokio::test]
async fn until_checks_next_condition_against_previous_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let (last, res) = until_without_retry(
        Context::background().with_timeout(Duration::from_secs(60)),
        Watcher::new(rx, || {}),
        vec![added(), added()],
    )
    .await;
    assert!(res.is_ok());
    assert!(matches!(last, Some(Ok(WatchEvent::Added(1)))));
}

#[tokio::test(start_paused = true)]
async fn until_times_out_with_last_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let (last, res) = until_without_retry(
        Context::background().with_timeout(Duration::from_secs(10)),
        Watcher::new(rx, || {}),
        vec![added(), added(), deleted()],
    )
    .await;
    assert!(matches!(res, Err(UntilError::Interrupted)));
    assert!(matches!(last, Some(Ok(WatchEvent::Added(1)))));
    drop(tx);
}

#[tokio::test]
async fn until_condition_error_stops_and_returns_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let boom: ConditionFunc<u32> = Box::new(|_| Err(anyhow::anyhow!("boom")));
    let (last, res) =
        until_without_retry(Context::background(), Watcher::new(rx, || {}), vec![boom]).await;
    assert_eq!(cond_msg(res), "boom");
    assert!(last.is_some());
}

#[tokio::test]
async fn until_reports_watch_closed() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    drop(tx);
    let (last, res) = until_without_retry(
        Context::background(),
        Watcher::new(rx, || {}),
        vec![deleted()],
    )
    .await;
    assert!(matches!(res, Err(UntilError::WatchClosed)));
    assert!(matches!(last, Some(Ok(WatchEvent::Added(1)))));
}

#[tokio::test]
async fn until_delivers_error_event_to_condition() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    let status = kubernetes_rs_client::api_status::ApiStatusError {
        code: 410,
        reason: "Expired".into(),
        message: "too old resource version".into(),
        retry_after_seconds: None,
        causes: vec![],
        cause_messages: vec![],
        cause_fields: None,
    };
    tx.send(Err(status)).await.unwrap();
    let c: ConditionFunc<u32> = Box::new(|e| match e {
        Err(s) => Err(anyhow::Error::new(s.clone())),
        Ok(_) => Ok(false),
    });
    let (last, res) =
        until_without_retry(Context::background(), Watcher::new(rx, || {}), vec![c]).await;
    match res {
        Err(UntilError::Condition(e)) => {
            // The condition's error comes back unchanged (until.go:60-62).
            let st = e.downcast_ref::<ApiStatusError>().expect("ApiStatusError");
            assert_eq!(st.code, 410);
        }
        other => panic!("unexpected {other:?}"),
    }
    assert!(matches!(last, Some(Err(_))));
}

#[tokio::test]
async fn until_previous_event_error_condition_stops() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let ok: ConditionFunc<u32> = Box::new(|_| Ok(true));
    let boom: ConditionFunc<u32> = Box::new(|_| Err(anyhow::anyhow!("boom")));
    let (last, res) = until_without_retry(
        Context::background(),
        Watcher::new(rx, || {}),
        vec![ok, boom],
    )
    .await;
    assert_eq!(cond_msg(res), "boom");
    assert!(last.is_some());
}

#[tokio::test]
async fn until_no_conditions_returns_immediately() {
    let (_tx, rx) = mpsc::channel::<Ev>(4);
    let (last, res) =
        until_without_retry(Context::background(), Watcher::new(rx, || {}), vec![]).await;
    assert!(res.is_ok());
    assert!(last.is_none());
}

fn counted(rx: mpsc::Receiver<Ev>) -> (Watcher<u32>, Arc<AtomicUsize>) {
    let stops = Arc::new(AtomicUsize::new(0));
    let s = stops.clone();
    let w = Watcher::new(rx, move || {
        s.fetch_add(1, Ordering::SeqCst);
    });
    (w, stops)
}

// `defer watcher.Stop()` (until.go:64): stopped exactly once on every exit.
#[tokio::test]
async fn until_stops_watcher_on_success() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let (w, stops) = counted(rx);
    let (_, res) = until_without_retry(Context::background(), w, vec![added()]).await;
    assert!(res.is_ok());
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn until_stops_watcher_on_condition_error() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let boom: ConditionFunc<u32> = Box::new(|_| Err(anyhow::anyhow!("boom")));
    let (w, stops) = counted(rx);
    let (_, res) = until_without_retry(Context::background(), w, vec![boom]).await;
    assert!(res.is_err());
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn until_stops_watcher_on_watch_closed() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    drop(tx);
    let (w, stops) = counted(rx);
    let (_, res) = until_without_retry(Context::background(), w, vec![added()]).await;
    assert!(matches!(res, Err(UntilError::WatchClosed)));
    assert_eq!(stops.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn until_stops_watcher_on_timeout() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    let (w, stops) = counted(rx);
    let (_, res) = until_without_retry(
        Context::background().with_timeout(Duration::from_secs(5)),
        w,
        vec![added()],
    )
    .await;
    assert!(matches!(res, Err(UntilError::Interrupted)));
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    drop(tx);
}

// The bound was `T: Clone` before; a non-Clone item type must work.
#[tokio::test]
async fn until_accepts_non_clone_items() {
    struct NoClone;
    let (tx, rx) = mpsc::channel::<WatchItem<NoClone>>(1);
    tx.send(Ok(WatchEvent::Added(NoClone))).await.unwrap();
    let c: ConditionFunc<NoClone> = Box::new(|_| Ok(true));
    let (_, res) =
        until_without_retry(Context::background(), Watcher::new(rx, || {}), vec![c]).await;
    assert!(res.is_ok());
}

// A real producer task: it keeps sending until aborted. `until_without_retry`
// returning must run Stop() and so end the task (until.go:64).
#[tokio::test]
async fn until_cancels_the_producer_task_on_return() {
    let (tx, rx) = mpsc::channel::<Ev>(1);
    let producer = tokio::spawn(async move {
        let mut n = 0u32;
        loop {
            // Never returns on its own: only abort() ends it.
            let _ = tx.send(Ok(WatchEvent::Modified(n))).await;
            n += 1;
            tokio::task::yield_now().await;
        }
    });
    let abort = producer.abort_handle();
    let w = Watcher::new(rx, move || abort.abort());
    let (_, res) = until_without_retry(Context::background(), w, vec![modified()]).await;
    assert!(res.is_ok());
    let err = producer.await.expect_err("producer must have been aborted");
    assert!(err.is_cancelled());
}

// ctx.Done() without a deadline (until.go:77-79): cancelling a pending watch
// returns the last event with Interrupted, and still stops the watcher.
#[tokio::test]
async fn until_cancel_without_timeout_returns_last_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(Ok(WatchEvent::Added(1))).await.unwrap();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let ctx = Context::background().with_cancel(async move {
        let _ = cancel_rx.await;
    });
    let (w, stops) = counted(rx);
    let run = tokio::spawn(until_without_retry(ctx, w, vec![added(), deleted()]));
    // Let it consume the Added event and block on the second condition.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel_tx.send(()).unwrap();
    let (last, res) = run.await.unwrap();
    assert!(matches!(res, Err(UntilError::Interrupted)));
    assert!(matches!(last, Some(Ok(WatchEvent::Added(1)))));
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    drop(tx);
}

/// Lists nothing, then watches `EVENTS` additions that are all ready at once,
/// so the reflector runs far ahead of the consumer.
struct Burst;

const EVENTS: u32 = 1000;

#[async_trait::async_trait]
impl ListWatch<u32> for Burst {
    async fn list(&self) -> anyhow::Result<(Vec<u32>, String)> {
        Ok((Vec::new(), "1".into()))
    }

    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<futures::stream::BoxStream<'a, ReflectorItem<u32>>> {
        use futures::StreamExt;
        let items = (0..EVENTS).map(|i| Ok((WatchEvent::Added(i), Some((i + 2).to_string()))));
        Ok(futures::stream::iter(items)
            .chain(futures::stream::pending())
            .boxed())
    }
}

/// `eventProcessor` (informerwatcher.go) buffers every event, however many
/// arrive before the consumer takes them.
#[tokio::test]
async fn until_with_sync_loses_no_event_of_a_burst() {
    let mut seen = 0;
    let all: ConditionFunc<u32> = Box::new(move |e| {
        assert!(
            matches!(e, Ok(WatchEvent::Added(i)) if *i == seen),
            "{seen}"
        );
        seen += 1;
        Ok(seen == EVENTS)
    });
    let (_, result) = until_with_sync(
        Context::background().with_timeout(Duration::from_secs(30)),
        Arc::new(Burst),
        |i: &u32| i.to_string(),
        None,
        vec![all],
    )
    .await;
    result.unwrap();
}
