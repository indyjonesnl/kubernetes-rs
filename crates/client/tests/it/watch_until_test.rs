//! Ports of client-go tools/watch/until_test.go (`TestUntil`,
//! `TestUntilMultipleConditions`, `TestUntilMultipleConditionsFail`,
//! `TestUntilTimeout`, `TestUntilErrorCondition`, `TestUntilWatchClosed`).
use kubernetes_rs_client::watch::WatchEvent;
use kubernetes_rs_client::watch_until::{until_without_retry, ConditionFunc, UntilError};
use std::time::Duration;
use tokio::sync::mpsc;

type Ev = WatchEvent<u32>;

fn added() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, WatchEvent::Added(_))))
}
fn modified() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, WatchEvent::Modified(_))))
}
fn deleted() -> ConditionFunc<u32> {
    Box::new(|e| Ok(matches!(e, WatchEvent::Deleted(_))))
}

#[tokio::test]
async fn until_runs_conditions_in_order() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(WatchEvent::Added(1)).await.unwrap();
    tx.send(WatchEvent::Modified(1)).await.unwrap();
    let (last, res) =
        until_without_retry(rx, Some(Duration::from_secs(60)), vec![added(), modified()]).await;
    assert_eq!(res, Ok(()));
    assert!(matches!(last, Some(WatchEvent::Modified(1))));
}

#[tokio::test]
async fn until_checks_next_condition_against_previous_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(WatchEvent::Added(1)).await.unwrap();
    let (last, res) =
        until_without_retry(rx, Some(Duration::from_secs(60)), vec![added(), added()]).await;
    assert_eq!(res, Ok(()));
    assert!(matches!(last, Some(WatchEvent::Added(1))));
}

#[tokio::test(start_paused = true)]
async fn until_times_out_with_last_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(WatchEvent::Added(1)).await.unwrap();
    let (last, res) = until_without_retry(
        rx,
        Some(Duration::from_secs(10)),
        vec![added(), added(), deleted()],
    )
    .await;
    assert_eq!(res, Err(UntilError::Interrupted));
    assert!(matches!(last, Some(WatchEvent::Added(1))));
    drop(tx);
}

#[tokio::test]
async fn until_condition_error_stops_and_returns_event() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(WatchEvent::Added(1)).await.unwrap();
    let boom: ConditionFunc<u32> = Box::new(|_| Err("boom".to_string()));
    let (last, res) = until_without_retry(rx, None, vec![boom]).await;
    assert_eq!(res, Err(UntilError::Condition("boom".into())));
    assert!(last.is_some());
}

#[tokio::test]
async fn until_reports_watch_closed() {
    let (tx, rx) = mpsc::channel::<Ev>(4);
    tx.send(WatchEvent::Added(1)).await.unwrap();
    drop(tx);
    let (last, res) = until_without_retry(rx, None, vec![deleted()]).await;
    assert_eq!(res, Err(UntilError::WatchClosed));
    assert!(matches!(last, Some(WatchEvent::Added(1))));
}
