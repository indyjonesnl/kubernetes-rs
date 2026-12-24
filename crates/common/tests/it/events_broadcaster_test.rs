//! `tools/events` (event_broadcaster_test.go, eventseries_test.go).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use kubernetes_rs_common::events_broadcaster::{
    make_event, EventBroadcaster, EventSink, SinkError, FINISH_TIME,
};
use kubernetes_rs_common::resources::{Event, EventType, ObjectReference};
use tokio::sync::Semaphore;

/// What reached the sink: `(verb, name, series count, note)`.
type Log = Arc<Mutex<Vec<(&'static str, String, Option<i32>, String)>>>;

#[derive(Default)]
struct FakeSink {
    log: Log,
    /// Answers for the next writes; empty means success.
    answers: Mutex<Vec<SinkError>>,
    /// Writes wait for a permit of this, when set.
    gate: Option<Arc<Semaphore>>,
}

impl FakeSink {
    async fn write(&self, verb: &'static str, event: &Event) -> Result<(), SinkError> {
        self.log.lock().unwrap().push((
            verb,
            event.metadata.name.clone(),
            event.series.as_ref().map(|s| s.count),
            event.message.clone(),
        ));
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        let mut answers = self.answers.lock().unwrap();
        if answers.is_empty() {
            Ok(())
        } else {
            Err(answers.remove(0))
        }
    }
}

#[async_trait]
impl EventSink for FakeSink {
    async fn create(&self, event: &Event) -> Result<(), SinkError> {
        self.write("create", event).await
    }
    async fn patch_series(&self, event: &Event) -> Result<(), SinkError> {
        self.write("patch", event).await
    }
}

fn pod(name: &str) -> ObjectReference {
    ObjectReference {
        kind: Some("Pod".to_string()),
        namespace: Some("ns".to_string()),
        name: Some(name.to_string()),
        ..Default::default()
    }
}

fn event(note: &str) -> Event {
    make_event(
        pod("p"),
        None,
        EventType::Warning,
        "FailedScheduling",
        Some("Scheduling"),
        note,
        Some("default-scheduler"),
        Some("default-scheduler-host"),
    )
}

fn broadcaster(answers: Vec<SinkError>) -> (Arc<EventBroadcaster<FakeSink>>, Log) {
    let sink = FakeSink {
        answers: Mutex::new(answers),
        ..Default::default()
    };
    let log = Arc::clone(&sink.log);
    (
        EventBroadcaster::with_sleep_duration(sink, Duration::from_millis(1)),
        log,
    )
}

/// A repeat starts the series and keeps the first note; further repeats only
/// count, with no spam filter, until the series is written again.
#[tokio::test]
async fn isomorphic_events_form_a_series() {
    let (events, log) = broadcaster(Vec::new());
    let first = event("0/1 nodes are available");
    let name = first.metadata.name.clone();
    events.record(first).await.unwrap();
    for _ in 0..40 {
        events.record(event("another note")).await.unwrap();
    }
    let note = "0/1 nodes are available".to_string();
    assert_eq!(
        *log.lock().unwrap(),
        [
            ("create", name.clone(), None, note.clone()),
            ("patch", name.clone(), Some(2), note.clone()),
        ]
    );

    events.refresh_existing_event_series().await;
    assert_eq!(
        log.lock().unwrap().last().unwrap(),
        &("patch", name.clone(), Some(41), note.clone())
    );

    // `finishSeries`: not over yet, then over and forgotten.
    events.finish_series(Utc::now()).await;
    assert_eq!(log.lock().unwrap().len(), 3);
    events.finish_series(Utc::now() + FINISH_TIME * 2).await;
    assert_eq!(log.lock().unwrap().len(), 4);
    let again = event("again");
    let new_name = again.metadata.name.clone();
    events.record(again).await.unwrap();
    assert_eq!(
        log.lock().unwrap().last().unwrap(),
        &("create", new_name, None, "again".to_string())
    );
}

/// `recordEvent`: a patch that finds nothing creates; a create that loses to
/// another writer is retried; a transport error is retried.
#[tokio::test]
async fn record_event_retry_rules() {
    let (events, log) = broadcaster(vec![
        SinkError::Retry("down".into()),
        SinkError::Final("unused".into()),
    ]);
    events.record(event("n")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Retried after the transport error, dropped after the server's answer.
    assert_eq!(log.lock().unwrap().len(), 2);

    let (retrying, retry_log) = broadcaster(vec![
        SinkError::Final("first".into()),
        SinkError::NotFound,
        SinkError::AlreadyExists,
    ]);
    retrying.record(event("n")).await.unwrap();
    retrying.record(event("n")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let verbs: Vec<_> = retry_log.lock().unwrap().iter().map(|e| e.0).collect();
    assert_eq!(verbs, ["create", "patch", "create", "patch"]);
}

/// `getKey`: a nil `Related` and a zero-value one are the same key.
#[tokio::test]
async fn absent_and_empty_references_are_isomorphic() {
    let (events, log) = broadcaster(Vec::new());
    events.record(event("n")).await.unwrap();
    let mut repeat = event("n");
    repeat.related = Some(ObjectReference::default());
    repeat.involved_object.uid = Some(String::new());
    events.record(repeat).await.unwrap();
    assert_eq!(log.lock().unwrap().last().unwrap().2, Some(2));
}

fn gated() -> (Arc<EventBroadcaster<FakeSink>>, Log, Arc<Semaphore>) {
    let gate = Arc::new(Semaphore::new(0));
    let sink = FakeSink {
        gate: Some(Arc::clone(&gate)),
        ..Default::default()
    };
    let log = Arc::clone(&sink.log);
    (EventBroadcaster::new(sink), log, gate)
}

/// `finishSeries` holds the cache while it writes: a repeat arriving then
/// waits, and starts a new Event once the series is gone.
#[tokio::test]
async fn a_repeat_during_finish_series_starts_a_new_event() {
    let (events, log, gate) = gated();
    gate.add_permits(2);
    events.record(event("n")).await.unwrap();
    events.record(event("n")).await.unwrap();

    let finishing = {
        let events = Arc::clone(&events);
        tokio::spawn(async move { events.finish_series(Utc::now() + FINISH_TIME * 2).await })
    };
    while log.lock().unwrap().len() < 3 {
        tokio::task::yield_now().await;
    }
    let repeat = events.record(event("n"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(log.lock().unwrap().len(), 3);
    gate.add_permits(2);
    finishing.await.unwrap();
    repeat.await.unwrap();
    assert_eq!(log.lock().unwrap().last().unwrap().0, "create");
}

/// `DropIfChannelFull`: the bound is on events not yet received, so blocked
/// writes do not fill it, and a dropped event never enters the cache.
#[tokio::test]
async fn only_unreceived_events_fill_the_queue() {
    let (events, log, gate) = gated();
    let distinct = |i: usize| {
        let mut e = event("n");
        e.reason = format!("R{i}");
        e
    };
    // Nothing runs on this single-threaded runtime until the first await.
    let queued: Vec<_> = (0..1000).map(|i| events.record(distinct(i))).collect();
    assert!(events.record(distinct(1000)).await.is_err());
    while log.lock().unwrap().len() < 1000 {
        tokio::task::yield_now().await;
    }
    // All 1000 writes are still blocked, and there is room again. The event
    // dropped above was not cached: it is created, not a series.
    let again = events.record(distinct(1000));
    gate.add_permits(1001);
    again.await.unwrap();
    for done in queued {
        done.await.unwrap();
    }
    let log = log.lock().unwrap();
    assert_eq!(log.len(), 1001);
    assert_eq!((log[1000].0, log[1000].2), ("create", None));
}
