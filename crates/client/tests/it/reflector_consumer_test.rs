//! The reflector's default `Processing::Consumer` mode, end to end: the
//! reflector writes the DeltaFIFO and a consumer (`run()`'s `process_loop`
//! side by side, or a separate `process_loop` task) pops and processes it, as
//! client-go's Reflector -> DeltaFIFO -> `processLoop` -> `processDeltas`.
//! Nothing here calls `process_pending` or switches `Processing`.
//!
//! Every test is deterministic: scripted list/watch responses and a
//! test-controlled watch channel stand in for the network, the events are
//! awaited on the subscriber channel (not slept for), and the interleavings
//! are built from the single-threaded scheduler's polling order, not timing.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::BoxStream;
use futures::StreamExt;
use kubernetes_rs_client::api_status::ApiStatusError;
use kubernetes_rs_client::informer_queue::QueueKind;
use kubernetes_rs_client::reflector::{ListWatch, Reflector, StoreEvent, WatchItem};
use kubernetes_rs_client::watch::WatchEvent;
use tokio::sync::{broadcast, mpsc};

type ListResult = anyhow::Result<(Vec<Obj>, String)>;
type TestReflector = Reflector<Obj, fn(&Obj) -> String>;

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
struct Obj {
    name: String,
    v: u64,
}

fn o(name: &str, v: u64) -> Obj {
    Obj {
        name: name.into(),
        v,
    }
}

fn key(o: &Obj) -> String {
    o.name.clone()
}

fn expired() -> anyhow::Error {
    ApiStatusError {
        code: 410,
        reason: "Expired".into(),
        message: "too old resource version".into(),
        retry_after_seconds: None,
        causes: vec![],
        cause_messages: Vec::new(),
        cause_fields: None,
    }
    .into()
}

type Tx = mpsc::UnboundedSender<WatchItem<Obj>>;

/// Scripted list responses and watch sessions. A session is a channel the test
/// feeds; the stream ends when its sender is dropped and is pending while it is
/// empty. An exhausted list or watch script is pending.
#[derive(Default)]
struct ScriptedLw {
    lists: Mutex<VecDeque<ListResult>>,
    sessions: Mutex<VecDeque<mpsc::UnboundedReceiver<WatchItem<Obj>>>>,
}

impl ScriptedLw {
    fn list(&self, items: Vec<Obj>, rv: &str) {
        self.lists.lock().unwrap().push_back(Ok((items, rv.into())));
    }
    fn session(&self) -> Tx {
        let (tx, rx) = mpsc::unbounded_channel();
        self.sessions.lock().unwrap().push_back(rx);
        tx
    }
}

#[async_trait::async_trait]
impl ListWatch<Obj> for ScriptedLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        let next = self.lists.lock().unwrap().pop_front();
        match next {
            Some(r) => r,
            None => futures::future::pending().await,
        }
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let next = self.sessions.lock().unwrap().pop_front();
        match next {
            Some(rx) => {
                Ok(futures::stream::unfold(
                    rx,
                    |mut rx| async move { rx.recv().await.map(|i| (i, rx)) },
                )
                .boxed())
            }
            None => futures::future::pending().await,
        }
    }
}

fn added(n: &str, v: u64, rv: &str) -> WatchItem<Obj> {
    Ok((WatchEvent::Added(o(n, v)), Some(rv.into())))
}
fn modified(n: &str, v: u64, rv: &str) -> WatchItem<Obj> {
    Ok((WatchEvent::Modified(o(n, v)), Some(rv.into())))
}
fn deleted(n: &str, v: u64, rv: &str) -> WatchItem<Obj> {
    Ok((WatchEvent::Deleted(o(n, v)), Some(rv.into())))
}

fn reflector(lw: &Arc<ScriptedLw>) -> Arc<TestReflector> {
    Arc::new(Reflector::new(lw.clone(), key as fn(&Obj) -> String).announcing_initial_list())
}

/// The `InOrderInformers`-off informer: a DeltaFIFO queue.
fn reflector_delta(lw: &Arc<ScriptedLw>) -> Arc<TestReflector> {
    Arc::new(
        Reflector::new(lw.clone(), key as fn(&Obj) -> String)
            .with_queue(QueueKind::Delta)
            .announcing_initial_list(),
    )
}

async fn recv(rx: &mut broadcast::Receiver<StoreEvent<Obj>>) -> StoreEvent<Obj> {
    rx.recv().await.unwrap()
}

/// What an event says, for assertions: ("add"|"update"|"delete"|"unknown", name, v).
fn brief(e: &StoreEvent<Obj>) -> (&'static str, String, Option<u64>) {
    match e {
        StoreEvent::Added(o) => ("add", o.name.clone(), Some(o.v)),
        StoreEvent::Modified { new, .. } => ("update", new.name.clone(), Some(new.v)),
        StoreEvent::Deleted(o) => ("delete", o.name.clone(), Some(o.v)),
        StoreEvent::DeletedFinalStateUnknown { key, obj } => {
            ("unknown", key.clone(), obj.as_ref().map(|o| o.v))
        }
    }
}

fn by_key(events: &[StoreEvent<Obj>]) -> HashMap<String, Vec<(&'static str, Option<u64>)>> {
    let mut m: HashMap<String, Vec<(&'static str, Option<u64>)>> = HashMap::new();
    for e in events {
        let (t, k, v) = brief(e);
        m.entry(k).or_default().push((t, v));
    }
    m
}

/// (1) The initial list: every object arrives as an add, the store is filled
/// and `has_synced` turns true once the queue has been popped.
#[tokio::test(start_paused = true)]
async fn initial_list_reaches_store_and_subscribers() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1), o("b", 1)], "10");
    let _tx = lw.session();
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });

    assert_eq!(brief(&recv(&mut rx).await), ("add", "a".into(), Some(1)));
    assert_eq!(brief(&recv(&mut rx).await), ("add", "b".into(), Some(1)));
    r.wait_for_cache_sync().await;
    assert_eq!(r.store().len(), 2);
    assert!(r.is_idle());
    h.abort();
}

/// (2) Several watch updates of one key: the store ends on the latest object
/// and the subscriber sees every delta in order (the queue holds them as one
/// key's `Deltas`; `processDeltas` notifies each).
#[tokio::test(start_paused = true)]
async fn several_updates_of_one_key_end_on_the_latest() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1)], "10");
    let tx = lw.session();
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    assert_eq!(brief(&recv(&mut rx).await), ("add", "a".into(), Some(1)));

    for (v, rv) in [(2, "11"), (3, "12"), (4, "13"), (5, "14")] {
        tx.send(modified("a", v, rv)).unwrap();
    }
    let mut seen = vec![];
    while seen.last() != Some(&5) {
        let e = recv(&mut rx).await;
        let (t, k, v) = brief(&e);
        assert_eq!((t, k.as_str()), ("update", "a"));
        seen.push(v.unwrap());
    }
    assert_eq!(seen, vec![2, 3, 4, 5], "every delta, in order");
    assert_eq!(r.store().get("a").unwrap().v, 5);
    assert_eq!(r.last_sync_resource_version(), "14");
    h.abort();
}

/// (3b) A RealFIFO never drops a delete (`RealFIFO.Delete` always queues,
/// the_real_fifo.go): the handler sees the delete of the unknown key too.
#[tokio::test(start_paused = true)]
async fn real_fifo_queues_a_delete_of_an_unknown_key() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1)], "10");
    let tx = lw.session();
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    recv(&mut rx).await; // add a

    tx.send(deleted("z", 1, "11")).unwrap();
    tx.send(deleted("a", 1, "12")).unwrap();
    tx.send(added("c", 1, "13")).unwrap();
    assert_eq!(brief(&recv(&mut rx).await), ("delete", "z".into(), Some(1)));
    assert_eq!(brief(&recv(&mut rx).await), ("delete", "a".into(), Some(1)));
    assert_eq!(brief(&recv(&mut rx).await), ("add", "c".into(), Some(1)));
    assert!(r.store().get("a").is_none());
    assert_eq!(r.store().len(), 1);
    h.abort();
}

/// (3) A watch delete removes the key and notifies; a delete of a key that is
/// neither queued nor known is dropped by a DeltaFIFO (`DeltaFIFO.Delete`).
#[tokio::test(start_paused = true)]
async fn watch_delete_removes_the_key_and_unknown_deletes_are_dropped() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1)], "10");
    let tx = lw.session();
    let r = reflector_delta(&lw);
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    recv(&mut rx).await; // add a

    tx.send(deleted("z", 1, "11")).unwrap();
    tx.send(deleted("a", 1, "12")).unwrap();
    tx.send(added("c", 1, "13")).unwrap();
    assert_eq!(brief(&recv(&mut rx).await), ("delete", "a".into(), Some(1)));
    assert_eq!(brief(&recv(&mut rx).await), ("add", "c".into(), Some(1)));
    assert!(r.store().get("a").is_none());
    assert!(r.store().get("z").is_none());
    assert_eq!(r.store().len(), 1);
    h.abort();
}

/// (4) A 410 (Expired) ends the watch; `run` re-lists and the diff reaches the
/// subscribers: update for a kept key, add for a new one, a
/// final-state-unknown delete for the key the list lacks.
#[tokio::test(start_paused = true)]
async fn relist_after_expired_resource_version_emits_the_diff() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1), o("b", 1)], "10");
    lw.list(vec![o("a", 9), o("c", 1)], "30");
    let tx1 = lw.session();
    let _tx2 = lw.session();
    tx1.send(modified("a", 2, "11")).unwrap();
    tx1.send(Err(expired())).unwrap();
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });

    // add a, add b, update a(2), then the relist: update a(9), add c, unknown b.
    let mut events = vec![];
    for _ in 0..6 {
        events.push(recv(&mut rx).await);
    }
    let m = by_key(&events);
    assert_eq!(
        m["a"],
        vec![("add", Some(1)), ("update", Some(2)), ("update", Some(9))]
    );
    assert_eq!(m["b"], vec![("add", Some(1)), ("unknown", Some(1))]);
    assert_eq!(m["c"], vec![("add", Some(1))]);
    r.wait_for_cache_sync().await;
    let mut names: Vec<_> = r
        .store()
        .items()
        .into_iter()
        .map(|o| (o.name, o.v))
        .collect();
    names.sort();
    assert_eq!(names, vec![("a".to_string(), 9), ("c".to_string(), 1)]);
    h.abort();
}

/// Start `process_loop` as its own task and let it reach its first `Pop`, so
/// a following `sync_once` sees a consumer (the reflector then only queues).
async fn start_consumer(r: &Arc<TestReflector>) -> tokio::task::JoinHandle<()> {
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.process_loop().await });
    tokio::task::yield_now().await;
    h
}

/// (5) A re-list while the consumer is behind. `sync_once` never yields here
/// (every scripted response is ready), so the consumer task does not run
/// between the first list and the re-list: the re-list's `Replace` and the
/// watch `Deleted` that follows meet keys that are still queued. With a
/// DeltaFIFO (`InOrderInformers` off) the queue coalesces the tombstone with
/// the real delete (`dedupDeltas`/`isDeletionDup`): one real OnDelete for b,
/// no unknown. A RealFIFO (default) coalesces nothing: see
/// `relist_while_the_consumer_is_behind_keeps_every_delta_in_order`.
#[tokio::test(start_paused = true)]
async fn relist_while_the_consumer_is_behind_coalesces_the_deletes() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1), o("b", 1)], "10");
    lw.list(vec![o("a", 1)], "20");
    let r = reflector_delta(&lw);
    let mut rx = r.subscribe();
    let consumer = start_consumer(&r).await;

    let tx1 = lw.session();
    tx1.send(modified("a", 2, "11")).unwrap();
    tx1.send(Err(expired())).unwrap();
    assert!(r.sync_once().await.is_err(), "expired ends the sync");
    assert!(
        r.store().is_empty(),
        "the consumer has not run: still queued"
    );
    assert!(!r.is_idle());

    r.reset_for_relist();
    let tx2 = lw.session();
    tx2.send(deleted("b", 1, "21")).unwrap();
    drop(tx2);
    r.sync_once().await.unwrap();
    assert!(r.store().is_empty(), "still behind after the re-list");

    r.close();
    consumer.await.unwrap();
    let mut events = vec![];
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    let m = by_key(&events);
    assert_eq!(
        m["b"],
        vec![("add", Some(1)), ("delete", Some(1))],
        "the tombstone merged into the real delete"
    );
    assert!(events
        .iter()
        .all(|e| !matches!(e, StoreEvent::DeletedFinalStateUnknown { .. })));
    assert_eq!(r.store().len(), 1);
    assert_eq!(r.store().get("a").unwrap().v, 1);
    drop(tx1);
}

/// (5b) The same script on the default RealFIFO: the tombstone the re-list
/// queued for b (the_real_fifo.go Replace) and the watch's own `Deleted` stay
/// two deltas, so b's handler sees add, unknown delete, delete. The batches are
/// cut at the initial population and at a repeated key (PopBatch).
#[tokio::test(start_paused = true)]
async fn relist_while_the_consumer_is_behind_keeps_every_delta_in_order() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1), o("b", 1)], "10");
    lw.list(vec![o("a", 1)], "20");
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let consumer = start_consumer(&r).await;

    let tx1 = lw.session();
    tx1.send(modified("a", 2, "11")).unwrap();
    tx1.send(Err(expired())).unwrap();
    assert!(r.sync_once().await.is_err());
    assert!(r.store().is_empty(), "the consumer has not run");
    r.reset_for_relist();
    let tx2 = lw.session();
    tx2.send(deleted("b", 1, "21")).unwrap();
    drop(tx2);
    r.sync_once().await.unwrap();

    r.close();
    consumer.await.unwrap();
    let mut events = vec![];
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    let m = by_key(&events);
    assert_eq!(
        m["b"],
        vec![("add", Some(1)), ("unknown", Some(1)), ("delete", Some(1))]
    );
    assert_eq!(
        m["a"],
        vec![("add", Some(1)), ("update", Some(2)), ("update", Some(1))]
    );
    assert_eq!(r.store().len(), 1);
    assert_eq!(r.store().get("a").unwrap().v, 1);
    drop(tx1);
}

/// A batch applies in one store transaction and notifies in queue order: the
/// events of distinct keys keep the order they were queued in, and an update
/// reports the object it replaced.
#[tokio::test(start_paused = true)]
async fn a_batch_notifies_in_queue_order_with_the_replaced_object() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1)], "10");
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let consumer = start_consumer(&r).await;

    let tx = lw.session();
    tx.send(added("b", 1, "11")).unwrap();
    tx.send(modified("a", 2, "12")).unwrap();
    tx.send(added("c", 1, "13")).unwrap();
    drop(tx);
    r.sync_once().await.unwrap();
    r.close();
    consumer.await.unwrap();

    let mut events = vec![];
    while let Ok(e) = rx.try_recv() {
        events.push(e);
    }
    let order: Vec<_> = events.iter().map(|e| brief(e).1).collect();
    assert_eq!(order, ["a", "b", "a", "c"]);
    match &events[2] {
        StoreEvent::Modified { old, new } => {
            assert_eq!(old.as_ref().unwrap().v, 1);
            assert_eq!(new.v, 2);
        }
        e => panic!("{e:?}"),
    }
    assert_eq!(r.store().len(), 3);
}

/// `InOrderInformersBatchProcess` off: the RealFIFO consumer uses `Pop` and
/// `processDeltas` (controller.go:221-246); the outcome is the same.
#[tokio::test(start_paused = true)]
async fn real_fifo_without_batch_processing_pops_one_delta_at_a_time() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1)], "10");
    let r = Arc::new(
        Reflector::new(lw.clone(), key as fn(&Obj) -> String)
            .with_batch_process(false)
            .announcing_initial_list(),
    );
    let mut rx = r.subscribe();
    let consumer = start_consumer(&r).await;
    let tx = lw.session();
    tx.send(modified("a", 2, "11")).unwrap();
    tx.send(deleted("a", 2, "12")).unwrap();
    drop(tx);
    r.sync_once().await.unwrap();
    r.close();
    consumer.await.unwrap();
    let mut events = vec![];
    while let Ok(e) = rx.try_recv() {
        events.push(brief(&e));
    }
    assert_eq!(
        events,
        [
            ("add", "a".to_string(), Some(1)),
            ("update", "a".to_string(), Some(2)),
            ("delete", "a".to_string(), Some(2)),
        ]
    );
    assert!(r.store().is_empty());
}

/// (6) Closing the queue lets the consumer drain what is queued, then end:
/// `Close` + `Pop` (delta_fifo.go:285, :499).
#[tokio::test(start_paused = true)]
async fn close_drains_the_queue_then_ends_the_consumer() {
    let lw = Arc::new(ScriptedLw::default());
    lw.list(vec![o("a", 1), o("b", 1)], "10");
    let r = reflector(&lw);
    let mut rx = r.subscribe();
    let consumer = start_consumer(&r).await;

    let tx = lw.session();
    tx.send(added("c", 1, "11")).unwrap();
    drop(tx);
    r.sync_once().await.unwrap();
    assert!(!r.is_idle(), "queued, not processed");
    assert!(r.store().is_empty());

    r.close();
    tokio::time::timeout(Duration::from_secs(5), consumer)
        .await
        .expect("the consumer ends after the drain")
        .unwrap();
    assert!(r.is_idle());
    assert!(r.has_synced());
    let mut n = 0;
    while rx.try_recv().is_ok() {
        n += 1;
    }
    assert_eq!(n, 3);
    assert_eq!(r.store().len(), 3);
}

/// Startup / hand-over race, many times: a producer task queues objects while
/// a consumer task starts (items queued before it starts, and writes landing
/// as it goes idle), on a multi-threaded runtime. Nothing may be lost or
/// duplicated and the consumer must always wake for the last write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_missed_wakeup_between_producer_and_consumer() {
    const N: usize = 20;
    for round in 0..200usize {
        let lw = Arc::new(ScriptedLw::default());
        lw.list((0..N / 2).map(|i| o(&format!("l{i}"), 1)).collect(), "10");
        let tx = lw.session();
        for i in 0..N / 2 {
            tx.send(added(&format!("w{i}"), 1, &format!("{}", 11 + i)))
                .unwrap();
        }
        drop(tx);
        let r = reflector(&lw);
        let mut rx = r.subscribe();

        let producer = {
            let r = r.clone();
            tokio::spawn(async move { r.sync_once().await.unwrap() })
        };
        // Vary when the consumer starts relative to the producer.
        for _ in 0..(round % 5) {
            tokio::task::yield_now().await;
        }
        let consumer = {
            let r = r.clone();
            tokio::spawn(async move { r.process_loop().await })
        };

        let mut names = std::collections::BTreeSet::new();
        for _ in 0..N {
            let e = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "round {round}: a wake-up was missed ({} of {N})",
                        names.len()
                    )
                })
                .unwrap();
            let (t, k, _) = brief(&e);
            assert_eq!(t, "add", "round {round}");
            assert!(names.insert(k), "round {round}: duplicate event");
        }
        producer.await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "round {round}: more events than objects"
        );
        assert_eq!(r.store().len(), N, "round {round}");
        r.close();
        tokio::time::timeout(Duration::from_secs(10), consumer)
            .await
            .expect("consumer ends after close")
            .unwrap();
    }
}
