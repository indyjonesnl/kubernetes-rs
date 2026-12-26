use futures::stream::BoxStream;
use kubernetes_rs_client::informer_queue::QueueKind;
use kubernetes_rs_client::reflector::{ListWatch, Processing, Reflector, StoreEvent, WatchItem};
use kubernetes_rs_client::watch::WatchEvent;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize, PartialEq)]
struct Obj {
    name: String,
    v: u64,
}

/// One scripted watch session: a sequence of (event, observed rv) the mock
/// yields one at a time, mirroring the real streaming `ListWatch::watch`.
type WatchSession = Vec<(WatchEvent<Obj>, Option<String>)>;

struct MockLw {
    // each watch() call pops the next scripted session and streams it
    batches: Mutex<Vec<WatchSession>>,
    list_result: (Vec<Obj>, String),
    watch_calls: Mutex<Vec<Option<String>>>, // recorded resourceVersions
}

#[async_trait::async_trait]
impl ListWatch<Obj> for MockLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        Ok(self.list_result.clone())
    }
    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        self.watch_calls.lock().unwrap().push(rv);
        let session = self.batches.lock().unwrap().remove(0);
        let items: Vec<WatchItem<Obj>> = session.into_iter().map(Ok).collect();
        Ok(Box::pin(futures::stream::iter(items)))
    }
}

fn key(o: &Obj) -> String {
    o.name.clone()
}

/// Mock whose `list` reads a shared, test-mutable source and whose `watch`
/// ALWAYS fails to establish (mirrors the real reqwest "error sending request"
/// seen when a CPU-starved co-located client can't sustain the watch to the
/// api-server). Records how many times `list` is called.
struct FailingWatchLw {
    source: Arc<Mutex<(Vec<Obj>, String)>>,
    list_calls: Arc<Mutex<usize>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for FailingWatchLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        *self.list_calls.lock().unwrap() += 1;
        Ok(self.source.lock().unwrap().clone())
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        // Watch never establishes — the reflector must recover by re-listing.
        anyhow::bail!("Failed to send GET request: error sending request")
    }
}

/// When the watch keeps failing to establish, the reflector's `run` loop must
/// keep RE-LISTING so objects created after the initial list still land in the
/// store. Regression test for the M2d 4-node scheduler stall: the reflector
/// used to keep `last_rv` on a (non-Expired) watch error, so `sync_once`
/// skipped the list and only re-watched — freezing the store at the startup
/// list, and the API-mode scheduler (which reads the reflector store) never
/// saw newly-created pods. Upstream client-go re-lists whenever ListAndWatch
/// returns an error.
#[tokio::test(start_paused = true)]
async fn relists_when_watch_keeps_failing_so_new_objects_surface() {
    let source = Arc::new(Mutex::new((
        vec![Obj {
            name: "a".into(),
            v: 1,
        }],
        "10".into(),
    )));
    let list_calls = Arc::new(Mutex::new(0usize));
    let lw = Arc::new(FailingWatchLw {
        source: source.clone(),
        list_calls: list_calls.clone(),
    });
    let r = Arc::new(Reflector::new(lw, key));

    let r_run = Arc::clone(&r);
    let handle = tokio::spawn(async move { r_run.run().await });

    // Let the initial list + first (failing) watch happen.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(
        r.store().get("a").is_some(),
        "initial list must populate the store"
    );

    // A new object appears AFTER the initial list (as the DNS/PHP pods did,
    // created after the scheduler started). Only a re-list can surface it,
    // because the watch never delivers events.
    {
        let mut src = source.lock().unwrap();
        src.0.push(Obj {
            name: "b".into(),
            v: 1,
        });
        src.1 = "11".into();
    }

    // Give the run loop time to cycle through its backoff and re-list.
    tokio::time::sleep(std::time::Duration::from_secs(90)).await;

    assert!(
        r.store().get("b").is_some(),
        "reflector must re-list after a failing watch so post-list objects appear \
         (regression: store frozen at initial list -> scheduler never sees new pods)"
    );
    assert!(
        *list_calls.lock().unwrap() > 1,
        "watch kept failing, so the reflector must have re-listed more than once \
         (got {} list calls)",
        *list_calls.lock().unwrap()
    );

    handle.abort();
}

#[tokio::test]
async fn initial_list_populates_store_and_watch_resumes_from_list_rv() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![]]),
        list_result: (
            vec![Obj {
                name: "a".into(),
                v: 1,
            }],
            "10".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw.clone(), key);
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
    assert_eq!(r.store().get("a").unwrap().v, 1);
    // watch must have been started from the list's resourceVersion
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[Some("10".to_string())]
    );
}

#[tokio::test]
async fn watch_events_mutate_store_and_emit() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![
            (
                WatchEvent::Added(Obj {
                    name: "b".into(),
                    v: 1,
                }),
                Some("2".into()),
            ),
            (
                WatchEvent::Modified(Obj {
                    name: "b".into(),
                    v: 2,
                }),
                Some("3".into()),
            ),
            (
                WatchEvent::Deleted(Obj {
                    name: "b".into(),
                    v: 2,
                }),
                Some("4".into()),
            ),
        ]]),
        list_result: (vec![], "1".into()),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(r.store().get("b").is_none()); // added, modified, then deleted
    assert!(matches!(events.try_recv().unwrap(), StoreEvent::Added(_)));
    // `OnUpdate(old, new)`: the Modified event carries the previous object.
    match events.try_recv().unwrap() {
        StoreEvent::Modified { old, new } => {
            assert_eq!(old.map(|o| o.v), Some(1));
            assert_eq!(new.v, 2);
        }
        other => panic!("expected Modified, got {other:?}"),
    }
    assert!(matches!(events.try_recv().unwrap(), StoreEvent::Deleted(_)));
}

#[tokio::test]
async fn bookmark_advances_rv_without_store_change() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![
            // first watch session: only a bookmark carrying rv 20
            vec![(
                WatchEvent::Bookmark(Obj {
                    name: "ignored".into(),
                    v: 0,
                }),
                Some("20".to_string()),
            )],
            // second watch session: nothing
            vec![],
        ]),
        list_result: (
            vec![Obj {
                name: "a".into(),
                v: 1,
            }],
            "10".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw.clone(), key);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
                                 // second watch resumed from the bookmark-advanced rv
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[Some("10".to_string()), Some("20".to_string())]
    );
    // bookmark neither mutates the store nor emits a StoreEvent
    assert_eq!(r.store().get("a").unwrap().v, 1);
    assert!(r.store().get("ignored").is_none());
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn has_synced_after_initial_list() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![]]),
        list_result: (vec![], "1".into()),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    assert!(!r.has_synced());
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
    assert!(r.has_synced());
    r.wait_for_cache_sync().await;
}

/// Records the `(resourceVersion, page size)` the reflector lists with, and
/// scripts the results (`list_from` errors are popped first).
struct ListFromLw {
    calls: Mutex<Vec<(String, Option<i64>)>>,
    errors: Mutex<Vec<anyhow::Error>>,
    paginated: bool,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for ListFromLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        unreachable!("the reflector lists through list_from")
    }
    async fn list_from(
        &self,
        rv: &str,
        page_size: Option<i64>,
    ) -> anyhow::Result<(Vec<Obj>, String, bool)> {
        self.calls.lock().unwrap().push((rv.to_string(), page_size));
        if let Some(e) = self.errors.lock().unwrap().pop() {
            return Err(e);
        }
        Ok((vec![], "77".to_string(), self.paginated))
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

fn status(code: u16, reason: &str) -> anyhow::Error {
    kubernetes_rs_client::api_status::ApiStatusError {
        code,
        reason: reason.into(),
        message: "m".into(),
        retry_after_seconds: None,
        causes: vec![],
        cause_messages: Vec::new(),
        cause_fields: None,
    }
    .into()
}

/// reflector.go:1014-1030 + :610-633: the first list is rv="0" with the pager
/// default; a relist at a held rv turns paging off (PageSize 0) so the watch
/// cache serves it, unless the initial list was paginated.
#[tokio::test]
async fn reflector_list_page_size_selection() {
    let lw = Arc::new(ListFromLw {
        calls: Mutex::new(vec![]),
        errors: Mutex::new(vec![]),
        paginated: false,
    });
    let r = Reflector::new(lw.clone(), key);
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
                                 // `run` re-lists only after an error; force one.
    r.reset_for_relist();
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError
    let calls = lw.calls.lock().unwrap().clone();
    assert_eq!(calls[0], ("0".to_string(), None));
    assert_eq!(calls[1], ("77".to_string(), Some(0)));
}

#[tokio::test]
async fn reflector_list_keeps_paging_after_a_paginated_initial_list() {
    let lw = Arc::new(ListFromLw {
        calls: Mutex::new(vec![]),
        errors: Mutex::new(vec![]),
        paginated: true,
    });
    let r = Reflector::new(lw.clone(), key);
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
    r.reset_for_relist();
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError
    let calls = lw.calls.lock().unwrap().clone();
    assert_eq!(calls[0], ("0".to_string(), None));
    assert_eq!(calls[1], ("77".to_string(), None));
}

/// An Expired list at the held rv is retried at rv="" (consistent read).
#[tokio::test]
async fn reflector_list_expired_retries_at_empty_rv() {
    let lw = Arc::new(ListFromLw {
        calls: Mutex::new(vec![]),
        errors: Mutex::new(vec![]),
        paginated: false,
    });
    let r = Reflector::new(lw.clone(), key);
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError (reflector.go:990)
    r.reset_for_relist();
    lw.errors.lock().unwrap().push(status(410, "Expired"));
    let _ = r.sync_once().await; // empty mock watch = VeryShortWatchError
    let calls = lw.calls.lock().unwrap().clone();
    assert_eq!(calls[1].0, "77");
    assert_eq!(calls[2], ("".to_string(), Some(0)));
}

/// `isExpiredError` (reflector.go:1051-1057): Expired or Gone (the 1.17 and
/// earlier servers answer 410 with both reasons).
#[test]
fn reflector_is_expired_error_expired_or_gone() {
    use kubernetes_rs_client::api_status::is_expired_error;
    assert!(is_expired_error(&status(410, "Expired")));
    assert!(is_expired_error(&status(410, "Gone")));
    assert!(is_expired_error(&status(410, "")));
    assert!(!is_expired_error(&status(500, "InternalError")));
}

/// `isTooLargeResourceVersionError` (reflector.go:1060-1089): the typed cause,
/// then the legacy-server fallbacks (Timeout + cause message from 1.17.0-1.18.5,
/// Timeout + status message from before 1.17.0). Not a Timeout, or no details:
/// false.
#[test]
fn reflector_is_too_large_resource_version_legacy_fallback() {
    use kubernetes_rs_client::api_status::{is_too_large_resource_version, ApiStatusError};
    let mk =
        |code: u16, reason: &str, message: &str, retry: Option<i32>, causes: &[(&str, &str)]| {
            anyhow::Error::new(ApiStatusError {
                code,
                reason: reason.into(),
                message: message.into(),
                retry_after_seconds: retry,
                causes: causes.iter().map(|c| c.0.to_string()).collect(),
                cause_messages: causes.iter().map(|c| c.1.to_string()).collect(),
                cause_fields: None,
            })
        };
    // typed cause
    assert!(is_too_large_resource_version(&mk(
        504,
        "Timeout",
        "m",
        Some(1),
        &[("ResourceVersionTooLarge", "x")]
    )));
    // 1.17.0-1.18.5: Timeout, cause message
    assert!(is_too_large_resource_version(&mk(
        504,
        "Timeout",
        "m",
        Some(1),
        &[("", "Too large resource version")]
    )));
    // before 1.17.0: Timeout, status message
    assert!(is_too_large_resource_version(&mk(
        504,
        "Timeout",
        "Timeout: Too large resource version: 5, current: 4",
        Some(1),
        &[]
    )));
    // not a Timeout
    assert!(!is_too_large_resource_version(&mk(
        500,
        "InternalError",
        "Too large resource version",
        Some(0),
        &[("", "Too large resource version")]
    )));
    // Timeout without details
    assert!(!is_too_large_resource_version(&mk(
        504,
        "Timeout",
        "Too large resource version",
        None,
        &[]
    )));
    // Timeout with details, unrelated messages
    assert!(!is_too_large_resource_version(&mk(
        504,
        "Timeout",
        "m",
        Some(1),
        &[("", "other")]
    )));
}

/// `SetTransform` is applied to listed and watched objects before they reach
/// the store and subscribers (cf. shared_informer_test.go TestTransformer).
#[tokio::test]
async fn transform_applies_to_list_and_watch_items() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![(
            WatchEvent::Added(Obj {
                name: "w".into(),
                v: 5,
            }),
            Some("11".into()),
        )]]),
        list_result: (
            vec![Obj {
                name: "l".into(),
                v: 1,
            }],
            "10".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key).with_transform(|mut o: Obj| {
        o.v += 100;
        Ok(o)
    });
    let mut rx = r.subscribe();
    r.sync_once().await.unwrap();
    assert_eq!(r.store().get("l").unwrap().v, 101);
    assert_eq!(r.store().get("w").unwrap().v, 105);
    match rx.recv().await.unwrap() {
        StoreEvent::Added(o) => assert_eq!(o.v, 105),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn strip_managed_fields_drops_only_managed_fields() {
    let v = serde_json::json!({"metadata": {"name": "a", "managedFields": [{"manager": "x"}]}, "spec": {"x": 1}});
    let out = kubernetes_rs_client::reflector::strip_managed_fields(v);
    assert_eq!(
        out,
        serde_json::json!({"metadata": {"name": "a"}, "spec": {"x": 1}})
    );
}

fn mock_with(list: Vec<Obj>, events: Vec<(WatchEvent<Obj>, Option<String>)>) -> Arc<MockLw> {
    Arc::new(MockLw {
        batches: Mutex::new(vec![events]),
        list_result: (list, "10".into()),
        watch_calls: Mutex::new(vec![]),
    })
}

fn obj(name: &str, v: i64) -> Obj {
    Obj {
        name: name.into(),
        v: v.try_into().unwrap(),
    }
}

/// Modified events are transformed (queueActionInternalLocked runs for every
/// non-Sync action).
#[tokio::test]
async fn transform_applies_to_watch_modified() {
    let lw = mock_with(
        vec![obj("a", 1)],
        vec![(WatchEvent::Modified(obj("a", 2)), Some("11".into()))],
    );
    let r = Reflector::new(lw, key).with_transform(|mut o: Obj| {
        o.v += 100;
        Ok(o)
    });
    let mut rx = r.subscribe();
    r.sync_once().await.unwrap();
    assert_eq!(r.store().get("a").unwrap().v, 102);
    match rx.recv().await.unwrap() {
        StoreEvent::Modified { new: o, .. } => assert_eq!(o.v, 102),
        other => panic!("unexpected {other:?}"),
    }
}

/// Deleted events are transformed too (queueActionInternalLocked runs for
/// every non-Sync action); the key is taken from the object as received.
#[tokio::test]
async fn transform_applies_to_watch_deleted() {
    let lw = mock_with(
        vec![obj("a", 1), obj("b", 1)],
        vec![(WatchEvent::Deleted(obj("a", 1)), Some("11".into()))],
    );
    let r = Reflector::new(lw, key).with_transform(|mut o: Obj| {
        o.v += 100;
        Ok(o)
    });
    let mut rx = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(r.store().get("a").is_none());
    assert!(r.store().get("b").is_some());
    match rx.recv().await.unwrap() {
        StoreEvent::Deleted(o) => assert_eq!(o.v, 101),
        other => panic!("unexpected {other:?}"),
    }
}

/// `Processing::Manual`: the reflector only fills the DeltaFIFO; the store,
/// the subscribers and `has_synced` (the queue's `HasSynced`: populated and
/// every initial item popped) move when the queue is processed
/// (controller.go `processLoop` -> `processDeltas`).
#[tokio::test]
async fn manual_processing_defers_store_events_and_has_synced() {
    let lw = mock_with(
        vec![obj("a", 1), obj("b", 1)],
        vec![(WatchEvent::Added(obj("c", 1)), Some("11".into()))],
    );
    let r = Reflector::new(lw, key).with_processing(Processing::Manual);
    let mut rx = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(r.store().is_empty(), "nothing popped yet");
    assert!(!r.has_synced());
    assert!(!r.is_idle());
    assert!(rx.try_recv().is_err());
    // RealFIFO: PopBatch takes the initial list (a, b: the initial population
    // bounds the batch), then c.
    assert_eq!(r.process_pending(), 2, "batch [a, b], then batch [c]");
    assert!(r.is_idle());
    assert!(r.has_synced());
    assert_eq!(r.store().len(), 3);
}

/// `run` runs the consumer next to the reflector: the store fills and
/// `has_synced` turns true without anyone calling `process_pending`.
#[tokio::test(start_paused = true)]
async fn run_processes_deltas_with_a_consumer_task() {
    let lw = mock_with(vec![obj("a", 1), obj("b", 1)], vec![]);
    let r = Arc::new(Reflector::new(lw, key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    r.wait_for_cache_sync().await;
    assert_eq!(r.store().len(), 2);
    h.abort();
}

/// A failing transform on a watch event is an error: nothing stored, nothing
/// emitted, rv not advanced (so `run` re-lists).
#[tokio::test]
async fn transform_failure_on_watch_event_errors_without_storing() {
    let lw = mock_with(
        vec![obj("l", 1)],
        vec![(WatchEvent::Added(obj("bad", 1)), Some("11".into()))],
    );
    let r = Reflector::new(lw, key).with_transform(|o: Obj| {
        if o.name == "bad" {
            anyhow::bail!("boom");
        }
        Ok(o)
    });
    let mut rx = r.subscribe();
    assert!(r.sync_once().await.is_err());
    assert!(r.store().get("bad").is_none());
    assert!(r.store().get("l").is_some());
    assert!(rx.try_recv().is_err(), "no event for a failed transform");
}

/// A failing transform on the LIST leaves the store untouched and the
/// reflector unsynced (Replace fails; syncWith returns the error).
#[tokio::test]
async fn transform_failure_on_list_leaves_store_untouched() {
    let lw = mock_with(vec![obj("ok", 1), obj("bad", 1)], vec![]);
    let r = Reflector::new(lw, key).with_transform(|o: Obj| {
        if o.name == "bad" {
            anyhow::bail!("boom");
        }
        Ok(o)
    });
    assert!(r.sync_once().await.is_err());
    assert!(r.store().is_empty());
    assert!(!r.has_synced());
}

#[test]
fn strip_managed_fields_without_managed_fields_is_noop() {
    let v = serde_json::json!({"metadata": {"name": "a"}, "spec": {"x": 1}});
    let out = kubernetes_rs_client::reflector::strip_managed_fields(v.clone());
    assert_eq!(out, v);
}

#[test]
fn strip_managed_fields_without_metadata_is_noop() {
    let v = serde_json::json!({"spec": {"x": 1}});
    assert_eq!(
        kubernetes_rs_client::reflector::strip_managed_fields(v.clone()),
        v
    );
    let v = serde_json::json!({"metadata": "not-an-object"});
    assert_eq!(
        kubernetes_rs_client::reflector::strip_managed_fields(v.clone()),
        v
    );
}

#[test]
fn strip_managed_fields_preserves_other_metadata() {
    let v = serde_json::json!({"metadata": {
        "name": "a", "namespace": "n", "uid": "u", "resourceVersion": "5",
        "labels": {"k": "v"}, "annotations": {"a": "b"},
        "ownerReferences": [{"name": "o"}], "finalizers": ["f"],
        "managedFields": [{"manager": "x"}]}});
    let out = kubernetes_rs_client::reflector::strip_managed_fields(v);
    let m = out["metadata"].as_object().unwrap();
    assert!(!m.contains_key("managedFields"));
    assert_eq!(m.len(), 8);
    assert_eq!(m["labels"]["k"], "v");
    assert_eq!(m["finalizers"][0], "f");
}

// ---- informer event semantics (client-go DeltaFIFO.Replace + processDeltas) ----

fn ob(name: &str, v: u64) -> Obj {
    Obj {
        name: name.into(),
        v,
    }
}

/// A list whose result a test can change between calls; its watch ends at
/// once (zero events), which `run` treats as a very short watch.
struct ListsLw {
    lists: Mutex<Vec<(Vec<Obj>, String)>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for ListsLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        let mut l = self.lists.lock().unwrap();
        Ok(if l.len() > 1 {
            l.remove(0)
        } else {
            l[0].clone()
        })
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

/// `DeltaFIFO.Replace` + `processDeltas` (delta_fifo.go:555-630,
/// controller.go:581-613): every list item is `OnAdd` when new and `OnUpdate`
/// when its key is already known (the initial list included: `OnAdd`); a known
/// key missing from the list is `OnDelete(DeletedFinalStateUnknown)`.
async fn list_emits_events(kind: QueueKind) {
    let lw = Arc::new(ListsLw {
        lists: Mutex::new(vec![
            (vec![ob("a", 1), ob("b", 1)], "5".into()),
            (vec![ob("a", 2), ob("c", 1)], "9".into()),
        ]),
    });
    let r = Reflector::new(lw, key)
        .with_queue(kind)
        .announcing_initial_list();
    let mut ev = r.subscribe();
    let _ = r.sync_once().await; // empty watch = VeryShortWatchError
    assert!(matches!(ev.try_recv().unwrap(), StoreEvent::Added(o) if o.name == "a"));
    assert!(matches!(ev.try_recv().unwrap(), StoreEvent::Added(o) if o.name == "b"));
    assert!(ev.try_recv().is_err());
    r.reset_for_relist();
    let _ = r.sync_once().await; // empty watch = VeryShortWatchError
    let mut events = Vec::new();
    while let Ok(e) = ev.try_recv() {
        events.push(e);
    }
    // DeltaFIFO.Replace queues the listed objects first and the tombstones
    // after (delta_fifo.go:555-630); RealFIFO.Replace queues the tombstones of
    // keys the list lacks first (the_real_fifo.go).
    let unknown = |e: &StoreEvent<Obj>| matches!(e, StoreEvent::DeletedFinalStateUnknown { .. });
    let (tomb, listed): (Vec<_>, Vec<_>) = events.into_iter().partition(unknown);
    assert_eq!(tomb.len(), 1);
    assert!(matches!(&listed[0], StoreEvent::Modified { new: o, .. } if o.name == "a" && o.v == 2));
    assert!(matches!(&listed[1], StoreEvent::Added(o) if o.name == "c"));
    assert_eq!(listed.len(), 2);
    match &tomb[0] {
        StoreEvent::DeletedFinalStateUnknown { key, obj } => {
            assert_eq!(key, "b");
            assert_eq!(obj.as_ref().unwrap().v, 1);
        }
        other => panic!("want DeletedFinalStateUnknown, got {other:?}"),
    }
    assert!(r.store().get("b").is_none());
}

#[tokio::test]
async fn list_emits_add_update_and_final_state_unknown_deletes() {
    list_emits_events(QueueKind::Real).await;
}

#[tokio::test]
async fn list_emits_add_update_and_final_state_unknown_deletes_delta_fifo() {
    list_emits_events(QueueKind::Delta).await;
}

/// handleAnyWatch (reflector.go:970, :987-990): a watch that ends with no
/// events in under a second is a `VeryShortWatchError`; ListAndWatch returns,
/// so the next cycle LISTS again rather than re-watching.
#[tokio::test(start_paused = true)]
async fn a_watch_that_closes_with_no_events_relists() {
    let lw = Arc::new(ListsLw {
        lists: Mutex::new(vec![
            (vec![ob("a", 1)], "5".into()),
            (vec![ob("a", 1), ob("b", 1)], "9".into()),
        ]),
    });
    let r = Arc::new(Reflector::new(lw, key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    h.abort();
    assert!(
        r.store().get("b").is_some(),
        "the second list must be applied"
    );
}

/// A watch error event / establish error of 429 backs off and re-watches
/// from the same rv; it does not re-list (reflector.go:526-546, :560-566).
struct Watch429Lw {
    list_calls: Mutex<usize>,
    watch_calls: Mutex<Vec<Option<String>>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for Watch429Lw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        *self.list_calls.lock().unwrap() += 1;
        Ok((vec![ob("a", 1)], "5".into()))
    }
    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let n = {
            let mut c = self.watch_calls.lock().unwrap();
            c.push(rv);
            c.len()
        };
        match n {
            1 => Err(status(429, "TooManyRequests")),
            2 => Ok(Box::pin(futures::stream::iter(vec![
                Ok((WatchEvent::Modified(ob("a", 2)), Some("6".to_string()))),
                Err(status(429, "TooManyRequests")),
            ]))),
            _ => Ok(Box::pin(futures::stream::pending())),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn too_many_requests_on_watch_backs_off_and_rewatches_without_relist() {
    let lw = Arc::new(Watch429Lw {
        list_calls: Mutex::new(0),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw.clone(), key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    h.abort();
    assert_eq!(*lw.list_calls.lock().unwrap(), 1, "no re-list on 429");
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[
            Some("5".to_string()),
            Some("5".to_string()),
            Some("6".to_string())
        ]
    );
    assert_eq!(r.store().get("a").unwrap().v, 2);
}

/// A 429 ERROR event as the FIRST watch event: `handleWatch` returns the
/// error at once (reflector.go:909-911), so the `VeryShortWatchError` check
/// (:987-990), which only runs when the stream ends, must not fire. The
/// reflector backs off and re-watches from the same rv without re-listing.
struct First429Lw {
    list_calls: Mutex<usize>,
    watch_calls: Mutex<Vec<Option<String>>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for First429Lw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        *self.list_calls.lock().unwrap() += 1;
        Ok((vec![ob("a", 1)], "5".into()))
    }
    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let n = {
            let mut c = self.watch_calls.lock().unwrap();
            c.push(rv);
            c.len()
        };
        if n == 1 {
            return Ok(Box::pin(futures::stream::iter(vec![Err(status(
                429,
                "TooManyRequests",
            ))])));
        }
        Ok(Box::pin(futures::stream::pending()))
    }
}

#[tokio::test(start_paused = true)]
async fn a_429_as_the_first_watch_event_retries_the_watch_without_relist() {
    let lw = Arc::new(First429Lw {
        list_calls: Mutex::new(0),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw.clone(), key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    h.abort();
    assert_eq!(*lw.list_calls.lock().unwrap(), 1, "no re-list on 429");
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[Some("5".to_string()), Some("5".to_string())],
        "one retry from the same rv"
    );
}

/// `exponentialBackoffManagerImpl.getNextBackoff` (wait/backoff.go:390-397):
/// a `Backoff()` more than the 2m reset duration after the previous one starts
/// over at 800ms instead of continuing the doubling.
struct BackoffResetLw {
    calls: Mutex<Vec<tokio::time::Instant>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for BackoffResetLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        Ok((vec![ob("a", 1)], "5".into()))
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let n = {
            let mut c = self.calls.lock().unwrap();
            c.push(tokio::time::Instant::now());
            c.len()
        };
        match n {
            // 429 on establish: backoffs of 800ms, 1.6s, 3.2s.
            1..=3 => Err(status(429, "TooManyRequests")),
            // A healthy watch of 130s (> the 2m reset), then a 429 event.
            4 => Ok(Box::pin(futures::stream::once(async {
                tokio::time::sleep(std::time::Duration::from_secs(130)).await;
                Err(status(429, "TooManyRequests"))
            }))),
            _ => Ok(Box::pin(futures::stream::pending())),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn watch_backoff_resets_after_the_reset_duration() {
    use std::time::Duration;
    let lw = Arc::new(BackoffResetLw {
        calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw.clone(), key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    tokio::time::sleep(Duration::from_secs(200)).await;
    h.abort();
    let calls = lw.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 5, "calls: {calls:?}");
    let gap = |i: usize| calls[i + 1] - calls[i];
    // `wait.Jitter(d, 1.0)` adds [0, d): each delay is in [base, 2*base).
    // tokio's timer rounds it up to a whole millisecond, so a draw close to 1
    // is seen as exactly 2*base.
    let in_range = |g: Duration, base: Duration| g >= base && g <= base * 2;
    assert!(in_range(gap(0), Duration::from_millis(800)), "{:?}", gap(0));
    assert!(
        in_range(gap(1), Duration::from_millis(1600)),
        "{:?}",
        gap(1)
    );
    assert!(
        in_range(gap(2), Duration::from_millis(3200)),
        "{:?}",
        gap(2)
    );
    // 130s healthy watch, then the backoff starts over at 800ms (it would be
    // 6.4s without the reset).
    let tail = gap(3) - Duration::from_secs(130);
    assert!(in_range(tail, Duration::from_millis(800)), "{tail:?}");
}

/// ONE `r.backoffManager` (reflector.go:282) serves the watch-establish 429
/// path (:571) and `BackoffUntil` (:368-372): a failure that makes `run`
/// back off right after a 429 backoff continues the doubling instead of
/// starting over at 800ms.
struct SharedBackoffLw {
    calls: Mutex<Vec<tokio::time::Instant>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for SharedBackoffLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        Ok((vec![ob("a", 1)], "5".into()))
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let n = {
            let mut c = self.calls.lock().unwrap();
            c.push(tokio::time::Instant::now());
            c.len()
        };
        match n {
            // watch-establish 429: backoff #1 (inside sync_once).
            1 => Err(status(429, "TooManyRequests")),
            // non-retriable error: sync_once returns Err, `run` backoff #2.
            2 => Err(anyhow::anyhow!("boom")),
            _ => Ok(Box::pin(futures::stream::pending())),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_and_watch_paths_share_one_backoff_manager() {
    use std::time::Duration;
    let lw = Arc::new(SharedBackoffLw {
        calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw.clone(), key));
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    tokio::time::sleep(Duration::from_secs(30)).await;
    h.abort();
    let calls = lw.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3, "calls: {calls:?}");
    let g0 = calls[1] - calls[0];
    let g1 = calls[2] - calls[1];
    assert!(g0 >= Duration::from_millis(800) && g0 <= Duration::from_millis(1600));
    // Shared state: the second backoff is the 1.6s step, not a fresh 800ms.
    // The upper bounds are inclusive for the timer's rounding, see above.
    assert!(
        g1 >= Duration::from_millis(1600) && g1 <= Duration::from_millis(3200),
        "{g1:?}"
    );
}

/// `setLastSyncResourceVersion(meta.GetResourceVersion())` runs for every
/// event, so an object without a resourceVersion resets it to "".
#[tokio::test]
async fn an_event_without_a_resource_version_clears_the_last_sync_rv() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![(WatchEvent::Modified(ob("a", 2)), None)]]),
        list_result: (vec![ob("a", 1)], "10".into()),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    r.sync_once().await.unwrap();
    assert_eq!(r.last_sync_resource_version(), "");
}

/// Mock with a mutable list source so a test can rewrite the list between
/// `sync_once` cycles — the re-list path.
struct MutableListLw {
    source: Arc<Mutex<(Vec<Obj>, String)>>,
    watch_calls: Mutex<Vec<Option<String>>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for MutableListLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        Ok(self.source.lock().unwrap().clone())
    }
    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        self.watch_calls.lock().unwrap().push(rv);
        // A watch that lasts a second and then closes without events: a
        // shorter one is a `VeryShortWatchError` (reflector.go:987-990). The
        // tests run under paused time, so the second is virtual.
        use futures::StreamExt as _;
        Ok(Box::pin(
            futures::stream::once(async {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            })
            .filter_map(|_| async { None }),
        ))
    }
}

/// The initial list populates the store silently — the documented
/// subscribe() contract — and the watch starts from the list rv.
#[tokio::test(start_paused = true)]
async fn initial_list_emits_no_events() {
    let lw = Arc::new(MutableListLw {
        source: Arc::new(Mutex::new((
            vec![Obj {
                name: "a".into(),
                v: 1,
            }],
            "10".into(),
        ))),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw.clone(), key);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(r.store().get("a").is_some());
    assert!(events.try_recv().is_err(), "initial list must stay silent");
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[Some("10".to_string())]
    );
}

/// A re-list (held rv lost) diffs the old store against the new list and
/// emits Added/Modified/Deleted for exactly the differences, carrying the
/// last known object for deletions — mirroring upstream delta_fifo.go
/// `Replace` (delta_fifo.go:555-615).
async fn relist_diff(kind: QueueKind) {
    let source = Arc::new(Mutex::new((
        vec![
            Obj {
                name: "a".into(),
                v: 1,
            },
            Obj {
                name: "b".into(),
                v: 1,
            },
            Obj {
                name: "c".into(),
                v: 1,
            },
        ],
        "10".into(),
    )));
    let lw = Arc::new(MutableListLw {
        source: source.clone(),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw.clone(), key).with_queue(kind);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(events.try_recv().is_err(), "initial list stays silent");

    {
        let mut src = source.lock().unwrap();
        *src = (
            vec![
                Obj {
                    name: "a".into(),
                    v: 2,
                },
                Obj {
                    name: "b".into(),
                    v: 1,
                },
                Obj {
                    name: "d".into(),
                    v: 1,
                },
            ],
            "11".into(),
        );
    }
    r.reset_for_relist();
    r.sync_once().await.unwrap();

    // Store reflects the new list.
    assert_eq!(r.store().get("a").unwrap().v, 2);
    assert!(r.store().get("c").is_none());

    let mut got = Vec::new();
    while let Ok(e) = events.try_recv() {
        got.push(e);
    }
    // The tombstone for c comes after the listed objects with a DeltaFIFO and
    // before them with a RealFIFO (see `list_emits_events`).
    let unknown = |e: &StoreEvent<Obj>| matches!(e, StoreEvent::DeletedFinalStateUnknown { .. });
    let (tomb, listed): (Vec<_>, Vec<_>) = got.into_iter().partition(unknown);
    assert_eq!(listed.len(), 3);
    assert!(matches!(&listed[0], StoreEvent::Modified { new: o, .. } if o.name == "a"));
    assert!(matches!(&listed[1], StoreEvent::Modified { new: o, .. } if o.name == "b"));
    assert!(matches!(&listed[2], StoreEvent::Added(o) if o.name == "d"));
    assert!(matches!(
        tomb.as_slice(),
        [StoreEvent::DeletedFinalStateUnknown { key, obj: Some(o) }] if key == "c" && o.v == 1
    ));

    // The re-list resumed the watch from the new list rv.
    assert_eq!(
        lw.watch_calls.lock().unwrap().as_slice(),
        &[Some("10".to_string()), Some("11".to_string())]
    );
}

#[tokio::test(start_paused = true)]
async fn relist_emits_added_modified_and_deleted_for_the_diff() {
    relist_diff(QueueKind::Real).await;
}

#[tokio::test(start_paused = true)]
async fn relist_emits_added_modified_and_deleted_for_the_diff_delta_fifo() {
    relist_diff(QueueKind::Delta).await;
}

/// A re-list with no changes in the store emits Modified for the existing
/// keys and nothing else — no spurious Added/Deleted.
#[tokio::test(start_paused = true)]
async fn relist_with_no_changes_emits_only_modified_events() {
    let source = Arc::new(Mutex::new((
        vec![
            Obj {
                name: "a".into(),
                v: 1,
            },
            Obj {
                name: "b".into(),
                v: 2,
            },
        ],
        "10".into(),
    )));
    let lw = Arc::new(MutableListLw {
        source: source.clone(),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(events.try_recv().is_err());

    r.reset_for_relist();
    r.sync_once().await.unwrap();

    let mut names = vec![];
    while let Ok(ev) = events.try_recv() {
        match ev {
            StoreEvent::Modified { new: o, .. } => names.push(o.name.clone()),
            _ => panic!("unexpected event variant"),
        }
    }
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    assert!(r.store().get("a").is_some());
    assert!(r.store().get("b").is_some());
}

/// A re-list whose new list is empty emits Deleted for every stale key.
#[tokio::test(start_paused = true)]
async fn relist_to_empty_list_emits_deletions_for_all_stale_keys() {
    let source = Arc::new(Mutex::new((
        vec![
            Obj {
                name: "b".into(),
                v: 1,
            },
            Obj {
                name: "a".into(),
                v: 2,
            },
        ],
        "10".into(),
    )));
    let lw = Arc::new(MutableListLw {
        source: source.clone(),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    let mut events = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(events.try_recv().is_err());

    *source.lock().unwrap() = (vec![], "20".into());
    r.reset_for_relist();
    r.sync_once().await.unwrap();

    assert!(r.store().is_empty());
    let mut names = vec![];
    while let Ok(ev) = events.try_recv() {
        match ev {
            StoreEvent::DeletedFinalStateUnknown { key, .. } => names.push(key),
            _ => panic!("unexpected event variant"),
        }
    }
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
}

/// `run`'s first watch delivers `flaky`; the object exists from then on, so
/// the next LIST returns it. The second watch stays open.
struct FlakyRelistLw {
    list_calls: std::sync::atomic::AtomicUsize,
    watch_calls: Mutex<Vec<Option<String>>>,
}

#[async_trait::async_trait]
impl ListWatch<Obj> for FlakyRelistLw {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        let calls = self
            .list_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(if calls == 0 {
            (vec![obj("l", 1)], "10".into())
        } else {
            (vec![obj("l", 1), obj("flaky", 1)], "11".into())
        })
    }
    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let first = {
            let mut calls = self.watch_calls.lock().unwrap();
            calls.push(rv);
            calls.len() == 1
        };
        if first {
            let added = (WatchEvent::Added(obj("flaky", 1)), Some("11".into()));
            Ok(Box::pin(futures::stream::iter([Ok(added)])))
        } else {
            Ok(Box::pin(futures::stream::pending()))
        }
    }
}

/// A transform failure on a watch event ends the cycle; `run` drops the held
/// rv, backs off and lists again, and the object that failed reaches the store
/// (upstream: `watchHandler` error -> `ListAndWatch` returns -> relist).
#[tokio::test(start_paused = true)]
async fn transform_failure_on_watch_then_relist_recovers() {
    let lw = Arc::new(FlakyRelistLw {
        list_calls: Default::default(),
        watch_calls: Mutex::new(vec![]),
    });
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = Arc::clone(&calls);
    let r = Reflector::new(lw.clone(), key).with_transform(move |o: Obj| {
        if o.name == "flaky" && c.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            anyhow::bail!("transient");
        }
        Ok(o)
    });
    let r = Arc::new(r);
    let runner = Arc::clone(&r);
    let started = tokio::time::Instant::now();
    let handle = tokio::spawn(async move { runner.run().await });

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while r.store().get("flaky").is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run() re-lists and stores the object");
    handle.abort();

    // `backoffManager`'s first delay is 800ms.
    assert!(started.elapsed() >= std::time::Duration::from_millis(800));
    assert_eq!(lw.list_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    // Each cycle watches from its own LIST's revision.
    assert_eq!(
        *lw.watch_calls.lock().unwrap(),
        vec![Some("10".to_string()), Some("11".to_string())]
    );
}

/// A subscriber that joins after the initial sync gets the existing objects
/// from the snapshot and later mutations from the receiver (cf.
/// shared_informer_test.go TestAddingHandlerAfterInitialSync).
#[tokio::test]
async fn subscribe_with_replay_returns_store_snapshot_then_live_events() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![(
            WatchEvent::Added(Obj {
                name: "w".into(),
                v: 2,
            }),
            Some("11".into()),
        )]]),
        list_result: (
            vec![Obj {
                name: "l".into(),
                v: 1,
            }],
            "10".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Reflector::new(lw, key);
    // Nothing stored yet.
    assert!(r.subscribe_with_replay().0.is_empty());
    r.sync_once().await.unwrap();
    let (mut snapshot, mut rx) = r.subscribe_with_replay();
    snapshot.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(
        snapshot.iter().map(|o| o.name.as_str()).collect::<Vec<_>>(),
        ["l", "w"]
    );
    // The already-applied watch event is not replayed on the receiver.
    assert!(rx.try_recv().is_err());
}

// `NewIndexerInformer`: the reflector's store keeps its indexes in step with
// the list and with watch events.
#[tokio::test]
async fn reflector_store_maintains_indexers() {
    use kubernetes_rs_client::index::IndexFunc;
    use std::collections::HashMap;
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![
            (
                WatchEvent::Modified(Obj {
                    name: "a".into(),
                    v: 2,
                }),
                Some("3".into()),
            ),
            (
                WatchEvent::Deleted(Obj {
                    name: "b".into(),
                    v: 1,
                }),
                Some("4".into()),
            ),
        ]]),
        list_result: (
            vec![
                Obj {
                    name: "a".into(),
                    v: 1,
                },
                Obj {
                    name: "b".into(),
                    v: 1,
                },
            ],
            "2".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let by_v: IndexFunc<Obj> = Arc::new(|o: &Obj| Ok(vec![o.v.to_string()]));
    let r = Reflector::with_indexers(lw, key, HashMap::from([("v".to_string(), by_v)]));
    r.sync_once().await.unwrap();
    let names = |v: &str| {
        let mut n: Vec<_> = r
            .store()
            .by_index("v", v)
            .unwrap()
            .into_iter()
            .map(|o| o.name)
            .collect();
        n.sort();
        n
    };
    // a moved from v=1 to v=2; b was deleted.
    assert_eq!(names("1"), Vec::<String>::new());
    assert_eq!(names("2"), vec!["a".to_string()]);
    assert!(r.store().by_index("nope", "1").is_err());
}

// ResourceEventHandlerRegistration.HasSynced (shared_informer.go:645-724):
// synced only once the replayed initial items were processed.
#[tokio::test]
async fn tracked_subscription_syncs_after_replayed_items_are_processed() {
    let lw = Arc::new(MockLw {
        // One event: an empty watch trips the very-short-watch check
        // (reflector.go watchHandler).
        batches: Mutex::new(vec![vec![(
            WatchEvent::Modified(Obj {
                name: "a".into(),
                v: 2,
            }),
            Some("3".into()),
        )]]),
        list_result: (
            vec![
                Obj {
                    name: "a".into(),
                    v: 1,
                },
                Obj {
                    name: "b".into(),
                    v: 1,
                },
            ],
            "2".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw, key));
    // Registered before the list: nothing to replay yet, and not synced.
    let mut early = r.subscribe_tracked();
    assert!(early.items.is_empty());
    assert!(!early.has_synced());

    r.sync_once().await.unwrap();
    // The reflector has listed, but the early registration has not handled the
    // initial list yet: shared_informer.go processorListener.add Start()s each
    // isInInitialList add, run() Finished()es it after OnAdd.
    assert!(!early.has_synced());
    let mut names = vec![];
    while let Ok(ev) = early.initial.try_recv() {
        match ev {
            StoreEvent::Added(o) => names.push(o.name),
            other => panic!("unexpected {other:?}"),
        }
        assert!(!early.has_synced());
        early.processed();
    }
    names.sort();
    assert_eq!(names, ["a", "b"]);
    assert!(early.has_synced());

    // Registered after: two items to replay; synced only once both processed,
    // and nothing is delivered on `initial`.
    let mut late = r.subscribe_tracked();
    assert_eq!(late.items.len(), 2);
    assert!(late.initial.try_recv().is_err());
    assert!(!late.has_synced());
    late.processed();
    assert!(!late.has_synced());
    late.processed();
    assert!(late.has_synced());
}

// A registration made before the first list whose list is empty is synced as
// soon as the reflector is (no notifications to wait for), and an early
// registration does not make plain subscribers see the initial list.
#[tokio::test]
async fn early_tracked_subscription_with_empty_list_syncs_and_plain_subscribers_unaffected() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![(
            WatchEvent::Modified(Obj {
                name: "n".into(),
                v: 1,
            }),
            Some("2".into()),
        )]]),
        list_result: (vec![], "1".into()),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw, key));
    let mut plain = r.subscribe();
    let early = r.subscribe_tracked();
    assert!(!early.has_synced());
    r.sync_once().await.unwrap();
    assert!(early.has_synced());
    // Only the watch event reaches the plain subscriber, as before.
    assert!(matches!(plain.try_recv(), Ok(StoreEvent::Added(_))));
    assert!(plain.try_recv().is_err());
}

// Initial-list adds queued for an early registration are counted at queue
// time: an unprocessed one keeps it unsynced even after later watch events.
#[tokio::test]
async fn early_tracked_subscription_stays_unsynced_until_all_initial_adds_processed() {
    let lw = Arc::new(MockLw {
        batches: Mutex::new(vec![vec![(
            WatchEvent::Modified(Obj {
                name: "a".into(),
                v: 2,
            }),
            Some("3".into()),
        )]]),
        list_result: (
            vec![
                Obj {
                    name: "a".into(),
                    v: 1,
                },
                Obj {
                    name: "b".into(),
                    v: 1,
                },
            ],
            "2".into(),
        ),
        watch_calls: Mutex::new(vec![]),
    });
    let r = Arc::new(Reflector::new(lw, key));
    let mut early = r.subscribe_tracked();
    r.sync_once().await.unwrap();
    assert!(r.has_synced());
    assert!(!early.has_synced());
    assert!(early.initial.try_recv().is_ok());
    early.processed();
    assert!(!early.has_synced());
    assert!(early.initial.try_recv().is_ok());
    early.processed();
    assert!(early.has_synced());
    // The watch event arrived on the live receiver, not on `initial`.
    assert!(early.initial.try_recv().is_err());
    assert!(matches!(
        early.rx.try_recv(),
        Ok(StoreEvent::Modified { .. })
    ));
}

/// `TestListenerResyncPeriods` (shared_informer_test.go): a resync reaches
/// only the handlers whose period is due.
#[tokio::test]
async fn resync_reaches_only_due_handlers() {
    let a = Obj {
        name: "a".into(),
        v: 1,
    };
    let lw = Arc::new(MockLw {
        list_result: (vec![], "1".into()),
        batches: Mutex::new(vec![vec![(WatchEvent::Added(a), Some("2".to_string()))]]),
        watch_calls: Mutex::new(Vec::new()),
    });
    let r = Reflector::new(lw, key).with_resync_period(Duration::from_secs(2));
    let mut default = r.subscribe_with_resync(None);
    let mut slow = r.subscribe_with_resync(Some(Duration::from_secs(10)));
    let mut never = r.subscribe_with_resync(Some(Duration::ZERO));
    let mut plain = r.subscribe_buffered();
    r.sync_once().await.unwrap();
    for rx in [&mut default, &mut slow, &mut never, &mut plain] {
        assert!(matches!(rx.try_recv(), Ok(StoreEvent::Added(_))));
    }

    let start = std::time::Instant::now();
    assert!(r.resync_if_due(start + Duration::from_secs(3)).unwrap());
    assert!(matches!(
        default.try_recv(),
        Ok(StoreEvent::Modified { .. })
    ));
    assert!(slow.try_recv().is_err());
    assert!(never.try_recv().is_err());
    assert!(plain.try_recv().is_err());

    assert!(r.resync_if_due(start + Duration::from_secs(11)).unwrap());
    assert!(matches!(
        default.try_recv(),
        Ok(StoreEvent::Modified { .. })
    ));
    assert!(matches!(slow.try_recv(), Ok(StoreEvent::Modified { .. })));
    assert!(never.try_recv().is_err());

    // A late registration is replayed the store (`TestAddingHandlerAfterInitialSync`).
    let mut late = r.subscribe_with_resync(None);
    assert!(matches!(late.try_recv(), Ok(StoreEvent::Added(_))));
}

/// `RemoveEventHandler`: a dropped registration no longer makes resyncs due.
#[tokio::test]
async fn dropped_resync_handlers_are_removed() {
    let lw = Arc::new(MockLw {
        list_result: (vec![], "1".into()),
        batches: Mutex::new(vec![]),
        watch_calls: Mutex::new(Vec::new()),
    });
    let r = Reflector::new(lw, key).with_resync_period(Duration::from_secs(2));
    let rx = r.subscribe_with_resync(None);
    drop(rx);
    let later = std::time::Instant::now() + Duration::from_secs(3);
    assert!(!r.resync_if_due(later).unwrap());
}

/// `blockDeltas`: a registration made while deltas are processed sees each
/// object added exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn late_registration_gets_no_duplicate_adds() {
    for _ in 0..100 {
        let items: Vec<Obj> = (0..200)
            .map(|i| Obj {
                name: i.to_string(),
                v: 1,
            })
            .collect();
        let lw = Arc::new(MockLw {
            list_result: (items.clone(), "1".into()),
            batches: Mutex::new(vec![vec![(
                WatchEvent::Modified(items[0].clone()),
                Some("2".to_string()),
            )]]),
            watch_calls: Mutex::new(Vec::new()),
        });
        let r = Arc::new(Reflector::new(lw, key).with_processing(Processing::Manual));
        r.sync_once().await.unwrap();
        let consumer = {
            let r = Arc::clone(&r);
            std::thread::spawn(move || r.process_pending())
        };
        let mut rx = r.subscribe_with_resync(None);
        consumer.join().unwrap();
        let mut added = std::collections::HashSet::new();
        while let Ok(event) = rx.try_recv() {
            if let StoreEvent::Added(o) = event {
                assert!(added.insert(o.name), "duplicate add");
            }
        }
        assert_eq!(added.len(), 200);
    }
}

/// Lists the object at the next of `versions`; each watch is one bookmark, after
/// a `Modified` for each of `modified`.
struct Relisting {
    versions: Mutex<Vec<&'static str>>,
    modified: Vec<&'static str>,
}

fn versioned(rv: &str) -> serde_json::Value {
    serde_json::json!({"metadata": {"name": "a", "resourceVersion": rv}})
}

#[async_trait::async_trait]
impl ListWatch<serde_json::Value> for Relisting {
    async fn list(&self) -> anyhow::Result<(Vec<serde_json::Value>, String)> {
        let rv = self.versions.lock().unwrap().remove(0);
        Ok((vec![versioned(rv)], rv.to_string()))
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<serde_json::Value>>> {
        let bookmark = WatchEvent::BookmarkResourceVersion("9".to_string());
        let mut events: Vec<WatchItem<serde_json::Value>> = self
            .modified
            .iter()
            .map(|rv| Ok((WatchEvent::Modified(versioned(rv)), Some(rv.to_string()))))
            .collect();
        events.push(Ok((bookmark, None)));
        Ok(Box::pin(futures::stream::iter(events)))
    }
}

/// `OnUpdate` compares the resourceVersion of every update, not only of a
/// re-list's.
#[tokio::test]
async fn a_watch_update_with_an_unchanged_resource_version_is_a_sync() {
    let lw = Arc::new(Relisting {
        versions: Mutex::new(vec!["1"]),
        modified: vec!["1", "2"],
    });
    let r = Reflector::new(lw, |v: &serde_json::Value| {
        v["metadata"]["name"].to_string()
    });
    let mut buffered = r.subscribe_buffered();
    r.sync_once().await.unwrap();
    assert!(matches!(buffered.try_recv(), Ok(StoreEvent::Added(_))));
    match buffered.try_recv() {
        Ok(StoreEvent::Modified { new, .. }) => assert_eq!(new, versioned("2")),
        other => panic!("expected the changed object, got {other:?}"),
    }
    assert!(buffered.try_recv().is_err());
}

/// `sharedIndexInformer.OnUpdate`: a re-list's unchanged object reaches no
/// handler without a resync period; a changed one does.
#[tokio::test]
async fn relist_of_an_unchanged_object_skips_handlers_without_resync() {
    let lw = Arc::new(Relisting {
        versions: Mutex::new(vec!["1", "1", "2"]),
        modified: vec![],
    });
    let r = Reflector::new(lw, |v: &serde_json::Value| {
        v["metadata"]["name"].to_string()
    });
    let mut buffered = r.subscribe_buffered();
    let mut broadcast = r.subscribe();
    r.sync_once().await.unwrap();
    assert!(matches!(buffered.try_recv(), Ok(StoreEvent::Added(_))));
    while broadcast.try_recv().is_ok() {}

    r.reset_for_relist();
    r.sync_once().await.unwrap();
    assert!(buffered.try_recv().is_err());
    assert!(broadcast.try_recv().is_err());

    r.reset_for_relist();
    r.sync_once().await.unwrap();
    assert!(matches!(
        buffered.try_recv(),
        Ok(StoreEvent::Modified { .. })
    ));
    assert!(matches!(
        broadcast.try_recv(),
        Ok(StoreEvent::Modified { .. })
    ));
}

/// Its first watch fails after 1.5s; later ones stay open and silent.
struct FailingFirstWatch {
    watches: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl ListWatch<serde_json::Value> for FailingFirstWatch {
    async fn list(&self) -> anyhow::Result<(Vec<serde_json::Value>, String)> {
        Ok((vec![versioned("1")], "1".to_string()))
    }
    async fn watch<'a>(
        &'a self,
        _rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<serde_json::Value>>> {
        use std::sync::atomic::Ordering;
        if self.watches.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(Box::pin(futures::stream::pending()));
        }
        Ok(Box::pin(futures::stream::once(async {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            Err(anyhow::anyhow!("watch failed"))
        })))
    }
}

/// `watchWithResync`: the resync timer ends with its `ListAndWatch`, so after a
/// failed watch the period counts from the new list.
#[tokio::test]
async fn a_failed_watch_restarts_the_resync_timer() {
    let lw = Arc::new(FailingFirstWatch {
        watches: Default::default(),
    });
    let r = Arc::new(
        Reflector::new(lw, |v: &serde_json::Value| {
            v["metadata"]["name"].to_string()
        })
        .with_resync_period(Duration::from_secs(2)),
    );
    let mut rx = r.subscribe_with_resync(None);
    let start = std::time::Instant::now();
    let running = tokio::spawn({
        let r = Arc::clone(&r);
        async move { r.run().await }
    });
    assert!(matches!(rx.recv().await, Some(StoreEvent::Added(_))));
    let event = tokio::time::timeout(Duration::from_secs(20), rx.recv()).await;
    assert!(matches!(event, Ok(Some(StoreEvent::Modified { .. }))));
    // 1.5s watch, at least 800ms of backoff, then the whole period.
    assert!(start.elapsed() >= Duration::from_secs(4));
    running.abort();
}
