//! Differential test of the reflector against real client-go
//! (`conformance/oracle/watch/oracle.go`): Reflector -> DeltaFIFO ->
//! processDeltas, driven by a scripted ListerWatcher. A case is a queue of
//! list responses and watch sessions; the reflector's `run` loop is driven
//! (virtual time) until the script is exhausted. Compared per case: the
//! informer event log, the final store, `LastSyncResourceVersion` and every
//! List/Watch call the reflector made. The consumer is gated like the Go
//! oracle's (`"consumer"`: fast or lagging; see ORACLE.md), so both sides are
//! deterministic.
//!
//! `ORACLE_DUMP=<path>` writes every mismatch (with `known-divergences.json`
//! blanked) instead of failing.

use futures::stream::{self, BoxStream, StreamExt};
use kubernetes_rs_client::api_status::from_status_object;
use kubernetes_rs_client::informer_queue::QueueKind;
use kubernetes_rs_client::reflector::{ListWatch, Processing, Reflector, StoreEvent, WatchItem};
use kubernetes_rs_client::watch::WatchEvent;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
struct Obj {
    name: String,
    rv: String,
    v: i64,
}

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/oracle/watch")
}

fn read(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(dir().join(name)).unwrap()).unwrap()
}

/// The `metav1.Status` the oracle's `statusErr(kind)` builds.
fn status_err(kind: &str) -> anyhow::Error {
    let (code, reason, causes) = match kind {
        "expired" => (410, "Expired", json!([])),
        "gone" => (410, "Gone", json!([])),
        "toolarge" => (
            504,
            "Timeout",
            json!([{"reason": "ResourceVersionTooLarge"}]),
        ),
        "internal" => (500, "InternalError", json!([])),
        "429" => (429, "TooManyRequests", json!([])),
        _ => (400, "BadRequest", json!([])),
    };
    let st = json!({"kind": "Status", "apiVersion": "v1", "status": "Failure",
        "code": code, "reason": reason, "message": kind,
        "details": {"causes": causes, "retryAfterSeconds": 1}});
    anyhow::Error::from(from_status_object(&st).unwrap())
}

struct Script {
    lists: Vec<Value>,
    watches: Vec<Value>,
    calls: Vec<Value>,
}

struct Mock {
    s: Mutex<Script>,
    done: Arc<Notify>,
}

fn obj(v: &Value) -> Obj {
    serde_json::from_value(json!({"name": v["name"], "rv": v["rv"], "v": v["v"]})).unwrap()
}

#[async_trait::async_trait]
impl ListWatch<Obj> for Mock {
    async fn list(&self) -> anyhow::Result<(Vec<Obj>, String)> {
        unreachable!("the reflector lists through list_from")
    }

    async fn list_from(
        &self,
        rv: &str,
        page_size: Option<i64>,
    ) -> anyhow::Result<(Vec<Obj>, String, bool)> {
        // The pager's default page size is 500; `Some(0)` is "no paging".
        let limit = page_size.unwrap_or(500);
        let st = {
            let mut s = self.s.lock().unwrap();
            s.calls
                .push(json!({"op": "list", "rv": rv, "limit": limit}));
            if s.lists.is_empty() {
                None
            } else {
                Some(s.lists.remove(0))
            }
        };
        let Some(st) = st else {
            self.done.notify_one();
            futures::future::pending::<()>().await;
            unreachable!()
        };
        if let Some(k) = st["error"].as_str() {
            return Err(status_err(k));
        }
        let items: Vec<Obj> = st["items"].as_array().unwrap().iter().map(obj).collect();
        let paginated = st["paginated"].as_bool().unwrap_or(false) && limit > 0 && items.len() > 1;
        if paginated {
            // The pager fetches the rest with a continue token.
            self.s
                .lock()
                .unwrap()
                .calls
                .push(json!({"op": "list", "rv": "", "limit": limit, "continue": "c1"}));
        }
        Ok((items, st["rv"].as_str().unwrap().to_string(), paginated))
    }

    async fn watch<'a>(
        &'a self,
        rv: Option<String>,
    ) -> anyhow::Result<BoxStream<'a, WatchItem<Obj>>> {
        let st = {
            let mut s = self.s.lock().unwrap();
            s.calls
                .push(json!({"op": "watch", "rv": rv.clone().unwrap_or_default(),
                "bookmarks": true}));
            if s.watches.is_empty() {
                None
            } else {
                Some(s.watches.remove(0))
            }
        };
        let Some(st) = st else {
            self.done.notify_one();
            futures::future::pending::<()>().await;
            unreachable!()
        };
        if let Some(k) = st["error"].as_str() {
            return Err(status_err(k));
        }
        let events = st["events"].as_array().unwrap().clone();
        let ends_in_error = events.last().is_some_and(|e| e["type"] == "ERROR");
        let hang = st["end"] == "hang" && !ends_in_error;
        let mut items: Vec<WatchItem<Obj>> = Vec::new();
        for e in &events {
            let t = e["type"].as_str().unwrap();
            if t == "ERROR" {
                items.push(Err(status_err(e["err"].as_str().unwrap())));
                continue;
            }
            let o = obj(e);
            let rv = Some(o.rv.clone());
            let ev = match t {
                "ADDED" => WatchEvent::Added(o),
                "MODIFIED" => WatchEvent::Modified(o),
                "DELETED" => WatchEvent::Deleted(o),
                _ => WatchEvent::Bookmark(o),
            };
            items.push(Ok((ev, rv)));
        }
        let done = self.done.clone();
        let head = stream::iter(items);
        if hang {
            Ok(head
                .chain(stream::once(async move {
                    done.notify_one();
                    futures::future::pending::<WatchItem<Obj>>().await
                }))
                .boxed())
        } else {
            Ok(head.boxed())
        }
    }
}

fn hev(t: &str, name: &str, rv: &str) -> Value {
    json!({"t": t, "name": name, "rv": rv})
}

/// `normalise` of oracle.go: runs of final-state-unknown deletes sorted by name.
fn normalise(ev: &mut [Value]) {
    let unk = |e: &Value| e["t"] == "delete" && e["finalStateUnknown"] == true;
    let mut i = 0;
    while i < ev.len() {
        if !unk(&ev[i]) {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < ev.len() && unk(&ev[j]) {
            j += 1;
        }
        ev[i..j].sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        i = j;
    }
}

fn convert(e: StoreEvent<Obj>) -> Value {
    match e {
        StoreEvent::Added(o) => hev("add", &o.name, &o.rv),
        StoreEvent::Modified { new: o, .. } => hev("update", &o.name, &o.rv),
        StoreEvent::Deleted(o) => hev("delete", &o.name, &o.rv),
        StoreEvent::DeletedFinalStateUnknown { key, obj } => {
            let mut v = hev("delete", &key, obj.as_ref().map_or("", |o| o.rv.as_str()));
            v["finalStateUnknown"] = json!(true);
            v
        }
    }
}

/// The Rust side of one case: `{events, store, lastSyncRv, calls}`.
async fn rust(c: &Value, queue: QueueKind, batch: bool) -> Value {
    let done = Arc::new(Notify::new());
    let mock = Arc::new(Mock {
        s: Mutex::new(Script {
            lists: c["lists"].as_array().unwrap().clone(),
            watches: c["watches"].as_array().unwrap().clone(),
            calls: vec![],
        }),
        done: done.clone(),
    });
    // The consumer is gated exactly as the Go oracle gates Pop
    // (oracle.go gatedStore): "fast" (default) processes after every queue
    // write, "lagging" only once the script is over.
    let lagging = c["consumer"] == "lagging";
    let r = Arc::new(
        Reflector::new(mock.clone(), |o: &Obj| o.name.clone())
            .announcing_initial_list()
            .with_queue(queue)
            .with_batch_process(batch)
            .with_processing(if lagging {
                Processing::Manual
            } else {
                Processing::Inline
            }),
    );
    let mut rx = r.subscribe();
    let r2 = r.clone();
    let h = tokio::spawn(async move { r2.run().await });
    done.notified().await;
    // Let the reflector settle on its pending future.
    tokio::task::yield_now().await;
    h.abort();
    // The script is over; a lagging consumer runs now.
    r.process_pending();
    let mut events = Vec::new();
    while let Ok(e) = rx.try_recv() {
        events.push(convert(e));
    }
    normalise(&mut events);
    let mut store: Vec<Value> = r
        .store()
        .items()
        .into_iter()
        .map(|o| json!({"name": o.name, "rv": o.rv, "v": o.v}))
        .collect();
    store.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let calls = mock.s.lock().unwrap().calls.clone();
    json!({"events": events, "store": store,
        "lastSyncRv": r.last_sync_resource_version(), "calls": calls})
}

/// Drop `Go`'s zero-value omitted fields so both sides compare alike.
fn canon_calls(v: &Value) -> Value {
    Value::Array(
        v.as_array()
            .unwrap()
            .iter()
            .map(|c| {
                let mut c = c.clone();
                let m = c.as_object_mut().unwrap();
                for k in ["limit", "continue", "bookmarks"] {
                    if matches!(m.get(k), Some(Value::Number(n)) if n.as_i64() == Some(0))
                        || matches!(m.get(k), Some(Value::Bool(false)))
                        || matches!(m.get(k), Some(Value::String(s)) if s.is_empty())
                    {
                        m.remove(k);
                    }
                }
                c
            })
            .collect(),
    )
}

/// Events are compared per key (stable sort by name). client-go's DeltaFIFO
/// coalesces the queue per key and the handler pops lazily, so the order
/// *across* keys is pop timing, not behaviour; the order within a key is.
fn canon_events(v: &Value) -> Value {
    let mut list = v.as_array().cloned().unwrap_or_default();
    list.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Value::Array(
        list.iter()
            .map(|e| {
                let mut e = e.clone();
                let m = e.as_object_mut().unwrap();
                // The Rust events carry the new object only.
                m.remove("oldRv");
                if m.get("rv").is_some_and(|r| r == "") {
                    m.remove("rv");
                }
                if m.get("finalStateUnknown") == Some(&json!(false)) {
                    m.remove("finalStateUnknown");
                }
                e
            })
            .collect(),
    )
}

#[tokio::test(start_paused = true)]
async fn reflector_matches_client_go() {
    let cases = read("cases.json");
    let expected = read("expected.json");
    let known = read("known-divergences.json");
    let known = known.as_object().cloned().unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    let mut failures = Vec::new();
    // The Go oracle runs every case once per queue, in this order.
    let queues = [("real", QueueKind::Real), ("delta", QueueKind::Delta)];
    let runs: Vec<_> = cases
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|c| queues.iter().map(move |q| (c, q)))
        .collect();
    assert_eq!(runs.len(), expected.as_array().unwrap().len());
    // A RealFIFO consumer without batch processing (InOrderInformersBatchProcess
    // off: Pop + processDeltas) must also match the "real" expectation:
    // batching only changes how a unique-key run is applied, not what it does.
    let mut variants = Vec::new();
    for ((c, (qname, kind)), x) in runs.into_iter().zip(expected.as_array().unwrap()) {
        variants.push((c, x, *qname, *kind, true));
        if *kind == QueueKind::Real {
            variants.push((c, x, "real-pop", *kind, false));
        }
    }
    for (c, x, qname, kind, batch) in variants {
        let id = format!("{}@{qname}", c["id"].as_str().unwrap());
        assert_eq!(x["id"], c["id"]);
        assert_eq!(x["queue"], if qname == "real-pop" { "real" } else { qname });
        let got = rust(c, kind, batch).await;
        let parts: [(&str, Value, Value); 4] = [
            (
                "events",
                canon_events(&x["events"]),
                canon_events(&got["events"]),
            ),
            ("store", x["store"].clone(), got["store"].clone()),
            (
                "lastSyncRv",
                x["lastSyncRv"].clone(),
                got["lastSyncRv"].clone(),
            ),
            (
                "calls",
                canon_calls(&x["calls"]),
                canon_calls(&got["calls"]),
            ),
        ];
        for (part, u, rv) in parts {
            let u = if part == "store" && u.is_null() {
                json!([])
            } else {
                u
            };
            if u == rv {
                continue;
            }
            let key = format!("{id}#{part}");
            if let Some(k) = known.get(&key) {
                assert_eq!(&rv, &k["rust"], "known divergence {key} changed");
                seen.insert(key);
            } else {
                failures.push(json!({"id": key, "upstream": u, "rust": rv}));
            }
        }
    }
    for k in known.keys() {
        assert!(seen.contains(k), "stale known divergence: {k}");
    }
    if let Ok(p) = std::env::var("ORACLE_DUMP") {
        std::fs::write(p, serde_json::to_string_pretty(&failures).unwrap()).unwrap();
        return;
    }
    assert!(
        failures.is_empty(),
        "{} divergences; first: {}",
        failures.len(),
        serde_json::to_string_pretty(&failures[0]).unwrap()
    );
}
