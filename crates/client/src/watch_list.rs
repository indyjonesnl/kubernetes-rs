//! Client side of the WatchList ("streaming list") protocol: decode the
//! initial-events stream into a list snapshot.
//!
//! Ported from `staging/src/k8s.io/client-go/tools/cache/reflector.go`:
//! `watchList` (:712, the request options `AllowWatchBookmarks`,
//! `SendInitialEvents=true`, `ResourceVersionMatch=NotOlderThan`),
//! `handleListWatch` (:827) and `handleAnyWatch` (:876, store updates, the
//! `watch.Bookmark` arm at :960-966 that ends the initial events on the
//! `metav1.InitialEventsAnnotationKey` annotation, and the very-short-watch
//! error at the end). The event application mirrors the temporary store
//! `watchList` fills before it replaces the real store.
//!
//! This module is the decoder only; the reflector does not call it yet.

use crate::watch::WatchEvent;
use anyhow::{bail, Result};
use futures::{Stream, StreamExt};
use serde_json::Value;

/// `metav1.InitialEventsAnnotationKey` (apimachinery/pkg/apis/meta/v1/types.go:441).
pub const INITIAL_EVENTS_ANNOTATION_KEY: &str = "k8s.io/initial-events-end";

/// Query for a watch-list request (`reflector.go:758-764`). The resourceVersion
/// (`lastKnownRV`) is passed separately to `watch_stream`.
pub fn watch_list_query(timeout_seconds: u64) -> String {
    format!(
        "allowWatchBookmarks=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan&timeoutSeconds={timeout_seconds}"
    )
}

/// `DeletionHandlingMetaNamespaceKeyFunc` for a raw object: `ns/name` or `name`.
fn object_key(obj: &Value) -> Option<String> {
    let meta = obj.get("metadata")?;
    let name = meta.get("name")?.as_str()?;
    match meta.get("namespace").and_then(Value::as_str) {
        Some(ns) if !ns.is_empty() => Some(format!("{ns}/{name}")),
        _ => Some(name.to_string()),
    }
}

fn resource_version(obj: &Value) -> Option<&str> {
    obj.get("metadata")?.get("resourceVersion")?.as_str()
}

/// `meta.GetAnnotations()[metav1.InitialEventsAnnotationKey] == "true"`.
pub fn is_initial_events_end(bookmark: &Value) -> bool {
    bookmark
        .get("metadata")
        .and_then(|m| m.get("annotations"))
        .and_then(|a| a.get(INITIAL_EVENTS_ANNOTATION_KEY))
        .and_then(Value::as_str)
        == Some("true")
}

/// Accumulates the initial-events stream (the `temporaryStore` of `watchList`).
#[derive(Debug, Default)]
pub struct InitialEventsCollector {
    /// Insertion-ordered `(key, object)`; a re-sent key replaces in place.
    items: Vec<(String, Value)>,
    last_rv: Option<String>,
    complete: bool,
}

impl InitialEventsCollector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply one event (`handleAnyWatch` switch). Returns `true` once the
    /// end-of-initial-events bookmark was seen; later events are ignored, the
    /// caller stops reading there (`exitOnWatchListBookmarkReceived`).
    pub fn apply(&mut self, event: WatchEvent<Value>) -> bool {
        if self.complete {
            return true;
        }
        let (obj, bookmark) = match event {
            WatchEvent::Added(o) | WatchEvent::Modified(o) => {
                // Objects that cannot be keyed are dropped like upstream's
                // "Unable to understand watch event" (the loop continues).
                let Some(key) = object_key(&o) else {
                    return false;
                };
                self.last_rv = resource_version(&o).map(str::to_string);
                match self.items.iter_mut().find(|(k, _)| *k == key) {
                    Some(slot) => slot.1 = o,
                    None => self.items.push((key, o)),
                }
                return false;
            }
            WatchEvent::Deleted(o) => {
                if let Some(key) = object_key(&o) {
                    self.items.retain(|(k, _)| *k != key);
                }
                self.last_rv = resource_version(&o).map(str::to_string);
                return false;
            }
            WatchEvent::Bookmark(o) => {
                let end = is_initial_events_end(&o);
                (o, end)
            }
        };
        // `setLastSyncResourceVersion(resourceVersion)` runs for bookmarks too.
        if let Some(rv) = resource_version(&obj) {
            self.last_rv = Some(rv.to_string());
        }
        self.complete = bookmark;
        bookmark
    }

    pub fn is_complete(&self) -> bool {
        self.complete
    }

    /// The snapshot and its resourceVersion, once the stream was complete.
    pub fn finish(self) -> Result<(Vec<Value>, String)> {
        if !self.complete {
            bail!("watch-list stream ended before the initial-events-end bookmark");
        }
        let rv = self.last_rv.unwrap_or_default();
        Ok((self.items.into_iter().map(|(_, v)| v).collect(), rv))
    }
}

/// Read events until the end bookmark and return the snapshot
/// (`handleListWatch` + the `watchList` epilogue). The stream ending first is
/// an error, as `watchList` returns an error when the bookmark was not received.
pub async fn collect_initial_events<S>(stream: S) -> Result<(Vec<Value>, String)>
where
    S: Stream<Item = Result<WatchEvent<Value>>>,
{
    futures::pin_mut!(stream);
    let mut c = InitialEventsCollector::new();
    while let Some(ev) = stream.next().await {
        if c.apply(ev?) {
            break;
        }
    }
    c.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pod(ns: &str, name: &str, rv: &str) -> Value {
        json!({"metadata":{"namespace":ns,"name":name,"resourceVersion":rv}})
    }
    fn end(rv: &str) -> Value {
        json!({"metadata":{"resourceVersion":rv,"annotations":{INITIAL_EVENTS_ANNOTATION_KEY:"true"}}})
    }

    #[tokio::test]
    async fn collects_until_end_bookmark() {
        let evs = vec![
            Ok(WatchEvent::Added(pod("a", "p1", "5"))),
            Ok(WatchEvent::Added(pod("a", "p2", "6"))),
            Ok(WatchEvent::Bookmark(end("9"))),
            // Anything after the end bookmark is not read.
            Ok(WatchEvent::Added(pod("a", "late", "10"))),
        ];
        let (items, rv) = collect_initial_events(futures::stream::iter(evs))
            .await
            .unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(rv, "9");
    }

    #[tokio::test]
    async fn stream_end_without_bookmark_is_an_error() {
        let evs = vec![Ok(WatchEvent::Added(pod("a", "p1", "5")))];
        assert!(collect_initial_events(futures::stream::iter(evs))
            .await
            .is_err());
    }

    #[test]
    fn plain_bookmark_only_advances_rv() {
        let mut c = InitialEventsCollector::new();
        let plain = json!({"metadata":{"resourceVersion":"7"}});
        assert!(!c.apply(WatchEvent::Bookmark(plain)));
        assert!(!c.is_complete());
        assert!(c.apply(WatchEvent::Bookmark(end("8"))));
        let (items, rv) = c.finish().unwrap();
        assert!(items.is_empty());
        assert_eq!(rv, "8");
    }

    #[test]
    fn modified_replaces_and_deleted_removes() {
        let mut c = InitialEventsCollector::new();
        c.apply(WatchEvent::Added(pod("a", "p1", "1")));
        c.apply(WatchEvent::Added(pod("a", "p2", "2")));
        c.apply(WatchEvent::Modified(pod("a", "p1", "3")));
        c.apply(WatchEvent::Deleted(pod("a", "p2", "4")));
        c.apply(WatchEvent::Bookmark(end("4")));
        let (items, _) = c.finish().unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["metadata"]["resourceVersion"], "3");
    }

    #[test]
    fn annotation_must_be_true() {
        let v = json!({"metadata":{"annotations":{INITIAL_EVENTS_ANNOTATION_KEY:"false"}}});
        assert!(!is_initial_events_end(&v));
        assert!(is_initial_events_end(&end("1")));
    }

    #[test]
    fn query_matches_upstream_options() {
        let q = watch_list_query(300);
        assert!(q.contains("sendInitialEvents=true"));
        assert!(q.contains("resourceVersionMatch=NotOlderThan"));
        assert!(q.contains("allowWatchBookmarks=true"));
    }
}
