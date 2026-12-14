//! WatchList: fetch the initial state through a streaming watch
//! (`sendInitialEvents=true`) instead of a LIST.
//!
//! Port of `Reflector.watchList` and `handleListWatch`
//! (`staging/src/k8s.io/client-go/tools/cache/reflector.go:712-830, 905-990`).
//! The request options are those of reflector.go:760-767; the initial state
//! ends at the bookmark carrying the `k8s.io/initial-events-end: "true"`
//! annotation (`metav1.InitialEventsAnnotationKey`, apimachinery
//! meta/v1/types.go:441).
//!
//! Slice 1: the stream collector. Not yet wired into [`crate::reflector`]
//! (the `WatchListClient` feature gate, fallback to LIST on unsupported
//! servers, and the backoff/relist handling of `isErrorRetriableWithSideEffectsFn`).

use std::collections::BTreeMap;
use std::pin::Pin;

use anyhow::Result;
use futures::{Stream, StreamExt};
use serde_json::Value;

use crate::http::ApiClient;
use crate::watch::{watch_stream, WatchEvent};

/// `metav1.InitialEventsAnnotationKey`.
pub const INITIAL_EVENTS_ANNOTATION_KEY: &str = "k8s.io/initial-events-end";

/// The query of one watch-list request (`ListOptions` of reflector.go:760-767):
/// `AllowWatchBookmarks`, `SendInitialEvents=true`,
/// `ResourceVersionMatch=NotOlderThan`, `TimeoutSeconds`, and the last known
/// resourceVersion when there is one (`rewatchResourceVersion`). The watch
/// flag and resourceVersion are appended by [`watch_stream`].
pub fn watch_list_query(timeout_seconds: u64) -> String {
    format!(
        "allowWatchBookmarks=true&resourceVersionMatch=NotOlderThan&sendInitialEvents=true&timeoutSeconds={timeout_seconds}"
    )
}

/// `meta.GetAnnotations()[InitialEventsAnnotationKey] == "true"`.
pub fn is_initial_events_end(bookmark: &Value) -> bool {
    bookmark
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(INITIAL_EVENTS_ANNOTATION_KEY))
        .and_then(|v| v.as_str())
        == Some("true")
}

/// The initial state plus the still-open watch for subsequent events.
pub struct WatchListResult {
    /// The objects of the initial state, ordered by `namespace/name`.
    pub items: Vec<Value>,
    /// `setLastSyncResourceVersion`: the rv of the last event seen, i.e. of the
    /// end-of-initial-events bookmark.
    pub resource_version: String,
    /// The remaining events (the reflector "reuses the current watch").
    pub stream: Pin<Box<dyn Stream<Item = Result<WatchEvent<Value>>> + Send>>,
}

fn key(o: &Value) -> String {
    let ns = o
        .pointer("/metadata/namespace")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let name = o
        .pointer("/metadata/name")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    format!("{ns}/{name}")
}

/// Stream `path` with watch-list semantics and collect events into a store
/// until the initial-events-end bookmark (`handleListWatch` with
/// `exitOnWatchListBookmarkReceived`). A stream that ends first is an error:
/// upstream retries it from a clean state (reflector.go:803-811).
pub async fn watch_list(
    client: &ApiClient,
    path: &str,
    last_known_rv: Option<&str>,
    timeout_seconds: u64,
) -> Result<WatchListResult> {
    let sep = if path.contains('?') { '&' } else { '?' };
    let full = format!("{path}{sep}{}", watch_list_query(timeout_seconds));
    let mut stream = Box::pin(watch_stream::<Value>(client, &full, last_known_rv).await?);
    let mut store: BTreeMap<String, Value> = BTreeMap::new();
    let mut last_rv = String::new();
    while let Some(ev) = stream.next().await {
        let ev = ev?;
        match &ev {
            WatchEvent::BookmarkResourceVersion(rv) => {
                // rv-only bookmark: no annotations, so never the end marker.
                last_rv = rv.clone();
                continue;
            }
            WatchEvent::Added(o)
            | WatchEvent::Modified(o)
            | WatchEvent::Deleted(o)
            | WatchEvent::Bookmark(o) => {
                if let Some(rv) = o
                    .pointer("/metadata/resourceVersion")
                    .and_then(|v| v.as_str())
                {
                    last_rv = rv.to_string();
                }
            }
        }
        match &ev {
            WatchEvent::Added(o) | WatchEvent::Modified(o) => {
                store.insert(key(o), o.clone());
            }
            WatchEvent::Deleted(o) => {
                store.remove(&key(o));
            }
            WatchEvent::Bookmark(o) => {
                if is_initial_events_end(o) {
                    return Ok(WatchListResult {
                        items: store.into_values().collect(),
                        resource_version: last_rv,
                        stream: Box::pin(stream),
                    });
                }
            }
            WatchEvent::BookmarkResourceVersion(_) => {}
        }
    }
    anyhow::bail!("watch closed before the initial-events-end bookmark was received")
}
