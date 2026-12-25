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
//! [`crate::reflector::Reflector`] drives this: gate, retry and LIST fallback.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Result;
use futures::stream::BoxStream;
use futures::StreamExt;
use serde_json::Value;

use crate::watch::WatchEvent;

/// `metav1.InitialEventsAnnotationKey`.
pub const INITIAL_EVENTS_ANNOTATION_KEY: &str = "k8s.io/initial-events-end";

/// The query of one watch-list request (`ListOptions` of reflector.go:760-767):
/// `AllowWatchBookmarks`, `SendInitialEvents=true`,
/// `ResourceVersionMatch=NotOlderThan`, `TimeoutSeconds`, and the last known
/// resourceVersion when there is one (`rewatchResourceVersion`). The watch
/// flag and resourceVersion are appended by `watch_stream`.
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

/// One item of a watch-list stream: a [`WatchItem`] and whether it is the
/// bookmark that ends the initial events.
pub type WatchListItem<T> = Result<(WatchEvent<T>, Option<String>, bool)>;

/// Collect the initial state of a watch-list stream into a temporary store
/// until the initial-events-end bookmark (`handleListWatch` with
/// `exitOnWatchListBookmarkReceived`). Returns the objects and the bookmark's
/// resourceVersion, leaving `stream` open for the events that follow.
/// `Ok(None)`: the stream ended first, so the caller starts again from a clean
/// state (reflector.go:803-811).
pub async fn handle_list_watch<T: Send>(
    stream: &mut BoxStream<'_, WatchListItem<T>>,
    key_fn: &(dyn Fn(&T) -> String + Send + Sync),
) -> Result<Option<(Vec<T>, String)>> {
    let start = tokio::time::Instant::now();
    let mut store: BTreeMap<String, T> = BTreeMap::new();
    let mut last_rv = String::new();
    let mut events = 0usize;
    while let Some(item) = stream.next().await {
        let (event, rv, initial_events_end) = item?;
        match event {
            WatchEvent::Added(o) | WatchEvent::Modified(o) => {
                store.insert(key_fn(&o), o);
            }
            WatchEvent::Deleted(o) => {
                store.remove(&key_fn(&o));
            }
            WatchEvent::Bookmark(_) | WatchEvent::BookmarkResourceVersion(_) => {}
        }
        if let Some(rv) = rv {
            last_rv = rv;
        }
        events += 1;
        if initial_events_end {
            return Ok(Some((store.into_values().collect(), last_rv)));
        }
    }
    // `VeryShortWatchError` (reflector.go:987-990).
    if events == 0 && start.elapsed() < Duration::from_secs(1) {
        anyhow::bail!("very short watch: unexpectedly closed watch without receiving any events");
    }
    Ok(None)
}
