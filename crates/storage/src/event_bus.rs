//! In-process broadcast of `WatchEvent`s — the fast path that replaces a
//! per-consumer backend watch round-trip in the all-in-one binary (#1039).
//! Only correct when one process is the sole writer (all-in-one); multi-process
//! deployments must keep using the native backend watch.
//!
//! Tradeoff: the bus has no resourceVersion-resume equivalent to
//! `watch_from_revision`. On lag (or any stream error) a consumer must relist
//! and re-subscribe, leaving a small gap window that level-driven controllers
//! close on their next resync tick. This matches the pre-existing
//! `MemoryStorage` broadcast semantics; external HTTP watch clients, which need
//! RV-resumable replay, are served from the native feed via
//! `StorageBackend::watch_backend` instead.

use crate::{WatchEvent, WatchStream};
use kubernetes_rs_common::Error;
use tokio::sync::broadcast;

/// Default broadcast capacity, matching the historical `MemoryStorage` value.
pub const DEFAULT_CAPACITY: usize = 1000;

/// What travels on the bus: an event, or notice that the event for `key` could
/// not be produced.
#[derive(Clone)]
enum BusItem {
    Event(WatchEvent),
    Failed { key: String, message: String },
}

/// In-process fan-out of `WatchEvent`s. Cloneable; all clones share one channel.
#[derive(Clone)]
pub struct EventBus {
    tx: broadcast::Sender<BusItem>,
}

impl EventBus {
    /// Create a bus with the given ring capacity.
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx }
    }

    /// Publish an event. Ignores the "no current subscribers" send error.
    pub fn publish(&self, event: WatchEvent) {
        let _ = self.tx.send(BusItem::Event(event));
    }

    /// Report that the event for `key` could not be produced (e.g. its stored
    /// value cannot be decoded). Every subscriber whose prefix covers `key` gets
    /// an `Err` and its stream ends, so it relists and resubscribes instead of
    /// keeping stale state. This is upstream's behaviour for a watch event that
    /// fails to transform: `prepareObjs` returns the error and
    /// `serialProcessEvents` `sendError`s it and stops (`etcd3/watcher.go`).
    pub fn publish_failure(&self, key: &str, message: String) {
        let _ = self.tx.send(BusItem::Failed {
            key: key.to_string(),
            message,
        });
    }

    /// Subscribe to events whose key starts with `prefix`. On broadcast lag the
    /// stream yields `Err` so the consumer relists (consumers already reconnect
    /// + resync on a watch error) rather than silently missing events.
    pub fn subscribe(&self, prefix: &str) -> WatchStream {
        let mut rx = self.tx.subscribe();
        let prefix = prefix.to_string();
        let stream = async_stream::stream! {
            loop {
                match rx.recv().await {
                    Ok(BusItem::Event(event)) => {
                        let key = match &event {
                            WatchEvent::Added(k, _)
                            | WatchEvent::Modified(k, _)
                            | WatchEvent::Deleted(k, _) => k,
                        };
                        if key.starts_with(&prefix) {
                            yield Ok(event);
                        }
                    }
                    Ok(BusItem::Failed { key, message }) => {
                        if key.starts_with(&prefix) {
                            yield Err(Error::Storage(message));
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        yield Err(Error::Storage(format!(
                            "watch event bus lagged by {n} events; relist required"
                        )));
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        };
        Box::pin(stream)
    }
}
