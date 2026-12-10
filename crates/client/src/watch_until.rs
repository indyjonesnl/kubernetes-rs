//! `UntilWithoutRetry` (client-go tools/watch/until.go:40-95): read events
//! from a watch until each condition succeeds, in order.
//!
//! The Go `watch.Interface` result channel is a tokio mpsc `Receiver`; a
//! closed channel is `ErrWatchClosed`, and the context deadline/cancellation
//! is an optional `timeout` (`wait.ErrorInterrupted`). `Until` /
//! `UntilWithSync` (RetryWatcher / informer based, until.go:104-170) are not
//! ported yet (tracked in #4961).

use crate::api_status::ApiStatusError;
use crate::watch::WatchEvent;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

/// `watch.Interface`: the result channel plus `Stop()`. Go's
/// `UntilWithoutRetry` does `defer watcher.Stop()` (until.go:64), so the
/// watcher is stopped on every exit path. Dropping a `Watcher` runs its stop
/// callback exactly once, which gives [`until_without_retry`] the same
/// guarantee (it owns the watcher). A producer that has to release a stream
/// or task when the consumer is done registers that here via
/// [`Watcher::with_stop`] instead of relying on receiver closure alone.
pub struct Watcher<T> {
    rx: Receiver<WatchItem<T>>,
    stop: Option<Box<dyn FnOnce() + Send>>,
}

impl<T> Watcher<T> {
    /// A watcher with no explicit stop work: only the receiver is dropped.
    pub fn new(rx: Receiver<WatchItem<T>>) -> Self {
        Self { rx, stop: None }
    }

    /// Run `stop` when the watcher is stopped (`watch.Interface.Stop`).
    pub fn with_stop(mut self, stop: impl FnOnce() + Send + 'static) -> Self {
        self.stop = Some(Box::new(stop));
        self
    }

    /// `ResultChan()`.
    pub fn result_chan(&mut self) -> &mut Receiver<WatchItem<T>> {
        &mut self.rx
    }
}

impl<T> Drop for Watcher<T> {
    fn drop(&mut self) {
        // Stop() (idempotent: the callback is taken, so it runs once).
        if let Some(stop) = self.stop.take() {
            stop();
        }
    }
}

/// One `watch.Event`. Go's `watch.Error` event (an `ERROR` envelope carrying a
/// `Status`) is `Err(ApiStatusError)`, as `parse_watch_line` yields it, so a
/// condition sees it exactly as the Go `ConditionFunc` does (until.go:40: the
/// condition, not `UntilWithoutRetry`, interprets event types).
///
/// [`crate::watch::parse_watch_line`] returns an `anyhow::Error` for an `ERROR`
/// envelope; recover the status with `err.downcast::<ApiStatusError>()` (or
/// `downcast_ref`) to build a `WatchItem`.
pub type WatchItem<T> = Result<WatchEvent<T>, ApiStatusError>;

/// Why [`until_without_retry`] stopped without satisfying every condition.
#[derive(Debug)]
pub enum UntilError {
    /// `ErrWatchClosed`: "watch closed before UntilWithoutRetry timeout".
    WatchClosed,
    /// `wait.ErrorInterrupted(nil)`: the deadline passed.
    Interrupted,
    /// A condition returned an error; it terminates the watch. The error is
    /// returned unchanged, as Go does (until.go:60-62, :85-87), so callers can
    /// `downcast_ref` it.
    Condition(anyhow::Error),
}

impl std::fmt::Display for UntilError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UntilError::WatchClosed => f.write_str("watch closed before UntilWithoutRetry timeout"),
            UntilError::Interrupted => f.write_str("timed out waiting for the condition"),
            UntilError::Condition(e) => std::fmt::Display::fmt(e, f),
        }
    }
}

impl std::error::Error for UntilError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            UntilError::Condition(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

/// `ConditionFunc`: `Ok(true)` when satisfied, `Err` to abort.
pub type ConditionFunc<T> = Box<dyn FnMut(&WatchItem<T>) -> anyhow::Result<bool> + Send>;

/// `UntilWithoutRetry`. Returns the last event seen (the event is returned
/// alongside an error too, as in Go) and the outcome. Conditions are
/// satisfied sequentially: the next condition is first checked against the
/// previous event (until.go:56-65).
pub async fn until_without_retry<T>(
    mut watcher: Watcher<T>,
    timeout: Option<Duration>,
    mut conditions: Vec<ConditionFunc<T>>,
) -> (Option<WatchItem<T>>, Result<(), UntilError>) {
    // `defer watcher.Stop()`: `watcher` is owned and dropped on every return.
    let rx = watcher.result_chan();
    let deadline = timeout.map(|t| tokio::time::Instant::now() + t);
    let mut last: Option<WatchItem<T>> = None;
    for condition in conditions.iter_mut() {
        // Check the next condition against the previous event first.
        if let Some(ev) = &last {
            match condition(ev) {
                Err(e) => return (last, Err(UntilError::Condition(e))),
                Ok(true) => continue,
                Ok(false) => {}
            }
        }
        loop {
            let next = match deadline {
                Some(d) => match tokio::time::timeout_at(d, rx.recv()).await {
                    Ok(v) => v,
                    Err(_) => return (last, Err(UntilError::Interrupted)),
                },
                None => rx.recv().await,
            };
            let Some(event) = next else {
                return (last, Err(UntilError::WatchClosed));
            };
            let res = condition(&event);
            last = Some(event);
            match res {
                Err(e) => return (last, Err(UntilError::Condition(e))),
                Ok(true) => break,
                Ok(false) => {}
            }
        }
    }
    (last, Ok(()))
}
