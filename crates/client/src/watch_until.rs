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

/// One `watch.Event`. Go's `watch.Error` event (an `ERROR` envelope carrying a
/// `Status`) is `Err(ApiStatusError)`, as `parse_watch_line` yields it, so a
/// condition sees it exactly as the Go `ConditionFunc` does (until.go:40: the
/// condition, not `UntilWithoutRetry`, interprets event types).
pub type WatchItem<T> = Result<WatchEvent<T>, ApiStatusError>;

/// Why [`until_without_retry`] stopped without satisfying every condition.
#[derive(Debug, PartialEq, Eq)]
pub enum UntilError {
    /// `ErrWatchClosed`: "watch closed before UntilWithoutRetry timeout".
    WatchClosed,
    /// `wait.ErrorInterrupted(nil)`: the deadline passed.
    Interrupted,
    /// A condition returned an error; it terminates the watch.
    Condition(String),
}

impl std::fmt::Display for UntilError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UntilError::WatchClosed => f.write_str("watch closed before UntilWithoutRetry timeout"),
            UntilError::Interrupted => f.write_str("timed out waiting for the condition"),
            UntilError::Condition(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for UntilError {}

/// `ConditionFunc`: `Ok(true)` when satisfied, `Err` to abort.
pub type ConditionFunc<T> = Box<dyn FnMut(&WatchItem<T>) -> Result<bool, String> + Send>;

/// `UntilWithoutRetry`. Returns the last event seen (the event is returned
/// alongside an error too, as in Go) and the outcome. Conditions are
/// satisfied sequentially: the next condition is first checked against the
/// previous event (until.go:56-65).
pub async fn until_without_retry<T: Clone>(
    mut rx: Receiver<WatchItem<T>>,
    timeout: Option<Duration>,
    mut conditions: Vec<ConditionFunc<T>>,
) -> (Option<WatchItem<T>>, Result<(), UntilError>) {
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
