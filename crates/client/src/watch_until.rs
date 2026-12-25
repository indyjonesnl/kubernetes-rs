//! `UntilWithoutRetry` (client-go tools/watch/until.go:40-95): read events
//! from a watch until each condition succeeds, in order.
//!
//! The Go `watch.Interface` result channel is a tokio mpsc `Receiver`; a
//! closed channel is `ErrWatchClosed`, and the context
//! (deadline and/or cancellation, `wait.ErrorInterrupted`) is [`Context`].
//! [`until_with_sync`] is `UntilWithSync` (until.go:133-170) over a
//! [`Reflector`]. `Until` (RetryWatcher based, until.go:104-118) is not ported
//! yet (tracked in #4961).

use crate::api_status::ApiStatusError;
use crate::reflector::{ListWatch, Reflector, Store, StoreEvent};
use crate::watch::WatchEvent;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;

/// `watch.Interface`: the result channel plus `Stop()`. Go's
/// `UntilWithoutRetry` does `defer watcher.Stop()` (until.go:64), so the
/// watcher is stopped on every exit path. Dropping a `Watcher` runs its stop
/// callback exactly once, which gives [`until_without_retry`] the same
/// guarantee (it owns the watcher). `Stop()` is part of `watch.Interface`, so
/// the callback is required: whoever builds the watcher states how its
/// producer task and underlying stream are cancelled, rather than relying on
/// receiver closure alone.
pub struct Watcher<T> {
    rx: Receiver<WatchItem<T>>,
    stop: Option<Box<dyn FnOnce() + Send>>,
}

impl<T> Watcher<T> {
    /// `rx` is `ResultChan()`; `stop` is `Stop()`, run once when the watcher
    /// is dropped. `Drop::drop` runs before the struct's fields are dropped,
    /// so the receiver is still alive while `stop` runs, as in Go where
    /// `Stop()` precedes the channel closing.
    pub fn new(rx: Receiver<WatchItem<T>>, stop: impl FnOnce() + Send + 'static) -> Self {
        Self {
            rx,
            stop: Some(Box::new(stop)),
        }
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

/// The `context.Context` of `UntilWithoutRetry`: an optional deadline
/// (`context.WithTimeout`) and an optional `Done()` signal (caller
/// cancellation). Either one interrupts the wait (until.go:77-79,
/// `wait.ErrorInterrupted(nil)`). `Context::background()` never ends.
///
/// `Done()` is any future that resolves on cancellation, so a caller can pass
/// a cancellation token's own future (e.g. `token.cancelled_owned()`).
pub struct Context {
    deadline: Option<tokio::time::Instant>,
    done: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl Context {
    /// `context.Background()`.
    pub fn background() -> Self {
        Self {
            deadline: None,
            done: None,
        }
    }

    /// `context.WithTimeout`: the deadline starts counting now.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        let d = tokio::time::Instant::now() + timeout;
        // A parent deadline that is earlier wins, as in Go.
        self.deadline = Some(self.deadline.map_or(d, |p| p.min(d)));
        self
    }

    /// `context.WithCancel`: `done` resolves when the caller cancels.
    pub fn with_cancel(mut self, done: impl Future<Output = ()> + Send + 'static) -> Self {
        self.done = Some(Box::pin(done));
        self
    }

    /// `<-ctx.Done()`: the deadline passed or the caller cancelled.
    async fn done(&mut self) {
        let deadline = async {
            match self.deadline {
                Some(d) => tokio::time::sleep_until(d).await,
                None => std::future::pending::<()>().await,
            }
        };
        let cancelled = async {
            match self.done.as_mut() {
                Some(done) => done.as_mut().await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            _ = deadline => {}
            _ = cancelled => {}
        }
    }
}

/// `PreconditionFunc`: called with the synced store; `Ok(true)` means there is
/// nothing left to wait for.
pub type PreconditionFunc<T> = Box<dyn FnOnce(&Store<T>) -> anyhow::Result<bool> + Send>;

/// `UntilWithSync`: run an informer over `lw`, check `precondition` once its
/// store has synced, then run the conditions over its events. Errors such as a
/// dropped or expired watch are recovered by the reflector re-listing, so the
/// conditions never see an error event.
///
/// The events are those of `NewIndexerInformerWatcher`
/// (tools/watch/informerwatcher.go): a delete missed between two lists
/// arrives as `Deleted` with the last known object.
pub async fn until_with_sync<T, K>(
    mut ctx: Context,
    lw: Arc<dyn ListWatch<T>>,
    key_fn: K,
    precondition: Option<PreconditionFunc<T>>,
    conditions: Vec<ConditionFunc<T>>,
) -> (Option<WatchItem<T>>, Result<(), UntilError>)
where
    T: Clone + Send + Sync + serde::Serialize + 'static,
    K: Fn(&T) -> String + Send + Sync + 'static,
{
    let informer = Arc::new(Reflector::new(lw, key_fn));
    // Registered before the informer runs, so it sees the initial list. The
    // queue is unbounded like `eventProcessor`'s buffer
    // (informerwatcher.go), so a slow condition loses nothing.
    let mut events = informer.subscribe_buffered();
    let store = informer.store();
    let running = {
        let informer = Arc::clone(&informer);
        tokio::spawn(async move { informer.run().await })
    };
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let forwarding = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            let event = match event {
                StoreEvent::Added(o) => WatchEvent::Added(o),
                StoreEvent::Modified { new, .. } => WatchEvent::Modified(new),
                StoreEvent::Deleted(o) => WatchEvent::Deleted(o),
                StoreEvent::DeletedFinalStateUnknown { obj: Some(o), .. } => WatchEvent::Deleted(o),
                StoreEvent::DeletedFinalStateUnknown { obj: None, .. } => continue,
            };
            if tx.send(Ok(event)).await.is_err() {
                return;
            }
        }
    });
    // `watcher.Stop()` and waiting for the informer to shut down.
    let (stop_informer, stop_forwarding) = (running.abort_handle(), forwarding.abort_handle());
    let watcher = Watcher::new(rx, move || {
        stop_informer.abort();
        stop_forwarding.abort();
    });

    if let Some(precondition) = precondition {
        let synced = tokio::select! {
            _ = informer.wait_for_cache_sync() => true,
            _ = ctx.done() => false,
        };
        if !synced {
            return (None, Err(UntilError::Interrupted));
        }
        match precondition(&store) {
            Ok(true) => return (None, Ok(())),
            Ok(false) => {}
            Err(e) => return (None, Err(UntilError::Condition(e))),
        }
    }
    until_without_retry(ctx, watcher, conditions).await
}

/// `UntilWithoutRetry`. Returns the last event seen (the event is returned
/// alongside an error too, as in Go) and the outcome. Conditions are
/// satisfied sequentially: the next condition is first checked against the
/// previous event (until.go:56-65). Waits until the context deadline or
/// until the context is cancelled (until.go:76-79).
pub async fn until_without_retry<T>(
    mut ctx: Context,
    mut watcher: Watcher<T>,
    mut conditions: Vec<ConditionFunc<T>>,
) -> (Option<WatchItem<T>>, Result<(), UntilError>) {
    // `defer watcher.Stop()`: `watcher` is owned and dropped on every return.
    let rx = watcher.result_chan();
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
            // `select { case event, ok := <-ch: ... case <-ctx.Done(): ... }`
            let next = tokio::select! {
                v = rx.recv() => v,
                _ = ctx.done() => return (last, Err(UntilError::Interrupted)),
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
