//! `RetryWatcher`: a watch that survives the underlying watch being closed.
//!
//! Port of `staging/src/k8s.io/client-go/tools/watch/retrywatcher.go`
//! (`NewRetryWatcherWithContext`, `doReceive`, `receive`). Whenever the
//! underlying watch closes (API timeout, etcd timeout, EOF) it is restarted
//! from the last seen resourceVersion without the consumer knowing, with
//! `allowWatchBookmarks=true` expressed by the caller's watch function.
//! Like upstream it is not resilient to the resourceVersion having been
//! compacted: a 410 is forwarded and the watcher stops.
//!
//! Deviation: client-go's `ResultChan` carries `watch.Event{Type: Error}`;
//! here an error is an `Err` item on [`RetryWatcher::recv`].

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use futures::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::api_status;
use crate::watch::WatchEvent;

/// `resourceVersionGetter` (retrywatcher.go:38-41).
pub trait ResourceVersioned {
    /// `GetResourceVersion()`; `None` when the object has no such field.
    fn resource_version(&self) -> Option<String>;
}

impl ResourceVersioned for serde_json::Value {
    fn resource_version(&self) -> Option<String> {
        self.pointer("/metadata/resourceVersion")
            .and_then(|v| v.as_str())
            .map(str::to_string)
    }
}

/// `minRestartDelay` of `NewRetryWatcherWithContext`.
pub const MIN_RESTART_DELAY: Duration = Duration::from_secs(1);

/// A watch restarted from the last resourceVersion until it is stopped.
pub struct RetryWatcher<T> {
    rx: mpsc::Receiver<Result<WatchEvent<T>>>,
    handle: JoinHandle<()>,
}

impl<T: ResourceVersioned + Send + 'static> RetryWatcher<T> {
    /// `NewRetryWatcherWithContext`. `watch(rv)` starts one underlying watch
    /// from `rv` (the `WatchWithContext` call).
    pub fn new<W, Fut, S>(initial_resource_version: &str, watch: W) -> Result<Self>
    where
        W: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S>> + Send,
        S: Stream<Item = Result<WatchEvent<T>>> + Unpin + Send,
    {
        Self::with_min_restart_delay(initial_resource_version, MIN_RESTART_DELAY, watch)
    }

    /// `newRetryWatcher` with an explicit `minRestartDelay`.
    pub fn with_min_restart_delay<W, Fut, S>(
        initial_resource_version: &str,
        min_restart_delay: Duration,
        watch: W,
    ) -> Result<Self>
    where
        W: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S>> + Send,
        S: Stream<Item = Result<WatchEvent<T>>> + Unpin + Send,
    {
        if matches!(initial_resource_version, "" | "0") {
            // retrywatcher.go:71-75
            anyhow::bail!(
                "initial RV {initial_resource_version:?} is not supported due to issues with underlying WATCH"
            );
        }
        let (tx, rx) = mpsc::channel(1);
        let mut last_rv = initial_resource_version.to_string();
        let handle = tokio::spawn(async move {
            // wait.NonSlidingUntilWithContext: the period timer starts before
            // each run, so a long run does not add a delay.
            loop {
                let started = Instant::now();
                let (done, retry_after) = do_receive(&tx, &mut last_rv, &watch).await;
                if done {
                    return;
                }
                tokio::time::sleep(retry_after).await;
                tokio::time::sleep_until(started + min_restart_delay).await;
            }
        });
        Ok(Self { rx, handle })
    }

    /// `ResultChan`: the next event, `Some(Err(_))` for an error the watcher
    /// gave up on, `None` once it has stopped.
    pub async fn recv(&mut self) -> Option<Result<WatchEvent<T>>> {
        self.rx.recv().await
    }

    /// `Stop`.
    pub fn stop(&self) {
        self.handle.abort();
    }
}

impl<T> Drop for RetryWatcher<T> {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// `doReceive`: returns `(done, wait before the next call)`.
async fn do_receive<T, W, Fut, S>(
    tx: &mpsc::Sender<Result<WatchEvent<T>>>,
    last_rv: &mut String,
    watch: &W,
) -> (bool, Duration)
where
    T: ResourceVersioned,
    W: Fn(String) -> Fut,
    Fut: Future<Output = Result<S>>,
    S: Stream<Item = Result<WatchEvent<T>>> + Unpin,
{
    let mut stream = match watch(last_rv.clone()).await {
        Ok(s) => s,
        Err(e) => {
            // Forbidden / Unauthorized are unrecoverable (retrywatcher.go:112-143).
            let code = api_status::reason_and_code_for_error(&e).1;
            if api_status::is_forbidden(&e) || code == 401 {
                let _ = tx.send(Err(e)).await;
                return (true, Duration::ZERO);
            }
            // EOF, timeouts and everything else: retry.
            return (false, Duration::ZERO);
        }
    };
    loop {
        let Some(item) = stream.next().await else {
            // Failed to get event - re-creating the watcher.
            return (false, Duration::ZERO);
        };
        let event = match item {
            Ok(e) => e,
            Err(e) => {
                // retrywatcher.go:246 switches on `status.Code == http.StatusGone`
                // (the code only, whatever the reason: Gone or Expired).
                if api_status::reason_and_code_for_error(&e).1 == 410 {
                    // Never retry RV too old errors.
                    let _ = tx.send(Err(e)).await;
                    return (true, Duration::ZERO);
                }
                // 500, 504 and unknown errors are retried, honouring
                // `Details.RetryAfterSeconds`.
                let delay = api_status::suggests_client_delay(&e)
                    .and_then(|s| u64::try_from(s).ok())
                    .unwrap_or(0);
                return (false, Duration::from_secs(delay));
            }
        };
        let (WatchEvent::Added(o)
        | WatchEvent::Modified(o)
        | WatchEvent::Deleted(o)
        | WatchEvent::Bookmark(o)) = &event;
        let Some(rv) = o.resource_version().filter(|r| !r.is_empty()) else {
            // We have to abort: skipping an RV could make lastResourceVersion
            // inconsistent (retrywatcher.go:203-211).
            let _ = tx
                .send(Err(anyhow::anyhow!(
                    "retryWatcher: object doesn't support resourceVersion"
                )))
                .await;
            return (true, Duration::ZERO);
        };
        let is_bookmark = matches!(event, WatchEvent::Bookmark(_));
        if !is_bookmark && tx.send(Ok(event)).await.is_err() {
            return (true, Duration::ZERO);
        }
        *last_rv = rv;
    }
}
