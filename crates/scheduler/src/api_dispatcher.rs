//! `APIDispatcher` (`pkg/scheduler/backend/api_dispatcher/api_dispatcher.go`):
//! queues API calls (merging/skipping by relevance, see [`crate::call_queue`])
//! and executes them asynchronously. Gate `SchedulerAsyncAPICalls` (Beta, off by
//! default in 1.35); nothing constructs the dispatcher yet, so the scheduler's
//! synchronous API paths are unchanged.
//!
//! Remaining for #4931: `PodStatusPatch` / `PodBinding` calls
//! (`pkg/scheduler/framework/api_calls`) and the scheduler wiring.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use kubernetes_rs_client::http::ApiClient;
use tokio::task::JoinHandle;

use crate::call_queue::{
    ApiCall, ApiCallRelevances, ApiObject, CallError, CallQueue, QueuedApiCall,
};

/// `metrics.GoroutineResultSuccess` / `GoroutineResultError`.
const RESULT_SUCCESS: &str = "success";
const RESULT_ERROR: &str = "error";

/// `APIDispatcher`.
pub struct ApiDispatcher {
    client: Arc<ApiClient>,
    call_queue: Arc<CallQueue>,
    /// `cancel` + the main loop: aborted by [`ApiDispatcher::close`].
    run_loop: Mutex<Option<JoinHandle<()>>>,
    /// `cancel` (api_dispatcher.go:`ad.cancel`): cancels the calls' context.
    cancel: Mutex<Option<tokio::sync::watch::Sender<bool>>>,
}

impl ApiDispatcher {
    /// `New`.
    pub fn new(client: Arc<ApiClient>, relevances: ApiCallRelevances) -> Self {
        Self {
            client,
            call_queue: CallQueue::new(relevances),
            run_loop: Mutex::new(None),
            cancel: Mutex::new(None),
        }
    }

    /// `Add`: queue an API call. `Err(CallError::Skipped)` when it is not
    /// enqueued; the caller handles it.
    pub fn add(
        &self,
        call: Box<dyn ApiCall>,
        on_finish: Option<tokio::sync::mpsc::Sender<Result<(), CallError>>>,
    ) -> Result<(), CallError> {
        self.call_queue.add(QueuedApiCall::new(call, on_finish))
    }

    /// `SyncObject`: two-way sync of `obj` with a pending call for it.
    pub fn sync_object(&self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
        self.call_queue.sync_object(obj)
    }

    /// `Run`: pop calls and execute each on its own task, recording
    /// `async_api_call_execution_{total,duration_seconds}`, then `finalize` and
    /// send `onFinish`.
    pub fn run(&self) {
        let queue = Arc::clone(&self.call_queue);
        let client = Arc::clone(&self.client);
        // Run: ctx, cancel := context.WithCancel(context.Background())
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        *self.cancel.lock().unwrap_or_else(|e| e.into_inner()) = Some(cancel_tx);
        let handle = tokio::spawn(async move {
            loop {
                let call = match queue.pop().await {
                    Ok(Some(c)) => c,
                    // callQueue is closed.
                    Ok(None) => return,
                    Err(e) => {
                        tracing::error!(error = %e, "popping API call from call controller failed");
                        continue;
                    }
                };
                let queue = Arc::clone(&queue);
                let client = Arc::clone(&client);
                let cancel = cancel_rx.clone();
                tokio::spawn(async move {
                    let start = Instant::now();
                    let (fut, call_type) = {
                        let c = call.lock().unwrap_or_else(|e| e.into_inner());
                        (c.call.execute(cancel, client), c.call.call_type())
                    };
                    let result = fut.await;
                    let label = if result.is_ok() {
                        RESULT_SUCCESS
                    } else {
                        RESULT_ERROR
                    };
                    let m = crate::metrics::metrics();
                    m.async_api_calls_total
                        .with_label_values(&[call_type, label])
                        .inc();
                    m.async_api_call_duration
                        .with_label_values(&[call_type, label])
                        .observe(start.elapsed().as_secs_f64());
                    queue.finalize(&call);
                    call.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .send_on_finish(result.map_err(CallError::Other));
                });
            }
        });
        *self.run_loop.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// `Close`: shut the queue down, cancel the calls' context (`ad.cancel()`)
    /// and stop the main loop.
    pub fn close(&self) {
        self.call_queue.close();
        if let Some(tx) = self
            .cancel
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            let _ = tx.send(true);
        }
        if let Some(h) = self
            .run_loop
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            h.abort();
        }
    }
}
