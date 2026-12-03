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
}

impl ApiDispatcher {
    /// `New`.
    pub fn new(client: Arc<ApiClient>, relevances: ApiCallRelevances) -> Self {
        Self {
            client,
            call_queue: CallQueue::new(relevances),
            run_loop: Mutex::new(None),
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
                tokio::spawn(async move {
                    let start = Instant::now();
                    let (fut, call_type) = {
                        let c = call.lock().unwrap_or_else(|e| e.into_inner());
                        (c.call.execute(client), c.call.call_type())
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

    /// `Close`: shut the queue down and stop the main loop.
    pub fn close(&self) {
        self.call_queue.close();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::call_queue::ExecuteFuture;
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const LOW: &str = "dispatcher_test_low";

    struct Mock {
        uid: String,
        executed: Arc<AtomicUsize>,
        fail: bool,
    }

    impl ApiCall for Mock {
        fn execute(&self, _client: Arc<ApiClient>) -> ExecuteFuture {
            let executed = Arc::clone(&self.executed);
            let fail = self.fail;
            Box::pin(async move {
                executed.fetch_add(1, Ordering::SeqCst);
                if fail {
                    Err("boom".to_string())
                } else {
                    Ok(())
                }
            })
        }
        fn call_type(&self) -> &'static str {
            LOW
        }
        fn uid(&self) -> String {
            self.uid.clone()
        }
        fn merge(&mut self, _old: &dyn ApiCall) -> Result<(), String> {
            Ok(())
        }
        fn sync(&mut self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
            Ok(obj.clone_box())
        }
        fn is_no_op(&self) -> bool {
            false
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn dispatcher() -> ApiDispatcher {
        let client = Arc::new(ApiClient::new("http://127.0.0.1:1", true, None).unwrap());
        ApiDispatcher::new(client, [(LOW, 1)].into_iter().collect())
    }

    /// `TestAPIDispatcherLifecycle`: call1 is overwritten by call2 (same
    /// object, same type) before `Run`; after `Run` only call2 executes, its
    /// `onFinish` reports success and the execution metrics are recorded.
    #[tokio::test]
    async fn lifecycle_overwrite_run_and_metrics() {
        let d = dispatcher();
        let executed = Arc::new(AtomicUsize::new(0));
        let mk = |fail| {
            Box::new(Mock {
                uid: "uid".into(),
                executed: Arc::clone(&executed),
                fail,
            }) as Box<dyn ApiCall>
        };
        let (tx1, mut rx1) = tokio::sync::mpsc::channel(1);
        let (tx2, mut rx2) = tokio::sync::mpsc::channel(1);
        d.add(mk(false), Some(tx1)).unwrap();
        d.add(mk(false), Some(tx2)).unwrap();
        assert!(matches!(
            rx1.recv().await.unwrap(),
            Err(CallError::Overwritten(_))
        ));

        d.run();
        assert_eq!(rx2.recv().await.unwrap(), Ok(()));
        assert_eq!(executed.load(Ordering::SeqCst), 1);
        let m = crate::metrics::metrics();
        assert_eq!(
            m.async_api_calls_total
                .with_label_values(&[LOW, RESULT_SUCCESS])
                .get(),
            1.0
        );
        assert_eq!(
            m.async_api_call_duration
                .with_label_values(&[LOW, RESULT_SUCCESS])
                .get_sample_count(),
            1
        );
        d.close();
    }

    /// A failed `Execute` is reported through `onFinish` and counted as an error.
    #[tokio::test]
    async fn failed_execute_is_reported_and_counted() {
        let d = dispatcher();
        let executed = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        d.add(
            Box::new(Mock {
                uid: "uid-fail".into(),
                executed,
                fail: true,
            }),
            Some(tx),
        )
        .unwrap();
        d.run();
        assert_eq!(
            rx.recv().await.unwrap(),
            Err(CallError::Other("boom".to_string()))
        );
        assert_eq!(
            crate::metrics::metrics()
                .async_api_calls_total
                .with_label_values(&[LOW, RESULT_ERROR])
                .get(),
            1.0
        );
        d.close();
    }
}
