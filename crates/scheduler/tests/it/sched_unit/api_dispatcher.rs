//! `api_dispatcher_test.go` (`TestAPIDispatcherLifecycle`, `Close` cancellation)
//! against `kubernetes_rs_scheduler::api_dispatcher`.
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_scheduler::api_dispatcher::ApiDispatcher;
use kubernetes_rs_scheduler::call_queue::{
    ApiCall, ApiObject, CallError, CancelSignal, ExecuteFuture,
};
use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const LOW: &str = "dispatcher_test_low";
/// `close_cancels_in_flight_calls` uses its own call type: its cancelled call
/// finishes with an error and would otherwise bump the process-wide
/// `async_api_calls_total{LOW,error}` series that
/// `failed_execute_is_reported_and_counted` asserts on.
const CANCEL: &str = "dispatcher_test_cancel";

struct Mock {
    uid: String,
    executed: Arc<AtomicUsize>,
    fail: bool,
    /// Block until the dispatcher's context is cancelled.
    wait_cancel: bool,
}

impl ApiCall for Mock {
    fn execute(&self, cancel: CancelSignal, _client: Arc<ApiClient>) -> ExecuteFuture {
        let executed = Arc::clone(&self.executed);
        let fail = self.fail;
        let wait_cancel = self.wait_cancel;
        let mut cancel = cancel;
        Box::pin(async move {
            executed.fetch_add(1, Ordering::SeqCst);
            if wait_cancel {
                let _ = cancel.wait_for(|c| *c).await;
                return Err("context canceled".to_string());
            }
            if fail {
                Err("boom".to_string())
            } else {
                Ok(())
            }
        })
    }
    fn call_type(&self) -> &'static str {
        if self.wait_cancel {
            CANCEL
        } else {
            LOW
        }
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
    ApiDispatcher::new(client, [(LOW, 1), (CANCEL, 1)].into_iter().collect())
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
            wait_cancel: false,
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
    let m = kubernetes_rs_scheduler::metrics::metrics();
    assert_eq!(
        m.async_api_calls_total
            .with_label_values(&[LOW, "success"])
            .get(),
        1.0
    );
    assert_eq!(
        m.async_api_call_duration
            .with_label_values(&[LOW, "success"])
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
            wait_cancel: false,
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
        kubernetes_rs_scheduler::metrics::metrics()
            .async_api_calls_total
            .with_label_values(&[LOW, "error"])
            .get(),
        1.0
    );
    d.close();
}

/// `Close` cancels the context of in-flight calls (`ad.cancel()`): the
/// running call observes it, then is finalized and reports through `onFinish`.
#[tokio::test]
async fn close_cancels_in_flight_calls() {
    let d = dispatcher();
    let executed = Arc::new(AtomicUsize::new(0));
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    d.add(
        Box::new(Mock {
            uid: "uid-cancel".into(),
            executed: Arc::clone(&executed),
            fail: false,
            wait_cancel: true,
        }),
        Some(tx),
    )
    .unwrap();
    d.run();
    while executed.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    d.close();
    let r = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("in-flight call must observe the cancellation")
        .unwrap();
    assert_eq!(r, Err(CallError::Other("context canceled".to_string())));
}
