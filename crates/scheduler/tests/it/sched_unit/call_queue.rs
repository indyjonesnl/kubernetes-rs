//! `call_queue_test.go` (`TestCallQueueAdd`, `Pop`, `Finalize`, `SyncObject`,
//! `Close`) against `kubernetes_rs_scheduler::call_queue`.
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_scheduler::call_queue::{
    ApiCall, ApiCallRelevances, ApiCallType, ApiObject, CallError, CallQueue, CancelSignal,
    ExecuteFuture, QueuedApiCall, SharedCall,
};
use std::any::Any;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const LOW: ApiCallType = "low";
const HIGH: ApiCallType = "high";

/// `mockAPICall`: `merge_err` is `mergeFn` failing, `sync_no_op` makes
/// `Sync` turn the call into a no-op.
struct Mock {
    uid: String,
    ty: ApiCallType,
    no_op: bool,
    merged: u32,
    merge_err: bool,
}

impl Mock {
    fn new(uid: &str, ty: ApiCallType) -> Self {
        Mock {
            uid: uid.into(),
            ty,
            no_op: false,
            merged: 0,
            merge_err: false,
        }
    }
}

impl ApiCall for Mock {
    fn execute(
        &self,
        _cancel: CancelSignal,
        _client: Arc<kubernetes_rs_client::http::ApiClient>,
    ) -> ExecuteFuture {
        Box::pin(async { Ok(()) })
    }
    fn call_type(&self) -> ApiCallType {
        self.ty
    }
    fn uid(&self) -> String {
        self.uid.clone()
    }
    fn merge(&mut self, old: &dyn ApiCall) -> Result<(), String> {
        if self.merge_err {
            return Err("merge failed".into());
        }
        let o = old.as_any().downcast_ref::<Mock>().unwrap();
        self.merged = o.merged + 1;
        Ok(())
    }
    fn sync(&mut self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
        self.no_op = true;
        Ok(obj.clone_box())
    }
    fn is_no_op(&self) -> bool {
        self.no_op
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn relevances() -> ApiCallRelevances {
    [(LOW, 1), (HIGH, 2)].into_iter().collect()
}

fn call(uid: &str, ty: ApiCallType) -> QueuedApiCall {
    QueuedApiCall::new(Box::new(Mock::new(uid, ty)), None)
}

fn call_with_channel(m: Mock) -> (QueuedApiCall, mpsc::Receiver<Result<(), CallError>>) {
    let (tx, rx) = mpsc::channel(4);
    (QueuedApiCall::new(Box::new(m), Some(tx)), rx)
}

fn pod(uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "metadata": {"name": uid, "uid": uid}, "spec": {"containers": []}
    }))
    .unwrap()
}

fn uid_of(c: &SharedCall) -> String {
    c.lock().unwrap().call.uid()
}

fn type_of(c: &SharedCall) -> ApiCallType {
    c.lock().unwrap().call.call_type()
}

fn merged_of(c: &SharedCall) -> u32 {
    c.lock()
        .unwrap()
        .call
        .as_any()
        .downcast_ref::<Mock>()
        .unwrap()
        .merged
}

fn call_id_of(c: &SharedCall) -> u64 {
    c.lock().unwrap().call_id
}

// TestCallQueueAdd: same type merges, lower relevance is skipped, higher
// overwrites, a no-op is skipped.
#[tokio::test]
async fn add_merge_skip_overwrite() {
    let q = CallQueue::new(relevances());
    q.add(call("a", LOW)).unwrap();
    q.add(call("a", LOW)).unwrap();
    assert_eq!(q.tracked(), 1);
    q.add(call("a", HIGH)).unwrap();
    let (skipped, mut rx) = call_with_channel(Mock::new("a", LOW));
    assert!(matches!(q.add(skipped), Err(CallError::Skipped(_))));
    assert!(matches!(rx.try_recv(), Ok(Err(CallError::Skipped(_)))));
    let popped = q.pop().await.unwrap().unwrap();
    assert_eq!(type_of(&popped), HIGH);

    let mut noop = Mock::new("b", LOW);
    noop.no_op = true;
    assert!(matches!(
        q.add(QueuedApiCall::new(Box::new(noop), None)),
        Err(CallError::Skipped(_))
    ));
}

// "New call merges with old call": the surviving call carries the merged
// state of every predecessor, and each replaced call is told Overwritten.
#[tokio::test]
async fn same_type_merge_preserves_merged_state() {
    let q = CallQueue::new(relevances());
    let (c1, mut rx1) = call_with_channel(Mock::new("a", LOW));
    let (c2, mut rx2) = call_with_channel(Mock::new("a", LOW));
    let (c3, mut rx3) = call_with_channel(Mock::new("a", LOW));
    q.add(c1).unwrap();
    q.add(c2).unwrap();
    q.add(c3).unwrap();
    assert!(matches!(rx1.try_recv(), Ok(Err(CallError::Overwritten(_)))));
    assert!(matches!(rx2.try_recv(), Ok(Err(CallError::Overwritten(_)))));
    assert!(rx3.try_recv().is_err());
    assert_eq!((q.tracked(), q.queued()), (1, 1));
    let popped = q.pop().await.unwrap().unwrap();
    assert_eq!(merged_of(&popped), 2);
    assert_eq!(call_id_of(&popped), 2);
}

// A merge that fails leaves the existing call untouched and tells the new
// call why it was rejected.
#[tokio::test]
async fn merge_failure_leaves_existing_entry_intact() {
    let q = CallQueue::new(relevances());
    let (old, mut old_rx) = call_with_channel(Mock::new("a", LOW));
    q.add(old).unwrap();
    let mut bad = Mock::new("a", LOW);
    bad.merge_err = true;
    let (bad, mut bad_rx) = call_with_channel(bad);
    assert!(matches!(q.add(bad), Err(CallError::Other(_))));
    assert!(matches!(bad_rx.try_recv(), Ok(Err(CallError::Other(_)))));
    assert!(old_rx.try_recv().is_err(), "old call must not be notified");
    assert_eq!((q.tracked(), q.queued()), (1, 1));
    let popped = q.pop().await.unwrap().unwrap();
    assert_eq!((call_id_of(&popped), merged_of(&popped)), (0, 0));
}

// "New call overwrites less relevant call": the overwritten call gets
// ErrCallOverwritten, unless it is in flight (it still runs to completion).
#[tokio::test]
async fn overwritten_call_gets_completion_notification() {
    let q = CallQueue::new(relevances());
    let (old, mut old_rx) = call_with_channel(Mock::new("a", LOW));
    q.add(old).unwrap();
    q.add(call("a", HIGH)).unwrap();
    assert!(matches!(
        old_rx.try_recv(),
        Ok(Err(CallError::Overwritten(_)))
    ));
    assert_eq!((q.tracked(), q.queued()), (1, 1));
    let popped = q.pop().await.unwrap().unwrap();
    assert_eq!(type_of(&popped), HIGH);
    q.finalize(&popped);

    // In flight: no notification, the new call waits behind it.
    let (old, mut old_rx) = call_with_channel(Mock::new("b", LOW));
    q.add(old).unwrap();
    let in_flight = q.pop().await.unwrap().unwrap();
    q.add(call("b", HIGH)).unwrap();
    assert!(old_rx.try_recv().is_err());
    assert_eq!(q.queued(), 0);
    q.finalize(&in_flight);
    assert_eq!(q.queued(), 1);
}

// TestCallQueuePop: FIFO order; close releases waiters.
#[tokio::test]
async fn pop_is_fifo_and_close_returns_none() {
    let q = CallQueue::new(relevances());
    q.add(call("a", LOW)).unwrap();
    q.add(call("b", LOW)).unwrap();
    assert_eq!(uid_of(&q.pop().await.unwrap().unwrap()), "a");
    assert_eq!(uid_of(&q.pop().await.unwrap().unwrap()), "b");
    q.close();
    assert!(q.pop().await.unwrap().is_none());
}

// "Pop unblocks and returns nil when controller is closed": the pop is
// already waiting when close happens.
#[tokio::test]
async fn close_wakes_pop_already_waiting() {
    let q = CallQueue::new(relevances());
    let q2 = Arc::clone(&q);
    let waiter = tokio::spawn(async move { q2.pop().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "pop must block on an empty queue");
    q.close();
    let r = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("close must wake the waiting pop")
        .unwrap();
    assert!(r.unwrap().is_none());
}

// "Pop blocks when queue is empty and unblocks after add".
#[tokio::test]
async fn pop_unblocks_after_add() {
    let q = CallQueue::new(relevances());
    let q2 = Arc::clone(&q);
    let waiter = tokio::spawn(async move { q2.pop().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    q.add(call("a", LOW)).unwrap();
    let r = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(uid_of(&r.unwrap().unwrap()), "a");
}

// Removing a pending call (sync to no-op) keeps FIFO order of the others.
#[tokio::test]
async fn fifo_order_retained_after_removal() {
    let q = CallQueue::new(relevances());
    for u in ["a", "b", "c", "d"] {
        q.add(call(u, LOW)).unwrap();
    }
    // Sync turns b and c into no-ops: both are dropped from the queue.
    q.sync_object(&pod("b")).unwrap();
    q.sync_object(&pod("c")).unwrap();
    assert_eq!((q.tracked(), q.queued()), (2, 2));
    assert_eq!(uid_of(&q.pop().await.unwrap().unwrap()), "a");
    assert_eq!(uid_of(&q.pop().await.unwrap().unwrap()), "d");
    q.close();
    assert!(q.pop().await.unwrap().is_none());
}

// Repeated calls for one object occupy a single queue slot.
#[tokio::test]
async fn repeated_calls_do_not_duplicate_queue_entries() {
    let q = CallQueue::new(relevances());
    for _ in 0..3 {
        q.add(call("a", LOW)).unwrap();
    }
    q.add(call("a", HIGH)).unwrap();
    q.add(call("a", HIGH)).unwrap();
    assert_eq!((q.tracked(), q.queued()), (1, 1));
    let p = q.pop().await.unwrap().unwrap();
    assert_eq!(q.queued(), 0);
    q.finalize(&p);
    assert_eq!(q.tracked(), 0);
    q.close();
    assert!(q.pop().await.unwrap().is_none());
}

// TestCallQueueFinalize: a call added while in flight is re-queued.
#[tokio::test]
async fn finalize_requeues_call_added_in_flight() {
    let q = CallQueue::new(relevances());
    q.add(call("a", LOW)).unwrap();
    let first = q.pop().await.unwrap().unwrap();
    q.add(call("a", HIGH)).unwrap();
    q.finalize(&first);
    let second = q.pop().await.unwrap().unwrap();
    assert_eq!(type_of(&second), HIGH);
    q.finalize(&second);
    assert_eq!(q.tracked(), 0);
}

// TestCallQueueSyncObject: a sync that makes the call a no-op removes it.
#[tokio::test]
async fn sync_object_drops_noop_pending_call() {
    let q = CallQueue::new(relevances());
    let (c, mut rx) = call_with_channel(Mock::new("a", LOW));
    q.add(c).unwrap();
    let _ = q.sync_object(&pod("a")).unwrap();
    assert_eq!(q.tracked(), 0);
    assert!(matches!(rx.try_recv(), Ok(Err(CallError::Skipped(_)))));
    assert_eq!(q.sync_object(&pod("zzz")).unwrap().uid(), "zzz");
    // Not Pod-only: a bare ObjectMeta (metav1.Object) works too.
    let meta = ObjectMeta {
        uid: "m".into(),
        ..Default::default()
    };
    assert_eq!(q.sync_object(&meta).unwrap().uid(), "m");
}

// A call that becomes a no-op while another call of the object is in flight
// is kept (the in-flight call may still change the object).
#[tokio::test]
async fn noop_sync_keeps_call_while_another_in_flight() {
    let q = CallQueue::new(relevances());
    q.add(call("a", LOW)).unwrap();
    let in_flight = q.pop().await.unwrap().unwrap();
    let (waiting, mut rx) = call_with_channel(Mock::new("a", HIGH));
    q.add(waiting).unwrap();
    q.sync_object(&pod("a")).unwrap(); // Mock::sync makes it a no-op
    assert_eq!(q.tracked(), 1);
    assert!(rx.try_recv().is_err(), "no Skipped while in flight");
    q.finalize(&in_flight);
    assert_eq!(q.queued(), 1);
}
