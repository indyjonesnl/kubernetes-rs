//! API call queue of the scheduler's API dispatcher.
//!
//! Ported from upstream `pkg/scheduler/backend/api_dispatcher/call_queue.go`
//! (`callQueue`, `queuedAPICall`) and the `APICall` interface of
//! `staging/src/k8s.io/kube-scheduler/framework/api_dispatcher.go:58-79`.
//! Tests (`tests/it/sched_unit/call_queue.rs`) mirror `call_queue_test.go`
//! (`TestCallQueueAdd`, `Pop`, `Finalize`, `SyncObject`, `Close`).
//!
//! For any object (identified by UID) at most one call is queued or in flight;
//! a newer call for the same object is merged into, overwrites, or is skipped
//! in favour of the existing one by relevance. Gate `SchedulerAsyncAPICalls`
//! (Beta, default off in 1.35): nothing constructs the queue yet; the
//! dispatcher that executes calls (`api_dispatcher.go`,
//! `goroutines_limiter.go`) is a follow-up slice.

use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_common::types::ObjectMeta;
use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

/// A queued call shared between the queue map and the executing worker.
pub type SharedCall = Arc<Mutex<QueuedApiCall>>;
use tokio::sync::{mpsc, Notify};

/// `metav1.Object` as far as the call queue needs it: an object with
/// metadata (UID) that a call can be synchronised with. Implemented for
/// `Pod` and for bare `ObjectMeta`; `Sync` implementations downcast via
/// `as_any` the way upstream implementations type-assert `*v1.Pod`.
pub trait ApiObject: Send + Any {
    /// `GetUID()`.
    fn uid(&self) -> &str;
    /// Copy of the object (upstream returns a copy when it modifies one).
    fn clone_box(&self) -> Box<dyn ApiObject>;
    fn as_any(&self) -> &dyn Any;
}

impl ApiObject for Pod {
    fn uid(&self) -> &str {
        &self.metadata.uid
    }
    fn clone_box(&self) -> Box<dyn ApiObject> {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ApiObject for ObjectMeta {
    fn uid(&self) -> &str {
        &self.uid
    }
    fn clone_box(&self) -> Box<dyn ApiObject> {
        Box::new(self.clone())
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// `APICallType`.
pub type ApiCallType = &'static str;

/// `fwk.ErrCallSkipped` / `fwk.ErrCallOverwritten` and other failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// The call was skipped (a more relevant call exists, or it is a no-op).
    Skipped(String),
    /// The call was replaced by a newer one.
    Overwritten(String),
    Other(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Skipped(m) => write!(f, "{m}: API call skipped"),
            CallError::Overwritten(m) => write!(f, "{m}: API call overwritten"),
            CallError::Other(m) => write!(f, "{m}"),
        }
    }
}

/// Cancellation of in-flight calls: the `ctx` upstream's `Run` creates with
/// `context.WithCancel` and `Close` cancels (becomes `true`).
pub type CancelSignal = tokio::sync::watch::Receiver<bool>;

/// Run `fut` under the dispatcher's context: Go passes `ctx` into the client
/// request, so cancelling it aborts the in-flight request (`context canceled`).
/// Dropping `fut` aborts the HTTP request.
pub async fn with_cancel<T>(
    mut cancel: CancelSignal,
    fut: impl std::future::Future<Output = Result<T, String>>,
) -> Result<T, String> {
    if *cancel.borrow() {
        return Err("context canceled".to_string());
    }
    tokio::select! {
        r = fut => r,
        _ = async {
            // A dropped sender never cancels (the context outlives Close only
            // through the sender), so park instead of spinning.
            loop {
                if cancel.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
                if *cancel.borrow() { break; }
            }
        } => Err("context canceled".to_string()),
    }
}

/// The future returned by [`ApiCall::execute`]: it owns what it needs, so the
/// dispatcher runs it without holding the queue's lock on the call.
pub type ExecuteFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;

/// `fwk.APICall` (api_dispatcher.go:58-79).
pub trait ApiCall: Send + Any {
    /// `Execute(ctx, client)`: perform the call against the API server. Built
    /// under the call's lock but self-contained (`'static`).
    fn execute(
        &self,
        cancel: CancelSignal,
        client: Arc<kubernetes_rs_client::http::ApiClient>,
    ) -> ExecuteFuture;
    /// `CallType()`.
    fn call_type(&self) -> ApiCallType;
    /// `UID()`: the object this call refers to.
    fn uid(&self) -> String;
    /// `Merge(oldCall)`: fold the state of an older same-type call for the
    /// same object into the receiver.
    fn merge(&mut self, old: &dyn ApiCall) -> Result<(), String>;
    /// `Sync(obj)`: synchronise with the object, returning a modified copy.
    fn sync(&mut self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String>;
    /// `IsNoOp()`.
    fn is_no_op(&self) -> bool;
    /// For `Merge` implementations to downcast the old call.
    fn as_any(&self) -> &dyn Any;
}

/// `APICallRelevances`: a more relevant call overwrites a less relevant one.
pub type ApiCallRelevances = HashMap<ApiCallType, i32>;

/// `queuedAPICall`.
pub struct QueuedApiCall {
    pub call: Box<dyn ApiCall>,
    /// `onFinish`: results are sent without blocking (`sendOnFinish`).
    pub on_finish: Option<mpsc::Sender<Result<(), CallError>>>,
    /// Unique identity of this enqueued call (`callID`).
    pub call_id: u64,
}

impl QueuedApiCall {
    pub fn new(
        call: Box<dyn ApiCall>,
        on_finish: Option<mpsc::Sender<Result<(), CallError>>>,
    ) -> Self {
        Self {
            call,
            on_finish,
            call_id: 0,
        }
    }

    /// `sendOnFinish`: a non-blocking send; a full or closed channel drops it.
    pub(crate) fn send_on_finish(&self, r: Result<(), CallError>) {
        if let Some(tx) = &self.on_finish {
            let _ = tx.try_send(r);
        }
    }
}

#[derive(Default)]
struct State {
    closed: bool,
    call_id_counter: u64,
    /// Calls of objects that are queued or in flight (`apiCalls`).
    api_calls: HashMap<String, SharedCall>,
    /// FIFO of object UIDs of pending calls (`callsQueue`).
    calls_queue: VecDeque<String>,
    /// `inFlightEntities`.
    in_flight: HashSet<String>,
}

/// `callQueue`.
pub struct CallQueue {
    relevances: ApiCallRelevances,
    state: Mutex<State>,
    notify: Notify,
}

fn pending_metric(call_type: ApiCallType) -> prometheus::Gauge {
    crate::metrics::metrics()
        .async_api_pending_calls
        .with_label_values(&[call_type])
}

fn lock_call(c: &SharedCall) -> std::sync::MutexGuard<'_, QueuedApiCall> {
    c.lock().unwrap_or_else(|e| e.into_inner())
}

impl CallQueue {
    /// `newCallQueue`.
    pub fn new(relevances: ApiCallRelevances) -> Arc<Self> {
        Arc::new(Self {
            relevances,
            state: Mutex::new(State::default()),
            notify: Notify::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn rel(&self, t: ApiCallType) -> i32 {
        self.relevances.get(t).copied().unwrap_or(0)
    }

    /// `isLessRelevant`: `new` is less relevant than `old`.
    fn is_less_relevant(&self, old: ApiCallType, new: ApiCallType) -> bool {
        self.rel(new) < self.rel(old)
    }

    /// `merge` (:114-148), under the lock.
    fn merge(
        &self,
        st: &State,
        old: &SharedCall,
        new: &mut QueuedApiCall,
    ) -> Result<(), CallError> {
        let old = lock_call(old);
        if self.is_less_relevant(old.call.call_type(), new.call.call_type()) {
            let e = CallError::Skipped(
                "a more relevant call is already enqueued for this object".into(),
            );
            new.send_on_finish(Err(e.clone()));
            return Err(e);
        }
        if old.call.call_type() != new.call.call_type() {
            if st.in_flight.contains(&old.call.uid()) {
                // The old call is in flight: the new one waits for it.
                return Ok(());
            }
            // Types differ: overwrite the old call.
            pending_metric(old.call.call_type()).dec();
            pending_metric(new.call.call_type()).inc();
            old.send_on_finish(Err(CallError::Overwritten(
                "a more relevant call was enqueued for this object".into(),
            )));
            return Ok(());
        }
        if let Err(m) = new.call.merge(old.call.as_ref()) {
            let e = CallError::Other(format!("failed to merge API calls: {m}"));
            new.send_on_finish(Err(e.clone()));
            return Err(e);
        }
        old.send_on_finish(Err(CallError::Overwritten(
            "a call of the same type was enqueued for this object".into(),
        )));
        Ok(())
    }

    /// `removePending` (:187-200).
    fn remove_pending(&self, st: &mut State, uid: &str) {
        let Some(call) = st.api_calls.remove(uid) else {
            return;
        };
        if !st.in_flight.contains(uid) {
            st.calls_queue.retain(|u| u != uid);
            pending_metric(lock_call(&call).call.call_type()).dec();
        }
    }

    /// `enqueue` (:150-185), under the lock.
    fn enqueue(
        &self,
        st: &mut State,
        call: QueuedApiCall,
        old_call_present: bool,
    ) -> Result<(), CallError> {
        let uid = call.call.uid();
        if call.call.is_no_op() && !st.in_flight.contains(&uid) {
            // A no-op whose predecessor is not in flight can be skipped.
            if old_call_present {
                self.remove_pending(st, &uid);
            }
            let e = CallError::Skipped(
                "call does not need to be executed because it has no effect".into(),
            );
            call.send_on_finish(Err(e.clone()));
            return Err(e);
        }
        let call_type = call.call.call_type();
        st.api_calls.insert(uid.clone(), Arc::new(Mutex::new(call)));
        if old_call_present {
            // Processed once the in-flight call finalizes.
            return Ok(());
        }
        st.calls_queue.push_back(uid);
        pending_metric(call_type).inc();
        self.notify.notify_one();
        Ok(())
    }

    /// `add` (:202-221): skip, overwrite or merge with an existing call for
    /// the same object, else enqueue.
    pub fn add(&self, mut call: QueuedApiCall) -> Result<(), CallError> {
        let mut st = self.lock();
        call.call_id = st.call_id_counter;
        st.call_id_counter += 1;
        let old = st.api_calls.get(&call.call.uid()).cloned();
        let present = old.is_some();
        if let Some(old) = old {
            self.merge(&st, &old, &mut call)?;
        }
        self.enqueue(&mut st, call, present)
    }

    /// `pop` (:223-252): the first pending call, waiting for one; `None` once
    /// the queue is closed and drained. The caller must `finalize` it.
    pub async fn pop(&self) -> Result<Option<SharedCall>, String> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register interest before checking, so a concurrent add is not missed.
            notified.as_mut().enable();
            {
                let mut st = self.lock();
                if let Some(uid) = st.calls_queue.pop_front() {
                    let call = st.api_calls.get(&uid).cloned().ok_or_else(|| {
                        format!("object {uid} is not present in a map with API calls details")
                    })?;
                    st.in_flight.insert(uid);
                    pending_metric(lock_call(&call).call.call_type()).dec();
                    return Ok(Some(call));
                }
                if st.closed {
                    return Ok(None);
                }
            }
            notified.await;
        }
    }

    /// `finalize` (:254-275): after execution, drop the call or re-queue the
    /// object when a newer call arrived while it was in flight.
    pub fn finalize(&self, call: &SharedCall) {
        let mut st = self.lock();
        let (uid, id) = {
            let c = lock_call(call);
            (c.call.uid(), c.call_id)
        };
        if let Some(current) = st.api_calls.get(&uid).cloned() {
            let (cur_id, cur_type) = {
                let c = lock_call(&current);
                (c.call_id, c.call.call_type())
            };
            if cur_id == id {
                st.api_calls.remove(&uid);
            } else {
                st.calls_queue.push_back(uid.clone());
                pending_metric(cur_type).inc();
                self.notify.notify_one();
            }
        }
        st.in_flight.remove(&uid);
    }

    /// `syncObject` (:277-296): two-way synchronisation of `pod` with a
    /// pending call for it; a call that becomes a no-op is dropped.
    pub fn sync_object(&self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
        let mut st = self.lock();
        let Some(call) = st.api_calls.get(obj.uid()).cloned() else {
            return Ok(obj.clone_box());
        };
        let (synced, no_op, uid) = {
            let mut c = lock_call(&call);
            let synced = c.call.sync(obj);
            (synced, c.call.is_no_op(), c.call.uid())
        };
        if no_op && !st.in_flight.contains(&uid) {
            self.remove_pending(&mut st, &uid);
            lock_call(&call).send_on_finish(Err(CallError::Skipped(
                "call does not need to be executed because after sync it has no effect".into(),
            )));
        }
        synced
    }

    /// `close` (:298-305): wake waiting `pop`s; they return `None` once drained.
    pub fn close(&self) {
        self.lock().closed = true;
        self.notify.notify_waiters();
        self.notify.notify_one();
    }

    /// Number of pending (queued, not in flight) calls (test helper).
    pub fn queued(&self) -> usize {
        self.lock().calls_queue.len()
    }

    /// Number of objects with a queued or in-flight call (test helper).
    pub fn tracked(&self) -> usize {
        self.lock().api_calls.len()
    }
}
