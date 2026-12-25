//! `APICache` (`pkg/scheduler/backend/api_cache/api_cache.go`): the
//! scheduler's `fwk.APICacher`, set only when the `SchedulerAsyncAPICalls`
//! gate is on (`scheduler.go:423-431`).
//!
//! Upstream sends a status patch through the scheduling queue
//! (`PriorityQueue.PatchPodStatus`, `scheduling_queue.go:1358-1368`) and a
//! binding through the scheduler cache (`cacheImpl.BindPod`,
//! `cache.go:774-784`). Neither stores anything in 1.35; both only add the
//! call to the API dispatcher, so this type holds the dispatcher itself.

use std::sync::Arc;

use kubernetes_rs_common::resources::binding::Binding;
use kubernetes_rs_common::resources::{Pod, PodCondition};
use tokio::sync::mpsc;

use crate::api_calls::{PodBindingCall, PodStatusPatchCall};
use crate::api_dispatcher::ApiDispatcher;
use crate::call_queue::{with_cancel, ApiCall, CallError, CancelSignal};
use crate::queue::nominator::NominatingInfo;

/// The `onFinish` channel of an enqueued call.
pub type OnFinish = mpsc::Receiver<Result<(), CallError>>;

/// `APICache`.
#[derive(Clone)]
pub struct ApiCache {
    dispatcher: Arc<ApiDispatcher>,
}

impl ApiCache {
    /// `New`.
    pub fn new(dispatcher: Arc<ApiDispatcher>) -> Self {
        Self { dispatcher }
    }

    /// `PatchPodStatus`: queue the patch and return without waiting for it.
    pub fn patch_pod_status(
        &self,
        pod: &Pod,
        condition: Option<PodCondition>,
        nominating_info: Option<NominatingInfo>,
    ) -> Result<OnFinish, CallError> {
        self.add(Box::new(PodStatusPatchCall::new(
            pod,
            condition,
            nominating_info,
        )))
    }

    /// `BindPod`: queue the binding.
    pub fn bind_pod(&self, binding: Binding) -> Result<OnFinish, CallError> {
        self.add(Box::new(PodBindingCall::new(binding)))
    }

    /// `Add` with an `OnFinish` channel. A skipped or overwritten call is not
    /// an unexpected error (`fwk.IsUnexpectedError`): the channel then carries
    /// it to [`ApiCache::wait_on_finish`].
    fn add(&self, call: Box<dyn ApiCall>) -> Result<OnFinish, CallError> {
        let (tx, rx) = mpsc::channel(1);
        match self.dispatcher.add(call, Some(tx)) {
            Err(e @ CallError::Other(_)) => Err(e),
            _ => Ok(rx),
        }
    }

    /// The context the binding cycle waits under: cancelled when the
    /// scheduler stops. Upstream's `bindingCycleCtx` is
    /// `context.WithCancel(ctx)` of the scheduler's context, and its `cancel`
    /// is only deferred until the binding goroutine returns
    /// (schedule_one.go:123-134), so nothing but the scheduler stopping can
    /// cancel it while `Bind` waits.
    pub fn context(&self) -> CancelSignal {
        self.dispatcher.context()
    }

    /// `WaitOnFinish` (api_cache.go): block until the call's result arrives or
    /// `ctx` is cancelled; a skipped or overwritten call counts as success.
    pub async fn wait_on_finish(
        ctx: CancelSignal,
        mut on_finish: OnFinish,
    ) -> Result<(), CallError> {
        let result = with_cancel(ctx, async { Ok(on_finish.recv().await) })
            .await
            .map_err(CallError::Other)?;
        match result {
            Some(Err(e @ CallError::Other(_))) => Err(e),
            Some(_) => Ok(()),
            // No result can arrive any more.
            None => Err(CallError::Other("context canceled".to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_client::http::ApiClient;
    use kubernetes_rs_common::resources::binding::ObjectReference;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn bind_and_wait_goes_through_the_dispatcher() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, mut requests) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let mut buf = vec![0u8; 1 << 16];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                let _ = s
                    .write_all(b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                    .await;
            }
        });
        let client = Arc::new(ApiClient::new(&format!("http://{addr}"), true, None).unwrap());
        let dispatcher = Arc::new(ApiDispatcher::new(client, crate::api_calls::relevances()));
        dispatcher.run();
        let cache = ApiCache::new(Arc::clone(&dispatcher));

        let mut binding = Binding::new("pod", "ns", ObjectReference::new("node").with_kind("Node"));
        binding.metadata.uid = "uid-1".to_string();
        let on_finish = cache.bind_pod(binding).unwrap();
        ApiCache::wait_on_finish(cache.context(), on_finish)
            .await
            .unwrap();
        let req = requests.recv().await.unwrap();
        assert!(
            req.starts_with("POST /api/v1/namespaces/ns/pods/pod/binding "),
            "{req}"
        );

        // A call with no effect is skipped, which is not an error.
        let mut pod = Pod::new("pod", Default::default());
        pod.metadata.uid = "uid-2".to_string();
        let on_finish = cache
            .patch_pod_status(&pod, None, Some(NominatingInfo::noop()))
            .unwrap();
        ApiCache::wait_on_finish(cache.context(), on_finish)
            .await
            .unwrap();

        // Closing the dispatcher cancels a wait whose result has not arrived.
        dispatcher.close();
        let (_tx, pending) = mpsc::channel(1);
        assert_eq!(
            ApiCache::wait_on_finish(cache.context(), pending).await,
            Err(CallError::Other("context canceled".to_string()))
        );
    }
}
