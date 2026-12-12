//! Built-in API calls of the scheduler framework
//! (`pkg/scheduler/framework/api_calls`): call types, their relevances and the
//! calls themselves, executed by [`crate::api_dispatcher::ApiDispatcher`].
//!
//! Gate `SchedulerAsyncAPICalls` (Beta, off by default in 1.35); nothing in the
//! scheduling cycle enqueues these yet (wiring is a later #4931 slice).

use std::any::Any;
use std::sync::Arc;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::resources::binding::Binding;

use crate::call_queue::{
    with_cancel, ApiCall, ApiCallRelevances, ApiCallType, ApiObject, CancelSignal, ExecuteFuture,
};

/// `apicalls.PodStatusPatch` (api_calls.go:24).
pub const POD_STATUS_PATCH: ApiCallType = "pod_status_patch";
/// `apicalls.PodBinding` (api_calls.go:25).
pub const POD_BINDING: ApiCallType = "pod_binding";

/// `apicalls.Relevances` (api_calls.go:28-33): a binding supersedes a pending
/// status patch of the same pod.
pub fn relevances() -> ApiCallRelevances {
    [(POD_STATUS_PATCH, 1), (POD_BINDING, 2)]
        .into_iter()
        .collect()
}

/// `PodBindingCall` (pod_binding.go): binds the pod using the binding details.
pub struct PodBindingCall {
    binding: Binding,
}

impl PodBindingCall {
    /// `NewPodBindingCall`.
    pub fn new(binding: Binding) -> Self {
        Self { binding }
    }
}

impl ApiCall for PodBindingCall {
    fn call_type(&self) -> ApiCallType {
        POD_BINDING
    }

    /// `UID()`: the pod's UID, carried on the Binding's metadata.
    fn uid(&self) -> String {
        self.binding.metadata.uid.clone()
    }

    /// `Execute`: `client.CoreV1().Pods(ns).Bind(ctx, binding, ...)`, i.e. a POST
    /// to `pods/{name}/binding`; `ctx` cancellation aborts the request.
    fn execute(&self, cancel: CancelSignal, client: Arc<ApiClient>) -> ExecuteFuture {
        let binding = self.binding.clone();
        Box::pin(async move {
            let ns = binding.metadata.namespace.clone().unwrap_or_default();
            tracing::debug!(
                pod = %binding.metadata.name,
                namespace = %ns,
                node = %binding.target.name,
                "Attempting to bind pod to node"
            );
            let _: serde_json::Value = with_cancel(cancel, async {
                client
                    .post(
                        &format!(
                            "/api/v1/namespaces/{ns}/pods/{}/binding",
                            binding.metadata.name
                        ),
                        &binding,
                    )
                    .await
                    .map_err(|e| format!("{e:#}"))
            })
            .await?;
            Ok(())
        })
    }

    /// `Merge`: "should just overwrite the previous call".
    fn merge(&mut self, _old: &dyn ApiCall) -> Result<(), String> {
        Ok(())
    }

    /// `Sync`: "Don't need to store or update an object."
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

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::resources::binding::ObjectReference;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn binding() -> Binding {
        let mut b = Binding::new("pod", "ns", ObjectReference::new("node").with_kind("Node"));
        b.metadata.uid = "uid-1".to_string();
        b
    }

    #[test]
    fn relevances_rank_binding_above_status_patch() {
        let r = relevances();
        assert!(r[POD_BINDING] > r[POD_STATUS_PATCH]);
    }

    #[test]
    fn identity_and_trivial_methods() {
        let mut c = PodBindingCall::new(binding());
        assert_eq!(c.call_type(), POD_BINDING);
        assert_eq!(c.uid(), "uid-1");
        assert!(!c.is_no_op());
        let old = PodBindingCall::new(binding());
        assert!(c.merge(&old).is_ok());
    }

    /// `TestPodBindingCall_Execute`: the binding is POSTed to the pod's
    /// `binding` subresource, unchanged.
    #[tokio::test]
    async fn execute_posts_binding_subresource() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = vec![0u8; 1 << 16];
            let n = s.read(&mut buf).await.unwrap();
            let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
            let body = "{}";
            let _ = s
                .write_all(
                    format!(
                        "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
        });
        let client = Arc::new(ApiClient::new(&format!("http://{addr}"), true, None).unwrap());
        let call = PodBindingCall::new(binding());
        let (_tx, cancel) = tokio::sync::watch::channel(false);
        call.execute(cancel, client).await.unwrap();
        let req = rx.await.unwrap();
        assert!(
            req.starts_with("POST /api/v1/namespaces/ns/pods/pod/binding "),
            "{req}"
        );
        assert!(req.contains("\"name\":\"node\""), "{req}");
    }

    /// Upstream passes `ctx` to `Bind`: cancelling the dispatcher context
    /// aborts a binding request that is still in flight.
    #[tokio::test]
    async fn execute_is_cancelled_with_the_dispatcher_context() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        // Accept and never answer.
        tokio::spawn(async move {
            let (_s, _) = l.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let client = Arc::new(ApiClient::new(&format!("http://{addr}"), true, None).unwrap());
        let call = PodBindingCall::new(binding());
        let (tx, cancel) = tokio::sync::watch::channel(false);
        let fut = tokio::spawn(call.execute(cancel, client));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tx.send(true).unwrap();
        let r = tokio::time::timeout(std::time::Duration::from_secs(5), fut)
            .await
            .expect("execute must return after cancel")
            .unwrap();
        assert_eq!(r.unwrap_err(), "context canceled");
    }
}
