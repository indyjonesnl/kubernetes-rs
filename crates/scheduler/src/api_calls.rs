//! Built-in API calls of the scheduler framework
//! (`pkg/scheduler/framework/api_calls`): call types, their relevances and the
//! calls themselves, executed by [`crate::api_dispatcher::ApiDispatcher`].
//!
//! Gate `SchedulerAsyncAPICalls` (Beta, off by default in 1.35); nothing in the
//! scheduling cycle enqueues these yet (wiring is a later #4931 slice).

use std::any::Any;
use std::sync::{Arc, Mutex};

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::resources::binding::Binding;
use kubernetes_rs_common::resources::{Pod, PodCondition, PodStatus};
use kubernetes_rs_common::strategic_diff::diff_maps;

use crate::queue::nominator::{NominatingInfo, NominatingMode};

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

/// `podutil.UpdatePodCondition` (pkg/api/v1/pod/util.go:363-387): upsert
/// `condition` by type and report whether anything changed. The transition time
/// is kept when the status did not flip.
fn update_pod_condition(status: &mut PodStatus, mut condition: PodCondition) -> bool {
    condition.last_transition_time = Some(chrono::Utc::now());
    let conditions = status.conditions.get_or_insert_with(Vec::new);
    let Some(old) = conditions
        .iter_mut()
        .find(|c| c.condition_type == condition.condition_type)
    else {
        conditions.push(condition);
        return true;
    };
    if condition.status == old.status {
        condition.last_transition_time = old.last_transition_time;
    }
    let is_equal = condition.status == old.status
        && condition.reason == old.reason
        && condition.message == old.message
        && condition.last_probe_time == old.last_probe_time
        && condition.last_transition_time == old.last_transition_time;
    *old = condition;
    !is_equal
}

/// `syncStatus` (pod_status_patch.go:68-81): apply the condition and nominating
/// info to `status`; true if anything was actually updated.
fn sync_status(
    status: &mut PodStatus,
    condition: Option<&PodCondition>,
    nominating_info: Option<&NominatingInfo>,
) -> bool {
    let nnn_needs_update = NominatingInfo::mode(nominating_info) == NominatingMode::Override
        && status.nominated_node_name.as_deref().unwrap_or("")
            != nominating_info.map_or("", |i| i.nominated_node_name.as_str());
    match condition {
        Some(c) => {
            if !update_pod_condition(status, c.clone()) && !nnn_needs_update {
                return false;
            }
        }
        None if !nnn_needs_update => return false,
        None => {}
    }
    if nnn_needs_update {
        let name = nominating_info.map_or("", |i| i.nominated_node_name.as_str());
        status.nominated_node_name = (!name.is_empty()).then(|| name.to_string());
    }
    true
}

/// `conditionNeedsUpdate` (pod_status_patch.go:140-156).
fn condition_needs_update(status: &PodStatus, condition: &PodCondition) -> bool {
    let Some(old) = status
        .conditions
        .iter()
        .flatten()
        .find(|c| c.condition_type == condition.condition_type)
    else {
        return true;
    };
    !(condition.status == old.status
        && condition.reason == old.reason
        && condition.message == old.message
        && condition.last_probe_time == old.last_probe_time)
}

/// Merge-strategy lists of `v1.Pod.status` (`patchStrategy:"merge"`):
/// `conditions` (key `type`) and `podIPs` (key `ip`); every other list is
/// replaced whole.
fn pod_merge_list_key(path: &str) -> Option<Option<&'static str>> {
    match path {
        "status.conditions" => Some(Some("type")),
        "status.podIPs" => Some(Some("ip")),
        _ => None,
    }
}

/// `util.PatchPodStatus` (pkg/scheduler/util/utils.go:105-134): the two-way
/// strategic-merge patch from `v1.Pod{Status: old}` to `v1.Pod{Status: new}`
/// (`strategicpatch.CreateTwoWayMergePatch`, including `null` for cleared
/// fields and `$setElementOrder/conditions`); `None` when it is `"{}"`.
fn status_patch(old: &PodStatus, new: &PodStatus) -> Option<serde_json::Value> {
    let wrap = |s: &PodStatus| match serde_json::to_value(s) {
        Ok(serde_json::Value::Object(m)) => Some(m),
        _ => None,
    };
    let (mut o, mut n) = (serde_json::Map::new(), serde_json::Map::new());
    o.insert("status".into(), serde_json::Value::Object(wrap(old)?));
    n.insert("status".into(), serde_json::Value::Object(wrap(new)?));
    let patch = diff_maps(&o, &n, "", pod_merge_list_key).ok()?;
    (!patch.is_empty()).then_some(serde_json::Value::Object(patch))
}

/// `util.Retriable` (utils.go:97-101): internal error, service unavailable or
/// connection refused.
fn retriable(e: &anyhow::Error) -> bool {
    let msg = format!("{e:#}").to_lowercase();
    kubernetes_rs_client::api_status::is_internal_error(e)
        || msg.contains("service unavailable")
        || msg.contains("connection refused")
}

#[derive(Clone)]
struct StatusPatchState {
    /// "executed is set at the beginning of the call's Execute and is used by
    /// Sync to know if the podStatus should be updated."
    executed: bool,
    /// "podStatus contains the actual status of the pod."
    pod_status: PodStatus,
}

/// `PodStatusPatchCall` (pod_status_patch.go): patches the pod status with a
/// condition and/or the nominated node name.
pub struct PodStatusPatchCall {
    state: Arc<Mutex<StatusPatchState>>,
    pod_uid: String,
    pod_name: String,
    pod_namespace: String,
    new_condition: Option<PodCondition>,
    nominating_info: Option<NominatingInfo>,
}

impl PodStatusPatchCall {
    /// `NewPodStatusPatchCall`.
    pub fn new(
        pod: &Pod,
        condition: Option<PodCondition>,
        nominating_info: Option<NominatingInfo>,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(StatusPatchState {
                executed: false,
                pod_status: pod.status.clone().unwrap_or_default(),
            })),
            pod_uid: pod.metadata.uid.clone(),
            pod_name: pod.metadata.name.clone(),
            pod_namespace: pod.metadata.namespace.clone().unwrap_or_default(),
            new_condition: condition,
            nominating_info,
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, StatusPatchState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl ApiCall for PodStatusPatchCall {
    fn call_type(&self) -> ApiCallType {
        POD_STATUS_PATCH
    }

    fn uid(&self) -> String {
        self.pod_uid.clone()
    }

    /// `Execute` (pod_status_patch.go:84-116).
    fn execute(&self, cancel: CancelSignal, client: Arc<ApiClient>) -> ExecuteFuture {
        // "Executed flag is set not to race with podStatus write in Sync."
        let (old_status, condition, nominating_info) = {
            let mut st = self.lock_state();
            st.executed = true;
            (
                st.pod_status.clone(),
                self.new_condition.clone(),
                self.nominating_info.clone(),
            )
        };
        let (name, ns) = (self.pod_name.clone(), self.pod_namespace.clone());
        Box::pin(async move {
            let mut synced_status = old_status.clone();
            if !sync_status(
                &mut synced_status,
                condition.as_ref(),
                nominating_info.as_ref(),
            ) {
                tracing::trace!(pod = %name, "Pod status patch call does not need to be executed because it has no effect");
                return Ok(());
            }
            // "It's safe to run PatchPodStatus even on outdated pod object."
            let Some(patch) = status_patch(&old_status, &synced_status) else {
                return Ok(());
            };
            // retry.OnError(retry.DefaultBackoff, Retriable, patchFn):
            // Steps 4, Duration 10ms, Factor 5.0, Jitter 0.1 (wait.Backoff.Step
            // adds up to 10% jitter to each sleep).
            // ctx cancellation aborts the request and the backoff wait.
            with_cancel(cancel, async {
                let mut backoff = kubernetes_rs_common::wait::Backoff::default_backoff();
                for attempt in 0..4 {
                    let r: anyhow::Result<serde_json::Value> = client
                        .patch(
                            &format!("/api/v1/namespaces/{ns}/pods/{name}/status"),
                            &patch,
                            "application/strategic-merge-patch+json",
                        )
                        .await;
                    match r {
                        Ok(_) => return Ok(()),
                        Err(e) if attempt < 3 && retriable(&e) => {
                            tokio::time::sleep(backoff.step()).await;
                        }
                        Err(e) => {
                            tracing::error!(pod = %name, error = %e, "Failed to patch pod status");
                            return Err(format!("{e:#}"));
                        }
                    }
                }
                Ok(())
            })
            .await
        })
    }

    /// `Merge` (pod_status_patch.go:118-132): carry over a no-op nominating info
    /// and a nil condition from the old call.
    fn merge(&mut self, old: &dyn ApiCall) -> Result<(), String> {
        let Some(old) = old.as_any().downcast_ref::<PodStatusPatchCall>() else {
            return Err("unexpected error: call is not of type PodStatusPatchCall".to_string());
        };
        if NominatingInfo::mode(self.nominating_info.as_ref()) == NominatingMode::Noop
            && NominatingInfo::mode(old.nominating_info.as_ref()) == NominatingMode::Override
        {
            self.nominating_info = old.nominating_info.clone();
        }
        if self.new_condition.is_none() && old.new_condition.is_some() {
            self.new_condition = old.new_condition.clone();
        }
        Ok(())
    }

    /// `Sync` (pod_status_patch.go:118-138).
    fn sync(&mut self, obj: &dyn ApiObject) -> Result<Box<dyn ApiObject>, String> {
        let Some(pod) = obj.as_any().downcast_ref::<Pod>() else {
            return Err("unexpected error: object of Sync is not of type *v1.Pod".to_string());
        };
        {
            let mut st = self.lock_state();
            // "Set podStatus only if the call execution haven't started yet,
            // because otherwise it's irrelevant and might race."
            if !st.executed {
                st.pod_status = pod.status.clone().unwrap_or_default();
            }
        }
        let mut pod_copy = pod.clone();
        let mut status = pod_copy.status.take().unwrap_or_default();
        let synced = sync_status(
            &mut status,
            self.new_condition.as_ref(),
            self.nominating_info.as_ref(),
        );
        if !synced {
            return Ok(Box::new(pod.clone()));
        }
        pod_copy.status = Some(status);
        Ok(Box::new(pod_copy))
    }

    /// `IsNoOp` (pod_status_patch.go:158-168).
    fn is_no_op(&self) -> bool {
        let st = self.lock_state();
        let nnn_needs_update = NominatingInfo::mode(self.nominating_info.as_ref())
            == NominatingMode::Override
            && st.pod_status.nominated_node_name.as_deref().unwrap_or("")
                != self
                    .nominating_info
                    .as_ref()
                    .map_or("", |i| i.nominated_node_name.as_str());
        if nnn_needs_update {
            return false;
        }
        match &self.new_condition {
            None => true,
            Some(c) => !condition_needs_update(&st.pod_status, c),
        }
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

    fn no_cancel() -> CancelSignal {
        tokio::sync::watch::channel(false).1
    }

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
        call.execute(no_cancel(), client).await.unwrap();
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

    fn pod_with(nnn: Option<&str>, scheduled: Option<&str>) -> Pod {
        let mut status = serde_json::json!({});
        if let Some(n) = nnn {
            status["nominatedNodeName"] = n.into();
        }
        if let Some(st) = scheduled {
            status["conditions"] = serde_json::json!([{"type": "PodScheduled", "status": st}]);
        }
        serde_json::from_value(serde_json::json!({
            "metadata": {"name": "pod", "namespace": "ns", "uid": "uid"},
            "status": status
        }))
        .unwrap()
    }

    fn cond(status: &str) -> PodCondition {
        serde_json::from_value(serde_json::json!({"type": "PodScheduled", "status": status}))
            .unwrap()
    }

    fn over(n: &str) -> Option<NominatingInfo> {
        Some(NominatingInfo::override_node(n))
    }

    /// `TestPodStatusPatchCall_IsNoOp`.
    #[test]
    fn status_patch_is_no_op_cases() {
        let pod = pod_with(Some("node-a"), Some("False"));
        let cases = [
            (Some(cond("False")), over("node-a"), true),
            (Some(cond("True")), over("node-a"), false),
            (Some(cond("False")), over("node-b"), false),
            (None, over("node-a"), true),
            (None, over("node-b"), false),
        ];
        for (i, (c, n, want)) in cases.into_iter().enumerate() {
            assert_eq!(
                PodStatusPatchCall::new(&pod, c, n).is_no_op(),
                want,
                "case {i}"
            );
        }
    }

    /// `TestPodStatusPatchCall_Merge`.
    #[test]
    fn status_patch_merge() {
        let pod = pod_with(None, None);
        let old = PodStatusPatchCall::new(&pod, Some(cond("False")), over("node-a"));
        let mut new = PodStatusPatchCall::new(&pod, None, Some(NominatingInfo::noop()));
        new.merge(&old).unwrap();
        assert_eq!(
            new.nominating_info.as_ref().unwrap().nominated_node_name,
            "node-a"
        );
        assert_eq!(
            new.new_condition.as_ref().unwrap().condition_type,
            "PodScheduled"
        );

        let old = PodStatusPatchCall::new(&pod, None, Some(NominatingInfo::noop()));
        let mut new = PodStatusPatchCall::new(&pod, Some(cond("False")), over("node-b"));
        new.merge(&old).unwrap();
        assert_eq!(
            new.nominating_info.as_ref().unwrap().nominated_node_name,
            "node-b"
        );
        assert!(new.new_condition.is_some());
        // Merging a call of another type is an error.
        assert!(new.merge(&PodBindingCall::new(binding())).is_err());
    }

    /// `TestPodStatusPatchCall_Sync`.
    #[test]
    fn status_patch_sync() {
        let pod = pod_with(Some("node-a"), Some("False"));
        let mut call = PodStatusPatchCall::new(&pod, None, over("node-c"));
        let updated = pod_with(Some("node-b"), Some("False"));
        let synced = call.sync(&updated).unwrap();
        let synced = synced.as_any().downcast_ref::<Pod>().unwrap().clone();
        assert_eq!(
            call.lock_state().pod_status.nominated_node_name.as_deref(),
            Some("node-b")
        );
        assert_eq!(
            synced.status.unwrap().nominated_node_name.as_deref(),
            Some("node-c")
        );

        // During/after execution the internal status is not synced, the pod is.
        let mut call = PodStatusPatchCall::new(&pod, None, over("node-c"));
        call.lock_state().executed = true;
        let synced = call.sync(&updated).unwrap();
        let synced = synced.as_any().downcast_ref::<Pod>().unwrap().clone();
        assert_eq!(
            call.lock_state().pod_status.nominated_node_name.as_deref(),
            Some("node-a")
        );
        assert_eq!(
            synced.status.unwrap().nominated_node_name.as_deref(),
            Some("node-c")
        );
    }

    #[test]
    fn status_patch_is_the_two_way_delta() {
        let old = pod_with(Some("node-a"), None).status.unwrap();
        let mut new = old.clone();
        assert!(status_patch(&old, &new).is_none());
        assert!(sync_status(
            &mut new,
            Some(&cond("False")),
            Some(&NominatingInfo::override_node(""))
        ));
        let p = status_patch(&old, &new).unwrap();
        assert_eq!(p["status"]["conditions"][0]["type"], "PodScheduled");
        // Clearing the nominated node name patches `null`.
        assert!(p["status"]["nominatedNodeName"].is_null());
        assert!(p["status"]
            .as_object()
            .unwrap()
            .contains_key("nominatedNodeName"));
    }

    /// CreateTwoWayMergePatch emits `null` for condition fields that were set
    /// before and are empty now, so the server drops them.
    #[test]
    fn status_patch_nulls_cleared_condition_fields() {
        let old = PodStatus {
            conditions: Some(vec![PodCondition {
                reason: Some("Unschedulable".into()),
                message: Some("Insufficient resources".into()),
                ..cond("False")
            }]),
            ..Default::default()
        };
        let mut new = old.clone();
        let c = &mut new.conditions.as_mut().unwrap()[0];
        c.reason = None;
        c.message = None;
        let p = status_patch(&old, &new).unwrap();
        let c = &p["status"]["conditions"][0];
        assert_eq!(c["type"], "PodScheduled");
        assert!(c["reason"].is_null() && c.as_object().unwrap().contains_key("reason"));
        assert!(c["message"].is_null() && c.as_object().unwrap().contains_key("message"));
        assert!(c.get("status").is_none());
        assert_eq!(
            p["status"]["$setElementOrder/conditions"][0]["type"],
            "PodScheduled"
        );
    }

    /// `TestPodStatusPatchCall_Execute`: patches `pods/{name}/status` with a
    /// strategic-merge patch, sets `executed`, and skips the API when the call
    /// has no effect.
    #[tokio::test]
    async fn status_patch_execute() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                let mut buf = vec![0u8; 1 << 16];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                let body = "{}";
                let _ = s
                    .write_all(
                        format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes(),
                    )
                    .await;
            }
        });
        let client = Arc::new(ApiClient::new(&format!("http://{addr}"), true, None).unwrap());
        let pod = pod_with(Some("node-a"), None);

        let call = PodStatusPatchCall::new(&pod, Some(cond("False")), Some(NominatingInfo::noop()));
        call.execute(no_cancel(), client.clone()).await.unwrap();
        assert!(call.lock_state().executed);
        let req = rx.recv().await.unwrap();
        assert!(
            req.starts_with("PATCH /api/v1/namespaces/ns/pods/pod/status "),
            "{req}"
        );
        assert!(
            req.to_lowercase()
                .contains("application/strategic-merge-patch+json"),
            "{req}"
        );

        // No effect: node name already matches and no condition -> no request.
        let noop = PodStatusPatchCall::new(&pod, None, over("node-a"));
        noop.execute(no_cancel(), client).await.unwrap();
        assert!(rx.try_recv().is_err());
    }
}
