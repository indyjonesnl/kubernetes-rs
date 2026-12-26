//! The StatefulSet controller's events: `recordPodEvent` and
//! `recordClaimEvent` (pkg/controller/statefulset/stateful_pod_control.go).

use crate::statefulset::StatefulSetController;
use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference, StatefulSet};
use kubernetes_rs_storage::{build_key, Storage};
use tracing::warn;

impl<S: Storage + 'static> StatefulSetController<S> {
    /// A failure to record is logged and dropped: it must not mask the sync
    /// outcome.
    pub(crate) async fn record_set_event(
        &self,
        set: &StatefulSet,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        let involved = ObjectReference {
            kind: Some("StatefulSet".to_string()),
            namespace: set.metadata.namespace.clone(),
            name: Some(set.metadata.name.clone()),
            uid: Some(set.metadata.uid.clone()),
            api_version: Some("apps/v1".to_string()),
            resource_version: set.metadata.resource_version.clone(),
            ..Default::default()
        };
        // `NewStatefulSetController` (stateful_set.go).
        let source = EventSource {
            component: "statefulset-controller".to_string(),
            host: None,
        };
        if let Err(e) = self
            .recorder
            .event(&involved, &source, event_type, reason, message)
            .await
        {
            warn!("failed to record {reason} event: {e}");
        }
    }

    /// `recordPodEvent`: `verb` is "Create" or "Delete".
    pub(crate) async fn record_pod_event(
        &self,
        verb: &str,
        set: &StatefulSet,
        pod_name: &str,
        error: Option<&str>,
    ) {
        let set_name = &set.metadata.name;
        let (event_type, reason, message) = match error {
            None => (
                EventType::Normal,
                format!("Successful{verb}"),
                format!("{verb} Pod {pod_name} in StatefulSet {set_name} successful"),
            ),
            Some(error) => (
                EventType::Warning,
                format!("Failed{verb}"),
                format!("{verb} Pod {pod_name} in StatefulSet {set_name} failed error: {error}"),
            ),
        };
        self.record_set_event(set, event_type, &reason, &message)
            .await;
    }

    /// `recordClaimEvent` for a claim's creation.
    pub(crate) async fn record_claim_event(
        &self,
        set: &StatefulSet,
        pod_name: &str,
        claim_name: &str,
        error: Option<&str>,
    ) {
        let set_name = &set.metadata.name;
        let (event_type, reason, message) = match error {
            None => (
                EventType::Normal,
                "SuccessfulCreate",
                format!(
                    "Create Claim {claim_name} Pod {pod_name} in StatefulSet {set_name} success"
                ),
            ),
            Some(error) => (
                EventType::Warning,
                "FailedCreate",
                format!(
                    "Create Claim {claim_name} for Pod {pod_name} in StatefulSet {set_name} \
                     failed error: {error}"
                ),
            ),
        };
        self.record_set_event(set, event_type, reason, &message)
            .await;
    }

    /// `DeleteStatefulPod`.
    pub(crate) async fn delete_stateful_pod(
        &self,
        set: &StatefulSet,
        namespace: &str,
        pod_name: &str,
    ) -> kubernetes_rs_common::Result<()> {
        let key = build_key("pods", Some(namespace), pod_name);
        let result = self.storage.delete_gracefully(&key).await;
        let error = result.as_ref().err().map(ToString::to_string);
        self.record_pod_event("Delete", set, pod_name, error.as_deref())
            .await;
        result
    }
}
