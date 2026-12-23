//! The node lifecycle controller's events: `RecordNodeEvent`,
//! `RecordNodeStatusChange` and the pod event of `MarkPodsNotReady`
//! (pkg/controller/util/node/controller_utils.go).

use crate::node::NodeController;
use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference, Pod};
use kubernetes_rs_storage::Storage;
use tracing::warn;

impl<S: Storage + 'static> NodeController<S> {
    /// A failure to record is logged and dropped: it must not mask the sync
    /// outcome.
    async fn record(
        &self,
        involved: ObjectReference,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        // `NewNodeLifecycleController` (node_lifecycle_controller.go:328).
        let source = EventSource {
            component: "node-controller".to_string(),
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

    fn node_reference(name: &str, uid: &str) -> ObjectReference {
        ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Node".to_string()),
            name: Some(name.to_string()),
            uid: (!uid.is_empty()).then(|| uid.to_string()),
            ..Default::default()
        }
    }

    /// `RecordNodeEvent` with `v1.EventTypeNormal`, the only type used.
    pub(crate) async fn record_node_event(&self, name: &str, uid: &str, reason: &str, event: &str) {
        self.record(
            Self::node_reference(name, uid),
            EventType::Normal,
            reason,
            &format!("Node {name} event: {event}"),
        )
        .await;
    }

    /// `RecordNodeStatusChange`.
    pub(crate) async fn record_node_status_change(&self, name: &str, uid: &str, status: &str) {
        self.record(
            Self::node_reference(name, uid),
            EventType::Normal,
            status,
            &format!("Node {name} status is now: {status}"),
        )
        .await;
    }

    /// The `NodeNotReady` warning `MarkPodsNotReady` records on a pod.
    pub(crate) async fn record_pod_not_ready(&self, pod: &Pod) {
        let involved = ObjectReference {
            api_version: Some("v1".to_string()),
            kind: Some("Pod".to_string()),
            namespace: pod.metadata.namespace.clone(),
            name: Some(pod.metadata.name.clone()),
            uid: (!pod.metadata.uid.is_empty()).then(|| pod.metadata.uid.clone()),
            resource_version: pod.metadata.resource_version.clone(),
            ..Default::default()
        };
        self.record(
            involved,
            EventType::Warning,
            "NodeNotReady",
            "Node is not ready",
        )
        .await;
    }
}
