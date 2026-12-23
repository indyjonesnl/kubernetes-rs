//! The DaemonSet controller's events: `eventRecorder` of
//! pkg/controller/daemon/daemon_controller.go, which its `RealPodControl`
//! records through too (controller_utils.go:587-628).

use crate::daemonset::DaemonSetController;
use kubernetes_rs_common::resources::{DaemonSet, EventSource, EventType, ObjectReference};
use kubernetes_rs_storage::Storage;
use tracing::warn;

impl<S: Storage + 'static> DaemonSetController<S> {
    /// A failure to record is logged and dropped: it must not mask the sync
    /// outcome.
    pub(crate) async fn record_daemonset_event(
        &self,
        daemonset: &DaemonSet,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        let involved = ObjectReference {
            kind: Some("DaemonSet".to_string()),
            namespace: daemonset.metadata.namespace.clone(),
            name: Some(daemonset.metadata.name.clone()),
            uid: Some(daemonset.metadata.uid.clone()),
            api_version: Some("apps/v1".to_string()),
            resource_version: daemonset.metadata.resource_version.clone(),
            ..Default::default()
        };
        // `NewDaemonSetsController` (daemon_controller.go:154).
        let source = EventSource {
            component: "daemonset-controller".to_string(),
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
}
