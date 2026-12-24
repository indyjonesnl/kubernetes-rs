//! The Deployment controller's events: `eventRecorder` of
//! pkg/controller/deployment/deployment_controller.go.

use crate::deployment::DeploymentController;
use kubernetes_rs_common::resources::{Deployment, EventSource, EventType, ObjectReference};
use kubernetes_rs_storage::Storage;
use tracing::warn;

impl<S: Storage + 'static> DeploymentController<S> {
    /// A failure to record is logged and dropped: it must not mask the sync
    /// outcome.
    pub(crate) async fn record_deployment_event(
        &self,
        deployment: &Deployment,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) {
        let involved = ObjectReference {
            kind: Some("Deployment".to_string()),
            namespace: deployment.metadata.namespace.clone(),
            name: Some(deployment.metadata.name.clone()),
            uid: Some(deployment.metadata.uid.clone()),
            api_version: Some("apps/v1".to_string()),
            resource_version: deployment.metadata.resource_version.clone(),
            ..Default::default()
        };
        // `NewDeploymentController` (deployment_controller.go:108).
        let source = EventSource {
            component: "deployment-controller".to_string(),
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
