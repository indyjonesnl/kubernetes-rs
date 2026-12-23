//! The Warning events of the Endpoints and EndpointSlice controllers.

use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference};
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_storage::{EventRecorder, Storage};
use tracing::warn;

/// `eventRecorder.Eventf(object, v1.EventTypeWarning, ...)` for a core/v1
/// object. A failure to record is logged and dropped: it must not mask the
/// sync outcome.
pub(crate) async fn record_warning<S: Storage>(
    recorder: &EventRecorder<S>,
    component: &str,
    kind: &str,
    object: &ObjectMeta,
    reason: &str,
    message: &str,
) {
    let involved = ObjectReference {
        kind: Some(kind.to_string()),
        namespace: object.namespace.clone(),
        name: Some(object.name.clone()),
        uid: (!object.uid.is_empty()).then(|| object.uid.clone()),
        api_version: Some("v1".to_string()),
        resource_version: object.resource_version.clone(),
        ..Default::default()
    };
    let source = EventSource {
        component: component.to_string(),
        host: None,
    };
    if let Err(e) = recorder
        .event(&involved, &source, EventType::Warning, reason, message)
        .await
    {
        warn!("failed to record {reason} event: {e}");
    }
}
