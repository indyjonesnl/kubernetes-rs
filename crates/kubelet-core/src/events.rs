//! Kubelet event emission.
//!
//! Upstream, the kubelet is the source of truth for per-container lifecycle
//! events — `Pulling`, `Pulled`, `Failed` (image), `Created`, `Started`,
//! `Killing`, `BackOff`, `Unhealthy` (probe). The kubelet records them at the
//! actual transition points through the unified [`EventRecorder`].
//!
//! The reason strings here mirror `pkg/kubelet/events/event.go` exactly so the
//! events match what conformance and tooling (Lens, `kubectl describe`) expect.

use std::collections::BTreeMap;
use std::sync::Arc;

use kubernetes_rs_common::resources::{EventSource, EventType, ObjectReference, Pod};
use kubernetes_rs_common::types::ResourceRequirements;
use kubernetes_rs_storage::{EventRecorder, Storage};

// --- Reason strings, verbatim from pkg/kubelet/events/event.go ---

/// Image pull started.
pub const PULLING_IMAGE: &str = "Pulling";
/// Image pull succeeded.
pub const PULLED_IMAGE: &str = "Pulled";
/// Image pull failed (`FailedToPullImage`).
pub const FAILED_TO_PULL_IMAGE: &str = "Failed";
/// Container created.
pub const CREATED_CONTAINER: &str = "Created";
/// Container started.
pub const STARTED_CONTAINER: &str = "Started";
/// Container create/start failed (`FailedToCreateContainer` / `FailedToStartContainer`).
pub const FAILED_CONTAINER: &str = "Failed";
/// Container is being killed.
pub const KILLING_CONTAINER: &str = "Killing";
/// A postStart lifecycle hook failed; the container is killed
/// (`FailedPostStartHook`). Mirrors upstream `pkg/kubelet/events`.
pub const FAILED_POST_START_HOOK: &str = "FailedPostStartHook";
/// A preStop lifecycle hook failed (`FailedPreStopHook`).
pub const FAILED_PRE_STOP_HOOK: &str = "FailedPreStopHook";
/// Container start is in back-off (`BackOffStartContainer`).
pub const BACK_OFF_START_CONTAINER: &str = "BackOff";
/// A liveness/readiness/startup probe failed (`ContainerUnhealthy`).
pub const CONTAINER_UNHEALTHY: &str = "Unhealthy";
/// A probe succeeded with warning (`ContainerProbeWarning`).
pub const CONTAINER_PROBE_WARNING: &str = "ProbeWarning";

/// A node filesystem resize failed (`FileSystemResizeFailed`,
/// `pkg/kubelet/events/event.go:67`).
pub const FILE_SYSTEM_RESIZE_FAILED: &str = "FileSystemResizeFailed";
/// A volume resize failed (`VolumeResizeFailed`,
/// `pkg/kubelet/events/event.go:65`).
pub const VOLUME_RESIZE_FAILED: &str = "VolumeResizeFailed";
/// A node filesystem resize succeeded (`FileSystemResizeSuccess`,
/// `pkg/kubelet/events/event.go:69`; the reason string is
/// `FileSystemResizeSuccessful`).
pub const FILE_SYSTEM_RESIZE_SUCCESS: &str = "FileSystemResizeSuccessful";

/// A pod cannot be started while the network is not ready (`NetworkNotReady`,
/// `pkg/kubelet/events/event.go:93`).
pub const NETWORK_NOT_READY: &str = "NetworkNotReady";
/// FailedValidation (`pkg/kubelet/events/event.go`).
pub const FAILED_VALIDATION: &str = "FailedValidation";

/// The fsGroup ownership change of a volume is slow
/// (`VolumePermissionChangeInProgress`, `pkg/kubelet/events/event.go:68`).
pub const VOLUME_PERMISSION_CHANGE_IN_PROGRESS: &str = "VolumePermissionChangeInProgress";

/// The component name the kubelet stamps on every event it sources.
pub const KUBELET_COMPONENT: &str = "kubelet";

/// Build the `involvedObject` reference for a pod-scoped event.
pub fn pod_object_reference(pod: &Pod) -> ObjectReference {
    let namespace = pod.metadata.namespace.clone().unwrap_or_default();
    ObjectReference {
        kind: Some("Pod".to_string()),
        namespace: Some(namespace),
        name: Some(pod.metadata.name.clone()),
        uid: Some(pod.metadata.uid.clone()),
        api_version: Some("v1".to_string()),
        resource_version: pod.metadata.resource_version.clone(),
        field_path: None,
    }
}

/// `spec.containers{<name>}` — the upstream `fieldPath` form that pins a
/// container-scoped event to a specific container in `kubectl describe`.
pub fn container_field_path(container_name: &str) -> String {
    format!("spec.containers{{{}}}", container_name)
}

/// Build the `involvedObject` reference for a container-scoped event: the pod
/// reference with `fieldPath` set to the container.
pub fn container_object_reference(pod: &Pod, container_name: &str) -> ObjectReference {
    let mut object_ref = pod_object_reference(pod);
    object_ref.field_path = Some(container_field_path(container_name));
    object_ref
}

/// Emit a kubelet lifecycle event through the shared recorder.
///
/// `container_name = Some(name)` scopes the event to a container (sets
/// `fieldPath`); `None` scopes it to the pod. The recorder applies the
/// correlator (spam-filter + aggregation + count) before persisting.
///
/// Taking the recorder explicitly (rather than reaching through a
/// `ContainerRuntime`, which needs a live Docker connection) keeps this
/// unit-testable against an in-memory backend.
pub async fn emit_lifecycle_event<S: Storage + ?Sized>(
    recorder: &EventRecorder<S>,
    pod: &Pod,
    container_name: Option<&str>,
    reason: &str,
    event_type: EventType,
    message: &str,
) -> kubernetes_rs_common::Result<()> {
    let (involved, source) = lifecycle_event_target(pod, container_name);
    recorder
        .event(&involved, &source, event_type, reason, message)
        .await
}

/// [`emit_lifecycle_event`] without waiting for the API server
/// ([`EventRecorder::queue_event`]).
pub fn queue_lifecycle_event<S: Storage + ?Sized + 'static>(
    recorder: &EventRecorder<S>,
    pod: &Pod,
    container_name: Option<&str>,
    reason: &str,
    event_type: EventType,
    message: &str,
) {
    let (involved, source) = lifecycle_event_target(pod, container_name);
    recorder.queue_event(&involved, &source, event_type, reason, message);
}

/// The `involvedObject` and source of a kubelet lifecycle event.
fn lifecycle_event_target(
    pod: &Pod,
    container_name: Option<&str>,
) -> (ObjectReference, EventSource) {
    let involved = match container_name {
        Some(name) => container_object_reference(pod, name),
        None => pod_object_reference(pod),
    };
    let source = EventSource {
        component: KUBELET_COMPONENT.to_string(),
        host: pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.clone())
            .filter(|n| !n.is_empty()),
    };
    (involved, source)
}

// --- Pod resize events (pkg/kubelet/events/resize.go, release-1.35) ---

/// ResizeDeferred (`pkg/kubelet/events/event.go:37-41`).
pub const RESIZE_DEFERRED: &str = "ResizeDeferred";
/// ResizeInfeasible.
pub const RESIZE_INFEASIBLE: &str = "ResizeInfeasible";
/// ResizeCompleted.
pub const RESIZE_COMPLETED: &str = "ResizeCompleted";
/// ResizeStarted.
pub const RESIZE_STARTED: &str = "ResizeStarted";
/// ResizeError.
pub const RESIZE_ERROR: &str = "ResizeError";

/// View of a container's resources for the resize summary. Field order and
/// omission rules mirror upstream's `containerAllocation` / `v1.ResourceRequirements`:
/// `resources` is always present (a struct is never omitempty), `limits` and
/// `requests` are omitted when empty (Go's `omitempty` on a map omits empty
/// maps), and `claims` is omitted when empty. Values are verbatim strings,
/// not canonicalized quantities; map keys are sorted (BTreeMap iteration),
/// as Go's `json.Marshal` sorts map keys.
#[derive(Debug, serde::Serialize)]
struct ResourceRequirementsView<'a> {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    limits: BTreeMap<&'a str, &'a str>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    requests: BTreeMap<&'a str, &'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    claims: Vec<ResourceClaimView<'a>>,
}

#[derive(Debug, serde::Serialize)]
struct ResourceClaimView<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    request: Option<&'a str>,
}

#[derive(Debug, serde::Serialize)]
struct ContainerAllocationView<'a> {
    name: &'a str,
    resources: ResourceRequirementsView<'a>,
}

#[derive(Debug, serde::Serialize)]
struct PodResourceSummary<'a> {
    #[serde(skip_serializing_if = "Vec::is_empty", rename = "initContainers")]
    init_containers: Vec<ContainerAllocationView<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty", rename = "containers")]
    containers: Vec<ContainerAllocationView<'a>>,
    generation: i64,
    #[serde(skip_serializing_if = "str::is_empty")]
    error: &'a str,
}

fn resource_requirements_view<'a>(
    resources: Option<&'a ResourceRequirements>,
) -> ResourceRequirementsView<'a> {
    let Some(r) = resources else {
        return ResourceRequirementsView {
            limits: BTreeMap::new(),
            requests: BTreeMap::new(),
            claims: Vec::new(),
        };
    };
    let limits: BTreeMap<&str, &str> = r
        .limits
        .iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let requests: BTreeMap<&str, &str> = r
        .requests
        .iter()
        .flatten()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let claims: Vec<ResourceClaimView<'a>> = r
        .claims
        .iter()
        .flatten()
        .map(|c| ResourceClaimView {
            name: c.name.as_str(),
            request: c.request.as_deref(),
        })
        .collect();
    ResourceRequirementsView {
        limits,
        requests,
        claims,
    }
}

/// `makeResourceSummaryFromSpec` (pkg/kubelet/events/resize.go): the desired
/// resources from the podspec as a JSON string. Iterates init containers
/// (no restartability filter, no ephemeral containers) then containers, via
/// `podutil.ContainerIter(InitContainers|Containers)`.
pub fn make_resource_summary_from_spec(
    pod: &Pod,
    generation: i64,
    error_message: &str,
) -> serde_json::Result<String> {
    let mut init_containers = Vec::new();
    let mut containers = Vec::new();
    if let Some(spec) = pod.spec.as_ref() {
        for c in spec.init_containers.iter().flatten() {
            init_containers.push(ContainerAllocationView {
                name: c.name.as_str(),
                resources: resource_requirements_view(c.resources.as_ref()),
            });
        }
        for c in spec.containers.iter() {
            containers.push(ContainerAllocationView {
                name: c.name.as_str(),
                resources: resource_requirements_view(c.resources.as_ref()),
            });
        }
    }
    let summary = PodResourceSummary {
        init_containers,
        containers,
        generation,
        error: error_message,
    };
    serde_json::to_string(&summary).map(|s| go_json_html_escape(&s))
}

/// Go's `json.Marshal` escapes `<`, `>`, `&`, U+2028 and U+2029 inside
/// strings (`encoding/json` `escapeHTML` default), so
/// `makeResourceSummaryFromSpec` (events/resize.go:75) emits them as
/// `\u003c` and friends; serde_json does not. In compact JSON these
/// characters only occur inside string literals, so a plain replace is exact.
fn go_json_html_escape(s: &str) -> String {
    s.replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

fn pod_resize_message(pod: &Pod, generation: i64, error_message: &str, prefix: &str) -> String {
    match make_resource_summary_from_spec(pod, generation, error_message) {
        Ok(s) => format!("{prefix}: {s}"),
        Err(_) => prefix.to_string(),
    }
}

/// `PodResizeCompletedMsg` (pkg/kubelet/events/resize.go).
pub fn pod_resize_completed_msg(pod: &Pod, generation: i64) -> String {
    pod_resize_message(pod, generation, "", "Pod resize completed")
}

/// `PodResizeStartedMsg`.
pub fn pod_resize_started_msg(pod: &Pod, generation: i64) -> String {
    pod_resize_message(pod, generation, "", "Pod resize started")
}

/// `PodResizeErrorMsg`.
pub fn pod_resize_error_msg(pod: &Pod, generation: i64, error_message: &str) -> String {
    pod_resize_message(pod, generation, error_message, "Pod resize error")
}

/// `PodResizePendingMsg`.
pub fn pod_resize_pending_msg(pod: &Pod, reason: &str, message: &str, generation: i64) -> String {
    let prefix = format!("Pod resize {reason}");
    pod_resize_message(pod, generation, message, &prefix)
}

/// Async sink for kubelet events. Decouples the allocation manager from the
/// concrete [`EventRecorder`] so the manager stays unit-testable against an
/// in-memory backend; production uses [`RecorderEventSink`].
#[async_trait::async_trait]
pub trait EventSink: Send + Sync {
    async fn event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> kubernetes_rs_common::Result<()>;
}

/// The one event recorder every kubelet component records through.
///
/// Upstream builds a single recorder, `makeEventRecorder`
/// (`cmd/kubelet/app/server.go:565-581`), from `kubeDeps.EventClient` and hands
/// that same `kubeDeps.Recorder` to every component: `NewIssuingManager`
/// (`pkg/kubelet/kubelet.go:956-960`), `NewVolumeManager` (`:996-1006`), the
/// allocation manager and the rest. All their event traffic therefore goes
/// through the event client and its limiter (`eventRecordQPS`/`eventBurst`).
///
/// kubernetes-rs builds those components in `Kubelet::new_with_eviction`,
/// before `Kubelet::with_event_storage` supplies the event backend, so they
/// hold this cell and resolve the recorder when an event is recorded. A clone of
/// an [`EventRecorder`] shares its correlator (spam filter and aggregation), so
/// `get` hands out clones of the one stored recorder rather than building a
/// recorder per event.
pub struct SharedEventRecorder<S: Storage + ?Sized>(std::sync::RwLock<EventRecorder<S>>);

impl<S: Storage + ?Sized> SharedEventRecorder<S> {
    pub fn new(recorder: EventRecorder<S>) -> Arc<Self> {
        Arc::new(Self(std::sync::RwLock::new(recorder)))
    }

    /// Point every holder at `recorder` (the event client's recorder).
    pub fn set(&self, recorder: EventRecorder<S>) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = recorder;
    }

    /// The current recorder; clones share its correlator.
    pub fn get(&self) -> EventRecorder<S> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

#[async_trait::async_trait]
impl<S: Storage + ?Sized + 'static> EventSink for SharedEventRecorder<S> {
    async fn event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> kubernetes_rs_common::Result<()> {
        self.get()
            .event(involved, source, event_type, reason, message)
            .await
    }
}

/// [`EventSink`] adapter over the shared [`EventRecorder`].
pub struct RecorderEventSink<S: Storage + ?Sized>(pub Arc<EventRecorder<S>>);

#[async_trait::async_trait]
impl<S: Storage + ?Sized> EventSink for RecorderEventSink<S> {
    async fn event(
        &self,
        involved: &ObjectReference,
        source: &EventSource,
        event_type: EventType,
        reason: &str,
        message: &str,
    ) -> kubernetes_rs_common::Result<()> {
        self.0
            .event(involved, source, event_type, reason, message)
            .await
    }
}

/// Emit a pod-scoped resize event through the sink. Errors are logged at
/// debug level and ignored, mirroring upstream's fire-and-forget event
/// recording.
pub async fn emit_resize_event(
    sink: &dyn EventSink,
    pod: &Pod,
    event_type: EventType,
    reason: &str,
    message: &str,
) {
    let involved = pod_object_reference(pod);
    let source = EventSource {
        component: KUBELET_COMPONENT.to_string(),
        host: pod
            .spec
            .as_ref()
            .and_then(|s| s.node_name.clone())
            .filter(|n| !n.is_empty()),
    };
    if let Err(e) = sink
        .event(&involved, &source, event_type, reason, message)
        .await
    {
        tracing::debug!(error = %e, reason = reason, "failed to emit resize event");
    }
}
