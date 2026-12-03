//! `RealPodControl` create/delete (`pkg/controller/controller_utils.go`).
//!
//! Ported: `validateControllerRef` (:520-537), `CreatePods` /
//! `CreatePodsWithGenerateName` (:539-555), `createPods` (:587-609) and
//! `DeletePod` (:611-629), with the event reasons of :414-433. The API client
//! and the event recorder are traits so the control can be driven by a fake;
//! `GetPodFromTemplate` is [`super::controller_utils::get_pod_from_template`].
//!
//! Not ported: `PatchPod` (adoption/release patches) and the
//! `controllerObject` accessor error (the parent's name is passed directly).

use super::controller_utils::get_pod_from_template;
use kubernetes_rs_common::resources::{Pod, PodTemplateSpec};
use kubernetes_rs_common::types::OwnerReference;

pub const FAILED_CREATE_POD_REASON: &str = "FailedCreate";
pub const SUCCESSFUL_CREATE_POD_REASON: &str = "SuccessfulCreate";
pub const FAILED_DELETE_POD_REASON: &str = "FailedDelete";
pub const SUCCESSFUL_DELETE_POD_REASON: &str = "SuccessfulDelete";

/// API failures `RealPodControl` distinguishes.
#[derive(Debug)]
pub enum PodApiError {
    /// `apierrors.IsNotFound`.
    NotFound,
    /// `apierrors.HasStatusCause(err, v1.NamespaceTerminatingCause)`.
    NamespaceTerminating(String),
    Other(String),
}

impl std::fmt::Display for PodApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "not found"),
            Self::NamespaceTerminating(m) | Self::Other(m) => write!(f, "{m}"),
        }
    }
}

/// `KubeClient.CoreV1().Pods(ns)` create/delete.
#[async_trait::async_trait]
pub trait PodApi: Send + Sync {
    async fn create(&self, namespace: &str, pod: &Pod) -> Result<Pod, PodApiError>;
    async fn delete(&self, namespace: &str, name: &str) -> Result<(), PodApiError>;
}

/// `record.EventRecorder.Eventf(object, type, reason, ...)` on the controller.
pub trait EventRecorder: Send + Sync {
    fn event(&self, warning: bool, reason: &str, message: String);
}

/// `validateControllerRef`: error strings match upstream.
pub fn validate_controller_ref(r: Option<&OwnerReference>) -> Result<(), String> {
    let Some(r) = r else {
        return Err("controllerRef is nil".into());
    };
    if r.api_version.is_empty() {
        return Err("controllerRef has empty APIVersion".into());
    }
    if r.kind.is_empty() {
        return Err("controllerRef has empty Kind".into());
    }
    if r.controller != Some(true) {
        return Err("controllerRef.Controller is not set to true".into());
    }
    if r.block_owner_deletion != Some(true) {
        return Err("controllerRef.BlockOwnerDeletion is not set".into());
    }
    Ok(())
}

pub struct RealPodControl<A: PodApi, E: EventRecorder> {
    pub client: A,
    pub recorder: E,
}

impl<A: PodApi, E: EventRecorder> RealPodControl<A, E> {
    pub fn new(client: A, recorder: E) -> Self {
        Self { client, recorder }
    }

    /// `CreatePods`.
    pub async fn create_pods(
        &self,
        namespace: &str,
        template: &PodTemplateSpec,
        parent_name: &str,
        controller_ref: Option<&OwnerReference>,
    ) -> Result<(), String> {
        self.create_pods_with_generate_name(namespace, template, parent_name, controller_ref, "")
            .await
    }

    /// `CreatePodsWithGenerateName`.
    pub async fn create_pods_with_generate_name(
        &self,
        namespace: &str,
        template: &PodTemplateSpec,
        parent_name: &str,
        controller_ref: Option<&OwnerReference>,
        generate_name: &str,
    ) -> Result<(), String> {
        validate_controller_ref(controller_ref)?;
        let mut pod = get_pod_from_template(template, parent_name, controller_ref);
        if !generate_name.is_empty() {
            pod.metadata.generate_name = Some(generate_name.to_string());
        }
        self.create_pod(namespace, &pod).await
    }

    /// `createPods`: no labels is an error; the failure event is skipped when
    /// the namespace is terminating.
    async fn create_pod(&self, namespace: &str, pod: &Pod) -> Result<(), String> {
        if pod.metadata.labels.as_ref().is_none_or(|l| l.is_empty()) {
            return Err("unable to create pods, no labels".into());
        }
        match self.client.create(namespace, pod).await {
            Ok(new_pod) => {
                self.recorder.event(
                    false,
                    SUCCESSFUL_CREATE_POD_REASON,
                    format!("Created pod: {}", new_pod.metadata.name),
                );
                Ok(())
            }
            Err(e) => {
                if !matches!(e, PodApiError::NamespaceTerminating(_)) {
                    self.recorder.event(
                        true,
                        FAILED_CREATE_POD_REASON,
                        format!("Error creating: {e}"),
                    );
                }
                Err(e.to_string())
            }
        }
    }

    /// `DeletePod`: NotFound is returned without an event; other failures
    /// record `FailedDelete` and are wrapped as "unable to delete pods".
    pub async fn delete_pod(&self, namespace: &str, pod_id: &str) -> Result<(), String> {
        match self.client.delete(namespace, pod_id).await {
            Ok(()) => {
                self.recorder.event(
                    false,
                    SUCCESSFUL_DELETE_POD_REASON,
                    format!("Deleted pod: {pod_id}"),
                );
                Ok(())
            }
            Err(PodApiError::NotFound) => Err(PodApiError::NotFound.to_string()),
            Err(e) => {
                self.recorder.event(
                    true,
                    FAILED_DELETE_POD_REASON,
                    format!("Error deleting: {e}"),
                );
                Err(format!("unable to delete pods: {e}"))
            }
        }
    }
}
