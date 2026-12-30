//! Docker container labels that record the Kubernetes pod/container identity.
//!
//! Mirrors the upstream kubelet, which keys the container↔pod relationship on
//! the pod **UID** rather than the pod name. Without these labels, two pods
//! that share a name but differ in UID (e.g. a StatefulSet pod that is evicted
//! and recreated) are indistinguishable to the runtime: the kubelet would
//! happily adopt the previous incarnation's still-running container as if it
//! belonged to the new pod.
//!
//! K8s parity:
//! - `staging/src/k8s.io/kubelet/pkg/types/labels.go` — the label key constants.
//! - `pkg/kubelet/kuberuntime/labels.go` (`newPodLabels`) — population of the
//!   pod identity labels at container/sandbox create time.
//! - `pkg/kubelet/kuberuntime/kuberuntime_manager.go` (`computePodActions`) —
//!   containers belonging to a different pod UID are treated as not-this-pod's
//!   and killed.

use kubernetes_rs_common::resources::pod::{ContainerPort, LifecycleHandler};
use kubernetes_rs_common::resources::{Container, Pod};
use std::collections::HashMap;

/// `io.kubernetes.pod.name` — the pod's `metadata.name`.
pub const POD_NAME_LABEL: &str = "io.kubernetes.pod.name";
/// `io.kubernetes.pod.namespace` — the pod's `metadata.namespace`.
pub const POD_NAMESPACE_LABEL: &str = "io.kubernetes.pod.namespace";
/// `io.kubernetes.pod.uid` — the pod's `metadata.uid`. The identity key.
pub const POD_UID_LABEL: &str = "io.kubernetes.pod.uid";
/// `io.kubernetes.container.name` — the container's name within the pod.
pub const CONTAINER_NAME_LABEL: &str = "io.kubernetes.container.name";

/// The container annotations `restore_pod_from_containers` reads back
/// (`pkg/kubelet/kuberuntime/labels.go:31-42`).
const POD_DELETION_GRACE_PERIOD: &str = "io.kubernetes.pod.deletionGracePeriod";
const POD_TERMINATION_GRACE_PERIOD: &str = "io.kubernetes.pod.terminationGracePeriod";
const CONTAINER_TERMINATION_MESSAGE_PATH: &str = "io.kubernetes.container.terminationMessagePath";
const CONTAINER_TERMINATION_MESSAGE_POLICY: &str =
    "io.kubernetes.container.terminationMessagePolicy";
const CONTAINER_PRE_STOP_HANDLER: &str = "io.kubernetes.container.preStopHandler";
const CONTAINER_PORTS: &str = "io.kubernetes.container.ports";

/// `newContainerAnnotations` (`kuberuntime/labels.go:111-146`): what it takes
/// to kill a container when its pod spec is gone. The hash and restart count
/// annotations have no reader here and are not written.
pub fn container_annotations(pod: &Pod, container: &Container) -> HashMap<String, String> {
    let mut annotations = HashMap::new();
    let mut put = |key: &str, value: String| {
        annotations.insert(key.to_string(), value);
    };
    put(
        CONTAINER_TERMINATION_MESSAGE_PATH,
        container
            .termination_message_path
            .clone()
            .unwrap_or_default(),
    );
    put(
        CONTAINER_TERMINATION_MESSAGE_POLICY,
        container
            .termination_message_policy
            .clone()
            .unwrap_or_default(),
    );
    if let Some(grace) = pod.metadata.deletion_grace_period_seconds {
        put(POD_DELETION_GRACE_PERIOD, grace.to_string());
    }
    let spec = pod.spec.as_ref();
    if let Some(grace) = spec.and_then(|s| s.termination_grace_period_seconds) {
        put(POD_TERMINATION_GRACE_PERIOD, grace.to_string());
    }
    if let Some(pre_stop) = container
        .lifecycle
        .as_ref()
        .and_then(|l| l.pre_stop.as_ref())
    {
        match serde_json::to_string(pre_stop) {
            Ok(raw) => put(CONTAINER_PRE_STOP_HANDLER, raw),
            Err(e) => tracing::error!(
                "unable to marshal the preStop handler of container {}: {e}",
                container.name
            ),
        }
    }
    if let Some(ports) = container.ports.as_ref().filter(|p| !p.is_empty()) {
        match serde_json::to_string(ports) {
            Ok(raw) => put(CONTAINER_PORTS, raw),
            Err(e) => tracing::error!(
                "unable to marshal the ports of container {}: {e}",
                container.name
            ),
        }
    }
    annotations
}

fn parsed<T: serde::de::DeserializeOwned>(
    annotations: &HashMap<String, String>,
    key: &str,
) -> Option<T> {
    let raw = annotations.get(key)?;
    serde_json::from_str(raw)
        .map_err(|e| tracing::error!("unable to get annotation {key} from {raw:?}: {e}"))
        .ok()
}

/// `restoreSpecsFromContainerLabels` (`kuberuntime_container.go:801-841`) for
/// every container of one runtime pod. Not a full spec: only what the kill
/// path reads.
pub fn restore_pod_from_containers(
    namespace: &str,
    name: &str,
    uid: &str,
    containers: &[kubernetes_rs_cri::v1::Container],
) -> serde_json::Result<Pod> {
    let mut specs = Vec::new();
    let (mut deletion_grace, mut termination_grace) = (None::<i64>, None::<i64>);
    for container in containers {
        let Some(container_name) = container.labels.get(CONTAINER_NAME_LABEL) else {
            continue;
        };
        let annotations = &container.annotations;
        deletion_grace = deletion_grace.or_else(|| parsed(annotations, POD_DELETION_GRACE_PERIOD));
        termination_grace =
            termination_grace.or_else(|| parsed(annotations, POD_TERMINATION_GRACE_PERIOD));
        let pre_stop: Option<LifecycleHandler> = parsed(annotations, CONTAINER_PRE_STOP_HANDLER);
        let ports: Option<Vec<ContainerPort>> = parsed(annotations, CONTAINER_PORTS);
        specs.push(serde_json::json!({
            "name": container_name,
            "ports": ports,
            "lifecycle": pre_stop.map(|h| serde_json::json!({ "preStop": h })),
            "terminationMessagePath": annotations.get(CONTAINER_TERMINATION_MESSAGE_PATH),
        }));
    }
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "uid": uid,
            "deletionGracePeriodSeconds": deletion_grace,
        },
        "spec": {
            "containers": specs,
            "terminationGracePeriodSeconds": termination_grace,
        },
    }))
}

/// Build the four upstream pod/container identity labels for a Docker
/// container belonging to `pod`.
///
/// The namespace defaults to `"default"` when unset, matching the rest of the
/// kubelet's namespace handling. The UID is taken verbatim from
/// `pod.metadata.uid` (the API server always assigns one).
pub fn pod_container_labels(pod: &Pod, container_name: &str) -> HashMap<String, String> {
    let namespace = pod.metadata.namespace.as_deref().unwrap_or("default");
    let mut labels = HashMap::with_capacity(4);
    labels.insert(POD_NAME_LABEL.to_string(), pod.metadata.name.clone());
    labels.insert(POD_NAMESPACE_LABEL.to_string(), namespace.to_string());
    labels.insert(POD_UID_LABEL.to_string(), pod.metadata.uid.clone());
    labels.insert(CONTAINER_NAME_LABEL.to_string(), container_name.to_string());
    labels
}

/// Decide whether an existing Docker container is a **stale incarnation of
/// THIS pod** — i.e. its labels positively claim the same pod name AND the
/// same namespace, but carry a pod UID that disagrees with the UID we are
/// currently reconciling.
///
/// Returns `true` only when ALL of:
/// - `pod_uid` is non-empty, AND
/// - the labels' `io.kubernetes.pod.name` equals `pod_name`, AND
/// - the labels' `io.kubernetes.pod.namespace` equals `pod_namespace`, AND
/// - the labels' `io.kubernetes.pod.uid` exists and differs from `pod_uid`.
///
/// Any missing label (legacy containers created before labeling existed, or
/// containers not managed by this kubelet at all) means **NOT stale**: we only
/// ever destroy containers we can positively attribute to a previous
/// incarnation of the exact same namespaced pod. Container names carry no
/// namespace and Docker name filters are substring matches, so name-based
/// matching alone could hit unrelated or cross-namespace pods — the full
/// name+namespace+uid triple is the removal contract.
pub fn is_stale_same_pod_incarnation(
    container_labels: Option<&HashMap<String, String>>,
    pod_name: &str,
    pod_namespace: &str,
    pod_uid: &str,
) -> bool {
    if pod_uid.is_empty() {
        return false;
    }
    let Some(labels) = container_labels else {
        return false;
    };
    if labels.get(POD_NAME_LABEL).map(String::as_str) != Some(pod_name) {
        return false;
    }
    if labels.get(POD_NAMESPACE_LABEL).map(String::as_str) != Some(pod_namespace) {
        return false;
    }
    match labels.get(POD_UID_LABEL) {
        Some(uid) => uid != pod_uid,
        None => false,
    }
}
