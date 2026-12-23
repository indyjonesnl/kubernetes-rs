//! Port of upstream's **NodeRestriction** admission plugin, for pods, PVC
//! status and Nodes.
//!
//! Upstream splits the mirror-pod rules across two components, and both halves
//! are needed for a kubelet to manage the mirror pod of a static pod:
//!
//! * the node's RBAC rules grant `create` and `delete` on `pods` outright
//!   (`plugin/pkg/auth/authorizer/rbac/bootstrappolicy/policy.go:215-217`):
//!
//!   ```go
//!   // Needed for the node to create/delete mirror pods.
//!   // Use the NodeRestriction admission plugin to limit a node to creating/deleting mirror pods bound to itself.
//!   rbacv1helpers.NewRule("create", "delete").Groups(legacyGroup).Resources("pods").RuleOrDie(),
//!   ```
//!
//! * and this plugin narrows them to the node's own mirror pods
//!   (`plugin/pkg/admission/noderestriction/admission.go:252-275`).
//!
//! kubernetes-rs had neither: the authorizer denied node pod writes outright,
//! with a comment saying the grant would be unsafe until this plugin existed
//! (#1721). A real kubelet against our api-server then looped on
//!
//! ```text
//! Failed deleting a mirror pod: Node "…-control-plane" is not authorized to
//! delete pods in namespace kube-system
//! ```
//!
//! so static-pod lifecycle was broken (#1906). This module is the missing half;
//! the authorizer grant is restored alongside it.

use std::collections::BTreeSet;

use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes};
use kubernetes_rs_common::csi_translation::CsiTranslator;
use kubernetes_rs_common::resources::csi::CSIDriver;
use kubernetes_rs_common::resources::pod::Volume;
use kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest;
use kubernetes_rs_common::resources::{
    Node, PersistentVolume, PersistentVolumeClaim, Pod, ServiceAccount, TokenRequest,
};
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_middleware::AuthContext;

/// `api.MirrorPodAnnotationKey` (`pkg/apis/core/annotation_key_constants.go:27`).
pub const MIRROR_POD_ANNOTATION_KEY: &str = "kubernetes.io/config.mirror";

const NODE_USERNAME_PREFIX: &str = "system:node:";
const NODES_GROUP: &str = "system:nodes";

/// `v1.LabelNamespaceNodeRestriction`
/// (`staging/src/k8s.io/api/core/v1/well_known_labels.go`).
const LABEL_NAMESPACE_NODE_RESTRICTION: &str = "node-restriction.kubernetes.io";

/// `kubeletLabels` (`kubelet/pkg/apis/well_known_labels.go:35-48`).
const KUBELET_LABELS: &[&str] = &[
    "kubernetes.io/hostname",
    "topology.kubernetes.io/zone",
    "topology.kubernetes.io/region",
    "failure-domain.beta.kubernetes.io/zone",
    "failure-domain.beta.kubernetes.io/region",
    "beta.kubernetes.io/instance-type",
    "node.kubernetes.io/instance-type",
    "kubernetes.io/os",
    "kubernetes.io/arch",
    "beta.kubernetes.io/os",
    "beta.kubernetes.io/arch",
];

/// `kubeletLabelNamespaces` (`well_known_labels.go:50-53`).
const KUBELET_LABEL_NAMESPACES: &[&str] = &["kubelet.kubernetes.io", "node.kubernetes.io"];

/// `DefaultNodeIdentifier.NodeIdentity` (`pkg/auth/nodeidentifier/default.go:42-60`):
/// the username must carry the `system:node:` prefix **and** the user must be in
/// the `system:nodes` group. A username alone is not an identity — anyone able
/// to mint a token with that name would otherwise inherit the node's rules.
pub fn node_identity(auth: &AuthContext) -> Option<String> {
    let name = auth.user.username.strip_prefix(NODE_USERNAME_PREFIX)?;
    if !auth.user.groups.iter().any(|g| g == NODES_GROUP) {
        return None;
    }
    if name.is_empty() {
        return None;
    }
    Some(name.to_string())
}

/// The node the plugin restricts this request to, `None` for a non-node.
/// `Plugin.Admit` (`admission.go:171-183`): a user with the node prefix and
/// group but no node name after it is refused outright ("disallow requests we
/// cannot match to a particular node").
fn restricted_node(auth: &AuthContext) -> Result<Option<String>> {
    if auth.user.username == NODE_USERNAME_PREFIX
        && auth.user.groups.iter().any(|g| g == NODES_GROUP)
    {
        return Err(Error::Forbidden(format!(
            "could not determine node from user {:?}",
            auth.user.username
        )));
    }
    Ok(node_identity(auth))
}

/// `admitNode` (`admission.go:501-566`): a node may only write its own Node
/// object, and may not use that to widen what is scheduled onto it or what it
/// may read. `name` is the request's object name; `obj` is the incoming object
/// (absent on DELETE) and `old` the stored one (absent unless UPDATE).
pub fn admit_node(
    auth: &AuthContext,
    name: &str,
    obj: Option<&Node>,
    old: Option<&Node>,
) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if name != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} is not allowed to modify node {name:?}"
        )));
    }
    let Some(node) = obj else {
        return Ok(());
    };
    let config_source = |n: &Node| n.spec.as_ref().and_then(|s| s.config_source.clone());
    match old {
        None => {
            // We scope node access to things listed in the Node.Spec, so
            // allowing this would allow a view escalation.
            if config_source(node).is_some() {
                return Err(Error::Forbidden(format!(
                    "node {node_name:?} is not allowed to create pods with a non-nil configSource"
                )));
            }
            let forbidden = forbidden_labels(modified_labels(node, None));
            if !forbidden.is_empty() {
                return Err(Error::Forbidden(format!(
                    "node {node_name:?} is not allowed to set the following labels: {}",
                    forbidden.join(", ")
                )));
            }
        }
        Some(old) => {
            // Only a non-nil new value is checked: old kubelets might drop
            // the field during a status update.
            let new_source = config_source(node);
            if new_source.is_some()
                && serde_json::to_value(new_source)? != serde_json::to_value(config_source(old))?
            {
                return Err(Error::Forbidden(format!(
                    "node {node_name:?} is not allowed to update configSource to a new non-nil configSource"
                )));
            }
            // `apiequality.Semantic.DeepEqual` equates nil and empty slices.
            let taints = |n: &Node| {
                n.spec
                    .as_ref()
                    .and_then(|s| s.taints.clone())
                    .unwrap_or_default()
            };
            if serde_json::to_value(taints(node))? != serde_json::to_value(taints(old))? {
                return Err(Error::Forbidden(format!(
                    "node {node_name:?} is not allowed to modify taints"
                )));
            }
            let owners = |n: &Node| n.metadata.owner_references.clone().unwrap_or_default();
            if serde_json::to_value(owners(node))? != serde_json::to_value(owners(old))? {
                return Err(Error::Forbidden(format!(
                    "node {node_name:?} is not allowed to modify ownerReferences"
                )));
            }
            let forbidden = forbidden_labels(modified_labels(node, Some(old)));
            if !forbidden.is_empty() {
                return Err(Error::Forbidden(format!(
                    "is not allowed to modify labels: {}",
                    forbidden.join(", ")
                )));
            }
        }
    }
    Ok(())
}

/// `getModifiedLabels` (`admission.go:568-583`), sorted as `sets.List` is.
fn modified_labels(new: &Node, old: Option<&Node>) -> BTreeSet<String> {
    let new = new.metadata.labels.as_ref();
    let old = old.and_then(|n| n.metadata.labels.as_ref());
    let new_keys = new.into_iter().flat_map(|m| m.keys());
    let old_keys = old.into_iter().flat_map(|m| m.keys());
    new_keys
        .chain(old_keys)
        .filter(|k| new.and_then(|m| m.get(*k)) != old.and_then(|m| m.get(*k)))
        .cloned()
        .collect()
}

/// `getForbiddenLabels` (`admission.go:602-621`).
fn forbidden_labels(modified: BTreeSet<String>) -> Vec<String> {
    modified
        .into_iter()
        .filter(|label| {
            let namespace = label_namespace(label);
            // kubelets may not set node-restriction labels, nor unknown
            // kubernetes.io / k8s.io ones.
            in_domain(namespace, LABEL_NAMESPACE_NODE_RESTRICTION)
                || (is_kubernetes_label(namespace) && !is_kubelet_label(label))
        })
        .collect()
}

/// `getLabelNamespace` (`admission.go:594-599`).
fn label_namespace(key: &str) -> &str {
    key.split_once('/').map_or("", |(namespace, _)| namespace)
}

/// `namespace == domain || strings.HasSuffix(namespace, "."+domain)`.
fn in_domain(namespace: &str, domain: &str) -> bool {
    namespace
        .strip_suffix(domain)
        .is_some_and(|prefix| prefix.is_empty() || prefix.ends_with('.'))
}

/// `isKubernetesLabel` (`admission.go:583-592`).
fn is_kubernetes_label(namespace: &str) -> bool {
    in_domain(namespace, "kubernetes.io") || in_domain(namespace, "k8s.io")
}

/// `kubeletapis.IsKubeletLabel`
/// (`staging/src/k8s.io/kubelet/pkg/apis/well_known_labels.go:35-81`).
fn is_kubelet_label(key: &str) -> bool {
    KUBELET_LABELS.contains(&key)
        || KUBELET_LABEL_NAMESPACES
            .iter()
            .any(|allowed| in_domain(label_namespace(key), allowed))
}

fn spec_node_name(pod: &Pod) -> &str {
    pod.spec
        .as_ref()
        .and_then(|s| s.node_name.as_deref())
        .unwrap_or("")
}

/// `admitPod`, `admission.Create` branch — `admitPodCreate`
/// (`admission.go:277-340`). A non-node request is not this plugin's business
/// and passes through.
pub async fn admit_pod_create<S>(storage: &S, auth: &AuthContext, pod: &Pod) -> Result<()>
where
    S: kubernetes_rs_storage::Storage,
{
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };

    // only allow nodes to create mirror pods
    if !pod
        .metadata
        .annotations
        .as_ref()
        .is_some_and(|a| a.contains_key(MIRROR_POD_ANNOTATION_KEY))
    {
        return Err(Error::Forbidden(format!(
            "pod does not have {MIRROR_POD_ANNOTATION_KEY:?} annotation, node {node_name:?} can only create mirror pods"
        )));
    }

    // only allow nodes to create a pod bound to itself
    if spec_node_name(pod) != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only create pods with spec.nodeName set to itself"
        )));
    }

    check_owner_references(storage, &node_name, &pod.metadata).await?;

    // don't allow a node to create a pod that references any other API objects
    if let Some(resource) = api_object_reference(pod) {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can not create pods that reference {resource:?}"
        )));
    }

    Ok(())
}

/// The owner-reference half of `admitPodCreate` (`admission.go:293-324`): zero
/// or one reference, and the one must be this node, as controller, without
/// `blockOwnerDeletion`, with a matching uid.
async fn check_owner_references<S>(storage: &S, node_name: &str, meta: &ObjectMeta) -> Result<()>
where
    S: kubernetes_rs_storage::Storage,
{
    let owners = meta.owner_references.as_deref().unwrap_or(&[]);
    if owners.len() > 1 {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only create pods with a single owner reference set to itself"
        )));
    }
    let Some(owner) = owners.first() else {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only create pods with an owner reference set to itself"
        )));
    };

    if owner.api_version != "v1" || owner.kind != "Node" || owner.name != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only create pods with an owner reference set to itself"
        )));
    }
    if owner.controller != Some(true) {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only create pods with a controller owner reference set to itself"
        )));
    }
    if owner.block_owner_deletion == Some(true) {
        return Err(Error::Forbidden(format!(
            "node {node_name} must not set blockOwnerDeletion on an owner reference"
        )));
    }

    // Verify the node UID.
    let node_key = kubernetes_rs_storage::build_key("nodes", None, node_name);
    let node: kubernetes_rs_common::resources::Node = storage.get(&node_key).await?;
    if owner.uid != node.metadata.uid {
        return Err(Error::Forbidden(format!(
            "node {} UID mismatch: expected {} got {}",
            node_name, owner.uid, node.metadata.uid
        )));
    }
    Ok(())
}

/// `admitPod`, `admission.Delete` branch (`admission.go:257-270`):
///
/// ```go
/// // only allow a node to delete a pod bound to itself
/// if existingPod.Spec.NodeName != nodeName {
///     return admission.NewForbidden(a, fmt.Errorf("node %q can only delete pods with spec.nodeName set to itself", nodeName))
/// }
/// ```
///
/// Note it is the *stored* pod that decides, and that mirror-ness is not part
/// of the delete rule — a node may delete any pod bound to it.
pub fn admit_pod_delete(auth: &AuthContext, name: &str, existing: &Pod) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    // `Pods(namespace).Get(a.GetName())` (`:256-261`): DELETECOLLECTION has no
    // request name, so the lookup finds nothing.
    if name.is_empty() {
        return Err(kubernetes_rs_apiserver_registry::rest::not_found(
            &kubernetes_rs_apiserver_registry::rest::GroupResource::new("", "pods"),
            name,
        ));
    }
    if spec_node_name(existing) != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only delete pods with spec.nodeName set to itself"
        )));
    }
    Ok(())
}

/// `admitPod`'s `default` branch (`admission.go:272-274`): a node may only
/// create and delete pods, so any other operation on the pod itself is refused.
pub fn admit_pod_update(auth: &AuthContext) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    Err(Error::Forbidden(format!(
        "unexpected operation \"UPDATE\", node {node_name:?} can only create and delete mirror pods"
    )))
}

/// The subresource switch's `default` branch (`admission.go:203-212`).
pub fn admit_pod_other_subresource(auth: &AuthContext, subresource: &str) -> Result<()> {
    if restricted_node(auth)?.is_none() {
        return Ok(());
    }
    Err(Error::Forbidden(format!(
        "unexpected pod subresource {subresource:?}, only 'status' and 'eviction' are allowed"
    )))
}

/// The `default:` branches of `admitPodStatus`, `admitPodEviction` and
/// `admitPVCStatus` (`admission.go:367-368`, `:442-443`, `:496-497`): each
/// handles one operation and refuses the others. `quoted` follows the
/// function's format verb (`%q` for the first and last, `%s` for eviction).
pub fn admit_unexpected_operation(auth: &AuthContext, operation: &str, quoted: bool) -> Result<()> {
    if restricted_node(auth)?.is_none() {
        return Ok(());
    }
    Err(Error::Forbidden(if quoted {
        format!("unexpected operation {operation:?}")
    } else {
        format!("unexpected operation {operation}")
    }))
}

/// `admitPodStatus` (`admission.go:338-370`): a node may only update the status
/// of a pod bound to it, and may not change labels or the resource claim
/// statuses through it.
pub fn admit_pod_status(auth: &AuthContext, old: &Pod, new: &Pod) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if spec_node_name(old) != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} can only update pod status for pods with spec.nodeName set to itself"
        )));
    }
    // `labels.Equals` treats a nil and an empty map alike.
    let labels = |p: &Pod| p.metadata.labels.clone().unwrap_or_default();
    if labels(old) != labels(new) {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} cannot update labels through pod status"
        )));
    }
    // `resourceClaimStatusesEqual` (`:372-393`).
    let claims = |p: &Pod| {
        p.status
            .as_ref()
            .and_then(|s| s.resource_claim_statuses.clone())
            .unwrap_or_default()
    };
    if claims(old) != claims(new) {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} cannot update resource claim statues"
        )));
    }
    // `extendedResourceClaimStatusEqual` (`:395-409`).
    let extended = |p: &Pod| {
        p.status
            .as_ref()
            .and_then(|s| s.extended_resource_claim_status.as_ref())
            .map(serde_json::to_value)
            .transpose()
    };
    if extended(old)? != extended(new)? {
        return Err(Error::Forbidden(format!(
            "node {node_name:?} cannot update extended resource claim status"
        )));
    }
    Ok(())
}

/// `admitPodEviction` (`admission.go:411-445`): a node may only evict a pod
/// bound to itself. `name` is the pod the Eviction names.
pub async fn admit_pod_eviction<S>(
    storage: &S,
    auth: &AuthContext,
    namespace: &str,
    name: &str,
) -> Result<()>
where
    S: kubernetes_rs_storage::Storage,
{
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if name.is_empty() {
        return Err(Error::Forbidden(
            "could not determine pod from request data".to_string(),
        ));
    }
    let key = kubernetes_rs_storage::build_key("pods", Some(namespace), name);
    let existing: Pod = storage.get(&key).await.map_err(|e| match e {
        Error::NotFound(_) => kubernetes_rs_apiserver_registry::rest::not_found(
            &kubernetes_rs_apiserver_registry::rest::GroupResource::new("", "pods"),
            name,
        ),
        other => Error::Forbidden(other.to_string()),
    })?;
    if spec_node_name(&existing) != node_name {
        return Err(Error::Forbidden(format!(
            "node {node_name} can only evict pods with spec.nodeName set to itself"
        )));
    }
    Ok(())
}

/// The `pvcResource` case of `Admit` for anything but `/status`
/// (`admission.go:217-223`).
pub fn admit_pvc_non_status(auth: &AuthContext) -> Result<()> {
    if restricted_node(auth)?.is_none() {
        return Ok(());
    }
    Err(Error::Forbidden("may only update PVC status".to_string()))
}

/// `admitPVCStatus` (`admission.go:447-499`): through `/status` a node may only
/// change the capacity, conditions and the resize bookkeeping.
/// `RecoverVolumeExpansionFailure` is GA and locked on in 1.35, so
/// `allocatedResources` and `allocatedResourceStatuses` are always among them.
pub fn admit_pvc_status(
    auth: &AuthContext,
    old: &PersistentVolumeClaim,
    new: &PersistentVolumeClaim,
) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    let comparable = |pvc: &PersistentVolumeClaim| {
        let mut pvc = pvc.clone();
        // Upstream compares internal objects, which carry no TypeMeta. The
        // new object may leave resourceVersion empty (unconditional update).
        pvc.type_meta = Default::default();
        pvc.metadata.resource_version = None;
        pvc.metadata.managed_fields = None;
        if let Some(status) = pvc.status.as_mut() {
            status.capacity = None;
            status.conditions = None;
            status.allocated_resources = None;
            status.allocated_resource_statuses = None;
        }
        serde_json::to_value(pvc)
    };
    if comparable(old)? != comparable(new)? {
        // Upstream appends a Go `diff.Diff` of the two objects, not reproduced.
        return Err(Error::Forbidden(format!(
            "node {node_name:?} is not allowed to update fields other than status.quantity and status.conditions"
        )));
    }
    Ok(())
}

/// `api.NamespaceNodeLease`.
const NAMESPACE_NODE_LEASE: &str = "kube-node-lease";

/// `admitLease` (`admission.go:897-920`). `name` is the proposed object's name
/// on create and the request's otherwise.
pub fn admit_lease(auth: &AuthContext, namespace: &str, name: &str) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if namespace != NAMESPACE_NODE_LEASE {
        return Err(Error::Forbidden(format!(
            "can only access leases in the {NAMESPACE_NODE_LEASE:?} system namespace"
        )));
    }
    if name != node_name {
        return Err(Error::Forbidden(
            "can only access node lease with the same name as the requesting node".to_string(),
        ));
    }
    Ok(())
}

/// `admitCSINode` (`admission.go:922-940`).
pub fn admit_csi_node(auth: &AuthContext, name: &str) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if name != node_name {
        return Err(Error::Forbidden(
            "can only access CSINode with the same name as the requesting node".to_string(),
        ));
    }
    Ok(())
}

/// `admitResourceSlice` (`admission.go:942-972`), for the two operations it
/// checks: `verb` is `create` or `delete` and `slice_node` the `spec.nodeName`
/// of the created or deleted slice. Updates are the node authorizer's.
pub fn admit_resource_slice(
    auth: &AuthContext,
    verb: &str,
    slice_node: Option<&str>,
) -> Result<()> {
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    if slice_node != Some(node_name.as_str()) {
        return Err(Error::Forbidden(format!(
            "can only {verb} ResourceSlice with the same NodeName as the requesting node"
        )));
    }
    Ok(())
}

/// `admitCSR` (`admission.go:974-1000`), on CREATE: a node asking a kubelet
/// signer for a certificate must ask for its own name. `common_name` parses
/// the request. The `AllowInsecureKubeletCertificateSigningRequests` gate
/// (`:240-244`) skips the check.
pub fn admit_csr(
    auth: &AuthContext,
    signer_name: &str,
    common_name: impl FnOnce() -> std::result::Result<String, String>,
) -> Result<()> {
    use kubernetes_rs_common::feature_gates::gate_enabled;
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };
    // `certapi.KubeletServingSignerName`, `KubeAPIServerClientKubeletSignerName`.
    if gate_enabled("AllowInsecureKubeletCertificateSigningRequests") == Some(true)
        || !matches!(
            signer_name,
            "kubernetes.io/kubelet-serving" | "kubernetes.io/kube-apiserver-client-kubelet"
        )
    {
        return Ok(());
    }
    let common_name =
        common_name().map_err(|e| Error::Forbidden(format!("unable to parse csr: {e}")))?;
    if common_name != format!("{NODE_USERNAME_PREFIX}{node_name}") {
        return Err(Error::Forbidden(format!(
            "can only create a node CSR with CN={NODE_USERNAME_PREFIX}{node_name}"
        )));
    }
    Ok(())
}

/// `admitPodCertificateRequest` (`plugin/pkg/admission/noderestriction/
/// admission.go:820-895`), dispatched from `Admit` at `admission.go:228-229`.
///
/// Upstream's first check, `!p.podCertificateRequestsEnabled` -> "PodCertificateRequest
/// feature gate is disabled" (`:821-823`), has no counterpart: the resource is
/// only served when the gate is on (`handlers/podcertificaterequest.rs`), so
/// it is unreachable for a request that got this far.
///
/// Upstream's plain (non-Forbidden) errors mark failures that informer lag can
/// cause, so that a retry may succeed (`:845-847`, `:852-853`, `:858-860`,
/// `:865-866`, `:882-885`, `:890-891`); they map to `Error::Internal` here.
pub async fn admit_pod_certificate_request<S>(
    storage: &S,
    auth: &AuthContext,
    create: bool,
    subresource: Option<&str>,
    namespace: &str,
    req: &PodCertificateRequest,
) -> Result<()>
where
    S: kubernetes_rs_storage::Storage,
{
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };

    if !create {
        return Err(Error::Forbidden("unexpected operation".to_string()));
    }
    if let Some(sub) = subresource.filter(|s| !s.is_empty()) {
        return Err(Error::Forbidden(format!("unexpected subresource {sub}")));
    }

    let spec = &req.spec;
    let pod_ref = format!("{namespace}/{}", spec.pod_name);

    // Cross check the node name and node UID with the node that made the request.
    if spec.node_name != node_name {
        return Err(Error::Forbidden(format!(
            "PodCertificateRequest.Spec.NodeName={:?}, which is not the requesting node {node_name:?}",
            spec.node_name
        )));
    }
    let node: Node = match storage
        .get(&kubernetes_rs_storage::build_key(
            "nodes",
            None,
            &spec.node_name,
        ))
        .await
    {
        Ok(n) => n,
        Err(Error::NotFound(_)) => {
            return Err(Error::Internal(format!(
            "while retrieving node {:?} named in the PodCertificateRequest: node {:?} not found",
            spec.node_name, spec.node_name
        )))
        }
        Err(e) => {
            return Err(Error::Forbidden(format!(
                "while retrieving node {:?} named in the PodCertificateRequest: {e}",
                spec.node_name
            )))
        }
    };
    if node.metadata.uid != spec.node_uid {
        return Err(Error::Internal(format!(
            "PodCertificateRequest for pod {pod_ref:?} names node UID {:?}, inconsistent with the running node ({:?})",
            spec.node_uid, node.metadata.uid
        )));
    }

    // Cross-check that the pod is a real pod, running on the node.
    let pod: Pod = match storage
        .get(&kubernetes_rs_storage::build_key(
            "pods",
            Some(namespace),
            &spec.pod_name,
        ))
        .await
    {
        Ok(p) => p,
        Err(Error::NotFound(_)) => {
            return Err(Error::Internal(format!(
                "while retrieving pod {pod_ref:?} named in the PodCertificateRequest: pod {:?} not found",
                spec.pod_name
            )))
        }
        Err(e) => {
            return Err(Error::Forbidden(format!(
                "while retrieving pod {pod_ref:?} named in the PodCertificateRequest: {e}"
            )))
        }
    };
    if spec.pod_uid != pod.metadata.uid {
        return Err(Error::Internal(format!(
            "PodCertificateRequest for pod {pod_ref:?} contains pod UID ({:?}) which differs from running pod {:?}",
            spec.pod_uid, pod.metadata.uid
        )));
    }
    if spec_node_name(&pod) != spec.node_name {
        return Err(Error::Forbidden(format!(
            "pod {pod_ref:?} is not running on node {:?} named in the PodCertificateRequest",
            spec.node_name
        )));
    }

    // Mirror pods don't get pod certificates.
    if pod
        .metadata
        .annotations
        .as_ref()
        .is_some_and(|a| a.contains_key(MIRROR_POD_ANNOTATION_KEY))
    {
        return Err(Error::Forbidden(format!("pod {pod_ref:?} is a mirror pod")));
    }

    let pod_sa = pod
        .spec
        .as_ref()
        .and_then(|s| s.service_account_name.as_deref())
        .unwrap_or("");
    if spec.service_account_name != pod_sa {
        // We can outright forbid because this cannot be caused by informer lag (the UIDs match)
        return Err(Error::Forbidden(format!(
            "PodCertificateRequest for pod {pod_ref:?} contains serviceAccountName ({:?}) that differs from running pod ({pod_sa:?})",
            spec.service_account_name
        )));
    }
    let sa_ref = format!("{namespace}/{}", spec.service_account_name);
    let sa: ServiceAccount = match storage
        .get(&kubernetes_rs_storage::build_key(
            "serviceaccounts",
            Some(namespace),
            &spec.service_account_name,
        ))
        .await
    {
        Ok(sa) => sa,
        Err(Error::NotFound(_)) => {
            return Err(Error::Internal(format!(
                "while retrieving service account {sa_ref:?} named in the PodCertificateRequest: serviceaccount {:?} not found",
                spec.service_account_name
            )))
        }
        Err(e) => {
            return Err(Error::Forbidden(format!(
                "while retrieving service account {sa_ref:?} named in the PodCertificateRequest: {e}"
            )))
        }
    };
    let sa_uid = sa.metadata.uid.as_str();
    if spec.service_account_uid != sa_uid {
        return Err(Error::Internal(format!(
            "PodCertificateRequest for pod {pod_ref:?} names service account UID {:?}, which differs from the running service account ({sa_uid:?})",
            spec.service_account_uid
        )));
    }

    Ok(())
}

/// `admitServiceAccount` (`plugin/pkg/admission/noderestriction/admission.go:623-674`),
/// dispatched from `Admit` at `admission.go:224-225`: a node may only create a
/// `serviceaccounts/token` bound to a pod scheduled on itself. Every other
/// operation or subresource on serviceaccounts is not restricted here.
///
/// Upstream's lister errors map as: NotFound is returned as-is (`:650-652`),
/// anything else is Forbidden (`:653-655`).
///
/// `audience_restriction` is the `ServiceAccountNodeAudienceRestriction` gate
/// (`:111`, pkg/features/kube_features.go:1773-1776, Beta, on since 1.33).
pub async fn admit_service_account_token<S>(
    storage: &S,
    authz: &dyn Authorizer,
    auth: &AuthContext,
    namespace: &str,
    sa_name: &str,
    tr: &TokenRequest,
    audience_restriction: bool,
) -> Result<()>
where
    S: kubernetes_rs_storage::Storage,
{
    let Some(node_name) = restricted_node(auth)? else {
        return Ok(());
    };

    // TokenRequests from a node must have a pod binding. That pod must be
    // scheduled on the node.
    let bound = tr.spec.bound_object_ref.as_ref();
    let get = |f: fn(
        &kubernetes_rs_common::resources::authentication::BoundObjectReference,
    ) -> &Option<String>| {
        bound
            .and_then(|b| f(b).as_deref())
            .unwrap_or("")
            .to_string()
    };
    let api_version = get(|b| &b.api_version);
    let kind = get(|b| &b.kind);
    let ref_name = get(|b| &b.name);
    let ref_uid = get(|b| &b.uid);
    if bound.is_none() || api_version != "v1" || kind != "Pod" || ref_name.is_empty() {
        return Err(Error::Forbidden(
            "node requested token not bound to a pod".to_string(),
        ));
    }
    if ref_uid.is_empty() {
        return Err(Error::Forbidden(
            "node requested token with a pod binding without a uid".to_string(),
        ));
    }
    let pod: Pod = storage
        .get(&kubernetes_rs_storage::build_key(
            "pods",
            Some(namespace),
            &ref_name,
        ))
        .await
        .map_err(|e| match e {
            Error::NotFound(m) => Error::NotFound(m),
            other => Error::Forbidden(other.to_string()),
        })?;
    if ref_uid != pod.metadata.uid {
        return Err(Error::Forbidden(format!(
            "the UID in the bound object reference ({ref_uid}) does not match the UID in record. The object might have been deleted and then recreated"
        )));
    }
    if spec_node_name(&pod) != node_name {
        return Err(Error::Forbidden(
            "node requested token bound to a pod scheduled on a different node".to_string(),
        ));
    }

    if audience_restriction {
        validate_node_service_account_audience(storage, authz, auth, namespace, sa_name, tr, &pod)
            .await
            .map_err(Error::Forbidden)?;
    }
    Ok(())
}

/// `validateNodeServiceAccountAudience` (`admission.go:676-719`).
async fn validate_node_service_account_audience<S>(
    storage: &S,
    authz: &dyn Authorizer,
    auth: &AuthContext,
    namespace: &str,
    sa_name: &str,
    tr: &TokenRequest,
    pod: &Pod,
) -> std::result::Result<(), String>
where
    S: kubernetes_rs_storage::Storage,
{
    let requested_audience = match tr.spec.audiences.len() {
        0 => "",
        1 => tr.spec.audiences[0].as_str(),
        _ => return Err("node may only request 0 or 1 audiences".to_string()),
    };

    let found = pod_references_audience(storage, pod, requested_audience)
        .await
        .map_err(|e| format!("error validating audience {requested_audience:?}: {e}"))?;
    if found {
        return Ok(());
    }

    let user = auth.user.username.as_str();
    let attrs = RequestAttributes::new(
        auth.user.clone(),
        "request-serviceaccounts-token-audience",
        requested_audience,
    )
    .with_namespace(namespace)
    .with_api_group("")
    .with_api_version("v1")
    .with_name(sa_name);

    // An authorizer like RBAC can hit evaluation errors and still allow, so the
    // decision is checked before the error (`admission.go:704-711`).
    match authz.authorize(&attrs).await {
        Ok(Decision::Allow) => Ok(()),
        Ok(Decision::Deny(_)) => Err(format!(
            "audience {requested_audience:?} not found in pod spec volume, {user} is not authorized to request tokens for this audience"
        )),
        Err(e) => Err(format!(
            "audience {requested_audience:?} not found in pod spec volume, error authorizing {user} to request tokens for this audience: {e}"
        )),
    }
}

/// `podReferencesAudience` (`admission.go:721-777`). Errors are aggregated like
/// `utilerrors.NewAggregate`: one error prints bare, several as `[a, b]`.
async fn pod_references_audience<S>(
    storage: &S,
    pod: &Pod,
    audience: &str,
) -> std::result::Result<bool, String>
where
    S: kubernetes_rs_storage::Storage,
{
    let translator = CsiTranslator::new();
    let namespace = pod.metadata.namespace.as_deref().unwrap_or("");
    let mut errs: Vec<String> = Vec::new();

    let volumes: &[Volume] = pod
        .spec
        .as_ref()
        .and_then(|s| s.volumes.as_deref())
        .unwrap_or(&[]);
    for v in volumes {
        if let Some(projected) = v.projected.as_ref() {
            for src in projected.sources.iter().flatten() {
                if let Some(t) = src.service_account_token.as_ref() {
                    if t.audience.as_deref().unwrap_or("") == audience {
                        return Ok(true);
                    }
                }
            }
        }

        // also allow audiences for CSI token requests
        // - pod --> ephemeral --> pvc --> pv --> csi --> driver --> tokenrequest with audience
        // - pod --> pvc --> pv --> csi --> driver --> tokenrequest with audience
        // - pod --> csi --> driver --> tokenrequest with audience
        let driver: std::result::Result<String, String> = if v
            .ephemeral
            .as_ref()
            .is_some_and(|e| e.volume_claim_template.is_some())
        {
            // `ephemeral.VolumeClaimName` (`component-helpers/storage/ephemeral`):
            // `<pod name>-<volume name>`.
            let claim = format!("{}-{}", pod.metadata.name, v.name);
            get_csi_from_pvc(storage, &translator, namespace, &claim).await
        } else if let Some(pvc) = v.persistent_volume_claim.as_ref() {
            get_csi_from_pvc(storage, &translator, namespace, &pvc.claim_name).await
        } else if let Some(csi) = v.csi.as_ref() {
            Ok(csi.driver.clone())
        } else if translator.is_inline_migratable(v) {
            translator
                .translate_in_tree_inline_volume_to_csi(v, namespace)
                .map(|pv| pv.spec.csi.map(|c| c.driver).unwrap_or_default())
        } else {
            Ok(String::new())
        };

        let driver = match driver {
            Ok(d) => d,
            Err(e) => {
                errs.push(e);
                continue;
            }
        };
        if !driver.is_empty() {
            match csi_driver_has_audience(storage, &driver, audience).await {
                Ok(true) => return Ok(true),
                Ok(false) => {}
                Err(e) => errs.push(e),
            }
        }
    }

    match errs.len() {
        0 => Ok(false),
        1 => Err(errs.remove(0)),
        _ => Err(format!("[{}]", errs.join(", "))),
    }
}

/// `getCSIFromPVC` (`admission.go:779-804`): the PVC -> PV -> CSI driver chain,
/// translating an in-tree PV first.
async fn get_csi_from_pvc<S>(
    storage: &S,
    translator: &CsiTranslator,
    namespace: &str,
    claim_name: &str,
) -> std::result::Result<String, String>
where
    S: kubernetes_rs_storage::Storage,
{
    let pvc: PersistentVolumeClaim = storage
        .get(&kubernetes_rs_storage::build_key(
            "persistentvolumeclaims",
            Some(namespace),
            claim_name,
        ))
        .await
        .map_err(|e| e.to_string())?;
    let pv_name = pvc.spec.volume_name.clone().unwrap_or_default();
    let pv: PersistentVolume = storage
        .get(&kubernetes_rs_storage::build_key(
            "persistentvolumes",
            None,
            &pv_name,
        ))
        .await
        .map_err(|e| e.to_string())?;
    if let Some(csi) = pv.spec.csi.as_ref() {
        return Ok(csi.driver.clone());
    }
    if translator.is_pv_migratable(&pv) {
        let translated = translator.translate_in_tree_pv_to_csi(&pv)?;
        if let Some(csi) = translated.spec.csi.as_ref() {
            return Ok(csi.driver.clone());
        }
    }
    Ok(String::new())
}

/// `csiDriverHasAudience` (`admission.go:806-818`).
async fn csi_driver_has_audience<S>(
    storage: &S,
    driver_name: &str,
    audience: &str,
) -> std::result::Result<bool, String>
where
    S: kubernetes_rs_storage::Storage,
{
    let driver: CSIDriver = storage
        .get(&kubernetes_rs_storage::build_key(
            "csidrivers",
            None,
            driver_name,
        ))
        .await
        .map_err(|e| e.to_string())?;
    Ok(driver
        .spec
        .token_requests
        .iter()
        .flatten()
        .any(|t| t.audience == audience))
}

/// `podutil.HasAPIObjectReference` (`pkg/api/pod/util.go:1696-1766`), returning
/// the resource name upstream reports, or `None` when the pod references
/// nothing from the API.
///
/// Upstream also errors on an unknown volume type, which cannot be expressed
/// here: an unknown volume does not decode into our `Volume` at all.
fn api_object_reference(pod: &Pod) -> Option<&'static str> {
    let spec = pod.spec.as_ref()?;

    if spec
        .service_account_name
        .as_deref()
        .is_some_and(|s| !s.is_empty())
    {
        return Some("serviceaccounts");
    }
    if spec
        .image_pull_secrets
        .as_ref()
        .is_some_and(|s| !s.is_empty())
    {
        return Some("secrets");
    }

    // VisitPodSecretNames / VisitPodConfigmapNames over every container class.
    let containers = spec
        .containers
        .iter()
        .chain(spec.init_containers.iter().flatten());
    for c in containers {
        for e in c.env.iter().flatten() {
            let Some(src) = e.value_from.as_ref() else {
                continue;
            };
            if src.secret_key_ref.is_some() {
                return Some("secrets");
            }
            if src.config_map_key_ref.is_some() {
                return Some("configmaps");
            }
        }
        for e in c.env_from.iter().flatten() {
            if e.secret_ref.is_some() {
                return Some("secrets");
            }
            if e.config_map_ref.is_some() {
                return Some("configmaps");
            }
        }
    }

    if spec.resource_claims.as_ref().is_some_and(|c| !c.is_empty()) {
        return Some("resourceclaims");
    }

    for v in spec.volumes.iter().flatten() {
        if v.config_map.is_some() {
            return Some("configmaps (via configmap volumes)");
        }
        if v.secret.is_some() {
            return Some("secrets (via secret volumes)");
        }
        if v.csi.is_some() {
            return Some("csidrivers (via CSI volumes)");
        }
        if v.persistent_volume_claim.is_some() {
            return Some("persistentvolumeclaims");
        }
        if v.ephemeral.is_some() {
            return Some("persistentvolumeclaims (via ephemeral volumes)");
        }
        if let Some(projected) = v.projected.as_ref() {
            for s in projected.sources.iter().flatten() {
                if s.config_map.is_some() {
                    return Some("configmaps (via projected volumes)");
                }
                if s.secret.is_some() {
                    return Some("secrets (via projected volumes)");
                }
                if s.service_account_token.is_some() {
                    return Some("serviceaccounts (via projected volumes)");
                }
                if s.cluster_trust_bundle.is_some() {
                    return Some("clustertrustbundles");
                }
                if s.pod_certificate.is_some() {
                    return Some("podcertificates");
                }
            }
        }
    }

    None
}

/// Feature name kubelets advertise in `node.status.declaredFeatures` once they
/// support the CPU-resize path for Guaranteed-QoS pods (KEP-5328 — KEP-1287
/// integration). The api-server uses this constant when deciding whether to
/// admit a `/pods/{name}/resize` request that mutates a Guaranteed pod's CPU.
pub(crate) const GUARANTEED_QOS_POD_CPU_RESIZE: &str = "GuaranteedQoSPodCPUResize";

/// Returns `true` if `pod` is Guaranteed-QoS.
///
/// Delegates to [`kubernetes_rs_common::qos::get_pod_qos`], the port of
/// `pkg/apis/core/v1/helper/qos/qos.go::GetPodQOS`. Upstream's gate reads the
/// **published** class off the pod being resized
/// (`guaranteed_cpu_resize.go:64`, `oldPodInfo.Status.QOSClass !=
/// v1.PodQOSGuaranteed`), which is what `get_pod_qos` prefers before falling
/// back to computing.
///
/// The partial Guaranteed-only check this used to carry — `spec.containers`
/// only, quantities compared as strings — is gone: a pod whose init container
/// declares no limits is `Burstable`, so the CPU-resize gate must not fire for
/// it.
fn is_guaranteed_qos(pod: &kubernetes_rs_common::resources::Pod) -> bool {
    kubernetes_rs_common::qos::get_pod_qos(pod) == kubernetes_rs_common::qos::QoSClass::Guaranteed
}

/// Returns `true` if the CPU resource request OR limit differs between any
/// matching container in `desired` vs `current`. The match is by container
/// name; missing-on-one-side counts as a change.
fn resize_changes_cpu(
    current: &kubernetes_rs_common::resources::Pod,
    desired: &kubernetes_rs_common::resources::Pod,
) -> bool {
    let (Some(cur_spec), Some(des_spec)) = (current.spec.as_ref(), desired.spec.as_ref()) else {
        return false;
    };
    for desired_c in &des_spec.containers {
        let Some(current_c) = cur_spec
            .containers
            .iter()
            .find(|c| c.name == desired_c.name)
        else {
            continue;
        };
        let cur_cpu_req = current_c
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .and_then(|m| m.get("cpu"));
        let des_cpu_req = desired_c
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
            .and_then(|m| m.get("cpu"));
        let cur_cpu_lim = current_c
            .resources
            .as_ref()
            .and_then(|r| r.limits.as_ref())
            .and_then(|m| m.get("cpu"));
        let des_cpu_lim = desired_c
            .resources
            .as_ref()
            .and_then(|r| r.limits.as_ref())
            .and_then(|m| m.get("cpu"));
        if cur_cpu_req != des_cpu_req || cur_cpu_lim != des_cpu_lim {
            return true;
        }
    }
    false
}

/// Node-declared-feature admission for `/pods/{name}/resize` (KEP-5328 +
/// KEP-1287). When both `NodeDeclaredFeatures` and `InPlacePodVerticalScaling`
/// are enabled, a CPU resize against a Guaranteed-QoS pod is admitted only if
/// the target node has advertised `GuaranteedQoSPodCPUResize` in
/// `status.declaredFeatures`.
///
/// Returns:
///   - `Ok(())` when the gate combination does not apply (either gate off, or
///     the change does not touch CPU, or the pod is not Guaranteed), when the
///     pod is not yet bound to a node, when the node does not exist (the
///     resize is allowed in that case — upstream defers to scheduler), or
///     when the node *has* declared the feature.
///   - `Err(Error::Forbidden(_))` when the target node exists, both gates are
///     on, the pod is Guaranteed, the resize touches CPU, and the node has
///     not declared `GuaranteedQoSPodCPUResize`.
///
/// Upstream: `plugin/pkg/admission/noderestriction/admission.go` consults
/// `nodeFeatures` when admitting `/pods/{name}/resize`; missing
/// `GuaranteedQoSPodCPUResize` produces:
///   "spec.containers[*].resources: Forbidden: node \"<n>\" has not declared
///    feature \"GuaranteedQoSPodCPUResize\""
pub async fn check_node_declared_features_for_resize<S: kubernetes_rs_storage::Storage>(
    storage: &S,
    current: &kubernetes_rs_common::resources::Pod,
    desired: &kubernetes_rs_common::resources::Pod,
) -> Result<()> {
    use kubernetes_rs_common::feature_gates::{enabled, Feature};

    // Both gates must be on. Mirrors upstream's
    // `if utilfeature.DefaultFeatureGate.Enabled(features.NodeDeclaredFeatures)
    //   && utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScaling)`
    // in the resize strategy.
    if !enabled(Feature::NodeDeclaredFeatures) || !enabled(Feature::InPlacePodVerticalScaling) {
        return Ok(());
    }

    // The check only fires when the change actually touches CPU on a
    // Guaranteed pod — label-only resizes (or memory-only) sail through.
    if !is_guaranteed_qos(current) || !resize_changes_cpu(current, desired) {
        return Ok(());
    }

    // Pod must already be bound to a node — there is nothing to consult
    // otherwise. Upstream returns nil in that case.
    let Some(node_name) = current
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_ref())
        .filter(|n| !n.is_empty())
    else {
        return Ok(());
    };

    let node_key = kubernetes_rs_storage::build_key("nodes", None, node_name);
    let node: kubernetes_rs_common::resources::Node = match storage.get(&node_key).await {
        Ok(n) => n,
        // Missing node: upstream's NodeRestriction admission allows the
        // request through and lets the scheduler / node controller catch up.
        Err(Error::NotFound(_)) => return Ok(()),
        Err(e) => return Err(e),
    };

    let declares_resize = node
        .status
        .as_ref()
        .and_then(|s| s.declared_features.as_ref())
        .map(|features| features.iter().any(|f| f == GUARANTEED_QOS_POD_CPU_RESIZE))
        .unwrap_or(false);

    if declares_resize {
        Ok(())
    } else {
        Err(Error::Forbidden(format!(
            "spec.containers[*].resources: Forbidden: node \"{}\" has not declared feature \"{}\"",
            node_name, GUARANTEED_QOS_POD_CPU_RESIZE
        )))
    }
}
