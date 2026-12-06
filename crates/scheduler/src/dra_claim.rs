//! `resourceclaim` helpers of the DynamicResources plugin.
//!
//! Ported from upstream
//! `staging/src/k8s.io/dynamic-resource-allocation/resourceclaim/resourceclaim.go`:
//! `Name` (:54-72) and `IsForPod` (:76-84). Tests mirror `resourceclaim_test.go`
//! (`TestName`, `TestIsForPod`).

use kubernetes_rs_common::resources::pod::PodResourceClaim;
use kubernetes_rs_common::resources::{Pod, ResourceClaim};

/// `resourceclaim.Name`: the name of the ResourceClaim referenced by or
/// created for the PodResourceClaim. `Ok((None, _))` means the claim
/// intentionally was not created and the reference can be ignored;
/// `Ok((Some(name), must_check_owner))` says whether [`is_for_pod`] must run
/// on the fetched claim. Errors carry the upstream messages
/// (`ErrClaimNotFound`, `ErrAPIUnsupported`).
pub fn name(pod: &Pod, pod_claim: &PodResourceClaim) -> Result<(Option<String>, bool), String> {
    let ns = pod.metadata.namespace.as_deref().unwrap_or("");
    if let Some(n) = &pod_claim.resource_claim_name {
        return Ok((Some(n.clone()), false));
    }
    if pod_claim.resource_claim_template_name.is_some() {
        // The template-generated claim is recorded in the pod's status.
        let status = pod
            .status
            .as_ref()
            .and_then(|s| s.resource_claim_statuses.as_ref())
            .and_then(|l| l.iter().find(|s| s.name == pod_claim.name));
        return match status {
            Some(s) => Ok((s.resource_claim_name.clone(), true)),
            None => Err(format!(
                "pod \"{}/{}\": ResourceClaim not created yet",
                ns, pod.metadata.name
            )),
        };
    }
    Err(format!(
        "pod \"{}/{}\", spec.resourceClaim \"{}\": none of the supported fields are set",
        ns, pod.metadata.name, pod_claim.name
    ))
}

/// `resourceclaim.IsForPod`: the claim must be the one created for the pod,
/// i.e. same namespace and `metav1.IsControlledBy(claim, pod)`.
pub fn is_for_pod(pod: &Pod, claim: &ResourceClaim) -> Result<(), String> {
    let ns = pod.metadata.namespace.as_deref().unwrap_or("");
    let claim_ns = claim.metadata.namespace.as_deref().unwrap_or("");
    let controlled = claim
        .metadata
        .owner_references
        .iter()
        .flatten()
        .any(|r| r.controller == Some(true) && r.uid == pod.metadata.uid);
    if claim_ns != ns || !controlled {
        return Err(format!(
            "ResourceClaim {}/{} was not created for pod {}/{} (pod is not owner)",
            claim_ns, claim.metadata.name, ns, pod.metadata.name
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(v: serde_json::Value) -> Pod {
        serde_json::from_value(v).unwrap()
    }

    // resourceclaim_test.go TestName.
    #[test]
    fn name_cases() {
        let p = pod(serde_json::json!({
            "metadata": {"name": "p", "namespace": "ns", "uid": "u"},
            "spec": {"containers": [], "resourceClaims": [
                {"name": "direct", "resourceClaimName": "c1"},
                {"name": "tmpl", "resourceClaimTemplateName": "t"},
                {"name": "none"}]},
            "status": {"resourceClaimStatuses": [
                {"name": "tmpl", "resourceClaimName": "p-tmpl-abc"}]}
        }));
        let claims = p.spec.as_ref().unwrap().resource_claims.clone().unwrap();
        assert_eq!(name(&p, &claims[0]).unwrap(), (Some("c1".into()), false));
        assert_eq!(
            name(&p, &claims[1]).unwrap(),
            (Some("p-tmpl-abc".into()), true)
        );
        assert!(name(&p, &claims[2])
            .unwrap_err()
            .contains("none of the supported fields are set"));
        // Template without a status entry: not created yet.
        let q = pod(serde_json::json!({
            "metadata": {"name": "q", "namespace": "ns", "uid": "u"},
            "spec": {"containers": [], "resourceClaims": [
                {"name": "tmpl", "resourceClaimTemplateName": "t"}]}
        }));
        let c = q.spec.as_ref().unwrap().resource_claims.clone().unwrap();
        assert!(name(&q, &c[0]).unwrap_err().contains("not created yet"));
    }

    // resourceclaim_test.go TestIsForPod.
    #[test]
    fn is_for_pod_requires_controller_owner() {
        let p = pod(serde_json::json!({
            "metadata": {"name": "p", "namespace": "ns", "uid": "u"},
            "spec": {"containers": []}
        }));
        let owned: ResourceClaim = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "c", "namespace": "ns", "ownerReferences": [
                {"apiVersion": "v1", "kind": "Pod", "name": "p", "uid": "u", "controller": true}]},
            "spec": {}
        }))
        .unwrap();
        assert!(is_for_pod(&p, &owned).is_ok());
        let other: ResourceClaim = serde_json::from_value(serde_json::json!({
            "metadata": {"name": "c", "namespace": "ns"}, "spec": {}
        }))
        .unwrap();
        assert!(is_for_pod(&p, &other)
            .unwrap_err()
            .contains("pod is not owner"));
    }
}
