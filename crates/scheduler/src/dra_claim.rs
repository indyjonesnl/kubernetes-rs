//! `resourceclaim` helpers of the DynamicResources plugin.
//!
//! Ported from upstream
//! `staging/src/k8s.io/dynamic-resource-allocation/resourceclaim/resourceclaim.go`:
//! `Name` (:54-72), `IsForPod` (:76-84), `IsReservedForPod` (:97),
//! `CanBeReserved` (:107), `BaseRequestRef`/`CreateSubRequestRef`/
//! `IsSubRequestRef` (:114-131) and `ConfigForResult` (:134-155). Tests mirror
//! `resourceclaim_test.go` (`TestName`, `TestIsForPod`, `TestIsReservedForPod`,
//! `TestBaseRequestRef`, `TestConfigForResult`).

use kubernetes_rs_common::resources::dra::{
    DeviceAllocationConfiguration, DeviceRequestAllocationResult,
};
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

/// `resourceclaim.IsReservedForPod`: whether the claim lists the pod among
/// the objects it was reserved for.
pub fn is_reserved_for_pod(pod: &Pod, claim: &ResourceClaim) -> bool {
    claim
        .status
        .as_ref()
        .is_some_and(|s| s.reserved_for.iter().any(|r| r.uid == pod.metadata.uid))
}

/// `resourceclaim.CanBeReserved`: "Currently no restrictions on sharing...".
pub fn can_be_reserved(_claim: &ResourceClaim) -> bool {
    true
}

/// `resourceclaim.BaseRequestRef`: the request name for a top-level request,
/// the parent request name for a subrequest reference.
pub fn base_request_ref(request_ref: &str) -> &str {
    request_ref.split('/').next().unwrap_or(request_ref)
}

/// `resourceclaim.CreateSubRequestRef`.
pub fn create_sub_request_ref(request_name: &str, sub_request_name: &str) -> String {
    format!("{request_name}/{sub_request_name}")
}

/// `resourceclaim.IsSubRequestRef`: `len(strings.Split(ref, "/")) == 2`.
pub fn is_sub_request_ref(request_ref: &str) -> bool {
    request_ref.split('/').count() == 2
}

/// `resourceclaim.isMatch`: empty `requests` matches everything; otherwise the
/// exact reference or its base request must be listed.
fn is_match(requests: &[String], request_ref: &str) -> bool {
    requests.is_empty()
        || requests.iter().any(|r| r == request_ref)
        || requests.iter().any(|r| r == base_request_ref(request_ref))
}

/// `resourceclaim.ConfigForResult`: the opaque configs that apply to the
/// device allocated for `result`.
pub fn config_for_result<'a>(
    device_configurations: &'a [DeviceAllocationConfiguration],
    result: &DeviceRequestAllocationResult,
) -> Vec<&'a DeviceAllocationConfiguration> {
    device_configurations
        .iter()
        .filter(|c| c.opaque.is_some() && is_match(&c.requests, &result.request))
        .collect()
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

    /// `TestBaseRequestRef`.
    #[test]
    fn base_request_ref_strips_subrequest() {
        assert_eq!(base_request_ref("foo"), "foo");
        assert_eq!(base_request_ref("foo/bar"), "foo");
        assert_eq!(create_sub_request_ref("foo", "bar"), "foo/bar");
        assert!(is_sub_request_ref("foo/bar"));
        assert!(!is_sub_request_ref("foo"));
    }

    fn cfg(requests: &[&str], opaque: bool) -> DeviceAllocationConfiguration {
        serde_json::from_value(serde_json::json!({
            "source": "FromClass",
            "requests": requests,
            "opaque": if opaque { Some(serde_json::json!({"driver": "driver-a", "parameters": {}})) } else { None },
        }))
        .unwrap()
    }

    fn result(request: &str) -> DeviceRequestAllocationResult {
        serde_json::from_value(serde_json::json!({
            "request": request, "driver": "d", "pool": "p", "device": "device-1"
        }))
        .unwrap()
    }

    /// `TestConfigForResult`.
    #[test]
    fn config_for_result_matches_requests() {
        // opaque-nil
        assert!(config_for_result(&[cfg(&[], false)], &result("foo")).is_empty());
        // empty-requests-match-all
        assert_eq!(
            config_for_result(&[cfg(&[], true)], &result("foo")).len(),
            1
        );
        // match-regular-request / non-matching
        assert_eq!(
            config_for_result(&[cfg(&["foo"], true)], &result("foo")).len(),
            1
        );
        assert!(config_for_result(&[cfg(&["bar"], true)], &result("foo")).is_empty());
        // subrequest matched by its base request or the full reference
        assert_eq!(
            config_for_result(&[cfg(&["foo"], true)], &result("foo/sub")).len(),
            1
        );
        assert_eq!(
            config_for_result(&[cfg(&["foo/sub"], true)], &result("foo/sub")).len(),
            1
        );
        assert!(config_for_result(&[cfg(&["foo/other"], true)], &result("foo/sub")).is_empty());
    }

    /// `TestIsReservedForPod`.
    #[test]
    fn is_reserved_for_pod_checks_uid() {
        let p = pod(serde_json::json!({"metadata": {"name": "p", "namespace": "ns", "uid": "u1"}}));
        let claim = |uid: &str| -> ResourceClaim {
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "c", "namespace": "ns"},
                "status": {"reservedFor": [{"resource": "pods", "name": "p", "uid": uid}]}
            }))
            .unwrap()
        };
        assert!(is_reserved_for_pod(&p, &claim("u1")));
        assert!(!is_reserved_for_pod(&p, &claim("other")));
        assert!(can_be_reserved(&claim("u1")));
    }
}
