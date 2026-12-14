//! Decision logic of `sarApprover.handle` (sarapprove.go:90-137; cf.
//! sarapprove_test.go TestHandle).

use async_trait::async_trait;
use base64::{engine::general_purpose, Engine as _};
use kubernetes_rs_common::resources::authorization::SubjectAccessReview;
use kubernetes_rs_common::resources::certificates::{CertificateSigningRequest, KeyUsage};
use kubernetes_rs_controller_manager::controllers::csr_approver_recognizers::parse_csr;
use kubernetes_rs_controller_manager::controllers::csr_sar_approver::*;
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
use std::sync::Mutex;

struct Reviewer {
    /// Subresources the requestor is allowed to create.
    allow: Vec<&'static str>,
    seen: Mutex<Vec<SubjectAccessReview>>,
    fail: bool,
}

#[async_trait]
impl SubjectAccessReviewer for Reviewer {
    async fn review(&self, sar: SubjectAccessReview) -> Result<bool, String> {
        if self.fail {
            return Err("apiserver down".into());
        }
        let sub = sar
            .spec
            .resource_attributes
            .as_ref()
            .and_then(|r| r.subresource.clone())
            .unwrap_or_default();
        self.seen.lock().unwrap().push(sar);
        Ok(self.allow.iter().any(|a| *a == sub))
    }
}

fn reviewer(allow: &[&'static str]) -> Reviewer {
    Reviewer {
        allow: allow.to_vec(),
        seen: Mutex::new(vec![]),
        fail: false,
    }
}

fn node_csr(requestor: &str) -> CertificateSigningRequest {
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, "system:node:foo");
    dn.push(DnType::OrganizationName, "system:nodes");
    params.distinguished_name = dn;
    let pem = params
        .serialize_request(&KeyPair::generate().unwrap())
        .unwrap()
        .pem()
        .unwrap();
    let mut csr = CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".into(),
        kind: "CertificateSigningRequest".into(),
        metadata: Default::default(),
        spec: Default::default(),
        status: None,
    };
    csr.spec.request = general_purpose::STANDARD.encode(pem);
    csr.spec.signer_name = "kubernetes.io/kube-apiserver-client-kubelet".into();
    csr.spec.username = Some(requestor.into());
    csr.spec.groups = Some(vec!["system:bootstrappers".into()]);
    csr.spec.usages = vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth];
    csr
}

#[tokio::test]
async fn self_node_client_renewal_is_approved_via_selfnodeclient() {
    let csr = node_csr("system:node:foo");
    let x = parse_csr(&csr.spec.request).unwrap();
    let r = reviewer(&["selfnodeclient"]);
    let d = evaluate(&csr, &x, &r).await.unwrap();
    assert_eq!(
        d,
        SarDecision::Approve {
            message: "Auto approving self kubelet client certificate after SubjectAccessReview."
        }
    );
    // Only the selfnodeclient review was needed, and it carried the requestor.
    let seen = r.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].spec.user.as_deref(), Some("system:node:foo"));
    assert_eq!(
        seen[0].spec.groups.as_deref(),
        Some(&["system:bootstrappers".to_string()][..])
    );
    let ra = seen[0].spec.resource_attributes.as_ref().unwrap();
    assert_eq!(ra.group.as_deref(), Some("certificates.k8s.io"));
    assert_eq!(ra.resource.as_deref(), Some("certificatesigningrequests"));
    assert_eq!(ra.verb.as_deref(), Some("create"));
    assert_eq!(ra.version.as_deref(), Some("*"));
}

#[tokio::test]
async fn bootstrap_requestor_falls_through_to_nodeclient() {
    let csr = node_csr("system:bootstrap:abc123");
    let x = parse_csr(&csr.spec.request).unwrap();
    let r = reviewer(&["nodeclient"]);
    assert_eq!(
        evaluate(&csr, &x, &r).await.unwrap(),
        SarDecision::Approve {
            message: "Auto approving kubelet client certificate after SubjectAccessReview."
        }
    );
}

#[tokio::test]
async fn recognized_but_not_authorized_is_ignorable_not_approved() {
    let csr = node_csr("system:node:foo");
    let x = parse_csr(&csr.spec.request).unwrap();
    let r = reviewer(&[]);
    assert_eq!(
        evaluate(&csr, &x, &r).await.unwrap(),
        SarDecision::Ignored {
            tried: vec!["selfnodeclient", "nodeclient"]
        }
    );
}

#[tokio::test]
async fn unrecognized_csr_makes_no_review() {
    let mut csr = node_csr("system:node:foo");
    csr.spec.signer_name = "example.com/custom".into();
    let x = parse_csr(&csr.spec.request).unwrap();
    let r = reviewer(&["nodeclient", "selfnodeclient"]);
    assert_eq!(
        evaluate(&csr, &x, &r).await.unwrap(),
        SarDecision::NotRecognized
    );
    assert!(r.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_review_is_an_error() {
    let csr = node_csr("system:node:foo");
    let x = parse_csr(&csr.spec.request).unwrap();
    let r = Reviewer {
        allow: vec![],
        seen: Mutex::new(vec![]),
        fail: true,
    };
    assert!(evaluate(&csr, &x, &r).await.is_err());
}
