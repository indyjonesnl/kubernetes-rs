//! SubjectAccessReview half of the CSR approving controller.
//!
//! Port of `sarApprover.handle` / `authorize` / `recognizers`
//! (`pkg/controller/certificates/approver/sarapprove.go:47-146`). The
//! recognizers themselves live in [`crate::csr_approver_recognizers`]; this
//! module asks the API server whether the CSR's *requestor* may create the
//! matching `certificatesigningrequests/{selfnodeclient,nodeclient}`
//! subresource, and only then yields an approval.
//!
//! The review goes through [`SubjectAccessReviewer`] so the decision logic is
//! tested without a server; [`ApiSubjectAccessReviewer`] is the
//! `AuthorizationV1().SubjectAccessReviews().Create` implementation, and
//! [`StorageSubjectAccessReviewer`] answers the same review where there is no
//! API server to post it to (direct-storage mode).

use std::sync::Arc;

use async_trait::async_trait;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{
    superuser_then, Authorizer, AuthzStorage, Decision, RBACAuthorizer, RequestAttributes,
};
use kubernetes_rs_common::resources::authorization::{
    ResourceAttributes, SubjectAccessReview, SubjectAccessReviewSpec,
};
use kubernetes_rs_common::resources::certificates::CertificateSigningRequest;

use crate::csr_approver_recognizers::{is_node_client_cert, is_self_node_client_cert, ParsedCsr};

/// `AuthorizationV1().SubjectAccessReviews().Create`.
#[async_trait]
pub trait SubjectAccessReviewer: Send + Sync {
    /// Returns `status.allowed`.
    async fn review(&self, sar: SubjectAccessReview) -> Result<bool, String>;
}

/// SAR creation through the API server.
pub struct ApiSubjectAccessReviewer {
    client: Arc<ApiClient>,
}

impl ApiSubjectAccessReviewer {
    pub fn new(client: Arc<ApiClient>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SubjectAccessReviewer for ApiSubjectAccessReviewer {
    async fn review(&self, sar: SubjectAccessReview) -> Result<bool, String> {
        let out: SubjectAccessReview = self
            .client
            .post("/apis/authorization.k8s.io/v1/subjectaccessreviews", &sar)
            .await
            .map_err(|e| format!("{e:#}"))?;
        Ok(out.status.is_some_and(|s| s.allowed))
    }
}

/// The review a SubjectAccessReview create runs (`subjectaccessreview.REST`,
/// `pkg/registry/authorization/subjectaccessreview/rest.go`), over the
/// `system:masters` and RBAC authorizers reading storage directly. The Node
/// authorizer is left out: its rules name no
/// `certificatesigningrequests` subresource, so it has no opinion here.
pub struct StorageSubjectAccessReviewer {
    authorizer: Box<dyn Authorizer>,
}

impl StorageSubjectAccessReviewer {
    pub fn new<S: AuthzStorage + 'static>(storage: Arc<S>) -> Self {
        Self {
            authorizer: Box::new(superuser_then(vec![Arc::new(RBACAuthorizer::new(storage))])),
        }
    }
}

#[async_trait]
impl SubjectAccessReviewer for StorageSubjectAccessReviewer {
    async fn review(&self, sar: SubjectAccessReview) -> Result<bool, String> {
        let spec = sar.spec;
        let Some(wanted) = spec.resource_attributes else {
            return Err("SubjectAccessReview without resourceAttributes".to_string());
        };
        let user = UserInfo {
            username: spec.user.unwrap_or_default(),
            uid: spec.uid.unwrap_or_default(),
            groups: spec.groups.unwrap_or_default(),
            extra: spec.extra.unwrap_or_default(),
        };
        // `ResourceAttributesFrom` (pkg/registry/authorization/util/helpers.go).
        let mut attrs = RequestAttributes::new(
            user,
            wanted.verb.unwrap_or_default(),
            wanted.resource.unwrap_or_default(),
        )
        .with_api_group(wanted.group.unwrap_or_default());
        attrs.api_version = wanted.version.unwrap_or_default();
        attrs.subresource = wanted.subresource;
        attrs.namespace = wanted.namespace;
        attrs.name = wanted.name;
        let decision = self
            .authorizer
            .authorize(&attrs)
            .await
            .map_err(|e| e.to_string())?;
        Ok(matches!(decision, Decision::Allow))
    }
}

/// `csrRecognizer`'s permission + message (sarapprove.go:62-75).
struct Recognizer {
    recognize: fn(&CertificateSigningRequest, &ParsedCsr) -> bool,
    subresource: &'static str,
    success_message: &'static str,
}

/// `recognizers()`: self node client first, then node client.
const RECOGNIZERS: [Recognizer; 2] = [
    Recognizer {
        recognize: is_self_node_client_cert,
        subresource: "selfnodeclient",
        success_message:
            "Auto approving self kubelet client certificate after SubjectAccessReview.",
    },
    Recognizer {
        recognize: is_node_client_cert,
        subresource: "nodeclient",
        success_message: "Auto approving kubelet client certificate after SubjectAccessReview.",
    },
];

/// Outcome of [`evaluate`] for a recognized or unrecognized CSR.
#[derive(Debug, PartialEq, Eq)]
pub enum SarDecision {
    /// Nothing recognized the CSR; leave it for a human or another approver.
    NotRecognized,
    /// Recognized and authorized; append an `Approved` condition with reason
    /// `AutoApproved` and this message (`appendApprovalCondition`).
    Approve { message: &'static str },
    /// Recognized but no SubjectAccessReview allowed it
    /// (`certificates.IgnorableError`): not a failure, just not approved.
    Ignored { tried: Vec<&'static str> },
}

/// `authorize` (sarapprove.go:118-137): the SAR a CSR requestor is held to.
pub fn build_sar(csr: &CertificateSigningRequest, subresource: &str) -> SubjectAccessReview {
    let spec = &csr.spec;
    SubjectAccessReview {
        api_version: "authorization.k8s.io/v1".to_string(),
        kind: "SubjectAccessReview".to_string(),
        metadata: Default::default(),
        spec: SubjectAccessReviewSpec {
            user: spec.username.clone(),
            uid: spec.uid.clone(),
            groups: spec.groups.clone(),
            extra: spec.extra.clone(),
            non_resource_attributes: None,
            resource_attributes: Some(ResourceAttributes {
                field_selector: None,
                group: Some("certificates.k8s.io".to_string()),
                label_selector: None,
                name: None,
                namespace: None,
                resource: Some("certificatesigningrequests".to_string()),
                subresource: Some(subresource.to_string()),
                verb: Some("create".to_string()),
                version: Some("*".to_string()),
            }),
        },
        status: None,
    }
}

/// The recognizer loop of `handle` (sarapprove.go:90-114), after the caller
/// has skipped CSRs that already have a certificate or an approval/denial
/// condition and parsed the request. A failed review is an error (`return err`).
pub async fn evaluate(
    csr: &CertificateSigningRequest,
    x509cr: &ParsedCsr,
    reviewer: &dyn SubjectAccessReviewer,
) -> Result<SarDecision, String> {
    let mut tried = Vec::new();
    for r in &RECOGNIZERS {
        if !(r.recognize)(csr, x509cr) {
            continue;
        }
        tried.push(r.subresource);
        if reviewer.review(build_sar(csr, r.subresource)).await? {
            return Ok(SarDecision::Approve {
                message: r.success_message,
            });
        }
    }
    if tried.is_empty() {
        Ok(SarDecision::NotRecognized)
    } else {
        Ok(SarDecision::Ignored { tried })
    }
}
