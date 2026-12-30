// Integration tests for CertificateSigningRequest Controller
// Tests validation and processing of certificate signing requests

use kubernetes_rs_common::resources::{
    CertificateSigningRequest, CertificateSigningRequestCondition, CertificateSigningRequestSpec,
    CertificateSigningRequestStatus, KeyUsage,
};
use kubernetes_rs_common::types::ObjectMeta;
use kubernetes_rs_controller_manager::controllers::certificate_signing_request::CertificateSigningRequestController;
use kubernetes_rs_storage::{build_key, memory::MemoryStorage, Storage};
use std::sync::Arc;

async fn setup_test() -> Arc<MemoryStorage> {
    let storage = Arc::new(MemoryStorage::new());
    storage.clear();
    storage
}

fn create_test_csr(name: &str, signer: &str, usages: Vec<KeyUsage>) -> CertificateSigningRequest {
    CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".to_string(),
        kind: "CertificateSigningRequest".to_string(),
        metadata: ObjectMeta::new(name),
        spec: CertificateSigningRequestSpec {
            request: "LS0tLS1CRUdJTiBDRVJUSUZJQ0FURSBSRVFVRVNULS0tLS0KTUlJQ3BqQ0NBWTRDQVFBd1lERUxNQWtHQTFVRUJoTUNWVk14RXpBUkJnTlZCQWdUQ2tOaGJHbG1iM0p1YVdFeApGakFVQmdOVkJBY1REVk5oYmlCR2NtRnVZMmx6WTI4eERUQUxCZ05WQkFvVEJFMTVUM0puTVJVd0V3WURWUVFEREF4bGVHRnRjR3hsTG1OdmJUQ0NBU0l3RFFZSktvWklodmNOQVFFQkJRQURnZ0VQQURDQ0FRb0NnZ0VCQUpHOCt3PT0KLS0tLS1FTkQgQ0VSVElGSUNBVEUgUkVRVUVTVC0tLS0tCg==".to_string(), // Valid base64 CSR
            signer_name: signer.to_string(),
            usages,
            expiration_seconds: Some(3600),
            username: Some("system:node:test-node".to_string()),
            uid: Some("12345".to_string()),
            groups: Some(vec!["system:nodes".to_string()]),
            extra: None,
        },
        status: None,
    }
}

fn create_csr_with_status(name: &str, condition_type: &str) -> CertificateSigningRequest {
    let mut csr = create_test_csr(
        name,
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
    );

    csr.status = Some(CertificateSigningRequestStatus {
        conditions: Some(vec![CertificateSigningRequestCondition {
            type_: condition_type.to_string(),
            status: "True".to_string(),
            reason: Some("AutoApproved".to_string()),
            message: Some("This CSR was approved automatically".to_string()),
            last_update_time: Some("2024-01-01T00:00:00Z".to_string()),
            last_transition_time: Some("2024-01-01T00:00:00Z".to_string()),
        }]),
        certificate: None,
    });

    csr
}

#[tokio::test]
async fn test_csr_controller_validates_valid_csr() {
    let storage = setup_test().await;

    // Create a valid CSR
    let csr = create_test_csr(
        "valid-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
    );

    let csr_key = build_key("certificatesigningrequests", None, "valid-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR still exists (validation passed)
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "valid-csr");
}

#[tokio::test]
async fn test_csr_controller_handles_empty_request() {
    let storage = setup_test().await;

    // Create CSR with empty request
    let mut csr = create_test_csr(
        "empty-request-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::ClientAuth],
    );
    csr.spec.request = "".to_string();

    let csr_key = build_key("certificatesigningrequests", None, "empty-request-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller (should handle validation failure gracefully)
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // CSR should still exist but validation would have failed
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "empty-request-csr");
}

#[tokio::test]
async fn test_csr_controller_handles_empty_signer() {
    let storage = setup_test().await;

    // Create CSR with empty signer
    let csr = create_test_csr("empty-signer-csr", "", vec![KeyUsage::ClientAuth]);

    let csr_key = build_key("certificatesigningrequests", None, "empty-signer-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller (should handle validation failure gracefully)
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // CSR should still exist
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "empty-signer-csr");
}

#[tokio::test]
async fn test_csr_controller_handles_no_usages() {
    let storage = setup_test().await;

    // Create CSR with no usages
    let csr = create_test_csr(
        "no-usages-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![],
    );

    let csr_key = build_key("certificatesigningrequests", None, "no-usages-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller (should handle validation failure gracefully)
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());
}

#[tokio::test]
async fn test_csr_controller_skips_approved_csr() {
    let storage = setup_test().await;

    // Create an already approved CSR
    let csr = create_csr_with_status("approved-csr", "Approved");

    let csr_key = build_key("certificatesigningrequests", None, "approved-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR is unchanged
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "approved-csr");
    assert!(stored_csr.status.is_some());
}

#[tokio::test]
async fn test_csr_controller_skips_denied_csr() {
    let storage = setup_test().await;

    // Create a denied CSR
    let csr = create_csr_with_status("denied-csr", "Denied");

    let csr_key = build_key("certificatesigningrequests", None, "denied-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR is unchanged
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "denied-csr");
}

#[tokio::test]
async fn test_csr_controller_skips_failed_csr() {
    let storage = setup_test().await;

    // Create a failed CSR
    let csr = create_csr_with_status("failed-csr", "Failed");

    let csr_key = build_key("certificatesigningrequests", None, "failed-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR is unchanged
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.metadata.name, "failed-csr");
}

#[tokio::test]
async fn test_csr_controller_handles_multiple_csrs() {
    let storage = setup_test().await;

    // Create multiple CSRs with different configurations
    let csrs = vec![
        (
            "kubelet-csr",
            "kubernetes.io/kube-apiserver-client-kubelet",
            vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
        ),
        (
            "server-csr",
            "kubernetes.io/kubelet-serving",
            vec![
                KeyUsage::DigitalSignature,
                KeyUsage::KeyEncipherment,
                KeyUsage::ServerAuth,
            ],
        ),
        (
            "legacy-csr",
            "kubernetes.io/legacy-unknown",
            vec![KeyUsage::Any],
        ),
    ];

    for (name, signer, usages) in csrs {
        let csr = create_test_csr(name, signer, usages);
        let csr_key = build_key("certificatesigningrequests", None, name);
        storage.create(&csr_key, &csr).await.unwrap();
    }

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify all CSRs still exist
    let all_csrs: Vec<CertificateSigningRequest> = storage
        .list("/registry/certificatesigningrequests/")
        .await
        .unwrap();
    assert_eq!(all_csrs.len(), 3);
}

#[tokio::test]
async fn test_csr_controller_validates_all_key_usages() {
    let storage = setup_test().await;

    // Test all key usage types
    let usages = vec![
        KeyUsage::Signing,
        KeyUsage::DigitalSignature,
        KeyUsage::ContentCommitment,
        KeyUsage::KeyEncipherment,
        KeyUsage::KeyAgreement,
        KeyUsage::DataEncipherment,
        KeyUsage::CertSign,
        KeyUsage::CRLSign,
        KeyUsage::EncipherOnly,
        KeyUsage::DecipherOnly,
        KeyUsage::Any,
        KeyUsage::ServerAuth,
        KeyUsage::ClientAuth,
        KeyUsage::CodeSigning,
        KeyUsage::EmailProtection,
        KeyUsage::SMIME,
        KeyUsage::IPSECEndSystem,
        KeyUsage::IPSECTunnel,
        KeyUsage::IPSECUser,
        KeyUsage::Timestamping,
        KeyUsage::OCSPSigning,
        KeyUsage::MicrosoftSGC,
        KeyUsage::NetscapeSGC,
    ];

    let csr = create_test_csr(
        "all-usages-csr",
        "kubernetes.io/kube-apiserver-client",
        usages,
    );

    let csr_key = build_key("certificatesigningrequests", None, "all-usages-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR is valid
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(stored_csr.spec.usages.len(), 23);
}

#[tokio::test]
async fn test_csr_controller_handles_different_signers() {
    let storage = setup_test().await;

    // Test different standard signers
    let signers = [
        "kubernetes.io/kube-apiserver-client",
        "kubernetes.io/kube-apiserver-client-kubelet",
        "kubernetes.io/kubelet-serving",
        "kubernetes.io/legacy-unknown",
        "example.com/my-custom-signer",
    ];

    for (i, signer) in signers.iter().enumerate() {
        let csr = create_test_csr(
            &format!("signer-csr-{}", i),
            signer,
            vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
        );
        let csr_key = build_key(
            "certificatesigningrequests",
            None,
            &format!("signer-csr-{}", i),
        );
        storage.create(&csr_key, &csr).await.unwrap();
    }

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify all CSRs exist
    let all_csrs: Vec<CertificateSigningRequest> = storage
        .list("/registry/certificatesigningrequests/")
        .await
        .unwrap();
    assert_eq!(all_csrs.len(), 5);
}

#[tokio::test]
async fn test_csr_controller_handles_expiration_seconds() {
    let storage = setup_test().await;

    // Create CSRs with different expiration times
    let mut short_expiry = create_test_csr(
        "short-expiry-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::ClientAuth],
    );
    short_expiry.spec.expiration_seconds = Some(600); // 10 minutes

    let mut long_expiry = create_test_csr(
        "long-expiry-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::ClientAuth],
    );
    long_expiry.spec.expiration_seconds = Some(31536000); // 1 year

    let mut no_expiry = create_test_csr(
        "no-expiry-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::ClientAuth],
    );
    no_expiry.spec.expiration_seconds = None;

    storage
        .create(
            &build_key("certificatesigningrequests", None, "short-expiry-csr"),
            &short_expiry,
        )
        .await
        .unwrap();
    storage
        .create(
            &build_key("certificatesigningrequests", None, "long-expiry-csr"),
            &long_expiry,
        )
        .await
        .unwrap();
    storage
        .create(
            &build_key("certificatesigningrequests", None, "no-expiry-csr"),
            &no_expiry,
        )
        .await
        .unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify all CSRs exist
    let all_csrs: Vec<CertificateSigningRequest> = storage
        .list("/registry/certificatesigningrequests/")
        .await
        .unwrap();
    assert_eq!(all_csrs.len(), 3);
}

#[tokio::test]
async fn test_csr_controller_handles_user_info() {
    let storage = setup_test().await;

    // Create CSR with full user info
    let mut csr = create_test_csr(
        "user-info-csr",
        "kubernetes.io/kube-apiserver-client",
        vec![KeyUsage::ClientAuth],
    );
    csr.spec.username = Some("alice@example.com".to_string());
    csr.spec.uid = Some("uid-12345".to_string());
    csr.spec.groups = Some(vec!["developers".to_string(), "admins".to_string()]);

    let csr_key = build_key("certificatesigningrequests", None, "user-info-csr");
    storage.create(&csr_key, &csr).await.unwrap();

    // Run controller
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify CSR exists with user info
    let stored_csr: CertificateSigningRequest = storage.get(&csr_key).await.unwrap();
    assert_eq!(
        stored_csr.spec.username,
        Some("alice@example.com".to_string())
    );
    assert_eq!(stored_csr.spec.groups.as_ref().unwrap().len(), 2);
}

#[tokio::test]
async fn test_csr_controller_no_csrs() {
    let storage = setup_test().await;

    // Run controller with no CSRs
    let controller = CertificateSigningRequestController::new(storage.clone());
    assert!(controller.reconcile_all().await.is_ok());

    // Verify no CSRs exist
    let all_csrs: Vec<CertificateSigningRequest> = storage
        .list("/registry/certificatesigningrequests/")
        .await
        .unwrap();
    assert_eq!(all_csrs.len(), 0);
}

// Approval through SubjectAccessReviews (sarapprove.go `handle`).
mod sar_approval {
    use super::*;
    use async_trait::async_trait;
    use base64::{engine::general_purpose, Engine as _};
    use kubernetes_rs_common::resources::authorization::SubjectAccessReview;
    use kubernetes_rs_controller_manager::controllers::csr_sar_approver::SubjectAccessReviewer;
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};

    struct Fixed(bool);

    #[async_trait]
    impl SubjectAccessReviewer for Fixed {
        async fn review(&self, _sar: SubjectAccessReview) -> Result<bool, String> {
            Ok(self.0)
        }
    }

    fn node_csr(name: &str) -> CertificateSigningRequest {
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
        let mut csr = create_test_csr(
            name,
            "kubernetes.io/kube-apiserver-client-kubelet",
            vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
        );
        csr.spec.request = general_purpose::STANDARD.encode(pem);
        csr.spec.username = Some("system:serviceaccount:kube-system:bootstrapper".into());
        csr
    }

    async fn run(allow: bool) -> CertificateSigningRequest {
        let storage = setup_test().await;
        let key = build_key("certificatesigningrequests", None, "n1");
        storage.create(&key, &node_csr("n1")).await.unwrap();
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_sar_reviewer(Arc::new(Fixed(allow)));
        c.reconcile_all().await.unwrap();
        storage.get(&key).await.unwrap()
    }

    /// Direct-storage mode: the review is answered from the stored RBAC
    /// objects, so the approval follows the requestor's grant.
    #[tokio::test]
    async fn storage_reviewer_approves_only_an_rbac_granted_requestor() {
        use kubernetes_rs_common::resources::rbac::{ClusterRole, ClusterRoleBinding};
        use kubernetes_rs_controller_manager::controllers::csr_sar_approver::StorageSubjectAccessReviewer;
        let storage = setup_test().await;
        let key = build_key("certificatesigningrequests", None, "n1");
        let csr = node_csr("n1");
        storage.create(&key, &csr).await.unwrap();
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_sar_reviewer(Arc::new(StorageSubjectAccessReviewer::new(storage.clone())));
        assert!(c.reconcile_csr(&csr).await.is_err());

        let role: ClusterRole = serde_json::from_value(serde_json::json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
            "metadata": {"name": "nodeclient"},
            "rules": [{"apiGroups": ["certificates.k8s.io"],
                "resources": ["certificatesigningrequests/nodeclient"], "verbs": ["create"]}]
        }))
        .unwrap();
        let binding: ClusterRoleBinding = serde_json::from_value(serde_json::json!({
            "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
            "metadata": {"name": "nodeclient"},
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole",
                "name": "nodeclient"},
            "subjects": [{"apiGroup": "rbac.authorization.k8s.io", "kind": "User",
                "name": "system:serviceaccount:kube-system:bootstrapper"}]
        }))
        .unwrap();
        storage
            .create(&build_key("clusterroles", None, "nodeclient"), &role)
            .await
            .unwrap();
        storage
            .create(
                &build_key("clusterrolebindings", None, "nodeclient"),
                &binding,
            )
            .await
            .unwrap();
        c.reconcile_csr(&csr).await.unwrap();
        let csr: CertificateSigningRequest = storage.get(&key).await.unwrap();
        assert_eq!(csr.status.unwrap().conditions.unwrap()[0].type_, "Approved");
    }

    #[tokio::test]
    async fn allowed_sar_approves_with_recognizer_message() {
        let csr = run(true).await;
        let cond = &csr.status.unwrap().conditions.unwrap()[0];
        assert_eq!(cond.type_, "Approved");
        assert_eq!(cond.reason.as_deref(), Some("AutoApproved"));
        assert_eq!(
            cond.message.as_deref(),
            Some("Auto approving kubelet client certificate after SubjectAccessReview.")
        );
    }

    /// Direct-storage mode has no reviewer: a recognized kubelet CSR must stay
    /// pending (sarApprover never approves on recognition alone,
    /// sarapprove.go:90-114).
    #[tokio::test]
    async fn no_reviewer_leaves_recognized_csr_pending() {
        let storage = setup_test().await;
        let key = build_key("certificatesigningrequests", None, "n1");
        storage.create(&key, &node_csr("n1")).await.unwrap();
        let c = CertificateSigningRequestController::new(storage.clone());
        c.reconcile_all().await.unwrap();
        let csr: CertificateSigningRequest = storage.get(&key).await.unwrap();
        assert!(csr.status.is_none_or(|s| s.conditions.is_none()));
    }

    #[tokio::test]
    async fn denied_sar_leaves_csr_unapproved() {
        let csr = run(false).await;
        assert!(csr.status.is_none_or(|s| s.conditions.is_none()));
    }

    /// sarapprove.go:107-109: recognized but not authorized is an
    /// `IgnorableError`, so the key is requeued with backoff.
    #[tokio::test]
    async fn unauthorized_recognized_csr_returns_ignorable_error() {
        use kubernetes_rs_controller_manager::controllers::certificate_signing_request::IgnorableError;
        let storage = setup_test().await;
        let csr = node_csr("n1");
        let key = build_key("certificatesigningrequests", None, "n1");
        storage.create(&key, &csr).await.unwrap();
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_sar_reviewer(Arc::new(Fixed(false)));
        let err = c.reconcile_csr(&csr).await.unwrap_err();
        assert!(err.downcast_ref::<IgnorableError>().is_some(), "{err}");
        assert!(err
            .to_string()
            .contains("subject access review was not approved"));
    }

    /// certificate_controller.go syncFunc :194-197 / sarapprove.go:86-88: a CSR
    /// that already has a certificate is skipped even when unapproved.
    #[tokio::test]
    async fn csr_with_certificate_is_not_approved() {
        let storage = setup_test().await;
        let mut csr = node_csr("n1");
        csr.status = Some(CertificateSigningRequestStatus {
            conditions: None,
            certificate: Some("UEVN".to_string()), // base64 "PEM"
        });
        let key = build_key("certificatesigningrequests", None, "n1");
        storage.create(&key, &csr).await.unwrap();
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_sar_reviewer(Arc::new(Fixed(true)));
        c.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(&key).await.unwrap();
        assert!(after.status.unwrap().conditions.is_none());
    }

    /// Production wiring (sarapprove.go `handle` always authorizes through a
    /// SubjectAccessReview): the reviewer in `ControllerManagerConfig` reaches the
    /// spawned CSR controller, so a node CSR is reviewed instead of auto-approved.
    #[tokio::test]
    #[serial_test::parallel(attach_detach_gauges)]
    async fn spawned_controller_uses_the_configured_sar_reviewer() {
        use kubernetes_rs_controller_manager::{controllers, spawn_controllers};
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counting(Arc<AtomicUsize>);
        #[async_trait]
        impl SubjectAccessReviewer for Counting {
            async fn review(&self, _sar: SubjectAccessReview) -> Result<bool, String> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(false)
            }
        }

        let storage = setup_test().await;
        let key = build_key("certificatesigningrequests", None, "n1");
        storage.create(&key, &node_csr("n1")).await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let handles = spawn_controllers(
            |_| storage.clone(),
            kubernetes_rs_controller_manager::ControllerManagerConfig {
                node_lifecycle: Default::default(),
                sync_interval: 3600,
                hpa: Default::default(),
                node_eviction: Default::default(),
                attach_detach: Default::default(),
                endpoints: Default::default(),
                endpointslice: Default::default(),
                endpointslice_mirroring: Default::default(),
                pv_recycler: Default::default(),
                pv_dynamic_provisioning: true,
                sync_periods: Default::default(),
                metrics_config: None,
                ca_cert_pem: None,
                node_ipam: None,
                legacy_sa_token_clean_up_period:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
                csi_attachers: Vec::new(),
                bootstrap_signer_controller: false,
                selinux_warning_controller: false,
                terminated_pod_gc_threshold:
                    controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
                token_cleaner_controller: false,
                service_cluster_ip_range: String::new(),
                service_account_private_key_file: None,
                controllers: Vec::new(),
                enable_garbage_collector: true,
                csr_sar_reviewer: Some(Arc::new(Counting(calls.clone()))),
                use_service_account_credentials: false,
                concurrent_syncs: Default::default(),
                csr_signing: Default::default(),
            },
        );
        for _ in 0..100 {
            if calls.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        for h in &handles {
            h.abort();
        }
        assert!(
            calls.load(Ordering::SeqCst) > 0,
            "SAR reviewer never called"
        );
        let csr: CertificateSigningRequest = storage.get(&key).await.unwrap();
        assert!(csr.status.is_none_or(|s| s.conditions.is_none()));
    }

    /// `ControllerManagerConfig` as API mode (`api_mode_config`) builds it: the
    /// CSR signing flags in `csr_signing`, a SAR reviewer in `csr_sar_reviewer`.
    fn api_mode_like_config(
        csr_signing: kubernetes_rs_controller_manager::flags_csr_signing::CsrSigningConfig,
    ) -> kubernetes_rs_controller_manager::ControllerManagerConfig {
        use kubernetes_rs_controller_manager::controllers;
        kubernetes_rs_controller_manager::ControllerManagerConfig {
            node_lifecycle: Default::default(),
            sync_interval: 3600,
            hpa: Default::default(),
            node_eviction: Default::default(),
            attach_detach: Default::default(),
            endpoints: Default::default(),
            endpointslice: Default::default(),
            endpointslice_mirroring: Default::default(),
            pv_recycler: Default::default(),
            pv_dynamic_provisioning: true,
            sync_periods: Default::default(),
            metrics_config: None,
            ca_cert_pem: None,
            node_ipam: None,
            legacy_sa_token_clean_up_period:
                controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
            csi_attachers: Vec::new(),
            bootstrap_signer_controller: false,
            selinux_warning_controller: false,
            terminated_pod_gc_threshold: controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
            token_cleaner_controller: false,
            service_cluster_ip_range: String::new(),
            service_account_private_key_file: None,
            controllers: Vec::new(),
            enable_garbage_collector: true,
            csr_sar_reviewer: Some(Arc::new(Fixed(true))),
            use_service_account_credentials: false,
            concurrent_syncs: Default::default(),
            csr_signing,
        }
    }

    /// Upstream `BuildControllers` builds every controller before
    /// `RunControllers` starts any (controllermanager.go:255-269, :564-648): an
    /// unreadable signer CA must fail `try_spawn_controllers` before a single
    /// controller is built or spawned.
    #[tokio::test]
    #[serial_test::parallel(attach_detach_gauges)]
    async fn unreadable_signing_ca_aborts_before_any_controller_starts() {
        use kubernetes_rs_controller_manager::flags_csr_signing::CsrSigningConfig;
        let built = std::sync::Mutex::new(Vec::<&'static str>::new());
        let storage = setup_test().await;
        let res = kubernetes_rs_controller_manager::try_spawn_controllers(
            |name| {
                built.lock().unwrap().push(name);
                storage.clone()
            },
            api_mode_like_config(CsrSigningConfig {
                cluster_cert_file: Some("/nonexistent/ca.crt".into()),
                cluster_key_file: Some("/nonexistent/ca.key".into()),
                ..Default::default()
            }),
        );
        let err = res.expect_err("unreadable CA must abort startup");
        assert!(
            format!("{err:#}").contains("failed to init kubernetes.io/kubelet-serving"),
            "{err:#}"
        );
        // Only the CSR controller was being built; no other controller got a
        // storage handle, so none was spawned.
        assert_eq!(*built.lock().unwrap(), vec!["CertificateSigningRequest"]);
    }

    /// With a valid shared CA in the API-mode config, the spawned controller
    /// approves (SAR allowed) and signs the CSR.
    #[tokio::test]
    #[serial_test::parallel(attach_detach_gauges)]
    async fn api_mode_config_signs_with_the_configured_ca() {
        use kubernetes_rs_controller_manager::flags_csr_signing::CsrSigningConfig;
        let dir = tempfile::tempdir().unwrap();
        let mut p = CertificateParams::new(Vec::new()).unwrap();
        p.distinguished_name
            .push(DnType::CommonName, "kubernetes-rs-ca");
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let k = KeyPair::generate().unwrap();
        let c = p.self_signed(&k).unwrap();
        let (cert, key) = (dir.path().join("ca.crt"), dir.path().join("ca.key"));
        std::fs::write(&cert, c.pem()).unwrap();
        std::fs::write(&key, k.serialize_pem()).unwrap();

        let storage = setup_test().await;
        let ckey = build_key("certificatesigningrequests", None, "n1");
        storage.create(&ckey, &node_csr("n1")).await.unwrap();
        let handles = kubernetes_rs_controller_manager::try_spawn_controllers(
            |_| storage.clone(),
            api_mode_like_config(CsrSigningConfig {
                cluster_cert_file: Some(cert.to_str().unwrap().into()),
                cluster_key_file: Some(key.to_str().unwrap().into()),
                ..Default::default()
            }),
        )
        .unwrap();
        let mut signed = false;
        for _ in 0..100 {
            let csr: CertificateSigningRequest = storage.get(&ckey).await.unwrap();
            if csr.status.and_then(|s| s.certificate).is_some() {
                signed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        for h in &handles {
            h.abort();
        }
        assert!(signed, "configured CA never signed the approved CSR");
    }
}

/// controllermanager.go:176-181: the CSR informer resyncs every 12h x [1,2),
/// not every 30s; a short sweep would defeat the rate-limited backoff of a
/// failing CSR (certificate_controller.go:155 `AddRateLimited`).
#[test]
fn csr_resync_interval_is_informer_resync_period_not_30s() {
    type C = CertificateSigningRequestController<MemoryStorage>;
    for _ in 0..20 {
        let d = C::resync_interval();
        assert!(d >= std::time::Duration::from_secs(12 * 3600), "{d:?}");
        assert!(d < std::time::Duration::from_secs(24 * 3600), "{d:?}");
    }
}

/// certificate_controller.go:65-76: 200ms base, 1000s max exponential backoff.
#[tokio::test]
async fn csr_queue_uses_upstream_backoff_bounds() {
    use kubernetes_rs_storage::WorkQueue;
    type C = CertificateSigningRequestController<MemoryStorage>;
    let cfg = C::queue_config();
    assert_eq!(cfg.base_delay, std::time::Duration::from_millis(200));
    assert_eq!(cfg.max_delay, std::time::Duration::from_secs(1000));

    // First rate-limited retry is delayed ~200ms, not the 5ms default.
    let q = WorkQueue::named_with_config("certificate-test", cfg);
    q.requeue_rate_limited("k".to_string()).await;
    let early = tokio::time::timeout(std::time::Duration::from_millis(100), q.get()).await;
    assert!(early.is_err(), "retry must not be available before ~200ms");
    let late = tokio::time::timeout(std::time::Duration::from_secs(2), q.get()).await;
    assert_eq!(late.unwrap().as_deref(), Some("k"));
}
