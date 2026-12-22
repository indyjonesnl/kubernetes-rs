//! Unit tests moved from `src/controllers/certificate_signing_request.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use chrono::Utc;
    pub use kubernetes_rs_common::resources::{
        CertificateSigningRequest, CertificateSigningRequestCondition,
        CertificateSigningRequestStatus, KeyUsage,
    };
    pub use kubernetes_rs_controller_certs::cert_authority::CertificateAuthority;
    pub use kubernetes_rs_controller_core::worker_pool::spawn_workers;
    pub use kubernetes_rs_storage::{build_key, extract_key, Storage, WorkQueue};
    pub use std::sync::Arc;
    pub use tracing::{debug, error, info, warn};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_common::resources::{
        CertificateSigningRequest, CertificateSigningRequestSpec,
    };
    use kubernetes_rs_common::types::ObjectMeta;
    use kubernetes_rs_controller_certs::certificate_signing_request::*;
    use kubernetes_rs_storage::memory::MemoryStorage;

    #[tokio::test]
    async fn test_validate_csr_spec_valid() {
        use base64::{engine::general_purpose, Engine as _};

        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage);

        // Create a CSR for testing (using rcgen for test data generation)
        let params = rcgen::CertificateParams::new(vec!["test.example.com".to_string()]).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        // Generate CSR, not a certificate
        let csr_der = params.serialize_request(&key_pair).unwrap();
        let csr_pem = pem::encode(&pem::Pem::new(
            "CERTIFICATE REQUEST",
            csr_der.der().to_vec(),
        ));
        let csr_b64 = general_purpose::STANDARD.encode(csr_pem);

        let spec = CertificateSigningRequestSpec {
            request: csr_b64,
            signer_name: "kubernetes.io/kube-apiserver-client".to_string(),
            usages: vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
            expiration_seconds: Some(3600),
            uid: None,
            groups: None,
            username: None,
            extra: None,
        };

        assert!(controller.validate_csr_spec(&spec).is_ok());
    }

    /// Build a self-signed CA and return `(CertificateAuthority, base64-PEM CSR
    /// for `cn`)` ready to drop into a CSR `spec.request`.
    fn ca_and_request(
        cn: &str,
    ) -> (
        Arc<kubernetes_rs_controller_certs::cert_authority::CertificateAuthority>,
        String,
    ) {
        use base64::{engine::general_purpose, Engine as _};

        let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "kubernetes-rs-ca");
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca = Arc::new(
            kubernetes_rs_controller_certs::cert_authority::CertificateAuthority::from_pem(
                &ca_cert.pem(),
                &ca_key.serialize_pem(),
            )
            .unwrap(),
        );

        let leaf_params = rcgen::CertificateParams::new(vec![cn.to_string()]).unwrap();
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let req = leaf_params.serialize_request(&leaf_key).unwrap();
        let req_pem = pem::encode(&pem::Pem::new("CERTIFICATE REQUEST", req.der().to_vec()));
        let request_b64 = general_purpose::STANDARD.encode(req_pem);
        (ca, request_b64)
    }

    fn approved_csr(name: &str, request_b64: String) -> CertificateSigningRequest {
        CertificateSigningRequest {
            api_version: "certificates.k8s.io/v1".to_string(),
            kind: "CertificateSigningRequest".to_string(),
            metadata: ObjectMeta::new(name),
            spec: CertificateSigningRequestSpec {
                request: request_b64,
                signer_name: "kubernetes.io/kube-apiserver-client".to_string(),
                usages: vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
                expiration_seconds: Some(86400),
                uid: None,
                groups: None,
                username: None,
                extra: None,
            },
            status: Some(CertificateSigningRequestStatus {
                conditions: Some(vec![CertificateSigningRequestCondition {
                    type_: "Approved".to_string(),
                    status: "True".to_string(),
                    reason: None,
                    message: None,
                    last_update_time: None,
                    last_transition_time: None,
                }]),
                certificate: None,
            }),
        }
    }

    #[tokio::test]
    async fn reconcile_issues_certificate_for_approved_csr_when_ca_present() {
        let (ca, request_b64) = ca_and_request("system:node:n1");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca);

        let csr = approved_csr("issue-me", request_b64);
        let key = "/registry/certificatesigningrequests/issue-me";
        storage.create(key, &csr).await.unwrap();

        controller.reconcile_csr(&csr).await.unwrap();

        let updated: CertificateSigningRequest = storage.get(key).await.unwrap();
        let cert = updated
            .status
            .and_then(|s| s.certificate)
            .expect("status.certificate must be populated by the signer");
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let cert = String::from_utf8(STANDARD.decode(cert).unwrap()).unwrap();
        assert!(
            cert.contains("BEGIN CERTIFICATE"),
            "issued certificate must be PEM; got {cert}"
        );
    }

    /// certificates.go `get*SignerFiles`: with per-signer CAs only the signers
    /// that have one run; a CSR for a built-in signer without a CA stays unsigned
    /// (no fallback to another signer's CA).
    #[tokio::test]
    async fn per_signer_ca_signs_only_its_own_signer() {
        use kubernetes_rs_controller_certs::csr_signer_verify::{
            KUBELET_SERVING_SIGNER_NAME, KUBE_APISERVER_CLIENT_SIGNER_NAME,
        };
        for (ca_signer, expect_signed) in [
            (KUBE_APISERVER_CLIENT_SIGNER_NAME, true),
            (KUBELET_SERVING_SIGNER_NAME, false),
        ] {
            let (ca, request_b64) = ca_and_request("system:node:n1");
            let storage = Arc::new(MemoryStorage::new());
            let controller = CertificateSigningRequestController::new(storage.clone())
                .with_signer_certificate_authority(ca_signer, ca);
            let csr = approved_csr("per-signer", request_b64);
            let key = "/registry/certificatesigningrequests/per-signer";
            storage.create(key, &csr).await.unwrap();

            controller.reconcile_csr(&csr).await.unwrap();

            let after: CertificateSigningRequest = storage.get(key).await.unwrap();
            let signed = after.status.and_then(|s| s.certificate).is_some();
            assert_eq!(signed, expect_signed, "CA for {ca_signer}");
        }
    }

    /// Signing and approving are separate upstream controllers; with the signing
    /// role off an approved CSR is left unsigned, with the approving role off a
    /// recognized node CSR is left pending.
    #[tokio::test]
    async fn disabled_roles_do_nothing() {
        let (ca, request_b64) = ca_and_request("system:node:n1");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca)
            .with_signing(false);
        let csr = approved_csr("no-sign", request_b64.clone());
        let key = "/registry/certificatesigningrequests/no-sign";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        assert!(after.status.and_then(|s| s.certificate).is_none());

        let (ca, request_b64) = ca_and_request("system:node:n1");
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca)
            .with_approving(false);
        let mut csr = approved_csr("no-approve", request_b64);
        csr.status = None;
        let key = "/registry/certificatesigningrequests/no-approve";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        assert!(after.status.is_none_or(|s| s.conditions.is_none()));
    }

    /// `BuildControllers` constructs only enabled controllers, so with signing
    /// disabled no signer CA file is read: missing files must not fail startup
    /// while approving stays enabled; with signing enabled they do fail.
    #[test]
    fn disabled_signing_does_not_load_signer_cas() {
        use kubernetes_rs_controller_certs::flags_csr_signing::CsrSigningFlags;
        let ttl = std::time::Duration::from_secs(3600);
        let storage = Arc::new(MemoryStorage::new());
        let bad_specific = CsrSigningFlags {
            kubelet_serving_cert_file: Some("/missing/serving.crt".into()),
            kubelet_serving_key_file: Some("/missing/serving.key".into()),
            ..Default::default()
        };

        // Per-signer files, signing disabled: not read, no error.
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_approving(true)
            .with_signing_configuration(false, &bad_specific, ttl, || {
                panic!("shared CA must not be loaded while signing is disabled")
            });
        assert!(c.is_ok());

        // Shared CA loader failing, signing disabled: not called, no error.
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_signing_configuration(false, &CsrSigningFlags::default(), ttl, || {
                Err(anyhow::anyhow!("unreadable cluster CA"))
            });
        assert!(c.is_ok());

        // Signing enabled: the same bad inputs fail startup, as upstream.
        let c = CertificateSigningRequestController::new(storage.clone())
            .with_signing_configuration(true, &bad_specific, ttl, || Ok(None));
        assert!(c.is_err());
        let c = CertificateSigningRequestController::new(storage).with_signing_configuration(
            true,
            &CsrSigningFlags::default(),
            ttl,
            || Err(anyhow::anyhow!("unreadable cluster CA")),
        );
        assert!(c.is_err());
    }

    /// Write a fresh self-signed CA to `dir` and return `(cert path, key path)`.
    fn write_ca(dir: &std::path::Path, name: &str) -> (String, String) {
        let mut p = rcgen::CertificateParams::new(Vec::new()).unwrap();
        p.distinguished_name
            .push(rcgen::DnType::CommonName, "kubernetes-rs-ca");
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let k = rcgen::KeyPair::generate().unwrap();
        let c = p.self_signed(&k).unwrap();
        let (cp, kp) = (
            dir.join(format!("{name}.crt")),
            dir.join(format!("{name}.key")),
        );
        std::fs::write(&cp, c.pem()).unwrap();
        std::fs::write(&kp, k.serialize_pem()).unwrap();
        (cp.to_str().unwrap().into(), kp.to_str().unwrap().into())
    }

    /// Reconcile an approved CSR for `signer` and return the issued PEM, if any.
    async fn sign_with(
        controller: CertificateSigningRequestController<MemoryStorage>,
        storage: &Arc<MemoryStorage>,
        signer: &str,
    ) -> Option<String> {
        let (_ca, request_b64) = ca_and_request("system:node:n1");
        let mut csr = approved_csr("x", request_b64);
        csr.spec.signer_name = signer.to_string();
        let key = "/registry/certificatesigningrequests/x";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        after
            .status
            .and_then(|s| s.certificate)
            .map(|c| String::from_utf8(STANDARD.decode(c).unwrap()).unwrap())
    }

    /// API mode (`run_with_api` -> `spawn_controllers`) builds the controller from
    /// `ControllerManagerConfig::csr_signing` through
    /// `CsrSigningConfig::build_controller`, the path the storage-direct binary
    /// uses (certificates.go:47-125): the shared `--cluster-signing-*-file` CA
    /// signs and `--cluster-signing-duration` caps the lifetime.
    #[tokio::test]
    async fn csr_signing_config_applies_shared_ca_and_duration() {
        use kubernetes_rs_controller_certs::flags_csr_signing::CsrSigningConfig;
        use x509_parser::prelude::*;
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_ca(dir.path(), "cluster");
        let cfg = CsrSigningConfig {
            cluster_cert_file: Some(cert),
            cluster_key_file: Some(key),
            duration: std::time::Duration::from_secs(3600),
            ..Default::default()
        };
        let storage = Arc::new(MemoryStorage::new());
        let pem_cert = sign_with(
            cfg.build_controller(storage.clone()).unwrap(),
            &storage,
            "kubernetes.io/kube-apiserver-client",
        )
        .await
        .expect("shared CA from the flags must sign");
        let (_, der) = x509_parser::pem::parse_x509_pem(pem_cert.as_bytes()).unwrap();
        let (_, x) = X509Certificate::from_der(&der.contents).unwrap();
        let span = x.validity().not_after.timestamp() - x.validity().not_before.timestamp();
        // expirationSeconds 86400 is capped to --cluster-signing-duration (1h,
        // plus the backdated not_before skew).
        assert!(span < 3600 + 600, "lifetime {span}s not capped to 1h");
    }

    /// Per-signer files: only that signer signs, the shared CA is used for none
    /// (certificates.go:155-185).
    #[tokio::test]
    async fn csr_signing_config_applies_per_signer_files() {
        use kubernetes_rs_controller_certs::flags_csr_signing::{
            CsrSigningConfig, CsrSigningFlags,
        };
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_ca(dir.path(), "client");
        let (shared_cert, shared_key) = write_ca(dir.path(), "shared");
        let cfg = CsrSigningConfig {
            flags: CsrSigningFlags {
                kube_apiserver_client_cert_file: Some(cert),
                kube_apiserver_client_key_file: Some(key),
                ..Default::default()
            },
            // Validation rejects this mix at startup; build_controller must
            // still not fall back to the shared CA once a per-signer file is set.
            cluster_cert_file: Some(shared_cert),
            cluster_key_file: Some(shared_key),
            ..Default::default()
        };
        for (signer, expect) in [
            ("kubernetes.io/kube-apiserver-client", true),
            ("kubernetes.io/kubelet-serving", false),
        ] {
            let storage = Arc::new(MemoryStorage::new());
            let signed = sign_with(
                cfg.build_controller(storage.clone()).unwrap(),
                &storage,
                signer,
            )
            .await
            .is_some();
            assert_eq!(signed, expect, "{signer}");
        }
        // An unreadable per-signer file aborts startup.
        let bad = CsrSigningConfig {
            flags: CsrSigningFlags {
                kubelet_serving_cert_file: Some("/missing/a.crt".into()),
                kubelet_serving_key_file: Some("/missing/a.key".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(bad
            .build_controller(Arc::new(MemoryStorage::new()))
            .is_err());
    }

    /// The `--controllers` role switches carried by the config
    /// (certificates.go:40-45,188-192): signing off signs nothing, approving off
    /// approves nothing.
    #[tokio::test]
    async fn csr_signing_config_applies_role_switches() {
        use kubernetes_rs_controller_certs::flags_csr_signing::CsrSigningConfig;
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = write_ca(dir.path(), "cluster");
        let base = CsrSigningConfig {
            cluster_cert_file: Some(cert),
            cluster_key_file: Some(key),
            ..Default::default()
        };
        let storage = Arc::new(MemoryStorage::new());
        let off = CsrSigningConfig {
            signing_enabled: false,
            ..base.clone()
        };
        assert!(sign_with(
            off.build_controller(storage.clone()).unwrap(),
            &storage,
            "kubernetes.io/kube-apiserver-client"
        )
        .await
        .is_none());

        let (_ca, request_b64) = ca_and_request("system:node:n1");
        let no_approve = CsrSigningConfig {
            approving_enabled: false,
            ..base
        };
        let controller = no_approve.build_controller(storage.clone()).unwrap();
        let mut csr = approved_csr("pending", request_b64);
        csr.status = None;
        let key = "/registry/certificatesigningrequests/pending";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        assert!(after.status.is_none_or(|s| s.conditions.is_none()));
    }

    /// An invalid CSR spec is the API server's to reject
    /// (`ValidateCertificateSigningRequestCreate`); neither upstream controller
    /// writes to the object for it (sarapprove.go:83-85 and signer.go
    /// `capihelper.ParseCSR` return an error). Under every role combination the
    /// stored CSR must be identical afterwards, except for the signer's own
    /// verification failure (see below).
    #[tokio::test]
    async fn invalid_spec_leaves_csr_untouched_under_every_role() {
        for (approving, signing) in [(true, true), (true, false), (false, true)] {
            for (case, approved) in [("pending", false), ("approved", true)] {
                for (variant, mutate) in [
                    ("empty-request", 0),
                    ("garbage-request", 1),
                    ("empty-signer", 2),
                    ("no-usages", 3),
                ] {
                    let (ca, request_b64) = ca_and_request("system:node:n1");
                    let storage = Arc::new(MemoryStorage::new());
                    let controller = CertificateSigningRequestController::new(storage.clone())
                        .with_certificate_authority(ca)
                        .with_approving(approving)
                        .with_signing(signing);
                    let mut csr = approved_csr("invalid", request_b64);
                    if !approved {
                        csr.status = None;
                    }
                    match mutate {
                        0 => csr.spec.request = String::new(),
                        1 => csr.spec.request = "bm90IGEgY3Ny".to_string(),
                        2 => csr.spec.signer_name = String::new(),
                        _ => csr.spec.usages = Vec::new(),
                    }
                    let key = "/registry/certificatesigningrequests/invalid";
                    storage.create(key, &csr).await.unwrap();
                    let before: CertificateSigningRequest = storage.get(key).await.unwrap();

                    // The result is an error or Ok; either way nothing is written.
                    let _ = controller.reconcile_csr(&csr).await;

                    let after: CertificateSigningRequest = storage.get(key).await.unwrap();
                    let ctx = format!("{case}/{variant} approving={approving} signing={signing}");
                    // A parsable request with a bad signerName/usages is the one
                    // case where the *signer* legitimately writes: a failing
                    // `isRequestForSignerFn` marks the CSR Failed (signer.go
                    // :174-190). It never denies, and the approving role alone
                    // never writes.
                    if signing && mutate >= 2 {
                        let conds: Vec<String> = after
                            .status
                            .and_then(|s| s.conditions)
                            .unwrap_or_default()
                            .into_iter()
                            .map(|c| c.type_)
                            .collect();
                        assert!(!conds.contains(&"Denied".to_string()), "{ctx}");
                        continue;
                    }
                    assert_eq!(
                        serde_json::to_value(&before).unwrap(),
                        serde_json::to_value(&after).unwrap(),
                        "{ctx}"
                    );
                }
            }
        }
    }

    /// signer.go `handle`: a CSR for a signerName without a built-in signing
    /// controller (custom or unknown kubernetes.io name) is never signed or
    /// failed by us.
    #[tokio::test]
    async fn csr_signing_ignores_signers_without_a_controller() {
        for signer in ["example.com/foo", "kubernetes.io/unknown-thing"] {
            let (ca, request_b64) = ca_and_request("system:node:n1");
            let storage = Arc::new(MemoryStorage::new());
            let controller = CertificateSigningRequestController::new(storage.clone())
                .with_certificate_authority(ca);
            let mut csr = approved_csr("custom", request_b64);
            csr.spec.signer_name = signer.to_string();
            let key = "/registry/certificatesigningrequests/custom";
            storage.create(key, &csr).await.unwrap();

            controller.reconcile_csr(&csr).await.unwrap();

            let after: CertificateSigningRequest = storage.get(key).await.unwrap();
            let st = after.status.unwrap();
            assert!(st.certificate.is_none(), "{signer} must stay unsigned");
            assert_eq!(st.conditions.unwrap().len(), 1, "{signer}: no Failed added");
        }
    }

    /// signer.go `handle` :174-190: a request failing the signer's verification
    /// stays unsigned and gets Failed / SignerValidationFailure (fail closed).
    #[tokio::test]
    async fn csr_signing_validation_failure_marks_failed_and_does_not_sign() {
        let (ca, request_b64) = ca_and_request("not-a-node");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca);
        let mut csr = approved_csr("bad-serving", request_b64);
        csr.spec.signer_name = "kubernetes.io/kubelet-serving".to_string();
        csr.spec.usages = vec![
            KeyUsage::DigitalSignature,
            KeyUsage::KeyEncipherment,
            KeyUsage::ServerAuth,
        ];
        let key = "/registry/certificatesigningrequests/bad-serving";
        storage.create(key, &csr).await.unwrap();

        controller.reconcile_csr(&csr).await.unwrap();

        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        let st = after.status.unwrap();
        assert!(st.certificate.is_none());
        let failed = st
            .conditions
            .unwrap()
            .into_iter()
            .find(|c| c.type_ == "Failed")
            .expect("Failed condition");
        assert_eq!(failed.status, "True");
        assert_eq!(failed.reason.as_deref(), Some("SignerValidationFailure"));
        assert_eq!(
            failed.message.as_deref(),
            Some("subject organization is not system:nodes")
        );
    }

    #[tokio::test]
    async fn reconcile_leaves_certificate_empty_when_no_ca_configured() {
        // Without a configured signer the controller must not invent a cert —
        // it leaves issuance to an external signer (pre-existing behaviour).
        let (_ca, request_b64) = ca_and_request("system:node:n2");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone());

        let csr = approved_csr("no-signer", request_b64);
        let key = "/registry/certificatesigningrequests/no-signer";
        storage.create(key, &csr).await.unwrap();

        controller.reconcile_csr(&csr).await.unwrap();

        let updated: CertificateSigningRequest = storage.get(key).await.unwrap();
        assert!(
            updated.status.and_then(|s| s.certificate).is_none(),
            "no CA configured → status.certificate must stay empty"
        );
    }

    #[tokio::test]
    async fn test_validate_csr_spec_empty_request() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage);

        let spec = CertificateSigningRequestSpec {
            request: "".to_string(),
            signer_name: "kubernetes.io/kube-apiserver-client".to_string(),
            usages: vec![KeyUsage::ClientAuth],
            expiration_seconds: Some(3600),
            uid: None,
            groups: None,
            username: None,
            extra: None,
        };

        assert!(controller.validate_csr_spec(&spec).is_err());
    }

    #[tokio::test]
    async fn test_validate_csr_spec_empty_signer() {
        use base64::{engine::general_purpose, Engine as _};

        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage);

        let params = rcgen::CertificateParams::new(vec!["test.example.com".to_string()]).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let csr_der = params.serialize_request(&key_pair).unwrap();
        let csr_pem = pem::encode(&pem::Pem::new(
            "CERTIFICATE REQUEST",
            csr_der.der().to_vec(),
        ));
        let csr_b64 = general_purpose::STANDARD.encode(csr_pem);

        let spec = CertificateSigningRequestSpec {
            request: csr_b64,
            signer_name: "".to_string(),
            usages: vec![KeyUsage::ClientAuth],
            expiration_seconds: Some(3600),
            uid: None,
            groups: None,
            username: None,
            extra: None,
        };

        assert!(controller.validate_csr_spec(&spec).is_err());
    }

    #[tokio::test]
    async fn test_validate_csr_spec_no_usages() {
        use base64::{engine::general_purpose, Engine as _};

        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage);

        let params = rcgen::CertificateParams::new(vec!["test.example.com".to_string()]).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let csr_der = params.serialize_request(&key_pair).unwrap();
        let csr_pem = pem::encode(&pem::Pem::new(
            "CERTIFICATE REQUEST",
            csr_der.der().to_vec(),
        ));
        let csr_b64 = general_purpose::STANDARD.encode(csr_pem);

        let spec = CertificateSigningRequestSpec {
            request: csr_b64,
            signer_name: "kubernetes.io/kube-apiserver-client".to_string(),
            usages: vec![],
            expiration_seconds: Some(3600),
            uid: None,
            groups: None,
            username: None,
            extra: None,
        };

        assert!(controller.validate_csr_spec(&spec).is_err());
    }

    #[tokio::test]
    async fn test_validate_key_usage() {
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage);

        // Test common usages
        assert!(controller
            .validate_key_usage(&KeyUsage::DigitalSignature)
            .is_ok());
        assert!(controller.validate_key_usage(&KeyUsage::ClientAuth).is_ok());
        assert!(controller.validate_key_usage(&KeyUsage::ServerAuth).is_ok());
        assert!(controller
            .validate_key_usage(&KeyUsage::KeyEncipherment)
            .is_ok());
    }

    fn node_csr(
        cn: &str,
        orgs: &[&str],
        sans: &[&str],
        signer: &str,
        usages: Vec<KeyUsage>,
    ) -> CertificateSigningRequest {
        use base64::{engine::general_purpose, Engine as _};
        let mut params =
            rcgen::CertificateParams::new(sans.iter().map(|s| s.to_string()).collect::<Vec<_>>())
                .unwrap();
        let mut dn = rcgen::DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, cn);
        for o in orgs {
            dn.push(rcgen::DnType::OrganizationName, *o);
        }
        params.distinguished_name = dn;
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let csr_der = params.serialize_request(&key_pair).unwrap();
        let csr_pem = pem::encode(&pem::Pem::new(
            "CERTIFICATE REQUEST",
            csr_der.der().to_vec(),
        ));
        CertificateSigningRequest {
            api_version: "certificates.k8s.io/v1".to_string(),
            kind: "CertificateSigningRequest".to_string(),
            metadata: ObjectMeta::new("csr-test"),
            spec: CertificateSigningRequestSpec {
                request: general_purpose::STANDARD.encode(csr_pem),
                signer_name: signer.to_string(),
                usages,
                expiration_seconds: Some(3600),
                uid: None,
                groups: None,
                username: Some("system:bootstrap:abc".to_string()),
                extra: None,
            },
            status: None,
        }
    }

    const CLIENT_KUBELET: &str = "kubernetes.io/kube-apiserver-client-kubelet";

    #[tokio::test]
    async fn test_should_auto_approve_node_client_cert() {
        let controller = CertificateSigningRequestController::new(Arc::new(MemoryStorage::new()));
        let csr = node_csr(
            "system:node:test",
            &["system:nodes"],
            &[],
            CLIENT_KUBELET,
            vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth],
        );
        assert!(controller.should_auto_approve(&csr).unwrap());
    }

    #[tokio::test]
    async fn test_should_not_auto_approve_kubelet_serving() {
        // sarapprove.go never recognizes kubelet-serving.
        let controller = CertificateSigningRequestController::new(Arc::new(MemoryStorage::new()));
        let csr = node_csr(
            "system:node:test",
            &["system:nodes"],
            &["node1.example.com"],
            "kubernetes.io/kubelet-serving",
            vec![
                KeyUsage::DigitalSignature,
                KeyUsage::KeyEncipherment,
                KeyUsage::ServerAuth,
            ],
        );
        assert!(!controller.should_auto_approve(&csr).unwrap());
    }

    #[tokio::test]
    async fn test_should_not_auto_approve_bad_node_client_requests() {
        let controller = CertificateSigningRequestController::new(Arc::new(MemoryStorage::new()));
        let usages = || vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth];
        // wrong organization, wrong CN prefix, extra SAN, extra org
        for csr in [
            node_csr(
                "system:node:test",
                &["system:masters"],
                &[],
                CLIENT_KUBELET,
                usages(),
            ),
            node_csr("admin", &["system:nodes"], &[], CLIENT_KUBELET, usages()),
            node_csr(
                "system:node:test",
                &["system:nodes"],
                &["a.example.com"],
                CLIENT_KUBELET,
                usages(),
            ),
            node_csr(
                "system:node:test",
                &["system:nodes", "system:masters"],
                &[],
                CLIENT_KUBELET,
                usages(),
            ),
        ] {
            assert!(!controller.should_auto_approve(&csr).unwrap());
        }
        // unparseable request fails closed
        let mut csr = node_csr(
            "system:node:test",
            &["system:nodes"],
            &[],
            CLIENT_KUBELET,
            usages(),
        );
        csr.spec.request = "bm90IGEgY3Ny".to_string();
        assert!(!controller.should_auto_approve(&csr).unwrap());
    }

    fn failed_condition(status: &str) -> CertificateSigningRequestCondition {
        CertificateSigningRequestCondition {
            type_: "Failed".to_string(),
            status: status.to_string(),
            reason: None,
            message: None,
            last_update_time: None,
            last_transition_time: None,
        }
    }

    /// signer.go:170-174: a signing error is returned (requeued with backoff),
    /// the CSR is NOT marked Failed.
    #[tokio::test]
    async fn signing_error_is_returned_and_does_not_fail_the_csr() {
        let (ca, request_b64) = ca_and_request("legacy");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca);
        let mut csr = approved_csr("sign-err", request_b64);
        csr.spec.signer_name = "kubernetes.io/legacy-unknown".to_string();
        csr.spec.usages = vec![KeyUsage::Unknown("bogus".to_string())];
        let key = "/registry/certificatesigningrequests/sign-err";
        storage.create(key, &csr).await.unwrap();

        let err = controller.reconcile_csr(&csr).await.unwrap_err();
        assert!(
            err.to_string().starts_with("error auto signing csr: "),
            "{err}"
        );
        assert!(err.to_string().contains("unrecognized usage values"));

        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        let st = after.status.unwrap();
        assert!(st.certificate.is_none());
        assert!(!st.conditions.unwrap().iter().any(|c| c.type_ == "Failed"));
    }

    /// HasTrueCondition: a Failed condition with status False does not stop signing.
    #[tokio::test]
    async fn failed_condition_with_status_false_does_not_block_signing() {
        let (ca, request_b64) = ca_and_request("n1");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca);
        let mut csr = approved_csr("failed-false", request_b64);
        csr.status
            .as_mut()
            .unwrap()
            .conditions
            .as_mut()
            .unwrap()
            .push(failed_condition("False"));
        let key = "/registry/certificatesigningrequests/failed-false";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        assert!(after.status.unwrap().certificate.is_some());
    }

    /// HasTrueCondition: status True or empty both count as failed.
    #[tokio::test]
    async fn failed_condition_true_or_empty_blocks_signing() {
        for status in ["True", ""] {
            let (ca, request_b64) = ca_and_request("n1");
            let storage = Arc::new(MemoryStorage::new());
            let controller = CertificateSigningRequestController::new(storage.clone())
                .with_certificate_authority(ca);
            let mut csr = approved_csr("failed", request_b64);
            csr.status
                .as_mut()
                .unwrap()
                .conditions
                .as_mut()
                .unwrap()
                .push(failed_condition(status));
            let key = "/registry/certificatesigningrequests/failed";
            storage.create(key, &csr).await.unwrap();
            controller.reconcile_csr(&csr).await.unwrap();
            let after: CertificateSigningRequest = storage.get(key).await.unwrap();
            assert!(
                after.status.unwrap().certificate.is_none(),
                "status {status:?}"
            );
        }
    }

    /// signer.go:139-146 sets LastUpdateTime only, no LastTransitionTime.
    #[tokio::test]
    async fn validation_failure_condition_has_no_last_transition_time() {
        let (ca, request_b64) = ca_and_request("not-a-node");
        let storage = Arc::new(MemoryStorage::new());
        let controller = CertificateSigningRequestController::new(storage.clone())
            .with_certificate_authority(ca);
        let mut csr = approved_csr("bad-serving2", request_b64);
        csr.spec.signer_name = "kubernetes.io/kubelet-serving".to_string();
        csr.spec.usages = vec![
            KeyUsage::DigitalSignature,
            KeyUsage::KeyEncipherment,
            KeyUsage::ServerAuth,
        ];
        let key = "/registry/certificatesigningrequests/bad-serving2";
        storage.create(key, &csr).await.unwrap();
        controller.reconcile_csr(&csr).await.unwrap();
        let after: CertificateSigningRequest = storage.get(key).await.unwrap();
        let failed = after
            .status
            .unwrap()
            .conditions
            .unwrap()
            .into_iter()
            .find(|c| c.type_ == "Failed")
            .unwrap();
        assert!(failed.last_update_time.is_some());
        assert!(failed.last_transition_time.is_none());
    }
}
