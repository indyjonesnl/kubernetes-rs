//! Tests for `kubelet::certificate::csr` and `requestNodeCertificate`, after
//! `pkg/kubelet/certificate/bootstrap/bootstrap_test.go`
//! (`TestRequestNodeCertificate*`) and client-go `csr_test.go`.

mod kubelet_csr_request {
    use async_trait::async_trait;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use kubernetes_rs_common::resources::CertificateSigningRequest;
    use kubernetes_rs_kubelet::certificate::bootstrap::request_node_certificate;
    use kubernetes_rs_kubelet::certificate::csr::*;
    use rcgen::KeyPair;
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Clone, Copy, PartialEq)]
    enum Failure {
        None,
        Create,
        Denied,
    }

    /// The fake clientset of bootstrap_test.go `newClientset`/`generateCSR`.
    struct Fake {
        failure: Failure,
        created: Mutex<Vec<CertificateSigningRequest>>,
        existing: Mutex<Option<CertificateSigningRequest>>,
        deleted: bool,
    }

    impl Fake {
        fn new(failure: Failure) -> Self {
            Fake {
                failure,
                created: Mutex::new(vec![]),
                existing: Mutex::new(None),
                deleted: false,
            }
        }
    }

    #[async_trait]
    impl CsrClient for Fake {
        async fn create(
            &self,
            csr: &CertificateSigningRequest,
        ) -> Result<CertificateSigningRequest, CsrApiError> {
            if self.failure == Failure::Create {
                return Err(CsrApiError::Other("create error".into()));
            }
            if self.existing.lock().unwrap().is_some() {
                return Err(CsrApiError::AlreadyExists);
            }
            self.created.lock().unwrap().push(csr.clone());
            let mut out = csr.clone();
            out.metadata.name = "fake-certificate-signing-request-name".into();
            out.metadata.uid = "fake-uid".into();
            Ok(out)
        }

        async fn get(&self, name: &str) -> Result<CertificateSigningRequest, CsrApiError> {
            if self.deleted {
                return Err(CsrApiError::NotFound);
            }
            if let Some(e) = self.existing.lock().unwrap().clone() {
                return Ok(e);
            }
            let (cond, cert) = if self.failure == Failure::Denied {
                ("Denied", serde_json::Value::Null)
            } else {
                ("Approved", STANDARD.encode("issued certificate").into())
            };
            Ok(serde_json::from_value(serde_json::json!({
                "metadata": {"name": name, "uid": "fake-uid"},
                "spec": {"request": "", "usages": []},
                "status": {"conditions": [{"type": cond, "status": "True"}], "certificate": cert},
            }))
            .unwrap())
        }
    }

    fn key_pem() -> String {
        KeyPair::generate().unwrap().serialize_pem()
    }

    #[tokio::test]
    async fn request_node_certificate_no_key_data() {
        let r = request_node_certificate(&Fake::new(Failure::None), "", "fake-node-name").await;
        assert!(r.is_err());
    }

    #[tokio::test]
    async fn request_node_certificate_error_creating_csr() {
        let r = request_node_certificate(&Fake::new(Failure::Create), &key_pem(), "n").await;
        assert!(r
            .unwrap_err()
            .to_string()
            .starts_with("cannot create certificate signing request"));
    }

    #[tokio::test]
    async fn request_node_certificate_issued() {
        let fake = Fake::new(Failure::None);
        let cert = request_node_certificate(&fake, &key_pem(), "fake-node-name")
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        let created = fake.created.lock().unwrap();
        assert_eq!(created.len(), 1);
        let spec = &created[0].spec;
        assert_eq!(
            spec.signer_name,
            "kubernetes.io/kube-apiserver-client-kubelet"
        );
        assert_eq!(spec.usages.len(), 2);
        assert!(created[0].metadata.name.starts_with("node-csr-"));
        assert_eq!(spec.expiration_seconds, None);
    }

    #[tokio::test]
    async fn request_node_certificate_denied() {
        let r = request_node_certificate(&Fake::new(Failure::Denied), &key_pem(), "n").await;
        assert!(r
            .unwrap_err()
            .to_string()
            .starts_with("certificate signing request is denied"));
    }

    #[tokio::test]
    async fn wait_for_certificate_deleted_and_uid_change_and_timeout() {
        let mut f = Fake::new(Failure::None);
        f.deleted = true;
        let e = wait_for_certificate(&f, "x", "fake-uid", Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "csr \"x\" was deleted");
        let f = Fake::new(Failure::None);
        let e = wait_for_certificate(&f, "x", "other", Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "csr \"x\" changed UIDs");
    }

    #[tokio::test]
    async fn request_certificate_reuses_incompatible_existing_fails() {
        let key = KeyPair::generate().unwrap();
        let other = KeyPair::generate().unwrap();
        let pem = kubernetes_rs_kubelet::certificate::bootstrap::node_csr_pem(&key, "n").unwrap();
        let other_pem =
            kubernetes_rs_kubelet::certificate::bootstrap::node_csr_pem(&other, "n").unwrap();
        let fake = Fake::new(Failure::None);
        *fake.existing.lock().unwrap() = Some(
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "nm", "uid": "u1"},
                "spec": {"request": STANDARD.encode(&pem), "signerName": "s", "usages": []},
            }))
            .unwrap(),
        );
        let (n, u) = request_certificate(&fake, &pem, "nm", "s", None, vec![], &key)
            .await
            .unwrap();
        assert_eq!((n.as_str(), u.as_str()), ("nm", "u1"));
        let e = request_certificate(&fake, &other_pem, "nm", "s", None, vec![], &other)
            .await
            .unwrap_err();
        assert!(e.to_string().starts_with("retrieved csr is not compatible"));
    }

    #[tokio::test]
    async fn request_certificate_sets_expiration_seconds_and_generate_name() {
        let key = KeyPair::generate().unwrap();
        let fake = Fake::new(Failure::None);
        request_certificate(
            &fake,
            "pem",
            "",
            "s",
            Some(Duration::from_millis(90_500)),
            vec![],
            &key,
        )
        .await
        .unwrap();
        let c = fake.created.lock().unwrap();
        assert_eq!(c[0].spec.expiration_seconds, Some(90));
        assert_eq!(c[0].metadata.generate_name.as_deref(), Some("csr-"));
        assert_eq!(
            duration_to_expiration_seconds(Duration::from_secs(3600)),
            3600
        );
    }
}
