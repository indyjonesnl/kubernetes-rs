//! Tests for `kubelet::certificate::csr` and `requestNodeCertificate`, after
//! `pkg/kubelet/certificate/bootstrap/bootstrap_test.go`
//! (`TestRequestNodeCertificate*`) and client-go `csr_test.go`.

mod kubelet_csr_request {
    use async_trait::async_trait;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use futures::StreamExt;
    use kubernetes_rs_client::api_status::ApiStatusError;
    use kubernetes_rs_client::watch::WatchEvent;
    use kubernetes_rs_client::watch_until::Context;
    use kubernetes_rs_common::resources::{CertificateSigningRequest, KeyUsage};
    use kubernetes_rs_kubelet::certificate::bootstrap::request_node_certificate;
    use kubernetes_rs_kubelet::certificate::csr::*;
    use rcgen::KeyPair;
    use std::sync::atomic::{AtomicUsize, Ordering};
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
        /// (version, request) of every successful create.
        created: Mutex<Vec<(CsrVersion, CertificateSigningRequest)>>,
        existing: Mutex<Option<CertificateSigningRequest>>,
        /// LIST returns a CSR that is not approved yet, and WATCH delivers
        /// `watch_events` followed by silence.
        pending: bool,
        deleted: bool,
        watch_events: Mutex<Vec<WatchEvent<CsrObject>>>,
        v1_available: bool,
        v1beta1_available: bool,
        get_calls: AtomicUsize,
        list_versions: Mutex<Vec<CsrVersion>>,
        /// The first WATCH fails with this in-stream status; the first LIST
        /// returns the CSR pending and later LISTs return it issued.
        first_watch_error: Option<ApiStatusError>,
        /// The first WATCH fails to START with this error.
        first_watch_start_error: Mutex<Option<anyhow::Error>>,
        /// Number of LISTs after the probe that fail, and the successful count.
        list_failures: AtomicUsize,
        ok_lists: AtomicUsize,
        watch_calls: AtomicUsize,
    }

    impl Fake {
        fn new(failure: Failure) -> Self {
            Fake {
                failure,
                created: Mutex::new(vec![]),
                existing: Mutex::new(None),
                pending: false,
                deleted: false,
                watch_events: Mutex::new(vec![]),
                v1_available: true,
                v1beta1_available: false,
                get_calls: AtomicUsize::new(0),
                list_versions: Mutex::new(vec![]),
                first_watch_error: None,
                first_watch_start_error: Mutex::new(None),
                list_failures: AtomicUsize::new(0),
                ok_lists: AtomicUsize::new(0),
                watch_calls: AtomicUsize::new(0),
            }
        }

        fn available(&self, version: CsrVersion) -> bool {
            match version {
                CsrVersion::V1 => self.v1_available,
                CsrVersion::V1beta1 => self.v1beta1_available,
            }
        }

        fn object(
            &self,
            name: &str,
            conditions: &[&str],
            cert: Option<&str>,
        ) -> CertificateSigningRequest {
            let conds: Vec<_> = conditions
                .iter()
                .map(|c| serde_json::json!({"type": c, "status": "True"}))
                .collect();
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": name, "uid": "fake-uid", "resourceVersion": "5"},
                "spec": {"request": "", "usages": []},
                "status": {"conditions": conds, "certificate": cert.map(|c| STANDARD.encode(c))},
            }))
            .unwrap()
        }

        /// The object the API serves for the CSR.
        fn served(&self, name: &str) -> CertificateSigningRequest {
            if self.pending || self.deleted {
                self.object(name, &[], None)
            } else if self.failure == Failure::Denied {
                self.object(name, &["Denied"], None)
            } else {
                self.object(name, &["Approved"], Some("issued certificate"))
            }
        }
    }

    #[async_trait]
    impl CsrClient for Fake {
        async fn create(
            &self,
            version: CsrVersion,
            csr: &CertificateSigningRequest,
        ) -> Result<CertificateSigningRequest, CsrApiError> {
            if !self.available(version) {
                return Err(CsrApiError::NotFound);
            }
            if self.failure == Failure::Create {
                return Err(CsrApiError::Other("create error".into()));
            }
            if self.existing.lock().unwrap().is_some() {
                return Err(CsrApiError::AlreadyExists);
            }
            self.created.lock().unwrap().push((version, csr.clone()));
            let mut out = csr.clone();
            out.metadata.name = "fake-certificate-signing-request-name".into();
            out.metadata.uid = "fake-uid".into();
            Ok(out)
        }

        async fn get(
            &self,
            version: CsrVersion,
            _name: &str,
        ) -> Result<CertificateSigningRequest, CsrApiError> {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            if !self.available(version) {
                return Err(CsrApiError::NotFound);
            }
            self.existing
                .lock()
                .unwrap()
                .clone()
                .ok_or(CsrApiError::NotFound)
        }

        async fn list(&self, version: CsrVersion, name: &str) -> Result<CsrList, CsrApiError> {
            let calls = {
                let mut v = self.list_versions.lock().unwrap();
                v.push(version);
                v.len()
            };
            if !self.available(version) {
                return Err(CsrApiError::NotFound);
            }
            // LISTs after the probe fail while `list_failures` lasts.
            let failures = self.list_failures.load(Ordering::SeqCst);
            if calls >= 2 && failures > 0 {
                self.list_failures.store(failures - 1, Ordering::SeqCst);
                return Err(CsrApiError::Other("list failed".into()));
            }
            // The probe is successful LIST 0; the informer's first is 1.
            let first_list = self.ok_lists.fetch_add(1, Ordering::SeqCst) <= 1;
            let armed = self.first_watch_error.is_some()
                || self.first_watch_start_error.lock().unwrap().is_some();
            let item = if armed && first_list {
                self.object(name, &[], None)
            } else {
                self.served(name)
            };
            Ok(CsrList {
                items: vec![item],
                resource_version: "4".into(),
            })
        }

        async fn watch(
            &self,
            version: CsrVersion,
            name: &str,
            resource_version: &str,
        ) -> anyhow::Result<CsrWatchStream> {
            assert!(self.available(version));
            assert_eq!(
                resource_version, "4",
                "watch starts from the list's version"
            );
            if self.watch_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                if let Some(e) = self.first_watch_start_error.lock().unwrap().take() {
                    return Err(e);
                }
                if let Some(status) = self.first_watch_error.clone() {
                    return Ok(futures::stream::iter([Err(anyhow::Error::new(status))]).boxed());
                }
            }
            let mut events: Vec<_> = self.watch_events.lock().unwrap().drain(..).collect();
            if self.deleted {
                events.push(WatchEvent::Deleted(CsrObject(self.object(name, &[], None))));
            }
            Ok(futures::stream::iter(events.into_iter().map(Ok))
                .chain(futures::stream::pending())
                .boxed())
        }
    }

    fn status(code: u16, reason: &str, message: &str, causes: &[&str]) -> ApiStatusError {
        ApiStatusError {
            code,
            reason: reason.into(),
            message: message.into(),
            retry_after_seconds: None,
            causes: causes.iter().map(|c| c.to_string()).collect(),
            cause_messages: causes.iter().map(|_| String::new()).collect(),
            cause_fields: None,
        }
    }

    fn key_pem() -> String {
        KeyPair::generate().unwrap().serialize_pem()
    }

    /// `create` only goes through v1 when usages are given (csr.go:140).
    fn usages() -> Vec<KeyUsage> {
        vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth]
    }

    fn ctx(secs: u64) -> Context {
        Context::background().with_timeout(Duration::from_secs(secs))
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
        let (version, req) = &created[0];
        assert_eq!(*version, CsrVersion::V1);
        let spec = &req.spec;
        assert_eq!(
            spec.signer_name,
            "kubernetes.io/kube-apiserver-client-kubelet"
        );
        // An ECDSA key: digital signature and client auth only.
        assert_eq!(spec.usages.len(), 2);
        assert!(req.metadata.name.starts_with("node-csr-"));
        assert_eq!(spec.expiration_seconds, None);
    }

    /// bootstrap.go:336-338: an RSA private key adds key encipherment.
    #[tokio::test]
    async fn request_node_certificate_rsa_key_adds_key_encipherment() {
        let fake = Fake::new(Failure::None);
        let cert = request_node_certificate(&fake, RSA_KEY_PEM, "fake-node-name")
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        let created = fake.created.lock().unwrap();
        let usages = &created[0].1.spec.usages;
        assert_eq!(usages.len(), 3);
        assert!(usages.contains(&KeyUsage::KeyEncipherment));
        assert!(usages.contains(&KeyUsage::DigitalSignature));
        assert!(usages.contains(&KeyUsage::ClientAuth));
    }

    #[tokio::test]
    async fn request_node_certificate_denied() {
        let r = request_node_certificate(&Fake::new(Failure::Denied), &key_pem(), "n").await;
        // csr.go: formatError("cannot watch on the certificate signing request: %v", err)
        assert!(r.unwrap_err().to_string().starts_with(
            "cannot watch on the certificate signing request: certificate signing request is denied"
        ));
    }

    #[tokio::test]
    async fn wait_for_certificate_deleted_and_uid_change() {
        let mut f = Fake::new(Failure::None);
        f.deleted = true;
        let e = wait_for_certificate(&f, "x", "fake-uid", ctx(5))
            .await
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "cannot watch on the certificate signing request: csr \"x\" was deleted"
        );
        let f = Fake::new(Failure::None);
        let e = wait_for_certificate(&f, "x", "other", ctx(5))
            .await
            .unwrap_err();
        assert_eq!(
            e.to_string(),
            "cannot watch on the certificate signing request: csr \"x\" changed UIDs"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_times_out() {
        let mut f = Fake::new(Failure::None);
        f.pending = true;
        let e = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "timed out waiting for the condition");
    }

    /// WaitForCertificate is LIST + WATCH, not polling: the CSR is pending in
    /// the LIST, the approval and the issued certificate arrive as WATCH
    /// events, and `get` is never called.
    #[tokio::test]
    async fn wait_for_certificate_uses_list_and_watch() {
        let mut f = Fake::new(Failure::None);
        f.pending = true;
        {
            let mut events = f.watch_events.lock().unwrap();
            events.push(WatchEvent::Modified(CsrObject(f.object(
                "x",
                &["Approved"],
                None,
            ))));
            events.push(WatchEvent::Modified(CsrObject(f.object(
                "x",
                &["Approved"],
                Some("watched certificate"),
            ))));
        }
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(5))
            .await
            .unwrap();
        assert_eq!(cert, b"watched certificate");
        assert_eq!(f.get_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            *f.list_versions.lock().unwrap(),
            vec![CsrVersion::V1, CsrVersion::V1]
        );
    }

    /// `Reflector.watch` (reflector.go:558-582): a WATCH that fails with an
    /// error other than 429 is not retried from the same resourceVersion; the
    /// informer LISTs again, and the certificate issued in the meantime arrives
    /// with that LIST. Expired (410), too-large resourceVersion and any other
    /// status take the same path.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_relists_after_failed_watch() {
        let cases = [
            (
                "expired",
                status(410, "Expired", "too old resource version: 4 (10)", &[]),
            ),
            (
                "too large resource version",
                status(
                    504,
                    "Timeout",
                    "Too large resource version: 4, current: 2",
                    &["ResourceVersionTooLarge"],
                ),
            ),
            ("internal error", status(500, "InternalError", "boom", &[])),
        ];
        for (description, error) in cases {
            let mut f = Fake::new(Failure::None);
            f.first_watch_error = Some(error);
            let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
                .await
                .unwrap();
            assert_eq!(cert, b"issued certificate", "{description}");
            // The probe, the first LIST, and the second LIST after the failure.
            assert_eq!(f.list_versions.lock().unwrap().len(), 3, "{description}");
            assert!(f.watch_calls.load(Ordering::SeqCst) >= 1, "{description}");
        }
    }

    /// reflector.go:566-573: a 429 backs off and watches again from the same
    /// resourceVersion, without a new LIST.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_rewatches_after_too_many_requests() {
        let mut f = Fake::new(Failure::None);
        f.first_watch_error = Some(status(429, "TooManyRequests", "slow down", &[]));
        f.watch_events
            .lock()
            .unwrap()
            .push(WatchEvent::Modified(CsrObject(f.object(
                "x",
                &["Approved"],
                Some("watched certificate"),
            ))));
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
            .await
            .unwrap();
        assert_eq!(cert, b"watched certificate");
        // Only the probe and the first LIST; the second WATCH delivered it.
        assert_eq!(f.list_versions.lock().unwrap().len(), 2);
        assert_eq!(f.watch_calls.load(Ordering::SeqCst), 2);
    }

    /// `Reflector.watch` (reflector.go:537-549): a WATCH that fails to START
    /// with 429 or connection refused backs off and watches again from the same
    /// resourceVersion, with no new LIST even though LIST succeeds.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_rewatches_after_watch_start_retriable_error() {
        let errors = [
            (
                "429",
                anyhow::Error::new(status(429, "TooManyRequests", "slow down", &[])),
            ),
            (
                "connection refused",
                anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
            ),
        ];
        for (description, error) in errors {
            let f = Fake::new(Failure::None);
            *f.first_watch_start_error.lock().unwrap() = Some(error);
            f.watch_events
                .lock()
                .unwrap()
                .push(WatchEvent::Modified(CsrObject(f.object(
                    "x",
                    &["Approved"],
                    Some("watched certificate"),
                ))));
            let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
                .await
                .unwrap();
            assert_eq!(cert, b"watched certificate", "{description}");
            assert_eq!(f.list_versions.lock().unwrap().len(), 2, "{description}");
            assert_eq!(f.watch_calls.load(Ordering::SeqCst), 2, "{description}");
        }
    }

    /// Any other WATCH start error returns to the LIST cycle.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_relists_after_watch_start_error() {
        let f = Fake::new(Failure::None);
        *f.first_watch_start_error.lock().unwrap() = Some(anyhow::Error::new(status(
            500,
            "InternalError",
            "boom",
            &[],
        )));
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        assert_eq!(f.list_versions.lock().unwrap().len(), 3);
    }

    /// `RunWithContext` (reflector.go:351-365): every return to LIST waits on
    /// the reflector's one exponential backoff manager (800ms, 1.6s, 3.2s, ...,
    /// each jittered by up to 100%), not a fixed second.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_backs_off_across_failed_lists() {
        let f = Fake::new(Failure::None);
        f.list_failures.store(3, Ordering::SeqCst);
        let start = tokio::time::Instant::now();
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        let min = Duration::from_millis(800 + 1600 + 3200);
        let elapsed = start.elapsed();
        assert!(elapsed >= min && elapsed < 2 * min, "{elapsed:?}");
    }

    /// The same manager serves LIST failures and the return to LIST after an
    /// in-stream watch error: 800ms (+ jitter) for the failed LIST, then 1.6s
    /// (+ jitter) for the relist, instead of two fixed seconds.
    #[tokio::test(start_paused = true)]
    async fn wait_for_certificate_shares_backoff_between_list_and_watch_failures() {
        let mut f = Fake::new(Failure::None);
        f.list_failures.store(1, Ordering::SeqCst);
        f.first_watch_error = Some(status(500, "InternalError", "boom", &[]));
        let start = tokio::time::Instant::now();
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(60))
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        let min = Duration::from_millis(800 + 1600);
        let elapsed = start.elapsed();
        assert!(elapsed >= min && elapsed < 2 * min, "{elapsed:?}");
    }

    /// The context's cancellation interrupts the wait.
    #[tokio::test]
    async fn wait_for_certificate_cancellation_interrupts() {
        let mut f = Fake::new(Failure::None);
        f.pending = true;
        let ctx = Context::background().with_cancel(async {});
        let e = wait_for_certificate(&f, "x", "fake-uid", ctx)
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "timed out waiting for the condition");
    }

    /// csr.go:181-225: probe v1, then v1beta1, and watch the one that answers.
    #[tokio::test]
    async fn wait_for_certificate_falls_back_to_v1beta1() {
        let mut f = Fake::new(Failure::None);
        f.v1_available = false;
        f.v1beta1_available = true;
        let cert = wait_for_certificate(&f, "x", "fake-uid", ctx(5))
            .await
            .unwrap();
        assert_eq!(cert, b"issued certificate");
        let versions = f.list_versions.lock().unwrap();
        assert_eq!(
            versions[..3],
            [CsrVersion::V1, CsrVersion::V1beta1, CsrVersion::V1beta1]
        );
    }

    /// csr.go:138-174: create falls back to v1beta1 when the v1 API is NotFound.
    #[tokio::test]
    async fn request_node_certificate_create_falls_back_to_v1beta1() {
        let mut f = Fake::new(Failure::None);
        f.v1_available = false;
        f.v1beta1_available = true;
        let cert = request_node_certificate(&f, &key_pem(), "n").await.unwrap();
        assert_eq!(cert, b"issued certificate");
        assert_eq!(f.created.lock().unwrap()[0].0, CsrVersion::V1beta1);
    }

    /// csr.go:112-136: an existing CSR is read through v1beta1 when v1 is NotFound.
    #[tokio::test]
    async fn request_certificate_reuse_gets_through_v1beta1() {
        let key = KeyPair::generate().unwrap();
        let pem = kubernetes_rs_kubelet::certificate::bootstrap::node_csr_pem(&key, "n").unwrap();
        let mut fake = Fake::new(Failure::None);
        fake.v1_available = false;
        fake.v1beta1_available = true;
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
        // Same key: the existing request's signature checks out.
        let (n, u) = request_certificate(&fake, &pem, "nm", "s", None, usages(), &key)
            .await
            .unwrap();
        assert_eq!((n.as_str(), u.as_str()), ("nm", "u1"));
        // A different key does not.
        let e = request_certificate(&fake, &other_pem, "nm", "s", None, usages(), &other)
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
            usages(),
            &key,
        )
        .await
        .unwrap();
        let c = fake.created.lock().unwrap();
        assert_eq!(c[0].1.spec.expiration_seconds, Some(90));
        assert_eq!(c[0].1.metadata.generate_name.as_deref(), Some("csr-"));
        assert_eq!(
            duration_to_expiration_seconds(Duration::from_secs(3600)),
            3600
        );
    }

    /// A throwaway 2048-bit RSA key (PKCS#8), generated for this test only.
    const RSA_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDCnnNWawZgWQ+O
0jBt+eYEvcn2xp70mBLETyGuNOaQuKD8zRZBaz03isdx70105AMFzkYPFPZjltUI
0p60Ky+xvzygkqwRaadFeB92lzbMR5JMsnWJidUomo0sHu1p3jQLxAFjb4KndamO
rlASETKmedXJQhrklO3FoWfC8xEP6eDIPBV02umHLwa1zNNwih5Q3GGn2/60ksRb
L9z+8xoYjPNGmP++1dvFl8Zmw8TNwinQZi6zj7joN35BMuhBb9NBnSkRDAklFfrh
93EWbrIP27xWXCT7liqPLnROfrr0rMhAF1Yr9oV/S7tdYEVfTWXTL8IznRHn5KXb
ppL+C5g7AgMBAAECggEADMvIP5VX3PveFwDg6Eo3AnbMEaqrht981GVzjHWz9y38
f8KoRPLdGorIZEhcqmPXgwk1+AXj0VZ4eVUH1EbGowQ040XhhF+S/PFR+EUm+DV4
fAx7x+hFGJ9Yyt7Zs01F1MQ1ZylMyN/mnxf88cMptmJqWQo8pGzaWVUsclfy9j3I
C9As5iPV1E3c9rVF2OWia/MSlWadORErMKwkio6asdvNsOJALx4nPtXkvfHYs5RW
eYarOrXuJNEadYs81aO860VGrf3j/2w0MwVVN51rYNn1m+VdEejyy9qN0fZ5D68L
q5hOe7450GpOqHUXKLhT3bcHnWY9Y6F4fV3+jZt/QQKBgQDigpZ/rDAUeoSpWgCN
m093cauETHpjo8qfqvVy/rUBsjno5AHL8tRwqpvvxFKDPnTPno+sEzBhSd/rAz0I
mB8LVu3x7aTViD/28SmyKhI7Vf7qu2suzaiFcywTansEmHn1ugsO9f6aD4focrUJ
0KvASLRXrTZU9vXipB8z4XpMWwKBgQDb9PRDAZkwaiLzwItN19+8GyqJFa5Tu4Eh
59ERBZSzbwczN/8qr2i2M3Pfb9ldR3j02TBagHWhPkK0ptaKtixyqX/ePoUV8rtN
mKqPhEump3wSMW4F2PhbNubFnsioJtdtjAy/sUM4GPV8m24fOsY1bkSt7jM93qR+
A2WhjmUpoQKBgEzb/vFnnhD02dsVPSbP0pE3Mvn7cXQp+fFf81WH9CeVMG1EIQ/x
YACzA6LCPTVnlf91UE8VW89HYAHA4Y7u/2m7n5X+C3ahewLyJjHccL9NmOhRnDcP
deWChSw5b3DJxGiLLoFvG2tvZbCMa73e3siqYvd1QQBnpFu5URUrp3INAoGAQ20x
u6CvzxGaKVKq4W/9m/JP9bn5uJ1QFo6znh4x2Vd9w4u04ubmmIPpT2NAJMIWKCi0
E+oxJP6rACnstpTlxziChCRyM6o3FLBqCJirgCjzdbhFW/GJIJ0R3R6xsCpH+8Lk
3ZZ/XqD4D/yto1EnFZX547+TYbHwhtiPvRijlkECgYEAyxSTBvXGaAVFpX8ZOCdX
E/eavvf79hJNWpxV3I6HqT3u9MHCvvtl8/5HDWsdXAtqzSEInd02L1QsW2jcISmO
vOzI6n+pv885ATav3MckxvWJxYEKIBjYwToFFeLkUzhzJy9gLGhfgbw4n9fhwqEo
/XYqXK//AiJ8WBhGLEGXX9w=
-----END PRIVATE KEY-----\n";
}
