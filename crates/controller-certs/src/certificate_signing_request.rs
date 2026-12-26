use anyhow::{Context, Result};
use chrono::Utc;
use kubernetes_rs_common::resources::{
    CertificateSigningRequest, CertificateSigningRequestCondition, CertificateSigningRequestStatus,
    KeyUsage,
};
use kubernetes_rs_controller_core::worker_pool::spawn_workers;
use kubernetes_rs_storage::{build_key, extract_key, Storage, WorkQueue, WorkQueueConfig};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use crate::cert_authority::CertificateAuthority;
use crate::csr_approver_recognizers::{
    is_node_client_cert, is_self_node_client_cert, parse_csr as parse_approver_csr,
};
use crate::csr_sar_approver::{evaluate, SarDecision, SubjectAccessReviewer};
use crate::csr_signer_verify::{
    csr_verification_func_for_signer_name, parse_csr, KUBELET_SERVING_SIGNER_NAME,
    KUBE_APISERVER_CLIENT_KUBELET_SIGNER_NAME, KUBE_APISERVER_CLIENT_SIGNER_NAME,
    LEGACY_UNKNOWN_SIGNER_NAME,
};

/// The four signers `newCertificateSigningRequestSigningController` builds
/// (certificates.go:67-125).
pub const BUILTIN_SIGNER_NAMES: [&str; 4] = [
    KUBELET_SERVING_SIGNER_NAME,
    KUBE_APISERVER_CLIENT_KUBELET_SIGNER_NAME,
    KUBE_APISERVER_CLIENT_SIGNER_NAME,
    LEGACY_UNKNOWN_SIGNER_NAME,
];

/// Workers draining this controller's queue: upstream runs the signers and the
/// approver with `Run(ctx, 5)` (cmd/kube-controller-manager/app/certificates.go:81,94,107,120,206).
/// The csr-cleaner and root-ca-cert-publisher run at 1 (:251,:228) and are not this controller.
const CONCURRENT_CSR_SYNCS: usize = 5;

/// `certificates.IgnorableError` (certificate_controller.go:204-216): an error
/// that signals "retry with backoff" but is expected and not worth an error log.
#[derive(Debug)]
pub struct IgnorableError(pub String);

impl std::fmt::Display for IgnorableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for IgnorableError {}

/// CertificateSigningRequestController manages certificate signing requests.
///
/// This controller:
/// 1. Watches CertificateSigningRequest resources
/// 2. Validates certificate requests (PEM format)
/// 3. Auto-approves requests based on policy (e.g., kubelet certificates)
/// 4. Updates CSR status with approval/denial
///
/// Note: Actual certificate signing is typically handled by external signers
/// like cert-manager or cloud provider certificate managers in production.
/// This controller focuses on request validation and auto-approval.
pub struct CertificateSigningRequestController<S: Storage> {
    storage: Arc<S>,
    auto_approve_kubelet_certs: bool,
    /// Cluster signer. When present, the controller issues a certificate into
    /// `status.certificate` for approved CSRs (mirroring the upstream
    /// kube-controller-manager signer). When `None`, issuance is left to an
    /// external signer — the controller only validates + auto-approves.
    ca: HashMap<String, Arc<CertificateAuthority>>,
    /// When set, approval follows the upstream `sarApprover`
    /// (`pkg/controller/certificates/approver/sarapprove.go`): a recognized
    /// kubelet CSR is approved only if a SubjectAccessReview allows the
    /// requestor. When `None` the controller approves nothing.
    sar_reviewer: Option<Arc<dyn SubjectAccessReviewer>>,
    /// Upstream runs the approver and the signers as separate controllers
    /// (`certificatesigningrequest-approving-controller`,
    /// `certificatesigningrequest-signing-controller`; certificates.go:47,188),
    /// each selectable through `--controllers`. This one struct plays both
    /// roles; these flags switch a role off.
    approving: bool,
    signing: bool,
}

/// Aborts the wrapped task when dropped (Go's `ctx.Done()`).
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<S: Storage + 'static> CertificateSigningRequestController<S> {
    pub fn new(storage: Arc<S>) -> Self {
        Self {
            storage,
            auto_approve_kubelet_certs: true,
            ca: HashMap::new(),
            sar_reviewer: None,
            approving: true,
            signing: true,
        }
    }

    /// Enable/disable the approving role (`certificatesigningrequest-approving-controller`).
    pub fn with_approving(mut self, enabled: bool) -> Self {
        self.approving = enabled;
        self
    }

    /// Configure the signing role the way `newCertificateSigningRequestSigningController`
    /// (certificates.go:47-125) does: the signer CA files are read only when the
    /// signing controller is enabled (`BuildControllers`,
    /// controller-manager/app/helper.go, constructs only enabled controllers), so
    /// a missing or unreadable CA file never fails startup while signing is off.
    ///
    /// With any per-signer file set, the shared CA is used for no signer and a
    /// signer without its own files is skipped (certificates.go:155-185);
    /// otherwise `shared_ca` supplies the cluster CA for all four signers.
    pub fn with_signing_configuration(
        mut self,
        signing_enabled: bool,
        flags: &crate::flags_csr_signing::CsrSigningFlags,
        cert_ttl: std::time::Duration,
        shared_ca: impl FnOnce() -> Result<Option<Arc<CertificateAuthority>>>,
    ) -> Result<Self> {
        self.signing = signing_enabled;
        if !signing_enabled {
            return Ok(self);
        }
        if flags.any_specific_files_set() {
            for (signer, cert, key) in flags.signer_files() {
                let ca = CertificateAuthority::from_files(&cert, &key).map_err(|e| {
                    anyhow::anyhow!("failed to init {signer} certificate controller: {e:#}")
                })?;
                self = self.with_signer_certificate_authority(
                    signer,
                    Arc::new(ca.with_cert_ttl(cert_ttl)),
                );
            }
        } else if let Some(ca) = shared_ca()? {
            self = self.with_certificate_authority(ca);
        }
        Ok(self)
    }

    /// Enable/disable the signing role (`certificatesigningrequest-signing-controller`).
    pub fn with_signing(mut self, enabled: bool) -> Self {
        self.signing = enabled;
        self
    }

    /// Approve through SubjectAccessReviews (`sarApprover.handle`) instead of
    /// the built-in rule.
    pub fn with_sar_reviewer(mut self, reviewer: Arc<dyn SubjectAccessReviewer>) -> Self {
        self.sar_reviewer = Some(reviewer);
        self
    }

    /// Attach a cluster certificate authority so approved CSRs are signed
    /// in-process. Without it the controller behaves as before (approve only).
    ///
    /// The one CA serves all four built-in signers, as upstream does when only
    /// `--cluster-signing-{cert,key}-file` is given (certificates.go:155-185,
    /// `get*SignerFiles` return the cluster files when no per-signer file is set).
    pub fn with_certificate_authority(mut self, ca: Arc<CertificateAuthority>) -> Self {
        for name in BUILTIN_SIGNER_NAMES {
            self.ca.insert(name.to_string(), ca.clone());
        }
        self
    }

    /// Attach the CA of one built-in signer (a per-signer
    /// `--cluster-signing-<signer>-{cert,key}-file` pair). A built-in signer
    /// with no CA is skipped, as in `newCertificateSigningRequestSigningController`
    /// (certificates.go:66-125: "Skipping CSR signer controller because specific
    /// files were specified for other signers and not this one").
    pub fn with_signer_certificate_authority(
        mut self,
        signer_name: &str,
        ca: Arc<CertificateAuthority>,
    ) -> Self {
        self.ca.insert(signer_name.to_string(), ca);
        self
    }

    /// Whether a signer controller runs for `signer_name`.
    fn signs(&self, signer_name: &str) -> bool {
        self.ca.contains_key(signer_name)
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        use futures::StreamExt;

        info!("Starting CertificateSigningRequest controller");

        // `CSRSigningController.Run` runs `dynamicCertReloader` next to the
        // certificate controller (signer.go:104-109). One reloader per distinct
        // CA: the shared cluster CA serves four signers here, where upstream
        // builds four loaders over the same files.
        let _reloaders: Vec<AbortOnDrop> = {
            let mut seen: Vec<usize> = Vec::new();
            self.ca
                .values()
                .filter(|ca| {
                    let addr = Arc::as_ptr(ca) as usize;
                    !seen.contains(&addr) && {
                        seen.push(addr);
                        true
                    }
                })
                .filter_map(|ca| ca.run_reloader())
                .map(AbortOnDrop)
                .collect()
        };

        let queue = WorkQueue::named_with_config("certificate", Self::queue_config());

        // Upstream launches 5 workers per signer/approver over one shared queue
        // (`for i := 0; i < workers; i++ { go wait.UntilWithContext(ctx, worker, time.Second) }`);
        // a key in flight is never handed to a second worker.
        spawn_workers(CONCURRENT_CSR_SYNCS, &queue, |worker_queue| {
            let worker_self = Arc::clone(&self);
            async move {
                worker_self.worker(worker_queue).await;
            }
        });

        loop {
            self.enqueue_all(&queue).await;

            let prefix = kubernetes_rs_storage::build_prefix("certificatesigningrequests", None);
            let watch_result = self.storage.watch(&prefix).await;
            let mut watch = match watch_result {
                Ok(w) => w,
                Err(e) => {
                    error!("Failed to establish watch: {}, retrying", e);
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            // Informer resync, not a 30s sweep. Upstream's CSR controller is event
            // driven (certificate_controller.go:82-95 handlers enqueue on events;
            // :155 `AddRateLimited` on error); only the shared informer resyncs,
            // every `MinResyncPeriod` (12h) times a random 1-2 factor
            // (`cmd/kube-controller-manager/app/controllermanager.go:176-181`). A
            // 30s `queue.add` sweep would make a failing key immediately available
            // and defeat its rate-limited backoff. A watch gap re-enters the outer
            // loop, whose `enqueue_all` replays every CSR as a relist does. Same
            // change as replicaset / daemonset / endpointslice.
            let mut resync = tokio::time::interval(Self::resync_interval());
            resync.tick().await; // consume first immediate tick

            let mut watch_broken = false;
            while !watch_broken {
                tokio::select! {
                    event = watch.next() => {
                        match event {
                            Some(Ok(ev)) => {
                                let key = extract_key(&ev);
                                queue.add(key).await;
                            }
                            Some(Err(e)) => {
                                warn!("Watch error: {}, reconnecting", e);
                                watch_broken = true;
                            }
                            None => {
                                warn!("Watch stream ended, reconnecting");
                                watch_broken = true;
                            }
                        }
                    }
                    _ = resync.tick() => {
                        self.enqueue_all(&queue).await;
                    }
                }
            }
        }
    }
    /// Rate limiting of the `certificate` queue:
    /// `NewTypedItemExponentialFailureRateLimiter(200ms, 1000s)` max-of a
    /// 10 qps / burst 100 bucket (`certificate_controller.go:65-76`). The bucket
    /// is the `WorkQueue` default (`BucketRateLimiter::new(10.0, 100)`).
    pub fn queue_config() -> WorkQueueConfig {
        WorkQueueConfig {
            base_delay: std::time::Duration::from_millis(200),
            max_delay: std::time::Duration::from_secs(1000),
        }
    }

    /// Informer resync period (`controllermanager.go:176-181`).
    pub fn resync_interval() -> std::time::Duration {
        kubernetes_rs_controller_core::resync_period()
    }

    async fn worker(&self, queue: WorkQueue) {
        while let Some(key) = queue.get().await {
            let name = key
                .strip_prefix("certificatesigningrequests/")
                .unwrap_or(&key);
            let storage_key = build_key("certificatesigningrequests", None, name);
            match self
                .storage
                .get::<CertificateSigningRequest>(&storage_key)
                .await
            {
                Ok(resource) => match self.reconcile_csr(&resource).await {
                    Ok(()) => queue.forget(&key).await,
                    Err(e) => {
                        // `certificates.IgnorableError` (certificate_controller.go:204-216)
                        // is requeued like any error but logged quietly.
                        if e.downcast_ref::<IgnorableError>().is_some() {
                            debug!("Requeueing {}: {}", key, e);
                        } else {
                            error!("Failed to reconcile {}: {}", key, e);
                        }
                        queue.requeue_rate_limited(key.clone()).await;
                    }
                },
                Err(kubernetes_rs_common::Error::NotFound(_)) => {
                    // Resource was deleted — nothing to reconcile
                    queue.forget(&key).await;
                }
                // `certificate_controller.go syncFunc`: only NotFound means deleted; any other
                // read error is returned and the key requeued.
                Err(e) => {
                    error!("Failed to get {}: {}", key, e);
                    queue.requeue_rate_limited(key.clone()).await;
                }
            }
            queue.done(&key).await;
        }
    }

    async fn enqueue_all(&self, queue: &WorkQueue) {
        match self
            .storage
            .list::<CertificateSigningRequest>("/registry/certificatesigningrequests/")
            .await
        {
            Ok(items) => {
                for item in &items {
                    let key = format!("certificatesigningrequests/{}", item.metadata.name);
                    queue.add(key).await;
                }
            }
            Err(e) => {
                error!(
                    "Failed to list certificatesigningrequests for enqueue: {}",
                    e
                );
            }
        }
    }

    /// Main reconciliation loop - processes all CSR resources
    pub async fn reconcile_all(&self) -> Result<()> {
        debug!("Starting CertificateSigningRequest reconciliation");

        // List all CSRs (CSRs are cluster-scoped, not namespaced)
        let csrs: Vec<CertificateSigningRequest> = self
            .storage
            .list("/registry/certificatesigningrequests/")
            .await?;

        debug!(
            "Found {} certificate signing requests to reconcile",
            csrs.len()
        );

        for csr in csrs {
            if let Err(e) = self.reconcile_csr(&csr).await {
                error!("Failed to reconcile CSR {}: {}", &csr.metadata.name, e);
            }
        }

        Ok(())
    }

    /// Reconcile a single CertificateSigningRequest
    pub async fn reconcile_csr(&self, csr: &CertificateSigningRequest) -> Result<()> {
        let csr_name = &csr.metadata.name;

        debug!("Reconciling CSR {}", csr_name);

        // Spec validation belongs to the API server
        // (`ValidateCertificateSigningRequestCreate`); neither upstream controller
        // denies a CSR for an invalid spec. An unparsable request is an error from
        // the approver (sarapprove.go:83-85) and the signer (signer.go
        // `capihelper.ParseCSR`), retried without mutating the object.

        // Inspect existing conditions + whether a certificate was already issued.
        // certificate_controller.go syncFunc :194-197: a CSR that already has a
        // certificate is never handed to the approver or the signer.
        if csr
            .status
            .as_ref()
            .and_then(|s| s.certificate.as_ref())
            .is_some_and(|c| !c.is_empty())
        {
            debug!("CSR {} already has an issued certificate", csr_name);
            return Ok(());
        }

        let mut approved = false;
        if let Some(status) = &csr.status {
            if let Some(conditions) = &status.conditions {
                for condition in conditions {
                    match condition.type_.as_str() {
                        "Approved" => approved = true,
                        "Denied" => {
                            debug!("CSR {} is already denied", csr_name);
                            return Ok(());
                        }
                        // The signer ignores a CSR with a *true* Failed condition
                        // (`HasTrueCondition`, certificate_controller_utils.go:31-39:
                        // status True or empty); the check lives in
                        // `issue_certificate`. The approver does not look at it.
                        _ => {}
                    }
                }
            }
        }

        if approved {
            // Sign it ourselves if a cluster CA is configured; otherwise leave
            // issuance to an external signer (unchanged behaviour).
            if self.signing && self.signs(&csr.spec.signer_name) {
                return self.issue_certificate(csr).await;
            }
            debug!("CSR {} approved, awaiting external signer", csr_name);
            return Ok(());
        }

        // Auto-approve if policy allows, then issue immediately when we are the
        // signer so a freshly auto-approved kubelet CSR gets its cert in one pass.
        let approval_message = if self.approving {
            self.approval_message(csr).await?
        } else {
            None
        };
        if let Some(message) = approval_message {
            info!("Auto-approving CSR {}", csr_name);
            self.approve_csr(csr, &message).await?;
            if self.signing && self.signs(&csr.spec.signer_name) {
                let key = format!("/registry/certificatesigningrequests/{}", csr.metadata.name);
                if let Ok(approved_csr) = self.storage.get::<CertificateSigningRequest>(&key).await
                {
                    return self.issue_certificate(&approved_csr).await;
                }
            }
            return Ok(());
        }

        debug!(
            "CSR {} awaiting manual approval (signer: {})",
            csr_name, csr.spec.signer_name
        );

        Ok(())
    }

    /// The `Approved` condition message when this controller approves `csr`.
    ///
    /// With a SubjectAccessReview reviewer this is `sarApprover.handle`
    /// (sarapprove.go:90-114): recognizers are tried in order and the first
    /// allowed SAR wins; an unparsable request is an error, a recognized but
    /// unauthorized one is left alone (`IgnorableError`). Without a reviewer
    /// nothing is approved (no authorizer to consult).
    async fn approval_message(&self, csr: &CertificateSigningRequest) -> Result<Option<String>> {
        let Some(reviewer) = &self.sar_reviewer else {
            // `sarApprover` always holds a client to create SubjectAccessReviews
            // (certificates.go:70,195); recognition alone never authorizes
            // approval (sarapprove.go:90-114). With no reviewer there is nothing
            // to authorize against, so leave the CSR pending for an external or
            // manual approver instead of approving on the recognizers alone.
            debug!(
                "CSR {:?} left pending: no SubjectAccessReview reviewer configured",
                csr.metadata.name
            );
            return Ok(None);
        };
        let x509cr = crate::csr_approver_recognizers::parse_csr(&csr.spec.request)
            .map_err(|e| anyhow::anyhow!("unable to parse csr {:?}: {e}", csr.metadata.name))?;
        match evaluate(csr, &x509cr, reviewer.as_ref())
            .await
            .map_err(|e| anyhow::anyhow!(e))?
        {
            SarDecision::Approve { message } => Ok(Some(message.to_string())),
            SarDecision::NotRecognized => Ok(None),
            // sarapprove.go:107-109: `certificates.IgnorableError(...)`, an error
            // so the key is requeued with backoff.
            SarDecision::Ignored { tried } => Err(IgnorableError(format!(
                "recognized csr {:?} as {tried:?} but subject access review was not approved",
                csr.metadata.name
            ))
            .into()),
        }
    }

    /// Check if CSR should be auto-approved.
    ///
    /// Port of the recognizer half of `sarApprover.handle`
    /// (`pkg/controller/certificates/approver/sarapprove.go`): only node client
    /// certificates (`isNodeClientCert` / `isSelfNodeClientCert`) are ever
    /// auto-approved. `kubernetes.io/kubelet-serving` is never auto-approved
    /// upstream (it needs a human or an out-of-tree approver), and an
    /// unparseable request fails closed.
    ///
    /// Without a SubjectAccessReview reviewer the recognizers alone never approve (see `approval_message`); this only
    /// reports whether the request is a recognized node client certificate.
    pub fn should_auto_approve(&self, csr: &CertificateSigningRequest) -> Result<bool> {
        if !self.auto_approve_kubelet_certs {
            return Ok(false);
        }
        let Ok(x509cr) = parse_approver_csr(&csr.spec.request) else {
            return Ok(false);
        };
        Ok(is_self_node_client_cert(csr, &x509cr) || is_node_client_cert(csr, &x509cr))
    }

    /// Approve a CSR
    async fn approve_csr(&self, csr: &CertificateSigningRequest, message: &str) -> Result<()> {
        let mut updated_csr = csr.clone();

        // Add Approved condition
        let now = Utc::now().to_rfc3339();
        let condition = CertificateSigningRequestCondition {
            type_: "Approved".to_string(),
            status: "True".to_string(),
            reason: Some("AutoApproved".to_string()),
            message: Some(message.to_string()),
            last_update_time: Some(now.clone()),
            last_transition_time: Some(now),
        };

        let mut conditions = csr
            .status
            .as_ref()
            .and_then(|s| s.conditions.clone())
            .unwrap_or_default();
        conditions.push(condition);

        updated_csr.status = Some(CertificateSigningRequestStatus {
            conditions: Some(conditions),
            certificate: None, // External signer will add the certificate
        });

        // `sarApprover.handle` approves through
        // `CertificatesV1().CertificateSigningRequests().UpdateApproval`
        // (sarapprove.go:84-86): a PUT to `/approval`, which carries the
        // approval-specific authorization and admission. API-backed storage PUTs
        // the subresource; a direct backend falls back to a plain update.
        self.storage
            .update_subresource(
                &format!("/registry/certificatesigningrequests/{}", csr.metadata.name),
                "approval",
                &updated_csr,
            )
            .await
            .context("Failed to save CSR approval")?;

        info!(
            "Approved CSR {} - awaiting external signer",
            csr.metadata.name
        );
        Ok(())
    }

    /// Sign an approved CSR with the configured cluster CA and write the issued
    /// certificate into `status.certificate`. Port of `signer.handle`
    /// (signer.go:119-186): only a request-validation error marks the CSR
    /// `Failed`; a signing error is returned so the key is requeued with backoff.
    async fn issue_certificate(&self, csr: &CertificateSigningRequest) -> Result<()> {
        // signer.go:121: ignore a CSR with a true Failed condition
        // (`HasTrueCondition`: status True or empty).
        let failed = csr
            .status
            .as_ref()
            .and_then(|s| s.conditions.as_ref())
            .is_some_and(|cs| {
                cs.iter()
                    .any(|c| c.type_ == "Failed" && (c.status.is_empty() || c.status == "True"))
            });
        if failed {
            debug!("CSR {} has failed", csr.metadata.name);
            return Ok(());
        }
        let Some(ca) = self.ca.get(&csr.spec.signer_name) else {
            return Ok(());
        };

        // signer.go `handle` (:157): a controller exists only for the four
        // built-in signers; a CSR for any other signerName (example.com/foo,
        // an unknown kubernetes.io name) is not ours to sign.
        let Ok(verify) = csr_verification_func_for_signer_name(&csr.spec.signer_name) else {
            debug!(
                "CSR {} is for signer {:?}, not a built-in signer",
                csr.metadata.name, csr.spec.signer_name
            );
            return Ok(());
        };

        let request_pem = decode_request_pem(&csr.spec.request)
            .map_err(|e| anyhow::anyhow!("unable to parse csr {:?}: {e}", csr.metadata.name))?;
        // `capihelper.ParseCSR`; upstream returns "unable to parse csr" so the
        // key is retried, it does not fail the CSR.
        let parsed = parse_csr(request_pem.as_bytes())
            .map_err(|e| anyhow::anyhow!("unable to parse csr {:?}: {e}", csr.metadata.name))?;
        let usages: Vec<String> = csr
            .spec
            .usages
            .iter()
            .filter_map(|u| serde_json::to_value(u).ok())
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect();
        // `isRequestForSignerFn`: a verification error marks the CSR Failed
        // with reason SignerValidationFailure and leaves it unsigned (:174-190);
        // an unrecognized request is ignored.
        let (recognized, verdict) = verify(&parsed, &usages, &csr.spec.signer_name);
        if let Err(msg) = verdict {
            return self
                .fail_csr_with_reason(csr, "SignerValidationFailure", &msg)
                .await;
        }
        if !recognized {
            return Ok(());
        }

        let cert_pem = match ca.sign(&request_pem, &csr.spec.usages, csr.spec.expiration_seconds) {
            Ok(pem) => pem,
            // signer.go:170-174: `error auto signing csr: %v`, no Failed condition.
            Err(e) => return Err(anyhow::anyhow!("error auto signing csr: {e:#}")),
        };

        let mut updated = csr.clone();
        let status = updated
            .status
            .get_or_insert(CertificateSigningRequestStatus {
                conditions: None,
                certificate: None,
            });
        // `status.certificate` is `[]byte`: base64 of the PEM on the wire.
        status.certificate = Some({
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            STANDARD.encode(cert_pem)
        });

        // Status subresource write: CSR conditions and the issued certificate both
        // live under `.status`, which a full-object PUT strips (#1723).
        self.storage
            .update_status(
                &format!("/registry/certificatesigningrequests/{}", csr.metadata.name),
                &updated,
            )
            .await
            .context("Failed to persist issued certificate")?;

        info!("Issued certificate for CSR {}", csr.metadata.name);
        Ok(())
    }

    /// Add the `Failed` condition for a request-validation error
    /// (signer.go:133-146: Type Failed, Status True, Reason
    /// `SignerValidationFailure`, `LastUpdateTime` only: no `LastTransitionTime`).
    async fn fail_csr_with_reason(
        &self,
        csr: &CertificateSigningRequest,
        condition_reason: &str,
        reason: &str,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let condition = CertificateSigningRequestCondition {
            type_: "Failed".to_string(),
            status: "True".to_string(),
            reason: Some(condition_reason.to_string()),
            message: Some(reason.to_string()),
            last_update_time: Some(now),
            last_transition_time: None,
        };

        let mut conditions = csr
            .status
            .as_ref()
            .and_then(|s| s.conditions.clone())
            .unwrap_or_default();
        conditions.push(condition);
        let certificate = csr.status.as_ref().and_then(|s| s.certificate.clone());

        let mut updated = csr.clone();
        updated.status = Some(CertificateSigningRequestStatus {
            conditions: Some(conditions),
            certificate,
        });
        // Status subresource write: CSR conditions and the issued certificate both
        // live under `.status`, which a full-object PUT strips (#1723).
        self.storage
            .update_status(
                &format!("/registry/certificatesigningrequests/{}", csr.metadata.name),
                &updated,
            )
            .await
            .context("Failed to persist CSR failure")?;
        warn!("CSR {} failed: {}", csr.metadata.name, reason);
        Ok(())
    }

    /// Validate CSR spec (informational; the controller no longer denies on it).
    pub fn validate_csr_spec(
        &self,
        spec: &kubernetes_rs_common::resources::CertificateSigningRequestSpec,
    ) -> Result<()> {
        // Validate request is present
        if spec.request.is_empty() {
            return Err(anyhow::anyhow!("CSR request cannot be empty"));
        }

        // Validate signerName is present
        if spec.signer_name.is_empty() {
            return Err(anyhow::anyhow!("CSR signerName cannot be empty"));
        }

        // Validate usages
        if spec.usages.is_empty() {
            return Err(anyhow::anyhow!("CSR must specify at least one usage"));
        }

        // Validate known usages
        for usage in &spec.usages {
            self.validate_key_usage(usage)?;
        }

        // Validate the request format (PEM)
        self.validate_pem_format(&spec.request)
            .context("Invalid CSR request format")?;

        Ok(())
    }

    /// Validate PEM format
    fn validate_pem_format(&self, request: &str) -> Result<()> {
        use base64::{engine::general_purpose, Engine as _};

        // Decode base64
        let decoded = general_purpose::STANDARD.decode(request.trim()).or_else(
            |_| -> Result<Vec<u8>, base64::DecodeError> {
                // If not base64, try treating as raw PEM
                Ok(request.as_bytes().to_vec())
            },
        )?;

        // Parse PEM
        let pem_items = pem::parse_many(&decoded)?;
        let _ = pem_items
            .into_iter()
            .find(|p| p.tag() == "CERTIFICATE REQUEST" || p.tag() == "NEW CERTIFICATE REQUEST")
            .ok_or_else(|| anyhow::anyhow!("No certificate request found in PEM"))?;

        Ok(())
    }

    /// Validate key usage value
    pub fn validate_key_usage(&self, usage: &KeyUsage) -> Result<()> {
        // All defined KeyUsage variants are valid
        match usage {
            KeyUsage::Signing
            | KeyUsage::DigitalSignature
            | KeyUsage::ContentCommitment
            | KeyUsage::KeyEncipherment
            | KeyUsage::KeyAgreement
            | KeyUsage::DataEncipherment
            | KeyUsage::CertSign
            | KeyUsage::CRLSign
            | KeyUsage::EncipherOnly
            | KeyUsage::DecipherOnly
            | KeyUsage::Any
            | KeyUsage::ServerAuth
            | KeyUsage::ClientAuth
            | KeyUsage::CodeSigning
            | KeyUsage::EmailProtection
            | KeyUsage::SMIME
            | KeyUsage::IPSECEndSystem
            | KeyUsage::IPSECTunnel
            | KeyUsage::IPSECUser
            | KeyUsage::Timestamping
            | KeyUsage::OCSPSigning
            | KeyUsage::MicrosoftSGC
            | KeyUsage::NetscapeSGC => Ok(()),
            KeyUsage::Unknown(u) => Err(anyhow::anyhow!("unsupported CSR usage {u:?}")),
        }
    }
}

/// Decode `spec.request` into PEM text. The field is `[]byte` on the wire
/// (base64-encoded PEM); fall back to treating it as raw PEM, matching
/// `validate_pem_format`.
fn decode_request_pem(request: &str) -> Result<String> {
    use base64::{engine::general_purpose, Engine as _};
    let bytes = general_purpose::STANDARD
        .decode(request.trim())
        .unwrap_or_else(|_| request.as_bytes().to_vec());
    String::from_utf8(bytes).context("CSR request is not valid UTF-8 PEM")
}
