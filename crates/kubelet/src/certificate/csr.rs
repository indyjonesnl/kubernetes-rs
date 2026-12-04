//! Port of `staging/src/k8s.io/client-go/util/certificate/csr/csr.go`:
//! `RequestCertificateWithContext`, `WaitForCertificate` and
//! `DurationToExpirationSeconds`, over a small CSR API client trait so the
//! flow can run against fakes (upstream uses `fake.Clientset` reactors).
//!
//! Deviations: only `certificates.k8s.io/v1` is used (v1beta1 was removed in
//! 1.22, so the `create`/`get`/`WaitForCertificate` fallbacks are dropped), and
//! `WaitForCertificate` polls `get` of the named CSR instead of list+watch
//! with a `metadata.name` field selector; a NotFound after creation maps to the
//! watch handler's `watch.Deleted` branch.

use std::time::Duration;

use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use kubernetes_rs_client::http::{ApiClient, GetError};
use kubernetes_rs_common::resources::{
    CertificateSigningRequest, CertificateSigningRequestSpec, KeyUsage,
};
use kubernetes_rs_common::types::ObjectMeta;
use rcgen::KeyPair;

use super::bootstrap::{check_csr, ensure_compatible};

const CSR_PATH: &str = "/apis/certificates.k8s.io/v1/certificatesigningrequests";

/// The API error classes `csr.go` distinguishes (`apierrors.IsAlreadyExists`,
/// `apierrors.IsNotFound`).
#[derive(Debug)]
pub enum CsrApiError {
    AlreadyExists,
    NotFound,
    Other(String),
}

impl std::fmt::Display for CsrApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CsrApiError::AlreadyExists => write!(f, "already exists"),
            CsrApiError::NotFound => write!(f, "not found"),
            CsrApiError::Other(m) => write!(f, "{m}"),
        }
    }
}

/// The subset of `CertificatesV1().CertificateSigningRequests()` used by
/// `csr.go`: `Create` and `Get`.
#[async_trait]
pub trait CsrClient: Send + Sync {
    async fn create(
        &self,
        csr: &CertificateSigningRequest,
    ) -> Result<CertificateSigningRequest, CsrApiError>;
    async fn get(&self, name: &str) -> Result<CertificateSigningRequest, CsrApiError>;
}

#[async_trait]
impl CsrClient for ApiClient {
    async fn create(
        &self,
        csr: &CertificateSigningRequest,
    ) -> Result<CertificateSigningRequest, CsrApiError> {
        let (code, res) = self
            .post_with_status::<_, CertificateSigningRequest>(CSR_PATH, csr)
            .await;
        res.map_err(|e| match code {
            409 => CsrApiError::AlreadyExists,
            404 => CsrApiError::NotFound,
            _ => CsrApiError::Other(e.to_string()),
        })
    }

    async fn get(&self, name: &str) -> Result<CertificateSigningRequest, CsrApiError> {
        ApiClient::get(self, &format!("{CSR_PATH}/{name}"))
            .await
            .map_err(|e| match e {
                GetError::NotFound(_) => CsrApiError::NotFound,
                GetError::Other(e) => CsrApiError::Other(e.to_string()),
            })
    }
}

/// `DurationToExpirationSeconds` (csr.go:104): `int32(duration / time.Second)`.
pub fn duration_to_expiration_seconds(duration: Duration) -> i32 {
    // Go's int32 conversion truncates; `as` has the same semantics.
    duration.as_secs() as i32
}

/// `RequestCertificateWithContext` (csr.go:61): create the CSR, or reuse a
/// compatible existing one of the same name. Returns `(name, uid)`.
pub async fn request_certificate(
    client: &dyn CsrClient,
    csr_pem: &str,
    name: &str,
    signer_name: &str,
    requested_duration: Option<Duration>,
    usages: Vec<KeyUsage>,
    key: &KeyPair,
) -> Result<(String, String)> {
    let mut csr = CertificateSigningRequest {
        api_version: "certificates.k8s.io/v1".into(),
        kind: "CertificateSigningRequest".into(),
        metadata: ObjectMeta {
            name: name.to_string(),
            ..Default::default()
        },
        spec: CertificateSigningRequestSpec {
            request: STANDARD.encode(csr_pem),
            signer_name: signer_name.into(),
            usages,
            ..Default::default()
        },
        status: None,
    };
    if name.is_empty() {
        csr.metadata.generate_name = Some("csr-".into());
    }
    if let Some(d) = requested_duration {
        csr.spec.expiration_seconds = Some(duration_to_expiration_seconds(d));
    }

    match client.create(&csr).await {
        Ok(created) => Ok((created.metadata.name, created.metadata.uid)),
        Err(CsrApiError::AlreadyExists) if !name.is_empty() => {
            tracing::info!("csr for this node already exists, reusing");
            let req = client
                .get(name)
                .await
                .map_err(|e| anyhow!("cannot retrieve certificate signing request: {e}"))?;
            ensure_compatible(&req, csr_pem, signer_name, key)
                .map_err(|e| anyhow!("retrieved csr is not compatible: {e}"))?;
            tracing::info!("csr for this node is still valid");
            Ok((req.metadata.name, req.metadata.uid))
        }
        Err(e) => Err(anyhow!("cannot create certificate signing request: {e}")),
    }
}

/// `WaitForCertificate` (csr.go:177): wait until the CSR is approved and
/// issued, or fail on denial, failure, deletion, UID change or `timeout`.
pub async fn wait_for_certificate(
    client: &dyn CsrClient,
    name: &str,
    uid: &str,
    timeout: Duration,
) -> Result<Vec<u8>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match client.get(name).await {
            Ok(csr) => {
                if let Some(cert) = check_csr(&csr, uid)? {
                    return Ok(cert);
                }
            }
            Err(CsrApiError::NotFound) => bail!("csr {name:?} was deleted"),
            Err(e) => tracing::debug!("Error fetching certificate signing request: {e}"),
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("timed out waiting for the condition");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
