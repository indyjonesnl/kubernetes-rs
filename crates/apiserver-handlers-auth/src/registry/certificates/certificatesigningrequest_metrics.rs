//! `apiserver_certificates_registry_csr_*_duration_total` — port of
//! `pkg/registry/certificates/certificates/storage/metrics.go` (release-1.35).

use std::sync::LazyLock;

use async_trait::async_trait;
use base64::Engine as _;
use kubernetes_rs_apiserver_registry::generic::store::{BeginUpdate, Finish, UpdateOptions};
use kubernetes_rs_apiserver_registry::rest::RequestContext;
use kubernetes_rs_common::resources::CertificateSigningRequest;
use kubernetes_rs_common::Result;
use prometheus::{IntCounterVec, Opts};

fn counter(name: &str, help: &str) -> IntCounterVec {
    let c = IntCounterVec::new(
        Opts::new(name, help)
            .namespace("apiserver")
            .subsystem("certificates_registry"),
        &["signerName"],
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &c);
    c
}

/// `csrDurationRequested` (:44-54).
pub static CSR_REQUESTED_DURATION: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "csr_requested_duration_total",
        "[ALPHA] Total number of issued CSRs with a requested duration, sliced by signer (only kubernetes.io signer names are specifically identified)",
    )
});

/// `csrDurationHonored` (:56-66).
pub static CSR_HONORED_DURATION: LazyLock<IntCounterVec> = LazyLock::new(|| {
    counter(
        "csr_honored_duration_total",
        "[ALPHA] Total number of issued CSRs with a requested duration that was honored, sliced by signer (only kubernetes.io signer names are specifically identified)",
    )
});

/// `countCSRDurationMetric` (:82-140), the status store's `BeginUpdate`.
pub struct CountCsrDuration {
    pub requested: IntCounterVec,
    pub honored: IntCounterVec,
}

/// The `FinishFunc` of one update attempt: what to count if it succeeds.
struct Finishing {
    requested: IntCounterVec,
    honored: IntCounterVec,
    issued: Option<Issued>,
}

/// A certificate being issued for a CSR that requested a duration.
struct Issued {
    name: String,
    signer_name: String,
    expiration_seconds: i32,
    certificate: String,
}

#[async_trait]
impl Finish for Finishing {
    async fn finish(self: Box<Self>, success: bool) {
        let Some(issued) = self.issued.filter(|_| success) else {
            return;
        };
        let signer = compress_signer_name(&issued.signer_name);
        self.requested.with_label_values(&[signer]).inc();

        match first_certificate_lifetime(&issued.certificate) {
            Ok(lifetime) => {
                if is_duration_honored(i64::from(issued.expiration_seconds), lifetime) {
                    self.honored.with_label_values(&[signer]).inc();
                }
            }
            Err(error) => tracing::error!(
                "metrics recording failed to parse certificate for CSR {}: {error}",
                issued.name
            ),
        }
    }
}

/// `NotAfter - NotBefore`, in seconds, of `cert.ParseCertsPEM(..)[0]`
/// (client-go/util/cert/pem.go:35-62): only `CERTIFICATE` blocks without
/// headers count, and any of them failing to parse fails the whole call.
/// `certificate` is the base64 of the PEM data, as `[]byte` is on the wire.
fn first_certificate_lifetime(certificate: &str) -> std::result::Result<i64, String> {
    let pem = base64::engine::general_purpose::STANDARD
        .decode(certificate)
        .map_err(|e| e.to_string())?;
    let mut first = None;
    for block in pem::parse_many(pem).map_err(|e| e.to_string())? {
        if block.tag() != "CERTIFICATE" || block.headers().iter().next().is_some() {
            continue;
        }
        let (_, parsed) =
            x509_parser::parse_x509_certificate(block.contents()).map_err(|e| e.to_string())?;
        let validity = parsed.validity();
        first.get_or_insert(validity.not_after.timestamp() - validity.not_before.timestamp());
    }
    first.ok_or_else(|| "data does not contain any valid RSA or ECDSA certificates".to_string())
}

/// `isDurationHonored` (:142-152), in seconds.
fn is_duration_honored(want: i64, got: i64) -> bool {
    // short-lived cert backdating + 5% of want
    let max_delta = 5 * 60 + want / 20;
    (want - got).abs() < max_delta
}

/// `compressSignerName` (:154-160).
fn compress_signer_name(name: &str) -> &str {
    if name.starts_with("kubernetes.io/") {
        name
    } else {
        "other"
    }
}

/// `status.certificate`, when one has been issued.
fn issued_certificate(csr: &CertificateSigningRequest) -> Option<&String> {
    let certificate = csr.status.as_ref()?.certificate.as_ref()?;
    (!certificate.is_empty()).then_some(certificate)
}

#[async_trait]
impl BeginUpdate<CertificateSigningRequest> for CountCsrDuration {
    async fn begin_update(
        &self,
        _ctx: &RequestContext,
        obj: &mut CertificateSigningRequest,
        old: &mut CertificateSigningRequest,
        options: &UpdateOptions,
    ) -> Result<Box<dyn Finish>> {
        // Dry runs persist nothing, a certificate already there was counted,
        // and a CSR without `expirationSeconds` does not use the feature.
        // Unissued CSRs are not counted either: the metrics are about what
        // the signer does, not the approver.
        let issued = match (old.spec.expiration_seconds, issued_certificate(obj)) {
            (Some(expiration_seconds), Some(certificate))
                if !options.dry_run && issued_certificate(old).is_none() =>
            {
                Some(Issued {
                    name: old.metadata.name.clone(),
                    signer_name: old.spec.signer_name.clone(),
                    expiration_seconds,
                    certificate: certificate.clone(),
                })
            }
            _ => None,
        };
        Ok(Box::new(Finishing {
            requested: self.requested.clone(),
            honored: self.honored.clone(),
            issued,
        }))
    }
}
