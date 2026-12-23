//! Detection of webhook serving certificates with deprecated characteristics.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/util/x509metrics/server_cert_deprecations.go`
//! (release-1.35) with the counters of
//! `staging/src/k8s.io/apiserver/pkg/util/webhook/metrics.go:24-52`.
//!
//! Upstream wraps the `RoundTripper` and reads the error or
//! `resp.TLS.PeerCertificates`; hyper exposes neither the certificates nor a
//! typed verification error, so the same two checks sit around the rustls
//! certificate verifier and the caller reports them after the round trip.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use prometheus::{IntCounter, Opts};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use x509_parser::prelude::{FromDer, X509Certificate};

fn counter(name: &str, help: &str) -> IntCounter {
    let c = IntCounter::with_opts(
        Opts::new(name, help)
            .namespace("apiserver")
            .subsystem("webhooks"),
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &c);
    c
}

/// `x509MissingSANCounter`.
static MISSING_SAN: LazyLock<IntCounter> = LazyLock::new(|| {
    counter(
        "x509_missing_san_total",
        "Counts the number of requests to servers missing SAN extension in their serving certificate OR the number of connection failures due to the lack of x509 certificate SAN extension missing (either/or, based on the runtime environment)",
    )
});

/// `x509InsecureSHA1Counter`.
static INSECURE_SHA1: LazyLock<IntCounter> = LazyLock::new(|| {
    counter(
        "x509_insecure_sha1_total",
        "Counts the number of requests to servers with insecure SHA1 signatures in their serving certificate OR the number of connection failures due to the insecure SHA1 signatures (either/or, based on the runtime environment)",
    )
});

/// `sha1WithRSAEncryption` and `ecdsa-with-SHA1` (Go's `x509.SHA1WithRSA` and
/// `x509.ECDSAWithSHA1`).
const SHA1_SIGNATURE_OIDS: [&str; 2] = ["1.2.840.113549.1.1.5", "1.2.840.10045.4.1"];

/// What one round trip's server certificates showed.
#[derive(Debug, Default)]
pub struct DeprecatedCertificates {
    missing_san: AtomicBool,
    insecure_sha1: AtomicBool,
}

impl DeprecatedCertificates {
    /// `counterRaiser.IncreaseMetricsCounter` for each deprecation seen: log,
    /// audit annotation on the current request, counter.
    pub fn report(&self, url: &str) {
        let host = url::Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string));
        let raise = |seen: &AtomicBool, counter: &IntCounter, id: &str, reason: &str| {
            if !seen.swap(false, Ordering::Relaxed) {
                return;
            }
            if let Some(host) = &host {
                // `URL.Hostname()` strips the brackets of an IPv6 literal.
                let host = host.trim_start_matches('[').trim_end_matches(']');
                let prefix = format!("{id}.invalid-cert.kubernetes.io");
                tracing::info!(
                    "{prefix}: invalid certificate detected connecting to {host:?}: {reason}"
                );
                crate::audit::add_audit_annotation(&format!("{prefix}/{host}"), reason);
            }
            counter.inc();
        };
        raise(
            &self.missing_san,
            &MISSING_SAN,
            "missing-san",
            "relies on a legacy Common Name field instead of the SAN extension for subject validation",
        );
        raise(
            &self.insecure_sha1,
            &INSECURE_SHA1,
            "insecure-sha1",
            "uses an insecure SHA-1 signature",
        );
    }
}

/// `matchHostnames` of `crypto/x509` (verify.go): equal label count, label by
/// label, a leftmost `*` matching any one label.
fn match_hostnames(pattern: &str, host: &str) -> bool {
    let pattern = pattern.to_ascii_lowercase();
    let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    if pattern.is_empty() || host.is_empty() {
        return false;
    }
    let pattern: Vec<&str> = pattern.split('.').collect();
    let host: Vec<&str> = host.split('.').collect();
    pattern.len() == host.len()
        && pattern
            .iter()
            .zip(&host)
            .enumerate()
            .all(|(i, (p, h))| (i == 0 && *p == "*") || p == h)
}

/// All Go's "relies on legacy Common Name field" error checks besides the
/// absent SAN extension (`HostnameError.Error`). It applies to IP hosts too:
/// `VerifyHostname` returns the same `HostnameError` for them.
fn common_name_matches(cert: &X509Certificate<'_>, server_name: &ServerName<'_>) -> bool {
    let host = server_name.to_str();
    cert.subject()
        .iter_common_name()
        // Go's `Subject.CommonName` is the last one.
        .last()
        .and_then(|cn| cn.as_str().ok())
        .is_some_and(|cn| match_hostnames(cn, &host))
}

/// `missingSANChecker.CheckRoundTripError`.
fn relies_on_common_name(
    error: &rustls::Error,
    leaf: &CertificateDer<'_>,
    server_name: &ServerName<'_>,
) -> bool {
    if !matches!(
        error,
        rustls::Error::InvalidCertificate(
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
        )
    ) {
        return false;
    }
    X509Certificate::from_der(leaf).is_ok_and(|(_, cert)| {
        cert.subject_alternative_name()
            .is_ok_and(|san| san.is_none())
            && common_name_matches(&cert, server_name)
    })
}

/// `sha1SignatureChecker.CheckPeerCertificates`: a presented certificate that
/// is not self-signed and carries a SHA-1 signature.
fn has_sha1_signature(certs: &[&CertificateDer<'_>]) -> bool {
    certs.iter().any(|der| {
        X509Certificate::from_der(der).is_ok_and(|(_, cert)| {
            let oid = cert.signature_algorithm.algorithm.to_id_string();
            SHA1_SIGNATURE_OIDS.contains(&oid.as_str())
                && cert.issuer().as_raw() != cert.subject().as_raw()
        })
    })
}

/// The wrapped verifier: it decides, this only records.
#[derive(Debug)]
pub(crate) struct DeprecationChecker {
    pub(crate) inner: Arc<dyn ServerCertVerifier>,
    pub(crate) found: Arc<DeprecatedCertificates>,
}

impl ServerCertVerifier for DeprecationChecker {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let result = self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        );
        let presented: Vec<&CertificateDer<'_>> =
            std::iter::once(end_entity).chain(intermediates).collect();
        match &result {
            Ok(_) => {
                if has_sha1_signature(&presented) {
                    self.found.insecure_sha1.store(true, Ordering::Relaxed);
                }
            }
            Err(e) => {
                if relies_on_common_name(e, end_entity, server_name) {
                    self.found.missing_san.store(true, Ordering::Relaxed);
                }
                // `sha1SignatureChecker.CheckRoundTripError`: the chain failed
                // on the signature algorithm, and that algorithm is SHA-1.
                if matches!(
                    e,
                    rustls::Error::InvalidCertificate(
                        CertificateError::UnsupportedSignatureAlgorithmContext { .. }
                    )
                ) && has_sha1_signature(&presented)
                {
                    self.found.insecure_sha1.store(true, Ordering::Relaxed);
                }
            }
        }
        result
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}
