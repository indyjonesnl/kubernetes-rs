//! Detection of webhook serving certificates with deprecated characteristics.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/util/x509metrics/server_cert_deprecations.go`
//! (release-1.35) with the counters of
//! `staging/src/k8s.io/apiserver/pkg/util/webhook/metrics.go:24-52`, and the
//! aggregator's of `staging/src/k8s.io/kube-aggregator/pkg/apiserver/metrics.go`.
//!
//! Upstream wraps the `RoundTripper` and reads the error or
//! `resp.TLS.PeerCertificates`; hyper exposes neither the certificates nor a
//! typed verification error, so the same two checks sit around the rustls
//! certificate verifier and the caller reports them after the round trip.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use crate::egress_http::{EgressHttpError, EgressHttpResponse};
use prometheus::{IntCounter, Opts};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use x509_parser::prelude::{FromDer, X509Certificate};

fn counter(subsystem: &str, name: &str, help: &str) -> IntCounter {
    let c = IntCounter::with_opts(
        Opts::new(name, help)
            .namespace("apiserver")
            .subsystem(subsystem),
    )
    .expect("valid metric");
    let _ =
        kubernetes_rs_common::observability::register_tracked(prometheus::default_registry(), &c);
    c
}

const MISSING_SAN_HELP: &str = "Counts the number of requests to servers missing SAN extension in their serving certificate OR the number of connection failures due to the lack of x509 certificate SAN extension missing (either/or, based on the runtime environment)";
const INSECURE_SHA1_HELP: &str = "Counts the number of requests to servers with insecure SHA1 signatures in their serving certificate OR the number of connection failures due to the insecure SHA1 signatures (either/or, based on the runtime environment)";

/// `x509MissingSANCounter` and `x509InsecureSHA1Counter` of one subsystem.
struct Counters {
    missing_san: IntCounter,
    insecure_sha1: IntCounter,
}

impl Counters {
    fn new(subsystem: &str) -> Self {
        Self {
            missing_san: counter(subsystem, "x509_missing_san_total", MISSING_SAN_HELP),
            insecure_sha1: counter(subsystem, "x509_insecure_sha1_total", INSECURE_SHA1_HELP),
        }
    }
}

static WEBHOOKS: LazyLock<Counters> = LazyLock::new(|| Counters::new("webhooks"));
static KUBE_AGGREGATOR: LazyLock<Counters> = LazyLock::new(|| Counters::new("kube_aggregator"));

/// `sha1WithRSAEncryption` and `ecdsa-with-SHA1` (Go's `x509.SHA1WithRSA` and
/// `x509.ECDSAWithSHA1`).
const SHA1_SIGNATURE_OIDS: [&str; 2] = ["1.2.840.113549.1.1.5", "1.2.840.10045.4.1"];

/// What a transport's verifier saw of each accepted leaf certificate with a
/// deprecation, for `CheckPeerCertificates` on the `resp.TLS` of every round
/// trip: pooled connections and resumed sessions do not verify again, and a
/// transport can reach several backends. A failed handshake is classified from
/// its own round trip's error instead ([`Deprecations::of_error`]).
#[derive(Debug, Default)]
pub struct DeprecatedCertificates {
    peers: Mutex<HashMap<Vec<u8>, Deprecations>>,
}

/// The deprecations of one round trip.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Deprecations {
    missing_san: bool,
    insecure_sha1: bool,
}

/// The `presented` name of the error the recording verifier returns where Go's
/// is "x509: certificate relies on legacy Common Name field" (rustls reads it
/// back as "certificate is only valid for ...").
const LEGACY_COMMON_NAME: &str = "a legacy Common Name field, use SANs instead";

/// The DER contents of the `sha1WithRSAEncryption` and `ecdsa-with-SHA1` OIDs.
const SHA1_SIGNATURE_OID_DER: [&[u8]; 2] = [
    &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x05],
    &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x01],
];

impl Deprecations {
    /// `CheckRoundTripError` of both checkers, on the TLS error in the chain of
    /// a round trip's error.
    pub fn of_error(error: &(dyn std::error::Error + 'static)) -> Self {
        let mut next = Some(error);
        while let Some(e) = next {
            if let Some(tls) = e.downcast_ref::<rustls::Error>() {
                return Self::of_tls_error(tls);
            }
            // `io::Error::source` skips the error it wraps.
            next = match e
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
            {
                Some(inner) => Some(inner),
                None => e.source(),
            };
        }
        Self::default()
    }

    fn of_tls_error(error: &rustls::Error) -> Self {
        let rustls::Error::InvalidCertificate(error) = error else {
            return Self::default();
        };
        match error {
            CertificateError::NotValidForNameContext { presented, .. } => Self {
                missing_san: presented.iter().any(|p| p == LEGACY_COMMON_NAME),
                ..Self::default()
            },
            CertificateError::UnsupportedSignatureAlgorithmContext {
                signature_algorithm_id,
                ..
            } => Self {
                insecure_sha1: SHA1_SIGNATURE_OID_DER
                    .iter()
                    .any(|oid| signature_algorithm_id.windows(oid.len()).any(|w| w == *oid)),
                ..Self::default()
            },
            _ => Self::default(),
        }
    }

    /// `counterRaiser.IncreaseMetricsCounter` for each deprecation of a webhook
    /// round trip to `url`: log, audit annotation on the current request,
    /// counter.
    pub fn report(self, url: &str) {
        self.report_to(url, &WEBHOOKS);
    }

    /// [`Self::report`] with the aggregated API proxy's counters
    /// (`handler_proxy.go:232`).
    pub fn report_aggregator(self, url: &str) {
        self.report_to(url, &KUBE_AGGREGATOR);
    }

    fn report_to(self, url: &str, counters: &Counters) {
        let host = url::Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string));
        let raise = |seen: bool, counter: &IntCounter, id: &str, reason: &str| {
            if !seen {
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
            self.missing_san,
            &counters.missing_san,
            "missing-san",
            "relies on a legacy Common Name field instead of the SAN extension for subject validation",
        );
        raise(
            self.insecure_sha1,
            &counters.insecure_sha1,
            "insecure-sha1",
            "uses an insecure SHA-1 signature",
        );
    }
}

impl DeprecatedCertificates {
    /// The deprecations of a response over the connection with this leaf
    /// certificate.
    pub fn of_leaf(&self, leaf: Option<&[u8]>) -> Deprecations {
        let peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        leaf.and_then(|leaf| peers.get(leaf).copied())
            .unwrap_or_default()
    }

    /// The deprecations of a `reqwest` round trip, of a client built with
    /// `tls_info`.
    pub fn of_reqwest(&self, sent: &Result<reqwest::Response, reqwest::Error>) -> Deprecations {
        match sent {
            Ok(response) => self.of_leaf(
                response
                    .extensions()
                    .get::<reqwest::tls::TlsInfo>()
                    .and_then(|tls| tls.peer_certificate()),
            ),
            Err(e) => Deprecations::of_error(e),
        }
    }

    /// The deprecations of an [`EgressHttpClient`](crate::egress_http::EgressHttpClient)
    /// round trip.
    pub fn of_egress(&self, sent: &Result<EgressHttpResponse, EgressHttpError>) -> Deprecations {
        match sent {
            Ok(response) => self.of_leaf(response.peer_certificate.as_deref()),
            Err(e) => e.deprecations,
        }
    }

    fn record_peer(&self, leaf: &[u8], seen: Deprecations) {
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        if seen == Deprecations::default() {
            peers.remove(leaf);
        } else {
            peers.insert(leaf.to_vec(), seen);
        }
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

/// `hasSAN`.
fn lacks_san(leaf: &CertificateDer<'_>) -> bool {
    X509Certificate::from_der(leaf).is_ok_and(|(_, cert)| {
        cert.subject_alternative_name()
            .is_ok_and(|san| san.is_none())
    })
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
    lacks_san(leaf)
        && X509Certificate::from_der(leaf)
            .is_ok_and(|(_, cert)| common_name_matches(&cert, server_name))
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
        match result {
            // `missingSANChecker.CheckPeerCertificates` (only an unverified
            // connection gets here without a SAN) and
            // `sha1SignatureChecker.CheckPeerCertificates`.
            Ok(verified) => {
                self.found.record_peer(
                    end_entity,
                    Deprecations {
                        missing_san: lacks_san(end_entity),
                        insecure_sha1: has_sha1_signature(&presented),
                    },
                );
                Ok(verified)
            }
            Err(e) if relies_on_common_name(&e, end_entity, server_name) => Err(
                rustls::Error::InvalidCertificate(CertificateError::NotValidForNameContext {
                    expected: server_name.to_owned(),
                    presented: vec![LEGACY_COMMON_NAME.to_string()],
                }),
            ),
            Err(e) => Err(e),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Two backends of one transport: each response counts its own certificate.
    #[test]
    fn a_response_counts_the_certificate_of_its_own_connection() {
        let found = DeprecatedCertificates::default();
        let sha1 = Deprecations {
            missing_san: false,
            insecure_sha1: true,
        };
        found.record_peer(b"sha1", sha1);
        found.record_peer(b"clean", Deprecations::default());
        assert_eq!(found.of_leaf(Some(b"clean")), Deprecations::default());
        assert_eq!(found.of_leaf(Some(b"sha1")), sha1);
        assert_eq!(found.of_leaf(None), Deprecations::default());
    }
}
