//! `clientCertificateExpirationHistogram` (x509.go:49-76, :184): the x509 authn
//! path observes the leaf's remaining lifetime in seconds, signed, right after
//! the leaf parses -- upstream observes before `Verify`, and cannot do so on an
//! unparsable chain. The histogram is process-global and unlabelled, so these
//! tests use a lock and relative deltas (parallel tests in this binary may
//! also observe the same family; `warnafter_*` tests in `mw_unit` work the
//! same way).

use kubernetes_rs_middleware::authentication_metrics::{
    client_certificate_expiration_sample_count, observe_client_certificate_expiration,
};
use kubernetes_rs_middleware::user_from_client_cert_der;
use std::sync::Mutex;

static LOCK: Mutex<()> = Mutex::new(());

fn sample_count() -> u64 {
    client_certificate_expiration_sample_count()
}

/// Build a DER-encoded self-signed cert with the given CN and rcgen's
/// default validity (1975 -> 4096), so the observation lands in the top
/// bucket. The crate has no `time` dependency, so a custom past `not_after`
/// cannot be built here; the negative-remaining case is exercised directly
/// against the observe fn below instead.
fn cert_der_default(common_name: &str) -> Vec<u8> {
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, common_name);
    params.distinguished_name = dn;
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    cert.der().as_ref().to_vec()
}

#[test]
fn client_cert_expiration_records_observation_for_valid_chain() {
    let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let before = sample_count();
    let der = cert_der_default("test-subject");
    let user = user_from_client_cert_der(&[der]).expect("should authenticate");
    assert_eq!(user.username, "test-subject");
    assert!(
        sample_count() > before,
        "the leaf's remaining lifetime should be observed"
    );
}

#[test]
fn client_cert_expiration_observes_negative_remaining() {
    let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let before = sample_count();
    // A leaf past its notAfter (e.g. one the TLS layer already accepted but
    // that has since expired) observes a negative value -- x509.go:184
    // observes before Verify, so the sign is passed through verbatim.
    observe_client_certificate_expiration(-1.5);
    assert!(sample_count() > before);
}

#[test]
fn client_cert_expiration_garbage_chain_is_not_observed_and_returns_none() {
    let _g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // A chain that does not parse cannot be observed (the remaining lifetime
    // is unreadable) and is not authenticated -- upstream cannot do either,
    // its `req.TLS.PeerCertificates` are already parseable.
    assert!(user_from_client_cert_der(&[vec![0xde, 0xad, 0xbe, 0xef]]).is_none());
    assert!(user_from_client_cert_der(&[]).is_none());
}
