//! `clientCertificateExpirationHistogram` (x509.go:49-76, :183-184): every x509
//! authenticator observes the leaf's remaining lifetime in seconds, signed,
//! BEFORE `Verify`, so a certificate that then fails verification (untrusted,
//! expired) is observed too, while a request with no usable verify options
//! (`!ok`, x509.go:141-145) or no certificate is not.
//!
//! The histogram is process-global and unlabelled, and other tests in this
//! binary authenticate certificates concurrently. Those use rcgen's default
//! validity (1975 -> 4096) and so only land in the `+Inf` bucket; these tests
//! pick their `notAfter` to land in a bucket nobody else uses and assert on
//! that bucket's cumulative count, under a lock.

use kubernetes_rs_middleware::authentication_metrics::client_certificate_expiration_bucket_count as bucket;
use kubernetes_rs_middleware::secure_serving::authn::{
    AuthRequest, CaContent, RequestAuthenticator, X509Authenticator,
};
use kubernetes_rs_middleware::user_from_client_cert_der;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

static LOCK: Mutex<()> = Mutex::const_new(());

/// Upper bounds of the buckets straddling a 3-day remaining lifetime
/// (172800 < 259200 <= 345600).
const LE_2D: f64 = 172800.0;
const LE_4D: f64 = 345600.0;
const LE_0: f64 = 0.0;

struct Pki {
    ca: rcgen::Certificate,
    ca_key: rcgen::KeyPair,
}

fn pki() -> Pki {
    let mut p = rcgen::CertificateParams::default();
    p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    p.distinguished_name.push(rcgen::DnType::CommonName, "ca");
    p.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::DigitalSignature,
    ];
    let key = rcgen::KeyPair::generate().unwrap();
    let ca = p.self_signed(&key).unwrap();
    Pki { ca, ca_key: key }
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

/// A client cert signed by `pki` that expires `remaining_secs` from now
/// (negative: already expired).
fn client_cert(pki: &Pki, remaining_secs: i64) -> Vec<u8> {
    let at = |secs: i64| time::OffsetDateTime::from_unix_timestamp(secs).unwrap();
    let mut p = rcgen::CertificateParams::default();
    p.distinguished_name = rcgen::DistinguishedName::new();
    p.distinguished_name
        .push(rcgen::DnType::CommonName, "test-subject");
    p.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
    p.not_before = at(now_secs() - 30 * 86400);
    p.not_after = at(now_secs() + remaining_secs);
    let key = rcgen::KeyPair::generate().unwrap();
    p.signed_by(&key, &pki.ca, &pki.ca_key)
        .unwrap()
        .der()
        .to_vec()
}

fn ca_content(pki: &Pki) -> std::sync::Arc<CaContent> {
    let c = CaContent::new("test");
    assert!(c.set_pem(pki.ca.pem().as_bytes()).unwrap());
    c
}

async fn authenticate(a: &X509Authenticator, chain: &[Vec<u8>]) -> Result<bool, String> {
    let mut h = axum::http::HeaderMap::new();
    a.authenticate_request(&mut AuthRequest {
        headers: &mut h,
        path: "/metrics",
        peer_certs: chain,
    })
    .await
    .map(|r| r.is_some())
}

const THREE_DAYS: i64 = 3 * 86400;

#[tokio::test]
async fn verified_leaf_is_observed_with_its_remaining_lifetime() {
    let _g = LOCK.lock().await;
    let p = pki();
    let a = X509Authenticator::new_dynamic(ca_content(&p));
    let (b2, b4) = (bucket(LE_2D), bucket(LE_4D));
    assert!(authenticate(&a, &[client_cert(&p, THREE_DAYS)])
        .await
        .unwrap());
    assert_eq!(bucket(LE_4D), b4 + 1, "3d remaining is <= 4d");
    assert_eq!(bucket(LE_2D), b2, "3d remaining is > 2d");
}

#[tokio::test]
async fn expired_leaf_is_observed_as_negative_before_verify_rejects_it() {
    let _g = LOCK.lock().await;
    let p = pki();
    let a = X509Authenticator::new_dynamic(ca_content(&p));
    let b0 = bucket(LE_0);
    // Verify fails (expired), yet the observation is already recorded: it
    // is negative, so it falls in the `le=0` bucket (x509.go:183-184).
    assert!(authenticate(&a, &[client_cert(&p, -86400)]).await.is_err());
    assert_eq!(bucket(LE_0), b0 + 1);
}

#[tokio::test]
async fn leaf_from_an_untrusted_ca_is_observed_before_verify_rejects_it() {
    let _g = LOCK.lock().await;
    let (trusted, other) = (pki(), pki());
    let a = X509Authenticator::new_dynamic(ca_content(&trusted));
    let b4 = bucket(LE_4D);
    assert!(authenticate(&a, &[client_cert(&other, THREE_DAYS)])
        .await
        .is_err());
    assert_eq!(bucket(LE_4D), b4 + 1);
}

#[tokio::test]
async fn no_certificate_or_no_verify_options_is_not_observed() {
    let _g = LOCK.lock().await;
    let p = pki();
    let b4 = bucket(LE_4D);
    // x509.go:131-133: no peer certificates.
    let a = X509Authenticator::new_dynamic(ca_content(&p));
    assert!(!authenticate(&a, &[]).await.unwrap());
    // x509.go:141-145: no verify options -> cannot authenticate, not observed.
    let empty = X509Authenticator::new_dynamic(CaContent::new("empty"));
    assert!(!authenticate(&empty, &[client_cert(&p, THREE_DAYS)])
        .await
        .unwrap());
    assert_eq!(bucket(LE_4D), b4);
}

/// The CN conversion helper is shared with the kubelet and is not the
/// observation point: converting alone must not observe.
#[test]
fn the_user_conversion_helper_does_not_observe() {
    let _g = LOCK.blocking_lock();
    let p = pki();
    let b4 = bucket(LE_4D);
    let user = user_from_client_cert_der(&[client_cert(&p, THREE_DAYS)])
        .unwrap()
        .unwrap();
    assert_eq!(user.username, "test-subject");
    assert_eq!(bucket(LE_4D), b4);
}
