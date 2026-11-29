//! Ports of the decision tests of
//! `client-go/util/certificate/certificate_manager_test.go`
//! (`TestNewManagerNoRotation`-style state, `TestShouldRotate*`,
//! `TestRotateCertCreateCSRError`-adjacent server-health cases).

use std::time::Duration;

use chrono::{TimeZone, Utc};
use kubernetes_rs_common::resources::KeyUsage;
use kubernetes_rs_kubelet::certificate::manager::*;

fn leaf(cn: &str, dns: &[&str], orgs: &[&str]) -> CertLeaf {
    CertLeaf {
        common_name: cn.into(),
        dns_names: dns.iter().map(|s| s.to_string()).collect(),
        ip_addresses: vec!["10.0.0.1".parse().unwrap()],
        organization: orgs.iter().map(|s| s.to_string()).collect(),
        not_before: Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap(),
        not_after: Utc.with_ymd_and_hms(2026, 1, 11, 0, 0, 0).unwrap(),
    }
}

fn fixed(total: f64) -> Duration {
    Duration::from_nanos((total * 0.8) as u64)
}

#[test]
fn kubelet_cert_manager_usages_follow_the_key_type() {
    assert_eq!(
        default_kubelet_client_get_usages(PrivateKeyKind::Rsa),
        vec![
            KeyUsage::DigitalSignature,
            KeyUsage::KeyEncipherment,
            KeyUsage::ClientAuth
        ]
    );
    assert_eq!(
        default_kubelet_client_get_usages(PrivateKeyKind::Ecdsa),
        vec![KeyUsage::DigitalSignature, KeyUsage::ClientAuth]
    );
    assert_eq!(CERTIFICATE_WAIT_TIMEOUT, Duration::from_secs(900));
}

#[test]
fn kubelet_cert_manager_deadline_is_inside_70_to_90_percent() {
    let m = CertManagerState::new();
    m.update_cached(leaf("n", &[], &[]));
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap();
    for _ in 0..50 {
        let d = m.next_rotation_deadline(now);
        let frac = (d - Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()).num_seconds() as f64
            / (10.0 * 86400.0);
        assert!((0.7..=0.9).contains(&frac), "{frac}");
    }
}

#[test]
fn kubelet_cert_manager_deadline_with_fixed_jitter() {
    let m = CertManagerState::new().with_jittery_duration(fixed);
    m.update_cached(leaf("n", &[], &[]));
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap();
    assert_eq!(
        m.next_rotation_deadline(now),
        Utc.with_ymd_and_hms(2026, 1, 9, 0, 0, 0).unwrap()
    );
}

#[test]
fn kubelet_cert_manager_rotates_now_without_cert_or_when_forced() {
    let now = Utc.with_ymd_and_hms(2026, 1, 2, 0, 0, 0).unwrap();
    let m = CertManagerState::new().with_jittery_duration(fixed);
    // No certificate: it cannot satisfy the template, rotate now.
    assert_eq!(m.next_rotation_deadline(now), now);
    m.update_cached(leaf("n", &[], &[]));
    assert_ne!(m.next_rotation_deadline(now), now);
    // forceRotation is consumed once.
    m.set_force_rotation(true);
    assert_eq!(m.next_rotation_deadline(now), now);
    assert_ne!(m.next_rotation_deadline(now), now);
}

#[test]
fn kubelet_cert_manager_template_satisfaction() {
    let m = CertManagerState::new();
    m.update_cached(leaf(
        "system:node:a",
        &["a", "extra"],
        &["system:nodes", "x"],
    ));
    let base = CertTemplate {
        common_name: "system:node:a".into(),
        dns_names: vec!["a".into()],
        ip_addresses: vec!["10.0.0.1".parse().unwrap()],
        organization: vec!["system:nodes".into()],
    };
    m.set_template(Some(base.clone()));
    assert!(m.cert_satisfies_template(), "extra names/orgs are fine");
    let mut t = base.clone();
    t.common_name = "system:node:b".into();
    m.set_template(Some(t));
    assert!(!m.cert_satisfies_template(), "CN mismatch");
    let mut t = base.clone();
    t.dns_names.push("missing".into());
    m.set_template(Some(t));
    assert!(!m.cert_satisfies_template(), "missing DNS name");
    let mut t = base.clone();
    t.ip_addresses.push("10.0.0.2".parse().unwrap());
    m.set_template(Some(t));
    assert!(!m.cert_satisfies_template(), "missing IP");
    let mut t = base;
    t.organization.push("other".into());
    m.set_template(Some(t));
    assert!(!m.cert_satisfies_template(), "missing org");
    m.set_template(None);
    assert!(
        m.cert_satisfies_template(),
        "no template, nothing to satisfy"
    );
}

#[test]
fn kubelet_cert_manager_server_health_from_errors() {
    let m = CertManagerState::new();
    assert!(!m.server_healthy());
    assert!(m.update_cached(leaf("n", &[], &[])).is_none());
    assert!(m.server_healthy(), "updateCached assumes healthy");
    for (e, healthy) in [
        (ServerError::UnexpectedServerResponse, false),
        (ServerError::Unauthorized, true),
        (ServerError::NotFound, true),
        (ServerError::Forbidden, true),
        (ServerError::Other, false),
    ] {
        m.update_server_error(e);
        assert_eq!(m.server_healthy(), healthy, "{e:?}");
    }
    assert!(m.update_cached(leaf("n2", &[], &[])).is_some());
    assert_eq!(m.current().unwrap().common_name, "n2");
}
