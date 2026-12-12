//! `dynamicClientCert` (transport/cert_rotation.go, cert_rotation_test.go).
//! Certificates are real (rcgen) so `tls.X509KeyPair` validation is exercised.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_client::cert_rotation::{file_reloader, CertKeyPair, ClientCertRotator};

/// A fresh self-signed (cert PEM, key PEM).
fn material(cn: &str) -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![cn.to_string()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    (cert.pem(), key.serialize_pem())
}

fn pair(m: &(String, String)) -> CertKeyPair {
    CertKeyPair::new(m.0.clone().into_bytes(), m.1.clone().into_bytes()).unwrap()
}

#[test]
fn first_load_is_not_a_rotation_but_a_change_is() {
    let (a, b) = (material("a"), material("b"));
    let cur = Arc::new(Mutex::new(a.clone()));
    let c2 = cur.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&c2.lock().unwrap())));
    assert_eq!(r.load_client_cert().unwrap(), (pair(&a), false));
    assert_eq!(r.load_client_cert().unwrap(), (pair(&a), false));
    *cur.lock().unwrap() = b.clone();
    assert_eq!(r.load_client_cert().unwrap(), (pair(&b), true));
    assert_eq!(r.current(), Some(pair(&b)));
}

#[test]
fn a_failed_reload_keeps_the_current_certificate() {
    let a = material("a");
    let fail = Arc::new(Mutex::new(false));
    let f2 = fail.clone();
    let a2 = a.clone();
    let r = ClientCertRotator::new(move || {
        if *f2.lock().unwrap() {
            anyhow::bail!("boom")
        }
        Ok(pair(&a2))
    });
    r.load_client_cert().unwrap();
    *fail.lock().unwrap() = true;
    assert!(r.load_client_cert().is_err());
    assert_eq!(r.current(), Some(pair(&a)));
}

/// `certsEqual` compares parsed contents, not PEM text: the same certificate
/// with extra PEM whitespace/comments is not a rotation.
#[test]
fn reencoded_pem_is_not_a_rotation() {
    let a = material("a");
    let a2 = (format!("# comment\n{}\n\n", a.0), a.1.clone());
    assert_eq!(pair(&a), pair(&a2));
    assert_ne!(pair(&a).cert_pem(), pair(&a2).cert_pem());
    let m = Arc::new(Mutex::new(a.clone()));
    let m2 = m.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&m2.lock().unwrap())));
    r.load_client_cert().unwrap();
    *m.lock().unwrap() = a2;
    assert!(!r.load_client_cert().unwrap().1);
}

/// `certsEqual` compares the parsed private key (reflect.DeepEqual), so the
/// same EC key serialised as PKCS#8 and as SEC1 (`EC PRIVATE KEY`) is not a
/// rotation. The SEC1 form is produced by `openssl ec` (SEC1 output).
#[test]
fn same_key_in_sec1_and_pkcs8_is_not_a_rotation() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let a = material("a");
    let mut child = Command::new("openssl")
        .arg("ec")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("openssl is required for this test");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(a.1.as_bytes())
        .unwrap();
    let sec1 = String::from_utf8(child.wait_with_output().unwrap().stdout).unwrap();
    assert!(sec1.contains("BEGIN EC PRIVATE KEY"), "{sec1}");
    assert_ne!(sec1, a.1);
    let a2 = (a.0.clone(), sec1);
    assert_eq!(pair(&a), pair(&a2));
    let m = Arc::new(Mutex::new(a.clone()));
    let m2 = m.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&m2.lock().unwrap())));
    r.load_client_cert().unwrap();
    *m.lock().unwrap() = a2;
    assert!(!r.load_client_cert().unwrap().1);
    assert_ne!(pair(&a), pair(&material("b")));
}

/// `tls.X509KeyPair`: garbage, empty and mismatched input is rejected.
#[test]
fn invalid_and_mismatched_pairs_are_rejected() {
    let (a, b) = (material("a"), material("b"));
    assert!(CertKeyPair::new(b"C".to_vec(), b"K".to_vec()).is_err());
    assert!(CertKeyPair::new(a.0.clone().into_bytes(), b"K".to_vec()).is_err());
    assert!(CertKeyPair::new(b"C".to_vec(), a.1.clone().into_bytes()).is_err());
    let err = CertKeyPair::new(a.0.into_bytes(), b.1.into_bytes()).unwrap_err();
    assert!(err.contains("does not match"), "{err}");
}

#[test]
fn debug_redacts_the_private_key() {
    let a = material("a");
    let dbg = format!("{:?}", pair(&a));
    assert!(dbg.contains("redacted"));
    assert!(!dbg.contains("PRIVATE KEY"));
    let body: String = a.1.lines().filter(|l| !l.starts_with("---")).collect();
    assert!(!dbg.contains(&body));
}

#[test]
fn file_reloader_validates_and_errors_on_missing() {
    let a = material("a");
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, &a.0).unwrap();
    assert!(file_reloader(&c, &k)().is_err());
    std::fs::write(&k, "not a key").unwrap();
    assert!(file_reloader(&c, &k)().is_err());
    std::fs::write(&k, &a.1).unwrap();
    let p = file_reloader(&c, &k)().unwrap();
    assert_eq!(p.cert_pem(), a.0.as_bytes());
    // A key from another pair is rejected rather than loaded.
    std::fs::write(&k, material("b").1).unwrap();
    assert!(file_reloader(&c, &k)().is_err());
}

#[tokio::test]
async fn run_calls_on_rotation_after_the_file_changes() {
    let (a, b) = (material("a"), material("b"));
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, &a.0).unwrap();
    std::fs::write(&k, &a.1).unwrap();
    let r = ClientCertRotator::new(file_reloader(&c, &k));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let (c2, k2, b2) = (c.clone(), k.clone(), b.clone());
    let writer = async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        // Cert first: the mismatched interim state fails to load and keeps the
        // old certificate (retried with backoff) until the key lands.
        std::fs::write(&c2, &b2.0).unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        std::fs::write(&k2, &b2.1).unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    tokio::select! {
        _ = r.run(Duration::from_millis(10), move |p| s2.lock().unwrap().push(p.cert_pem().to_vec())) => {}
        _ = writer => {}
    }
    assert_eq!(*seen.lock().unwrap(), vec![b.0.into_bytes()]);
}

/// `delayingType.insert` (workqueue/delaying_queue.go:355-369) keeps the
/// EARLIER deadline when a key already waits. 10ms poll, 5ms base backoff:
/// fail at 0 -> retry at 5; fail at 5 -> retry at 15; the poll tick at 10 runs
/// a (failing) attempt whose own retry (10+20=30) must not displace the one
/// pending at 15, so an attempt still happens at 15.
#[tokio::test(start_paused = true)]
async fn a_pending_retry_survives_a_later_failure() {
    let start = tokio::time::Instant::now();
    let attempts = Arc::new(Mutex::new(Vec::<u128>::new()));
    let a2 = attempts.clone();
    let r = ClientCertRotator::new(move || {
        a2.lock().unwrap().push(start.elapsed().as_millis());
        Err(anyhow::anyhow!("boom"))
    });
    tokio::select! {
        _ = r.run(Duration::from_millis(10), |_| {}) => {}
        _ = tokio::time::sleep(Duration::from_millis(16)) => {}
    }
    assert_eq!(*attempts.lock().unwrap(), vec![0, 5, 10, 15]);
}
