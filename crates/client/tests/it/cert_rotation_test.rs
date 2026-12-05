//! `dynamicClientCert` (transport/cert_rotation.go, cert_rotation_test.go).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kubernetes_rs_client::cert_rotation::{file_reloader, CertKeyPair, ClientCertRotator};

fn pair(c: &str) -> CertKeyPair {
    CertKeyPair {
        cert_pem: c.as_bytes().to_vec(),
        key_pem: b"k".to_vec(),
    }
}

#[test]
fn first_load_is_not_a_rotation_but_a_change_is() {
    let cur = Arc::new(Mutex::new("a".to_string()));
    let c2 = cur.clone();
    let r = ClientCertRotator::new(move || Ok(pair(&c2.lock().unwrap())));
    assert_eq!(r.load_client_cert().unwrap(), (pair("a"), false));
    assert_eq!(r.load_client_cert().unwrap(), (pair("a"), false));
    *cur.lock().unwrap() = "b".into();
    assert_eq!(r.load_client_cert().unwrap(), (pair("b"), true));
    assert_eq!(r.current(), Some(pair("b")));
}

#[test]
fn a_failed_reload_keeps_the_current_certificate() {
    let fail = Arc::new(Mutex::new(false));
    let f2 = fail.clone();
    let r = ClientCertRotator::new(move || {
        if *f2.lock().unwrap() {
            anyhow::bail!("boom")
        }
        Ok(pair("a"))
    });
    r.load_client_cert().unwrap();
    *fail.lock().unwrap() = true;
    assert!(r.load_client_cert().is_err());
    assert_eq!(r.current(), Some(pair("a")));
}

#[test]
fn file_reloader_reads_both_files_and_errors_on_missing() {
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, "C").unwrap();
    assert!(file_reloader(&c, &k)().is_err());
    std::fs::write(&k, "K").unwrap();
    let p = file_reloader(&c, &k)().unwrap();
    assert_eq!((p.cert_pem, p.key_pem), (b"C".to_vec(), b"K".to_vec()));
}

#[tokio::test]
async fn run_calls_on_rotation_after_the_file_changes() {
    let d = tempfile::tempdir().unwrap();
    let (c, k) = (d.path().join("c.pem"), d.path().join("k.pem"));
    std::fs::write(&c, "C1").unwrap();
    std::fs::write(&k, "K").unwrap();
    let r = ClientCertRotator::new(file_reloader(&c, &k));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let c2 = c.clone();
    let writer = async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        std::fs::write(&c2, "C2").unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
    };
    tokio::select! {
        _ = r.run(Duration::from_millis(10), Duration::from_millis(10), move |p| s2.lock().unwrap().push(p.cert_pem.clone())) => {}
        _ = writer => {}
    }
    assert_eq!(*seen.lock().unwrap(), vec![b"C2".to_vec()]);
}
