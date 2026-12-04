//! `check_kubelet_transport_startup` mirrors what client-go's `TLSConfigFor` /
//! `loadTLSFiles` reject at construction (transport.go:78-86, 213-232): an
//! unreadable cert or key file. A readable but malformed pair is NOT rejected
//! there: `ReloadTLSFiles` installs `cachingCertificateLoader`, whose
//! `newCertificateCacheEntry` (transport.go:371-374) keeps the
//! `tls.LoadX509KeyPair` error and returns it from the handshake.
//! Process-global state (env vars), so its own integration-test binary.

use kubernetes_rs_streamproxy::*;

#[test]
fn startup_rejects_unreadable_files_but_not_malformed_contents() {
    let dir = std::env::temp_dir().join(format!("kc-start-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("e.crt"), dir.join("e.key"));
    std::fs::write(&cert, "not a certificate").unwrap();
    std::fs::write(&key, "not a key").unwrap();
    std::env::set_var(KUBELET_CLIENT_CERT_ENV, &cert);
    std::env::set_var(KUBELET_CLIENT_KEY_ENV, &key);

    // Readable but malformed: startup passes (upstream starts), the identity
    // error surfaces when a connection needs the client certificate.
    check_kubelet_transport_startup().expect("malformed contents must not fail startup");
    let e = kubelet_tls_config(false).expect_err("per-connection build reports it");
    assert!(e.contains("kubelet client identity misconfigured"), "{e}");

    // Unreadable: startup fails (loadTLSFiles).
    std::fs::remove_file(&key).unwrap();
    let e = check_kubelet_transport_startup().expect_err("unreadable key fails startup");
    assert!(e.contains("e.key"), "{e}");
    let _ = std::fs::remove_dir_all(&dir);
}
