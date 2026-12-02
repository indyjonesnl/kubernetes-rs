//! Rotation of the kubelet client identity: upstream builds its transport with
//! `ReloadTLSFiles: true` (kubelet_client.go:118-122), so a replaced
//! certificate/key is picked up without a restart. Here every kubelet
//! connection builds its connector (`kubelet_proxy_connector`) from a fresh
//! read of the configured files, so the identity presented follows the files.
//!
//! The in-process path configuration is a process-global `OnceLock`, so this
//! is its own integration-test binary with a single test.

use kubernetes_rs_streamproxy::*;

#[test]
fn replaced_identity_files_are_picked_up_by_the_next_read() {
    let dir = std::env::temp_dir().join(format!("kc-rot-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("c.crt"), dir.join("c.key"));
    std::fs::write(&cert, "CERT-A").unwrap();
    std::fs::write(&key, "KEY-A").unwrap();
    set_kubelet_client_paths(cert.clone(), key.clone()).unwrap();

    let first = kubelet_client_identity_pem().unwrap().unwrap();
    assert_eq!(first, b"CERT-A\nKEY-A");

    std::fs::write(&cert, "CERT-B").unwrap();
    std::fs::write(&key, "KEY-B").unwrap();
    let second = kubelet_client_identity_pem().unwrap().unwrap();
    assert_eq!(second, b"CERT-B\nKEY-B");
    let _ = std::fs::remove_dir_all(&dir);
}
