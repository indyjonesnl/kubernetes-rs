//! `HasCertAuth()` needs both the certificate and the key: with less than a
//! pair no client certificate is presented, and the env vars / kubeadm default
//! files must not substitute an identity the operator did not name.
//! Process-global state, so its own integration-test binary.

use kubernetes_rs_streamproxy::*;

#[test]
fn disabled_ignores_env_identity() {
    let dir = std::env::temp_dir().join(format!("kc-dis-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("e.crt"), dir.join("e.key"));
    std::fs::write(&cert, "CERT-ENV").unwrap();
    std::fs::write(&key, "KEY-ENV").unwrap();
    std::env::set_var(KUBELET_CLIENT_CERT_ENV, &cert);
    std::env::set_var(KUBELET_CLIENT_KEY_ENV, &key);
    // Without the decision the env identity is used.
    assert!(kubelet_client_identity_pem().unwrap().is_some());
    disable_kubelet_client_identity();
    assert!(kubelet_client_identity_pem().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}
