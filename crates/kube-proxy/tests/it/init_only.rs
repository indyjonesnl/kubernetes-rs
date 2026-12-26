//! `--init-only` (options.go:374-381, iptables/proxier.go:257-260): the proxy
//! does its privileged init and returns before any proxier or server starts.

use kubernetes_rs_common::resources::Node;
use kubernetes_rs_kube_proxy::{
    run_with_diagnostics, serve_metrics::DiagnosticsOptions, KubeProxyConfig,
};
use kubernetes_rs_storage::{MemoryStorage, Storage, StorageBackend};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn init_only_returns_without_running() {
    let storage = Arc::new(StorageBackend::Memory(Arc::new(MemoryStorage::new())));
    let config = KubeProxyConfig {
        init_only: true,
        // Keep the test off the host: no route_localnet write.
        localhost_nodeports: false,
        node_name: "n".into(),
        ..Default::default()
    };
    // Without node addresses startup waits 30s for them (node.go:90-98).
    let node: Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node", "metadata": {"name": "n"},
        "status": {"addresses": [{"type": "InternalIP", "address": "10.0.0.1"}]}
    }))
    .unwrap();
    storage.create("/registry/nodes/n", &node).await.unwrap();
    // Startup refuses a host whose iptables does not work (server.go:258-263),
    // which includes an unprivileged test run.
    let fake = fake_iptables();
    std::env::set_var("PATH", fake.path());
    let res = tokio::time::timeout(
        Duration::from_secs(20),
        run_with_diagnostics(storage, config, DiagnosticsOptions::default()),
    )
    .await
    .expect("--init-only must exit instead of running the sync loop");
    assert!(res.is_ok(), "{res:?}");
}

/// `iptables` binaries that succeed, so no host table is read.
fn fake_iptables() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    for family in ["iptables", "ip6tables"] {
        for suffix in ["", "-nft", "-legacy"] {
            let path = dir.path().join(format!("{family}{suffix}"));
            std::fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    dir
}
