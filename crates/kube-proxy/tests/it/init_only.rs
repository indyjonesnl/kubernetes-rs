//! `--init-only` (options.go:374-381, iptables/proxier.go:257-260): the proxy
//! does its privileged init and returns before any proxier or server starts.

use kubernetes_rs_kube_proxy::{
    run_with_diagnostics, serve_metrics::DiagnosticsOptions, KubeProxyConfig,
};
use kubernetes_rs_storage::{MemoryStorage, StorageBackend};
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
    let res = tokio::time::timeout(
        Duration::from_secs(20),
        run_with_diagnostics(storage, config, DiagnosticsOptions::default()),
    )
    .await
    .expect("--init-only must exit instead of running the sync loop");
    assert!(res.is_ok(), "{res:?}");
}
