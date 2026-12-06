//! A failed RestoreAll returns before Healthz.Updated in upstream
//! pkg/proxy/iptables/proxier.go:1497-1506,1521-1522. Retrying identical state
//! must attempt the dataplane again rather than reporting a cached success.
use super::*;
use kubernetes_rs_storage::memory::MemoryStorage;
use std::os::unix::fs::PermissionsExt;

#[tokio::test]
async fn failed_sync_is_not_cached() {
    if std::env::var_os("KUBERNETES_RS_TEST_SYNC_FAILURE").is_none() {
        // Run in a child so PATH isolation cannot affect other tests. Both
        // binaries are failing scripts: this test never invokes host iptables.
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-3477-sync-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        for binary in ["iptables", "iptables-restore"] {
            let path = directory.join(binary);
            std::fs::write(&path, "#!/bin/sh\nexit 1\n").unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "proxy::failure_tests::failed_sync_is_not_cached",
                "--nocapture",
            ])
            .env("KUBERNETES_RS_TEST_SYNC_FAILURE", "1")
            .env("PATH", &directory)
            .status()
            .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(status.success());
        return;
    }
    let storage = Arc::new(MemoryStorage::new());
    let service: Service = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "default"},
        "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 80}]}
    }))
    .unwrap();
    storage
        .create("/registry/services/default/s", &service)
        .await
        .unwrap();
    let mut proxy = KubeProxy {
        storage,
        iptables: IptablesManager::for_testing(false), // skips initialization/sysctls
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        service_health_server: None,
        conntrack: None,
        last_udp_endpoints: None,
    };
    assert!(
        proxy.sync().await.is_err(),
        "first failed apply must fail sync"
    );
    assert!(
        proxy.sync().await.is_err(),
        "failed state must never become a cached successful sync"
    );
}

/// forceSyncProxyRules (iptables/proxier.go:724-730, failure path :769-779):
/// a forced sync rewrites unchanged state; if that rewrite fails the next sync
/// still rewrites (needFullSync stays true), and once iptables-restore works
/// again it succeeds.
#[tokio::test]
async fn forced_sync_rewrites_and_failed_forced_sync_retries() {
    if std::env::var_os("KUBERNETES_RS_TEST_FORCE_SYNC").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-force-sync-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let log = directory.join("restore.log");
        let fail = directory.join("fail");
        std::fs::write(
            directory.join("iptables-restore"),
            format!(
                "#!/bin/sh\n/bin/cat >/dev/null\necho run >> {}\n[ -e {} ] && exit 1\nexit 0\n",
                log.display(),
                fail.display()
            ),
        )
        .unwrap();
        std::fs::write(directory.join("iptables"), "#!/bin/sh\nexit 0\n").unwrap();
        for binary in ["iptables", "iptables-restore"] {
            std::fs::set_permissions(
                directory.join(binary),
                std::fs::Permissions::from_mode(0o755),
            )
            .unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "proxy::failure_tests::forced_sync_rewrites_and_failed_forced_sync_retries",
                "--nocapture",
            ])
            .env(
                "KUBERNETES_RS_TEST_FORCE_SYNC",
                directory.display().to_string(),
            )
            .env("PATH", &directory)
            .status()
            .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(status.success());
        return;
    }
    let directory =
        std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_FORCE_SYNC").unwrap());
    let runs = || {
        std::fs::read_to_string(directory.join("restore.log"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    };
    let storage = Arc::new(MemoryStorage::new());
    let service: Service = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "default"},
        "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 80}]}
    }))
    .unwrap();
    storage
        .create("/registry/services/default/s", &service)
        .await
        .unwrap();
    let mut proxy = KubeProxy {
        storage,
        iptables: IptablesManager::for_testing(false),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        service_health_server: None,
        conntrack: None,
        last_udp_endpoints: None,
    };
    proxy.sync().await.expect("initial sync");
    let after_first = runs();
    assert!(after_first >= 1);
    proxy.sync().await.unwrap();
    assert_eq!(runs(), after_first, "unchanged state is skipped");

    // Forced: rewritten although nothing changed.
    proxy
        .force_sync_handle()
        .store(true, std::sync::atomic::Ordering::SeqCst);
    proxy.sync().await.unwrap();
    assert!(runs() > after_first, "forced sync must rewrite");
    let after_force = runs();

    // Forced, but the rewrite fails: the next sync must still rewrite.
    std::fs::write(directory.join("fail"), "").unwrap();
    proxy
        .force_sync_handle()
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(proxy.sync().await.is_err());
    assert!(runs() > after_force);
    let after_fail = runs();
    std::fs::remove_file(directory.join("fail")).unwrap();
    proxy.sync().await.expect("retry succeeds");
    assert!(runs() > after_fail, "retry must rewrite, not skip");
    let after_retry = runs();
    proxy.sync().await.unwrap();
    assert_eq!(runs(), after_retry, "state is cached again after success");
}
