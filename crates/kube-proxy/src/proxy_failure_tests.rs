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

/// RestoreAll (iptables/proxier.go:1478-1505): the filter and nat tables go to
/// ONE `iptables-restore`, filter first. Two restores would let a nat success
/// plus a filter failure leave a `KUBE-FW-*` chain without its DROP rule. A
/// failed restore is attempted once and returns; there is no flush+rebuild
/// fallback (it would drop the firewall policy for the whole gap).
#[tokio::test]
async fn sync_restores_filter_and_nat_in_one_restore() {
    if std::env::var_os("KUBERNETES_RS_TEST_ONE_RESTORE").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-one-restore-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        // Every restore's stdin is kept as in.<n>; `fail` makes it exit 1.
        std::fs::write(
            directory.join("iptables-restore"),
            format!(
                "#!/bin/sh\nn=$(/bin/ls {d} | /usr/bin/grep -c '^in\\.')\n/bin/cat > {d}/in.$n\n[ -e {d}/fail ] && exit 1\nexit 0\n",
                d = directory.display()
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
                "proxy::failure_tests::sync_restores_filter_and_nat_in_one_restore",
                "--nocapture",
            ])
            .env(
                "KUBERNETES_RS_TEST_ONE_RESTORE",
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
        std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_ONE_RESTORE").unwrap());
    let inputs = || {
        std::fs::read_dir(&directory)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("in."))
            .count()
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
    proxy.sync().await.expect("sync");
    assert_eq!(
        inputs(),
        1,
        "one iptables-restore per sync, not one per table"
    );
    let input = std::fs::read_to_string(directory.join("in.0")).unwrap();
    let filter = input.find("*filter\n").expect("filter table in the input");
    let nat = input.find("*nat\n").expect("nat table in the input");
    assert!(filter < nat, "filter is restored before nat, as upstream");
    assert_eq!(input.matches("COMMIT\n").count(), 2);

    // A failing restore is attempted exactly once and surfaces the error.
    std::fs::write(directory.join("fail"), "").unwrap();
    proxy
        .force_sync_handle()
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(proxy.sync().await.is_err());
    assert_eq!(inputs(), 2, "no second restore or fallback rebuild");
}

/// hostPort is the CNI portmap plugin's job: upstream syncProxyRules
/// (pkg/proxy/iptables/proxier.go) programs Services only, and
/// `system:node-proxier` (bootstrappolicy/policy.go:588-598) cannot read pods.
#[tokio::test]
async fn sync_programs_no_pod_hostport_rules() {
    if std::env::var_os("KUBERNETES_RS_TEST_NO_HOSTPORT").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-hostport-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("iptables-restore"),
            format!(
                "#!/bin/sh\n/bin/cat >> {}\nexit 0\n",
                directory.join("restore.log").display()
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
                "proxy::failure_tests::sync_programs_no_pod_hostport_rules",
                "--nocapture",
            ])
            .env(
                "KUBERNETES_RS_TEST_NO_HOSTPORT",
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
        std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_NO_HOSTPORT").unwrap());
    let storage = Arc::new(MemoryStorage::new());
    let pod: serde_json::Value = serde_json::json!({
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p", "namespace": "default"},
        "spec": {"nodeName": "n", "containers": [{"name": "c", "image": "i",
            "ports": [{"containerPort": 80, "hostPort": 54321}]}]},
        "status": {"podIP": "10.244.0.10"}
    });
    storage
        .create("/registry/pods/default/p", &pod)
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
    proxy.sync().await.expect("sync");
    let restored = std::fs::read_to_string(directory.join("restore.log")).unwrap();
    assert!(!restored.contains("54321"), "{restored}");
    assert!(!restored.contains("KUBE-HOSTPORTS"), "{restored}");
    // The masquerade chains upstream owns are still programmed.
    assert!(restored.contains("-A KUBE-POSTROUTING"), "{restored}");
    assert!(restored.contains("-A KUBE-MARK-MASQ"), "{restored}");
}
