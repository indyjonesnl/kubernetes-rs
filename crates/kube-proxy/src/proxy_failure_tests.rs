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
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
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
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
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
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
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
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
    };
    proxy.sync().await.expect("sync");
    let restored = std::fs::read_to_string(directory.join("restore.log")).unwrap();
    assert!(!restored.contains("54321"), "{restored}");
    assert!(!restored.contains("KUBE-HOSTPORTS"), "{restored}");
    // The masquerade chains upstream owns are still programmed.
    assert!(restored.contains("-A KUBE-POSTROUTING"), "{restored}");
    assert!(restored.contains("-A KUBE-MARK-MASQ"), "{restored}");
}

/// syncProxyRules ensures the chains and jump rules itself on a full sync
/// (iptables/proxier.go:785-810): jumps lost to a flush are restored by the
/// forced sync, a failure to add them fails that sync, and the next one
/// retries even though the state is unchanged (needFullSync, :769-779).
#[tokio::test]
async fn full_sync_ensures_jump_rules_and_retries_a_failure() {
    if std::env::var_os("KUBERNETES_RS_TEST_JUMPS").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-jumps-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        // A tiny rule store: -C finds what -A / -I recorded.
        std::fs::write(
            directory.join("iptables"),
            format!(
                r#"#!/bin/sh
d={d}
[ "$1" = -w ] && shift 2
table=$2 op=$3 chain=$4
[ $# -ge 4 ] && shift 4
case $op in
-C) /usr/bin/grep -qxF -e "$table $chain $*" $d/rules 2>/dev/null || exit 1 ;;
-I) shift; [ -e $d/fail ] && exit 4; echo "$table $chain $*" >>$d/rules ;;
-A) echo "$table $chain $*" >>$d/rules ;;
-D) echo "Bad rule (does a matching rule exist in that chain?)." >&2; exit 1 ;;
esac
exit 0
"#,
                d = directory.display()
            ),
        )
        .unwrap();
        std::fs::write(
            directory.join("iptables-restore"),
            "#!/bin/sh\n/bin/cat >/dev/null\n",
        )
        .unwrap();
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
                "proxy::failure_tests::full_sync_ensures_jump_rules_and_retries_a_failure",
                "--nocapture",
            ])
            .env("KUBERNETES_RS_TEST_JUMPS", directory.display().to_string())
            .env("PATH", &directory)
            .status()
            .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(status.success());
        return;
    }
    let directory = std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_JUMPS").unwrap());
    let rules = || std::fs::read_to_string(directory.join("rules")).unwrap_or_default();
    let mut proxy = KubeProxy {
        storage: Arc::new(MemoryStorage::new()),
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
    };
    proxy.sync().await.expect("first sync");
    let first = rules();
    for jump in [
        "nat PREROUTING -j KUBERNETES_RS-SERVICES",
        "nat OUTPUT -j KUBERNETES_RS-SERVICES",
        "nat POSTROUTING -j KUBE-POSTROUTING",
        "-j KUBE-EXTERNAL-SERVICES",
        "filter FORWARD -j KUBE-FORWARD",
    ] {
        assert!(first.contains(jump), "{jump} missing in:\n{first}");
    }

    // Ensuring again adds nothing.
    let force = proxy.force_sync_handle();
    force.store(true, std::sync::atomic::Ordering::SeqCst);
    proxy.sync().await.expect("forced sync");
    assert_eq!(rules(), first, "rules must not be stacked");

    // Flushed by someone else, and re-adding the jumps fails.
    std::fs::remove_file(directory.join("rules")).unwrap();
    std::fs::write(directory.join("fail"), "").unwrap();
    force.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(proxy.sync().await.is_err(), "a failing jump fails the sync");

    // Same state, no new flush signal: still retried as a full sync.
    std::fs::remove_file(directory.join("fail")).unwrap();
    proxy.sync().await.expect("retry");
    assert!(rules().contains("nat PREROUTING -j KUBERNETES_RS-SERVICES"));
    assert!(!proxy.large_cluster_mode);

    // An address change alone (no Service, endpoint or Node change) rewrites
    // the node port jumps: upstream recomputes them on every sync.
    proxy.iptables = IptablesManager::for_testing(false)
        .with_iptables_command("iptables")
        .with_nodeport_addresses(&["127.0.0.1/32".to_string()], true);
    proxy.sync().await.expect("address change");
    let jump = "nat PREROUTING -d 127.0.0.1 -j KUBERNETES_RS-NODEPORTS";
    assert!(rules().contains(jump), "{}", rules());

    // More than `largeClusterEndpointsThreshold` endpoints (proxier.go:912-918).
    let service: Service = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Service", "metadata": {"name": "s", "namespace": "default"},
        "spec": {"clusterIP": "10.96.0.1", "ports": [{"port": 80}]}
    }))
    .unwrap();
    let endpoints: Vec<_> = (0..1001)
        .map(|i| serde_json::json!({"addresses": [format!("10.1.{}.{}", i / 250, i % 250 + 1)]}))
        .collect();
    let slice: EndpointSlice = serde_json::from_value(serde_json::json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4",
        "metadata": {"name": "s-1", "namespace": "default",
            "labels": {"kubernetes.io/service-name": "s"}},
        "ports": [{"name": "", "port": 80, "protocol": "TCP"}], "endpoints": endpoints
    }))
    .unwrap();
    proxy
        .storage
        .create("/registry/services/default/s", &service)
        .await
        .unwrap();
    proxy
        .storage
        .create("/registry/endpointslices/default/s-1", &slice)
        .await
        .unwrap();
    proxy.sync().await.expect("large sync");
    assert!(proxy.large_cluster_mode);
}

/// Partial syncs (iptables/proxier.go:740-742, 1215-1222): between full syncs
/// only the chains of changed services are restored, the chains of unchanged
/// services are kept (`activeNATChains`), and a failed partial restore counts
/// and leaves a full sync pending (:769-779).
#[tokio::test]
async fn partial_sync_restores_only_changed_services() {
    if std::env::var_os("KUBERNETES_RS_TEST_PARTIAL").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-partial-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        // `last` holds the latest restore input, `chains` every chain ever
        // declared, listed back by `iptables -t nat -S`.
        std::fs::write(
            directory.join("iptables-restore"),
            format!(
                "#!/bin/sh\n/bin/cat > {d}/last\n[ -e {d}/fail ] && exit 1\n\
                 /usr/bin/sed -n 's/^:\\([^ ]*\\) .*/-N \\1/p' {d}/last >> {d}/chains\nexit 0\n",
                d = directory.display()
            ),
        )
        .unwrap();
        std::fs::write(
            directory.join("iptables"),
            format!(
                "#!/bin/sh\necho \"$*\" >> {d}/calls\n\
                 case \"$*\" in *'-t nat -S') /bin/cat {d}/chains ;; esac\nexit 0\n",
                d = directory.display()
            ),
        )
        .unwrap();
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
                "proxy::failure_tests::partial_sync_restores_only_changed_services",
                "--nocapture",
            ])
            .env(
                "KUBERNETES_RS_TEST_PARTIAL",
                directory.display().to_string(),
            )
            .env("PATH", &directory)
            .status()
            .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(status.success());
        return;
    }
    let directory = std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_PARTIAL").unwrap());
    let read = |f: &str| std::fs::read_to_string(directory.join(f)).unwrap_or_default();

    let storage = Arc::new(MemoryStorage::new());
    let service = |name: &str, ip: &str| -> Service {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": {"name": name, "namespace": "default"},
            "spec": {"clusterIP": ip, "ports": [{"port": 80}]}
        }))
        .unwrap()
    };
    let slice = |svc: &str, ip: &str| -> EndpointSlice {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4",
            "metadata": {"name": format!("{svc}-1"), "namespace": "default",
                "labels": {"kubernetes.io/service-name": svc}},
            "ports": [{"name": "", "port": 80, "protocol": "TCP"}],
            "endpoints": [{"addresses": [ip]}]
        }))
        .unwrap()
    };
    for (name, cluster_ip, ep) in [
        ("a", "10.96.0.1", "10.1.0.1"),
        ("b", "10.96.0.2", "10.1.0.2"),
    ] {
        storage
            .create(
                &format!("/registry/services/default/{name}"),
                &service(name, cluster_ip),
            )
            .await
            .unwrap();
        storage
            .create(
                &format!("/registry/endpointslices/default/{name}-1"),
                &slice(name, ep),
            )
            .await
            .unwrap();
    }
    let mut proxy = KubeProxy {
        storage: storage.clone(),
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
    };
    let m = crate::serve_metrics::kube_proxy_metrics();
    let partial_latency = m
        .sync_partial_proxy_rules_latency
        .with_label_values(&["IPv4"]);
    let partial_failures = m
        .iptables_partial_restore_failures_total
        .with_label_values(&["IPv4"]);

    proxy.sync().await.expect("full sync");
    assert_eq!(partial_latency.get_sample_count(), 0);
    let full = read("last");
    let a = "-A KUBE-SEP-";
    assert!(full.contains("--to-destination 10.1.0.1:80"), "{full}");
    assert!(full.contains("--to-destination 10.1.0.2:80"), "{full}");
    assert!(full.contains(a), "{full}");
    let chains_of_a: Vec<String> = full
        .lines()
        .filter(|l| l.contains("default/a") && l.contains("-j KUBE-SEP-"))
        .filter_map(|l| l.rsplit(' ').next().map(str::to_string))
        .collect();
    assert_eq!(chains_of_a.len(), 1, "{full}");

    storage
        .update(
            "/registry/endpointslices/default/b-1",
            &slice("b", "10.1.0.3"),
        )
        .await
        .unwrap();
    std::fs::write(directory.join("calls"), "").unwrap();
    proxy.sync().await.expect("partial sync");
    let partial = read("last");
    assert_eq!(partial_latency.get_sample_count(), 1);
    assert!(
        partial.contains("--to-destination 10.1.0.3:80"),
        "{partial}"
    );
    assert!(
        !partial.contains("--to-destination 10.1.0.1:80"),
        "unchanged service is not rewritten:\n{partial}"
    );
    assert!(!partial.contains(&format!(":{} ", chains_of_a[0])));
    // The shared chains still dispatch to both services.
    assert!(partial.contains("-d 10.96.0.1 --dport 80"), "{partial}");
    assert!(partial.contains("-d 10.96.0.2 --dport 80"), "{partial}");
    let calls = read("calls");
    assert!(
        !calls.contains(&format!("-X {}", chains_of_a[0])),
        "a skipped chain is still active:\n{calls}"
    );
    assert!(calls.contains("-X KUBE-SEP-"), "b's old chain:\n{calls}");

    // A failed partial restore is followed by a full one.
    storage
        .update(
            "/registry/endpointslices/default/b-1",
            &slice("b", "10.1.0.4"),
        )
        .await
        .unwrap();
    std::fs::write(directory.join("fail"), "").unwrap();
    assert!(proxy.sync().await.is_err());
    assert_eq!(partial_failures.get(), 1);
    std::fs::remove_file(directory.join("fail")).unwrap();
    proxy.sync().await.expect("full resync");
    assert!(read("last").contains("--to-destination 10.1.0.1:80"));
    assert_eq!(partial_failures.get(), 1);

    // OnTopologyChange (proxier.go:626-634): a new zone is a full sync.
    let node: kubernetes_rs_common::resources::Node = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Node",
        "metadata": {"name": "n", "labels": {"topology.kubernetes.io/zone": "z1"}}
    }))
    .unwrap();
    storage.create("/registry/nodes/n", &node).await.unwrap();
    proxy.sync().await.expect("zone change");
    assert!(read("last").contains("--to-destination 10.1.0.1:80"));
}

/// The label selector of upstream's Service and EndpointSlice informers
/// (cmd/kube-proxy/app/server.go:563-579): what another service proxy or a
/// headless service owns is never programmed.
#[tokio::test]
async fn another_proxys_services_and_slices_are_not_synced() {
    if std::env::var_os("KUBERNETES_RS_TEST_PROXY_NAME").is_none() {
        let directory =
            std::env::temp_dir().join(format!("kubernetes-rs-proxy-name-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let log = directory.join("restore.log");
        for (binary, script) in [
            ("iptables", "#!/bin/sh\nexit 0\n".to_string()),
            (
                "iptables-restore",
                format!(
                    "#!/bin/sh\n/bin/cat >/dev/null\necho run >> {}\n",
                    log.display()
                ),
            ),
        ] {
            let path = directory.join(binary);
            std::fs::write(&path, script).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "proxy::failure_tests::another_proxys_services_and_slices_are_not_synced",
                "--nocapture",
            ])
            .env(
                "KUBERNETES_RS_TEST_PROXY_NAME",
                directory.display().to_string(),
            )
            .env("PATH", &directory)
            .status()
            .unwrap();
        std::fs::remove_dir_all(directory).unwrap();
        assert!(status.success());
        return;
    }
    let log = std::path::PathBuf::from(std::env::var("KUBERNETES_RS_TEST_PROXY_NAME").unwrap())
        .join("restore.log");
    let runs = || std::fs::read_to_string(&log).unwrap().lines().count();
    let storage = Arc::new(MemoryStorage::new());
    for (name, ip, label) in [
        ("ours", "10.96.0.1", None),
        (
            "theirs",
            "10.96.0.2",
            Some("service.kubernetes.io/service-proxy-name"),
        ),
        (
            "headless",
            "10.96.0.3",
            Some("service.kubernetes.io/headless"),
        ),
    ] {
        let labels: std::collections::HashMap<&str, &str> =
            label.into_iter().map(|l| (l, "x")).collect();
        let service: Service = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Service",
            "metadata": {"name": name, "namespace": "default", "labels": labels},
            "spec": {"clusterIP": ip, "ports": [{"port": 80}]}
        }))
        .unwrap();
        storage
            .create(&format!("/registry/services/default/{name}"), &service)
            .await
            .unwrap();
    }
    // The slice alone carries the label: its service keeps no endpoints.
    let slice: EndpointSlice = serde_json::from_value(serde_json::json!({
        "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice", "addressType": "IPv4",
        "metadata": {"name": "ours-1", "namespace": "default", "labels": {
            "kubernetes.io/service-name": "ours",
            "service.kubernetes.io/service-proxy-name": "x"}},
        "ports": [{"name": "", "port": 80, "protocol": "TCP"}],
        "endpoints": [{"addresses": ["10.1.0.1"]}]
    }))
    .unwrap();
    storage
        .create("/registry/endpointslices/default/ours-1", &slice)
        .await
        .unwrap();
    let mut proxy = KubeProxy {
        storage: Arc::clone(&storage),
        iptables: IptablesManager::for_testing(false).with_iptables_command("iptables"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
    };
    proxy.sync().await.expect("sync");
    let names: Vec<&str> = proxy
        .changes
        .service_map
        .keys()
        .map(|n| n.namespaced_name.name.as_str())
        .collect();
    assert_eq!(names, ["ours"]);
    assert!(proxy
        .changes
        .endpoints_map
        .values()
        .all(|eps| eps.is_empty()));

    // The Service informer's `spec.clusterIP!=None` field selector
    // (server.go:590-595): a headless Service without the label is not seen.
    let restores = runs();
    let service: Service = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": "unlabelled-headless", "namespace": "default"},
        "spec": {"clusterIP": "None", "ports": [{"port": 80}]}
    }))
    .unwrap();
    storage
        .create("/registry/services/default/unlabelled-headless", &service)
        .await
        .unwrap();
    proxy.sync().await.expect("sync");
    assert_eq!(runs(), restores, "nothing kube-proxy sees has changed");
}

/// `syncProxyRules` observes NetworkProgrammingLatency for every
/// `EndpointsLastChangeTriggerTime` the change tracker collected
/// (iptables/proxier.go:1509-1516), and only once.
#[tokio::test]
async fn a_sync_observes_network_programming_latency_of_changed_slices() {
    let storage = Arc::new(MemoryStorage::new());
    let mut proxy = KubeProxy {
        storage: Arc::clone(&storage),
        iptables: IptablesManager::for_testing(false)
            .with_iptables_command("true")
            .with_restore_command("true"),
        node_name: "n".into(),
        last_sync_hash: 0,
        force_sync: Default::default(),
        last_full_sync: None,
        large_cluster_mode: false,
        last_synced: None,
        bind_ip: None,
        service_health_server: None,
        conntrack: None,
        changes: crate::changes::ProxyChanges::new("n"),
    };
    let _ = proxy.sync().await;
    let trigger = (chrono::Utc::now() + chrono::Duration::seconds(1)).to_rfc3339();
    storage
        .create(
            "/registry/endpointslices/default/s-1",
            &serde_json::json!({
                "apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
                "metadata": {"name": "s-1", "namespace": "default",
                    "labels": {"kubernetes.io/service-name": "s"},
                    "annotations": {"endpoints.kubernetes.io/last-change-trigger-time": trigger}},
                "addressType": "IPv4",
                "ports": [{"name": "p", "port": 80, "protocol": "TCP"}],
                "endpoints": [{"addresses": ["10.0.0.1"]}]
            }),
        )
        .await
        .unwrap();
    let latency = crate::serve_metrics::kube_proxy_metrics()
        .network_programming_latency
        .with_label_values(&["IPv4"]);
    let before = latency.get_sample_count();
    proxy.sync().await.expect("sync");
    assert_eq!(latency.get_sample_count(), before + 1);
    proxy.sync().await.expect("sync");
    assert_eq!(latency.get_sample_count(), before + 1);
}

/// The informers for tests that write to storage between syncs: each call
/// lists both resources, hands the proxier the differences from the previous
/// list as add/update/delete events, and syncs.
impl KubeProxy<MemoryStorage> {
    async fn sync(&mut self) -> anyhow::Result<()> {
        let services: Vec<Service> = self.storage.list("/registry/services/").await?;
        let slices: Vec<EndpointSlice> = self.storage.list("/registry/endpointslices/").await?;
        let (old_services, old_slices) = self.changes.listed.clone();
        for (old, new) in diff(&old_services, &services, crate::informers::service_key) {
            self.on_service(old, new);
        }
        for (old, new) in diff(&old_slices, &slices, crate::informers::endpoint_slice_key) {
            self.on_endpoint_slice(old, new);
        }
        self.changes.listed = (services, slices);
        self.on_services_synced();
        self.on_endpoint_slices_synced();
        self.sync_proxy_rules().await
    }
}

fn diff<'a, T>(
    old: &'a [T],
    new: &'a [T],
    key: fn(&T) -> String,
) -> Vec<(Option<&'a T>, Option<&'a T>)> {
    let find = |items: &'a [T], k: String| items.iter().find(|i| key(i) == k);
    let mut changes: Vec<_> = new.iter().map(|n| (find(old, key(n)), Some(n))).collect();
    changes.extend(
        old.iter()
            .filter(|o| find(new, key(o)).is_none())
            .map(|o| (Some(o), None)),
    );
    changes
}
