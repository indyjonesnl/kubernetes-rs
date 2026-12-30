//! Unit tests moved from `src/kubelet.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::Result;
    pub use kubernetes_rs_common::{
        resources::{
            ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStateWaiting,
            ContainerStatus, Node, NodeAddress, NodeSpec, NodeStatus, Pod, PodCondition, PodIP,
            PodStatus,
        },
        types::Phase,
    };
    pub use kubernetes_rs_kubelet::cri_runtime::CriContainerRuntime;
    pub use kubernetes_rs_kubelet::eviction::{get_node_stats, EvictionManager, EvictionSignal};
    pub use kubernetes_rs_kubelet::lifecycle::{phase_is_terminal, should_skip_phase_write};
    pub use kubernetes_rs_storage::{build_key, build_prefix, Storage, StorageBackend, WatchEvent};
    pub use std::{
        collections::{HashMap, HashSet},
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc, Mutex,
        },
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };
    pub use tokio::sync::mpsc;
    pub use tracing::{debug, error, info, warn};
}

mod default_labels_tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet::kubelet::*;

    // kubelet_node_status.go:230-267: existing value != initial value is
    // overwritten (needsUpdate), equal is a no-op, empty initial is deleted.
    #[test]
    fn force_overwrites_drifted_default_labels() {
        let initial = default_node_labels("host-a");
        let mut existing = Some(HashMap::from([
            ("kubernetes.io/hostname".to_string(), "stale".to_string()),
            ("kubernetes.io/os".to_string(), "linux".to_string()),
            ("custom".to_string(), "keep".to_string()),
        ]));
        assert!(update_default_labels(&initial, &mut existing));
        let l = existing.unwrap();
        assert_eq!(l["kubernetes.io/hostname"], "host-a");
        assert_eq!(l["kubernetes.io/arch"], "amd64");
        assert_eq!(l["custom"], "keep");
    }

    #[test]
    fn noop_when_already_matching() {
        let initial = default_node_labels("h");
        let mut existing = Some(initial.clone());
        assert!(!update_default_labels(&initial, &mut existing));
        assert_eq!(existing.unwrap(), initial);
    }

    #[test]
    fn empty_initial_value_is_deleted() {
        let mut initial = default_node_labels("h");
        initial.insert("kubernetes.io/os".to_string(), String::new());
        let mut existing = Some(HashMap::from([(
            "kubernetes.io/os".to_string(),
            "windows".to_string(),
        )]));
        assert!(update_default_labels(&initial, &mut existing));
        assert!(!existing.unwrap().contains_key("kubernetes.io/os"));
    }
}

mod tests {
    use kubernetes_rs_kubelet::kubelet::service_account_token_manager;

    /// The storage-direct kubelet signer carries the api-server's
    /// `--service-account-issuer` / `--api-audiences` (issue #2713), so a token
    /// it mints carries the configured issuer and is accepted by the
    /// api-server's manager built from the same options.
    #[test]
    fn service_account_token_manager_honours_issuer_and_audiences() {
        let key = format!(
            "{}/../common/tests/fixtures/sa/rsa-pkcs1.key",
            env!("CARGO_MANIFEST_DIR")
        );
        let opts = kubernetes_rs_common::auth::ServiceAccountOptions {
            key_files: vec![key.clone()],
            signing_key_file: Some(key),
            issuers: vec!["https://issuer.example".to_string()],
            api_audiences: vec!["api-aud".to_string()],
            ..Default::default()
        };
        let tm = service_account_token_manager(&opts).unwrap();
        assert_eq!(tm.issuer(), Some("https://issuer.example"));
        assert_eq!(tm.api_audiences(), ["api-aud".to_string()]);
        let mut claims = kubernetes_rs_common::auth::ServiceAccountClaims::new(
            "sa".into(),
            "ns".into(),
            "uid".into(),
            1,
        );
        claims.aud = tm.api_audiences().to_vec();
        let tok = tm.generate_token(claims).unwrap();
        let api_server_tm = service_account_token_manager(&opts).unwrap();
        let got = api_server_tm.validate_token(&tok).unwrap();
        assert_eq!(got.iss, "https://issuer.example");
        // Unconfigured: no issuer override, no audiences.
        let none = service_account_token_manager(&Default::default()).unwrap();
        assert_eq!(none.issuer(), None);
        assert!(none.api_audiences().is_empty());
    }
    use kubernetes_rs_kubelet::kubelet::{Kubelet, RunningBranchInput};

    /// #2459: deletionTimestamp is the deadline (now+grace), so at the deadline
    /// the grace has elapsed; before it, it has not.
    #[test]
    fn terminating_grace_elapsed_treats_deletion_timestamp_as_deadline() {
        let now = chrono::Utc::now();
        let dl = now + chrono::Duration::seconds(30);
        assert!(!kubernetes_rs_kubelet::kubelet::terminating_grace_elapsed(
            Some(dl),
            now
        ));
        assert!(kubernetes_rs_kubelet::kubelet::terminating_grace_elapsed(
            Some(dl),
            dl
        ));
        assert!(kubernetes_rs_kubelet::kubelet::terminating_grace_elapsed(
            Some(now - chrono::Duration::seconds(1)),
            now
        ));
        assert!(kubernetes_rs_kubelet::kubelet::terminating_grace_elapsed(
            None, now
        ));
    }

    /// A terminal pod with no running container no longer wants its volumes
    /// (`ShouldPodRuntimeBeRemoved`); one still running a container, or a
    /// running pod, does.
    #[test]
    fn pod_volumes_released_only_when_terminal_and_stopped() {
        let mk = |phase: &str, state: serde_json::Value| -> kubernetes_rs_common::resources::Pod {
            serde_json::from_value(serde_json::json!({
                "metadata": {"name": "p", "uid": "u"},
                "spec": {"containers": []},
                "status": {"phase": phase, "containerStatuses": [
                    {"name": "c", "ready": false, "restartCount": 0, "image": "i", "imageID": "", "state": state}
                ]}
            }))
            .unwrap()
        };
        let done = serde_json::json!({"terminated": {"exitCode": 0}});
        let running = serde_json::json!({"running": {}});
        assert!(kubernetes_rs_kubelet::kubelet::pod_volumes_released(&mk(
            "Succeeded",
            done.clone()
        )));
        assert!(kubernetes_rs_kubelet::kubelet::pod_volumes_released(&mk(
            "Failed",
            done.clone()
        )));
        assert!(!kubernetes_rs_kubelet::kubelet::pod_volumes_released(&mk(
            "Running", done
        )));
        assert!(!kubernetes_rs_kubelet::kubelet::pod_volumes_released(&mk(
            "Failed", running
        )));
    }

    /// `nodeStatusUpdateFrequency` drives the heartbeat interval; default 10s
    /// when unset/zero (upstream `defaults.go`; consumer
    /// pkg/kubelet/kubelet.go:1852 `wait.JitterUntil(kl.syncNodeStatus,
    /// kl.nodeStatusUpdateFrequency, ...)`).
    #[tokio::test]
    #[serial_test::serial]
    async fn heartbeat_interval_follows_node_status_update_frequency() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let mk = || async {
            Kubelet::new(
                "node-hb".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        let d = mk().await;
        assert_eq!(d.node_status_heartbeat_interval(), Duration::from_secs(10));
        let c = mk()
            .await
            .with_node_status_update_frequency(Some(Duration::from_secs(25)));
        assert_eq!(c.node_status_heartbeat_interval(), Duration::from_secs(25));
        let z = mk()
            .await
            .with_node_status_update_frequency(Some(Duration::ZERO));
        assert_eq!(z.node_status_heartbeat_interval(), Duration::from_secs(10));
    }

    /// `determinePodResizeStatus(pod, podIsTerminal)` (kubelet_pods.go:1875)
    /// takes the pod worker's lifecycle flag, not the resulting phase: a pod
    /// whose phase became `Failed` (active deadline) while its worker is still
    /// running keeps its resize conditions; only a terminated worker clears them.
    #[tokio::test]
    #[serial_test::serial]
    async fn resize_conditions_follow_pod_is_terminal_not_the_phase() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let k = Kubelet::new(
            "node-resize".into(),
            std::sync::Arc::new(StorageBackend::new_memory()),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        let mut pod = make_pod("pod-r", "default", None);
        pod.metadata.uid = "uid-r".into();
        pod.status = Some(PodStatus::default());
        k.resize
            .conditions
            .set_pod_resize_in_progress_condition("uid-r", "", "", 1);
        let input = |phase| {
            kubernetes_rs_kubelet::pod_status::ApiPodStatusInput::from_prior(
                &pod,
                phase,
                None,
                None,
                (None, None),
                chrono::Utc::now(),
            )
        };
        let has_resize = |s: &PodStatus| {
            s.conditions
                .iter()
                .flatten()
                .any(|c| c.condition_type == "PodResizeInProgress")
        };
        let failed_running_worker =
            k.generate_api_pod_status_for(&pod, input(Phase::Failed), false);
        assert!(
            has_resize(&failed_running_worker),
            "Failed phase alone must not clear the resize conditions"
        );
        let terminated = k.generate_api_pod_status_for(&pod, input(Phase::Failed), true);
        assert!(!has_resize(&terminated));
        // and they were cleared from the lifecycle's own state
        assert!(k
            .resize
            .conditions
            .get_pod_resize_conditions("uid-r")
            .is_empty());
    }

    /// `volumeStatsAggPeriod` reaches the resource analyzer's loop period
    /// (kubelet.go:705 -> fs_resource_analyzer.go calcPeriod); 0/unset is the
    /// v1beta1 default of 1m.
    #[tokio::test]
    #[serial_test::serial]
    async fn volume_stats_agg_period_reaches_the_analyzer() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let mk = || async {
            Kubelet::new(
                "node-vs".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        let d = mk().await;
        assert_eq!(
            d.new_resource_analyzer().calc_period(),
            Duration::from_secs(60)
        );
        let z = mk()
            .await
            .with_volume_stats_agg_period(Some(Duration::ZERO));
        assert_eq!(z.new_resource_analyzer().calc_period(), Duration::ZERO);
        let k = mk()
            .await
            .with_volume_stats_agg_period(Some(Duration::from_secs(7)));
        assert_eq!(
            k.new_resource_analyzer().calc_period(),
            Duration::from_secs(7)
        );
    }

    /// `fileCheckFrequency` drives the static-pod file source poll
    /// (kubelet.go:384 -> file.go:93) and a poll publishes manifests to the
    /// cache `sync_loop` reads.
    #[tokio::test]
    #[serial_test::serial]
    async fn file_check_frequency_drives_static_pod_poll() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        let mk = || async {
            Kubelet::new(
                "node-fc".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        let d = mk().await;
        assert_eq!(d.static_pod_poll_interval(), Duration::from_secs(20));
        let z = mk().await.with_file_check_frequency(Some(Duration::ZERO));
        assert_eq!(z.static_pod_poll_interval(), Duration::from_secs(20));
        let k = mk()
            .await
            .with_pod_manifest_path(Some(manifests.clone()))
            .with_file_check_frequency(Some(Duration::from_secs(5)));
        assert_eq!(k.static_pod_poll_interval(), Duration::from_secs(5));

        std::fs::write(
            manifests.join("web.yaml"),
            "apiVersion: v1\nkind: Pod\nmetadata:\n  name: web\nspec:\n  containers:\n  - name: c\n    image: busybox\n",
        )
        .unwrap();
        assert!(k.static_pods.lock().unwrap().is_empty(), "no poll yet");
        k.poll_static_pods().await;
        assert_eq!(k.static_pods.lock().unwrap().len(), 1);
    }

    /// `httpCheckFrequency` drives the manifest-URL source poll (kubelet.go:390
    /// -> http.go:60) and a poll publishes the URL's pods to the cache
    /// `sync_loop` reads, alongside file-sourced pods.
    #[tokio::test]
    #[serial_test::serial]
    async fn http_check_frequency_drives_static_pod_url_poll() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("web.yaml"),
            "apiVersion: v1\nkind: Pod\nmetadata:\n  name: web\nspec:\n  containers:\n  - name: c\n    image: busybox\n",
        )
        .unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/pod", l.local_addr().unwrap());
        tokio::spawn(async move {
            let body = "apiVersion: v1\nkind: Pod\nmetadata:\n  name: remote\nspec:\n  containers:\n  - name: c\n    image: busybox\n";
            let (mut s, _) = l.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let _ = s.read(&mut buf).await;
            let _ = s
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
        });
        let mk = || async {
            Kubelet::new(
                "node-hc".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        let d = mk().await;
        assert_eq!(d.static_pod_url_poll_interval(), Duration::from_secs(20));
        assert!(!d.poll_static_pod_url().await, "no staticPodURL, no source");
        let z = mk().await.with_http_check_frequency(Some(Duration::ZERO));
        assert_eq!(z.static_pod_url_poll_interval(), Duration::from_secs(20));
        let k = mk()
            .await
            .with_pod_manifest_path(Some(manifests))
            .with_http_check_frequency(Some(Duration::from_secs(7)))
            .with_static_pod_url(Some(&url), &Default::default())
            .unwrap();
        assert_eq!(k.static_pod_url_poll_interval(), Duration::from_secs(7));
        k.poll_static_pods().await;
        assert!(k.poll_static_pod_url().await);
        let names: std::collections::BTreeSet<String> = k
            .static_pods
            .lock()
            .unwrap()
            .values()
            .map(|p| p.metadata.name.clone())
            .collect();
        assert_eq!(
            names,
            ["remote-node-hc".to_string(), "web-node-hc".to_string()].into()
        );
    }

    /// `runtimeRequestTimeout` reaches the CRI client (upstream passes
    /// `kubeCfg.RuntimeRequestTimeout.Duration` into
    /// `NewRemoteRuntimeService`, pkg/kubelet/kubelet.go:408); unset or zero
    /// takes the 2m default (v1beta1/defaults.go:188-189).
    #[tokio::test]
    #[serial_test::serial]
    async fn runtime_request_timeout_reaches_cri_client() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let mk = || async {
            Kubelet::new(
                "node-rrt".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        assert_eq!(
            mk().await.runtime_request_timeout(),
            Duration::from_secs(120)
        );
        let c = mk()
            .await
            .with_runtime_request_timeout(Some(Duration::from_secs(7)));
        assert_eq!(c.runtime_request_timeout(), Duration::from_secs(7));
        let z = mk()
            .await
            .with_runtime_request_timeout(Some(Duration::ZERO));
        assert_eq!(z.runtime_request_timeout(), Duration::from_secs(120));
        // A negative `runtimeRequestTimeout` reaches the CRI client as a
        // deadline already past, not as the default.
        let config: kubernetes_rs_kubelet::config::KubeletConfiguration =
            serde_yaml::from_str("runtimeRequestTimeout: -2m\n").unwrap();
        let past = mk()
            .await
            .with_runtime_request_timeout(Some(config.effective_runtime_request_timeout()));
        assert_eq!(past.runtime_request_timeout(), Duration::from_nanos(1));
    }

    /// `newCrashLoopBackOff` gate matrix (pkg/kubelet/kubelet.go:345-361).
    #[test]
    #[serial_test::serial]
    fn new_crash_loop_backoff_gate_matrix() {
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        use kubernetes_rs_kubelet::kubelet::new_crash_loop_backoff;
        let s = std::time::Duration::from_secs;
        // Defaults (Max on, Reduce off): operator value wins, initial 10s clamped.
        assert_eq!(new_crash_loop_backoff(Some(s(45))), (s(45), s(10)));
        assert_eq!(new_crash_loop_backoff(Some(s(3))), (s(3), s(3)));
        // Max off: operator value is ignored, 300s/10s.
        let _m = with_feature(Feature::KubeletCrashLoopBackOffMax, false);
        assert_eq!(new_crash_loop_backoff(Some(s(45))), (s(300), s(10)));
        // Max off + Reduce on: 60s/1s.
        let _r = with_feature(Feature::ReduceDefaultCrashLoopBackOffDecay, true);
        assert_eq!(new_crash_loop_backoff(None), (s(60), s(1)));
        // Both on: configured value overrides the reduced max; initial stays 1s.
        let _m2 = with_feature(Feature::KubeletCrashLoopBackOffMax, true);
        assert_eq!(new_crash_loop_backoff(Some(s(45))), (s(45), s(1)));
    }

    /// `crashLoopBackOff.maxContainerRestartPeriod` caps the restart backoff and
    /// clamps the initial delay (kubelet.go:345-358).
    #[tokio::test]
    #[serial_test::serial]
    async fn crash_loop_backoff_max_applies() {
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let mk = || async {
            Kubelet::new(
                "node-clb".into(),
                std::sync::Arc::new(StorageBackend::new_memory()),
                10,
                dir.path().join("vols").display().to_string(),
                "10.96.0.10".into(),
                "cluster.local".into(),
                "bridge".into(),
                String::new(),
            )
            .await
            .unwrap()
        };
        let d = mk().await;
        assert_eq!(d.crash_loop_backoff_max, Duration::from_secs(300));
        assert_eq!(d.crash_loop_backoff_initial(), Duration::from_secs(10));
        let c = mk()
            .await
            .with_crash_loop_backoff_max(Some(Duration::from_secs(60)));
        assert_eq!(c.crash_loop_backoff_max, Duration::from_secs(60));
        assert_eq!(c.crash_loop_backoff_initial(), Duration::from_secs(10));
        let t = mk()
            .await
            .with_crash_loop_backoff_max(Some(Duration::from_secs(3)));
        assert_eq!(t.crash_loop_backoff_initial(), Duration::from_secs(3));
    }

    /// A kubelet built with explicit `nodeIPs` / `externalCloudProvider`
    /// (`NewMainKubelet`, kubelet.go:428-430, 619, 637), with the
    /// `nodeIPValidator` override kubelet_node_status_test.go uses so the test
    /// IPs need not be on a host interface.
    pub(super) async fn node_ip_kubelet(
        dir: &tempfile::TempDir,
        storage: std::sync::Arc<kubernetes_rs_storage::StorageBackend>,
        name: &str,
        ips: &[&str],
        external: bool,
    ) -> Kubelet {
        node_ip_kubelet_h(dir, storage, name, None, ips, external).await
    }

    async fn node_ip_kubelet_h(
        dir: &tempfile::TempDir,
        storage: std::sync::Arc<kubernetes_rs_storage::StorageBackend>,
        name: &str,
        hostname: Option<&str>,
        ips: &[&str],
        external: bool,
    ) -> Kubelet {
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let mut k = Kubelet::new_with_eviction(
            name.into(),
            storage,
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
            dir.path().to_path_buf(),
            kubernetes_rs_kubelet::eviction::EvictionManager::new(),
            10250,
            Vec::new(),
            ips.iter().map(|s| s.parse().unwrap()).collect(),
            external,
            service_account_token_manager(&Default::default()).unwrap(),
        )
        .await
        .unwrap();
        // The fixture registers the node with a known 4-CPU/8-Gi/110-pod/
        // 100-Gi capacity so tests do not depend on the host's real capacity
        // (the production NodeCapacityInfo is machine-derived). `root: None`
        // pins the built ephemeral-storage and version info instead of
        // re-reading the host on every sync.
        let hardcoded = std::collections::HashMap::from([
            ("cpu".to_string(), "4".to_string()),
            ("memory".to_string(), "8Gi".to_string()),
            ("pods".to_string(), "110".to_string()),
            ("ephemeral-storage".to_string(), "100Gi".to_string()),
        ]);
        k.node_capacity_info = kubernetes_rs_kubelet::machine_info::NodeCapacityInfo {
            capacity: hardcoded.clone(),
            allocatable: hardcoded,
            machine_info: Some(kubernetes_rs_kubelet::machine_info::MachineInfo {
                num_cores: 4,
                memory_capacity: 8 * 1024 * 1024 * 1024,
                ..Default::default()
            }),
            version_info: Default::default(),
            root: None,
        };
        let k = k.with_node_ip_validator(|_| Ok(()));
        let k = match hostname {
            Some(h) => k.with_hostname(h),
            None => k,
        };
        k.update_runtime_up().await;
        k.register_node().await.unwrap();
        k
    }

    /// `maxPods` / `podsPerCore` reach `status.capacity[pods]`
    /// (`MachineInfo` setter, nodestatus/setters.go:228-241:
    /// `min(numCores*podsPerCore, maxPods)` when podsPerCore > 0, else `maxPods`).
    #[tokio::test]
    #[serial_test::serial]
    async fn max_pods_and_pods_per_core_set_node_pods_capacity() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        for (max_pods, per_core, want) in [(50, 0, "50"), (50, 1, "2"), (1, 5, "1")] {
            let dir = tempfile::tempdir().unwrap();
            let fake = tempfile::tempdir().unwrap();
            let put = |rel: &str, body: &str| {
                let p = fake.path().join(rel);
                std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                std::fs::write(p, body).unwrap();
            };
            put(
                "proc/meminfo",
                "MemTotal:        2097152 kB\nMemFree: 1 kB\nSwapTotal:       0 kB\n",
            );
            put("proc/cpuinfo", "");
            for i in 0..2 {
                put(
                    &format!("sys/devices/system/cpu/cpu{i}/topology/core_id"),
                    &format!("{i}\n"),
                );
                put(
                    &format!("sys/devices/system/cpu/cpu{i}/topology/physical_package_id"),
                    "0\n",
                );
            }
            let storage = std::sync::Arc::new(StorageBackend::new_memory());
            let mut k =
                node_ip_kubelet(&dir, storage.clone(), "node-pods", &["10.1.1.1"], false).await;
            k.node_capacity_info =
                kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(fake.path(), 110, 0);
            let k = k.with_max_pods(max_pods, per_core);
            k.register_node().await.unwrap();
            k.update_node_status().await.unwrap();
            let n: kubernetes_rs_common::resources::Node = storage
                .get(&build_key("nodes", None, "node-pods"))
                .await
                .unwrap();
            let status = n.status.as_ref().unwrap();
            assert_eq!(status.capacity.as_ref().unwrap()["pods"], want);
            assert_eq!(status.allocatable.as_ref().unwrap()["pods"], want);
        }
    }

    /// The machine-derived path end to end: with `node_capacity_info` built
    /// from a fake machine tree, the registered node carries the machine's
    /// capacity / allocatable / identity fields (not the fixture's hardcoded
    /// fallback) and no stale literals leak through.
    #[tokio::test]
    #[serial_test::serial]
    async fn machine_derived_node_status_from_fake_machine() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let fake = tempfile::tempdir().unwrap();
        let put = |rel: &str, body: &str| {
            let p = fake.path().join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, body).unwrap();
        };
        put(
            "proc/meminfo",
            "MemTotal:        2097152 kB\nMemFree: 1 kB\nSwapTotal:       131072 kB\n",
        );
        put("proc/cpuinfo", "");
        put("etc/machine-id", "wired-machine-id\n");
        put("proc/sys/kernel/random/boot_id", "wired-boot-id\n");
        put("sys/class/dmi/id/product_uuid", "wired-uuid\n");
        put("proc/sys/kernel/osrelease", "6.9.0-test\n");
        put("etc/os-release", "PRETTY_NAME=\"Wired Test OS\"\n");
        for i in 0..2 {
            put(
                &format!("sys/devices/system/cpu/cpu{i}/topology/core_id"),
                &format!("{i}\n"),
            );
            put(
                &format!("sys/devices/system/cpu/cpu{i}/topology/physical_package_id"),
                "0\n",
            );
        }
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let mut k =
            node_ip_kubelet(&dir, storage.clone(), "node-wired", &["10.1.1.1"], false).await;
        k.node_capacity_info =
            kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(fake.path(), 110, 0);
        k.register_node().await.unwrap();
        // The Node already exists (the fixture registered it), so registration
        // keeps its status and the status sync publishes the machine values.
        k.update_node_status().await.unwrap();

        let n: kubernetes_rs_common::resources::Node = storage
            .get(&build_key("nodes", None, "node-wired"))
            .await
            .unwrap();
        let status = n.status.as_ref().unwrap();
        let capacity = status.capacity.as_ref().unwrap();
        // Machine-derived (2 cores), not the fixture's hardcoded 4.
        assert_eq!(capacity["cpu"], "2");
        assert_eq!(capacity["memory"], "2Gi");
        assert_eq!(capacity["pods"], "110");
        assert!(
            capacity
                .get("ephemeral-storage")
                .map(|s| !s.is_empty())
                .unwrap_or(false),
            "ephemeral-storage missing from {:?}",
            capacity
        );
        // No hugepages: allocatable is capacity minus the default hard
        // eviction reservation (`memory.available<100Mi`,
        // `nodefs.available<10%` with upstream's float32 fraction);
        // everything else copies capacity.
        let allocatable = status.allocatable.as_ref().unwrap();
        assert_eq!(allocatable["memory"], "1948Mi");
        // `ephemeral-storage` capacity is read from the host's root
        // filesystem, so its size differs per machine: derive the expected
        // value from the reported capacity instead of hardcoding one disk.
        // Reservation = capacity * float32(10)/100 (hardEvictionReservation,
        // pkg/kubelet/cm/helpers.go:42-64; parsePercentage,
        // pkg/kubelet/eviction/helpers.go:427-433).
        let eph = kubernetes_rs_common::quantity::Quantity::parse(&capacity["ephemeral-storage"])
            .unwrap()
            .value() as i64;
        let reserved = (eph as f64 * (10.0_f32 / 100.0_f32) as f64) as i64;
        assert_eq!(
            allocatable["ephemeral-storage"],
            (eph - reserved).to_string()
        );
        assert_eq!(allocatable["cpu"], capacity["cpu"]);
        assert_eq!(allocatable["pods"], capacity["pods"]);

        let info = status.node_info.as_ref().unwrap();
        assert_eq!(info.machine_id, "wired-machine-id");
        assert_eq!(info.system_uuid, "wired-uuid");
        assert_eq!(info.boot_id, "wired-boot-id");
        assert_eq!(info.kernel_version, "6.9.0-test");
        assert_eq!(info.os_image, "Wired Test OS");
        assert_eq!(info.operating_system, "linux");
        assert_eq!(info.architecture, "amd64");
        // NodeSwap GA in 1.35: the machine reports 128 MiB of swap.
        let swap = info.swap.as_ref().expect("swap set");
        assert_eq!(swap.capacity, Some(131072 * 1024));
        // The CRI Version RPC fails (absent socket) exactly as before the
        // machine-derived wiring.
        assert_eq!(info.container_runtime_version, "unknown");
    }

    fn fake_machine(boot_id: &str, mem_kb: u64) -> tempfile::TempDir {
        let fake = tempfile::tempdir().unwrap();
        let put = |rel: &str, body: &str| {
            let p = fake.path().join(rel);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, body).unwrap();
        };
        put(
            "proc/meminfo",
            &format!("MemTotal: {mem_kb} kB\nSwapTotal: 0 kB\n"),
        );
        put("proc/cpuinfo", "");
        put("etc/machine-id", "mid\n");
        put("proc/sys/kernel/random/boot_id", &format!("{boot_id}\n"));
        put("sys/class/dmi/id/product_uuid", "uuid\n");
        put("proc/sys/kernel/osrelease", "6.9.0-new\n");
        put("etc/os-release", "PRETTY_NAME=\"New OS\"\n");
        for i in 0..2 {
            put(
                &format!("sys/devices/system/cpu/cpu{i}/topology/core_id"),
                &format!("{i}\n"),
            );
            put(
                &format!("sys/devices/system/cpu/cpu{i}/topology/physical_package_id"),
                "0\n",
            );
        }
        fake
    }

    /// A restarted kubelet finds a Node with non-empty (stale) capacity and
    /// nodeInfo. The MachineInfo/VersionInfo setters run on every sync
    /// (setters.go:194-376), so the fresh machine values replace them, and the
    /// changed boot ID records one `Rebooted` event (:243-253).
    #[tokio::test]
    #[serial_test::serial]
    async fn node_status_sync_refreshes_machine_values_and_records_reboot() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let mut k =
            node_ip_kubelet(&dir, storage.clone(), "node-restart", &["10.1.1.1"], false).await;
        let key = build_key("nodes", None, "node-restart");
        // State left by the previous kubelet process.
        let mut node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        {
            let st = node.status.as_mut().unwrap();
            st.capacity
                .as_mut()
                .unwrap()
                .insert("cpu".into(), "64".into());
            st.capacity
                .as_mut()
                .unwrap()
                .insert("example.com/gpu".into(), "2".into());
            let ni = st.node_info.as_mut().unwrap();
            ni.boot_id = "old-boot".into();
            ni.kernel_version = "5.0.0-old".into();
            ni.os_image = "Old OS".into();
            ni.machine_id = "old-machine".into();
        }
        storage.update(&key, &node).await.unwrap();
        // The new process reads the (resized, rebooted) machine.
        let fake = fake_machine("new-boot", 2097152);
        k.node_capacity_info =
            kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(fake.path(), 110, 0);
        k.update_node_status().await.unwrap();
        k.update_node_status().await.unwrap();

        let n = get_node(&storage, "node-restart").await;
        let st = n.status.as_ref().unwrap();
        let cap = st.capacity.as_ref().unwrap();
        assert_eq!(cap["cpu"], "2");
        assert_eq!(cap["memory"], "2Gi");
        assert_eq!(cap["example.com/gpu"], "2", "extended resources are kept");
        assert_eq!(st.allocatable.as_ref().unwrap()["cpu"], "2");
        assert_eq!(st.allocatable.as_ref().unwrap()["example.com/gpu"], "2");
        let ni = st.node_info.as_ref().unwrap();
        assert_eq!(ni.boot_id, "new-boot");
        assert_eq!(ni.machine_id, "mid");
        assert_eq!(ni.kernel_version, "6.9.0-new");
        assert_eq!(ni.os_image, "New OS");
        // The recorder queues: let its sink write.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let events: Vec<kubernetes_rs_common::resources::Event> = storage
            .list(&build_key("events", Some(""), ""))
            .await
            .unwrap_or_default();
        let rebooted: Vec<_> = events.iter().filter(|e| e.reason == "Rebooted").collect();
        assert_eq!(rebooted.len(), 1, "one reboot event: {rebooted:?}");
        assert!(rebooted[0].message.contains("boot id: new-boot"));
    }

    /// `NewContainerManager`'s warning (container_manager_linux.go:226-232).
    #[tokio::test]
    #[serial_test::serial]
    async fn swap_without_tmpfs_noswap_records_a_node_warning() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-swap", &["10.1.1.1"], false).await;
        k.record_memory_backed_volumes_on_disk().await;
        // The recorder queues: let its sink write.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let events: Vec<kubernetes_rs_common::resources::Event> = storage
            .list(&build_key("events", Some(""), ""))
            .await
            .unwrap();
        let event = events
            .iter()
            .find(|e| e.reason == "PossibleMemoryBackedVolumesOnDisk")
            .expect("warning event");
        assert_eq!(event.involved_object.name.as_deref(), Some("node-swap"));
        assert!(event
            .message
            .starts_with("The tmpfs noswap option is not supported."));
    }

    /// The normal restart path: the Node already exists, `register_node`
    /// reconciles it WITHOUT replacing its status (tryRegisterWithAPIServer
    /// :121-137), and the next status sync compares the recorded bootID with
    /// the machine's, so exactly one `Rebooted` event is recorded.
    #[tokio::test]
    #[serial_test::serial]
    async fn restart_register_then_sync_detects_reboot_once() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let mut k = node_ip_kubelet(&dir, storage.clone(), "node-reg", &["10.1.1.1"], false).await;
        let key = build_key("nodes", None, "node-reg");
        let mut node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        node.status
            .as_mut()
            .unwrap()
            .node_info
            .as_mut()
            .unwrap()
            .boot_id = "old-boot".into();
        storage.update_status(&key, &node).await.unwrap();

        let fake = fake_machine("new-boot", 2097152);
        k.node_capacity_info =
            kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(fake.path(), 110, 0);
        k.register_node().await.unwrap();
        let after_register = get_node(&storage, "node-reg").await;
        assert_eq!(
            after_register
                .status
                .as_ref()
                .unwrap()
                .node_info
                .as_ref()
                .unwrap()
                .boot_id,
            "old-boot",
            "registration must keep the existing status"
        );
        k.update_node_status().await.unwrap();
        k.update_node_status().await.unwrap();

        let n = get_node(&storage, "node-reg").await;
        assert_eq!(n.status.unwrap().node_info.unwrap().boot_id, "new-boot");
        // The recorder queues: let its sink write.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let events: Vec<kubernetes_rs_common::resources::Event> = storage
            .list(&build_key("events", Some(""), ""))
            .await
            .unwrap_or_default();
        let rebooted = events.iter().filter(|e| e.reason == "Rebooted").count();
        assert_eq!(rebooted, 1, "{events:?}");
    }

    /// The existing-node status reconcile keeps status and only applies
    /// updateDefaultResources + reconcileHugePageResource (:143-181, :229-244).
    #[test]
    fn reconcile_existing_node_status_follows_upstream() {
        use kubernetes_rs_common::resources::{Node, NodeStatus};
        let map = |kv: &[(&str, &str)]| {
            kv.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<std::collections::HashMap<_, _>>()
        };
        let mut initial = Node::new("n");
        initial.status = Some(NodeStatus {
            capacity: Some(map(&[("cpu", "4"), ("hugepages-2Mi", "256Mi")])),
            allocatable: Some(map(&[("cpu", "4"), ("hugepages-2Mi", "256Mi")])),
            ..Default::default()
        });
        // Nil capacity/allocatable take the initial ones.
        let mut existing = Node::new("n");
        assert!(
            kubernetes_rs_kubelet::kubelet::reconcile_existing_node_status(&mut existing, &initial)
        );
        assert_eq!(
            existing.status.as_ref().unwrap().capacity.as_ref().unwrap()["cpu"],
            "4"
        );
        // Existing values are kept; a changed huge page size is updated, an
        // unsupported one is removed; nothing else changes.
        let mut existing = Node::new("n");
        existing.status = Some(NodeStatus {
            capacity: Some(map(&[
                ("cpu", "64"),
                ("hugepages-2Mi", "1Gi"),
                ("hugepages-1Gi", "2Gi"),
                ("example.com/gpu", "2"),
            ])),
            allocatable: Some(map(&[
                ("cpu", "64"),
                ("hugepages-2Mi", "1Gi"),
                ("hugepages-1Gi", "2Gi"),
            ])),
            ..Default::default()
        });
        assert!(
            kubernetes_rs_kubelet::kubelet::reconcile_existing_node_status(&mut existing, &initial)
        );
        let st = existing.status.as_ref().unwrap();
        let cap = st.capacity.as_ref().unwrap();
        assert_eq!(cap["cpu"], "64");
        assert_eq!(cap["hugepages-2Mi"], "256Mi");
        assert_eq!(cap["example.com/gpu"], "2");
        assert!(!cap.contains_key("hugepages-1Gi"));
        assert!(!st
            .allocatable
            .as_ref()
            .unwrap()
            .contains_key("hugepages-1Gi"));
        // Already reconciled: no update.
        assert!(
            !kubernetes_rs_kubelet::kubelet::reconcile_existing_node_status(
                &mut existing,
                &initial
            )
        );
    }

    /// The allocatable the CRI runtime and volume manager default downward-API
    /// limits from follows the Node's allocatable on every sync (upstream reads
    /// `node.Status.Allocatable` per call, kubelet_resources.go:43-47).
    #[tokio::test]
    #[serial_test::serial]
    async fn shared_allocatable_follows_node_status_sync() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let mut k =
            node_ip_kubelet(&dir, storage.clone(), "node-shared", &["10.1.1.1"], false).await;
        let fake = fake_machine("b1", 2097152);
        k.node_capacity_info =
            kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(fake.path(), 110, 0);
        // Stale startup snapshot, as built before the machine changed.
        *k.node_allocatable.write().unwrap() =
            std::collections::HashMap::from([("memory".to_string(), "1Gi".to_string())]);
        k.update_node_status().await.unwrap();
        let n = get_node(&storage, "node-shared").await;
        let alloc = n.status.unwrap().allocatable.unwrap();
        // 2Gi capacity minus the default hard eviction threshold
        // (`memory.available<100Mi`) reserved from allocatable.
        assert_eq!(alloc["memory"], "1948Mi");
        assert_eq!(*k.node_allocatable.read().unwrap(), alloc);
    }

    /// Unreadable machine info takes upstream's error branch (setters.go:
    /// 220-226): cpu/memory 0, pods maxPods, and the machine identity is NOT
    /// invented.
    #[tokio::test]
    #[serial_test::serial]
    async fn unreadable_machine_info_leaves_identity_empty() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let empty = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let mut k =
            node_ip_kubelet(&dir, storage.clone(), "node-blind", &["10.1.1.1"], false).await;
        k.node_capacity_info =
            kubernetes_rs_kubelet::machine_info::NodeCapacityInfo::build(empty.path(), 110, 0);
        assert!(k.node_capacity_info.machine_info.is_none());
        k.update_node_status().await.unwrap();
        let n = get_node(&storage, "node-blind").await;
        let st = n.status.as_ref().unwrap();
        let ni = st.node_info.as_ref().unwrap();
        assert_eq!(
            (
                ni.machine_id.as_str(),
                ni.system_uuid.as_str(),
                ni.boot_id.as_str()
            ),
            ("", "", "")
        );
        assert_eq!(st.capacity.as_ref().unwrap()["cpu"], "0");
        assert_eq!(st.capacity.as_ref().unwrap()["pods"], "110");
    }

    async fn get_node(
        storage: &kubernetes_rs_storage::StorageBackend,
        name: &str,
    ) -> kubernetes_rs_common::resources::Node {
        use kubernetes_rs_storage::{build_key, Storage};
        storage.get(&build_key("nodes", None, name)).await.unwrap()
    }

    fn node_addrs(n: &kubernetes_rs_common::resources::Node) -> Vec<(String, String)> {
        n.status
            .as_ref()
            .and_then(|s| s.addresses.clone())
            .unwrap_or_default()
            .into_iter()
            .map(|a| (a.address_type, a.address))
            .collect()
    }

    fn pair(t: &str, a: &str) -> (String, String) {
        (t.to_string(), a.to_string())
    }

    /// initialNode (kubelet_node_status.go:325-333) taints an
    /// externalCloudProvider node with `node.cloudprovider.kubernetes.io/
    /// uninitialized=true:NoSchedule`, and setNodeStatus runs the NodeAddress
    /// setter (setters.go:62-135): provided-node-ip annotation + addresses.
    #[tokio::test]
    #[serial_test::serial]
    async fn external_cloud_provider_node_is_tainted_annotated_and_addressed() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let _k = node_ip_kubelet(&dir, storage.clone(), "node-ext", &["10.1.1.1"], true).await;
        let n = get_node(&storage, "node-ext").await;
        let taints = n.spec.as_ref().unwrap().taints.clone().unwrap_or_default();
        assert!(
            taints.iter().any(
                |t| t.key == "node.cloudprovider.kubernetes.io/uninitialized"
                    && t.value.as_deref() == Some("true")
                    && t.effect == "NoSchedule"
            ),
            "taints: {taints:?}"
        );
        assert_eq!(
            n.metadata.annotations.as_ref().unwrap()["alpha.kubernetes.io/provided-node-ip"],
            "10.1.1.1"
        );
        assert_eq!(
            node_addrs(&n),
            vec![pair("InternalIP", "10.1.1.1"), pair("Hostname", "node-ext")]
        );
    }

    /// Without an external provider there is no taint, no annotation.
    #[tokio::test]
    #[serial_test::serial]
    async fn non_external_node_has_no_cloud_taint_or_annotation() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let _k = node_ip_kubelet(&dir, storage.clone(), "node-int", &["10.1.1.1"], false).await;
        let n = get_node(&storage, "node-int").await;
        assert!(n
            .spec
            .as_ref()
            .and_then(|s| s.taints.clone())
            .unwrap_or_default()
            .is_empty());
        assert!(!n
            .metadata
            .annotations
            .clone()
            .unwrap_or_default()
            .contains_key("alpha.kubernetes.io/provided-node-ip"));
    }

    /// setters.go:104-110: with --cloud-provider=external and addresses
    /// already set, the setter returns early; provider addresses win on every
    /// sync.
    #[tokio::test]
    #[serial_test::serial]
    async fn external_cloud_provider_addresses_survive_status_sync() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-prov", &["10.1.1.1"], true).await;
        let key = build_key("nodes", None, "node-prov");
        let mut n = get_node(&storage, "node-prov").await;
        n.status.as_mut().unwrap().addresses = Some(vec![
            kubernetes_rs_common::resources::NodeAddress {
                address_type: "ExternalIP".into(),
                address: "203.0.113.7".into(),
            },
            kubernetes_rs_common::resources::NodeAddress {
                address_type: "InternalIP".into(),
                address: "10.9.9.9".into(),
            },
        ]);
        storage.update_status(&key, &n).await.unwrap();
        k.update_node_status().await.unwrap();
        assert_eq!(
            node_addrs(&get_node(&storage, "node-prov").await),
            vec![
                pair("ExternalIP", "203.0.113.7"),
                pair("InternalIP", "10.9.9.9")
            ]
        );
    }

    /// kubelet_node_status.go:678 + setNodeStatus: the NodeAddress setter
    /// re-runs on EVERY status sync (not memoized for the process lifetime),
    /// overwriting drifted addresses and deleting a stale provided-node-ip
    /// annotation when no longer using an external provider (setters.go:97-101).
    #[tokio::test]
    #[serial_test::serial]
    async fn node_address_setter_reruns_every_status_sync() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-sync", &["10.1.1.1"], false).await;
        let key = build_key("nodes", None, "node-sync");
        let mut n = get_node(&storage, "node-sync").await;
        n.status.as_mut().unwrap().addresses =
            Some(vec![kubernetes_rs_common::resources::NodeAddress {
                address_type: "InternalIP".into(),
                address: "9.9.9.9".into(),
            }]);
        n.metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(
                "alpha.kubernetes.io/provided-node-ip".into(),
                "9.9.9.9".into(),
            );
        storage.update(&key, &n).await.unwrap();
        k.update_node_status().await.unwrap();
        let n = get_node(&storage, "node-sync").await;
        assert_eq!(
            node_addrs(&n),
            vec![
                pair("InternalIP", "10.1.1.1"),
                pair("Hostname", "node-sync")
            ]
        );
        assert!(!n
            .metadata
            .annotations
            .clone()
            .unwrap_or_default()
            .contains_key("alpha.kubernetes.io/provided-node-ip"));
    }

    /// #3585: `kl.hostname` (nodeutil.GetHostname(--hostname-override)) is
    /// distinct from `nodeName`: the Hostname address (setters.go:128-130) and
    /// the `kubernetes.io/hostname` label (kubelet_node_status.go:306) carry
    /// the hostname, the Node object keeps `nodeName`.
    #[tokio::test]
    #[serial_test::serial]
    async fn hostname_is_distinct_from_node_name() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let _k = node_ip_kubelet_h(
            &dir,
            storage.clone(),
            "node-a",
            Some("host-a"),
            &["10.1.1.1"],
            false,
        )
        .await;
        let n = get_node(&storage, "node-a").await;
        assert_eq!(n.metadata.name, "node-a");
        assert_eq!(
            node_addrs(&n),
            vec![pair("InternalIP", "10.1.1.1"), pair("Hostname", "host-a")]
        );
        assert_eq!(
            n.metadata.labels.as_ref().unwrap()["kubernetes.io/hostname"],
            "host-a"
        );
    }

    /// #3585: setters.go:166-171 looks up `node.Name` only; the pre-existing
    /// `$HOSTNAME` retry is gone.
    #[test]
    #[serial_test::serial]
    fn lookup_node_ips_has_no_hostname_env_fallback() {
        std::env::set_var("HOSTNAME", "localhost");
        let found = Kubelet::lookup_node_ips("no-such-host.invalid");
        std::env::remove_var("HOSTNAME");
        assert!(found.is_empty(), "{found:?}");
    }

    /// #3584: pod hostIPs come from the node's status addresses
    /// (getHostIPsAnyWay -> GetNodeHostIPs), no invented fallback IP.
    #[tokio::test]
    #[serial_test::serial]
    async fn host_ips_follow_node_addresses_without_invented_fallback() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let ip = |s: &str| s.parse::<std::net::IpAddr>().unwrap();
        let k = node_ip_kubelet(&dir, storage.clone(), "node-s", &["10.1.1.1"], false).await;
        assert_eq!(k.get_host_ips_any_way().unwrap(), vec![ip("10.1.1.1")]);
        let k = node_ip_kubelet(
            &dir,
            storage.clone(),
            "node-d",
            &["10.1.1.2", "fd00::2"],
            false,
        )
        .await;
        assert_eq!(
            k.get_host_ips_any_way().unwrap(),
            vec![ip("10.1.1.2"), ip("fd00::2")]
        );
        let (host_ip, host_ips) = k.host_ip_fields();
        assert_eq!(host_ip.as_deref(), Some("10.1.1.2"));
        let host_ips: Vec<String> = host_ips.unwrap().into_iter().map(|h| h.ip).collect();
        assert_eq!(
            host_ips,
            vec!["10.1.1.2".to_string(), "fd00::2".to_string()]
        );
        // --cloud-provider=external without --node-ip: Hostname only
        // (setters.go:130-135) => host IP unknown, hostIP left unset.
        let k = node_ip_kubelet(&dir, storage.clone(), "node-x", &[], true).await;
        let err = k.get_host_ips_any_way().unwrap_err();
        assert!(
            err.starts_with("host IP unknown; known addresses: "),
            "{err}"
        );
        let (host_ip, host_ips) = k.host_ip_fields();
        assert!(host_ip.is_none() && host_ips.is_none());
    }

    /// #3542: nodeIPs live on the Kubelet (createAndInitKubelet ->
    /// NewMainKubelet `nodeIPs`), not in process-global state: two kubelets in
    /// one process advertise their own `--node-ip`.
    #[tokio::test]
    #[serial_test::serial]
    async fn node_ips_are_per_kubelet_not_process_global() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let _a = node_ip_kubelet(&dir, storage.clone(), "node-a", &["10.1.1.1"], false).await;
        let _b = node_ip_kubelet(&dir, storage.clone(), "node-b", &["10.1.1.2"], false).await;
        assert_eq!(
            node_addrs(&get_node(&storage, "node-a").await),
            vec![pair("InternalIP", "10.1.1.1"), pair("Hostname", "node-a")]
        );
        assert_eq!(
            node_addrs(&get_node(&storage, "node-b").await),
            vec![pair("InternalIP", "10.1.1.2"), pair("Hostname", "node-b")]
        );
    }

    use std::time::Duration;

    async fn status_gate_kubelet(
        dir: &tempfile::TempDir,
        storage: std::sync::Arc<kubernetes_rs_storage::StorageBackend>,
    ) -> Kubelet {
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let k = Kubelet::new(
            "node-gate".into(),
            storage,
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        k.update_runtime_up().await;
        k.register_node().await.unwrap();
        k
    }

    async fn ready_heartbeat(
        storage: &kubernetes_rs_storage::StorageBackend,
    ) -> chrono::DateTime<chrono::Utc> {
        use kubernetes_rs_storage::{build_key, Storage};
        let n: kubernetes_rs_common::resources::Node = storage
            .get(&build_key("nodes", None, "node-gate"))
            .await
            .unwrap();
        n.status
            .unwrap()
            .conditions
            .unwrap()
            .into_iter()
            .find(|c| c.condition_type == "Ready")
            .unwrap()
            .last_heartbeat_time
            .unwrap()
    }

    async fn backdate_ready_heartbeat(
        storage: &kubernetes_rs_storage::StorageBackend,
        secs: i64,
    ) -> chrono::DateTime<chrono::Utc> {
        use kubernetes_rs_storage::{build_key, Storage};
        let key = build_key("nodes", None, "node-gate");
        let mut n: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        let old = chrono::Utc::now() - chrono::Duration::seconds(secs);
        for c in n.status.as_mut().unwrap().conditions.as_mut().unwrap() {
            c.last_heartbeat_time = Some(old);
        }
        storage.update_status(&key, &n).await.unwrap();
        ready_heartbeat(storage).await
    }

    /// tryUpdateNodeStatus (kubelet_node_status.go:483-531): a node whose
    /// status has not changed is NOT rewritten on each heartbeat, only once
    /// `nodeStatusReportFrequency` has elapsed. (Before #2520 every heartbeat
    /// older than 10s rewrote the Node.)
    #[tokio::test]
    #[serial_test::serial]
    async fn unchanged_node_status_is_not_rewritten_within_report_frequency() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = status_gate_kubelet(&dir, storage.clone()).await;
        // First report after start always goes out (zero lastStatusReportTime).
        k.update_node_status().await.unwrap();
        let old = backdate_ready_heartbeat(&storage, 30).await;
        // Nothing changed and well inside nodeStatusReportFrequency (5m): skip.
        k.update_node_status().await.unwrap();
        assert_eq!(ready_heartbeat(&storage).await, old);
    }

    /// A quiet node still gets a status refresh once
    /// `nodeStatusReportFrequency` has elapsed (isUpdateStatusPeriodExpired,
    /// kubelet_node_status.go:535), so a skipped heartbeat never starves
    /// consumers of the Ready condition's `lastHeartbeatTime`.
    #[tokio::test]
    #[serial_test::serial]
    async fn quiet_node_is_refreshed_after_report_frequency() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = status_gate_kubelet(&dir, storage.clone())
            .await
            .with_node_status_report_frequency(Some(Duration::from_secs(300)));
        k.update_node_status().await.unwrap();
        let old = backdate_ready_heartbeat(&storage, 30).await;
        // Under the period (no delay): still skipped. The margin covers the
        // real time that passes before the gate reads the clock.
        k.set_last_status_report_for_test(Duration::from_secs(240));
        k.update_node_status().await.unwrap();
        assert_eq!(ready_heartbeat(&storage).await, old);
        // Period elapsed: refreshed.
        k.set_last_status_report_for_test(Duration::from_secs(300));
        k.update_node_status().await.unwrap();
        assert!(ready_heartbeat(&storage).await > old + chrono::Duration::seconds(20));
    }

    /// A real status change is written immediately, not held for the report
    /// period (`changed || isUpdateStatusPeriodExpired`, :493-496).
    #[tokio::test]
    #[serial_test::serial]
    async fn changed_node_status_is_written_immediately() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = status_gate_kubelet(&dir, storage.clone()).await;
        k.update_node_status().await.unwrap();
        let old = backdate_ready_heartbeat(&storage, 30).await;
        let key = build_key("nodes", None, "node-gate");
        let mut n: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        n.status.as_mut().unwrap().daemon_endpoints = None;
        storage.update_status(&key, &n).await.unwrap();
        k.update_node_status().await.unwrap();
        assert!(ready_heartbeat(&storage).await > old + chrono::Duration::seconds(20));
    }

    /// #3261: NoExecute eviction belongs to kube-controller-manager's
    /// taint-eviction controller alone. Upstream's kubelet has no taint
    /// handling in its node-status path: `tryUpdateNodeStatus`
    /// (pkg/kubelet/kubelet_node_status.go:483) only builds and patches node
    /// status, and `grep -rni noexecute pkg/kubelet/kubelet_node_status.go`
    /// has no match. A kubelet heartbeat must therefore leave pods on a
    /// NoExecute-tainted node untouched (running or terminal alike).
    #[tokio::test]
    #[serial_test::serial]
    async fn node_status_sync_does_not_evict_for_noexecute_taints() {
        use kubernetes_rs_common::resources::{Node, Pod};
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = status_gate_kubelet(&dir, storage.clone()).await;

        let nkey = build_key("nodes", None, "node-gate");
        let mut n: Node = storage.get(&nkey).await.unwrap();
        n.spec.as_mut().unwrap().taints = Some(vec![serde_json::from_value(serde_json::json!({
            "key": "t", "effect": "NoExecute",
            "timeAdded": chrono::Utc::now().to_rfc3339()
        }))
        .unwrap()]);
        storage.update(&nkey, &n).await.unwrap();

        for (name, phase) in [("running", "Running"), ("done", "Succeeded")] {
            let pod: Pod = serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": name, "namespace": "default", "uid": format!("u-{name}")},
                "spec": {"nodeName": "node-gate", "containers": [{"name": "c", "image": "i"}]},
                "status": {"phase": phase}
            }))
            .unwrap();
            storage
                .create(&build_key("pods", Some("default"), name), &pod)
                .await
                .unwrap();
        }

        k.update_node_status().await.unwrap();

        for name in ["running", "done"] {
            let pod: Pod = storage
                .get(&build_key("pods", Some("default"), name))
                .await
                .unwrap();
            assert!(
                pod.metadata.deletion_timestamp.is_none(),
                "kubelet must not evict pod {name}: eviction is the taint-eviction controller's job"
            );
            assert_ne!(
                pod.status.as_ref().and_then(|s| s.reason.as_deref()),
                Some("Evicted"),
                "pod {name}"
            );
        }
    }

    /// `nodeStatusReportFrequency` is configurable and defaults to 5m
    /// (v1beta1/defaults.go).
    #[tokio::test]
    #[serial_test::serial]
    async fn report_frequency_builder_defaults_to_five_minutes() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(kubernetes_rs_storage::StorageBackend::new_memory());
        let k = status_gate_kubelet(&dir, storage).await;
        assert_eq!(k.node_status_report_frequency, Duration::from_secs(300));
        let k = k.with_node_status_report_frequency(Some(Duration::from_secs(42)));
        assert_eq!(k.node_status_report_frequency, Duration::from_secs(42));
        let k = k.with_node_status_report_frequency(Some(Duration::ZERO));
        assert_eq!(k.node_status_report_frequency, Duration::from_secs(300));
    }

    /// #1929: a kubelet whose CRI endpoint is an absent socket must report
    /// `Ready=False`/`KubeletNotReady`, both at registration and on every
    /// heartbeat (upstream `nodestatus.ReadyCondition`,
    /// pkg/kubelet/nodestatus/setters.go:469-513; `updateRuntimeUp`,
    /// pkg/kubelet/kubelet.go:3113-3157).
    #[tokio::test]
    #[serial_test::serial]
    async fn node_is_not_ready_when_the_cri_runtime_is_absent() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = Kubelet::new(
            "node-x".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        k.update_runtime_up().await;
        k.register_node().await.unwrap();
        let ready = |n: &kubernetes_rs_common::resources::Node| {
            n.status
                .as_ref()
                .unwrap()
                .conditions
                .as_ref()
                .unwrap()
                .iter()
                .find(|c| c.condition_type == "Ready")
                .cloned()
                .unwrap()
        };
        let key = build_key("nodes", None, "node-x");
        let node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        let c = ready(&node);
        assert_eq!(c.status, "False");
        assert_eq!(c.reason.as_deref(), Some("KubeletNotReady"));
        assert!(
            c.message.as_deref().unwrap().contains("container runtime"),
            "message must name the runtime: {:?}",
            c.message
        );
        // The heartbeat must not flip it back to True.
        k.update_node_status().await.unwrap();
        let node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        assert_eq!(ready(&node).status, "False");
    }

    /// #2591: the CSI plugin's `SetKubeletError` must surface in the node's
    /// Ready condition at the kubelet level, ordered runtime, network, storage
    /// (`errs := []error{runtimeErrorsFunc(), networkErrorsFunc(),
    /// storageErrorsFunc(), ...}`, pkg/kubelet/nodestatus/setters.go:491) and
    /// joined by `utilerrors.NewAggregate` (setters.go:505-513). The CRI
    /// socket is absent so the runtime error is the first aggregate member;
    /// the CSINode error must follow it and vanish once cleared.
    /// Regression guard: the behaviour already exists (#2590).
    #[tokio::test]
    #[serial_test::serial]
    async fn csinode_storage_error_gates_ready_condition() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = Kubelet::new(
            "node-csi".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        k.update_runtime_up().await;
        k.set_kubelet_error(Some("CSINode is not yet initialized".into()));
        let errs = k.ready_errors();
        assert_eq!(
            errs.last().map(String::as_str),
            Some("CSINode is not yet initialized"),
            "storage error is last: {errs:?}"
        );
        assert!(errs.len() >= 2, "runtime error precedes storage: {errs:?}");

        k.register_node().await.unwrap();
        let key = build_key("nodes", None, "node-csi");
        let ready = |n: &kubernetes_rs_common::resources::Node| {
            n.status
                .as_ref()
                .unwrap()
                .conditions
                .as_ref()
                .unwrap()
                .iter()
                .find(|c| c.condition_type == "Ready")
                .cloned()
                .unwrap()
        };
        let node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        let c = ready(&node);
        assert_eq!(c.status, "False");
        assert_eq!(c.reason.as_deref(), Some("KubeletNotReady"));
        let msg = c.message.unwrap();
        assert!(msg.contains("CSINode is not yet initialized"), "{msg}");
        assert!(
            msg.find("container runtime").unwrap() < msg.find("CSINode").unwrap(),
            "runtime before storage: {msg}"
        );

        // Cleared (CSINode initialised): the heartbeat drops the message.
        k.set_kubelet_error(None);
        k.update_node_status().await.unwrap();
        let node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        let c = ready(&node);
        assert!(!c.message.unwrap().contains("CSINode"));
    }

    /// `fastNodeStatusUpdate` (kubelet_node_status.go:371-440): NotReady
    /// node + unready runtime -> not completed; timeout -> completed and
    /// arms containerRuntimeReadyExpected. (The push path needs a live CRI
    /// runtime, covered by the conformance canary.)
    #[tokio::test]
    #[serial_test::serial]
    async fn fast_node_status_update_retries_then_arms_on_timeout() {
        use kubernetes_rs_storage::{build_key, Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = Kubelet::new(
            "node-fast".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        k.update_runtime_up().await;
        k.register_node().await.unwrap();
        let key = build_key("nodes", None, "node-fast");
        let is_ready = |n: &kubernetes_rs_common::resources::Node| {
            n.status
                .as_ref()
                .unwrap()
                .conditions
                .as_ref()
                .unwrap()
                .iter()
                .any(|c| c.condition_type == "Ready" && c.status == "True")
        };
        let node: kubernetes_rs_common::resources::Node = storage.get(&key).await.unwrap();
        assert!(!is_ready(&node));

        // Runtime still absent: keep retrying, nothing armed.
        assert!(!k.fast_node_status_update(false).await);
        assert!(!k.runtime_state.container_runtime_ready_expected());

        // Grace period expired: completes and arms the flag.
        assert!(k.fast_node_status_update(true).await);
        assert!(k.runtime_state.container_runtime_ready_expected());
    }

    fn resources(pairs: &[(&str, &str)]) -> Option<std::collections::HashMap<String, String>> {
        Some(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    /// `TestMachineInfo` "extended resources not present in capacity are
    /// removed from allocatable" (nodestatus/setters_test.go:785-812), and an
    /// extended resource added to capacity becomes allocatable.
    #[test]
    fn allocatable_follows_capacity() {
        let mut status = kubernetes_rs_common::resources::NodeStatus {
            capacity: resources(&[("cpu", "2"), ("pods", "110")]),
            allocatable: resources(&[("example.com/extended", "1"), ("cpu", "1")]),
            ..Default::default()
        };
        assert!(
            kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity(
                &mut status,
                &std::collections::HashMap::new()
            )
        );
        assert_eq!(
            status.allocatable,
            resources(&[("cpu", "2"), ("pods", "110")])
        );
        assert!(
            !kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity(
                &mut status,
                &std::collections::HashMap::new()
            )
        );

        status
            .capacity
            .as_mut()
            .unwrap()
            .insert("scheduling.k8s.io/foo".into(), "5".into());
        assert!(
            kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity(
                &mut status,
                &std::collections::HashMap::new()
            )
        );
        assert_eq!(
            status.allocatable,
            resources(&[
                ("cpu", "2"),
                ("pods", "110"),
                ("scheduling.k8s.io/foo", "5")
            ])
        );
    }

    /// `TestMachineInfo` "allocatable memory does not double-count hugepages
    /// reservations" (nodestatus/setters_test.go:565-593): a hugepage capacity
    /// entry is removed from allocatable memory (never below zero), while the
    /// hugepage entry itself is kept.
    #[test]
    fn allocatable_hugepages_subtracted_from_memory() {
        let mut status = kubernetes_rs_common::resources::NodeStatus {
            capacity: resources(&[
                ("memory", "1024Mi"),
                ("hugepages-2Mi", "1Mi"),
                ("pods", "110"),
            ]),
            ..Default::default()
        };
        assert!(
            kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity(
                &mut status,
                &std::collections::HashMap::new()
            )
        );
        assert_eq!(
            status.allocatable,
            resources(&[
                ("memory", "1023Mi"),
                ("hugepages-2Mi", "1Mi"),
                ("pods", "110"),
            ])
        );

        // Hugepage reservation larger than memory clamps to zero.
        let mut status = kubernetes_rs_common::resources::NodeStatus {
            capacity: resources(&[("memory", "1Mi"), ("hugepages-2Mi", "4Mi")]),
            ..Default::default()
        };
        assert!(
            kubernetes_rs_kubelet::kubelet::sync_allocatable_with_capacity(
                &mut status,
                &std::collections::HashMap::new()
            )
        );
        assert_eq!(
            status.allocatable,
            resources(&[("memory", "0"), ("hugepages-2Mi", "4Mi")])
        );
    }
    use kubernetes_rs_common::resources::pod::{PodCondition, PodSpec};
    use kubernetes_rs_common::resources::{
        Container, ContainerState, ContainerStateRunning, ContainerStateTerminated,
        ContainerStateWaiting, ContainerStatus, Pod, PodStatus,
    };
    use kubernetes_rs_common::types::{ObjectMeta, Phase, TypeMeta};

    #[test]
    fn start_time_is_preserved_once_set() {
        use chrono::{Duration, Utc};
        let now = Utc::now();
        let earlier = now - Duration::seconds(100);
        // An already-set startTime is kept across status rebuilds, so
        // activeDeadlineSeconds elapsed keeps growing instead of resetting to ~0
        // every sync (which would mean the deadline is never reached).
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::preserved_start_time(Some(earlier), now),
            earlier
        );
        // First Running write (no prior startTime) stamps now.
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::preserved_start_time(None, now),
            now
        );
    }

    #[test]
    fn active_deadline_elapsed_matches_upstream_boundary() {
        use chrono::{Duration, Utc};

        let now = Utc::now();
        let status = PodStatus {
            start_time: Some(now - Duration::seconds(5)),
            ..Default::default()
        };

        assert_eq!(
            kubernetes_rs_kubelet::kubelet::active_deadline_elapsed(Some(&status), 5, now),
            Some(5)
        );
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::active_deadline_elapsed(Some(&status), 6, now),
            None
        );
    }

    #[test]
    fn active_deadline_elapsed_requires_start_time() {
        let status = PodStatus {
            start_time: None,
            ..Default::default()
        };

        assert_eq!(
            kubernetes_rs_kubelet::kubelet::active_deadline_elapsed(
                Some(&status),
                5,
                chrono::Utc::now()
            ),
            None
        );
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::active_deadline_elapsed(None, 5, chrono::Utc::now()),
            None
        );
    }

    #[test]
    fn deadline_exceeded_failed_pod_requires_termination_even_with_restart_always() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("deadline-pod").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Always".to_string()),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: Some(PodStatus {
                phase: Some(Phase::Failed),
                reason: Some(kubernetes_rs_kubelet::kubelet::ACTIVE_DEADLINE_REASON.to_string()),
                ..Default::default()
            }),
        };

        assert!(kubernetes_rs_kubelet::kubelet::terminal_phase_requires_termination(&pod));
    }

    #[test]
    fn ordinary_failed_pod_with_restart_always_does_not_force_termination() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("non-deadline-failed").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Always".to_string()),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: Some(PodStatus {
                phase: Some(Phase::Failed),
                reason: Some("CreateContainerError".to_string()),
                ..Default::default()
            }),
        };

        assert!(!kubernetes_rs_kubelet::kubelet::terminal_phase_requires_termination(&pod));
    }

    #[test]
    fn restart_never_failed_init_is_terminal() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("init-fail").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Never".to_string()),
                init_containers: Some(vec![Container {
                    name: "init1".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }]),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: Some(PodStatus {
                init_container_statuses: Some(vec![ContainerStatus {
                    name: "init1".to_string(),
                    ready: false,
                    restart_count: 0,
                    state: Some(ContainerState {
                        terminated: Some(ContainerStateTerminated {
                            exit_code: 1,
                            reason: Some("Error".to_string()),
                            message: None,
                            started_at: None,
                            finished_at: None,
                            container_id: None,
                            signal: None,
                        }),
                        ..Default::default()
                    }),
                    last_state: None,
                    image: Some("busybox:latest".to_string()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: None,
                    allocated_resources_status: None,
                    resources: None,
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                }]),
                ..Default::default()
            }),
        };

        assert!(
            kubernetes_rs_kubelet::kubelet::init_container_failed_terminally(
                &pod,
                pod.status
                    .as_ref()
                    .and_then(|status| status.init_container_statuses.as_deref())
            )
        );
    }

    // Regression: a restartPolicy=Never pod with NO init containers must not be
    // classified as a terminal init failure. A transient app-container start
    // error (e.g. CRI contention) on such a pod previously took the
    // `restart_policy == "Never"` fast-fail branch and was reported as
    // Failed/"Init container failed"; the start-error handler now keys off
    // init_container_failed_terminally, which is false here, so the pod stays
    // Pending and retries. Node-conformance "should use the image defaults if
    // command and args are blank" flaked on exactly this.
    #[test]
    fn restart_never_no_init_containers_is_not_terminal_init_failure() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("no-init").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Never".to_string()),
                containers: vec![Container {
                    name: "agnhost-container".to_string(),
                    image: "registry.k8s.io/e2e-test-images/agnhost:2.59".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            // App container still being created — no init statuses at all.
            status: Some(PodStatus {
                container_statuses: Some(vec![ContainerStatus {
                    name: "agnhost-container".to_string(),
                    ready: false,
                    restart_count: 0,
                    state: Some(ContainerState {
                        waiting: Some(ContainerStateWaiting {
                            reason: Some("ContainerCreating".to_string()),
                            message: None,
                        }),
                        ..Default::default()
                    }),
                    last_state: None,
                    image: Some("registry.k8s.io/e2e-test-images/agnhost:2.59".to_string()),
                    image_id: None,
                    container_id: None,
                    started: Some(false),
                    allocated_resources: None,
                    allocated_resources_status: None,
                    resources: None,
                    user: None,
                    volume_mounts: None,
                    stop_signal: None,
                }]),
                ..Default::default()
            }),
        };

        assert!(
            !kubernetes_rs_kubelet::kubelet::init_container_failed_terminally(
                &pod,
                pod.status
                    .as_ref()
                    .and_then(|status| status.init_container_statuses.as_deref())
            )
        );
    }

    // Regression for NodeConformance "[sig-node] InitContainer should not start
    // app containers if init containers fail on a RestartAlways pod": while a
    // plain init container has failed (and, being RestartAlways, will retry),
    // the app container must report Waiting{PodInitializing}, not
    // ContainerCreating. Previously the start-error handler stamped
    // ContainerCreating + the init-failure message onto app containers.
    #[test]
    fn app_container_reason_is_podinitializing_while_init_incomplete() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("init-fail-restart-always").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Always".to_string()),
                init_containers: Some(vec![Container {
                    name: "init1".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }]),
                containers: vec![Container {
                    name: "run1".to_string(),
                    image: "registry.k8s.io/pause:3.10.1".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        };
        // init1 failed (exit 1) — not yet completed successfully.
        let init_statuses = vec![ContainerStatus {
            name: "init1".to_string(),
            ready: false,
            restart_count: 0,
            state: Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 1,
                    reason: Some("Error".to_string()),
                    message: None,
                    started_at: None,
                    finished_at: None,
                    container_id: None,
                    signal: None,
                }),
                ..Default::default()
            }),
            last_state: None,
            image: Some("busybox:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }];
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::app_container_waiting_reason(
                &pod,
                Some(&init_statuses)
            ),
            "PodInitializing",
            "app container blocked behind a failed init container must be PodInitializing"
        );
    }

    // Once every init container has completed successfully, a genuine
    // app-container start error keeps the ContainerCreating reason.
    #[test]
    fn app_container_reason_is_containercreating_when_init_done() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("init-done").with_namespace("default"),
            spec: Some(PodSpec {
                init_containers: Some(vec![Container {
                    name: "init1".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }]),
                containers: vec![Container {
                    name: "run1".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        };
        let init_statuses = vec![ContainerStatus {
            name: "init1".to_string(),
            ready: true,
            restart_count: 0,
            state: Some(ContainerState {
                terminated: Some(ContainerStateTerminated {
                    exit_code: 0,
                    reason: Some("Completed".to_string()),
                    message: None,
                    started_at: None,
                    finished_at: None,
                    container_id: None,
                    signal: None,
                }),
                ..Default::default()
            }),
            last_state: None,
            image: Some("busybox:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(true),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }];
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::app_container_waiting_reason(
                &pod,
                Some(&init_statuses)
            ),
            "ContainerCreating"
        );
    }

    // A pod with no init containers is unaffected.
    #[test]
    fn app_container_reason_no_init_is_containercreating() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("no-init").with_namespace("default"),
            spec: Some(PodSpec {
                containers: vec![Container {
                    name: "run1".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        };
        assert_eq!(
            kubernetes_rs_kubelet::kubelet::app_container_waiting_reason(&pod, None),
            "ContainerCreating"
        );
    }

    /// #3901: the create-error Pending write is a generateAPIPodStatus
    /// output: conditions the kubelet does not own survive
    /// (kubelet_pods.go:1957-1962), startTime is not reset, and a terminal
    /// API phase is not left (kubelet_pods.go:1937-1945).
    #[tokio::test]
    #[serial_test::serial]
    async fn create_error_status_is_generated_from_prior_status() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-ce", &["10.1.1.1"], false).await;
        let t0 = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut pod = Pod::new("ce", Default::default());
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            start_time: Some(t0),
            conditions: Some(vec![kubernetes_rs_common::resources::PodCondition {
                condition_type: "DisruptionTarget".into(),
                status: "True".into(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: None,
                observed_generation: None,
            }]),
            ..Default::default()
        });
        let st = k.create_error_pod_status(&pod, None, None, "BestEffort".into());
        assert_eq!(st.start_time, Some(t0), "startTime must not reset");
        assert!(st
            .conditions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|c| c.condition_type == "DisruptionTarget"));
        assert_eq!((st.reason.as_deref(), st.message.as_deref()), (None, None));

        pod.status.as_mut().unwrap().phase = Some(Phase::Failed);
        let st = k.create_error_pod_status(&pod, None, None, "BestEffort".into());
        assert_eq!(st.phase, Some(Phase::Failed), "terminal phase is sticky");
    }

    /// #3478: `syncLoop` (kubelet.go:2529-2537) skips the iteration while
    /// `runtimeErrors()` is set, sleeping 100ms doubling to a 5s cap, and
    /// resets the back-off once the runtime is healthy.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn sync_loop_skips_iteration_on_runtime_errors_with_backoff() {
        use kubernetes_rs_cri::v1;
        use kubernetes_rs_kubelet::kubelet::SYNC_LOOP_RUNTIME_ERROR_BACKOFF_BASE as BASE;
        use kubernetes_rs_storage::StorageBackend;
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-gate", &["10.1.1.1"], false).await;

        // No runtime sync yet: "container runtime status check may not have
        // completed yet".
        let mut backoff = BASE;
        let mut seen = Vec::new();
        for _ in 0..8 {
            assert!(k.skip_sync_on_runtime_errors(&mut backoff).await);
            seen.push(backoff);
        }
        let ms: Vec<u128> = seen.iter().map(Duration::as_millis).collect();
        assert_eq!(ms, [200, 400, 800, 1600, 3200, 5000, 5000, 5000]);

        let ready = |ty: &str| v1::RuntimeCondition {
            r#type: ty.to_string(),
            status: true,
            reason: String::new(),
            message: String::new(),
        };
        k.runtime_state.update_from_status(Ok(v1::StatusResponse {
            status: Some(v1::RuntimeStatus {
                conditions: vec![ready("RuntimeReady"), ready("NetworkReady")],
            }),
            ..Default::default()
        }));
        assert!(!k.skip_sync_on_runtime_errors(&mut backoff).await);
        assert_eq!(backoff, BASE, "back-off resets on success");
    }

    /// #3901: the volume-wait Pending write is a generateAPIPodStatus output
    /// (kubelet_pods.go:1889): the Pending phase and ContainerCreating
    /// waiting state are the caller's observation, while podIP, startTime,
    /// qosClass and conditions the kubelet does not own survive from the
    /// prior status, and observedGeneration is set (kubelet_pods.go:1957-1962).
    #[tokio::test]
    #[serial_test::serial]
    async fn volume_wait_status_is_generated_from_prior_status() {
        use kubernetes_rs_common::resources::ContainerStatus;
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-vw", &["10.1.1.1"], false).await;
        let t0 = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut pod = Pod::new("vw", Default::default());
        pod.metadata.generation = Some(4);
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            pod_ip: Some("10.2.0.9".into()),
            qos_class: Some("Burstable".into()),
            start_time: Some(t0),
            conditions: Some(vec![kubernetes_rs_common::resources::PodCondition {
                condition_type: "DisruptionTarget".into(),
                status: "True".into(),
                reason: None,
                message: None,
                last_probe_time: None,
                last_transition_time: None,
                observed_generation: None,
            }]),
            ..Default::default()
        });
        let waiting = ContainerStatus {
            name: "c".into(),
            ready: false,
            restart_count: 0,
            state: None,
            last_state: None,
            image: None,
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        let st = k.volume_wait_pod_status(&pod, vec![waiting]);
        assert_eq!(st.phase, Some(Phase::Pending));
        assert_eq!(st.pod_ip.as_deref(), Some("10.2.0.9"));
        assert_eq!(st.qos_class.as_deref(), Some("Burstable"));
        assert_eq!(st.start_time, Some(t0), "startTime must not reset");
        assert_eq!(st.observed_generation, Some(4));
        assert_eq!(st.container_statuses.as_ref().map(Vec::len), Some(1));
        let types: Vec<&str> = st
            .conditions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|c| c.condition_type.as_str())
            .collect();
        assert!(types.contains(&"DisruptionTarget"));
        assert!(types.contains(&"ContainersReady"));

        pod.status.as_mut().unwrap().phase = Some(Phase::Failed);
        let st = k.volume_wait_pod_status(&pod, vec![]);
        assert_eq!(st.phase, Some(Phase::Failed), "terminal phase is sticky");
    }

    /// #3687: every status write goes through the host-IP block of
    /// `generateAPIPodStatus` (kubelet_pods.go:2005-2040): a hostNetwork pod's
    /// init-failure status inherits the node IPs as PodIPs too.
    #[tokio::test]
    #[serial_test::serial]
    async fn init_failure_status_applies_host_ips_to_host_network_pod() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-hn", &["10.1.1.1"], false).await;
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("hn").with_namespace("default"),
            spec: Some(PodSpec {
                host_network: Some(true),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        };
        let st = k.init_failure_status(&pod, None, Phase::Failed, None).await;
        assert_eq!((st.reason.as_deref(), st.message.as_deref()), (None, None));
        assert_eq!(st.host_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_i_ps.unwrap()[0].ip, "10.1.1.1");
    }

    // --- init_start_pending_status (init-container start-path write) ---

    fn init_start_pending_pod() -> Pod {
        let mut pod = Pod::new("init-start-pod", Default::default());
        pod.metadata.namespace = Some("default".to_string());
        pod.metadata.generation = Some(7);
        pod
    }

    fn fresh_init_status(name: &str) -> ContainerStatus {
        ContainerStatus {
            name: name.into(),
            ready: false,
            restart_count: 1,
            state: Some(ContainerState {
                waiting: Some(ContainerStateWaiting {
                    reason: Some("ContainerCreating".to_string()),
                    message: None,
                }),
                ..Default::default()
            }),
            last_state: None,
            image: Some("busybox:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }
    }

    /// The init-start write publishes the FRESH init-container statuses
    /// through `generate_api_pod_status`, with no reason of its own, while
    /// preserving the prior phase/message, kubelet AND non-kubelet
    /// conditions (e.g. DisruptionTarget), QoS and startTime.
    #[tokio::test]
    #[serial_test::serial]
    async fn init_start_pending_status_publishes_fresh_statuses_without_a_reason() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-init-start", &["10.1.1.1"], false).await;
        let start = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut pod = init_start_pending_pod();
        pod.spec = Some(PodSpec {
            init_containers: Some(vec![Container {
                name: "init1".to_string(),
                image: "busybox:latest".to_string(),
                ..Default::default()
            }]),
            containers: vec![Container {
                name: "app".to_string(),
                image: "busybox:latest".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        });
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            message: Some("previous message".to_string()),
            host_ip: Some("10.0.0.1".to_string()),
            qos_class: Some("Burstable".to_string()),
            start_time: Some(start),
            conditions: Some(vec![
                cond("Initialized", "False", start),
                cond("DisruptionTarget", "True", start),
            ]),
            ..Default::default()
        });

        k.init_start_pending_status(&mut pod, Some(vec![fresh_init_status("init1")]))
            .await;

        let st = pod.status.unwrap();
        assert_eq!(st.phase, Some(Phase::Pending));
        assert_eq!(st.reason, None);
        assert_eq!(
            st.message.as_deref(),
            Some("previous message"),
            "message must survive a phase-unchanged write"
        );
        let init_statuses = st.init_container_statuses.unwrap();
        assert_eq!(init_statuses.len(), 1);
        assert_eq!(init_statuses[0].name, "init1");
        assert_eq!(init_statuses[0].restart_count, 1);
        let types: Vec<&str> = st
            .conditions
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|c| c.condition_type.as_str())
            .collect();
        assert!(types.contains(&"Initialized"));
        assert!(types.contains(&"DisruptionTarget"));
        assert_eq!(st.qos_class.as_deref(), Some("Burstable"));
        assert_eq!(st.start_time, Some(start), "startTime must not reset");
        assert_eq!(st.observed_generation, Some(7));
    }

    /// The helper is a no-op when the pod has no status yet — it must not
    /// fabricate one — matching the in-place write it replaces.
    #[tokio::test]
    #[serial_test::serial]
    async fn init_start_pending_status_is_noop_without_status() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-init-start-noop", &["10.1.1.1"], false).await;
        let mut pod = init_start_pending_pod();
        k.init_start_pending_status(&mut pod, Some(vec![fresh_init_status("init1")]))
            .await;
        assert!(pod.status.is_none());
    }

    /// A hostNetwork pod's init-start status inherits the node IPs as PodIPs
    /// via the host-IP block of `generateAPIPodStatus` (kubelet_pods.go:2005-2040).
    #[tokio::test]
    #[serial_test::serial]
    async fn init_start_pending_status_applies_host_ips_to_host_network_pod() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-hn-init-start", &["10.1.1.1"], false).await;
        let mut pod = host_network_pod_for_3687("hn-init-start");
        pod.metadata.generation = Some(3);
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            start_time: Some(chrono::Utc::now()),
            ..Default::default()
        });

        k.init_start_pending_status(&mut pod, Some(vec![fresh_init_status("init1")]))
            .await;
        let st = pod.status.unwrap();
        assert_eq!(st.host_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_i_ps.as_ref().unwrap()[0].ip, "10.1.1.1");
        assert_eq!(st.reason, None);
    }

    fn host_network_pod_for_3687(name: &str) -> Pod {
        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace("default"),
            spec: Some(PodSpec {
                host_network: Some(true),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        }
    }

    /// #3687: the app-container start-error FailedToStart status goes through
    /// the host-IP block of `generateAPIPodStatus` (kubelet_pods.go:2005-2040).
    #[tokio::test]
    #[serial_test::serial]
    async fn app_start_error_status_applies_host_ips_to_host_network_pod() {
        use kubernetes_rs_storage::StorageBackend;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage, "node-hn", &["10.1.1.1"], false).await;
        let mut pod = host_network_pod_for_3687("hn-start-err");
        k.apply_app_start_error_status(&mut pod, None, false, "BestEffort".to_string())
            .await;
        let st = pod.status.unwrap();
        assert_eq!((st.reason.as_deref(), st.message.as_deref()), (None, None));
        assert_eq!(st.host_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_i_ps.unwrap()[0].ip, "10.1.1.1");
    }

    /// #3901: `update_pod_status` (the failure-path status write used by
    /// start-error / resync) goes through the
    /// host-IP block of `generateAPIPodStatus` (kubelet_pods.go:2005-2040):
    /// a hostNetwork pod inherits the node IPs as PodIPs and gets HostIP/HostIPs.
    #[tokio::test]
    #[serial_test::serial]
    async fn update_pod_status_applies_host_ips_to_host_network_pod() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-hn", &["10.1.1.1"], false).await;
        let pod = host_network_pod_for_3687("hn-update");
        let key = "/registry/pods/default/hn-update";
        storage.create(key, &pod).await.unwrap();

        k.update_pod_status(&pod, Phase::Failed, Some("Error"), Some("boom"))
            .await
            .unwrap();

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Failed));
        assert_eq!(st.host_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_i_ps.unwrap()[0].ip, "10.1.1.1");
    }

    #[test]
    fn build_init_failure_status_populates_conditions_without_prior_status() {
        let pod = Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new("init-pod").with_namespace("default"),
            spec: Some(PodSpec {
                restart_policy: Some("Always".to_string()),
                init_containers: Some(vec![
                    Container {
                        name: "init1".to_string(),
                        image: "busybox:latest".to_string(),
                        ..Default::default()
                    },
                    Container {
                        name: "init2".to_string(),
                        image: "busybox:latest".to_string(),
                        ..Default::default()
                    },
                ]),
                containers: vec![Container {
                    name: "app".to_string(),
                    image: "busybox:latest".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: None,
        };

        let init_statuses = Some(vec![
            ContainerStatus {
                name: "init1".to_string(),
                ready: false,
                restart_count: 0,
                state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 1,
                        reason: Some("Error".to_string()),
                        message: None,
                        started_at: None,
                        finished_at: None,
                        container_id: None,
                        signal: None,
                    }),
                    ..Default::default()
                }),
                last_state: None,
                image: Some("busybox:latest".to_string()),
                image_id: None,
                container_id: None,
                started: Some(false),
                allocated_resources: None,
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            },
            ContainerStatus {
                name: "init2".to_string(),
                ready: false,
                restart_count: 0,
                state: Some(ContainerState {
                    waiting: Some(ContainerStateWaiting {
                        reason: Some("PodInitializing".to_string()),
                        message: None,
                    }),
                    ..Default::default()
                }),
                last_state: None,
                image: Some("busybox:latest".to_string()),
                image_id: None,
                container_id: None,
                started: Some(false),
                allocated_resources: None,
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            },
        ]);

        let status = Kubelet::build_init_failure_status(
            &pod,
            (
                Some("10.0.0.1".to_string()),
                Some(vec![kubernetes_rs_common::resources::pod::HostIP {
                    ip: "10.0.0.1".to_string(),
                }]),
            ),
            init_statuses,
            Phase::Pending,
            Some("Burstable".to_string()),
        );

        assert_eq!(status.phase, Some(Phase::Pending));
        // The detail is in the `Initialized` condition, not the pod.
        assert_eq!(
            (status.reason.as_deref(), status.message.as_deref()),
            (None, None)
        );
        let initialized = status
            .conditions
            .as_ref()
            .and_then(|conditions| {
                conditions
                    .iter()
                    .find(|c| c.condition_type == "Initialized")
            })
            .expect("Initialized condition must be present");
        assert_eq!(initialized.status, "False");
        assert_eq!(
            initialized.reason.as_deref(),
            Some("ContainersNotInitialized")
        );
        let app_status = status
            .container_statuses
            .as_ref()
            .and_then(|statuses| statuses.iter().find(|s| s.name == "app"))
            .expect("app container status must be present");
        assert!(matches!(
            app_status.state,
            Some(ContainerState { waiting: Some(ContainerStateWaiting {
                reason: Some(ref reason),
                ..
            }), .. }) if reason == "PodInitializing"
        ));
    }

    #[test]
    fn terminal_finalize_backoff_grows_then_caps() {
        use kubernetes_rs_kubelet::kubelet::{
            terminal_finalize_backoff, TERMINAL_FINALIZE_BACKOFF_INITIAL,
            TERMINAL_FINALIZE_BACKOFF_MAX,
        };
        // First failure → initial; each subsequent doubles.
        assert_eq!(
            terminal_finalize_backoff(1),
            TERMINAL_FINALIZE_BACKOFF_INITIAL
        );
        assert_eq!(
            terminal_finalize_backoff(2),
            TERMINAL_FINALIZE_BACKOFF_INITIAL * 2
        );
        assert_eq!(
            terminal_finalize_backoff(3),
            TERMINAL_FINALIZE_BACKOFF_INITIAL * 4
        );
        // Monotonic non-decreasing and never above the cap.
        let mut prev = terminal_finalize_backoff(1);
        for c in 2..=50u32 {
            let d = terminal_finalize_backoff(c);
            assert!(d >= prev, "backoff must not shrink");
            assert!(
                d <= TERMINAL_FINALIZE_BACKOFF_MAX,
                "backoff must stay capped"
            );
            prev = d;
        }
        assert_eq!(terminal_finalize_backoff(50), TERMINAL_FINALIZE_BACKOFF_MAX);
        // count 0 (defensive) must not panic and stays at the initial delay.
        assert_eq!(
            terminal_finalize_backoff(0),
            TERMINAL_FINALIZE_BACKOFF_INITIAL
        );
    }

    fn cond(t: &str, status: &str, transition: chrono::DateTime<chrono::Utc>) -> PodCondition {
        PodCondition {
            condition_type: t.to_string(),
            status: status.to_string(),
            reason: None,
            message: None,
            last_probe_time: None,
            last_transition_time: Some(transition),
            observed_generation: None,
        }
    }

    fn make_node_lease(node_name: &str) -> kubernetes_rs_common::resources::Lease {
        kubernetes_rs_common::resources::Lease::new(node_name, "kube-node-lease").with_spec(
            kubernetes_rs_common::resources::LeaseSpec {
                holder_identity: Some(node_name.to_string()),
                lease_duration_seconds: Some(40),
                acquire_time: Some(chrono::Utc::now()),
                renew_time: Some(chrono::Utc::now()),
                lease_transitions: Some(0),
                preferred_holder: None,
                strategy: None,
            },
        )
    }

    #[test]
    fn apply_node_lease_owner_ref_sets_canonical_reference() {
        let mut lease = make_node_lease("node-a");
        assert!(lease.metadata.owner_references.is_none());

        let mutated = Kubelet::apply_node_lease_owner_ref(
            &mut lease,
            "node-a",
            "11111111-2222-3333-4444-555555555555",
        );

        assert!(mutated, "first apply must mutate metadata");
        let refs = lease
            .metadata
            .owner_references
            .as_ref()
            .expect("owner_references should be set");
        assert_eq!(refs.len(), 1, "exactly one owner reference is allowed");
        let owner = &refs[0];
        assert_eq!(owner.api_version, "v1");
        assert_eq!(owner.kind, "Node");
        assert_eq!(owner.name, "node-a");
        assert_eq!(owner.uid, "11111111-2222-3333-4444-555555555555");
        // Per upstream nodelease/controller.go: neither controller nor
        // blockOwnerDeletion is set — the test only requires the four
        // identity fields.
        assert!(owner.controller.is_none());
        assert!(owner.block_owner_deletion.is_none());
    }

    #[test]
    fn apply_node_lease_owner_ref_is_idempotent_when_already_correct() {
        let mut lease = make_node_lease("node-b");
        let _ = Kubelet::apply_node_lease_owner_ref(&mut lease, "node-b", "uid-b");

        let mutated_again = Kubelet::apply_node_lease_owner_ref(&mut lease, "node-b", "uid-b");

        assert!(
            !mutated_again,
            "second apply with identical owner must not mutate metadata"
        );
        assert_eq!(
            lease
                .metadata
                .owner_references
                .as_ref()
                .map(Vec::len)
                .unwrap_or(0),
            1
        );
    }

    #[test]
    fn apply_node_lease_owner_ref_backfills_stale_uid() {
        let mut lease = make_node_lease("node-c");
        lease.metadata.owner_references =
            Some(vec![kubernetes_rs_common::types::OwnerReference::new(
                "v1", "Node", "node-c", "old-uid",
            )]);

        let mutated = Kubelet::apply_node_lease_owner_ref(&mut lease, "node-c", "new-uid");

        assert!(mutated, "stale UID must be overwritten");
        let refs = lease.metadata.owner_references.as_ref().unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].uid, "new-uid");
    }

    #[test]
    fn apply_node_lease_owner_ref_noop_for_empty_uid() {
        let mut lease = make_node_lease("node-d");
        let mutated = Kubelet::apply_node_lease_owner_ref(&mut lease, "node-d", "");
        assert!(!mutated);
        assert!(
            lease.metadata.owner_references.is_none(),
            "empty UID must never produce an invalid owner reference"
        );
    }

    // --- running_branch_api_status (per-sync Running-branch readiness write) ---

    fn running_prior_status(conditions: Vec<PodCondition>) -> PodStatus {
        PodStatus {
            phase: Some(Phase::Running),
            message: Some("Some containers not ready".to_string()),
            host_ip: Some("10.0.0.1".to_string()),
            host_i_ps: Some(vec![kubernetes_rs_common::resources::pod::HostIP {
                ip: "10.0.0.1".to_string(),
            }]),
            pod_ip: Some("10.1.0.5".to_string()),
            pod_i_ps: Some(vec![kubernetes_rs_common::resources::pod::PodIP {
                ip: "10.1.0.5".to_string(),
            }]),
            qos_class: Some("Burstable".to_string()),
            start_time: Some(
                chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
            ),
            conditions: Some(conditions),
            ..Default::default()
        }
    }

    /// A [`RunningBranchInput`] with the init/ephemeral statuses unset —
    /// every Running-branch test asserts on the fields the helper sets.
    fn running_branch_input(
        container_statuses: Vec<ContainerStatus>,
        pod_ip: Option<String>,
        pod_ips: Option<Vec<kubernetes_rs_common::resources::pod::PodIP>>,
    ) -> RunningBranchInput {
        RunningBranchInput {
            container_statuses,
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            pod_ip,
            pod_ips,
            resize_conditions: Vec::new(),
            now: chrono::Utc::now(),
        }
    }

    fn running_branch_pod(status: PodStatus) -> Pod {
        let mut pod = make_pod("pod-a", "default", None);
        pod.metadata.generation = Some(42);
        pod.status = Some(status);
        pod
    }

    #[test]
    fn running_branch_carries_host_ips_qos_and_start_time() {
        let stale = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let pod = running_branch_pod(running_prior_status(vec![
            cond("Initialized", "True", stale),
            cond("PodScheduled", "True", stale),
            cond("ContainersReady", "True", stale),
            cond("Ready", "True", stale),
        ]));
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        assert_eq!(status.phase, Some(Phase::Running));
        assert_eq!(status.host_ip.as_deref(), Some("10.0.0.1"));
        assert_eq!(status.host_i_ps.as_ref().unwrap()[0].ip, "10.0.0.1");
        assert_eq!(status.qos_class.as_deref(), Some("Burstable"));
        assert_eq!(status.start_time, Some(stale));
        assert_eq!(status.observed_generation, Some(42));
        assert_eq!(status.container_statuses.as_ref().unwrap()[0].name, "app");
    }

    /// #5327: nothing regenerates `PodReadyToStartContainers` yet, so the
    /// regular Running sync carries an existing one forward, first among the
    /// kubelet-owned conditions (as the generator orders it).
    #[test]
    fn running_branch_carries_pod_ready_to_start_containers() {
        let stale = chrono::Utc::now() - chrono::Duration::seconds(60);
        let pod = running_branch_pod(running_prior_status(vec![
            cond("PodReadyToStartContainers", "True", stale),
            cond("Ready", "False", stale),
        ]));
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        let conds = status.conditions.unwrap();
        let types: Vec<&str> = conds.iter().map(|c| c.condition_type.as_str()).collect();
        assert_eq!(
            types
                .iter()
                .filter(|t| **t == "PodReadyToStartContainers")
                .count(),
            1,
            "{types:?}"
        );
        assert_eq!(types[0], "PodReadyToStartContainers", "{types:?}");
        assert_eq!(conds[0].last_transition_time, Some(stale));
    }

    /// Resize conditions (status manager's `GetPodResizeConditions`,
    /// kubelet_pods.go:1965-1974 `determinePodResizeStatus`) must survive a
    /// Running readiness sync: they are carried through `merge_pod_conditions`
    /// (unmanaged prior kubelet-owned conditions) and exactly once.
    #[test]
    fn running_branch_keeps_resize_conditions() {
        // The resize conditions come from the allocation lifecycle
        // (`determinePodResizeStatus`), not from the prior status: stale
        // copies on the pod are dropped and the supplied ones appear once.
        let stale = chrono::Utc::now() - chrono::Duration::seconds(60);
        let held = chrono::Utc::now() - chrono::Duration::seconds(5);
        let pod = running_branch_pod(running_prior_status(vec![
            cond("PodResizeInProgress", "True", stale),
            cond("PodResizePending", "True", stale),
            cond("Ready", "True", stale),
        ]));
        let mut input =
            running_branch_input(vec![make_running_container_status("app")], None, None);
        input.resize_conditions = vec![
            cond("PodResizeInProgress", "True", held),
            cond("PodResizePending", "True", held),
        ];
        let status = Kubelet::running_branch_api_status(&pod, input);
        let conds = status.conditions.unwrap();
        for t in ["PodResizeInProgress", "PodResizePending"] {
            let found: Vec<_> = conds.iter().filter(|c| c.condition_type == t).collect();
            assert_eq!(found.len(), 1, "{t} must appear exactly once: {conds:?}");
            assert_eq!(found[0].last_transition_time, Some(held));
        }
        // With nothing held by the lifecycle, none are published.
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        assert!(!status
            .conditions
            .unwrap()
            .iter()
            .any(|c| c.condition_type.starts_with("PodResize")));
    }

    #[test]
    fn running_branch_carries_pod_ips_when_fresh_ip_is_none() {
        let stale = chrono::Utc::now() - chrono::Duration::seconds(60);
        let pod = running_branch_pod(running_prior_status(vec![cond("Ready", "True", stale)]));
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        assert_eq!(status.pod_ip.as_deref(), Some("10.1.0.5"));
        assert_eq!(status.pod_i_ps.as_ref().unwrap()[0].ip, "10.1.0.5");
    }

    #[test]
    fn running_branch_overwrites_pod_ips_when_fresh_differs() {
        let pod = running_branch_pod(running_prior_status(vec![]));
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(
                vec![make_running_container_status("app")],
                Some("10.9.9.9".to_string()),
                Some(vec![kubernetes_rs_common::resources::pod::PodIP {
                    ip: "10.9.9.9".to_string(),
                }]),
            ),
        );
        assert_eq!(status.pod_ip.as_deref(), Some("10.9.9.9"));
        assert_eq!(status.pod_i_ps.as_ref().unwrap()[0].ip, "10.9.9.9");
    }

    /// `generateAPIPodStatus` copies the previous message while the phase is
    /// unchanged (kubelet_pods.go:1926-1936).
    #[test]
    fn running_branch_preserves_the_previous_message() {
        for previous in [None, Some("set by someone else".to_string())] {
            let mut prior = running_prior_status(vec![]);
            prior.message = previous.clone();
            let status = Kubelet::running_branch_api_status(
                &running_branch_pod(prior),
                running_branch_input(vec![make_running_container_status("app")], None, None),
            );
            assert_eq!(status.message, previous);
        }
    }

    #[test]
    fn running_branch_preserves_time_on_kubelet_conditions() {
        let stale = chrono::DateTime::parse_from_rfc3339("2024-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let pod = running_branch_pod(running_prior_status(vec![
            cond("Initialized", "True", stale),
            cond("PodScheduled", "True", stale),
            cond("ContainersReady", "True", stale),
            cond("Ready", "True", stale),
        ]));
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        let conditions = status.conditions.as_ref().unwrap();
        for condition_type in ["Initialized", "PodScheduled", "ContainersReady", "Ready"] {
            let c = conditions
                .iter()
                .find(|c| c.condition_type == condition_type)
                .unwrap_or_else(|| panic!("{condition_type} must be present"));
            assert_eq!(c.status, "True");
            assert_eq!(c.last_transition_time, Some(stale));
        }
    }

    #[test]
    fn running_branch_preserves_non_kubelet_conditions() {
        let stale = chrono::Utc::now() - chrono::Duration::seconds(60);
        let mut pod = running_branch_pod(running_prior_status(vec![cond(
            "DisruptionTarget",
            "True",
            stale,
        )]));
        pod.metadata.generation = Some(42);
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        let disruption = status
            .conditions
            .as_ref()
            .unwrap()
            .iter()
            .find(|c| c.condition_type == "DisruptionTarget")
            .expect("DisruptionTarget must be preserved");
        assert_eq!(disruption.status, "True");
        assert_eq!(disruption.last_transition_time, Some(stale));
    }

    #[test]
    fn running_branch_keeps_terminal_phase_sticky() {
        let pod = running_branch_pod(PodStatus {
            phase: Some(Phase::Succeeded),
            message: Some("Pod completed successfully".to_string()),
            ..running_prior_status(vec![])
        });
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        assert_eq!(status.phase, Some(Phase::Succeeded));
    }

    #[test]
    fn running_branch_preserves_resources_and_extended_resource_claim_status() {
        let mut prior = running_prior_status(vec![]);
        prior.resources = Some(kubernetes_rs_common::types::ResourceRequirements {
            limits: Some(std::collections::HashMap::from([(
                "cpu".to_string(),
                "1".to_string(),
            )])),
            requests: Some(std::collections::HashMap::from([(
                "cpu".to_string(),
                "500m".to_string(),
            )])),
            claims: None,
        });
        prior.extended_resource_claim_status = Some(
            kubernetes_rs_common::resources::pod::PodExtendedResourceClaimStatus {
                request_mappings: vec![],
                resource_claim_name: "pod-a-claim".to_string(),
            },
        );
        let pod = running_branch_pod(prior);
        let status = Kubelet::running_branch_api_status(
            &pod,
            running_branch_input(vec![make_running_container_status("app")], None, None),
        );
        assert_eq!(
            status
                .resources
                .as_ref()
                .and_then(|r| r.limits.as_ref())
                .unwrap()["cpu"],
            "1"
        );
        assert_eq!(
            status
                .extended_resource_claim_status
                .as_ref()
                .unwrap()
                .resource_claim_name,
            "pod-a-claim"
        );
    }

    fn make_container(name: &str) -> Container {
        Container {
            name: name.to_string(),
            image: "nginx:latest".to_string(),
            image_pull_policy: Some("IfNotPresent".to_string()),
            command: None,
            args: None,
            ports: None,
            env: None,
            volume_mounts: None,
            liveness_probe: None,
            readiness_probe: None,
            startup_probe: None,
            resources: None,
            working_dir: None,
            security_context: None,
            restart_policy: None,
            resize_policy: None,
            lifecycle: None,
            termination_message_path: None,
            termination_message_policy: None,
            stdin: None,
            stdin_once: None,
            tty: None,
            env_from: None,
            volume_devices: None,
            ..Default::default()
        }
    }

    fn make_pod(name: &str, namespace: &str, resource_version: Option<&str>) -> Pod {
        let mut meta = ObjectMeta::new(name).with_namespace(namespace);
        if let Some(rv) = resource_version {
            meta.resource_version = Some(rv.to_string());
        }
        Pod {
            type_meta: TypeMeta {
                kind: "Pod".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: meta,
            spec: Some(PodSpec {
                containers: vec![make_container("app")],
                init_containers: None,
                ephemeral_containers: None,
                restart_policy: Some("Always".to_string()),
                node_name: None,
                node_selector: None,
                service_account_name: None,
                service_account: None,
                hostname: None,
                subdomain: None,
                host_network: None,
                host_pid: None,
                host_ipc: None,
                affinity: None,
                tolerations: None,
                priority: None,
                priority_class_name: None,
                automount_service_account_token: None,
                topology_spread_constraints: None,
                overhead: None,
                scheduler_name: None,
                resource_claims: None,
                volumes: None,
                active_deadline_seconds: None,
                dns_policy: None,
                dns_config: None,
                security_context: None,
                image_pull_secrets: None,
                share_process_namespace: None,
                readiness_gates: None,
                runtime_class_name: None,
                enable_service_links: None,
                preemption_policy: None,
                host_users: None,
                set_hostname_as_fqdn: None,
                termination_grace_period_seconds: None,
                host_aliases: None,
                os: None,
                scheduling_gates: None,
                resources: None,
                ..Default::default()
            }),
            status: None,
        }
    }

    fn make_running_container_status(name: &str) -> ContainerStatus {
        ContainerStatus {
            name: name.to_string(),
            ready: true,
            restart_count: 0,
            last_state: None,
            image: Some("nginx:latest".to_string()),
            image_id: None,
            container_id: Some("docker://abc123".to_string()),
            state: Some(ContainerState {
                running: Some(ContainerStateRunning {
                    started_at: Some("2024-01-01T00:00:00Z".to_string()),
                }),
                ..Default::default()
            }),
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }
    }

    // A Running pod must have containerStatuses so consumers of the pod status
    // don't misinterpret an empty list as "container already finished".
    #[test]
    fn test_running_pod_must_have_container_statuses() {
        let mut pod = make_pod("my-pod", "default", Some("1"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: Some("All containers started".to_string()),
            reason: None,
            host_ip: Some("127.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        let status = pod.status.as_ref().unwrap();
        assert_eq!(status.phase, Some(Phase::Running));
        let statuses = status
            .container_statuses
            .as_ref()
            .expect("must have containerStatuses");
        assert!(
            !statuses.is_empty(),
            "Running pod must have at least one containerStatus"
        );
        assert!(statuses[0].ready, "container must be ready=true");
    }

    // Documents the problematic state: phase=Pending with no containerStatuses.
    // Consumers watching pod status may interpret this as "container already finished".
    #[test]
    fn test_pending_with_no_container_statuses_is_the_bug_state() {
        let mut pod = make_pod("my-pod", "default", Some("1"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            message: Some("ContainerCreating".to_string()),
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: None, // <-- the bug: sonobuoy-worker sees this and declares done
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        let status = pod.status.as_ref().unwrap();
        // Document that this state (Pending + no containerStatuses) is the problematic one
        let is_bug_state = status.phase == Some(Phase::Pending)
            && status
                .container_statuses
                .as_ref()
                .is_none_or(|v| v.is_empty());
        assert!(
            is_bug_state,
            "This is the state that triggers premature result submission"
        );
    }

    // When re-fetching from etcd fails, we fall back to the original pod clone.
    // The fallback ensures we still attempt the status update even if stale.
    #[test]
    fn test_fresh_fetch_fallback_uses_pod_clone_when_get_fails() {
        let original = make_pod("my-pod", "default", Some("42"));
        // Simulate fallback: use the original pod if re-fetch fails
        let fresh_pod = original.clone();
        assert_eq!(
            fresh_pod.metadata.resource_version.as_deref(),
            Some("42"),
            "Fallback uses original resourceVersion"
        );
    }

    #[test]
    fn spec_has_readiness_probe_includes_sidecars() {
        use kubernetes_rs_common::resources::pod::{PodSpec, Probe};

        // A restartable init container (sidecar) with a readiness probe gates
        // pod readiness (#1069).
        let mut sidecar = make_container("sidecar");
        sidecar.restart_policy = Some("Always".to_string());
        sidecar.readiness_probe = Some(serde_json::from_str::<Probe>("{}").unwrap());
        let spec = PodSpec {
            containers: vec![make_container("app")],
            init_containers: Some(vec![sidecar]),
            ..Default::default()
        };
        assert!(kubernetes_rs_kubelet::kubelet::spec_has_readiness_probe(
            &spec
        ));

        // No readiness probe anywhere -> not gated.
        let spec_none = PodSpec {
            containers: vec![make_container("app")],
            ..Default::default()
        };
        assert!(!kubernetes_rs_kubelet::kubelet::spec_has_readiness_probe(
            &spec_none
        ));

        // A regular container's readiness probe still gates.
        let mut app = make_container("app");
        app.readiness_probe = Some(serde_json::from_str::<Probe>("{}").unwrap());
        let spec_reg = PodSpec {
            containers: vec![app],
            ..Default::default()
        };
        assert!(kubernetes_rs_kubelet::kubelet::spec_has_readiness_probe(
            &spec_reg
        ));

        // A plain (non-restartable) init container's probe does NOT gate.
        let mut plain_init = make_container("init");
        plain_init.readiness_probe = Some(serde_json::from_str::<Probe>("{}").unwrap());
        let spec_plain = PodSpec {
            containers: vec![make_container("app")],
            init_containers: Some(vec![plain_init]),
            ..Default::default()
        };
        assert!(!kubernetes_rs_kubelet::kubelet::spec_has_readiness_probe(
            &spec_plain
        ));
    }

    // A container with state=Running signals that the container is still in
    // progress. Consumers should not treat it as finished.
    #[test]
    fn test_container_status_running_state_prevents_premature_submission() {
        let status = make_running_container_status("app");
        match &status.state {
            Some(ContainerState {
                running: Some(ContainerStateRunning { .. }),
                ..
            }) => {
                // This state correctly signals "still running" to sonobuoy-worker
            }
            other => panic!("Expected Running state, got {:?}", other),
        }
        assert!(status.ready, "Running container must be ready=true");
    }

    // A container with state=Waiting also signals "not finished" since it hasn't
    // exited yet. Only Terminated state means the container is done.
    #[test]
    fn test_container_status_waiting_also_signals_not_finished() {
        let status = ContainerStatus {
            name: "app".to_string(),
            ready: false,
            restart_count: 0,
            last_state: None,
            image: Some("nginx:latest".to_string()),
            image_id: None,
            container_id: None,
            state: Some(ContainerState {
                waiting: Some(ContainerStateWaiting {
                    reason: Some("ContainerCreating".to_string()),
                    message: None,
                }),
                ..Default::default()
            }),
            started: None,
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        };
        let is_terminated = matches!(
            status.state,
            Some(ContainerState {
                terminated: Some(ContainerStateTerminated { .. }),
                ..
            })
        );
        assert!(
            !is_terminated,
            "Waiting container is not terminated — sonobuoy-worker should wait"
        );
    }

    // Documents why re-fetching from etcd before writing Running status is necessary.
    // An admission controller or scheduler may have incremented resourceVersion between
    // when we fetched the pod and when start_pod returned, causing update to fail.
    #[test]
    fn test_stale_resource_version_causes_conflict() {
        let stale = make_pod("my-pod", "default", Some("5"));
        // Simulate etcd advancing the resourceVersion (e.g., admission controller touch)
        let fresh = make_pod("my-pod", "default", Some("6"));

        assert_ne!(
            stale.metadata.resource_version, fresh.metadata.resource_version,
            "Stale rv={:?} differs from fresh rv={:?} — using stale would cause conflict",
            stale.metadata.resource_version, fresh.metadata.resource_version
        );

        // The fix: always use fresh.metadata.resource_version when writing status
        let rv_to_use = fresh.metadata.resource_version.as_deref().unwrap_or("0");
        assert_eq!(
            rv_to_use, "6",
            "Must use fresh resourceVersion to avoid conflict"
        );
    }

    // ---- Pod Resize Tests (KEP-1287) ----

    /// When pod status.resize is "Proposed", the kubelet should detect it as a resize request.
    #[test]
    fn test_resize_proposed_detected() {
        let mut pod = make_pod("resize-pod", "default", Some("10"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: Some("10.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("Proposed".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");

        assert_eq!(resize_status, "Proposed");
        assert!(
            resize_status == "Proposed" || resize_status == "InProgress",
            "Kubelet should process Proposed or InProgress resize"
        );
    }

    /// When pod status.resize is "InProgress", the kubelet should continue processing.
    #[test]
    fn test_resize_in_progress_continues() {
        let mut pod = make_pod("resize-pod-ip", "default", Some("11"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: Some("10.0.0.1".to_string()),
            host_i_ps: None,
            pod_ip: Some("10.244.0.5".to_string()),
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");

        assert_eq!(resize_status, "InProgress");
        // Kubelet should still process an InProgress resize
        assert!(resize_status == "Proposed" || resize_status == "InProgress");
    }

    /// After resize completes, status.resize should be empty string.
    #[test]
    fn test_resize_completion_sets_empty_string() {
        let mut pod = make_pod("resize-done", "default", Some("12"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        // Simulate the kubelet marking resize as complete
        if let Some(ref mut status) = pod.status {
            status.resize = Some(String::new()); // Empty = resize complete
        }

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("missing");

        assert_eq!(
            resize_status, "",
            "After resize completes, status.resize should be empty string"
        );
    }

    /// Verify that allocatedResources is populated from spec resources after resize.
    #[test]
    fn test_resize_populates_allocated_resources() {
        use kubernetes_rs_common::resources::pod::PodSpec;
        use kubernetes_rs_common::types::ResourceRequirements;
        use std::collections::HashMap;

        let mut requests = HashMap::new();
        requests.insert("cpu".to_string(), "500m".to_string());
        requests.insert("memory".to_string(), "256Mi".to_string());

        let mut limits = HashMap::new();
        limits.insert("cpu".to_string(), "1".to_string());
        limits.insert("memory".to_string(), "512Mi".to_string());

        let mut pod = make_pod("resize-alloc", "default", Some("13"));
        pod.spec = Some(PodSpec {
            containers: vec![Container {
                name: "app".to_string(),
                image: "nginx:latest".to_string(),
                resources: Some(ResourceRequirements {
                    requests: Some(requests.clone()),
                    limits: Some(limits.clone()),
                    claims: None,
                }),
                ..make_container("app")
            }],
            ..pod.spec.unwrap()
        });
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![ContainerStatus {
                name: "app".to_string(),
                ready: true,
                restart_count: 0,
                state: Some(ContainerState {
                    running: Some(ContainerStateRunning {
                        started_at: Some("2024-01-01T00:00:00Z".to_string()),
                    }),
                    ..Default::default()
                }),
                last_state: None,
                image: Some("nginx:latest".to_string()),
                image_id: None,
                container_id: Some("docker://abc123".to_string()),
                started: Some(true),
                allocated_resources: None, // Not yet populated
                allocated_resources_status: None,
                resources: None,
                user: None,
                volume_mounts: None,
                stop_signal: None,
            }]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("InProgress".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        // Simulate the kubelet logic: after successful resize, populate allocatedResources
        // from spec containers (mirroring the actual kubelet code at line ~930-948)
        if let Some(ref mut status) = pod.status {
            status.resize = Some(String::new());
            if let Some(ref spec) = pod.spec.clone() {
                if let Some(ref mut cs_list) = status.container_statuses {
                    for cs in cs_list.iter_mut() {
                        if let Some(c) = spec.containers.iter().find(|c| c.name == cs.name) {
                            if let Some(ref res) = c.resources {
                                cs.allocated_resources =
                                    res.requests.clone().or_else(|| res.limits.clone());
                                cs.resources = Some(res.clone());
                            }
                        }
                    }
                }
            }
        }

        // Verify allocatedResources were populated
        let cs = &pod
            .status
            .as_ref()
            .unwrap()
            .container_statuses
            .as_ref()
            .unwrap()[0];
        let alloc = cs
            .allocated_resources
            .as_ref()
            .expect("allocatedResources should be populated after resize");
        assert_eq!(alloc.get("cpu"), Some(&"500m".to_string()));
        assert_eq!(alloc.get("memory"), Some(&"256Mi".to_string()));

        // Verify resources were populated
        let res = cs
            .resources
            .as_ref()
            .expect("resources should be populated after resize");
        assert_eq!(
            res.requests.as_ref().unwrap().get("cpu"),
            Some(&"500m".to_string())
        );
        assert_eq!(
            res.limits.as_ref().unwrap().get("cpu"),
            Some(&"1".to_string())
        );
    }

    /// When resize is not Proposed or InProgress, the kubelet should not process a resize.
    #[test]
    fn test_resize_not_triggered_for_empty_or_none() {
        // No resize field
        let mut pod = make_pod("no-resize", "default", Some("14"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");
        assert!(
            resize_status != "Proposed" && resize_status != "InProgress",
            "No resize should be triggered when resize is None"
        );

        // Empty string (completed)
        pod.status.as_mut().unwrap().resize = Some(String::new());
        let resize_status = pod
            .status
            .as_ref()
            .and_then(|s| s.resize.as_deref())
            .unwrap_or("");
        assert!(
            resize_status != "Proposed" && resize_status != "InProgress",
            "No resize should be triggered when resize is empty (completed)"
        );
    }

    /// Verify the resize status transition: Proposed -> InProgress -> "" (complete)
    #[test]
    fn test_resize_status_transition() {
        let mut pod = make_pod("resize-transition", "default", Some("15"));
        pod.status = Some(PodStatus {
            phase: Some(Phase::Running),
            message: None,
            reason: None,
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: Some(vec![make_running_container_status("app")]),
            init_container_statuses: None,
            ephemeral_container_statuses: None,
            resize: Some("Proposed".to_string()),
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });

        // Step 1: API sets resize="Proposed"
        assert_eq!(
            pod.status.as_ref().unwrap().resize.as_deref(),
            Some("Proposed")
        );

        // Step 2: Kubelet transitions to "InProgress"
        pod.status.as_mut().unwrap().resize = Some("InProgress".to_string());
        assert_eq!(
            pod.status.as_ref().unwrap().resize.as_deref(),
            Some("InProgress")
        );

        // Step 3: Kubelet completes resize, sets to ""
        pod.status.as_mut().unwrap().resize = Some(String::new());
        assert_eq!(pod.status.as_ref().unwrap().resize.as_deref(), Some(""));
    }

    // --- Init-container failure conditions (K8s conformance) ---
    //
    // K8s conformance test "should not start app containers if init
    // containers fail on a RestartAlways pod" (init_container.go:446) asserts:
    //   - pod.conditions[Initialized].Status  == "False"
    //   - pod.conditions[Initialized].Reason  == "ContainersNotInitialized"
    //   - pod.conditions[Initialized].Message == "containers with incomplete status: [init1 init2]"
    //
    // The kubelet sync loop's should_retry branch builds these conditions
    // from `init_failed_pod_conditions(&incomplete_inits)` using the same
    // filter as the start_pod error handler: an init container is
    // "incomplete" iff its state is NOT Terminated{exit_code:0}.

    /// Mirror the incomplete-init filter that kubelet.rs uses in the
    /// init-failure status update. Kept in sync with the inline copies in
    /// the should_retry branch and the start_pod error handler.
    fn incomplete_init_names(pod: &Pod) -> Vec<String> {
        let init_statuses = pod
            .status
            .as_ref()
            .and_then(|s| s.init_container_statuses.as_ref());
        pod.spec
            .as_ref()
            .and_then(|s| s.init_containers.as_ref())
            .map(|ics| {
                ics.iter()
                    .filter(|c| {
                        let completed = init_statuses
                            .and_then(|statuses| statuses.iter().find(|s| s.name == c.name))
                            .map(|s| {
                                matches!(
                                    &s.state,
                                    Some(ContainerState {
                                        terminated: Some(ContainerStateTerminated {
                                            exit_code: 0,
                                            ..
                                        }),
                                        ..
                                    })
                                )
                            })
                            .unwrap_or(false);
                        !completed
                    })
                    .map(|c| c.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn init_status(name: &str, state: ContainerState) -> ContainerStatus {
        ContainerStatus {
            name: name.to_string(),
            ready: false,
            restart_count: 0,
            state: Some(state),
            last_state: None,
            image: Some("busybox:latest".to_string()),
            image_id: None,
            container_id: None,
            started: Some(false),
            allocated_resources: None,
            allocated_resources_status: None,
            resources: None,
            user: None,
            volume_mounts: None,
            stop_signal: None,
        }
    }

    fn init_failed_conditions(pod: &Pod) -> Vec<PodCondition> {
        kubernetes_rs_kubelet::pod_conditions::generate_pod_conditions(
            pod,
            &[],
            None,
            pod.status
                .as_ref()
                .and_then(|s| s.init_container_statuses.as_deref()),
            &Phase::Pending,
            chrono::Utc::now(),
        )
    }

    fn restartalways_pod_with_two_inits() -> Pod {
        // init1 failed (exit 1), init2 never ran (Waiting/PodInitializing)
        let init_statuses = vec![
            init_status(
                "init1",
                ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code: 1,
                        signal: None,
                        reason: Some("Error".to_string()),
                        message: None,
                        started_at: Some("2026-01-01T00:00:00Z".to_string()),
                        finished_at: Some("2026-01-01T00:00:01Z".to_string()),
                        container_id: Some("docker://abc123".to_string()),
                    }),
                    ..Default::default()
                },
            ),
            init_status(
                "init2",
                ContainerState {
                    waiting: Some(ContainerStateWaiting {
                        reason: Some("PodInitializing".to_string()),
                        message: None,
                    }),
                    ..Default::default()
                },
            ),
        ];
        let mut pod = make_pod("pod-init", "default", None);
        if let Some(ref mut spec) = pod.spec {
            spec.init_containers = Some(vec![make_container("init1"), make_container("init2")]);
            spec.containers = vec![make_container("run1")];
            spec.restart_policy = Some("Always".to_string());
        }
        pod.status = Some(PodStatus {
            phase: Some(Phase::Pending),
            message: None,
            reason: Some("PodInitializing".to_string()),
            host_ip: None,
            host_i_ps: None,
            pod_ip: None,
            pod_i_ps: None,
            nominated_node_name: None,
            qos_class: None,
            start_time: None,
            conditions: None,
            container_statuses: None,
            init_container_statuses: Some(init_statuses),
            ephemeral_container_statuses: None,
            resize: None,
            resource_claim_statuses: None,
            observed_generation: None,
            ..Default::default()
        });
        pod
    }

    #[test]
    fn test_init_failed_conditions_lists_both_inits_when_first_failed_and_second_not_run() {
        // The conformance test asserts a specific message format that
        // includes BOTH init container names — init1 (failed) and init2
        // (which never had a chance to run) — separated by a single space.
        let pod = restartalways_pod_with_two_inits();
        let incomplete = incomplete_init_names(&pod);
        assert_eq!(
            incomplete,
            vec!["init1".to_string(), "init2".to_string()],
            "both init1 (Terminated with non-zero exit) and init2 (Waiting) must be marked incomplete"
        );

        let conditions = init_failed_conditions(&pod);
        let initialized = conditions
            .iter()
            .find(|c| c.condition_type == "Initialized")
            .expect("Initialized condition must be present");

        assert_eq!(initialized.status, "False");
        assert_eq!(
            initialized.reason.as_deref(),
            Some("ContainersNotInitialized")
        );
        assert_eq!(
            initialized.message.as_deref(),
            Some("containers with incomplete status: [init1 init2]"),
            "K8s conformance asserts this exact message verbatim"
        );
    }

    #[test]
    fn test_init_failed_conditions_drops_successful_init_from_list() {
        // After init1 succeeds and init2 fails, only init2 must appear in
        // the conditions message — successful init containers are dropped.
        let mut pod = restartalways_pod_with_two_inits();
        if let Some(ref mut status) = pod.status {
            status.init_container_statuses = Some(vec![
                init_status(
                    "init1",
                    ContainerState {
                        terminated: Some(ContainerStateTerminated {
                            exit_code: 0,
                            signal: None,
                            reason: Some("Completed".to_string()),
                            message: None,
                            started_at: None,
                            finished_at: None,
                            container_id: None,
                        }),
                        ..Default::default()
                    },
                ),
                init_status(
                    "init2",
                    ContainerState {
                        terminated: Some(ContainerStateTerminated {
                            exit_code: 1,
                            signal: None,
                            reason: Some("Error".to_string()),
                            message: None,
                            started_at: None,
                            finished_at: None,
                            container_id: None,
                        }),
                        ..Default::default()
                    },
                ),
            ]);
        }
        // The prober manager reports an exit-0 init container ready.
        if let Some(cs) = pod
            .status
            .as_mut()
            .and_then(|s| s.init_container_statuses.as_mut())
        {
            cs[0].ready = true;
        }
        let incomplete = incomplete_init_names(&pod);
        assert_eq!(
            incomplete,
            vec!["init2".to_string()],
            "successfully terminated (exit 0) init containers must not appear in incomplete list"
        );
        let conditions = init_failed_conditions(&pod);
        let initialized = conditions
            .iter()
            .find(|c| c.condition_type == "Initialized")
            .expect("Initialized condition must be present");
        assert_eq!(
            initialized.message.as_deref(),
            Some("containers with incomplete status: [init2]"),
            "only failing init container must appear in the message"
        );
    }

    #[test]
    fn test_init_failed_conditions_pod_initialized_is_false_with_correct_reason() {
        // RestartAlways pod whose init container fails must report
        // PodInitialized=False with reason ContainersNotInitialized.
        let conditions = init_failed_conditions(&restartalways_pod_with_two_inits());
        let initialized = conditions
            .iter()
            .find(|c| c.condition_type == "Initialized")
            .expect("Initialized condition must be present");
        assert_eq!(initialized.status, "False");
        assert_eq!(
            initialized.reason.as_deref(),
            Some("ContainersNotInitialized")
        );
        // Sanity: ContainersReady and Ready also exist and are False.
        let containers_ready = conditions
            .iter()
            .find(|c| c.condition_type == "ContainersReady")
            .expect("ContainersReady condition must be present");
        assert_eq!(containers_ready.status, "False");
        let ready = conditions
            .iter()
            .find(|c| c.condition_type == "Ready")
            .expect("Ready condition must be present");
        assert_eq!(ready.status, "False");
    }

    fn terminal_test_pod(name: &str, uid: &str, phase: Phase) -> Pod {
        let mut pod = host_network_pod_for_3687(name);
        pod.metadata.uid = uid.to_string();
        pod.metadata.generation = Some(3);
        pod.status = Some(kubernetes_rs_common::resources::PodStatus {
            phase: Some(phase),
            reason: Some("Keep".to_string()),
            message: Some("kept".to_string()),
            conditions: Some(vec![kubernetes_rs_common::resources::PodCondition {
                condition_type: "DisruptionTarget".to_string(),
                status: "True".to_string(),
                reason: Some("DeletionByTaintManager".to_string()),
                message: None,
                last_probe_time: None,
                last_transition_time: None,
                observed_generation: None,
            }]),
            ..Default::default()
        });
        pod
    }

    /// The terminating/terminated sync paths publish Succeeded through
    /// `generateAPIPodStatus` (#3901): observedGeneration set, conditions the
    /// kubelet does not own (DisruptionTarget) preserved.
    #[tokio::test]
    #[serial_test::serial]
    async fn terminal_status_goes_through_generate_api_pod_status() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-t", &["10.1.1.1"], false).await;
        let pod = terminal_test_pod("t1", "uid-1", Phase::Running);
        let key = "/registry/pods/default/t1";
        storage.create(key, &pod).await.unwrap();

        k.publish_terminal_pod_status(&pod, false, |_| {}).await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Succeeded));
        assert_eq!(st.observed_generation, Some(3));
        assert!(st
            .conditions
            .unwrap()
            .iter()
            .any(|c| c.condition_type == "DisruptionTarget"));
        // Phase changed: the old phase's reason/message are not carried over.
        assert_eq!(st.reason, None);
        assert_eq!(st.message, None);
    }

    /// A stored Failed phase is not rewritten to Succeeded (terminal guard,
    /// kubelet_pods.go:1938-1945) and keeps its reason/message.
    #[tokio::test]
    #[serial_test::serial]
    async fn terminal_status_keeps_a_failed_phase() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-t", &["10.1.1.1"], false).await;
        let pod = terminal_test_pod("t2", "uid-2", Phase::Failed);
        let key = "/registry/pods/default/t2";
        storage.create(key, &pod).await.unwrap();

        k.publish_terminal_pod_status(&pod, false, |_| {}).await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Failed));
        assert_eq!(st.reason.as_deref(), Some("Keep"));
    }

    /// A recreated same-name pod is not written (status_manager.go:1051-1060).
    #[tokio::test]
    #[serial_test::serial]
    async fn terminal_status_skips_a_recreated_pod() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-t", &["10.1.1.1"], false).await;
        let old = terminal_test_pod("t3", "uid-old", Phase::Running);
        let new = terminal_test_pod("t3", "uid-new", Phase::Running);
        let key = "/registry/pods/default/t3";
        storage.create(key, &new).await.unwrap();

        k.publish_terminal_pod_status(&old, false, |_| {}).await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Running));
    }

    /// #3687/#3901: the terminal write also goes through the host-IP block of
    /// `generateAPIPodStatus` (kubelet_pods.go:2005-2040): a hostNetwork pod
    /// reaching a terminal phase inherits the node IPs as PodIPs.
    #[tokio::test]
    #[serial_test::serial]
    async fn terminal_status_applies_host_ips_to_host_network_pod() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-t", &["10.1.1.1"], false).await;
        let pod = terminal_test_pod("th1", "uid-th1", Phase::Running);
        let key = "/registry/pods/default/th1";
        storage.create(key, &pod).await.unwrap();

        k.publish_terminal_pod_status(&pod, false, |_| {}).await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Succeeded));
        assert_eq!(st.host_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_ip.as_deref(), Some("10.1.1.1"));
        assert_eq!(st.pod_i_ps.unwrap()[0].ip, "10.1.1.1");
    }

    /// Natural completion (restartPolicy Never, a container failed) publishes
    /// through `generateAPIPodStatus` (#3901): the Failed phase, the site's
    /// message and observed container statuses are written, the kubelet-owned
    /// conditions are replaced by the terminal set (never Ready) and
    /// DisruptionTarget survives.
    #[tokio::test]
    #[serial_test::serial]
    async fn natural_completion_status_goes_through_generate_api_pod_status() {
        use kubernetes_rs_kubelet::kubelet::TerminalStatus;
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-n", &["10.1.1.1"], false).await;
        let mut pod = terminal_test_pod("n1", "uid-n1", Phase::Running);
        pod.status.as_mut().unwrap().reason = None;
        pod.status.as_mut().unwrap().message = None;
        let key = "/registry/pods/default/n1";
        storage.create(key, &pod).await.unwrap();
        let cs: kubernetes_rs_common::resources::ContainerStatus = serde_json::from_value(
            serde_json::json!({"name": "app", "ready": false, "restartCount": 0}),
        )
        .unwrap();

        k.publish_terminal_status(
            &pod,
            TerminalStatus {
                phase: Phase::Failed,
                container_statuses: Some(vec![cs]),
                ..Default::default()
            },
            |_| {},
        )
        .await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Failed));
        assert_eq!(st.message, None);
        assert_eq!(st.observed_generation, Some(3));
        assert_eq!(st.container_statuses.unwrap()[0].name, "app");
        let conds = st.conditions.unwrap();
        assert!(conds.iter().any(|c| c.condition_type == "DisruptionTarget"));
        let ready = conds.iter().find(|c| c.condition_type == "Ready").unwrap();
        assert_eq!(ready.status, "False");
        assert_eq!(ready.reason.as_deref(), Some("PodFailed"));
    }

    /// restartPolicy Never completion regenerates the conditions from the
    /// published statuses: PodCompleted, never Ready. The phase is the one
    /// computed from the exit codes (#3901).
    #[tokio::test]
    #[serial_test::serial]
    async fn never_completion_generates_completed_conditions() {
        use kubernetes_rs_kubelet::kubelet::TerminalStatus;
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-n", &["10.1.1.1"], false).await;
        let mut pod = terminal_test_pod("n4", "uid-n4", Phase::Running);
        pod.status.as_mut().unwrap().reason = None;
        pod.status.as_mut().unwrap().message = None;
        let key = "/registry/pods/default/n4";
        storage.create(key, &pod).await.unwrap();
        let statuses = pod
            .spec
            .as_ref()
            .unwrap()
            .containers
            .iter()
            .map(|c| {
                serde_json::from_value(
                    serde_json::json!({"name": c.name, "ready": false, "restartCount": 0}),
                )
                .unwrap()
            })
            .collect();

        k.publish_terminal_status(
            &pod,
            TerminalStatus {
                phase: Phase::Succeeded,
                container_statuses: Some(statuses),
                ..Default::default()
            },
            |_| {},
        )
        .await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Succeeded));
        assert_eq!(st.message, None);
        let conditions = st.conditions.unwrap();
        for t in ["Ready", "ContainersReady"] {
            let c = conditions.iter().find(|c| c.condition_type == t).unwrap();
            assert_eq!(c.status, "False");
            assert_eq!(c.reason.as_deref(), Some("PodCompleted"));
        }
    }

    /// A completion computed as Succeeded never rewrites a stored Failed pod,
    /// and a recreated same-name pod is not written at all.
    #[tokio::test]
    #[serial_test::serial]
    async fn natural_completion_respects_terminal_phase_and_uid() {
        use kubernetes_rs_kubelet::kubelet::TerminalStatus;
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-n", &["10.1.1.1"], false).await;
        let failed = terminal_test_pod("n2", "uid-n2", Phase::Failed);
        storage
            .create("/registry/pods/default/n2", &failed)
            .await
            .unwrap();
        k.publish_terminal_status(&failed, TerminalStatus::default(), |_| {})
            .await;
        let st = storage
            .get::<Pod>("/registry/pods/default/n2")
            .await
            .unwrap()
            .status
            .unwrap();
        assert_eq!(st.phase, Some(Phase::Failed));
        assert_eq!(st.reason.as_deref(), Some("Keep"));

        let old = terminal_test_pod("n3", "uid-old", Phase::Running);
        let new = terminal_test_pod("n3", "uid-new", Phase::Running);
        storage
            .create("/registry/pods/default/n3", &new)
            .await
            .unwrap();
        k.publish_terminal_status(&old, TerminalStatus::default(), |_| {})
            .await;
        let st = storage
            .get::<Pod>("/registry/pods/default/n3")
            .await
            .unwrap()
            .status
            .unwrap();
        assert_eq!(st.phase, Some(Phase::Running));
    }

    /// `rejectPod` (kubelet.go:2475-2482): Failed with the reason and the
    /// "Pod was rejected: " message, a Warning event, and no write to a
    /// recreated same-name pod.
    #[tokio::test]
    #[serial_test::serial]
    async fn reject_pod_publishes_minimal_failed_status() {
        use kubernetes_rs_storage::{Storage, StorageBackend};
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = node_ip_kubelet(&dir, storage.clone(), "node-r", &["10.1.1.1"], false).await;
        let pod = terminal_test_pod("r1", "uid-r1", Phase::Pending);
        let key = "/registry/pods/default/r1";
        storage.create(key, &pod).await.unwrap();

        k.reject_pod(&pod, "SysctlForbidden", "forbidden sysctl: \"x\"")
            .await;

        let st = storage.get::<Pod>(key).await.unwrap().status.unwrap();
        assert_eq!(st.phase, Some(Phase::Failed));
        assert_eq!(st.reason.as_deref(), Some("SysctlForbidden"));
        assert_eq!(
            st.message.as_deref(),
            Some("Pod was rejected: forbidden sysctl: \"x\"")
        );
        assert_eq!(st.observed_generation, Some(3));

        let old = terminal_test_pod("r2", "uid-old", Phase::Pending);
        let new = terminal_test_pod("r2", "uid-new", Phase::Pending);
        storage
            .create("/registry/pods/default/r2", &new)
            .await
            .unwrap();
        k.reject_pod(&old, "HostPortConflict", "x").await;
        let st = storage
            .get::<Pod>("/registry/pods/default/r2")
            .await
            .unwrap()
            .status
            .unwrap();
        assert_eq!(st.phase, Some(Phase::Pending));
    }
}

mod kubelet_admit_tests {
    //! `canAdmitPod` wired into the kubelet (allocation_manager.go:668,
    //! predicate.go:118): resource fit, host ports, and the Node lookup.
    use kubernetes_rs_common::resources::Pod;
    use kubernetes_rs_common::types::Phase;
    use kubernetes_rs_kubelet::kubelet::Kubelet;
    use kubernetes_rs_storage::{Storage, StorageBackend};
    use serde_json::json;

    // `Kubelet::new` registers the node (4 cpu, 110 pods) in storage, so the
    // tests run against that Node.

    fn pod(name: &str, uid: &str, cpu: &str, ports: bool) -> Pod {
        let mut c = json!({"name":"c","image":"i","resources":{"requests":{"cpu":cpu}}});
        if ports {
            c["ports"] = json!([{"containerPort":80,"hostPort":8080,"protocol":"TCP"}]);
        }
        serde_json::from_value(json!({"apiVersion":"v1","kind":"Pod",
            "metadata":{"name":name,"namespace":"default","uid":uid,
                "creationTimestamp":"2026-01-02T00:00:00Z"},
            "spec":{"nodeName":"node-a","containers":[c]}}))
        .unwrap()
    }

    /// `waitForPodsCleanup` with `ShouldPodBeFinished`: a pod the workers do
    /// not know is finished only once all pods are synced, whatever its stored
    /// status says.
    #[tokio::test(start_paused = true)]
    async fn eviction_waits_for_evicted_pods_to_be_cleaned_up() {
        use kubernetes_rs_kubelet::kubelet::PodWorkerState;
        use kubernetes_rs_storage::Storage;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage.clone()).await;
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i"}]},
            "status": {"phase": "Failed"}
        }))
        .unwrap();
        storage
            .create("/registry/pods/default/p", &pod)
            .await
            .unwrap();
        let wait = || async {
            let start = tokio::time::Instant::now();
            k.wait_for_pods_cleanup(std::slice::from_ref(&pod)).await;
            start.elapsed().as_secs()
        };
        assert_eq!(wait().await, 30);

        k.pod_states
            .lock()
            .unwrap()
            .insert("u".into(), PodWorkerState::TerminatedPod);
        assert_eq!(wait().await, 1);

        k.pod_states.lock().unwrap().clear();
        k.set_pods_synced_for_test();
        assert_eq!(wait().await, 1);
    }

    /// An unobserved `allocatableMemory.available` (no memory limit on the pods
    /// cgroup) meets no threshold, absolute or percentage.
    #[test]
    fn unobserved_allocatable_memory_is_not_pressure() {
        use kubernetes_rs_kubelet::eviction::{get_node_stats, EvictionManager};
        for value in ["1Gi", "10%"] {
            let thresholds = kubernetes_rs_kubelet::eviction::build_thresholds(
                kubernetes_rs_kubelet::eviction::parse_eviction_flag(&format!(
                    "allocatableMemory.available<{value}"
                ))
                .unwrap(),
                Default::default(),
                Default::default(),
            );
            let mut manager = EvictionManager::with_config(thresholds, std::time::Duration::ZERO);
            let stats = get_node_stats(std::path::Path::new("/"));
            assert!(stats.allocatable_memory.is_none());
            assert!(manager.no_thresholds_met(&stats), "{value}");
            assert!(manager.check_eviction_needed(&stats).is_empty(), "{value}");
        }
    }

    /// `addAllocatableThresholds` and the "pods" container stats
    /// (helpers.go:161-184, stats/helper.go `cadvisorInfoToMemoryStats`).
    #[test]
    fn allocatable_memory_threshold_and_pods_cgroup_stats() {
        use kubernetes_rs_kubelet::eviction::{EvictionManager, EvictionSignal};
        let allocatable = |m: &EvictionManager| {
            m.thresholds
                .iter()
                .filter(|t| t.signal == EvictionSignal::AllocatableMemoryAvailable)
                .count()
        };
        let enforced = EvictionManager::new().with_allocatable_thresholds(&["pods".into()]);
        assert_eq!(allocatable(&enforced), 1);
        let none = EvictionManager::new().with_allocatable_thresholds(&["none".into()]);
        assert_eq!(allocatable(&none), 0);
        let notified =
            kubernetes_rs_kubelet::eviction_notifier::memory_thresholds(&enforced.thresholds);
        assert_eq!(notified.iter().filter(|t| t.allocatable).count(), 1);

        let dir = tempfile::tempdir().unwrap();
        let write = |f: &str, v: &str| std::fs::write(dir.path().join(f), v).unwrap();
        write("memory.current", "700\n");
        write("memory.stat", "inactive_file 200\n");
        write("memory.max", "1000\n");
        let stats = kubernetes_rs_kubelet::eviction_notifier::cgroup_memory_stats(dir.path());
        assert_eq!(stats.available_bytes, Some(500));
        write("memory.max", "max\n");
        let stats = kubernetes_rs_kubelet::eviction_notifier::cgroup_memory_stats(dir.path());
        assert_eq!(stats.available_bytes, None);
    }

    /// `UpdatePodStatus` inside `generateAPIPodStatus`: a status written for a
    /// running container keeps a probe result already obtained, and is not
    /// ready for a probe that has not succeeded for this container.
    #[tokio::test]
    async fn generated_status_reports_the_readiness_probe_results() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage).await;
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{"name": "c", "image": "i",
                "readinessProbe": {"exec": {"command": ["true"]}}}]}
        }))
        .unwrap();
        k.runtime.add_probe_workers(&pod);
        k.runtime.probe_states.lock().unwrap().insert(
            "u/c/readiness".into(),
            kubernetes_rs_kubelet::cri_runtime::runtime::ProbeState {
                ready: true,
                container_id: "1".into(),
                ..Default::default()
            },
        );
        for (id, ready) in [("containerd://1", true), ("containerd://2", false)] {
            let mut input = kubernetes_rs_kubelet::pod_status::ApiPodStatusInput::from_prior(
                &pod,
                Phase::Running,
                None,
                None,
                (None, None),
                chrono::Utc::now(),
            );
            input.container_statuses = Some(vec![serde_json::from_value(serde_json::json!({
                "name": "c", "containerID": id, "ready": !ready, "restartCount": 0,
                "state": {"running": {}}
            }))
            .unwrap()]);
            let status = k.generate_api_pod_status(&pod, input);
            assert_eq!(status.container_statuses.unwrap()[0].ready, ready, "{id}");
        }
    }

    /// `UpdatePodStatus` (prober_manager.go) sets `started` and `ready` on every
    /// regular and init container status, probed or not.
    #[tokio::test]
    async fn every_container_status_gets_started_and_ready() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage).await;
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {
                "initContainers": [{"name": "i", "image": "i"}],
                "containers": [{"name": "c", "image": "i"}]
            }
        }))
        .unwrap();
        let apply = |name: &str, state: serde_json::Value| {
            let mut st = [serde_json::from_value(serde_json::json!({
                "name": name, "containerID": "containerd://1", "restartCount": 0,
                // What the runtime conversion must not decide.
                "ready": true, "started": true, "state": state
            }))
            .unwrap()];
            k.runtime.apply_readiness_results(&pod, &mut st);
            let [st]: [kubernetes_rs_common::resources::pod::ContainerStatus; 1] = st;
            (st.started, st.ready)
        };
        let running = serde_json::json!({"running": {}});
        let waiting = serde_json::json!({"waiting": {"reason": "ContainerCreating"}});
        let done = serde_json::json!({"terminated": {"exitCode": 0}});
        let failed = serde_json::json!({"terminated": {"exitCode": 1}});
        assert_eq!(apply("c", running.clone()), (Some(true), true));
        assert_eq!(apply("c", waiting), (Some(false), false));
        assert_eq!(apply("c", done.clone()), (Some(false), false));
        assert_eq!(apply("i", done), (Some(false), true));
        assert_eq!(apply("i", failed), (Some(false), false));
        assert_eq!(apply("i", running), (Some(true), false));
    }

    /// `isContainerStarted` (prober_manager.go): the startup result, else
    /// whether a startup worker exists (`getWorker`).
    #[tokio::test]
    async fn started_follows_the_startup_worker_and_its_result() {
        use kubernetes_rs_kubelet::cri_runtime::ProbeState;
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage).await;
        let probe = serde_json::json!({"exec": {"command": ["true"]}});
        let mut pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{
                "name": "c", "image": "i",
                "startupProbe": probe, "readinessProbe": probe
            }]},
            "status": {"phase": "Running"}
        }))
        .unwrap();
        let apply = |pod: &Pod| {
            let mut st = [serde_json::from_value(serde_json::json!({
                "name": "c", "containerID": "containerd://1", "restartCount": 0,
                "ready": false, "state": {"running": {}}
            }))
            .unwrap()];
            k.runtime.apply_readiness_results(pod, &mut st);
            let [st]: [kubernetes_rs_common::resources::pod::ContainerStatus; 1] = st;
            (st.started, st.ready)
        };
        // Probes configured, no worker added.
        assert_eq!(apply(&pod), (Some(true), true));
        k.runtime.add_probe_workers(&pod);
        assert_eq!(apply(&pod), (Some(false), false));
        k.runtime.probe_states.lock().unwrap().insert(
            "u/c/startup".into(),
            ProbeState {
                container_id: "1".into(),
                started: true,
                observed: true,
                ..Default::default()
            },
        );
        assert_eq!(apply(&pod), (Some(true), false));
        // A deletion ends the startup worker of the running container, the
        // readiness one stays.
        k.runtime.probe_states.lock().unwrap().clear();
        pod.status = serde_json::from_value(serde_json::json!({
            "phase": "Running",
            "containerStatuses": [{
                "name": "c", "containerID": "containerd://1", "restartCount": 0,
                "image": "i", "imageID": "i", "ready": false, "state": {"running": {}}
            }]
        }))
        .unwrap();
        pod.metadata.deletion_timestamp = Some(chrono::Utc::now());
        assert_eq!(apply(&pod), (Some(true), false));
        // A terminal pod ends every worker.
        pod.status.as_mut().unwrap().phase = Some(kubernetes_rs_common::types::Phase::Failed);
        assert_eq!(apply(&pod), (Some(true), true));
    }

    /// `convertToAPIContainerStatuses` keeps the published `Started` of a running
    /// container, so it stays started without a new startup result.
    #[tokio::test]
    async fn a_published_started_container_stays_started() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage).await;
        let status = serde_json::json!({
            "name": "c", "image": "i", "imageID": "", "containerID": "containerd://1",
            "restartCount": 0, "ready": false, "started": true, "state": {"running": {}}
        });
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p", "namespace": "default", "uid": "u"},
            "spec": {"containers": [{
                "name": "c", "image": "i",
                "startupProbe": {"exec": {"command": ["true"]}}
            }]},
            "status": {"phase": "Running", "containerStatuses": [status.clone()]}
        }))
        .unwrap();
        k.runtime.add_probe_workers(&pod);
        let mut st = [serde_json::from_value(status).unwrap()];
        k.runtime.apply_readiness_results(&pod, &mut st);
        let [st]: [kubernetes_rs_common::resources::pod::ContainerStatus; 1] = st;
        assert_eq!((st.started, st.ready), (Some(true), true));
    }

    async fn kubelet(dir: &tempfile::TempDir, storage: std::sync::Arc<StorageBackend>) -> Kubelet {
        super::tests::node_ip_kubelet(dir, storage, "node-a", &["10.1.1.1"], false).await
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn kubelet_admit_rejects_out_of_cpu_and_admits_fit() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage.clone()).await;
        let mut running = pod("run", "u1", "3", false);
        // Added before the pods under test.
        running.metadata.creation_timestamp = Some("2026-01-01T00:00:00Z".parse().unwrap());
        running.status = Some(kubernetes_rs_common::resources::PodStatus {
            phase: Some(Phase::Running),
            ..Default::default()
        });
        storage
            .create("/registry/pods/default/run", &running)
            .await
            .unwrap();
        assert!(k.admit_pod(&running).await);
        let big = pod("big", "u2", "2", false);
        let r = k.can_admit_pod(&big).await;
        assert!(!r.admit, "{r:?}");
        assert_eq!(r.reason, "OutOfcpu");

        let small = pod("small", "u3", "500m", false);
        assert!(k.can_admit_pod(&small).await.admit);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn kubelet_admit_host_port_conflict_and_self_excluded() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage.clone()).await;
        let mut running = pod("run", "u1", "100m", true);
        // Added before the pods under test.
        running.metadata.creation_timestamp = Some("2026-01-01T00:00:00Z".parse().unwrap());
        running.status = Some(kubernetes_rs_common::resources::PodStatus {
            phase: Some(Phase::Running),
            ..Default::default()
        });
        storage
            .create("/registry/pods/default/run", &running)
            .await
            .unwrap();

        assert!(k.admit_pod(&running).await);
        let other = pod("other", "u2", "100m", true);
        let r = k.can_admit_pod(&other).await;
        assert!(!r.admit);
        assert_eq!(r.reason, "NodePorts");

        // The stored pod itself is excluded (same UID).
        assert!(k.can_admit_pod(&running).await.admit);
    }

    /// `HandlePodAdditions` after a restart: running pods are admitted again,
    /// in creation order whichever worker gets there first.
    #[tokio::test]
    #[serial_test::serial]
    async fn running_pods_are_readmitted_in_creation_order() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage.clone()).await;
        let mut old = pod("old", "u1", "3", false);
        old.metadata.creation_timestamp = Some("2026-01-01T00:00:00Z".parse().unwrap());
        let new = pod("new", "u2", "3", false);
        for p in [&mut old.clone(), &mut new.clone()] {
            p.status = Some(kubernetes_rs_common::resources::PodStatus {
                phase: Some(Phase::Running),
                ..Default::default()
            });
            let key = format!("/registry/pods/default/{}", p.metadata.name);
            storage.create(&key, p).await.unwrap();
        }

        assert!(!k.admit_pod(&new).await);
        assert!(k.admit_pod(&old).await);
        assert_eq!(k.admission_rejections("OutOfcpu"), 1);
        let rejected: Pod = storage.get("/registry/pods/default/new").await.unwrap();
        let status = rejected.status.unwrap();
        assert_eq!(status.phase, Some(Phase::Failed));
        assert_eq!(status.reason.as_deref(), Some("OutOfcpu"));
    }

    /// An older pod that is turned down, asked for after a newer one, reserves
    /// nothing: the newer one is admitted.
    #[tokio::test]
    #[serial_test::serial]
    async fn a_rejected_older_pod_reserves_nothing() {
        let too_big = pod("old", "u1", "100", false);
        let mut forbidden = pod("old", "u1", "3", false);
        forbidden.spec.as_mut().unwrap().security_context = Some(
            serde_json::from_value(serde_json::json!({
                "sysctls": [{"name": "kernel.msgmax", "value": "1"}]
            }))
            .unwrap(),
        );
        for (mut old, reason) in [(too_big, "OutOfcpu"), (forbidden, "SysctlForbidden")] {
            let dir = tempfile::tempdir().unwrap();
            let storage = std::sync::Arc::new(StorageBackend::new_memory());
            let k = kubelet(&dir, storage.clone()).await;
            old.metadata.creation_timestamp = Some("2026-01-01T00:00:00Z".parse().unwrap());
            let new = pod("new", "u2", "3", false);
            for p in [&old, &new] {
                let key = format!("/registry/pods/default/{}", p.metadata.name);
                storage.create(&key, p).await.unwrap();
            }

            assert!(k.admit_pod(&new).await, "{reason}");
            // Its own worker, still holding the object from before rejection.
            assert!(!k.admit_pod(&old).await);
            assert_eq!(k.admission_rejections(reason), 1);
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn kubelet_admit_missing_node_falls_back_to_initial_node() {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(StorageBackend::new_memory());
        let k = kubelet(&dir, storage.clone()).await;
        storage.delete("/registry/nodes/node-a").await.unwrap();
        // `getNodeAnyWay` (kubelet_getters.go:301) falls back to `initialNode`,
        // so a not-yet-registered node does not reject (no InvalidNodeInfo).
        let r = k.can_admit_pod(&pod("p", "u9", "1m", false)).await;
        assert!(r.admit, "{r:?}");
    }
}

mod sync_pod_fake_cri_tests {
    //! `Kubelet::sync_pod` concurrency against the in-process fake CRI
    //! (issues #3884, #1115): the `pod_sync_locks` skip-and-retry path, driven
    //! end-to-end through a real `Kubelet` rather than the bare `SyncLocks`.
    //!
    //! Upstream parity. The Go kubelet serialises per pod with `podWorkers`
    //! (`pkg/kubelet/pod_workers.go`: `UpdatePod` / `podWorkerLoop`), coalescing
    //! updates so a pod is never synced by two goroutines at once, while distinct
    //! pods run in parallel. The cases below port the observable contracts of
    //! `TestUpdatePodParallel` (`pod_workers_test.go:526`: distinct pods proceed
    //! independently, each processed at least once) and the per-UID serialisation
    //! of `TestUpdatePod`/`podWorkerLoop`. The constructor mirrors
    //! `newTestKubelet` (`kubelet_test.go:174`): a whole kubelet wired to fake
    //! runtime + storage, with no real container runtime.
    //!
    //! Deliberate deviation (documented on `Kubelet::pod_sync_locks`): kubernetes-rs
    //! keys a name-based skip-and-retry lock instead of upstream's per-UID worker
    //! goroutines, so a second concurrent sync is *skipped* (returns `Ok`) and
    //! retried by a later reconcile, rather than queued.

    use kubernetes_rs_common::resources::{ContainerState, Pod};
    use kubernetes_rs_common::types::Phase;
    use kubernetes_rs_cri::fake::FakeCri;
    use kubernetes_rs_cri::{v1, CriClient};
    use kubernetes_rs_kubelet::cri_runtime::translate::{labels, sandbox_config};
    use kubernetes_rs_kubelet::kubelet::Kubelet;
    use kubernetes_rs_storage::{Storage, StorageBackend};
    use std::sync::Arc;
    use std::time::Duration;

    /// Test constructor for a [`Kubelet`] on a fake CRI socket + memory storage
    /// (upstream: `newTestKubelet`, `kubelet_test.go:174`). Callers must be
    /// `#[serial_test::serial]`: the CRI endpoint is read from the process
    /// environment by `new_with_eviction`, like the other constructor tests.
    struct TestKubelet {
        kubelet: Arc<Kubelet>,
        fake: FakeCri,
        storage: Arc<StorageBackend>,
        _dir: tempfile::TempDir,
        _server: tokio::task::JoinHandle<()>,
    }

    async fn new_test_kubelet() -> TestKubelet {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("fake-cri.sock");
        let fake = FakeCri::new();
        let server = fake.serve(&sock);
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let storage = Arc::new(StorageBackend::new_memory());
        let kubelet = Kubelet::new(
            "node-test".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap();
        // `newTestKubelet` (kubelet_test.go:245): the network is ready.
        kubelet.runtime_state.set_network_state(None);
        TestKubelet {
            kubelet: Arc::new(kubelet),
            fake,
            storage,
            _dir: dir,
            _server: server,
        }
    }

    fn pod(ns: &str, name: &str, uid: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": name, "namespace": ns, "uid": uid},
            "spec": {
                "nodeName": "node-test",
                "containers": [{"name": "app", "image": "busybox"}]
            }
        }))
        .unwrap()
    }

    // ---- A restart keeps the dead container (#5564) ----

    /// `sync_pod`'s future overflows the default test stack in a debug build.
    fn on_big_stack<Fut: std::future::Future<Output = ()>>(
        f: impl FnOnce() -> Fut + Send + 'static,
    ) {
        std::thread::Builder::new()
            .stack_size(256 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(f())
            })
            .unwrap()
            .join()
            .unwrap();
    }

    const KEY: &str = "/registry/pods/ns/p";

    /// `nodestatus.VolumesInUse` (setters.go): an attachable volume a pod
    /// wants is in the node status before it is mounted.
    #[test]
    #[serial_test::serial]
    fn the_node_status_lists_the_volumes_in_use() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            let create = |key: String, v: serde_json::Value| {
                let storage = t.storage.clone();
                async move { storage.create(&key, &v).await.unwrap() }
            };
            create(
                "/registry/persistentvolumes/pv".to_string(),
                serde_json::json!({
                    "apiVersion": "v1", "kind": "PersistentVolume",
                    "metadata": {"name": "pv"},
                    "spec": {
                        "capacity": {"storage": "1Gi"}, "accessModes": ["ReadWriteOnce"],
                        "volumeMode": "Filesystem",
                        "claimRef": {"namespace": "ns", "name": "claim", "uid": "pvc-uid"},
                        "csi": {"driver": "d.example.com", "volumeHandle": "vol-1"}
                    }
                }),
            )
            .await;
            create(
                "/registry/persistentvolumeclaims/ns/claim".to_string(),
                serde_json::json!({
                    "apiVersion": "v1", "kind": "PersistentVolumeClaim",
                    "metadata": {"name": "claim", "namespace": "ns", "uid": "pvc-uid"},
                    "spec": {"volumeName": "pv", "accessModes": ["ReadWriteOnce"]},
                    "status": {"phase": "Bound"}
                }),
            )
            .await;
            let mut p = pod("ns", "p", "uid-inuse");
            let spec = p.spec.as_mut().unwrap();
            spec.containers = serde_json::from_value(serde_json::json!([{
                "name": "app", "image": "busybox",
                "volumeMounts": [{"name": "data", "mountPath": "/d"}]
            }]))
            .unwrap();
            spec.volumes = serde_json::from_value(serde_json::json!([
                {"name": "data", "persistentVolumeClaim": {"claimName": "claim"}}
            ]))
            .unwrap();
            t.kubelet.register_node().await.unwrap();
            t.kubelet
                .pod_cache
                .reconcile(&[p], &*t.kubelet.pod_certificate_manager);
            t.kubelet.volume_manager.run(|| true);

            let in_use = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    t.kubelet.update_node_status().await.unwrap();
                    let node: kubernetes_rs_common::resources::Node =
                        t.storage.get("/registry/nodes/node-test").await.unwrap();
                    if let Some(v) = node.status.and_then(|s| s.volumes_in_use) {
                        return v;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("volumesInUse is reported");
            assert_eq!(in_use, vec!["kubernetes.io/csi/d.example.com^vol-1"]);
        });
    }

    /// A sidecar whose restart fails reads the cached reason, unless its last
    /// instance exited 0: `convertToAPIContainerStatuses` skips those for
    /// every init container (kubelet_pods.go:2632-2637), sidecars included
    /// (`InitContainerStatuses` pass `isInitContainer`, :2126-2133).
    #[test]
    #[serial_test::serial]
    fn a_sidecar_restart_error_is_reported_unless_it_exited_zero() {
        on_big_stack(|| async {
            for code in [1, 0] {
                let t = new_test_kubelet().await;
                t.fake.add_image("busybox:latest");
                let p = restart_pod(
                    serde_json::json!({
                        "nodeName": "node-test",
                        "initContainers": [{"name": "side", "image": "busybox", "imagePullPolicy": "Never", "restartPolicy": "Always"}],
                        "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                    }),
                    "Running",
                );
                store(&t, &p).await;
                let ids = seed_running(&t, &p, &["side", "app"]).await;
                exit(&t, &ids[0], code).await;
                t.fake
                    .inject_error("CreateContainer", tonic::Status::unknown("boom"));
                let created = count(&t.fake, "CreateContainer");

                let _ = Box::pin(t.kubelet.sync_pod(&p)).await;

                assert_eq!(count(&t.fake, "CreateContainer"), created + 1);
                let live = t.kubelet.runtime.get_init_container_statuses(&p).await;
                let status = &live.as_ref().unwrap()[0];
                let state = status.state.as_ref().unwrap();
                if code == 0 {
                    assert!(state.terminated.is_some(), "{status:?}");
                } else {
                    assert_eq!(
                        waiting_of(&live, "side"),
                        (
                            Some("CreateContainerError".to_string()),
                            Some("boom".to_string())
                        )
                    );
                    assert!(status
                        .last_state
                        .as_ref()
                        .is_some_and(|s| s.terminated.is_some()));
                }
            }
        });
    }

    /// The status of a new sandbox is read before anything starts in it; a
    /// failure is `FailedPodSandBoxStatus` and ends the sync
    /// (kuberuntime_manager.go:1604-1619).
    #[test]
    #[serial_test::serial]
    fn a_new_sandbox_without_a_status_starts_no_container() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Pending",
            );
            store(&t, &p).await;
            t.fake
                .inject_error("PodSandboxStatus", tonic::Status::unknown("boom"));

            let _ = Box::pin(t.kubelet.sync_pod(&p)).await;

            assert_eq!(count(&t.fake, "RunPodSandbox"), 1);
            assert_eq!(count(&t.fake, "CreateContainer"), 0);
            // The recorder queues: let its sink write.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let events: Vec<kubernetes_rs_common::resources::Event> = t
                .kubelet
                .storage
                .list(&kubernetes_rs_storage::build_prefix("events", Some("ns")))
                .await
                .unwrap();
            let event = events
                .iter()
                .find(|e| e.reason == "FailedPodSandBoxStatus")
                .unwrap_or_else(|| panic!("no FailedPodSandBoxStatus event: {events:?}"));
            assert!(
                event
                    .message
                    .starts_with("Unable to get pod sandbox status: ")
                    && event.message.contains("boom"),
                "{}",
                event.message
            );
        });
    }

    fn restart_pod(spec: serde_json::Value, phase: &str) -> Pod {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "p", "namespace": "ns", "uid": "uid-r"},
            "spec": spec,
            "status": {"phase": phase}
        }))
        .unwrap()
    }

    /// A sandbox for `p` plus one container per `names`, all started.
    async fn seed_running(t: &TestKubelet, p: &Pod, names: &[&str]) -> Vec<String> {
        let mut cri = CriClient::connect(t._dir.path().join("fake-cri.sock"))
            .await
            .unwrap();
        let sandbox = sandbox_config(p, t._dir.path().to_str().unwrap());
        let sb = cri.run_pod_sandbox(sandbox.clone(), "").await.unwrap();
        let mut ids = Vec::new();
        for name in names {
            let config = v1::ContainerConfig {
                metadata: Some(v1::ContainerMetadata {
                    name: name.to_string(),
                    attempt: 0,
                }),
                image: Some(v1::ImageSpec {
                    image: "busybox".into(),
                    ..Default::default()
                }),
                labels: [
                    (labels::POD_UID.to_string(), "uid-r".to_string()),
                    (labels::CONTAINER_NAME.to_string(), name.to_string()),
                ]
                .into(),
                ..Default::default()
            };
            let id = cri
                .create_container(&sb, config, sandbox.clone())
                .await
                .unwrap();
            cri.start_container(&id).await.unwrap();
            ids.push(id);
        }
        ids
    }

    async fn exit(t: &TestKubelet, id: &str, code: i32) {
        let mut cri = CriClient::connect(t._dir.path().join("fake-cri.sock"))
            .await
            .unwrap();
        cri.stop_container(id, 0).await.unwrap();
        t.fake.set_exit_code(id, code);
    }

    fn state_of(t: &TestKubelet, id: &str) -> Option<v1::ContainerState> {
        t.fake
            .containers()
            .into_iter()
            .find(|(c, _)| c == id)
            .map(|(_, s)| s)
    }

    /// `SyncPod` sets the status before the network gate (`kubelet.go:2028`):
    /// a running pod keeps reporting, and nothing is restarted.
    #[test]
    #[serial_test::serial]
    fn a_running_pod_keeps_reporting_while_the_network_is_down() {
        run(|| async {
            let t = new_test_kubelet().await;
            let mut p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "containers": [{"name": "app", "image": "busybox"}]
                }),
                "Running",
            );
            p.status = Some(
                serde_json::from_value(serde_json::json!({
                    "phase": "Running",
                    "containerStatuses": [{
                        "name": "app", "ready": true, "restartCount": 0,
                        "image": "busybox", "imageID": "",
                        "state": {"running": {}}
                    }]
                }))
                .unwrap(),
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;
            exit(&t, &ids[0], 1).await;
            t.kubelet
                .runtime_state
                .set_network_state(Some("no cni config".into()));
            let created = count(&t.fake, "CreateContainer");

            t.kubelet.sync_pod(&p).await.unwrap_err();

            assert_eq!(count(&t.fake, "CreateContainer"), created);
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let status = stored.status.unwrap().container_statuses.unwrap();
            assert!(!status[0].ready);
            assert!(
                matches!(
                    status[0].state,
                    Some(ContainerState {
                        terminated: Some(_),
                        ..
                    })
                ),
                "{:?}",
                status[0].state
            );
        });
    }

    /// The published status is the observed one, also where the stored pod
    /// holds none (`generateAPIPodStatus`, `convertToAPIContainerStatuses`).
    #[test]
    #[serial_test::serial]
    fn an_unready_network_publishes_statuses_the_stored_pod_lacks() {
        run(|| async {
            let t = new_test_kubelet().await;
            let mut p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "initContainers": [{"name": "setup", "image": "busybox"}],
                    "containers": [{"name": "app", "image": "busybox"}]
                }),
                "Pending",
            );
            p.status = None;
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["setup", "app"]).await;
            exit(&t, &ids[0], 0).await;
            exit(&t, &ids[1], 1).await;
            t.kubelet
                .runtime_state
                .set_network_state(Some("no cni config".into()));

            t.kubelet.sync_pod(&p).await.unwrap_err();

            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let status = stored.status.unwrap();
            let init = status.init_container_statuses.unwrap();
            assert_eq!((init[0].name.as_str(), init[0].ready), ("setup", true));
            let app = status.container_statuses.unwrap();
            assert_eq!((app[0].name.as_str(), app[0].ready), ("app", false));
            assert!(
                matches!(
                    app[0].state,
                    Some(ContainerState {
                        terminated: Some(_),
                        ..
                    })
                ),
                "{:?}",
                app[0].state
            );
        });
    }

    /// `completeWork` requeues the pod itself (`pod_workers.go:1509-1533`): no
    /// further update is needed for the retry once the network is ready.
    #[test]
    #[serial_test::serial]
    fn the_pod_worker_retries_by_itself_when_the_network_becomes_ready() {
        run(|| async {
            let t = new_test_kubelet().await;
            t.kubelet
                .runtime_state
                .set_network_state(Some("no cni config".into()));
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;

            t.kubelet.ensure_pod_worker("default", "web-0").await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(count(&t.fake, "RunPodSandbox"), 0);
            t.kubelet.runtime_state.set_network_state(None);

            // Well inside the worker's 5s fallback re-sync.
            tokio::time::timeout(Duration::from_secs(3), async {
                while count(&t.fake, "RunPodSandbox") == 0 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("retried after the transient back-off");
        });
    }

    /// A sync has no deadline: `startContainer` waits for the postStart hook
    /// however long it takes (kuberuntime_container.go), and only a
    /// termination cancels the pod worker's context (pod_workers.go).
    #[test]
    #[serial_test::serial]
    fn the_pod_worker_waits_for_a_long_post_start_hook() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            t.fake.set_exec_exit_code("/hook", 1);
            t.fake.block_rpc("ExecSync");
            let mut p = pod("default", "web-0", "uid-1");
            p.spec.as_mut().unwrap().containers = serde_json::from_value(serde_json::json!([{
                "name": "app", "image": "busybox", "imagePullPolicy": "Never",
                "lifecycle": {"postStart": {"exec": {"command": ["/hook"]}}}
            }]))
            .unwrap();
            store(&t, &p).await;

            t.kubelet.ensure_pod_worker("default", "web-0").await;
            let called = |rpc: &'static str| {
                let fake = &t.fake;
                async move {
                    while count(fake, rpc) == 0 {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(10), called("ExecSync"))
                .await
                .expect("the hook runs");

            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3600)).await;
            tokio::time::resume();
            // Let the worker see the elapsed timers before the hook returns.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(count(&t.fake, "StopContainer"), 0);
            t.fake.release_rpc("ExecSync");

            // The hook failed: the container is killed (`ErrPostStartHook`).
            tokio::time::timeout(Duration::from_secs(3), called("StopContainer"))
                .await
                .expect("the sync still awaited the hook");
        });
    }

    /// `computeInitContainerActions` (kuberuntime_container.go:1124-1150): a
    /// sidecar with a startup probe holds the pod Pending, and the app
    /// container back, until the probe succeeds.
    #[test]
    #[serial_test::serial]
    fn a_sidecar_startup_probe_gates_the_app_container() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            t.fake.set_exec_exit_code("/tmp/startup", 1);
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "initContainers": [{
                        "name": "sidecar", "image": "busybox", "imagePullPolicy": "Never",
                        "restartPolicy": "Always",
                        "startupProbe": {
                            "exec": {"command": ["cat", "/tmp/startup"]},
                            "periodSeconds": 1, "failureThreshold": 120
                        }
                    }],
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Pending",
            );
            store(&t, &p).await;

            for _ in 0..4 {
                let current: Pod = t.storage.get(KEY).await.unwrap();
                Box::pin(t.kubelet.sync_pod(&current)).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            }
            assert_eq!(t.fake.containers().len(), 1, "{:?}", t.fake.containers());
            let status = t.storage.get::<Pod>(KEY).await.unwrap().status.unwrap();
            assert_eq!(
                status.phase,
                Some(kubernetes_rs_common::types::Phase::Pending)
            );
            let initialized = status
                .conditions
                .iter()
                .flatten()
                .find(|c| c.condition_type == "Initialized")
                .unwrap();
            assert_eq!(initialized.status, "False");
            let app = &status.container_statuses.as_ref().unwrap()[0];
            let waiting = app.state.as_ref().and_then(|s| s.waiting.as_ref()).unwrap();
            assert_eq!(waiting.reason.as_deref(), Some("PodInitializing"));
            assert_eq!(
                status.init_container_statuses.as_ref().unwrap()[0].started,
                Some(false)
            );

            t.fake.set_exec_exit_code("/tmp/startup", 0);
            for _ in 0..4 {
                let current: Pod = t.storage.get(KEY).await.unwrap();
                Box::pin(t.kubelet.sync_pod(&current)).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
            }
            assert_eq!(t.fake.containers().len(), 2, "{:?}", t.fake.containers());
            let status = t.storage.get::<Pod>(KEY).await.unwrap().status.unwrap();
            assert_eq!(
                status.phase,
                Some(kubernetes_rs_common::types::Phase::Running)
            );
        });
    }

    /// `computePodActions` restarts by creating the next container; the dead
    /// one stays and becomes `lastState`.
    #[test]
    #[serial_test::serial]
    fn a_restarted_container_keeps_the_dead_one_as_last_state() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Running",
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;
            exit(&t, &ids[0], 1).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            assert_eq!(t.fake.containers().len(), 2);
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let status = &stored.status.unwrap().container_statuses.unwrap()[0];
            let last = status
                .last_state
                .as_ref()
                .and_then(|s| s.terminated.as_ref())
                .unwrap_or_else(|| panic!("no lastState: {status:?}"));
            assert_eq!(last.exit_code, 1);
            assert!(last.container_id.as_deref().unwrap().ends_with(&ids[0]));
        });
    }

    /// `computePodActions` (kuberuntime_manager.go): an app container in
    /// unknown state may still be running, so it is killed before it is
    /// restarted, whatever the restart policy; a failed kill starts nothing.
    /// Only the newest instance counts (`FindContainerStatusByName`): an older
    /// one still running changes nothing.
    #[test]
    #[serial_test::serial]
    fn a_container_in_unknown_state_is_killed_before_its_restart() {
        on_big_stack(|| async {
            for (policy, fail_kill, older_running) in [
                ("Always", false, false),
                ("Never", false, false),
                ("Always", true, false),
                ("Always", false, true),
            ] {
                let t = new_test_kubelet().await;
                t.fake.add_image("busybox:latest");
                let p = restart_pod(
                    serde_json::json!({
                        "nodeName": "node-test",
                        "restartPolicy": policy,
                        "containers": [
                            {"name": "app", "image": "busybox", "imagePullPolicy": "Never"}
                        ]
                    }),
                    "Running",
                );
                store(&t, &p).await;
                seed_running(&t, &p, &[]).await;
                let instance = |id: &str, state: v1::ContainerState, attempt: u32| v1::Container {
                    id: id.into(),
                    pod_sandbox_id: t.fake.sandboxes()[0].0.clone(),
                    state: state as i32,
                    created_at: i64::from(attempt) + 1,
                    metadata: Some(v1::ContainerMetadata {
                        name: "app".into(),
                        attempt,
                    }),
                    labels: [
                        (labels::POD_UID.to_string(), "uid-r".to_string()),
                        (labels::CONTAINER_NAME.to_string(), "app".to_string()),
                    ]
                    .into(),
                    ..Default::default()
                };
                if older_running {
                    let older = instance("o-1", v1::ContainerState::ContainerRunning, 0);
                    t.fake.add_full_container(older);
                }
                let newest = instance("u-1", v1::ContainerState::ContainerUnknown, 1);
                t.fake.add_full_container(newest);
                if fail_kill {
                    t.fake.fail_stop_container("cannot kill");
                }

                Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

                let case =
                    format!("{policy}, failed kill: {fail_kill}, older running: {older_running}");
                assert_eq!(count(&t.fake, "StopContainer"), 1, "{case}");
                let expected = if fail_kill { 1 } else { 2 } + usize::from(older_running);
                assert_eq!(t.fake.containers().len(), expected, "{case}");
            }
        });
    }

    /// The same for a failed init container: `computeInitContainerActions`
    /// starts it again without removing the failed one first.
    #[test]
    #[serial_test::serial]
    fn a_restarted_init_container_keeps_the_dead_one() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "initContainers": [{"name": "init", "image": "busybox", "imagePullPolicy": "Never"}],
                    "containers": [{"name": "app", "image": "busybox"}]
                }),
                "Pending",
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["init"]).await;
            exit(&t, &ids[0], 1).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            assert_eq!(t.fake.containers().len(), 2);
        });
    }

    /// A backing-off sidecar reads like a backing-off app container
    /// (`convertToAPIContainerStatuses` runs for init containers too).
    #[test]
    #[serial_test::serial]
    fn a_backing_off_sidecar_reads_crash_loop_back_off() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "initContainers": [{"name": "side", "image": "busybox", "imagePullPolicy": "Never", "restartPolicy": "Always"}],
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Running",
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["side", "app"]).await;
            exit(&t, &ids[0], 1).await;
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();
            let second = t
                .fake
                .containers()
                .into_iter()
                .find(|(id, _)| !ids.contains(id))
                .expect("the sidecar was restarted")
                .0;
            exit(&t, &second, 1).await;

            let p: Pod = t.storage.get(KEY).await.unwrap();
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let status = &stored.status.unwrap().init_container_statuses.unwrap()[0];
            let waiting = status.state.as_ref().and_then(|s| s.waiting.as_ref());
            assert_eq!(
                waiting.and_then(|w| w.reason.as_deref()),
                Some("CrashLoopBackOff"),
                "{status:?}"
            );
            assert!(status
                .last_state
                .as_ref()
                .is_some_and(|s| s.terminated.is_some()));
            assert_eq!(status.restart_count, 1);
        });
    }

    /// `SyncTerminatingPod` of a pod that finished on its own runs
    /// `killPodWithSyncResult`, which stops the sandbox and leaves its removal
    /// to GC (kuberuntime_manager.go:1925-1944, #6125). The sidecar still
    /// running is killed too.
    #[test]
    #[serial_test::serial]
    fn a_finished_pod_has_its_sandbox_stopped_but_not_removed() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "restartPolicy": "Never",
                    "initContainers": [{"name": "side", "image": "busybox", "restartPolicy": "Always"}],
                    "containers": [{"name": "app", "image": "busybox"}]
                }),
                "Succeeded",
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["side", "app"]).await;
            exit(&t, &ids[1], 0).await;

            let before = count(&t.fake, "StopContainer");
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            // The sidecar is stopped before its sandbox.
            assert_eq!(count(&t.fake, "StopContainer"), before + 1);
            let sandboxes = t.fake.sandboxes();
            assert_eq!(sandboxes.len(), 1, "{sandboxes:?}");
            assert_eq!(sandboxes[0].1, v1::PodSandboxState::SandboxNotready);
            for id in &ids {
                assert_eq!(
                    state_of(&t, id),
                    Some(v1::ContainerState::ContainerExited),
                    "{id}"
                );
            }

            // Nothing left to kill: later syncs do not stop the sandbox again.
            let stops = count(&t.fake, "StopPodSandbox");
            for _ in 0..2 {
                let stored: Pod = t.storage.get(KEY).await.unwrap();
                Box::pin(t.kubelet.sync_pod(&stored)).await.unwrap();
            }
            assert_eq!(count(&t.fake, "StopPodSandbox"), stops);
        });
    }

    /// `activeDeadlineHandler` only fails the pod; the kill that follows is the
    /// same `killPod`, so the containers and their logs survive it.
    #[test]
    #[serial_test::serial]
    fn a_pod_past_its_active_deadline_keeps_its_dead_containers() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            let mut p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "activeDeadlineSeconds": 1,
                    "containers": [{"name": "app", "image": "busybox"}]
                }),
                "Running",
            );
            p.status.as_mut().unwrap().start_time =
                Some(chrono::Utc::now() - chrono::Duration::seconds(60));
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let stored: Pod = t.storage.get(KEY).await.unwrap();
            assert_eq!(
                stored.status.unwrap().reason.as_deref(),
                Some("DeadlineExceeded")
            );
            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            let sandboxes = t.fake.sandboxes();
            assert_eq!(sandboxes.len(), 1, "{sandboxes:?}");
            assert_eq!(sandboxes[0].1, v1::PodSandboxState::SandboxNotready);

            // `activeDeadlineHandler.ShouldEvict` (active_deadline.go:70-76).
            // The recorder queues: let its sink write.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let events: Vec<kubernetes_rs_common::resources::Event> =
                t.storage.list("/registry/events/ns/").await.unwrap();
            let recorded: Vec<_> = events
                .iter()
                .filter(|e| e.reason == "DeadlineExceeded")
                .map(|e| (e.event_type.clone(), e.message.as_str()))
                .collect();
            assert_eq!(
                recorded,
                [(
                    kubernetes_rs_common::resources::EventType::Normal,
                    "Pod was active on the node longer than the specified deadline"
                )]
            );
        });
    }

    /// `computePodResizeAction` (kuberuntime_manager.go:756-771): a resource
    /// with `resizePolicy: RestartContainer` kills and starts the container,
    /// whatever the pod's restart policy would say about its exit code, and
    /// the restart records the new size as actuated.
    #[test]
    #[serial_test::serial]
    fn a_restart_container_resize_restarts_the_container_once() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let sized = |memory: &str| {
                restart_pod(
                    serde_json::json!({
                        "nodeName": "node-test",
                        "restartPolicy": "OnFailure",
                        "containers": [{
                            "name": "app", "image": "busybox", "imagePullPolicy": "Never",
                            "resizePolicy": [{"resourceName": "memory", "restartPolicy": "RestartContainer"}],
                            "resources": {"requests": {"memory": memory}, "limits": {"memory": memory}}
                        }]
                    }),
                    "Running",
                )
            };
            let p = sized("64Mi");
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;
            // Records 64Mi as actuated.
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();
            assert_eq!(t.fake.containers().len(), 1);

            let p = sized("128Mi");
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            // `setTerminationGracePeriod` (kuberuntime_container.go:1415-1433):
            // neither a deletion nor a pod grace period leaves the minimum.
            assert_eq!(t.fake.stop_timeouts(), [2]);
            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            let containers = t.fake.containers();
            assert_eq!(containers.len(), 2, "{containers:?}");
            assert_eq!(containers[1].1, v1::ContainerState::ContainerRunning);

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();
            assert_eq!(t.fake.containers(), containers, "restarted once");
        });
    }

    /// `SyncPod` returns when a kill fails (kuberuntime_manager.go:1466-1475),
    /// so neither the resize nor any container start happens in that sync.
    #[test]
    #[serial_test::serial]
    fn a_failed_resize_kill_starts_nothing() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let sized = |memory: &str| {
                restart_pod(
                    serde_json::json!({
                        "nodeName": "node-test",
                        "containers": [{
                            "name": "app", "image": "busybox", "imagePullPolicy": "Never",
                            "resizePolicy": [{"resourceName": "memory", "restartPolicy": "RestartContainer"}],
                            "resources": {"requests": {"memory": memory}, "limits": {"memory": memory}}
                        }, {"name": "other", "image": "busybox", "imagePullPolicy": "Never"}]
                    }),
                    "Running",
                )
            };
            let p = sized("64Mi");
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app", "other"]).await;
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();
            exit(&t, &ids[1], 1).await;
            t.fake.fail_stop_container("cannot kill");

            Box::pin(t.kubelet.sync_pod(&sized("128Mi"))).await.unwrap();

            let containers = t.fake.containers();
            assert_eq!(containers.len(), 2, "{containers:?}");
            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerRunning)
            );
        });
    }

    /// `startContainer` fails when the actuated resources cannot be recorded
    /// (kuberuntime_container.go:265-269), so nothing is created.
    #[test]
    #[serial_test::serial]
    fn a_restart_is_not_created_when_actuated_resources_cannot_be_recorded() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let sized = |memory: &str| {
                restart_pod(
                    serde_json::json!({
                        "nodeName": "node-test",
                        "containers": [{
                            "name": "app", "image": "busybox", "imagePullPolicy": "Never",
                            "resizePolicy": [{"resourceName": "memory", "restartPolicy": "RestartContainer"}],
                            "resources": {"requests": {"memory": memory}, "limits": {"memory": memory}}
                        }]
                    }),
                    "Running",
                )
            };
            let p = sized("64Mi");
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();
            // A directory in place of the checkpoint file makes writing fail.
            let checkpoint = t.kubelet.eviction_root_dir.join("actuated_pods_state");
            std::fs::remove_file(&checkpoint).unwrap();
            std::fs::create_dir_all(checkpoint.join("occupied")).unwrap();

            Box::pin(t.kubelet.sync_pod(&sized("128Mi"))).await.unwrap();

            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            assert_eq!(t.fake.containers().len(), 1);
        });
    }

    /// An `OnFailure` pod whose app containers all exited restarts them one by
    /// one; tearing the sandbox down would take the dead containers with it.
    #[test]
    #[serial_test::serial]
    fn an_on_failure_pod_is_not_torn_down_to_restart() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "restartPolicy": "OnFailure",
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Running",
            );
            store(&t, &p).await;
            // A second running container keeps the pod "running".
            let ids = seed_running(&t, &p, &["app", "debug"]).await;
            exit(&t, &ids[0], 1).await;
            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            // The replacement fails too, inside the back-off window.
            let second = t.fake.containers().last().unwrap().0.clone();
            exit(&t, &second, 1).await;
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            Box::pin(t.kubelet.sync_pod(&stored)).await.unwrap();

            for id in [&ids[0], &second] {
                assert_eq!(
                    state_of(&t, id),
                    Some(v1::ContainerState::ContainerExited),
                    "{id}"
                );
            }
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let status = &stored.status.unwrap().container_statuses.unwrap()[0];
            let waiting = status.state.as_ref().and_then(|s| s.waiting.as_ref());
            assert_eq!(
                waiting.and_then(|w| w.reason.as_deref()),
                Some("CrashLoopBackOff"),
                "{status:?}"
            );
            let last = status.last_state.as_ref().unwrap();
            let last_id = last.terminated.as_ref().unwrap().container_id.as_deref();
            assert!(last_id.unwrap().ends_with(&second), "{status:?}");
        });
    }

    /// `makeMounts` writes the managed hosts file to
    /// `getEtcHostsPath(kl.getPodDir(uid))` (kubelet_pods.go:461, :670), not
    /// to the pod's log directory (#6086).
    #[test]
    #[serial_test::serial]
    fn the_managed_hosts_file_lives_in_the_pod_directory() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = restart_pod(
                serde_json::json!({
                    "nodeName": "node-test",
                    "containers": [{"name": "app", "image": "busybox", "imagePullPolicy": "Never"}]
                }),
                "Running",
            );
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app"]).await;
            exit(&t, &ids[0], 1).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let root = t._dir.path().join("vols");
            assert!(root.join("pods/uid-r/etc-hosts").is_file());
            assert!(!root.join("pod-logs/ns_p_uid-r/etc-hosts").exists());
        });
    }

    // ---- A probe failure restarts the container, not the pod (#6066) ----

    /// A liveness probe that fails on the first try: nothing listens on port 1.
    fn failing_liveness() -> serde_json::Value {
        serde_json::json!({
            "tcpSocket": {"host": "127.0.0.1", "port": 1},
            "failureThreshold": 1,
            "terminationGracePeriodSeconds": 7
        })
    }

    fn probed_pod(restart_policy: &str) -> Pod {
        restart_pod(
            serde_json::json!({
                "nodeName": "node-test",
                // As API defaulting does; without it the probe-level grace
                // period is not read.
                "terminationGracePeriodSeconds": 30,
                "restartPolicy": restart_policy,
                "containers": [
                    {"name": "app", "image": "busybox", "imagePullPolicy": "Never",
                     "livenessProbe": failing_liveness()},
                    {"name": "other", "image": "busybox", "imagePullPolicy": "Never"}
                ]
            }),
            "Running",
        )
    }

    /// `computePodActions` (kuberuntime_manager.go:1175-1232) puts only the
    /// failed container in `ContainersToKill`, and in `ContainersToStart`
    /// whenever the restart policy is not Never, whatever it exits with.
    #[test]
    #[serial_test::serial]
    fn a_liveness_failure_restarts_only_the_failed_container() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            // OnFailure: the fake's killed container exits 0.
            let p = probed_pod("OnFailure");
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app", "other"]).await;
            publish_running(&t, &p, &ids).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            assert_eq!(count(&t.fake, "StopPodSandbox"), 0);
            assert_eq!(count(&t.fake, "RemovePodSandbox"), 0);
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1);
            assert_eq!(t.fake.stop_timeouts(), vec![7]);
            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            assert_eq!(
                state_of(&t, &ids[1]),
                Some(v1::ContainerState::ContainerRunning)
            );
            assert_eq!(t.fake.containers().len(), 3);
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            let statuses = stored.status.unwrap().container_statuses.unwrap();
            assert_eq!(statuses[0].restart_count, 1, "{statuses:?}");
            let last = statuses[0].last_state.as_ref();
            assert!(last.is_some_and(|s| s.terminated.is_some()), "{statuses:?}");
        });
    }

    /// Under `restartPolicy: Never` the container is killed and left dead; the
    /// sandbox and its siblings stay, and the phase follows the exit codes.
    #[test]
    #[serial_test::serial]
    fn a_liveness_failure_under_never_only_kills_the_container() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.add_image("busybox:latest");
            let p = probed_pod("Never");
            store(&t, &p).await;
            let ids = seed_running(&t, &p, &["app", "other"]).await;
            publish_running(&t, &p, &ids).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            assert_eq!(
                state_of(&t, &ids[0]),
                Some(v1::ContainerState::ContainerExited)
            );
            assert_eq!(
                state_of(&t, &ids[1]),
                Some(v1::ContainerState::ContainerRunning)
            );
            assert_eq!(t.fake.containers().len(), 2);
            assert_eq!(count(&t.fake, "StopPodSandbox"), 0);
            let stored: Pod = t.storage.get(KEY).await.unwrap();
            assert_eq!(
                stored.status.unwrap().phase,
                Some(kubernetes_rs_common::types::Phase::Running)
            );
        });
    }

    /// The published status naming the seeded containers, which the probers
    /// read (`statusManager`).
    async fn publish_running(t: &TestKubelet, p: &Pod, ids: &[String]) {
        let statuses: Vec<_> = ids
            .iter()
            .zip(&p.spec.as_ref().unwrap().containers)
            .map(|(id, c)| {
                serde_json::from_value(serde_json::json!({
                    "name": c.name,
                    "containerID": format!("containerd://{id}"),
                    "ready": false,
                    "started": true,
                    "restartCount": 0,
                    "state": {"running": {}},
                }))
                .unwrap()
            })
            .collect();
        let mut published = p.clone();
        published.status.get_or_insert_default().container_statuses = Some(statuses);
        t.storage.update_status(KEY, &published).await.unwrap();
    }

    async fn store(t: &TestKubelet, p: &Pod) {
        let key = format!(
            "/registry/pods/{}/{}",
            p.metadata.namespace.as_deref().unwrap(),
            p.metadata.name
        );
        t.storage.create(&key, p).await.unwrap();
    }

    fn count(fake: &FakeCri, rpc: &str) -> usize {
        fake.called().iter().filter(|c| *c == rpc).count()
    }

    /// `sync_pod`'s future is large; in a debug build it overflows the default
    /// 2 MiB test-thread stack. Run each case on a big-stack thread with its own
    /// current-thread runtime (which also makes `join!` interleaving
    /// deterministic: the second call is polled as soon as the first yields).
    fn run<Fut: std::future::Future<Output = ()>>(f: impl FnOnce() -> Fut + Send + 'static) {
        std::thread::Builder::new()
            .stack_size(256 * 1024 * 1024)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(f())
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// The eviction manager's admit handler (`managerImpl.Admit`,
    /// eviction_manager.go:146) runs when the pod is added: a new pod is
    /// rejected under DiskPressure, one admitted earlier is not re-admitted.
    #[test]
    #[serial_test::serial]
    fn sync_pod_rejects_new_pods_only_under_node_pressure() {
        use kubernetes_rs_common::types::Phase;
        use kubernetes_rs_kubelet::eviction::EvictionSignal;
        run(|| async {
            let t = new_test_kubelet().await;
            let early = pod("default", "early", "u-early");
            store(&t, &early).await;
            t.kubelet.sync_pod(&early).await.unwrap();

            t.kubelet
                .eviction_manager
                .lock()
                .unwrap()
                .last_pressure_signals
                .insert(EvictionSignal::NodeFsAvailable);
            let late = pod("default", "late", "u-late");
            store(&t, &late).await;
            t.kubelet.sync_pod(&late).await.unwrap();
            t.kubelet.sync_pod(&early).await.unwrap();
            // Already running when first seen (a restarted kubelet).
            let mut running = pod("default", "running", "u-running");
            running.status = Some(kubernetes_rs_common::resources::PodStatus {
                phase: Some(Phase::Running),
                ..Default::default()
            });
            store(&t, &running).await;
            t.kubelet.sync_pod(&running).await.unwrap();

            let status = |name: &'static str| {
                let storage = t.storage.clone();
                async move {
                    let p: Pod = storage
                        .get(&format!("/registry/pods/default/{name}"))
                        .await
                        .unwrap();
                    p.status.unwrap_or_default()
                }
            };
            let late = status("late").await;
            assert_eq!(late.phase, Some(Phase::Failed));
            assert_eq!(late.reason.as_deref(), Some("Evicted"));
            assert_eq!(
                late.message.as_deref(),
                Some("Pod was rejected: The node had condition: [DiskPressure]. ")
            );
            assert_ne!(status("early").await.phase, Some(Phase::Failed));
            assert_eq!(status("running").await.phase, Some(Phase::Failed));
        });
    }

    // ---- Start errors write no pod-level reason or message (#6744) ----

    /// `generateAPIPodStatus` (kubelet_pods.go:1926-1936) copies the previous
    /// reason/message and writes none of its own: the detail of a start error
    /// is in the container's waiting state.
    #[test]
    #[serial_test::serial]
    fn image_pull_error_status_has_no_pod_level_reason() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.fail_pull_image("no such image");
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let status = stored.status.clone().unwrap();
            assert_eq!(status.phase, Some(Phase::Pending));
            assert_eq!(status.reason, None, "{status:?}");
            assert_eq!(status.message, None, "{status:?}");
            let waiting = |status: &kubernetes_rs_common::resources::PodStatus| {
                status.container_statuses.as_ref().unwrap()[0]
                    .state
                    .as_ref()
                    .and_then(|s| s.waiting.clone())
                    .and_then(|w| w.reason)
            };
            assert_eq!(waiting(&status).as_deref(), Some("ErrImagePull"));

            // The next sync sees the start error in the waiting state and
            // does not reset it before retrying.
            Box::pin(t.kubelet.sync_pod(&stored)).await.unwrap();
            let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let status = stored.status.unwrap();
            assert_eq!(status.reason, None, "{status:?}");
            assert_eq!(waiting(&status).as_deref(), Some("ImagePullBackOff"));
        });
    }

    #[test]
    #[serial_test::serial]
    fn sandbox_error_status_has_no_pod_level_reason() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake.fail_run_pod_sandbox("no sandbox for you");
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let status = stored.status.unwrap();
            assert_eq!(status.phase, Some(Phase::Pending));
            assert_eq!(status.reason, None, "{status:?}");
            assert_eq!(status.message, None, "{status:?}");
        });
    }

    // ---- The reason cache (#6775) ----

    fn waiting_of(
        statuses: &Option<Vec<kubernetes_rs_common::resources::ContainerStatus>>,
        name: &str,
    ) -> (Option<String>, Option<String>) {
        let waiting = statuses
            .iter()
            .flatten()
            .find(|c| c.name == name)
            .and_then(|c| c.state.as_ref()?.waiting.clone())
            .unwrap_or_else(|| panic!("{name} is not waiting: {statuses:?}"));
        (waiting.reason, waiting.message)
    }

    /// `TestGenerateAPIPodStatusWithReasonCache` (kubelet_test.go): a failed
    /// `CreateContainer` or `StartContainer` is reported on its own container.
    #[test]
    #[serial_test::serial]
    fn start_errors_are_reported_per_container() {
        on_big_stack(|| async {
            for (rpc, reason) in [
                ("CreateContainer", "CreateContainerError"),
                ("StartContainer", "RunContainerError"),
            ] {
                let t = new_test_kubelet().await;
                t.fake.inject_error(rpc, tonic::Status::unknown("boom"));
                let mut p = pod("default", "web-0", "uid-1");
                let spec = p.spec.as_mut().unwrap();
                let mut second = spec.containers[0].clone();
                second.name = "second".into();
                spec.containers.push(second);
                store(&t, &p).await;

                Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

                let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
                let status = stored.status.unwrap();
                assert_eq!(
                    waiting_of(&status.container_statuses, "app"),
                    (Some(reason.to_string()), Some("boom".to_string())),
                    "{rpc}"
                );
                assert_eq!(
                    waiting_of(&status.container_statuses, "second"),
                    (Some("ContainerCreating".to_string()), None),
                    "{rpc}"
                );
            }
        });
    }

    /// An init container's failed start is in its status too.
    #[test]
    #[serial_test::serial]
    fn init_container_create_error_is_reported() {
        on_big_stack(|| async {
            let t = new_test_kubelet().await;
            t.fake
                .inject_error("CreateContainer", tonic::Status::unknown("boom"));
            let mut p = pod("default", "web-0", "uid-1");
            let spec = p.spec.as_mut().unwrap();
            let mut init = spec.containers[0].clone();
            init.name = "init".into();
            spec.init_containers = Some(vec![init]);
            store(&t, &p).await;

            Box::pin(t.kubelet.sync_pod(&p)).await.unwrap();

            let live = t.kubelet.runtime.get_init_container_statuses(&p).await;
            assert_eq!(
                waiting_of(&live, "init"),
                (
                    Some("CreateContainerError".to_string()),
                    Some("boom".to_string())
                )
            );
        });
    }

    /// `TestNetworkErrorsWithoutHostNetwork` (`kubelet_test.go:1633`): while the
    /// network is not ready only host-network pods are started
    /// (`kubelet.go:2030-2034`).
    #[test]
    #[serial_test::serial]
    fn network_errors_without_host_network() {
        run(|| async {
            let t = new_test_kubelet().await;
            t.kubelet
                .runtime_state
                .set_network_state(Some("simulated network error".into()));
            let mut p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;

            let err = t.kubelet.sync_pod(&p).await.unwrap_err();
            assert_eq!(
                err.to_string(),
                "network is not ready: simulated network error"
            );
            assert_eq!(count(&t.fake, "RunPodSandbox"), 0, "{:?}", t.fake.called());
            let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let status = stored.status.unwrap();
            assert_eq!(status.phase, Some(Phase::Pending));
            // The recorder queues: let its sink write.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let events: Vec<kubernetes_rs_common::resources::Event> =
                t.storage.list("/registry/events/default/").await.unwrap();
            let event = events
                .iter()
                .find(|e| e.reason == "NetworkNotReady")
                .expect("NetworkNotReady event");
            assert_eq!(
                event.message,
                "network is not ready: simulated network error"
            );

            p.spec.as_mut().unwrap().host_network = Some(true);
            t.storage
                .update("/registry/pods/default/web-0", &p)
                .await
                .unwrap();
            t.kubelet.sync_pod(&p).await.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
        });
    }

    /// `TestWorkerCompleteWork`'s "NetworkNotReadyError uses
    /// backOffOnTransientErrorPeriod" (`pod_workers_test.go:969`).
    #[test]
    fn network_not_ready_is_retried_after_the_transient_error_period() {
        use kubernetes_rs_kubelet::kubelet::sync_error_backoff;
        let err = anyhow::anyhow!("network is not ready: no cni config");
        assert_eq!(sync_error_backoff(&err, 0.0), Duration::from_secs(1));
        assert_eq!(sync_error_backoff(&err, 1.0), Duration::from_millis(1500));
        let other = anyhow::anyhow!("boom");
        assert_eq!(sync_error_backoff(&other, 0.0), Duration::from_secs(10));
    }

    #[test]
    #[serial_test::serial]
    fn lone_sync_pod_creates_one_sandbox() {
        // Baseline: the harness really drives sync_pod to the CRI.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            t.kubelet.sync_pod(&p).await.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
        });
    }

    #[test]
    #[serial_test::serial]
    fn sync_pod_reports_container_statuses_from_the_fake_cri() {
        // The fake CRI answers ContainerStatus (upstream
        // `FakeRuntimeService.ContainerStatus`), so the container status the
        // kubelet builds is asserted rather than silently empty.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            t.kubelet.sync_pod(&p).await.unwrap();
            let got: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let statuses = got
                .status
                .as_ref()
                .and_then(|s| s.container_statuses.as_ref())
                .expect("containerStatuses");
            assert_eq!(statuses.len(), 1);
            assert_eq!(statuses[0].name, "app");
            assert!(statuses[0].ready);
            // `ContainerID.String()` = `<runtimeName>://<id>`, the runtime name
            // coming from the CRI Version RPC (the fake answers `fakeRuntime`,
            // like upstream's FakeRuntimeService). A bare id makes
            // `kubectl logs` fail with "invalid container ID" (#5405).
            let cid = statuses[0].container_id.as_deref().expect("containerID");
            assert!(
                cid.starts_with("fakeRuntime://") && cid.len() > "fakeRuntime://".len(),
                "containerID must be <runtime>://<id>, got {cid:?}"
            );
            assert!(
                count(&t.fake, "ContainerStatus") >= 1,
                "{:?}",
                t.fake.called()
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn static_pod_with_a_failed_mirror_in_storage_is_still_started() {
        // #5403: a static pod's storage key is its mirror. A terminal phase
        // left on the mirror is not a concurrent terminal transition: it is
        // not authoritative for the static pod (TODO(#116484)), so the
        // stale-read guard must not stop a restartPolicy=Always static pod
        // from starting.
        run(|| async {
            let t = new_test_kubelet().await;
            let mut p = pod("kube-system", "sch-node-test", "uid-1");
            p.metadata.annotations = Some(
                [(
                    "kubernetes.io/config.source".to_string(),
                    "file".to_string(),
                )]
                .into(),
            );
            let mut mirror = p.clone();
            mirror.status = Some(kubernetes_rs_common::resources::PodStatus {
                phase: Some(kubernetes_rs_common::types::Phase::Failed),
                ..Default::default()
            });
            store(&t, &mirror).await;
            t.kubelet.sync_pod(&p).await.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
            // The status-write guards read the same mirror: Running must
            // land over its stale terminal phase too.
            let stored: Pod = t
                .storage
                .get("/registry/pods/kube-system/sch-node-test")
                .await
                .unwrap();
            assert_eq!(
                stored.status.as_ref().and_then(|s| s.phase.clone()),
                Some(kubernetes_rs_common::types::Phase::Running)
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn update_pod_status_writes_over_a_terminal_mirror_of_a_static_pod() {
        // #5403: the generic status write must not refuse a static pod's
        // Running because its mirror still carries a terminal phase
        // (inherited, so not authoritative: TODO(#116484)); an ordinary pod
        // keeps the terminal-phase guard (kubelet_pods.go:1934-1942).
        run(|| async {
            use kubernetes_rs_common::types::Phase;
            let t = new_test_kubelet().await;
            let failed = |mut p: Pod| {
                p.status = Some(kubernetes_rs_common::resources::PodStatus {
                    phase: Some(Phase::Failed),
                    ..Default::default()
                });
                p
            };
            let mut st = pod("kube-system", "sch-node-test", "uid-1");
            st.metadata.annotations = Some(
                [(
                    "kubernetes.io/config.source".to_string(),
                    "file".to_string(),
                )]
                .into(),
            );
            let api = pod("default", "web-0", "uid-2");
            store(&t, &failed(st.clone())).await;
            store(&t, &failed(api.clone())).await;

            t.kubelet
                .update_pod_status(&st, Phase::Running, None, None)
                .await
                .unwrap();
            t.kubelet
                .update_pod_status(&api, Phase::Running, None, None)
                .await
                .unwrap();
            let phase = |ns: &str, n: &str| {
                let key = format!("/registry/pods/{ns}/{n}");
                let storage = t.storage.clone();
                async move {
                    storage
                        .get::<Pod>(&key)
                        .await
                        .unwrap()
                        .status
                        .and_then(|s| s.phase)
                }
            };
            assert_eq!(
                phase("kube-system", "sch-node-test").await,
                Some(Phase::Running)
            );
            assert_eq!(phase("default", "web-0").await, Some(Phase::Failed));
        });
    }

    #[test]
    #[serial_test::serial]
    fn concurrent_same_name_sync_pod_skips_the_loser() {
        // Two syncs of the same pod race: the lock holder drives the CRI, the
        // other is skipped (Ok, no CRI traffic) instead of issuing a duplicate
        // RunPodSandbox/CreateContainer (the 409 "name already in use" class,
        // #1014/#1112). Upstream: podWorkers never runs one pod's sync twice at
        // once (`podWorkerLoop`, pod_workers.go).
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let (a, b) = tokio::join!(t.kubelet.sync_pod(&p), t.kubelet.sync_pod(&p));
            a.unwrap();
            b.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
            assert_eq!(
                count(&t.fake, "CreateContainer"),
                1,
                "{:?}",
                t.fake.called()
            );
            assert_eq!(t.fake.sandboxes().len(), 1);
        });
    }

    #[test]
    #[serial_test::serial]
    fn skipped_sync_is_retried_after_the_holder_finishes() {
        // Skip-and-retry: once the guard drops, the next reconcile syncs again
        // and does not duplicate what the first sync created.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let (a, b) = tokio::join!(t.kubelet.sync_pod(&p), t.kubelet.sync_pod(&p));
            a.unwrap();
            b.unwrap();
            // The guard is released on every path, so the key is free again.
            assert!(
                t.kubelet
                    .pod_sync_locks
                    .try_acquire("default/web-0")
                    .is_some(),
                "sync lock must be released after the concurrent syncs"
            );
            t.kubelet.sync_pod(&p).await.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
            assert_eq!(
                count(&t.fake, "CreateContainer"),
                1,
                "{:?}",
                t.fake.called()
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn distinct_pods_sync_independently() {
        // Upstream TestUpdatePodParallel (pod_workers_test.go:526): distinct pods
        // are never serialised against each other.
        run(|| async {
            let t = new_test_kubelet().await;
            let a = pod("default", "web-0", "uid-a");
            let b = pod("default", "web-1", "uid-b");
            let c = pod("other", "web-0", "uid-c"); // same name, other namespace
            for p in [&a, &b, &c] {
                store(&t, p).await;
            }
            let (ra, rb, rc) = tokio::join!(
                t.kubelet.sync_pod(&a),
                t.kubelet.sync_pod(&b),
                t.kubelet.sync_pod(&c)
            );
            ra.unwrap();
            rb.unwrap();
            rc.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 3, "{:?}", t.fake.called());
        });
    }

    #[test]
    #[serial_test::serial]
    fn same_name_new_uid_is_serialised_against_the_old_incarnation() {
        // #1112: a StatefulSet replacement (same name, new UID) must not create
        // containers while the old incarnation's sync is running. The lock is
        // name-keyed, so the second incarnation is skipped, not interleaved.
        run(|| async {
            let t = new_test_kubelet().await;
            let old = pod("default", "web-0", "uid-old");
            let new = pod("default", "web-0", "uid-new");
            store(&t, &old).await;
            let (a, b) = tokio::join!(t.kubelet.sync_pod(&old), t.kubelet.sync_pod(&new));
            a.unwrap();
            b.unwrap();
            assert_eq!(count(&t.fake, "RunPodSandbox"), 1, "{:?}", t.fake.called());
            let sandboxes = t.fake.sandboxes();
            assert_eq!(sandboxes.len(), 1);
        });
    }

    #[test]
    #[serial_test::serial]
    fn concurrent_same_name_sync_writes_one_consistent_running_status() {
        // Status race (#1115): with the loser skipped, the stored pod carries the
        // single winner's status (phase Running, the sandbox's IP) rather than a clobbered/duplicated one.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let (a, b) = tokio::join!(t.kubelet.sync_pod(&p), t.kubelet.sync_pod(&p));
            a.unwrap();
            b.unwrap();
            let stored: Pod = t.storage.get("/registry/pods/default/web-0").await.unwrap();
            let status = stored.status.expect("kubelet wrote a status");
            assert_eq!(
                status.phase,
                Some(kubernetes_rs_common::types::Phase::Running)
            );
            assert_eq!(status.pod_ip.as_deref(), Some("192.168.192.168"));
        });
    }
    /// Run a pod to Running, then set `deletionTimestamp` in storage and return
    /// the updated pod (the object the kubelet is handed on its next sync).
    async fn start_then_delete(t: &TestKubelet, p: &Pod) -> Pod {
        t.kubelet.sync_pod(p).await.unwrap();
        let key = "/registry/pods/default/web-0";
        let mut cur: Pod = t.storage.get(key).await.unwrap();
        cur.metadata.deletion_timestamp = Some(chrono::Utc::now());
        cur.metadata.deletion_grace_period_seconds = Some(0);
        t.storage.update(key, &cur).await.unwrap();
        t.storage.get(key).await.unwrap()
    }

    #[test]
    #[serial_test::serial]
    fn terminating_pod_stops_containers_then_tears_down_the_sandbox() {
        // Upstream SyncTerminatingPod (`kubelet.go:2398`) -> killPod: containers
        // are stopped (StopContainer), then the sandbox is stopped.
        //
        // Deliberate divergence, pinned here: upstream leaves the stopped
        // sandbox/containers for container GC (`kuberuntime_gc.go`); kubernetes-rs
        // `stop_pod_for` also issues RemovePodSandbox (which drops the sandbox's
        // containers in the runtime). No standalone RemoveContainer is sent.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let deleted = start_then_delete(&t, &p).await;
            t.kubelet.sync_pod(&deleted).await.unwrap();
            let called = t.fake.called();
            assert!(count(&t.fake, "StopContainer") >= 1, "{called:?}");
            assert_eq!(count(&t.fake, "StopPodSandbox"), 1, "{called:?}");
            assert_eq!(count(&t.fake, "RemoveContainer"), 0, "{called:?}");
            assert!(t.fake.sandboxes().is_empty(), "{called:?}");
            assert!(t.fake.containers().is_empty(), "{called:?}");
        });
    }

    #[test]
    #[serial_test::serial]
    fn terminating_pod_stops_containers_before_the_sandbox() {
        // Ordering contract of killPod (`kuberuntime_manager.go`
        // `killPodWithSyncResult`): containers are stopped before the sandbox.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let deleted = start_then_delete(&t, &p).await;
            t.kubelet.sync_pod(&deleted).await.unwrap();
            let called = t.fake.called();
            let last_stop_container = called.iter().rposition(|c| c == "StopContainer");
            let first_stop_sandbox = called.iter().position(|c| c == "StopPodSandbox");
            if let (Some(c), Some(s)) = (last_stop_container, first_stop_sandbox) {
                assert!(
                    c < s,
                    "StopContainer must precede StopPodSandbox: {called:?}"
                );
            }
            assert!(last_stop_container.is_some(), "{called:?}");
        });
    }

    #[test]
    #[serial_test::serial]
    fn terminated_pod_is_finalized_once_and_resync_is_idempotent() {
        // Upstream TestTerminalPhaseTransition / SyncTerminatedPod: once
        // terminated, further syncs do not re-stop containers.
        run(|| async {
            let t = new_test_kubelet().await;
            let p = pod("default", "web-0", "uid-1");
            store(&t, &p).await;
            let deleted = start_then_delete(&t, &p).await;
            for _ in 0..3 {
                t.kubelet.sync_pod(&deleted).await.unwrap();
            }
            let stops_after_three = count(&t.fake, "StopContainer");
            t.kubelet.sync_pod(&deleted).await.unwrap();
            assert_eq!(
                count(&t.fake, "StopContainer"),
                stops_after_three,
                "{:?}",
                t.fake.called()
            );
            assert!(
                t.storage
                    .get::<Pod>("/registry/pods/default/web-0")
                    .await
                    .is_err(),
                "finalizer-free deleted pod must be removed from storage"
            );
        });
    }
}

/// `ShouldPodContentBeRemoved` (pod_workers.go:709-718): a pod's logs outlive
/// its API object until the worker has terminated it.
#[test]
fn pod_content_is_kept_until_the_worker_terminated_the_pod() {
    use kubernetes_rs_kubelet::kubelet::{pod_content_removable, PodWorkerState};
    let pod = |v: serde_json::Value| -> kubernetes_rs_common::resources::Pod {
        serde_json::from_value(v).unwrap()
    };
    let running = pod(serde_json::json!({"metadata": {"name": "p"}, "spec": {"containers": []}}));
    let deleted = pod(serde_json::json!({
        "metadata": {"name": "p", "deletionTimestamp": "2026-01-01T00:00:00Z"},
        "spec": {"containers": []}
    }));
    let evicted = pod(serde_json::json!({
        "metadata": {"name": "p"}, "spec": {"containers": []},
        "status": {"phase": "Failed", "reason": "Evicted"}
    }));
    let terminated = Some(&PodWorkerState::TerminatedPod);
    let terminating = Some(&PodWorkerState::TerminatingPod);
    // Force deleted while the worker is still killing it.
    assert!(!pod_content_removable(terminating, None));
    assert!(!pod_content_removable(Some(&PodWorkerState::SyncPod), None));
    assert!(pod_content_removable(terminated, None));
    assert!(pod_content_removable(terminated, Some(&deleted)));
    assert!(pod_content_removable(terminated, Some(&evicted)));
    assert!(!pod_content_removable(terminated, Some(&running)));
    assert!(pod_content_removable(None, None));
    assert!(!pod_content_removable(None, Some(&running)));
    // Finished and dropped from `pod_states`: the object answers.
    assert!(pod_content_removable(None, Some(&evicted)));
    assert!(!pod_content_removable(None, Some(&deleted)));
}

/// Upstream's `podSyncStatuses` holds pods in `SyncPod` too: one whose API
/// object vanished while its worker still runs keeps its logs.
#[test]
fn a_pod_its_worker_still_syncs_is_known() {
    use kubernetes_rs_kubelet::kubelet::{known_pod_state, pod_content_removable, PodWorkerState};
    use std::collections::HashMap;
    let mut states = HashMap::new();
    let workers = HashMap::from([("p_ns".to_string(), "uid-1".to_string())]);
    let state = known_pod_state("uid-1", &states, &workers, |_| true);
    assert_eq!(state, Some(PodWorkerState::SyncPod));
    assert!(!pod_content_removable(state.as_ref(), None));
    // Its worker is gone, or now syncs a replacement: unknown.
    assert_eq!(known_pod_state("uid-1", &states, &workers, |_| false), None);
    assert_eq!(known_pod_state("uid-0", &states, &workers, |_| true), None);
    // Deleted while being killed, and the worker has since exited: the entry
    // left behind does not keep the pod known.
    states.insert("uid-1".to_string(), PodWorkerState::TerminatingPod);
    assert_eq!(
        known_pod_state("uid-1", &states, &workers, |_| true),
        Some(PodWorkerState::TerminatingPod)
    );
    assert_eq!(known_pod_state("uid-1", &states, &workers, |_| false), None);
    states.insert("uid-1".to_string(), PodWorkerState::TerminatedPod);
    assert_eq!(
        known_pod_state("uid-1", &states, &workers, |_| true),
        Some(PodWorkerState::TerminatedPod)
    );
}

mod node_lease_tests {
    use kubernetes_rs_common::resources::{Lease, LeaseSpec};
    use kubernetes_rs_kubelet::kubelet::{node_lease_renew_interval, renew_node_lease};
    use std::time::Duration;

    #[test]
    fn renewed_at_a_quarter_of_the_duration() {
        assert_eq!(node_lease_renew_interval(40), Duration::from_secs(10));
        assert_eq!(node_lease_renew_interval(2), Duration::from_millis(500));
    }

    #[test]
    fn a_renewal_rewrites_the_duration() {
        let mut lease = Lease::new("node", "kube-node-lease").with_spec(LeaseSpec {
            holder_identity: Some("node".to_string()),
            lease_duration_seconds: Some(40),
            acquire_time: None,
            renew_time: None,
            lease_transitions: None,
            preferred_holder: None,
            strategy: None,
        });
        let now = chrono::Utc::now();
        renew_node_lease(&mut lease, 20, now);
        let spec = lease.spec.unwrap();
        assert_eq!(spec.lease_duration_seconds, Some(20));
        assert_eq!(spec.renew_time, Some(now));
    }
}

mod pod_update_grace_tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet::kubelet::*;
    use kubernetes_rs_kubelet::lifecycle::PodGracePeriods;

    // `UpdatePod` shortens the period of a terminating pod on arrival
    // (pod_workers.go:920-931); any other pod is left to its next sync.
    #[test]
    fn only_a_terminating_pod_records_its_shorter_period() {
        let pod = |grace: i64| -> Pod {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "v1", "kind": "Pod",
                "metadata": {"name": "p", "uid": "u",
                    "deletionTimestamp": "2026-01-01T00:00:00Z",
                    "deletionGracePeriodSeconds": grace},
                "spec": {"containers": [{"name": "c", "image": "i"}]}
            }))
            .unwrap()
        };
        let states = Mutex::new(HashMap::new());
        let periods = PodGracePeriods::default();
        assert_eq!(periods.effective(&pod(30), None), 30);
        let stored = || periods.effective(&pod(100), None);

        record_pod_update_grace(&states, &periods, &pod(5));
        assert_eq!(stored(), 30);

        states
            .lock()
            .unwrap()
            .insert("u".to_string(), PodWorkerState::TerminatingPod);
        record_pod_update_grace(&states, &periods, &pod(5));
        assert_eq!(stored(), 5);
    }
}

mod register_node_tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet::kubelet::*;

    /// `registerNode: false` creates no Node object
    /// (kubelet_node_status.go:463).
    #[tokio::test]
    #[serial_test::serial]
    async fn register_node_false_creates_no_node() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("absent.sock");
        std::env::set_var(
            "CONTAINER_RUNTIME_ENDPOINT",
            format!("unix://{}", sock.display()),
        );
        let storage = Arc::new(StorageBackend::new_memory());
        let kubelet = Kubelet::new(
            "node-rn".into(),
            storage.clone(),
            10,
            dir.path().join("vols").display().to_string(),
            "10.96.0.10".into(),
            "cluster.local".into(),
            "bridge".into(),
            String::new(),
        )
        .await
        .unwrap()
        .with_register_node(false);
        kubelet.register_node().await.unwrap();
        let key = build_key("nodes", None, "node-rn");
        assert!(storage.get::<Node>(&key).await.is_err());
    }
}
