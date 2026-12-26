//! Unit tests moved from `src/config.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use anyhow::{Context, Result};
    pub use serde::{Deserialize, Serialize};
    pub use std::path::{Path, PathBuf};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_kubelet_runtime::config::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    /// A standard upstream KubeletConfiguration (as k0s emits it) carries
    /// metav1.Duration strings. Issue #1579.
    #[test]
    fn test_from_file_accepts_go_duration_strings() {
        let yaml = "apiVersion: kubelet.config.k8s.io/v1beta1\n\
                    kind: KubeletConfiguration\n\
                    syncFrequency: 1m30s\n\
                    fileCheckFrequency: 0s\n\
                    cpuManagerReconcilePeriod: 0s\n";
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();
        let loaded = KubeletConfiguration::from_file(file.path()).unwrap();
        assert_eq!(loaded.sync_frequency, Some(90_000_000_000));
    }

    #[test]
    #[serial_test::serial]
    fn test_webhook_ttls_and_crashloop_max_defaults_and_parse() {
        let s = std::time::Duration::from_secs;
        let d = KubeletConfiguration::default();
        assert_eq!(d.effective_authentication_webhook_cache_ttl(), s(120));
        assert_eq!(
            d.effective_authorization_webhook_cache_authorized_ttl(),
            s(300)
        );
        assert_eq!(
            d.effective_authorization_webhook_cache_unauthorized_ttl(),
            s(30)
        );
        assert_eq!(d.effective_max_container_restart_period(), s(300));

        let yaml = "authentication:\n  webhook:\n    cacheTTL: 10s\nauthorization:\n  webhook:\n    cacheAuthorizedTTL: 1m\n    cacheUnauthorizedTTL: 5s\ncrashLoopBackOff:\n  maxContainerRestartPeriod: 45s\n";
        let c: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
        c.validate().unwrap();
        assert_eq!(c.effective_authentication_webhook_cache_ttl(), s(10));
        assert_eq!(
            c.effective_authorization_webhook_cache_authorized_ttl(),
            s(60)
        );
        assert_eq!(
            c.effective_authorization_webhook_cache_unauthorized_ttl(),
            s(5)
        );
        assert_eq!(c.effective_max_container_restart_period(), s(45));
    }

    /// validation.go:226-228 + defaults.go:311-315 with the gate off.
    #[test]
    #[serial_test::serial]
    fn test_crashloop_max_gate_off() {
        use kubernetes_rs_common::feature_gates::{with_feature, Feature};
        let _g = with_feature(Feature::KubeletCrashLoopBackOffMax, false);
        let set: KubeletConfiguration =
            serde_yaml::from_str("crashLoopBackOff:\n  maxContainerRestartPeriod: 45s\n").unwrap();
        assert_eq!(
            set.validate().unwrap_err().to_string(),
            "invalid configuration: FeatureGate KubeletCrashLoopBackOffMax not enabled, CrashLoopBackOff.MaxContainerRestartPeriod must not be set"
        );
        let unset = KubeletConfiguration::default();
        unset.validate().unwrap();
        assert_eq!(unset.effective_max_container_restart_period_gated(), None);
    }

    /// validation_test.go:397-418 (too low / too high) and the 1s/300s bounds.
    /// Reads the process-global KubeletCrashLoopBackOffMax gate, which
    /// `test_crashloop_max_gate_off` (and kubelet.rs's gate matrix) flip: must
    /// be serial or plain `cargo test` (one process) sees the gate off.
    #[test]
    #[serial_test::serial]
    fn test_crashloop_max_validation_range() {
        let mk = |y: &str| serde_yaml::from_str::<KubeletConfiguration>(y).unwrap();
        let low = mk("crashLoopBackOff:\n  maxContainerRestartPeriod: 0s\n");
        assert_eq!(
            low.validate().unwrap_err().to_string(),
            "invalid configuration: CrashLoopBackOff.MaxContainerRestartPeriod (got: 0 seconds) must be set between 1s and 300s"
        );
        let high = mk("crashLoopBackOff:\n  maxContainerRestartPeriod: 301s\n");
        assert_eq!(
            high.validate().unwrap_err().to_string(),
            "invalid configuration: CrashLoopBackOff.MaxContainerRestartPeriod (got: 301 seconds) must be set between 1s and 300s"
        );
        mk("crashLoopBackOff:\n  maxContainerRestartPeriod: 1s\n")
            .validate()
            .unwrap();
        mk("crashLoopBackOff:\n  maxContainerRestartPeriod: 300s\n")
            .validate()
            .unwrap();
    }

    /// `ValidateKubeletConfiguration` image GC rules (validation.go:87-103) and
    /// the v1beta1 defaults (defaults.go:156-162).
    #[test]
    fn test_image_gc_config_defaults_and_validation() {
        let d = KubeletConfiguration::default();
        assert_eq!(d.effective_image_gc_high_threshold_percent(), 85);
        assert_eq!(d.effective_image_gc_low_threshold_percent(), 80);
        assert_eq!(
            d.effective_image_maximum_gc_age(),
            std::time::Duration::ZERO
        );
        d.validate().unwrap();

        let mk = |y: &str| serde_yaml::from_str::<KubeletConfiguration>(y).unwrap();
        let c = mk("imageGCHighThresholdPercent: 90\nimageGCLowThresholdPercent: 70\nimageMaximumGCAge: 10m\n");
        assert_eq!(c.effective_image_gc_high_threshold_percent(), 90);
        assert_eq!(c.effective_image_gc_low_threshold_percent(), 70);
        assert_eq!(
            c.effective_image_maximum_gc_age(),
            std::time::Duration::from_secs(600)
        );
        c.validate().unwrap();

        assert_eq!(
            mk("imageGCHighThresholdPercent: 101\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: imageGCHighThresholdPercent (--image-gc-high-threshold) 101 must be between 0 and 100, inclusive"
        );
        assert_eq!(
            mk("imageGCLowThresholdPercent: -1\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: imageGCLowThresholdPercent (--image-gc-low-threshold) -1 must be between 0 and 100, inclusive"
        );
        assert_eq!(
            mk("imageGCHighThresholdPercent: 80\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: imageGCLowThresholdPercent (--image-gc-low-threshold) 80 must be less than imageGCHighThresholdPercent (--image-gc-high-threshold) 80"
        );
        assert_eq!(
            mk("imageMaximumGCAge: 1m\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: imageMaximumGCAge 1m0s must be greater than imageMinimumGCAge 2m0s"
        );
    }

    /// `validation_test.go` "specify CPUCFSQuotaPeriod without enabling
    /// CPUCFSQuotaPeriod" and "invalid CPUCFSQuotaPeriod", and the gate of
    /// `calculateLinuxResources` (kuberuntime_container_linux.go:300).
    #[test]
    fn cpu_cfs_fields_are_read_and_validated() {
        let mk = |yaml: &str| -> KubeletConfiguration {
            serde_yaml::from_str(&format!(
                "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n{yaml}"
            ))
            .unwrap()
        };
        assert_eq!(
            mk("cpuCFSQuotaPeriod: 200ms\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: cpuCFSQuotaPeriod (--cpu-cfs-quota-period) {200ms} requires feature gate CustomCPUCFSQuotaPeriod"
        );
        assert_eq!(
            mk("featureGates: {CustomCPUCFSQuotaPeriod: true}\ncpuCFSQuotaPeriod: 2s\n")
                .validate()
                .unwrap_err()
                .to_string(),
            "invalid configuration: cpuCFSQuotaPeriod (--cpu-cfs-quota-period) {2s} must be between 1ms and 1sec, inclusive"
        );
        mk("featureGates: {CustomCPUCFSQuotaPeriod: true}\ncpuCFSQuotaPeriod: 25ms\n")
            .validate()
            .unwrap();
        let off = mk("cpuCFSQuota: false\n").effective_cpu_cfs();
        assert!(!off.quota);
        let default = KubeletConfiguration::default().effective_cpu_cfs();
        assert!(default.quota);
        assert_eq!(default.period_us, 100_000);
    }

    #[test]
    fn test_upstream_duration_fields_and_defaults() {
        // Defaults per SetDefaults_KubeletConfiguration (defaults.go).
        let d = KubeletConfiguration::default();
        let s = std::time::Duration::from_secs;
        assert_eq!(d.effective_sync_frequency(), s(60));
        assert_eq!(d.effective_file_check_frequency(), s(20));
        assert_eq!(d.effective_http_check_frequency(), s(20));
        assert_eq!(d.effective_streaming_connection_idle_timeout(), s(4 * 3600));
        assert_eq!(d.effective_node_status_update_frequency(), s(10));
        assert_eq!(d.effective_node_status_report_frequency(), s(300));
        assert_eq!(d.effective_image_minimum_gc_age(), s(120));
        assert_eq!(d.effective_volume_stats_agg_period(), s(60));
        assert_eq!(d.effective_cpu_manager_reconcile_period(), s(10));
        assert_eq!(d.effective_runtime_request_timeout(), s(120));
        assert_eq!(d.effective_eviction_pressure_transition_period(), s(300));
        assert_eq!(d.effective_container_log_monitor_interval(), s(10));
        assert_eq!(
            d.effective_cpu_cfs_quota_period(),
            std::time::Duration::from_millis(100)
        );

        let yaml = "fileCheckFrequency: 5s\nhttpCheckFrequency: 1m\n\
                    nodeStatusUpdateFrequency: 4s\nstreamingConnectionIdleTimeout: 30m\n\
                    imageMinimumGCAge: 0s\ncpuCFSQuotaPeriod: 50ms\n\
                    shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 10s\n";
        let u: KubeletConfiguration =
            serde_yaml::from_str("staticPodURL: http://x/p\nstaticPodURLHeader:\n  X-A: [a, b]\n")
                .unwrap();
        assert_eq!(u.static_pod_url.as_deref(), Some("http://x/p"));
        assert_eq!(u.static_pod_url_header.unwrap()["X-A"], ["a", "b"]);
        // Loaded from a file: its zeros are defaulted on the way in.
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(yaml.as_bytes()).unwrap();
        let c = KubeletConfiguration::parse_file(file.path()).unwrap();
        assert_eq!(c.effective_file_check_frequency(), s(5));
        assert_eq!(c.effective_http_check_frequency(), s(60));
        assert_eq!(c.effective_streaming_connection_idle_timeout(), s(1800));
        assert_eq!(c.effective_image_minimum_gc_age(), s(120));
        assert_eq!(c.effective_node_status_report_frequency(), s(4));
        assert_eq!(
            c.effective_cpu_cfs_quota_period(),
            std::time::Duration::from_millis(50)
        );
        assert_eq!(c.effective_shutdown_grace_period(), Some(s(30)));
        assert_eq!(
            c.effective_shutdown_grace_period_critical_pods(),
            Some(s(10))
        );
        assert!(serde_yaml::from_str::<KubeletConfiguration>("fileCheckFrequency: 5\n").is_err());
    }

    #[test]
    fn test_runtime_sync_frequency_default_stays_10s() {
        let rc = RuntimeConfig::build(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            "n".into(),
            vec!["http://localhost:2379".to_string()],
        )
        .unwrap();
        assert_eq!(rc.sync_frequency, 10);
    }

    #[test]
    fn test_sync_frequency_zero_means_unset_and_subsecond_rounds_up() {
        // Upstream SetDefaults_KubeletConfiguration: zero => default.
        let yaml = "syncFrequency: 0s\n";
        let cfg: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.sync_frequency_secs(), None);
        let cfg: KubeletConfiguration = serde_yaml::from_str("syncFrequency: 500ms\n").unwrap();
        assert_eq!(cfg.sync_frequency_secs(), Some(1));
    }

    #[test]
    fn test_sync_frequency_numeric_rejected_and_serialized_as_go_string() {
        // metav1.Duration.UnmarshalJSON only accepts strings.
        assert!(serde_yaml::from_str::<KubeletConfiguration>("syncFrequency: 15\n").is_err());
        let cfg = KubeletConfiguration {
            sync_frequency: Some(90_000_000_000),
            ..Default::default()
        };
        assert!(serde_yaml::to_string(&cfg)
            .unwrap()
            .contains("syncFrequency: 1m30s"));
    }

    #[test]
    fn test_default_config() {
        let config = KubeletConfiguration::default();
        assert_eq!(config.api_version, "kubelet.config.k8s.io/v1beta1");
        assert_eq!(config.kind, "KubeletConfiguration");
    }

    #[test]
    fn test_config_validation() {
        let mut config = KubeletConfiguration::default();
        assert!(config.validate().is_ok());

        // Invalid API version
        config.api_version = "v1".to_string();
        assert!(config.validate().is_err());

        // Reset
        config.api_version = "kubelet.config.k8s.io/v1beta1".to_string();

        // Invalid kind
        config.kind = "Pod".to_string();
        assert!(config.validate().is_err());

        // Reset
        config.kind = "KubeletConfiguration".to_string();

        // Invalid sync frequency
        config.sync_frequency = Some(0);
        assert!(config.validate().is_ok());

        // Reset
        config.sync_frequency = Some(10_000_000_000);

        // Invalid log level
        config.log_level = Some("invalid".to_string());
        assert!(config.validate().is_err());

        // Valid log level
        config.log_level = Some("debug".to_string());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_file_roundtrip() {
        let config = KubeletConfiguration {
            api_version: "kubelet.config.k8s.io/v1beta1".to_string(),
            kind: "KubeletConfiguration".to_string(),
            root_dir: Some("/var/lib/kubelet".to_string()),
            volume_dir: Some("/var/lib/kubelet/volumes".to_string()),
            volume_plugin_dir: Some(
                "/usr/libexec/kubernetes/kubelet-plugins/volume/exec".to_string(),
            ),
            sync_frequency: Some(15_000_000_000),
            port: Some(10250),
            log_level: Some("info".to_string()),
            cluster_service_cidr: Some("10.96.0.0/12".to_string()),
            ..Default::default()
        };

        // Write to temp file
        let mut file = NamedTempFile::new().unwrap();
        let yaml = serde_yaml::to_string(&config).unwrap();
        file.write_all(yaml.as_bytes()).unwrap();

        // Read back
        let loaded = KubeletConfiguration::from_file(file.path()).unwrap();

        assert_eq!(loaded.api_version, config.api_version);
        assert_eq!(loaded.kind, config.kind);
        assert_eq!(loaded.root_dir, config.root_dir);
        assert_eq!(loaded.volume_dir, config.volume_dir);
        assert_eq!(loaded.sync_frequency, config.sync_frequency);
        assert_eq!(loaded.port, config.port);
        assert_eq!(loaded.log_level, config.log_level);
    }

    #[test]
    fn test_runtime_config_precedence() {
        use tempfile::tempdir;

        // Create temp directories for testing
        let tmp_dir = tempdir().unwrap();
        let cli_root = tmp_dir.path().join("cli/root");
        let cli_volumes = tmp_dir.path().join("cli/volumes");
        let config_root = tmp_dir.path().join("config/root");
        let config_volumes = tmp_dir.path().join("config/volumes");

        // CLI values should take precedence
        let runtime = RuntimeConfig::build(
            Some(cli_root.to_str().unwrap().to_string()),
            Some(cli_volumes.to_str().unwrap().to_string()),
            None,
            Some(20),
            Some(9090),
            Some("debug".to_string()),
            Some(KubeletConfiguration {
                root_dir: Some(config_root.to_str().unwrap().to_string()),
                volume_dir: Some(config_volumes.to_str().unwrap().to_string()),
                sync_frequency: Some(30_000_000_000),
                ..Default::default()
            }),
            "test-node".to_string(),
            vec!["http://localhost:2379".to_string()],
        )
        .unwrap();

        assert_eq!(runtime.root_dir, cli_root);
        assert_eq!(runtime.volume_dir, cli_volumes);
        assert_eq!(runtime.sync_frequency, 20);
        assert_eq!(runtime.port, 9090);
        assert_eq!(runtime.log_level, "debug");
    }

    #[test]
    fn test_runtime_config_defaults() {
        let runtime = RuntimeConfig::build(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            "test-node".to_string(),
            vec!["http://localhost:2379".to_string()],
        )
        .unwrap();

        assert_eq!(runtime.sync_frequency, 10);
        assert_eq!(runtime.port, 10250);
        assert_eq!(runtime.log_level, "info");
        assert!(runtime.volume_dir.ends_with("volumes"));
    }

    #[test]
    fn test_runtime_config_validation() {
        // Empty node name should fail
        let result = RuntimeConfig::build(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            "".to_string(),
            vec!["http://localhost:2379".to_string()],
        );
        assert!(result.is_err());

        // Empty etcd endpoints should fail
        let result = RuntimeConfig::build(
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            "test-node".to_string(),
            vec![],
        );
        assert!(result.is_err());
    }

    // --- Resource management fields (upstream: pkg/kubelet/apis/config/validation/validation.go) ---

    #[test]
    fn test_resource_management_defaults_and_effective_accessors() {
        let config = KubeletConfiguration::default();
        assert_eq!(config.effective_cpu_manager_policy(), "none");
        assert_eq!(config.effective_memory_manager_policy(), "None");
        assert_eq!(config.effective_topology_manager_policy(), "none");
        assert_eq!(config.effective_topology_manager_scope(), "container");
        assert!(config.effective_cgroups_per_qos());
        assert_eq!(config.effective_cgroup_driver(), "cgroupfs");
        assert_eq!(
            config.effective_enforce_node_allocatable(),
            vec!["pods".to_string()]
        );
        assert!(config.reserved_memory.is_empty());
        assert_eq!(config.topology_manager_policy_options, None);
        assert_eq!(config.cpu_manager_policy_options, None);
        assert_eq!(config.qos_reserved, None);
        assert_eq!(config.reserved_system_cpus, None);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_empty_strings_receive_upstream_defaults() {
        // v1beta1/defaults.go: `== ""` checks, so Some("") defaults like None.
        let config = KubeletConfiguration {
            cpu_manager_policy: Some(String::new()),
            memory_manager_policy: Some(String::new()),
            topology_manager_policy: Some(String::new()),
            topology_manager_scope: Some(String::new()),
            cgroup_driver: Some(String::new()),
            ..Default::default()
        };
        assert_eq!(config.effective_cpu_manager_policy(), "none");
        assert_eq!(config.effective_memory_manager_policy(), "None");
        assert_eq!(config.effective_topology_manager_policy(), "none");
        assert_eq!(config.effective_topology_manager_scope(), "container");
        assert_eq!(config.effective_cgroup_driver(), "cgroupfs");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validation_accumulates_all_errors() {
        // Upstream returns an aggregate of every failure, not the first.
        let config = KubeletConfiguration {
            topology_manager_policy: Some("bogus".to_string()),
            topology_manager_scope: Some("bogus".to_string()),
            system_cgroups: Some("/system".to_string()),
            ..Default::default()
        };
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.starts_with('[') && msg.ends_with(']'), "{msg}");
        assert!(msg.contains("topologyManagerPolicy"), "{msg}");
        assert!(msg.contains("topologyManagerScope"), "{msg}");
        assert!(
            msg.contains("cgroupRoot (--cgroup-root) was not specified"),
            "{msg}"
        );
    }

    #[test]
    fn test_system_cgroups_requires_cgroup_root() {
        // validation.go:69-71.
        let config = KubeletConfiguration {
            system_cgroups: Some("/system".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("cgroupRoot (--cgroup-root) was not specified"),
            "{err}"
        );

        let config = KubeletConfiguration {
            system_cgroups: Some("/system".to_string()),
            cgroup_root: Some(String::new()),
            ..Default::default()
        };
        assert!(config.validate().is_err());

        let config = KubeletConfiguration {
            system_cgroups: Some("/system".to_string()),
            cgroup_root: Some("/".to_string()),
            ..Default::default()
        };
        assert!(config.validate().is_ok());

        let config = KubeletConfiguration {
            system_cgroups: Some(String::new()),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_resource_management_topology_policy_and_scope_enum_validation() {
        let config = KubeletConfiguration {
            topology_manager_policy: Some("bogus".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("topologyManagerPolicy"), "{err}");

        let config = KubeletConfiguration {
            topology_manager_scope: Some("bogus".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("topologyManagerScope"), "{err}");

        for policy in ["none", "best-effort", "restricted", "single-numa-node"] {
            let config = KubeletConfiguration {
                topology_manager_policy: Some(policy.to_string()),
                ..Default::default()
            };
            assert!(config.validate().is_ok(), "policy {policy}");
        }
        for scope in ["container", "pod"] {
            let config = KubeletConfiguration {
                topology_manager_scope: Some(scope.to_string()),
                ..Default::default()
            };
            assert!(config.validate().is_ok(), "scope {scope}");
        }
    }

    #[test]
    fn test_enforce_node_allocatable_validation() {
        // Valid composite.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec![
                "pods".to_string(),
                "system-reserved".to_string(),
                "kube-reserved".to_string(),
            ]),
            system_reserved_cgroup: Some("/sys/fs/cgroup/system".to_string()),
            kube_reserved_cgroup: Some("/sys/fs/cgroup/kube".to_string()),
            ..Default::default()
        };
        assert!(config.validate().is_ok());

        // system-reserved + system-reserved-compressible conflict.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec![
                "system-reserved".to_string(),
                "system-reserved-compressible".to_string(),
            ]),
            system_reserved_cgroup: Some("/sys/fs/cgroup/system".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("cannot be specified together"),
            "{err}"
        );

        // kube-reserved + kube-reserved-compressible conflict.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec![
                "kube-reserved".to_string(),
                "kube-reserved-compressible".to_string(),
            ]),
            kube_reserved_cgroup: Some("/sys/fs/cgroup/kube".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("cannot be specified together"),
            "{err}"
        );

        // Duplicated enforcement.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec!["pods".to_string(), "pods".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("duplicated enforcements"), "{err}");

        // Unknown option.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec!["nonsense".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("option"), "{err}");

        // "none" combined with other enforcements.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec!["none".to_string(), "pods".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("may not contain additional enforcements"),
            "{err}"
        );

        // system-reserved requires systemReservedCgroup.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec!["system-reserved".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("systemReservedCgroup"), "{err}");

        // kube-reserved requires kubeReservedCgroup.
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec!["kube-reserved".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("kubeReservedCgroup"), "{err}");

        // cgroupsPerQOS must be true when pods enforced.
        let config = KubeletConfiguration {
            cgroups_per_qos: Some(false),
            enforce_node_allocatable: Some(vec!["pods".to_string()]),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("cgroupsPerQOS"), "{err}");

        // "none" alone passes even with cgroupsPerQOS false.
        let config = KubeletConfiguration {
            cgroups_per_qos: Some(false),
            enforce_node_allocatable: Some(vec!["none".to_string()]),
            ..Default::default()
        };
        assert!(config.validate().is_ok());

        // Explicit empty list is kept verbatim and passes (no defaults applied).
        let config = KubeletConfiguration {
            enforce_node_allocatable: Some(vec![]),
            ..Default::default()
        };
        assert_eq!(
            config.effective_enforce_node_allocatable(),
            Vec::<String>::new()
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_reserved_system_cpus_validation() {
        // Valid single values and ranges pass.
        for cpus in ["0", "0-4", "0,1,4-6", "1-1", ""] {
            let config = KubeletConfiguration {
                reserved_system_cpus: Some(cpus.to_string()),
                ..Default::default()
            };
            assert!(config.validate().is_ok(), "cpus {cpus:?}");
        }

        // Invalid cpuset string.
        let config = KubeletConfiguration {
            reserved_system_cpus: Some("abc".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("reservedSystemCPUs"), "{err}");

        // Inverted range.
        let config = KubeletConfiguration {
            reserved_system_cpus: Some("4-2".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("reservedSystemCPUs"), "{err}");

        // ReservedSystemCPUs conflicts with systemReservedCgroup.
        let config = KubeletConfiguration {
            reserved_system_cpus: Some("0-1".to_string()),
            system_reserved_cgroup: Some("/sys/fs/cgroup/system".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("reservedSystemCPUs"), "{err}");

        // ReservedSystemCPUs conflicts with kubeReservedCgroup.
        let config = KubeletConfiguration {
            reserved_system_cpus: Some("0-1".to_string()),
            kube_reserved_cgroup: Some("/sys/fs/cgroup/kube".to_string()),
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("reservedSystemCPUs"), "{err}");
    }

    #[test]
    fn test_reserved_memory_validation() {
        use kubernetes_rs_kubelet_runtime::config::MemoryReservation;

        // Valid reservation passes.
        let config = KubeletConfiguration {
            reserved_memory: vec![MemoryReservation {
                numa_node: 0,
                limits: Some(std::collections::HashMap::from([
                    ("memory".to_string(), "1Gi".to_string()),
                    ("hugepages-1Gi".to_string(), "4Gi".to_string()),
                ])),
            }],
            ..Default::default()
        };
        assert!(config.validate().is_ok());

        // Unsupported resource type.
        let config = KubeletConfiguration {
            reserved_memory: vec![MemoryReservation {
                numa_node: 0,
                limits: Some(std::collections::HashMap::from([(
                    "cpu".to_string(),
                    "1Gi".to_string(),
                )])),
            }],
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("not supported"), "{err}");

        // Zero value.
        let config = KubeletConfiguration {
            reserved_memory: vec![MemoryReservation {
                numa_node: 0,
                limits: Some(std::collections::HashMap::from([(
                    "memory".to_string(),
                    "0".to_string(),
                )])),
            }],
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("may not be zero"), "{err}");

        // Duplicate per-NUMA-node resource.
        let config = KubeletConfiguration {
            reserved_memory: vec![
                MemoryReservation {
                    numa_node: 0,
                    limits: Some(std::collections::HashMap::from([(
                        "memory".to_string(),
                        "1Gi".to_string(),
                    )])),
                },
                MemoryReservation {
                    numa_node: 0,
                    limits: Some(std::collections::HashMap::from([(
                        "memory".to_string(),
                        "2Gi".to_string(),
                    )])),
                },
            ],
            ..Default::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("duplicate"), "{err}");

        // Distinct NUMA nodes with the same resource are fine.
        let config = KubeletConfiguration {
            reserved_memory: vec![
                MemoryReservation {
                    numa_node: 0,
                    limits: Some(std::collections::HashMap::from([(
                        "memory".to_string(),
                        "1Gi".to_string(),
                    )])),
                },
                MemoryReservation {
                    numa_node: 1,
                    limits: Some(std::collections::HashMap::from([(
                        "memory".to_string(),
                        "1Gi".to_string(),
                    )])),
                },
            ],
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_resource_management_yaml_roundtrip() {
        let yaml = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
                    cpuManagerPolicy: static\n\
                    cpuManagerPolicyOptions:\n  enforceCpuManagerPolicy: static\n\
                    memoryManagerPolicy: Static\n\
                    topologyManagerPolicy: restricted\n\
                    topologyManagerScope: pod\n\
                    topologyManagerPolicyOptions:\n  enforceInterestingNodes: \"true\"\n\
                    reservedSystemCPUs: \"0-4\"\n\
                    reservedMemory:\n  - numaNode: 0\n    limits:\n      memory: 1024Mi\n      hugepages-1Gi: 4Gi\n\
                    qosReserved:\n  memory: \"50%\"\n\
                    enforceNodeAllocatable:\n  - pods\n\
                    kubeletCgroups: /sys/fs/cgroup/kubelet\n\
                    systemCgroups: /sys/fs/cgroup/system\n\
                    cgroupRoot: /\n\
                    cgroupsPerQOS: true\n\
                    cgroupDriver: cgroupfs\n";
        let config: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.cpu_manager_policy.as_deref(), Some("static"));
        assert_eq!(
            config.cpu_manager_policy_options.as_ref().unwrap()["enforceCpuManagerPolicy"],
            "static"
        );
        assert_eq!(config.memory_manager_policy.as_deref(), Some("Static"));
        assert_eq!(
            config.topology_manager_policy.as_deref(),
            Some("restricted")
        );
        assert_eq!(config.topology_manager_scope.as_deref(), Some("pod"));
        assert_eq!(
            config.topology_manager_policy_options.as_ref().unwrap()["enforceInterestingNodes"],
            "true"
        );
        assert_eq!(config.reserved_system_cpus.as_deref(), Some("0-4"));
        assert_eq!(config.qos_reserved.as_ref().unwrap()["memory"], "50%");
        assert_eq!(
            config.effective_enforce_node_allocatable(),
            vec!["pods".to_string()]
        );
        assert_eq!(
            config.kubelet_cgroups.as_deref(),
            Some("/sys/fs/cgroup/kubelet")
        );
        assert_eq!(
            config.system_cgroups.as_deref(),
            Some("/sys/fs/cgroup/system")
        );
        assert_eq!(config.cgroups_per_qos, Some(true));
        assert_eq!(config.cgroup_driver.as_deref(), Some("cgroupfs"));
        assert_eq!(config.reserved_memory.len(), 1);
        assert_eq!(config.reserved_memory[0].numa_node, 0);
        assert_eq!(
            config.reserved_memory[0].limits.as_ref().unwrap()["memory"],
            "1024Mi"
        );
        assert!(config.validate().is_ok());

        let serialized = serde_yaml::to_string(&config).unwrap();
        assert!(
            serialized.contains("reservedSystemCPUs: 0-4"),
            "{serialized}"
        );
        assert!(serialized.contains("cgroupsPerQOS: true"), "{serialized}");
        // Canonicalization: 1024Mi re-encodes as 1Gi.
        assert!(serialized.contains("memory: 1Gi"), "{serialized}");

        let round_tripped: KubeletConfiguration = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(
            round_tripped.reserved_memory[0].limits.as_ref().unwrap()["memory"],
            "1Gi"
        );
        assert!(round_tripped.validate().is_ok());
    }

    #[test]
    fn test_qos_reserved_stored_verbatim_no_validation() {
        // QoSReserved is Alpha-gated and upstream does not validate it.
        let config = KubeletConfiguration {
            qos_reserved: Some(std::collections::HashMap::from([(
                "memory".to_string(),
                "not-a-number".to_string(),
            )])),
            ..Default::default()
        };
        assert!(config.validate().is_ok());
    }

    /// Go `omitempty` drops empty strings and empty slices: the new image
    /// pull credential fields must not serialize when empty (types.go:171,176).
    #[test]
    fn test_image_pull_verification_fields_omit_empty() {
        let config = KubeletConfiguration {
            image_pull_credentials_verification_policy: Some(String::new()),
            preloaded_images_verification_allowlist: Some(vec![]),
            ..Default::default()
        };
        let v = serde_json::to_value(&config).unwrap();
        assert!(v.get("imagePullCredentialsVerificationPolicy").is_none());
        assert!(v.get("preloadedImagesVerificationAllowlist").is_none());

        let config = KubeletConfiguration {
            image_pull_credentials_verification_policy: Some("AlwaysVerify".to_string()),
            preloaded_images_verification_allowlist: Some(vec!["docker.io/*".to_string()]),
            ..Default::default()
        };
        let v = serde_json::to_value(&config).unwrap();
        assert_eq!(v["imagePullCredentialsVerificationPolicy"], "AlwaysVerify");
        assert_eq!(v["preloadedImagesVerificationAllowlist"][0], "docker.io/*");
    }

    // validation.go:150-152; the case of validation_test.go:316.
    #[test]
    fn validate_server_tls_bootstrap_requires_its_feature_gate() {
        let parse = |gate: bool| -> KubeletConfiguration {
            serde_yaml::from_str(&format!(
                "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nserverTLSBootstrap: true\nfeatureGates:\n  RotateKubeletServerCertificate: {gate}\n",
            ))
            .unwrap()
        };
        assert!(parse(true).server_tls_bootstrap);
        parse(true).validate().unwrap();
        assert_eq!(
            parse(false).validate().unwrap_err().to_string(),
            "invalid configuration: serverTLSBootstrap true requires feature gate RotateKubeletServerCertificate"
        );
    }
}

/// defaults.go:150-152 and validation.go:66-68.
mod node_lease_duration {
    use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;

    fn parse(extra: &str) -> KubeletConfiguration {
        serde_yaml::from_str(&format!(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n{extra}"
        ))
        .unwrap()
    }

    #[test]
    fn defaults_to_40_and_reads_the_configured_value() {
        assert_eq!(parse("").effective_node_lease_duration_seconds(), 40);
        let zero = parse("nodeLeaseDurationSeconds: 0\n");
        assert_eq!(zero.effective_node_lease_duration_seconds(), 40);
        let set = parse("nodeLeaseDurationSeconds: 20\n");
        assert_eq!(set.effective_node_lease_duration_seconds(), 20);
    }

    #[test]
    fn a_negative_duration_is_invalid() {
        let errors = parse("nodeLeaseDurationSeconds: -1\n").validation_errors();
        assert!(errors.contains(
            &"invalid configuration: nodeLeaseDurationSeconds must be greater than 0".to_string()
        ));
    }
}

/// A negative `metav1.Duration` is kept by defaulting (only zero is replaced,
/// v1beta1/defaults.go): 1ns to a consumer, so never its default.
#[test]
fn negative_durations_are_not_defaulted_at_runtime() {
    use kubernetes_rs_kubelet_runtime::config::KubeletConfiguration;

    let config: KubeletConfiguration = serde_yaml::from_str(
        "imageMinimumGCAge: -2m\n\
         runtimeRequestTimeout: -2m\n\
         fileCheckFrequency: -20s\n\
         nodeStatusUpdateFrequency: -10s\n\
         volumeStatsAggPeriod: -1m\n\
         syncFrequency: -1m\n\
         authentication: {webhook: {cacheTTL: -2m}}\n\
         authorization: {webhook: {cacheAuthorizedTTL: -5m, cacheUnauthorizedTTL: -30s}}\n",
    )
    .unwrap();
    let past = std::time::Duration::from_nanos(1);
    for got in [
        config.effective_image_minimum_gc_age(),
        config.effective_runtime_request_timeout(),
        config.effective_file_check_frequency(),
        config.effective_node_status_update_frequency(),
        config.effective_node_status_report_frequency(),
        config.effective_authentication_webhook_cache_ttl(),
        config.effective_authorization_webhook_cache_authorized_ttl(),
        config.effective_authorization_webhook_cache_unauthorized_ttl(),
    ] {
        assert_eq!(got, past);
    }
    assert!(config.effective_volume_stats_agg_period().is_zero());
    assert_eq!(config.sync_frequency_secs(), None);
}
