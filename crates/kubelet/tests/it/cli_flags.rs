//! Flag-parsing tests for the kubelet command line (`kubernetes_rs_kubelet::cli`). They used
//! to live at the bottom of `main.rs`; the binary is now a thin wrapper over the
//! library, so they run here against `kubernetes_rs_kubelet::cli`.

#![allow(unused_imports)]
use anyhow::{Context, Result};
use clap::Parser;
use config::{KubeletConfiguration, RuntimeConfig};
use eviction::{
    build_thresholds, parse_duration, parse_eviction_flag, EvictionManager, EvictionSignal,
};
use kubelet::Kubelet;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_kubelet::cli::*;
use kubernetes_rs_kubelet::{
    config, credentialprovider_plugin, eviction, image_gc, kubelet, node_ip, pluginmanager, server,
    server_auth, server_logs, serving_tls, volume_plugins,
};
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

mod feature_gates_flag_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{enabled, reset_to_defaults, Feature};
    use serial_test::serial;

    fn parse(gates: &str) -> Args {
        let mut v: Vec<&str> = vec!["kubelet", "--hostname-override", "n"];
        v.push(gates);
        Args::try_parse_from(v).unwrap()
    }

    /// Upstream has no `--node-name` (`RunKubelet`, server.go:1208-1211): the
    /// kubelet starts without it and refuses it, the node name comes from
    /// `--hostname-override` or the OS hostname (#3860).
    #[test]
    fn node_name_flag_is_gone() {
        let a = Args::try_parse_from(["kubelet"]).unwrap();
        assert!(a.hostname_override.is_none());
        assert!(Args::try_parse_from(["kubelet", "--node-name", "n"]).is_err());
    }

    /// `--kube-api-content-type` (options.go:483) over `contentType`, default
    /// protobuf (v1beta1/defaults.go:217-219), then `setContentTypeForClient`
    /// (server.go:1184-1198).
    #[test]
    fn kube_api_content_type_flag_overrides_the_config_file() {
        use kubernetes_rs_kubelet_runtime::config::{client_content_types, KubeletConfiguration};

        let resolve = |argv: &[&str], yaml: &str| {
            let mut v = vec!["kubelet"];
            v.extend_from_slice(argv);
            let args = Args::try_parse_from(v).unwrap();
            let file: KubeletConfiguration = serde_yaml::from_str(yaml).unwrap();
            client_content_types(
                args.kube_api_content_type.as_deref(),
                file.content_type.as_deref(),
            )
        };
        let protobuf = "application/vnd.kubernetes.protobuf";
        let base = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n";
        let json_file = format!("{base}contentType: application/json\n");
        let empty_file = format!("{base}contentType: \"\"\n");

        for file in [base, &empty_file] {
            assert_eq!(
                resolve(&[], file),
                (format!("{protobuf},application/json"), protobuf.to_string())
            );
        }
        assert_eq!(
            resolve(&[], &json_file),
            (String::new(), "application/json".to_string())
        );
        assert_eq!(
            resolve(&["--kube-api-content-type=application/yaml"], &json_file),
            (String::new(), "application/yaml".to_string())
        );
        // An empty flag value leaves the client's own defaults.
        assert_eq!(
            resolve(&["--kube-api-content-type="], base),
            (String::new(), String::new())
        );
    }

    /// `--oom-score-adj` / `--max-open-files` over the config file over the
    /// v1beta1 defaults (defaults.go:131-133, 214-216).
    #[test]
    fn process_limits_come_from_flags_file_and_defaults() {
        use kubernetes_rs_kubelet::cli::process_limits;

        let args = |argv: &[&str]| {
            let mut v = vec!["kubelet"];
            v.extend_from_slice(argv);
            Args::try_parse_from(v).unwrap()
        };
        let file: KubeletConfiguration = serde_yaml::from_str(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
             oomScoreAdj: -500\nmaxOpenFiles: 4096\n",
        )
        .unwrap();
        assert_eq!(process_limits(&args(&[]), None), (-999, 1_000_000));
        assert_eq!(process_limits(&args(&[]), Some(&file)), (-500, 4096));
        assert_eq!(
            process_limits(
                &args(&["--oom-score-adj=-1", "--max-open-files=10"]),
                Some(&file)
            ),
            (-1, 10)
        );
    }

    /// `ValidateKubeletConfiguration` (validation.go:120-129).
    #[test]
    fn process_limits_are_validated() {
        let config = KubeletConfiguration {
            max_open_files: Some(-1),
            oom_score_adj: Some(1001),
            ..Default::default()
        };
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("maxOpenFiles (--max-open-files) -1 must not be a negative number"),
            "{err}"
        );
        assert!(
            err.contains("oomScoreAdj (--oom-score-adj) 1001 must be between -1000 and 1000"),
            "{err}"
        );
    }

    /// `--node-labels` (options.go:110) is a `ConfigurationMap`: the comma form
    /// and the repeated flag both accumulate into the same label map.
    #[test]
    fn node_labels_flag_comma_and_repeated_forms_agree() {
        let labels = |argv: &[&str]| {
            let mut v = vec!["kubelet", "--hostname-override", "n"];
            v.extend_from_slice(argv);
            config::parse_node_labels(&Args::try_parse_from(v).unwrap().node_labels).unwrap()
        };
        let comma = labels(&["--node-labels=environment=production,region=eu"]);
        let repeated = labels(&[
            "--node-labels=environment=production",
            "--node-labels=region=eu",
        ]);
        assert_eq!(comma, repeated);
        assert_eq!(comma["environment"], "production");
        assert_eq!(comma["region"], "eu");
        // No `=`: empty value, as ConfigurationMap.Set.
        assert_eq!(labels(&["--node-labels=dedicated"])["dedicated"], "");
    }

    /// Upstream `--feature-gates` (component-base featuregate `Set`,
    /// feature_gate.go:340-359) is applied process-wide from the flag.
    #[test]
    #[serial]
    fn feature_gates_flag_applies() {
        reset_to_defaults();
        apply_feature_gates(&parse("--feature-gates=StorageCapacityScoring=true")).unwrap();
        assert!(enabled(Feature::StorageCapacityScoring));
        reset_to_defaults();
    }

    /// feature_gate.go:385-389.
    #[test]
    #[serial]
    fn feature_gates_flag_rejects_unknown_gate() {
        reset_to_defaults();
        let err = apply_feature_gates(&parse("--feature-gates=fooBarBaz=true")).unwrap_err();
        assert!(
            err.to_string()
                .contains("unrecognized feature gate: fooBarBaz"),
            "{err}"
        );
    }

    fn write_cfg(yaml: &str) -> tempfile::NamedTempFile {
        use std::io::Write;
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(yaml.as_bytes()).unwrap();
        f
    }

    const LOG_QUERY_CFG: &str = "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nfeatureGates:\n  NodeLogQuery: true\nenableSystemLogQuery: true\nenableSystemLogHandler: true\n";

    /// A `featureGates` entry in the config file changes runtime behaviour,
    /// not just validation: the /logs/ query handler reads the process gate.
    #[test]
    #[serial]
    fn runonce_flag_is_rejected_by_config_validation() {
        reset_to_defaults();
        let f =
            write_cfg("apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n");
        let err = load_config_file(&parse("--runonce"), f.path().to_str().unwrap()).unwrap_err();
        assert_eq!(err.to_string(), config::RUN_ONCE_DEPRECATED);
        // Explicit --runonce=false overrides runOnce: true from the file.
        let f2 = write_cfg(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nrunOnce: true\n",
        );
        assert!(load_config_file(&parse("--feature-gates="), f2.path().to_str().unwrap()).is_err());
        let cfg = load_config_file(&parse("--runonce=false"), f2.path().to_str().unwrap()).unwrap();
        assert!(!cfg.run_once);
        reset_to_defaults();
    }

    /// `options_test.go` / `kubeletConfigFlagPrecedence`: the image-pull flags
    /// override the config file, and are validated like its fields.
    #[test]
    #[serial]
    fn image_pull_flags_override_the_config_file() {
        reset_to_defaults();
        let f = write_cfg(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nregistryPullQPS: 3\nregistryBurst: 4\nserializeImagePulls: false\n",
        );
        let path = f.path().to_str().unwrap();

        let file_only = load_config_file(&parse("--feature-gates="), path).unwrap();
        assert_eq!(file_only.registry_pull_qps, Some(3));

        let args = Args::try_parse_from([
            "kubelet",
            "--registry-qps=7",
            "--registry-burst",
            "8",
            "--serialize-image-pulls",
        ])
        .unwrap();
        for cfg in [
            load_config_file(&args, path).unwrap(),
            image_pull_config(&args, None).unwrap(),
        ] {
            assert_eq!(cfg.effective_registry_pull_qps(), 7);
            assert_eq!(cfg.effective_registry_burst(), 8);
            assert!(cfg.effective_serialize_image_pulls());
        }

        assert!(image_pull_config(&parse("--registry-qps=-1"), None).is_err());
        assert!(load_config_file(&parse("--registry-burst=-1"), path).is_err());
        reset_to_defaults();
    }

    /// `TestMergeKubeletConfigurations` "cli args override kubelet.conf.d",
    /// and authentication keeps the flag baseline when only drop-ins are given.
    #[test]
    #[serial]
    fn flags_override_the_drop_ins() {
        reset_to_defaults();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("10-kubelet.conf"),
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nregistryBurst: 4\nregistryPullQPS: 3\n",
        )
        .unwrap();
        let args = Args::try_parse_from([
            "kubelet",
            "--config-dir",
            dir.path().to_str().unwrap(),
            "--registry-burst=8",
        ])
        .unwrap();

        let config = load_configuration(&args).unwrap().unwrap();

        assert_eq!(config.effective_registry_burst(), 8);
        assert_eq!(config.effective_registry_pull_qps(), 3);
        let (authn, authz) =
            server_auth::resolve_auth_config(Some(&config), &server_auth::AuthFlags::default());
        assert!(authn.anonymous_enabled);
        assert!(!authn.webhook_enabled);
        assert_eq!(authz.mode, server_auth::AuthzMode::parse("AlwaysAllow"));
        assert!(load_configuration(&parse("--feature-gates="))
            .unwrap()
            .is_none());
        reset_to_defaults();
    }

    /// Unset fields are resolved where they are read, so drop-ins that set
    /// nothing must leave every resolved setting as it is without any file.
    #[test]
    #[serial]
    fn an_empty_drop_in_directory_changes_no_resolved_setting() {
        reset_to_defaults();
        let dir = tempfile::tempdir().unwrap();
        let args = Args::try_parse_from(["kubelet", "--config-dir", dir.path().to_str().unwrap()])
            .unwrap();
        let config = load_configuration(&args).unwrap().unwrap();

        let resolved = |file: Option<&KubeletConfiguration>| {
            let eviction = build_eviction_manager(&args, file).unwrap();
            let mut thresholds: Vec<String> = eviction
                .thresholds
                .iter()
                .map(|t| format!("{t:?}"))
                .collect();
            thresholds.sort();
            let images = image_pull_config(&args, file).unwrap();
            let auth = server_auth::resolve_auth_config(file, &server_auth::AuthFlags::default());
            format!(
                "{thresholds:#?} {:?} {:?} {:?} {:?} {} {} {} {auth:?}",
                server_listen_address(&args, file).unwrap(),
                healthz_listen_address(&args, file),
                process_limits(&args, file),
                resolve_dns_settings(&args, file),
                images.effective_registry_pull_qps(),
                images.effective_registry_burst(),
                images.effective_serialize_image_pulls(),
            )
        };

        assert_eq!(resolved(Some(&config)), resolved(None));
        reset_to_defaults();
    }

    /// Defaulting (defaults.go:113-115) runs before flag precedence: a file's
    /// `registryBurst: 0` is 10, a flag's 0 stays 0.
    #[test]
    #[serial]
    fn zero_registry_burst_is_defaulted_only_from_the_file() {
        reset_to_defaults();
        let f = write_cfg(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nregistryBurst: 0\nserializeImagePulls: true\n",
        );
        let path = f.path().to_str().unwrap();

        let file_only = load_config_file(&parse("--feature-gates="), path).unwrap();
        assert_eq!(file_only.effective_registry_burst(), 10);

        let args = Args::try_parse_from([
            "kubelet",
            "--registry-burst=0",
            "--registry-qps=0",
            "--serialize-image-pulls=false",
        ])
        .unwrap();
        for cfg in [
            load_config_file(&args, path).unwrap(),
            image_pull_config(&args, None).unwrap(),
        ] {
            assert_eq!(cfg.effective_registry_burst(), 0);
            assert_eq!(cfg.effective_registry_pull_qps(), 0);
            assert!(!cfg.effective_serialize_image_pulls());
        }
        reset_to_defaults();
    }

    #[test]
    #[serial]
    fn config_file_gate_reaches_runtime() {
        reset_to_defaults();
        let f = write_cfg(LOG_QUERY_CFG);
        assert!(!system_log_query_enabled(None));
        let cfg = load_config_file(
            &parse("--feature-gates=StorageCapacityScoring=true"),
            f.path().to_str().unwrap(),
        )
        .unwrap();
        assert!(config::node_log_query_gate_enabled());
        assert!(system_log_query_enabled(Some(&cfg)));
        reset_to_defaults();
    }

    /// kubeletConfigFlagPrecedence (server.go:405-431): a gate set by flag
    /// wins over the same gate in the file.
    #[test]
    #[serial]
    fn flag_gate_wins_over_config_file_gate() {
        reset_to_defaults();
        let f = write_cfg(LOG_QUERY_CFG);
        let args = parse("--feature-gates=NodeLogQuery=false");
        apply_feature_gates(&args).unwrap();
        // Validation fails (query without the gate) because the flag won.
        assert!(load_config_file(&args, f.path().to_str().unwrap()).is_err());
        assert!(!config::node_log_query_gate_enabled());
        reset_to_defaults();
    }

    /// A bad gate in the file is rejected at startup (server.go:615-618).
    #[test]
    #[serial]
    fn config_file_bad_gate_is_rejected() {
        reset_to_defaults();
        let f = write_cfg("apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nfeatureGates:\n  NoSuchGate: true\n");
        let err =
            load_config_file(&parse("--feature-gates="), f.path().to_str().unwrap()).unwrap_err();
        assert!(
            err.to_string()
                .contains("unrecognized feature gate: NoSuchGate"),
            "{err}"
        );
        reset_to_defaults();
    }
}

/// Config-file eviction settings (cmd/kubelet/app/server.go:449-461 and :405-431,
/// pkg/kubelet/eviction/helpers.go `ParseThresholdConfig`).
mod eviction_config_file_tests {
    use super::*;
    use kubernetes_rs_kubelet::eviction::{EvictionThreshold, EvictionValue};

    fn file(yaml: &str) -> KubeletConfiguration {
        serde_yaml::from_str(&format!(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n{yaml}"
        ))
        .unwrap()
    }

    fn build(flags: &[&str], yaml: &str) -> Result<Vec<EvictionThreshold>> {
        let mut argv = vec!["kubelet"];
        argv.extend_from_slice(flags);
        let args = Args::try_parse_from(argv).unwrap();
        let mut t = build_eviction_manager(&args, Some(&file(yaml)))?.thresholds;
        t.sort_by_key(|t| format!("{:?}", t.signal));
        Ok(t)
    }

    fn signals(t: &[EvictionThreshold]) -> Vec<EvictionSignal> {
        t.iter().map(|t| t.signal).collect()
    }

    #[test]
    fn unset_eviction_hard_keeps_the_defaults() {
        // Five signals, and `addAllocatableThresholds`' copy of memory.
        assert_eq!(build(&[], "").unwrap().len(), 6);
    }

    /// Without `mergeDefaultEvictionSettings` the unnamed signals are off.
    #[test]
    fn eviction_hard_replaces_the_defaults() {
        let t = build(&[], "evictionHard:\n  memory.available: 500Mi\n").unwrap();
        assert_eq!(
            signals(&t),
            vec![
                EvictionSignal::AllocatableMemoryAvailable,
                EvictionSignal::MemoryAvailable
            ]
        );
        assert_eq!(t[0].hard, Some(EvictionValue::bytes(500 << 20)));
    }

    #[test]
    fn empty_eviction_hard_disables_eviction() {
        assert!(build(&[], "evictionHard: {}\n").unwrap().is_empty());
    }

    #[test]
    fn merge_default_eviction_settings_fills_the_unnamed_signals() {
        let t = build(
            &[],
            "mergeDefaultEvictionSettings: true\nevictionHard:\n  memory.available: 500Mi\n",
        )
        .unwrap();
        assert_eq!(t.len(), 6);
        let memory = t
            .iter()
            .find(|t| t.signal == EvictionSignal::MemoryAvailable);
        assert_eq!(memory.unwrap().hard, Some(EvictionValue::bytes(500 << 20)));
    }

    #[test]
    fn eviction_soft_and_grace_period_come_from_the_file() {
        let t = build(
            &[],
            "evictionHard: {}\nevictionSoft:\n  nodefs.available: 20%\n\
             evictionSoftGracePeriod:\n  nodefs.available: 1m30s\n",
        )
        .unwrap();
        assert_eq!(t[0].soft, Some(EvictionValue::Percentage(20.0)));
        assert_eq!(t[0].hard, None);
        assert_eq!(t[0].grace_period, Some(Duration::from_secs(90)));
    }

    #[test]
    fn a_soft_threshold_without_grace_period_is_an_error() {
        let err = build(&[], "evictionSoft:\n  memory.available: 1Gi\n").unwrap_err();
        assert!(
            format!("{err:#}").contains("grace period must be specified"),
            "{err:#}"
        );
    }

    /// `kubeletConfigFlagPrecedence` re-parses the flags over the file, one
    /// whole map at a time.
    #[test]
    fn flags_replace_the_file_map_per_field() {
        let t = build(
            &["--eviction-hard", "nodefs.available<1%"],
            "evictionHard:\n  memory.available: 500Mi\nevictionSoft:\n  memory.available: 1Gi\n\
             evictionSoftGracePeriod:\n  memory.available: 30s\n",
        )
        .unwrap();
        assert_eq!(
            signals(&t),
            vec![
                EvictionSignal::MemoryAvailable,
                EvictionSignal::NodeFsAvailable
            ]
        );
        assert_eq!(t[0].hard, None);
        assert_eq!(t[0].grace_period, Some(Duration::from_secs(30)));
        assert_eq!(t[1].hard, Some(EvictionValue::Percentage(1.0)));
    }

    #[test]
    fn the_minimum_reclaim_flag_is_validated() {
        let flag = |v: &str| build(&["--eviction-minimum-reclaim", v], "");
        assert!(flag("memory.available=0,nodefs.available=10%").is_ok());
        for bad in [
            "memory.available=not-a-quantity",
            "nodefs.available=-5%",
            "memory.free=1Gi",
            "memory.available",
        ] {
            assert!(flag(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_minimum_reclaim_flag_overrides_the_file() {
        let file = "evictionMinimumReclaim:\n  memory.free: 1Gi\n";
        assert!(build(
            &["--eviction-minimum-reclaim", "memory.available=1Gi"],
            file
        )
        .is_ok());
    }

    #[test]
    fn the_minimum_reclaim_reaches_the_eviction_manager() {
        let memory = EvictionSignal::MemoryAvailable;
        let manager = |flags: &[&str]| {
            let mut argv = vec!["kubelet"];
            argv.extend_from_slice(flags);
            let args = Args::try_parse_from(argv).unwrap();
            let yaml = "evictionMinimumReclaim:\n  memory.available: 1Gi\n";
            build_eviction_manager(&args, Some(&file(yaml))).unwrap()
        };
        assert_eq!(
            manager(&[]).minimum_reclaim[&memory],
            EvictionValue::bytes(1 << 30)
        );
        assert_eq!(
            manager(&["--eviction-minimum-reclaim", "memory.available=2Gi"]).minimum_reclaim
                [&memory],
            EvictionValue::bytes(2 << 30)
        );
    }

    #[test]
    fn unknown_signal_in_minimum_reclaim_is_an_error() {
        assert!(build(&[], "evictionMinimumReclaim:\n  memory.free: 1Gi\n").is_err());
    }
}

/// `clusterDNS`, `clusterDomain`, `resolvConf` and `allowedUnsafeSysctls` from
/// the config file (types.go:295, :301, :496, :749), flags winning
/// (cmd/kubelet/app/server.go:405-431).
mod dns_config_file_tests {
    use super::*;

    fn resolve(flags: &[&str], yaml: &str) -> DnsSettings {
        let mut argv = vec!["kubelet"];
        argv.extend_from_slice(flags);
        let file: KubeletConfiguration = serde_yaml::from_str(&format!(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n{yaml}"
        ))
        .unwrap();
        resolve_dns_settings(&Args::try_parse_from(argv).unwrap(), Some(&file))
    }

    const FILE: &str = "clusterDNS:\n- 10.96.0.53\n- fd00::a\nclusterDomain: lab.internal\n\
                        resolvConf: /run/systemd/resolve/resolv.conf\n\
                        allowedUnsafeSysctls:\n- net.core.*\n";

    #[test]
    fn settings_come_from_the_file() {
        assert_eq!(
            resolve(&[], FILE),
            DnsSettings {
                cluster_dns: Some("10.96.0.53,fd00::a".into()),
                cluster_domain: "lab.internal".into(),
                resolv_conf: "/run/systemd/resolve/resolv.conf".into(),
                allowed_unsafe_sysctls: vec!["net.core.*".into()],
            }
        );
    }

    #[test]
    fn flags_win_over_the_file() {
        let flags = [
            "--cluster-dns=10.0.0.10",
            "--cluster-domain=flag.local",
            "--resolv-conf=",
            "--allowed-unsafe-sysctls=kernel.msg*",
        ];
        assert_eq!(
            resolve(&flags, FILE),
            DnsSettings {
                cluster_dns: Some("10.0.0.10".into()),
                cluster_domain: "flag.local".into(),
                resolv_conf: String::new(),
                allowed_unsafe_sysctls: vec!["kernel.msg*".into()],
            }
        );
    }

    #[test]
    fn unset_fields_keep_the_defaults() {
        assert_eq!(
            resolve(&[], ""),
            DnsSettings {
                cluster_dns: None,
                cluster_domain: "".into(),
                resolv_conf: "/etc/resolv.conf".into(),
                allowed_unsafe_sysctls: vec![],
            }
        );
    }

    #[test]
    fn an_empty_resolv_conf_in_the_file_disables_the_host_base() {
        assert_eq!(resolve(&[], "resolvConf: \"\"\n").resolv_conf, "");
    }

    /// `NewMainKubelet` (kubelet.go:576-584) logs and drops an entry that is
    /// not an IP.
    #[test]
    fn invalid_cluster_dns_entries_are_dropped() {
        assert_eq!(
            resolve(&[], "clusterDNS:\n- nope\n- 010.096.000.010\n").cluster_dns,
            Some("10.96.0.10".into())
        );
        assert_eq!(
            resolve(&["--cluster-dns=10.0.0.10,bad"], "").cluster_dns,
            Some("10.0.0.10".into())
        );
    }
}

/// `kubeletConfigFlagPrecedence`: the flag wins over the file, default true.
#[test]
fn local_storage_capacity_isolation_flag_overrides_the_file() {
    use kubernetes_rs_kubelet::config::resolve_local_storage_capacity_isolation as resolve;
    let file: KubeletConfiguration = serde_yaml::from_str(
        "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
         localStorageCapacityIsolation: false\n",
    )
    .unwrap();
    let flag = |argv: &[&str]| {
        Args::try_parse_from(argv)
            .unwrap()
            .local_storage_capacity_isolation
    };
    assert!(resolve(flag(&["kubelet"]), None));
    assert!(!resolve(flag(&["kubelet"]), Some(&file)));
    let on = flag(&["kubelet", "--local-storage-capacity-isolation"]);
    assert!(resolve(on, Some(&file)));
    let off = flag(&["kubelet", "--local-storage-capacity-isolation=false"]);
    assert!(!resolve(off, None));
}

/// `--healthz-port` / `--healthz-bind-address` and the localhost healthz server
/// (`cmd/kubelet/app/server.go:905-914`).
mod healthz_server_flag_tests {
    use super::*;

    fn parse(flags: &[&str]) -> Args {
        Args::try_parse_from(std::iter::once("kubelet").chain(flags.iter().copied())).unwrap()
    }

    fn config(yaml: &str) -> KubeletConfiguration {
        serde_yaml::from_str(&format!(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n{yaml}"
        ))
        .unwrap()
    }

    #[test]
    fn flags_override_the_config_file_over_the_defaults() {
        let file = config("healthzPort: 1234\nhealthzBindAddress: '::'\n");
        let off = config("healthzPort: 0\n");
        let at = |address: &str, port| Some((address.to_string(), port));
        for (flags, file, want) in [
            (&[][..], None, at("127.0.0.1", 10248)),
            (&[], Some(&file), at("::", 1234)),
            (&[], Some(&off), None),
            (&["--healthz-port=0"], Some(&file), None),
            (
                &["--healthz-port=99", "--healthz-bind-address=0.0.0.0"],
                Some(&file),
                at("0.0.0.0", 99),
            ),
        ] {
            assert_eq!(
                healthz_listen_address(&parse(flags), file),
                want,
                "{flags:?}"
            );
        }
    }

    /// `--address` / `--port` over `address` / `port` over the defaults
    /// (defaults.go:86-91), and validation.go:132-134.
    #[test]
    fn the_server_address_and_port_come_from_flags_then_the_file() {
        let file = config("port: 1234\naddress: '::1'\n");
        let zero = config("port: 0\naddress: ''\n");
        for (flags, file, want) in [
            (&[][..], None, "0.0.0.0:10250"),
            (&[], Some(&zero), "0.0.0.0:10250"),
            (&[], Some(&file), "[::1]:1234"),
            (
                &["--port=99", "--address=127.0.0.1"],
                Some(&file),
                "127.0.0.1:99",
            ),
        ] {
            assert_eq!(
                server_listen_address(&parse(flags), file)
                    .unwrap()
                    .to_string(),
                want,
                "{flags:?}"
            );
        }
        for flag in ["--port=0", "--port=65536", "--port=-1"] {
            assert!(
                server_listen_address(&parse(&[flag]), None).is_err(),
                "{flag}"
            );
        }
        assert!(Args::try_parse_from(["kubelet", "--metrics-port=1"]).is_err());
    }

    /// `enableServer` (server.go:1267; v1beta1/defaults.go:74-76) and
    /// `tlsCertFile` / `tlsPrivateKeyFile` (server.go:1100-1131) from the file,
    /// with the flags over them (server.go:408-431).
    #[test]
    fn the_server_switch_and_serving_cert_come_from_flags_then_the_file() {
        let file = config("enableServer: false\ntlsCertFile: /f.crt\ntlsPrivateKeyFile: /f.key\n");
        let pair = |c: &str, k: &str| Some((c.to_string(), k.to_string()));
        for (flags, file, enabled, files) in [
            (&[][..], None, true, None),
            (&[], Some(&file), false, pair("/f.crt", "/f.key")),
            (
                &["--enable-server", "--tls-cert-file=/a.crt"],
                Some(&file),
                true,
                pair("/a.crt", "/f.key"),
            ),
            (&["--enable-server=false"], None, false, None),
        ] {
            let args = parse(flags);
            assert_eq!(server_enabled(&args, file), enabled, "{flags:?}");
            assert_eq!(serving_cert_files(&args, file).unwrap(), files, "{flags:?}");
        }
        // Upstream fails in ListenAndServeTLS when only one of them is set.
        assert!(serving_cert_files(&parse(&["--tls-cert-file=/a.crt"]), None).is_err());
    }

    /// `staticPodPath` (v1beta1/types.go), with `--pod-manifest-path` over it
    /// (options.go:324, server.go:405-431); empty disables static pods.
    #[test]
    fn the_static_pod_path_comes_from_the_flag_then_the_file() {
        let file = config("staticPodPath: /etc/kubernetes/manifests\n");
        for (flags, file, want) in [
            (&[][..], None, None),
            (&[], Some(&file), Some("/etc/kubernetes/manifests")),
            (&["--pod-manifest-path=/flag"], Some(&file), Some("/flag")),
            (&["--pod-manifest-path="], Some(&file), None),
        ] {
            assert_eq!(
                static_pod_path(&parse(flags), file),
                want.map(std::path::PathBuf::from),
                "{flags:?}"
            );
        }
    }

    /// `resolveRelativePaths` over `KubeletConfigurationPathRefs`
    /// (configfiles.go:82, helpers.go:22-31): relative to the file's directory.
    #[test]
    fn relative_paths_in_the_config_file_are_resolved_against_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kubelet.yaml");
        std::fs::write(
            &path,
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
             tlsCertFile: pki/a.crt\ntlsPrivateKeyFile: /abs/a.key\nresolvConf: ''\n\
             volumePluginDir: ./plugins\nstaticPodPath: manifests\nauthentication:\n  x509:\n    clientCAFile: ca.crt\n",
        )
        .unwrap();
        let c = KubeletConfiguration::parse_file(&path).unwrap();
        let at = |p: &str| dir.path().join(p).display().to_string();
        assert_eq!(c.tls_cert_file, Some(at("pki/a.crt")));
        assert_eq!(c.tls_private_key_file.as_deref(), Some("/abs/a.key"));
        assert_eq!(c.resolv_conf.as_deref(), Some(""));
        assert_eq!(c.volume_plugin_dir, Some(at("plugins")));
        assert_eq!(c.static_pod_path, Some(at("manifests")));
        let ca = c.authentication.and_then(|a| a.x509.client_ca_file);
        assert_eq!(ca, Some(at("ca.crt")));
    }

    /// `loadConfigFile` makes the file name absolute before the paths are
    /// resolved, and `filepath.Join` cleans `..` (configfiles.go:82).
    #[test]
    fn a_relative_config_file_name_still_yields_absolute_clean_paths() {
        let mut file = tempfile::Builder::new()
            .suffix(".yaml")
            .tempfile_in(".")
            .unwrap();
        std::io::Write::write_all(
            &mut file,
            b"apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n\
              tlsCertFile: ../pki/./a.crt\n",
        )
        .unwrap();
        let name = std::path::Path::new(file.path().file_name().unwrap());
        let c = KubeletConfiguration::parse_file(name).unwrap();
        let parent = std::env::current_dir().unwrap();
        let want = parent.parent().unwrap().join("pki/a.crt");
        assert_eq!(c.tls_cert_file, Some(want.display().to_string()));
    }

    /// `--provider-id` over `providerID`; empty is unset (options.go:447,
    /// kubelet_node_status.go:364).
    #[test]
    fn the_provider_id_comes_from_the_flag_then_the_file() {
        let file = config("providerID: file://a\n");
        for (flags, file, want) in [
            (&[][..], None, None),
            (&[], Some(&file), Some("file://a")),
            (&["--provider-id=flag://b"], Some(&file), Some("flag://b")),
            (&["--provider-id="], Some(&file), None),
        ] {
            let args = parse(flags);
            assert_eq!(
                config::resolve_provider_id(args.provider_id.as_deref(), file).as_deref(),
                want,
                "{flags:?}"
            );
        }
    }

    /// `--pod-cidr` over `podCIDR` (options.go:461, types.go:383); empty is
    /// unset.
    #[test]
    fn the_pod_cidr_comes_from_the_flag_then_the_file() {
        let file = config("podCIDR: 10.1.0.0/24\n");
        for (flags, file, want) in [
            (&[][..], None, None),
            (&[], Some(&file), Some("10.1.0.0/24")),
            (
                &["--pod-cidr=10.2.0.0/24"],
                Some(&file),
                Some("10.2.0.0/24"),
            ),
            (&["--pod-cidr="], Some(&file), None),
        ] {
            let args = parse(flags);
            assert_eq!(
                config::resolve_pod_cidr(args.pod_cidr.as_deref(), file).as_deref(),
                want,
                "{flags:?}"
            );
        }
    }

    /// `ValidateKubeletConfiguration` (validation.go:78-80).
    #[test]
    fn an_out_of_range_port_is_invalid() {
        for port in [-1, 65536] {
            let errors = config(&format!("healthzPort: {port}\n")).validation_errors();
            assert!(
                errors.contains(&format!(
                    "invalid configuration: healthzPort (--healthz-port) {port} must be between 1 and 65535, inclusive"
                )),
                "{errors:?}"
            );
        }
    }

    #[tokio::test]
    async fn healthz_answers_ok_on_its_own_plain_http_port() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let server = tokio::spawn(kubernetes_rs_kubelet::healthz::serve(
            "127.0.0.1".to_string(),
            port,
        ));
        let url = format!("http://127.0.0.1:{port}/healthz");
        let mut response = None;
        for _ in 0..100 {
            response = reqwest::get(&url).await.ok();
            if response.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let response = response.expect("healthz server");
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "ok");
        server.abort();
    }
}

/// pflag warns on every use of a deprecated flag; `AddKubeletConfigFlags`
/// (cmd/kubelet/app/options/options.go:324-362) deprecates the config-backed
/// ones.
mod flag_deprecation_tests {
    use super::*;

    fn warnings(args: &[&str]) -> Vec<String> {
        let args: Vec<std::ffi::OsString> = args.iter().map(Into::into).collect();
        flag_deprecation_warnings(&args)
    }

    const CONFIG_FILE: &str = "This parameter should be set via the config file specified by the \
         Kubelet's --config flag. See \
         https://kubernetes.io/docs/tasks/administer-cluster/kubelet-config-file/ for more \
         information.";

    #[test]
    fn config_backed_flags_warn_in_command_line_order() {
        assert_eq!(
            warnings(&[
                "kubelet",
                "--port",
                "10250",
                "--fail-swap-on=false",
                "--allowed-unsafe-sysctls=a",
                "--allowed-unsafe-sysctls=b",
            ]),
            [
                "port",
                "fail-swap-on",
                "allowed-unsafe-sysctls",
                "allowed-unsafe-sysctls"
            ]
            .map(|flag| format!("Flag --{flag} has been deprecated, {CONFIG_FILE}"))
        );
    }

    #[test]
    fn container_gc_flags_name_the_eviction_flags() {
        assert_eq!(
            warnings(&["kubelet", "--maximum-dead-containers=1"]),
            [
                "Flag --maximum-dead-containers has been deprecated, Use --eviction-hard or \
              --eviction-soft instead. Will be removed in a future version."
            ]
        );
    }

    #[test]
    fn experimental_flags_have_their_own_messages() {
        assert_eq!(
            warnings(&[
                "kubelet",
                "--experimental-mounter-path=/m",
                "--experimental-allocatable-ignore-eviction",
            ]),
            [
                "Flag --experimental-mounter-path has been deprecated, will be removed in 1.25 \
                 or later. in favor of using CSI.",
                "Flag --experimental-allocatable-ignore-eviction has been deprecated, will be \
                 removed in 1.25 or later.",
            ]
        );
    }

    #[test]
    fn kubelet_flags_and_the_permanent_exceptions_stay_silent() {
        assert!(warnings(&[
            "kubelet",
            "--config=/c",
            "--hostname-override=n",
            "--provider-id=x",
            "-v=2",
            "--v=2",
            "--vmodule=a=1",
            "--log-flush-frequency=1s",
            "--",
            "--port=1",
        ])
        .is_empty());
    }
}

/// `--fail-cgroupv1` / `failCgroupV1` (options.go:374, defaults.go:292-294,
/// validation_linux.go:35-38).
mod fail_cgroupv1_tests {
    use clap::Parser;
    use kubernetes_rs_kubelet::cli::Args;
    use kubernetes_rs_kubelet::config::{
        check_fail_cgroup_v1, resolve_fail_cgroup_v1, KubeletConfiguration,
    };

    #[test]
    fn defaults_to_true_and_the_flag_overrides_the_file() {
        let off: KubeletConfiguration = serde_yaml::from_str(
            "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nfailCgroupV1: false\n",
        )
        .unwrap();
        assert!(resolve_fail_cgroup_v1(None, None));
        assert!(!resolve_fail_cgroup_v1(None, Some(&off)));
        let flag = |arg: &str| Args::parse_from(["kubelet", arg]).fail_cgroupv1;
        assert_eq!(flag("--fail-cgroupv1"), Some(true));
        assert_eq!(flag("--fail-cgroupv1=false"), Some(false));
        assert!(resolve_fail_cgroup_v1(flag("--fail-cgroupv1"), Some(&off)));
    }

    #[test]
    fn only_a_cgroup_v1_host_is_refused() {
        assert!(check_fail_cgroup_v1(true, true).is_ok());
        assert!(check_fail_cgroup_v1(false, false).is_ok());
        let err = check_fail_cgroup_v1(true, false).unwrap_err().to_string();
        assert!(
            err.starts_with("kubelet is configured to not run on a host using cgroup v1."),
            "{err}"
        );
    }
}

/// The file source's ticker (`config/file.go:93`) refuses a non-positive period,
/// and exists only with a static pod path (`kubelet.go:382-385`).
#[test]
fn a_negative_file_check_frequency_fails_only_with_a_static_pod_path() {
    let config = |frequency: &str| -> KubeletConfiguration {
        serde_json::from_value(serde_json::json!({"fileCheckFrequency": frequency})).unwrap()
    };
    let path = std::path::Path::new("/etc/kubernetes/manifests");
    let negative = config("-1s");
    assert!(check_file_check_frequency(Some(path), Some(&negative)).is_err());
    assert!(check_file_check_frequency(None, Some(&negative)).is_ok());
    // A zero that survived the file's defaulting came from the flag.
    assert!(check_file_check_frequency(Some(path), Some(&config("0s"))).is_err());
    assert!(check_file_check_frequency(Some(path), Some(&config("1ns"))).is_ok());
    assert!(check_file_check_frequency(Some(path), None).is_ok());
}
