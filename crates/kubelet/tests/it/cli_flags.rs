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
