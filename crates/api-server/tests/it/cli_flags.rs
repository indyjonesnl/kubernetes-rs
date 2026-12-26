//! Flag-parsing tests for the api-server command line (`kubernetes_rs_api_server::cli`). They used
//! to live at the bottom of `main.rs`; the binary is now a thin wrapper, so they run here
//! with the rest of the consolidated integration tests.

#![allow(unused_imports)]
use anyhow::{Context, Result};
use axum_server::tls_rustls::RustlsConfig;
use clap::Parser;
use kubernetes_rs_api_server::cli::*;
use kubernetes_rs_api_server::upstream_flags;
use kubernetes_rs_api_server::{
    admission, audit, bootstrap, flow_control, flow_control_filter, flow_control_stats_poller,
    lifecycle, max_in_flight_filter, post_start_hooks, registry, request_timeout, router, state,
    zpages,
};
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use state::ApiServerState;
use std::sync::Arc;
use tracing::{info, warn};

mod tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{self, Feature};

    /// `--etcd-count-metric-poll-period` (server/options/etcd.go:87,196):
    /// default 1m; 0 and negative values disable the observer.
    #[test]
    fn etcd_count_metric_poll_period_flag() {
        let period = |extra: &[&str]| {
            let mut v = vec!["api-server"];
            v.extend_from_slice(extra);
            Args::try_parse_from(v)
                .unwrap()
                .etcd_count_metric_poll_period
        };
        assert_eq!(period(&[]), 60_000_000_000);
        assert_eq!(
            period(&["--etcd-count-metric-poll-period=10s"]),
            10_000_000_000
        );
        assert_eq!(period(&["--etcd-count-metric-poll-period=0"]), 0);
        assert_eq!(
            period(&["--etcd-count-metric-poll-period=-1s"]),
            -1_000_000_000
        );
        assert!(
            Args::try_parse_from(["api-server", "--etcd-count-metric-poll-period=abc"]).is_err()
        );
    }

    /// `--etcd-db-metric-poll-interval` (server/options/etcd.go:199):
    /// default `DefaultDBMetricPollInterval`, 30s.
    #[test]
    fn etcd_db_metric_poll_interval_flag() {
        let interval = |extra: &[&str]| {
            let mut v = vec!["api-server"];
            v.extend_from_slice(extra);
            Args::try_parse_from(v)
                .unwrap()
                .etcd_db_metric_poll_interval
        };
        assert_eq!(interval(&[]), 30_000_000_000);
        assert_eq!(
            interval(&["--etcd-db-metric-poll-interval=1m"]),
            60_000_000_000
        );
        assert_eq!(interval(&["--etcd-db-metric-poll-interval=0"]), 0);
    }

    /// Shutdown flags (server_run_options.go:387-399): defaults, parsing and
    /// `Validate`.
    #[test]
    fn shutdown_flags() {
        let a = |extra: &[&str]| {
            let mut v = vec!["api-server"];
            v.extend_from_slice(extra);
            Args::try_parse_from(v).unwrap()
        };
        let d = a(&[]);
        assert_eq!(d.shutdown_delay_duration, 0);
        assert!(!d.shutdown_send_retry_after);
        assert_eq!(d.shutdown_watch_termination_grace_period, 0);
        assert!(validate_shutdown_options(&d).is_ok());
        let s = a(&[
            "--shutdown-delay-duration=70s",
            "--shutdown-send-retry-after",
            "--shutdown-watch-termination-grace-period=1m",
        ]);
        assert_eq!(s.shutdown_delay_duration, 70_000_000_000);
        assert!(s.shutdown_send_retry_after);
        assert_eq!(s.shutdown_watch_termination_grace_period, 60_000_000_000);
        assert!(!a(&["--shutdown-send-retry-after=false"]).shutdown_send_retry_after);
        assert!(a(&["--shutdown-send-retry-after=true"]).shutdown_send_retry_after);
        // pflag gives a bool NoOptDefVal "true", so `--flag false` leaves
        // `false` as a positional; the separated form must be rejected.
        assert!(
            Args::try_parse_from(["api-server", "--shutdown-send-retry-after", "false"]).is_err()
        );
        let e = validate_shutdown_options(&a(&["--shutdown-delay-duration=-1s"])).unwrap_err();
        assert_eq!(
            e.to_string(),
            "--shutdown-delay-duration can not be negative value"
        );
        let e = validate_shutdown_options(&a(&[
            "--shutdown-delay-duration=-1s",
            "--shutdown-watch-termination-grace-period=-2s",
        ]))
        .unwrap_err();
        assert!(e.to_string().starts_with("[--shutdown-delay-duration"));
        assert!(Args::try_parse_from(["api-server", "--shutdown-delay-duration=abc"]).is_err());
    }

    /// `--audit-log-version` (options/audit.go:448): validated like
    /// `--audit-webhook-version`, and only with the log backend enabled
    /// (`AuditLogOptions.Validate`).
    #[tokio::test]
    async fn audit_log_version_flag() {
        let parse = |extra: &[&str]| {
            let mut a = vec!["api-server"];
            a.extend_from_slice(extra);
            Args::try_parse_from(a).unwrap()
        };
        assert_eq!(parse(&[]).audit_log_version, "audit.k8s.io/v1");
        let log = ["--audit-log-path=-", "--audit-log-version=audit.k8s.io/v1"];
        install_audit_from_flags(&parse(&log)).await.unwrap();
        let bad = [
            "--audit-log-path=-",
            "--audit-log-version=audit.k8s.io/v1beta1",
        ];
        let err = install_audit_from_flags(&parse(&bad))
            .await
            .err()
            .expect("unknown version")
            .to_string();
        assert_eq!(
            err,
            r#"invalid audit log flags: invalid group version, allowed versions are ["audit.k8s.io/v1"]"#
        );
        install_audit_from_flags(&parse(&bad[1..])).await.unwrap();
    }

    /// `--etcd-compaction-interval` (server/options/etcd.go:193): default
    /// `DefaultCompactInterval` (5m), a Go duration, `0` disables.
    #[test]
    fn etcd_compaction_interval_flag() {
        let d = |extra: &[&str]| {
            let mut a = vec!["api-server"];
            a.extend_from_slice(extra);
            Args::try_parse_from(a).unwrap().etcd_compaction_interval
        };
        assert_eq!(d(&[]), std::time::Duration::from_secs(300));
        assert_eq!(
            d(&["--etcd-compaction-interval=10m"]),
            std::time::Duration::from_secs(600)
        );
        assert_eq!(
            d(&["--etcd-compaction-interval=0"]),
            std::time::Duration::ZERO
        );
        assert!(Args::try_parse_from(["api-server", "--etcd-compaction-interval=-1s"]).is_err());
        assert!(Args::try_parse_from(["api-server", "--etcd-compaction-interval=abc"]).is_err());
    }

    /// `--etcd-healthcheck-timeout` / `--etcd-readycheck-timeout`
    /// (server/options/etcd.go:202-206): Go durations defaulting to 2s.
    #[test]
    fn etcd_check_timeout_flags() {
        let parse = |extra: &[&str]| {
            let mut a = vec!["api-server"];
            a.extend_from_slice(extra);
            Args::try_parse_from(a).unwrap()
        };
        let a = parse(&[]);
        assert_eq!(
            a.etcd_healthcheck_timeout,
            std::time::Duration::from_secs(2)
        );
        assert_eq!(a.etcd_readycheck_timeout, std::time::Duration::from_secs(2));
        let a = parse(&[
            "--etcd-healthcheck-timeout=500ms",
            "--etcd-readycheck-timeout=5s",
        ]);
        assert_eq!(
            a.etcd_healthcheck_timeout,
            std::time::Duration::from_millis(500)
        );
        assert_eq!(a.etcd_readycheck_timeout, std::time::Duration::from_secs(5));
        assert!(Args::try_parse_from(["api-server", "--etcd-readycheck-timeout=-1s"]).is_err());
    }

    /// `--feature-gates` must parse and be applicable (upstream
    /// `featureGate.AddFlag`, component-base/featuregate/feature_gate.go:912).
    #[test]
    #[serial_test::serial]
    fn feature_gates_flag_enables_cross_namespace_volume_data_source() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from([
            "api-server",
            "--feature-gates=CrossNamespaceVolumeDataSource=true",
        ])
        .expect("--feature-gates must be accepted");
        let _guard = feature_gates::with_feature(Feature::CrossNamespaceVolumeDataSource, false);
        apply_feature_gates(&args).unwrap();
        assert!(feature_gates::enabled(
            Feature::CrossNamespaceVolumeDataSource
        ));
        feature_gates::reset_to_defaults();
    }

    /// `--emulated-version` / `--min-compatibility-version` reach the gates
    /// (compatibility/registry.go:344-428): a 1.35-only gate is PreAlpha at 1.34.
    #[test]
    #[serial_test::serial]
    fn emulated_version_flag_changes_gate_defaults() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from([
            "api-server",
            "--emulated-version=1.34",
            "--min-compatibility-version=1.33",
        ])
        .unwrap();
        apply_feature_gates(&args).unwrap();
        assert_eq!(
            feature_gates::emulation_version().to_string(),
            "1.34",
            "emulation version"
        );
        assert!(!feature_gates::enabled(
            Feature::StructuredAuthenticationConfigurationJWKSMetrics
        ));
        let args = Args::try_parse_from(["api-server", "--emulated-version=1.30"]).unwrap();
        let err = apply_feature_gates(&args).unwrap_err().to_string();
        assert!(
            err.contains("emulation version 1.30 is not between [1.32, 1.35]"),
            "{err}"
        );
        feature_gates::reset_to_defaults();
    }

    #[test]
    #[serial_test::serial]
    fn feature_gates_flag_rejects_unknown_gate() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from(["api-server", "--feature-gates=NoSuchGate=true"]).unwrap();
        assert!(apply_feature_gates(&args).is_err());
        feature_gates::reset_to_defaults();
    }
}
