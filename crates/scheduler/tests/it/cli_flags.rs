//! Flag-parsing tests for the scheduler command line (`kubernetes_rs_scheduler::cli`). They used
//! to live at the bottom of `main.rs`; the binary is now a thin wrapper and the
//! library test target is disabled (`[lib] test = false`), so they run here like
//! every other lib test.

#![allow(unused_imports)]
use anyhow::Result;
use axum::{routing::get, Router};
use clap::Parser;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_middleware::healthz::{
    install_handler, install_livez_handler, install_readyz_handler,
};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use kubernetes_rs_scheduler::cli::*;
use kubernetes_rs_scheduler::healthz::{
    build_healthz, healthz_paths, LeaderElectionWatchdog, HEALTHZ_WATCHDOG_TIMEOUT,
};
use kubernetes_rs_scheduler::informer_startup::{self, Phase};
use kubernetes_rs_scheduler::scheduler::Scheduler;
use kubernetes_rs_scheduler::{data_plane, profile, scheduler_config};
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tracing::{info, warn};
use uuid::Uuid;

mod tests {
    use super::*;
    use std::time::Duration;

    fn parse(argv: &[&str]) -> Result<Args, clap::Error> {
        let mut v = vec!["kube-scheduler"];
        v.extend_from_slice(argv);
        Args::try_parse_from(v)
    }

    // component-base/config/options/leaderelectionconfig.go:26-57 flag names.
    #[test]
    fn upstream_leader_elect_flags_are_accepted() {
        let a = parse(&[
            "--leader-elect=true",
            "--leader-elect-lease-duration=30s",
            "--leader-elect-renew-deadline=20s",
            "--leader-elect-retry-period=5s",
            "--leader-elect-resource-lock=leases",
            "--leader-elect-resource-name=my-sched",
            "--leader-elect-resource-namespace=my-ns",
        ])
        .expect("upstream flags must parse");
        let s = a.leader_election_settings().unwrap();
        assert_eq!(
            s,
            LeaderElectionSettings {
                enabled: true,
                lease_duration: Duration::from_secs(30),
                renew_deadline: Duration::from_secs(20),
                retry_period: Duration::from_secs(5),
            }
        );
        assert_eq!(a.leader_election_resource_name, "my-sched");
        assert_eq!(a.leader_election_resource_namespace, "my-ns");
    }

    // pflag BoolVar: bare `--leader-elect` means true; `=false` means false.
    #[test]
    fn leader_elect_bare_and_false() {
        let a = parse(&["--leader-elect"]).unwrap();
        assert!(a.leader_election_settings().unwrap().enabled);
        let a = parse(&["--leader-elect=false"]).unwrap();
        assert!(!a.leader_election_settings().unwrap().enabled);
    }

    #[test]
    fn native_flags_still_work_and_defaults_unchanged() {
        let a = parse(&["--enable-leader-election"]).unwrap();
        let s = a.leader_election_settings().unwrap();
        assert!(s.enabled);
        assert_eq!(s.lease_duration, Duration::from_secs(15));
        assert_eq!(s.renew_deadline, Duration::from_secs(10));
        assert_eq!(s.retry_period, Duration::from_secs(2));
    }

    // Go time.ParseDuration errors surface; only "leases" is a supported lock.
    #[test]
    fn invalid_duration_and_lock_rejected() {
        let a = parse(&["--leader-elect-lease-duration=abc"]).unwrap();
        assert!(a.leader_election_settings().is_err());
        let a = parse(&["--leader-elect-resource-lock=configmaps"]).unwrap();
        assert!(a.leader_election_settings().is_err());
    }

    fn parse_with_matches(argv: &[&str]) -> (Args, clap::ArgMatches) {
        let mut v = vec!["kube-scheduler"];
        v.extend_from_slice(argv);
        let m = <Args as clap::CommandFactory>::command().get_matches_from(v);
        let a = <Args as clap::FromArgMatches>::from_arg_matches(&m).unwrap();
        (a, m)
    }

    // server.go:179-185: /configz reports the effective config, i.e. the flag
    // overrides that the elector actually uses.
    #[test]
    fn effective_config_reflects_leader_election_flags() {
        let (a, m) = parse_with_matches(&[
            "--leader-elect=false",
            "--leader-elect-lease-duration=20s",
            "--leader-elect-renew-deadline=12s",
            "--leader-elect-retry-period=3s",
            "--leader-election-resource-name=my-sched",
            "--leader-election-resource-namespace=my-ns",
        ]);
        let le = a.leader_election_settings().unwrap();
        let cfg = effective_component_config(&a, &m, &le).unwrap();
        let l = &cfg.leader_election;
        assert_eq!(l.leader_elect, Some(false));
        assert_eq!(l.lease_duration, "20s");
        assert_eq!(l.renew_deadline, "12s");
        assert_eq!(l.retry_period, "3s");
        assert_eq!(l.resource_name, "my-sched");
        assert_eq!(l.resource_namespace, "my-ns");
        let (e, ns, name) = leader_election_from_config(&cfg).unwrap();
        assert!(!e.enabled);
        assert_eq!(e.lease_duration, Duration::from_secs(20));
        assert_eq!((ns.as_str(), name.as_str()), ("my-ns", "my-sched"));
    }

    // options.go ApplyLeaderElectionTo: with --config, only flags that were
    // explicitly set override the file; the rest of the file stands.
    #[test]
    fn config_file_leader_election_values_stand_unless_flag_set() {
        let dir = std::env::temp_dir().join(format!("sched-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cfg.yaml");
        std::fs::write(
            &path,
            "apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
leaderElection:
  leaderElect: true
  leaseDuration: 40s
  renewDeadline: 30s
  retryPeriod: 7s
  resourceName: from-file
  resourceNamespace: file-ns
",
        )
        .unwrap();
        let p = path.to_str().unwrap();
        let cfg_flag = format!("--config={p}");
        // No leader-election flags: the file stands.
        let (a, m) = parse_with_matches(&[&cfg_flag]);
        let le = a.leader_election_settings().unwrap();
        let cfg = effective_component_config(&a, &m, &le).unwrap();
        let (e, ns, name) = leader_election_from_config(&cfg).unwrap();
        assert!(e.enabled);
        assert_eq!(e.lease_duration, Duration::from_secs(40));
        assert_eq!(e.renew_deadline, Duration::from_secs(30));
        assert_eq!(e.retry_period, Duration::from_secs(7));
        assert_eq!((ns.as_str(), name.as_str()), ("file-ns", "from-file"));
        // One explicit flag overrides only its own field.
        let (a, m) = parse_with_matches(&[&cfg_flag, "--leader-elect-lease-duration=20s"]);
        let le = a.leader_election_settings().unwrap();
        let cfg = effective_component_config(&a, &m, &le).unwrap();
        let l = &cfg.leader_election;
        assert_eq!(l.lease_duration, "20s");
        assert_eq!(l.renew_deadline, "30s");
        assert_eq!(l.resource_name, "from-file");
        assert_eq!(l.leader_elect, Some(true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    // cmd/kube-scheduler/app/options: DebuggingOptions flags.
    #[test]
    fn profiling_flags_are_accepted() {
        parse(&["--profiling=false", "--contention-profiling=true"])
            .expect("--profiling/--contention-profiling must parse");
        parse(&["--profiling"]).expect("bare --profiling is a pflag bool");
    }
}

/// Upstream-argv fixture (#3908 / #1882): the real kubeadm argv must parse
/// with the expected effective values.
mod upstream_argv_tests {
    use super::*;
    use std::time::Duration;

    fn fixture_argv(text: &str) -> Vec<String> {
        text.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from)
            .collect()
    }

    #[test]
    fn kubeadm_kube_scheduler_argv_parses() {
        let argv = fixture_argv(include_str!("../fixtures/kubeadm-kube-scheduler.args"));
        let args = Args::try_parse_from(&argv).expect("kubeadm argv must parse");
        assert_eq!(
            args.kubeconfig.as_deref(),
            Some("/etc/kubernetes/scheduler.conf")
        );
        let le = args.leader_election_settings().unwrap();
        assert!(le.enabled);
        assert_eq!(le.lease_duration, Duration::from_secs(15));
        let c = component_secure_serving(&args);
        assert_eq!(c.secure_serving.bind_port, 10259);
        assert_eq!(c.secure_serving.bind_address.to_string(), "127.0.0.1");
    }
}

mod secure_serving_flag_tests {
    use super::*;

    // cmd/kube-scheduler/app/options/options.go:119-128 (DefaultKubeSchedulerPort)
    #[test]
    fn default_secure_port_is_10259() {
        let args = Args::try_parse_from(["scheduler"]).unwrap();
        let c = component_secure_serving(&args);
        assert_eq!(c.secure_serving.bind_port, 10259);
    }

    // `--secure-port` / `--bind-address` (apiserver SecureServingOptions.AddFlags)
    #[test]
    fn secure_port_and_bind_address_flags_apply() {
        let args = Args::try_parse_from([
            "scheduler",
            "--secure-port=1234",
            "--bind-address=127.0.0.1",
        ])
        .unwrap();
        let c = component_secure_serving(&args);
        assert_eq!(c.secure_serving.bind_port, 1234);
        assert_eq!(c.secure_serving.bind_address.to_string(), "127.0.0.1");
    }

    // upstream has no plain-HTTP metrics port, so the flag is gone
    #[test]
    fn insecure_metrics_port_flag_is_gone() {
        assert!(Args::try_parse_from(["scheduler", "--metrics-port=8081"]).is_err());
    }
}
