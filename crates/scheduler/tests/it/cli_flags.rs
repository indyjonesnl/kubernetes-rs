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
use kubernetes_rs_scheduler::healthz::{build_healthz, healthz_paths, HEALTHZ_WATCHDOG_TIMEOUT};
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

    // Defaults: componentbaseconfig / scheduler defaults.go:144-152.
    #[test]
    fn client_connection_defaults_are_50_qps_100_burst() {
        let (a, m) = parse_with_matches(&[]);
        let le = a.leader_election_settings().unwrap();
        let cc = effective_component_config(&a, &m, &le)
            .unwrap()
            .client_connection;
        assert_eq!(cc.qps, 50.0);
        assert_eq!(cc.burst, 100);
        assert_eq!(cc.content_type, "application/vnd.kubernetes.protobuf");
    }

    // options.go:135-160 ApplyDeprecated: a passed flag overrides the default.
    #[test]
    fn kube_api_flags_override_client_connection_without_config() {
        let (a, m) = parse_with_matches(&["--kube-api-qps=7.5", "--kube-api-burst=11"]);
        let le = a.leader_election_settings().unwrap();
        let cc = effective_component_config(&a, &m, &le)
            .unwrap()
            .client_connection;
        assert_eq!(cc.qps, 7.5);
        assert_eq!(cc.burst, 11);
    }

    // options.go:224-227: with --config the deprecated client flags are not
    // applied ("This parameter is ignored if a config file is specified").
    #[test]
    fn kube_api_flags_are_ignored_with_a_config_file() {
        let dir = std::env::temp_dir().join(format!("sched-cc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cfg.yaml");
        std::fs::write(
            &file,
            "apiVersion: kubescheduler.config.k8s.io/v1\nkind: KubeSchedulerConfiguration\nclientConnection:\n  qps: 3\n  burst: 4\n",
        )
        .unwrap();
        let (a, m) = parse_with_matches(&[
            "--config",
            file.to_str().unwrap(),
            "--kube-api-qps=99",
            "--kube-api-burst=199",
        ]);
        let le = a.leader_election_settings().unwrap();
        let cc = effective_component_config(&a, &m, &le)
            .unwrap()
            .client_connection;
        assert_eq!((cc.qps, cc.burst), (3.0, 4));
        let _ = std::fs::remove_dir_all(dir);
    }

    // options.go:151-153 ApplyDeprecated, and createKubeConfig (:388-389).
    #[test]
    fn kube_api_content_type_reaches_both_clients() {
        let (a, m) = parse_with_matches(&["--kube-api-content-type=application/json"]);
        let le = a.leader_election_settings().unwrap();
        let mut cc = effective_component_config(&a, &m, &le)
            .unwrap()
            .client_connection;
        assert_eq!(cc.content_type, "application/json");
        cc.accept_content_types = "application/yaml".to_owned();
        let (client, events) =
            build_scheduler_clients("http://127.0.0.1:1", true, None, None, None, None, &cc)
                .unwrap();
        for c in [client, events] {
            assert_eq!(c.content_config().content_type, "application/json");
            assert_eq!(c.content_config().accept_content_types, "application/yaml");
        }
    }

    // client-go rest/config.go:370-381: QPS 0 and burst 0 mean the defaults,
    // a negative QPS disables throttling.
    #[test]
    fn zero_qps_and_burst_mean_the_client_go_defaults() {
        let limits = |qps: f32, burst: i32| {
            let cc = kubernetes_rs_scheduler::component_config::ClientConnectionConfiguration {
                qps,
                burst,
                ..Default::default()
            };
            let (client, events) =
                build_scheduler_clients("http://127.0.0.1:1", true, None, None, None, None, &cc)
                    .unwrap();
            assert_eq!(
                (client.qps(), client.burst()),
                (events.qps(), events.burst())
            );
            (client.qps(), client.burst())
        };
        assert_eq!(limits(0.0, 0), (5.0, 10.0));
        assert_eq!(limits(50.0, 100), (50.0, 100.0));
        assert_eq!(limits(-1.0, 7), (-1.0, 7.0));
    }

    // options.go:205: `--master` overrides the kubeconfig's server address;
    // it is the same override as `--api-server-url`.
    #[test]
    fn master_flag_is_the_server_url_override() {
        let (a, _) = parse_with_matches(&["--master=https://10.0.0.1:6443"]);
        assert_eq!(a.api_server_url.as_deref(), Some("https://10.0.0.1:6443"));
    }

    // RecommendedDefaultLeaderElectionConfiguration
    // (component-base/config/v1alpha1/defaults.go): `LeaderElect` is true.
    #[test]
    fn leader_election_defaults_to_on() {
        for (argv, expected) in [
            (&[][..], true),
            (&["--leader-elect=false"][..], false),
            (&["--enable-leader-election"][..], true),
        ] {
            let (a, m) = parse_with_matches(argv);
            let le = a.leader_election_settings().unwrap();
            let cfg = effective_component_config(&a, &m, &le).unwrap();
            assert_eq!(cfg.leader_election.leader_elect, Some(expected), "{argv:?}");
            assert_eq!(
                leader_election_from_config(&cfg).unwrap().0.enabled,
                expected
            );
        }
    }

    // resourcelock.New: every lock type but `leases` is rejected.
    #[test]
    fn unsupported_resource_locks_are_rejected() {
        check_resource_lock("leases").unwrap();
        assert_eq!(
            check_resource_lock("endpoints").unwrap_err().to_string(),
            "endpoints lock is removed, migrate to leases"
        );
        assert_eq!(
            check_resource_lock("bogus").unwrap_err().to_string(),
            "Invalid lock-type bogus"
        );
    }

    // options.go Config: the first profile's scheduler name records the election.
    #[test]
    fn leader_election_events_use_the_first_profile_name() {
        use kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration;
        let cfg = KubeSchedulerConfiguration::from_yaml(
            "profiles:\n- schedulerName: first\n- schedulerName: second\n",
        )
        .unwrap();
        assert_eq!(leader_election_event_source(&cfg), "first");
        let (a, _) = parse_with_matches(&[]);
        let cfg = load_component_config(&a).unwrap();
        assert_eq!(leader_election_event_source(&cfg), "default-scheduler");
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
        let (a, m) = parse_with_matches(&[&cfg_flag, "--leader-elect-lease-duration=35s"]);
        let le = a.leader_election_settings().unwrap();
        let cfg = effective_component_config(&a, &m, &le).unwrap();
        let l = &cfg.leader_election;
        assert_eq!(l.lease_duration, "35s");
        assert_eq!(l.renew_deadline, "30s");
        assert_eq!(l.resource_name, "from-file");
        assert_eq!(l.leader_elect, Some(true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    // options.go ApplyTo: a `--config` file is validated after the leader
    // election flags (validation.go:40-48, component-base/config/validation).
    #[test]
    fn config_file_is_validated() {
        let dir = std::env::temp_dir().join(format!("sched-invalid-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cfg.yaml");
        let cfg_flag = format!("--config={}", path.to_str().unwrap());
        let run = |body: &str, flags: &[&str]| {
            std::fs::write(
                &path,
                format!(
                    "apiVersion: kubescheduler.config.k8s.io/v1\n\
                     kind: KubeSchedulerConfiguration\n{body}"
                ),
            )
            .unwrap();
            let mut argv = vec![cfg_flag.as_str()];
            argv.extend_from_slice(flags);
            let (a, m) = parse_with_matches(&argv);
            let le = a.leader_election_settings().unwrap();
            effective_component_config(&a, &m, &le)
                .map(|_| ())
                .map_err(|e| e.to_string())
        };

        let err = run("clientConnection:\n  burst: -1\n", &[]).unwrap_err();
        assert!(
            err.contains("clientConnection.burst: Invalid value: -1: must be non-negative"),
            "{err}"
        );
        let err = run(
            "leaderElection:\n  leaseDuration: 10s\n  renewDeadline: 10s\n",
            &[],
        )
        .unwrap_err();
        assert!(
            err.contains("leaderElection.leaseDuration: Invalid value: \"10s\": must be greater than `RenewDeadline`"),
            "{err}"
        );
        let err = run("leaderElection:\n  retryPeriod: -1s\n", &[]).unwrap_err();
        assert!(
            err.contains(
                "leaderElection.retryPeriod: Invalid value: \"-1s\": must be greater than zero"
            ),
            "{err}"
        );
        let err = run("leaderElection:\n  resourceLock: configmap\n", &[]).unwrap_err();
        assert!(
            err.contains("leaderElection.resourceLock: Invalid value: \"configmap\": resourceLock value must be \"leases\""),
            "{err}"
        );
        // A malformed duration fails the decode, whether the election is on
        // or a flag overrides the field.
        for field in ["leaseDuration", "renewDeadline", "retryPeriod"] {
            for (elect, flags) in [
                (true, &[][..]),
                (false, &[][..]),
                (true, &["--leader-elect-lease-duration=60s"][..]),
            ] {
                let body = format!("leaderElection:\n  leaderElect: {elect}\n  {field}: invalid\n");
                let err = run(&body, flags).unwrap_err();
                assert!(err.contains(&format!("leaderElection.{field}: ")), "{err}");
            }
        }
        // A flag is applied before the file is validated.
        let err = run("", &["--leader-elect-renew-deadline=20s"]).unwrap_err();
        assert!(
            err.contains("must be greater than `RenewDeadline`"),
            "{err}"
        );

        // Nothing about the election is checked when it is off, except by
        // the resourceLock rule, which is off with it.
        run(
            "leaderElection:\n  leaderElect: false\n  leaseDuration: 1s\n  resourceLock: configmap\n",
            &[],
        )
        .unwrap();
        // A zero duration is unset, so it takes the recommended default
        // (RecommendedDefaultLeaderElectionConfiguration).
        run("leaderElection:\n  leaseDuration: 0s\n", &[]).unwrap();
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

/// `--pod-max-in-unschedulable-pods-duration` (deprecated.go:53) reaches the
/// scheduling queue (server.go:457).
#[tokio::test]
async fn pod_max_in_unschedulable_pods_duration_reaches_the_queue() {
    use clap::Parser;
    use kubernetes_rs_scheduler::cli::Args;

    let default = Args::try_parse_from(["scheduler"]).unwrap();
    assert_eq!(
        default.pod_max_in_unschedulable_pods_duration,
        std::time::Duration::from_secs(300)
    );
    let args = Args::try_parse_from([
        "scheduler",
        "--pod-max-in-unschedulable-pods-duration=1m30s",
    ])
    .unwrap();

    let storage = std::sync::Arc::new(kubernetes_rs_storage::memory::MemoryStorage::new());
    let scheduler = std::sync::Arc::new(
        kubernetes_rs_scheduler::scheduler::Scheduler::new_with_name(
            storage,
            2,
            "default-scheduler".to_string(),
        )
        .with_pod_max_in_unschedulable_pods_duration(args.pod_max_in_unschedulable_pods_duration),
    );
    let queue = scheduler.start_informers().await;
    assert_eq!(
        queue.pod_max_in_unschedulable_pods_duration,
        std::time::Duration::from_secs(90)
    );
}

mod debug_routes_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    async fn statuses(argv: &[&str]) -> [StatusCode; 2] {
        let argv: Vec<&str> = std::iter::once("kube-scheduler")
            .chain(argv.iter().copied())
            .collect();
        let cmd = <Args as clap::CommandFactory>::command();
        let matches = cmd.clone().get_matches_from(argv);
        let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches).unwrap();
        let le = args.leader_election_settings().unwrap();
        let config = effective_component_config(&args, &matches, &le).unwrap();
        let app = secure_app(
            &config,
            Arc::new(MetricsRegistry::new()),
            kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches),
            build_healthz(
                None,
                LifecycleSignal::new("ShutdownInitiated"),
                Arc::new(AtomicBool::new(false)),
            ),
            Router::new(),
        )
        .unwrap();
        let mut out = [StatusCode::OK; 2];
        for (status, path) in out.iter_mut().zip(["/debug/flags", "/debug/pprof/"]) {
            let request = Request::get(path).body(Body::empty()).unwrap();
            *status = app.clone().oneshot(request).await.unwrap().status();
        }
        out
    }

    const SERVED: [StatusCode; 2] = [StatusCode::OK; 2];
    const ABSENT: [StatusCode; 2] = [StatusCode::NOT_FOUND; 2];

    /// `newEndpointsHandler` (cmd/kube-scheduler/app/server.go:380-385):
    /// `enableProfiling`, true by default, installs the debug routes.
    #[tokio::test]
    async fn debug_routes_are_served_unless_profiling_is_off() {
        assert_eq!(statuses(&[]).await, SERVED);
        assert_eq!(statuses(&["--profiling=false"]).await, ABSENT);
    }

    /// The deprecated flag is ignored with `--config`
    /// (app/options/options.go:142-147, deprecated.go:44-45).
    #[tokio::test]
    async fn the_config_file_decides_profiling_when_one_is_given() {
        let dir = std::env::temp_dir().join(format!("sched-prof-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cfg.yaml");
        std::fs::write(
            &file,
            "apiVersion: kubescheduler.config.k8s.io/v1\nkind: KubeSchedulerConfiguration\nenableProfiling: false\n",
        )
        .unwrap();
        let path = file.to_str().unwrap();
        assert_eq!(
            statuses(&["--config", path, "--profiling=true"]).await,
            ABSENT
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
