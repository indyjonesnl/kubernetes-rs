// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use axum::{routing::get, Router};
use clap::Parser;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_middleware::healthz::{
    install_handler, install_livez_handler, install_readyz_handler,
};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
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

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-scheduler")]
#[command(about = "kubernetes-rs Scheduler - Assigns pods to nodes")]
struct Args {
    /// Etcd endpoints (comma-separated)
    #[arg(long, default_value = "http://localhost:2379")]
    etcd_servers: String,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    data_dir: String,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Comma-separated `[component:]Gate=bool` pairs, e.g.
    /// `StorageCapacityScoring=true` or `kube:StorageCapacityScoring=true`;
    /// may be repeated (upstream `--feature-gates`,
    /// compatibility/registry.go:249-253). The component prefix defaults to
    /// `kube`; do not mix prefixed and unprefixed pairs.
    #[arg(long)]
    feature_gates: Vec<String>,

    /// The version the component emulates (APIs, features, ...), as
    /// `[component=]major.minor`, e.g. `--emulated-version=1.34`. Options are:
    /// kube=1.32..1.35(default:1.35) (upstream `--emulated-version`,
    /// compatibility/registry.go:231-236).
    #[arg(long, value_delimiter = ',')]
    emulated_version: Vec<String>,

    /// The min version of control plane components the server should be
    /// compatible with; must be <= `--emulated-version`. Options are:
    /// kube=1.32..1.35(default:1.34) (upstream `--min-compatibility-version`,
    /// compatibility/registry.go:243-247).
    #[arg(long, value_delimiter = ',')]
    min_compatibility_version: Vec<String>,

    /// Path to a KubeSchedulerConfiguration file (YAML/JSON). Every profile is
    /// defaulted and validated like upstream (`profile.NewMap`); a pod is
    /// scheduled by the profile named in its `spec.schedulerName`, using that
    /// profile's `VolumeBinding` args (bindTimeoutSeconds, shape).
    #[arg(long)]
    config: Option<String>,

    /// If set, write the defaulted configuration values to this file and exit
    /// (cmd/kube-scheduler/app/options/options.go:204, configfile.go
    /// `LogOrWriteConfig`).
    #[arg(long)]
    write_config_to: Option<String>,

    /// Scheduling interval in seconds
    #[arg(long, default_value = "2")]
    interval: u64,

    /// API-server URL. When set, the scheduler runs in API mode: reads come
    /// from pods/nodes informers and writes go through the binding subresource,
    /// status PUT, and event POSTs, with no direct storage handle. Used by the
    /// in-cluster static pod. When unset, the scheduler uses the storage backend
    /// (all-in-one binary path).
    #[arg(long)]
    api_server_url: Option<String>,

    /// Path to a kubeconfig for API mode (client cert/CA + server URL). When
    /// given, its CA validates the api-server's TLS cert; an absent CA means the
    /// connection trusts the system roots (or, with --insecure-skip-tls-verify,
    /// skips verification).
    #[arg(long)]
    kubeconfig: Option<String>,

    /// Skip TLS verification for the api-server connection in API mode.
    #[arg(long)]
    insecure_skip_tls_verify: bool,

    /// `SecureServing` (`--secure-port`, `--bind-address`, `--tls-cert-file`, ...)
    /// of kube-scheduler (cmd/kube-scheduler/app/options/options.go:119-128).
    #[command(flatten)]
    secure_serving: kubernetes_rs_middleware::secure_serving::options::SecureServingFlags,

    /// `Authentication` (`--authentication-kubeconfig`, `--client-ca-file`, ...).
    #[command(flatten)]
    authentication: kubernetes_rs_middleware::secure_serving::options::AuthenticationFlags,

    /// `Authorization` (`--authorization-kubeconfig`, ...).
    #[command(flatten)]
    authorization: kubernetes_rs_middleware::secure_serving::options::AuthorizationFlags,

    /// Enable leader election (for HA)
    #[arg(long)]
    enable_leader_election: bool,

    /// Leader election identity (unique for each instance)
    #[arg(long)]
    leader_election_identity: Option<String>,

    /// Leader election lock key (etcd key of the retired etcd-lease elector;
    /// accepted and ignored, the lock is now a Lease -- see
    /// `--leader-election-resource-namespace` / `--leader-election-resource-name`).
    #[arg(long, hide = true)]
    leader_election_lock_key: Option<String>,

    /// Namespace of the leader-election Lease
    /// (`--leader-elect-resource-namespace`, kube-system by default).
    #[arg(
        long,
        alias = "leader-elect-resource-namespace",
        default_value = "kube-system"
    )]
    leader_election_resource_namespace: String,

    /// Name of the leader-election Lease (`--leader-elect-resource-name`).
    #[arg(
        long,
        alias = "leader-elect-resource-name",
        default_value = "kube-scheduler"
    )]
    leader_election_resource_name: String,

    /// Leader election lease duration in seconds
    /// (`LeaseDuration`, 15s: component-base v1alpha1 defaults.go:37-39)
    #[arg(long, default_value = "15")]
    leader_election_lease_duration: u64,

    /// Seconds the acting leader retries refreshing leadership before giving up
    /// (`RenewDeadline`, 10s: defaults.go:40-42)
    #[arg(long, default_value = "10")]
    leader_election_renew_deadline: u64,

    /// Seconds between tries of leader-election actions
    /// (`RetryPeriod`, 2s: defaults.go:43-45)
    #[arg(long, default_value = "2")]
    leader_election_retry_period: u64,

    /// Upstream `--leader-elect` (leaderelectionconfig.go:26-30), a pflag
    /// bool: bare or `=true` enables; overrides `--enable-leader-election`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    leader_elect: Option<bool>,

    /// Upstream `--leader-elect-lease-duration` (Go duration, e.g. `15s`).
    #[arg(long)]
    leader_elect_lease_duration: Option<String>,

    /// Upstream `--leader-elect-renew-deadline` (Go duration, e.g. `10s`).
    #[arg(long)]
    leader_elect_renew_deadline: Option<String>,

    /// Upstream `--leader-elect-retry-period` (Go duration, e.g. `2s`).
    #[arg(long)]
    leader_elect_retry_period: Option<String>,

    /// Upstream `--leader-elect-resource-lock`; only `leases` is supported
    /// (leaderelectionconfig.go:48-50).
    #[arg(long)]
    leader_elect_resource_lock: Option<String>,

    /// Upstream `--profiling` (DebuggingOptions). Accepted for argv
    /// compatibility; the scheduler exposes no pprof handlers, so it is ignored.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    profiling: Option<bool>,

    /// Upstream `--contention-profiling`. Accepted and ignored, as above.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    contention_profiling: Option<bool>,
}

/// Effective leader-election settings after resolving the upstream flag
/// names (`--leader-elect*`) over the native `--leader-election-*` ones.
#[derive(Debug, PartialEq)]
struct LeaderElectionSettings {
    enabled: bool,
    lease_duration: std::time::Duration,
    renew_deadline: std::time::Duration,
    retry_period: std::time::Duration,
}

impl Args {
    /// Upstream flag names win over the native ones when given.
    fn leader_election_settings(&self) -> Result<LeaderElectionSettings, String> {
        let dur =
            |flag: &str, v: &Option<String>, native: u64| -> Result<std::time::Duration, String> {
                match v {
                    None => Ok(std::time::Duration::from_secs(native)),
                    Some(s) => {
                        let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)
                            .map_err(|e| format!("invalid value {s:?} for --{flag}: {e}"))?;
                        Ok(std::time::Duration::from_nanos(ns.max(0) as u64))
                    }
                }
            };
        if let Some(lock) = &self.leader_elect_resource_lock {
            if lock != "leases" {
                return Err(format!(
                    "invalid --leader-elect-resource-lock {lock:?}: only \"leases\" is supported"
                ));
            }
        }
        Ok(LeaderElectionSettings {
            enabled: self.leader_elect.unwrap_or(self.enable_leader_election),
            lease_duration: dur(
                "leader-elect-lease-duration",
                &self.leader_elect_lease_duration,
                self.leader_election_lease_duration,
            )?,
            renew_deadline: dur(
                "leader-elect-renew-deadline",
                &self.leader_elect_renew_deadline,
                self.leader_election_renew_deadline,
            )?,
            retry_period: dur(
                "leader-elect-retry-period",
                &self.leader_elect_retry_period,
                self.leader_election_retry_period,
            )?,
        })
    }
}

/// `statusz.Install` behind the `ComponentStatusz` gate
/// (cmd/kube-scheduler/app/server.go:394-396). Upstream builds the registry from
/// `compatibility.DefaultBuildEffectiveVersion()` (not the flag-derived
/// effective version) and `pathRecorderMux.ListedPaths()`; the listed paths are
/// the health/metric paths the server serves, plus `/flagz` when its gate is on.
fn install_statusz(
    app: Router,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    listed_paths: Vec<String>,
) -> Router {
    // `flagz.Install` behind the `ComponentFlagz` gate, before statusz
    // (cmd/kube-scheduler/app/server.go:388-392; reader from
    // cmd/kube-scheduler/app/options/options.go:270-274).
    let app = kubernetes_rs_common::flagz::install_if_enabled(
        app,
        "kube-scheduler",
        Some(Box::new(flags)),
    );
    kubernetes_rs_common::statusz::install_if_enabled(app, "kube-scheduler", || {
        let mut paths = listed_paths.clone();
        if kubernetes_rs_common::feature_gates::enabled(
            kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
        ) {
            paths.push("/flagz".to_string());
        }
        kubernetes_rs_common::statusz::Registry::new(Some(
            kubernetes_rs_common::compatibility::default_build_effective_version(),
        ))
        .with_listed_paths(paths)
    })
}

/// The `SecureServing` / `Authentication` / `Authorization` options of
/// kube-scheduler with the command line applied
/// (cmd/kube-scheduler/app/options/options.go:119-128).
fn component_secure_serving(
    args: &Args,
) -> kubernetes_rs_middleware::secure_serving::ComponentSecureServing {
    let mut c = kubernetes_rs_middleware::secure_serving::ComponentSecureServing::for_scheduler();
    c.apply_flags(
        &args.secure_serving,
        &args.authentication,
        &args.authorization,
    );
    c
}

/// `utilerrors.NewAggregate(errs).Error()` of the options `Validate`.
fn aggregate_errors(errs: &[String]) -> String {
    if errs.len() == 1 {
        errs[0].clone()
    } else {
        format!("[{}]", errs.join(", "))
    }
}

/// The scheduler's `ComponentConfig` (`--config` or the defaults), defaulted:
/// what `cc.ComponentConfig` holds in `Run`.
fn load_component_config(
    args: &Args,
) -> Result<kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration> {
    use kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration;
    let mut cfg = match &args.config {
        Some(path) => KubeSchedulerConfiguration::from_yaml(
            &std::fs::read_to_string(path).map_err(|e| anyhow::anyhow!("--config: {e}"))?,
        )
        .map_err(|e| anyhow::anyhow!("--config: {e}"))?,
        None => KubeSchedulerConfiguration::default(),
    };
    cfg.set_defaults();
    Ok(cfg)
}

/// The configuration the scheduler actually runs with: `cc.ComponentConfig` after
/// the leader-election flags are applied on top of the `--config` file.
///
/// Ported from `Options.ApplyLeaderElectionTo`
/// (`cmd/kube-scheduler/app/options/options.go:162-191`): each flag overrides
/// the corresponding field only when it was explicitly set
/// (`leaderelection.Changed(...)`); unset flags leave the file's value alone.
/// `/configz` (server.go:179-185, `cz.Set(cc.ComponentConfig)`) and the elector
/// (`makeLeaderElectionConfig`, options.go:347) both consume this one config.
///
/// Deviation, pre-existing: without `--config` the native flag defaults apply
/// (leader election off unless `--enable-leader-election`/`--leader-elect`)
/// instead of upstream's `LeaderElect=true` default.
fn effective_component_config(
    args: &Args,
    matches: &clap::ArgMatches,
    le: &LeaderElectionSettings,
) -> Result<kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration> {
    use clap::parser::ValueSource;
    use kubernetes_rs_common::go_duration::format_go_duration;
    let mut cfg = load_component_config(args)?;
    let no_file = args.config.is_none();
    let set = |id: &str| {
        no_file
            || matches!(
                matches.value_source(id),
                Some(ValueSource::CommandLine | ValueSource::EnvVariable)
            )
    };
    let l = &mut cfg.leader_election;
    if args.leader_elect.is_some() || set("enable_leader_election") {
        l.leader_elect = Some(le.enabled);
    }
    if args.leader_elect_lease_duration.is_some() || set("leader_election_lease_duration") {
        l.lease_duration = format_go_duration(le.lease_duration.as_nanos() as i64);
    }
    if args.leader_elect_renew_deadline.is_some() || set("leader_election_renew_deadline") {
        l.renew_deadline = format_go_duration(le.renew_deadline.as_nanos() as i64);
    }
    if args.leader_elect_retry_period.is_some() || set("leader_election_retry_period") {
        l.retry_period = format_go_duration(le.retry_period.as_nanos() as i64);
    }
    if set("leader_election_resource_name") {
        l.resource_name = args.leader_election_resource_name.clone();
    }
    if set("leader_election_resource_namespace") {
        l.resource_namespace = args.leader_election_resource_namespace.clone();
    }
    if let Some(lock) = &args.leader_elect_resource_lock {
        l.resource_lock = lock.clone();
    }
    Ok(cfg)
}

/// The elector's settings, read from the same effective config `/configz`
/// reports (`makeLeaderElectionConfig`, options.go:347-375).
fn leader_election_from_config(
    cfg: &kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration,
) -> Result<(LeaderElectionSettings, String, String)> {
    let l = &cfg.leader_election;
    let dur = |name: &str, s: &str| -> Result<std::time::Duration> {
        let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)
            .map_err(|e| anyhow::anyhow!("invalid leaderElection.{name} {s:?}: {e}"))?;
        Ok(std::time::Duration::from_nanos(ns.max(0) as u64))
    };
    Ok((
        LeaderElectionSettings {
            enabled: l.leader_elect.unwrap_or(false),
            lease_duration: dur("leaseDuration", &l.lease_duration)?,
            renew_deadline: dur("renewDeadline", &l.renew_deadline)?,
            retry_period: dur("retryPeriod", &l.retry_period)?,
        },
        l.resource_namespace.clone(),
        l.resource_name.clone(),
    ))
}

/// Serve `/metrics`, `/healthz`, `/livez`, `/readyz`, `/statusz` and `/flagz`
/// over the secure port behind the authentication and authorization filters, as
/// `cmd/kube-scheduler/app/server.go:250-254` + `:340-352` (`buildHandlerChain`)
/// do. Health handlers are installed before statusz so `/statusz` lists them.
/// There is no insecure port upstream, and a failure to set up secure
/// serving is fatal.
async fn serve_secure(
    args: &Args,
    component_config: &kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration,
    gather: impl Fn() -> String + Clone + Send + Sync + 'static,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    healthz: kubernetes_rs_scheduler::healthz::HealthzMaterial,
) -> Result<()> {
    let component = component_secure_serving(args);
    let errs = component.validate();
    if !errs.is_empty() {
        anyhow::bail!("{}", aggregate_errors(&errs));
    }
    // Configz registration (cmd/kube-scheduler/app/server.go:179-185).
    let configz = Arc::new(kubernetes_rs_scheduler::configz::ConfigRegistry::default());
    configz
        .new_config("componentconfig")
        .map_err(|e| anyhow::anyhow!("unable to register configz: {e}"))?;
    configz
        .set("componentconfig", serde_json::to_value(component_config)?)
        .map_err(|e| anyhow::anyhow!("unable to register configz: {e}"))?;
    let mut listed_paths = vec!["/metrics".to_string()];
    listed_paths.push(kubernetes_rs_scheduler::configz::DEFAULT_CONFIGZ_PATH.to_string());
    listed_paths.extend(healthz_paths());
    // `installMetricHandler` (server.go:356-357): `configz.InstallHandler(mux)`.
    let app = Router::new()
        .route("/metrics", get(move || async move { gather() }))
        .merge(kubernetes_rs_scheduler::configz::install_handler(configz));
    let app = install_handler(app, healthz.checks);
    let app = install_livez_handler(app, vec![]);
    let app = install_readyz_handler(app, healthz.readyz_checks);
    let app = install_statusz(app, flags, listed_paths);
    component
        .serve(app)
        .await
        .map_err(|e| anyhow::anyhow!("failed to start secure serving: {e}"))?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd.clone().get_matches();
    let flags = kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches);
    let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();

    kubernetes_rs_common::tracing::init_basic_tracing("scheduler", &args.log_level)?;

    // `ComponentGlobalsRegistry.Set()` (cmd/kube-scheduler/app/server.go:105) then
    // options `Validate` (compatibility/registry.go:430-451).
    let effective_version = kubernetes_rs_common::compatibility::apply_flags(
        &args.emulated_version,
        &args.min_compatibility_version,
        &args.feature_gates,
    )
    .map_err(|e| anyhow::anyhow!("invalid --feature-gates/--emulated-version: {e}"))?;
    // `ComponentGlobalsRegistry.AddMetrics()` (cmd/kube-scheduler/app/server.go:165;
    // component-base/compatibility/registry.go:123-131): record `version_info`.
    kubernetes_rs_common::compat_version_metrics::add_metrics(
        kubernetes_rs_common::compatibility::DEFAULT_KUBE_COMPONENT,
        &effective_version,
    );

    if args.profiling == Some(true) || args.contention_profiling == Some(true) {
        warn!("--profiling/--contention-profiling are accepted and ignored: no pprof handlers are served");
    }
    let flag_le = args
        .leader_election_settings()
        .map_err(|e| anyhow::anyhow!(e))?;

    let component_config = effective_component_config(&args, &matches, &flag_le)?;
    let (le, le_namespace, le_name) = leader_election_from_config(&component_config)?;
    if let Some(out) = args.write_config_to.as_deref() {
        use kubernetes_rs_scheduler::component_config::write_config;
        write_config(out, &component_config).map_err(|e| anyhow::anyhow!(e))?;
        info!(file = out, "Wrote configuration");
        std::process::exit(0);
    }

    let profiles = match &args.config {
        Some(path) => {
            scheduler_config::load_profiles(path).map_err(|e| anyhow::anyhow!("--config: {e}"))?
        }
        None => profile::Map::new_map(vec![profile::Profile::named(
            profile::DEFAULT_SCHEDULER_NAME,
        )])
        .map_err(|e| anyhow::anyhow!(e))?,
    };

    let extenders = match &args.config {
        Some(path) => {
            scheduler_config::load_extenders(path).map_err(|e| anyhow::anyhow!("--config: {e}"))?
        }
        None => Vec::new(),
    };

    info!(
        "Starting kubernetes-rs Scheduler {}",
        kubernetes_rs_common::build_info::version_line()
    );

    // API mode (in-cluster static pod): no storage backend, no leader election
    // (single instance by design). Reads come from informers; writes go through
    // the binding subresource + status + events. Resolve the api-server URL and
    // CA from --kubeconfig (preferred) or the explicit flags.
    if args.api_server_url.is_some() || args.kubeconfig.is_some() {
        return run_api_mode(args, &component_config, &profiles, flags).await;
    }

    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Using SQLite storage backend at: {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir.clone(),
            }
        }
        _ => {
            let endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Connecting to etcd: {:?}", endpoints);
            StorageConfig::Etcd {
                endpoints,
                tls: None,
            }
        }
    };
    let storage = Arc::new(StorageBackend::new(storage_config).await?);

    // Initialize metrics
    // `metrics.Register()` (pkg/scheduler/metrics/metrics.go): the upstream
    // collectors in the process-wide registry `/metrics` serves.
    let _ = kubernetes_rs_scheduler::metrics::metrics();
    let metrics = Arc::new(MetricsRegistry::new().with_scheduler_metrics()?);
    let metrics_clone = metrics.clone();
    // cmd/kube-scheduler/app/server.go:150-156: SetupSignalHandler (SIGTERM+SIGINT)
    // cancels the run context. Created before secure serving starts so the
    // shutdown healthz check can fire even if the port never comes up.
    let ctx = kubernetes_rs_common::signal::setup_signal_context();

    // cmd/kube-scheduler/app/server.go:150-158: the signal-cancellation side
    // effect is surfaced to /readyz via the shutdown check. Mirrors the
    // goroutine that closes `shutdownInitiated` on ctx cancel.
    let shutdown_initiated = LifecycleSignal::new("ShutdownInitiated");
    let shutdown_task_ctx = ctx.clone();
    let shutdown_task_signal = shutdown_initiated.clone();
    tokio::spawn(async move {
        shutdown_task_ctx.cancelled().await;
        shutdown_task_signal.signal();
    });

    // cmd/kube-scheduler/app/server.go:183-204 + options.go:373-374: the
    // `leaderElection` watchdog watches the elector; `handlers_synced` is set by
    // `Scheduler::start_informers` once `WaitForHandlersSync` returns
    // (server.go:284-289).
    let handlers_synced = Arc::new(AtomicBool::new(false));
    let watchdog = le
        .enabled
        .then(|| Arc::new(LeaderElectionWatchdog::new(HEALTHZ_WATCHDOG_TIMEOUT)));
    let healthz = build_healthz(
        watchdog.clone(),
        shutdown_initiated,
        handlers_synced.clone(),
    );
    serve_secure(
        &args,
        &component_config,
        move || metrics_clone.gather(),
        flags,
        healthz,
    )
    .await?;

    // Leader election
    if le.enabled {
        let identity = args
            .leader_election_identity
            .unwrap_or_else(|| format!("scheduler-{}", Uuid::new_v4()));
        if args.leader_election_lock_key.is_some() {
            warn!("--leader-election-lock-key is ignored: the lock is a coordination.k8s.io Lease");
        }

        info!(identity = %identity, "Leader election enabled - starting in follower mode");

        // cmd/kube-scheduler/app/server.go:310-322 OnStoppedLeading: exit 0 if
        // asked to terminate, otherwise "Leaderelection lost" and exit 1.
        let stopped_ctx = ctx.clone();
        let elector = Arc::new(kubernetes_rs_common::leaderelection::LeaderElector::new(
            kubernetes_rs_common::leaderelection::ElectionConfig {
                lock: Arc::new(
                    kubernetes_rs_storage::lease_lock::LeaseLock::new(
                        storage.clone(),
                        le_namespace.clone(),
                        le_name.clone(),
                        identity.clone(),
                    )
                    // LockConfig.EventRecorder (options.go makeLeaderElectionConfig).
                    .with_event_recorder(
                        kubernetes_rs_storage::EventRecorder::new(storage.clone()),
                        "default-scheduler",
                    ),
                ),
                lease_duration: le.lease_duration,
                renew_deadline: le.renew_deadline,
                retry_period: le.retry_period,
                // ReleaseOnCancel: true (cmd/kube-scheduler/app/options/options.go:375).
                release_on_cancel: true,
                // The fixed constant, not the lease name (options.go:374).
                name: "kube-scheduler".to_string(),
                callbacks: kubernetes_rs_common::leaderelection::LeaderCallbacks {
                    on_started_leading: Arc::new(|_| {}),
                    on_stopped_leading: Arc::new(move || {
                        if stopped_ctx.is_cancelled() {
                            info!("Requested to terminate, exiting");
                            std::process::exit(0);
                        }
                        tracing::error!("Leaderelection lost");
                        std::process::exit(1);
                    }),
                    on_new_leader: None,
                },
                watch_dog: None,
            },
        )?);
        // `leaderElector.Run(ctx)`; on cancel it releases the lock before
        // returning, then OnStoppedLeading exits 0.
        // Wire the watchdog to the elector once it exists (adapted to the
        // adaptor being created before the elector; healthzadaptor.go:55-59).
        if let Some(w) = &watchdog {
            w.set_elector(elector.clone());
        }
        let election = {
            let (elector, ctx) = (elector.clone(), ctx.clone());
            tokio::spawn(async move { elector.run(ctx).await })
        };

        let scheduler = Arc::new(
            Scheduler::new_with_profiles(storage, args.interval, profiles.clone())
                .with_extenders(extenders.clone())
                .with_handlers_synced(handlers_synced.clone()),
        );
        // server.go:292-294: unless `DelayCacheUntilActive`, the informers
        // start and sync before leader election.
        let delay = profiles.delay_cache_until_active;
        if !start_informers_or_cancel(&scheduler, &ctx, Phase::BeforeElection, delay, true).await {
            let _ = election.await;
            return Ok(());
        }
        loop {
            while !elector.is_leader() {
                tokio::select! {
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(2)) => {}
                    _ = ctx.cancelled() => {
                        info!("Requested to terminate, exiting");
                        let _ = election.await;
                        return Ok(());
                    }
                }
            }
            info!("Scheduler starting (leader acquired)");
            // OnStartedLeading (server.go:303-307): with `DelayCacheUntilActive`
            // the informers start only now (idempotent across re-acquisition).
            if !start_informers_or_cancel(&scheduler, &ctx, Phase::OnStartedLeading, delay, true)
                .await
            {
                let _ = election.await;
                return Ok(());
            }
            tokio::select! {
                r = Arc::clone(&scheduler).run() => {
                    if let Err(e) = r {
                        tracing::error!("Scheduler error: {}", e);
                    }
                }
                _ = ctx.cancelled() => {
                    // OnStoppedLeading with ctx.Done(): "Requested to terminate, exiting"
                    // (server.go:310-316). Wait for release() to finish first.
                    info!("Requested to terminate, exiting");
                    let _ = election.await;
                    return Ok(());
                }
            }
            if ctx.is_cancelled() {
                let _ = election.await;
                return Ok(());
            }
            if !elector.is_leader() {
                warn!("Scheduler stopped (lost leadership)");
                continue;
            }
            break;
        }
    } else {
        warn!("Leader election disabled - running in single-instance mode");
        let scheduler = Arc::new(
            Scheduler::new_with_profiles(storage, args.interval, profiles.clone())
                .with_extenders(extenders.clone())
                .with_handlers_synced(handlers_synced.clone()),
        );
        // No leader election: start immediately (server.go:292-294).
        let delay = profiles.delay_cache_until_active;
        if !start_informers_or_cancel(&scheduler, &ctx, Phase::BeforeElection, delay, false).await {
            return Ok(());
        }
        tokio::select! {
            r = scheduler.run() => r?,
            _ = ctx.cancelled() => info!("Requested to terminate, exiting"),
        }
    }

    Ok(())
}

/// `startInformersAndWaitForSync(ctx)` (server.go:271-290): the informer
/// start + cache sync + handler sync, abandoned when `ctx` is cancelled
/// (`WaitForCacheSync(ctx.Done())`). `false` means the context ended first.
async fn start_informers_or_cancel<S>(
    scheduler: &Arc<Scheduler<S>>,
    ctx: &kubernetes_rs_common::signal::ShutdownContext,
    phase: informer_startup::Phase,
    delay_cache_until_active: bool,
    leader_election: bool,
) -> bool
where
    S: kubernetes_rs_storage::Storage + Send + Sync + 'static,
{
    tokio::select! {
        _ = informer_startup::start_if_due(scheduler, phase, delay_cache_until_active, leader_election) => true,
        _ = ctx.cancelled() => {
            info!("Requested to terminate, exiting");
            false
        }
    }
}

/// Run the scheduler as an api-server client (in-cluster static pod). Resolves
/// the api-server URL + CA from `--kubeconfig` (preferred) or the explicit
/// `--api-server-url` flag, builds the [`ApiBackend`] (client + informers +
/// event recorder) and runs the single-instance scheduling loop.
async fn run_api_mode(
    args: Args,
    component_config: &kubernetes_rs_scheduler::component_config::KubeSchedulerConfiguration,
    profiles: &profile::Map,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
) -> Result<()> {
    use kubernetes_rs_client::http::ApiClient;
    use kubernetes_rs_client::kubeconfig::KubeConfig;

    // Metrics server (same as storage mode).
    // `metrics.Register()` (pkg/scheduler/metrics/metrics.go): the upstream
    // collectors in the process-wide registry `/metrics` serves.
    let _ = kubernetes_rs_scheduler::metrics::metrics();
    let metrics = Arc::new(MetricsRegistry::new().with_scheduler_metrics()?);
    let metrics_clone = metrics.clone();

    // cmd/kube-scheduler/app/server.go:150-156: SetupSignalHandler cancels the
    // run context on SIGTERM/SIGINT. Created before secure serving starts.
    let ctx = kubernetes_rs_common::signal::setup_signal_context();

    // cmd/kube-scheduler/app/server.go:150-158: surface ctx cancellation to
    // the /readyz shutdown check.
    let shutdown_initiated = LifecycleSignal::new("ShutdownInitiated");
    let shutdown_task_ctx = ctx.clone();
    let shutdown_task_signal = shutdown_initiated.clone();
    tokio::spawn(async move {
        shutdown_task_ctx.cancelled().await;
        shutdown_task_signal.signal();
    });

    let handlers_synced = Arc::new(AtomicBool::new(false));
    let healthz = build_healthz(None, shutdown_initiated, handlers_synced.clone());
    serve_secure(
        &args,
        component_config,
        move || metrics_clone.gather(),
        flags,
        healthz,
    )
    .await?;

    // Resolve connection params. A kubeconfig wins for both server URL and CA;
    // --api-server-url overrides the server URL when provided.
    let (base_url, ca_pem, kube_insecure, client_cert, client_key) =
        if let Some(path) = args.kubeconfig.as_deref() {
            let cfg = KubeConfig::load_from_file(&std::path::PathBuf::from(path))?;
            let server = args
                .api_server_url
                .clone()
                .or_else(|| cfg.get_server().ok())
                .ok_or_else(|| anyhow::anyhow!("kubeconfig has no server URL"))?;
            let ca = cfg.get_ca_cert_pem().ok().flatten();
            let insecure = cfg.should_skip_tls_verify().unwrap_or(false);
            // Client cert/key for mTLS auth (#1578).
            let cert = cfg.get_client_cert_pem().ok().flatten();
            let key = cfg.get_client_key_pem().ok().flatten();
            (server, ca, insecure, cert, key)
        } else {
            let server = args.api_server_url.clone().ok_or_else(|| {
                anyhow::anyhow!("--api-server-url is required without --kubeconfig")
            })?;
            (server, None, false, None, None)
        };

    let insecure = args.insecure_skip_tls_verify || kube_insecure;
    info!(
        "Scheduler API mode: api-server={}, ca={}, insecure={}",
        base_url,
        ca_pem.is_some(),
        insecure
    );

    // The CA validates the server's TLS cert; client cert/key (when the
    // kubeconfig provides them) authenticate this component via mTLS (#1578).
    let client = Arc::new(
        ApiClient::with_tls(
            &base_url,
            insecure,
            ca_pem,
            client_cert.map(|p| p.into_bytes()),
            client_key.map(|p| p.into_bytes()),
            None,
        )?
        // `rest.SetKubernetesDefaults`: the component's default User-Agent.
        .with_default_user_agent(
            kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
        ),
    );

    let extenders = match &args.config {
        Some(path) => {
            scheduler_config::load_extenders(path).map_err(|e| anyhow::anyhow!("--config: {e}"))?
        }
        None => Vec::new(),
    };
    let backend = data_plane::ApiBackend::new(client);
    let scheduler = Arc::new(
        Scheduler::new_api_with_profiles(backend, args.interval, profiles.clone())
            .with_extenders(extenders)
            .with_handlers_synced(handlers_synced.clone()),
    );
    info!("Scheduler starting (API mode, single instance, no leader election)");
    // API mode has no leader election: start immediately (server.go:292-294).
    if !start_informers_or_cancel(
        &scheduler,
        &ctx,
        Phase::BeforeElection,
        profiles.delay_cache_until_active,
        false,
    )
    .await
    {
        return Ok(());
    }
    tokio::select! {
        r = scheduler.run() => r?,
        _ = ctx.cancelled() => info!("Requested to terminate, exiting"),
    }
    Ok(())
}

#[cfg(test)]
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
#[cfg(test)]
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
        let argv = fixture_argv(include_str!(
            "../tests/fixtures/kubeadm-kube-scheduler.args"
        ));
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

#[cfg(test)]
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
