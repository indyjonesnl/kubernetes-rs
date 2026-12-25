//! The `scheduler` command line: flag definitions, flag-to-config translation and
//! startup. Lives in the library (not `main.rs`) so the code is compiled once,
//! here, and the bin stays trivial. Public (but hidden) only so
//! `tests/it/cli_flags.rs` can exercise the flags.

use crate::healthz::{build_healthz, healthz_paths, HEALTHZ_WATCHDOG_TIMEOUT};
use crate::informer_startup::{self, Phase};
use crate::scheduler::Scheduler;
use crate::{data_plane, profile, scheduler_config};
use anyhow::Result;
use axum::Router;
use clap::Parser;
use kubernetes_rs_common::leaderelection::{HealthzAdaptor, LeaderElector};
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::resources::Pod;
use kubernetes_rs_middleware::healthz::{
    informer_sync_healthz, install_handler, install_livez_handler, install_readyz_handler,
};
use kubernetes_rs_middleware::lifecycle::LifecycleSignal;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_storage::{Storage, StorageBackend, StorageConfig};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-scheduler")]
#[command(about = "kubernetes-rs Scheduler - Assigns pods to nodes")]
pub struct Args {
    /// Etcd endpoints (comma-separated)
    #[arg(long, default_value = "http://localhost:2379")]
    pub etcd_servers: String,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    pub storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    pub data_dir: String,

    /// Log level
    #[arg(long, default_value = "info")]
    pub log_level: String,

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    #[command(flatten)]
    pub logging: kubernetes_rs_logging::LoggingArgs,

    /// `--show-hidden-metrics-for-version`, `--disabled-metrics`.
    #[command(flatten)]
    pub metrics: kubernetes_rs_common::metrics_options::MetricsOptions,

    #[command(flatten)]
    pub version: kubernetes_rs_logging::VersionArgs,

    /// Comma-separated `[component:]Gate=bool` pairs, e.g.
    /// `StorageCapacityScoring=true` or `kube:StorageCapacityScoring=true`;
    /// may be repeated (upstream `--feature-gates`,
    /// compatibility/registry.go:249-253). The component prefix defaults to
    /// `kube`; do not mix prefixed and unprefixed pairs.
    #[arg(long)]
    pub feature_gates: Vec<String>,

    /// The version the component emulates (APIs, features, ...), as
    /// `[component=]major.minor`, e.g. `--emulated-version=1.34`. Options are:
    /// kube=1.32..1.35(default:1.35) (upstream `--emulated-version`,
    /// compatibility/registry.go:231-236).
    #[arg(long, value_delimiter = ',')]
    pub emulated_version: Vec<String>,

    /// The min version of control plane components the server should be
    /// compatible with; must be <= `--emulated-version`. Options are:
    /// kube=1.32..1.35(default:1.34) (upstream `--min-compatibility-version`,
    /// compatibility/registry.go:243-247).
    #[arg(long, value_delimiter = ',')]
    pub min_compatibility_version: Vec<String>,

    /// Path to a KubeSchedulerConfiguration file (YAML/JSON). Every profile is
    /// defaulted and validated like upstream (`profile.NewMap`); a pod is
    /// scheduled by the profile named in its `spec.schedulerName`, using that
    /// profile's `VolumeBinding` args (bindTimeoutSeconds, shape).
    #[arg(long)]
    pub config: Option<String>,

    /// QPS to use while talking with kubernetes apiserver (default 50).
    /// Ignored if a config file is specified in `--config`. Upstream
    /// `--kube-api-qps` (cmd/kube-scheduler/app/options/deprecated.go:49),
    /// applied by `ApplyDeprecated` (options.go:135-160).
    #[arg(long)]
    pub kube_api_qps: Option<f32>,

    /// Burst to use while talking with kubernetes apiserver (default 100).
    /// Ignored if a config file is specified in `--config`. Upstream
    /// `--kube-api-burst` (deprecated.go:50).
    #[arg(long)]
    pub kube_api_burst: Option<i32>,

    /// Content type of requests sent to apiserver (default protobuf). Ignored
    /// if a config file is specified in `--config`. Upstream
    /// `--kube-api-content-type` (deprecated.go:47).
    #[arg(long)]
    pub kube_api_content_type: Option<String>,

    /// If set, write the defaulted configuration values to this file and exit
    /// (cmd/kube-scheduler/app/options/options.go:204, configfile.go
    /// `LogOrWriteConfig`).
    #[arg(long)]
    pub write_config_to: Option<String>,

    /// Scheduling interval in seconds
    #[arg(long, default_value = "2")]
    pub interval: u64,

    /// API-server URL. When set, the scheduler runs in API mode: reads come
    /// from pods/nodes informers and writes go through the binding subresource,
    /// status PUT, and event POSTs, with no direct storage handle. Used by the
    /// in-cluster static pod. When unset, the scheduler uses the storage backend
    /// (all-in-one binary path).
    #[arg(long, alias = "master")]
    pub api_server_url: Option<String>,

    /// DEPRECATED: the maximum time a pod can stay in unschedulablePods. If a
    /// pod stays in unschedulablePods for longer than this value, the pod will
    /// be moved from unschedulablePods to backoffQ or activeQ (upstream
    /// `--pod-max-in-unschedulable-pods-duration`,
    /// cmd/kube-scheduler/app/options/deprecated.go:53). Applies with
    /// `--config` too (options.go:266-268).
    #[arg(
        long,
        default_value = "5m",
        value_parser = parse_unschedulable_duration,
        allow_hyphen_values = true
    )]
    pub pod_max_in_unschedulable_pods_duration: std::time::Duration,

    /// Path to a kubeconfig for API mode (client cert/CA + server URL). When
    /// given, its CA validates the api-server's TLS cert; an absent CA means the
    /// connection trusts the system roots (or, with --insecure-skip-tls-verify,
    /// skips verification).
    #[arg(long)]
    pub kubeconfig: Option<String>,

    /// Skip TLS verification for the api-server connection in API mode.
    #[arg(long)]
    pub insecure_skip_tls_verify: bool,

    /// `SecureServing` (`--secure-port`, `--bind-address`, `--tls-cert-file`, ...)
    /// of kube-scheduler (cmd/kube-scheduler/app/options/options.go:119-128).
    #[command(flatten)]
    pub secure_serving: kubernetes_rs_middleware::secure_serving::options::SecureServingFlags,

    /// `Authentication` (`--authentication-kubeconfig`, `--client-ca-file`, ...).
    #[command(flatten)]
    pub authentication: kubernetes_rs_middleware::secure_serving::options::AuthenticationFlags,

    /// `Authorization` (`--authorization-kubeconfig`, ...).
    #[command(flatten)]
    pub authorization: kubernetes_rs_middleware::secure_serving::options::AuthorizationFlags,

    /// Enable leader election (for HA)
    #[arg(long)]
    pub enable_leader_election: bool,

    /// Leader election identity (unique for each instance)
    #[arg(long)]
    pub leader_election_identity: Option<String>,

    /// Leader election lock key (etcd key of the retired etcd-lease elector;
    /// accepted and ignored, the lock is now a Lease -- see
    /// `--leader-election-resource-namespace` / `--leader-election-resource-name`).
    #[arg(long, hide = true)]
    pub leader_election_lock_key: Option<String>,

    /// Namespace of the leader-election Lease
    /// (`--leader-elect-resource-namespace`, kube-system by default).
    #[arg(
        long,
        alias = "leader-elect-resource-namespace",
        default_value = "kube-system"
    )]
    pub leader_election_resource_namespace: String,

    /// Name of the leader-election Lease (`--leader-elect-resource-name`).
    #[arg(
        long,
        alias = "leader-elect-resource-name",
        default_value = "kube-scheduler"
    )]
    pub leader_election_resource_name: String,

    /// Leader election lease duration in seconds
    /// (`LeaseDuration`, 15s: component-base v1alpha1 defaults.go:37-39)
    #[arg(long, default_value = "15")]
    pub leader_election_lease_duration: u64,

    /// Seconds the acting leader retries refreshing leadership before giving up
    /// (`RenewDeadline`, 10s: defaults.go:40-42)
    #[arg(long, default_value = "10")]
    pub leader_election_renew_deadline: u64,

    /// Seconds between tries of leader-election actions
    /// (`RetryPeriod`, 2s: defaults.go:43-45)
    #[arg(long, default_value = "2")]
    pub leader_election_retry_period: u64,

    /// Upstream `--leader-elect` (leaderelectionconfig.go:26-30), a pflag
    /// bool: bare or `=true` enables; overrides `--enable-leader-election`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub leader_elect: Option<bool>,

    /// Upstream `--leader-elect-lease-duration` (Go duration, e.g. `15s`).
    #[arg(long)]
    pub leader_elect_lease_duration: Option<String>,

    /// Upstream `--leader-elect-renew-deadline` (Go duration, e.g. `10s`).
    #[arg(long)]
    pub leader_elect_renew_deadline: Option<String>,

    /// Upstream `--leader-elect-retry-period` (Go duration, e.g. `2s`).
    #[arg(long)]
    pub leader_elect_retry_period: Option<String>,

    /// Upstream `--leader-elect-resource-lock`; only `leases` is supported
    /// (leaderelectionconfig.go:48-50).
    #[arg(long)]
    pub leader_elect_resource_lock: Option<String>,

    /// Upstream `--profiling` (deprecated.go:44): serve `/debug/pprof/` and
    /// `/debug/flags/v` on the secure port. Ignored with `--config`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub profiling: Option<bool>,

    /// Upstream `--contention-profiling` (deprecated.go:45). Recorded in the
    /// config; there is no Go block profile to enable. Ignored with `--config`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub contention_profiling: Option<bool>,
}

/// Effective leader-election settings after resolving the upstream flag
/// names (`--leader-elect*`) over the native `--leader-election-*` ones.
#[derive(Debug, PartialEq)]
pub struct LeaderElectionSettings {
    pub enabled: bool,
    pub lease_duration: std::time::Duration,
    pub renew_deadline: std::time::Duration,
    pub retry_period: std::time::Duration,
}

impl Args {
    /// Upstream flag names win over the native ones when given.
    pub fn leader_election_settings(&self) -> Result<LeaderElectionSettings, String> {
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
pub fn install_statusz(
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
pub fn component_secure_serving(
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
pub fn aggregate_errors(errs: &[String]) -> String {
    if errs.len() == 1 {
        errs[0].clone()
    } else {
        format!("[{}]", errs.join(", "))
    }
}

/// `createClients` (cmd/kube-scheduler/app/options/options.go:397-412): the
/// scheduling client and the event client are each built from the same
/// kubeConfig with `clientset.NewForConfig`, and `RESTClientFor` gives every
/// client that carries no limiter its own (client-go
/// rest/config.go:370-381). So `clientConnection.qps/burst` is a budget per
/// client, not one shared by both: two clients, two limiters.
///
/// `AddUserAgent(kubeConfig, "scheduler")` mutates that kubeConfig
/// (client-go rest/config.go:626-630), so the event client built from it
/// afterwards carries the `/scheduler` suffix too. Returns
/// `(client, event_client)`.
#[allow(clippy::too_many_arguments)]
pub fn build_scheduler_clients(
    base_url: &str,
    insecure: bool,
    ca_pem: Option<Vec<u8>>,
    client_cert: Option<String>,
    client_key: Option<String>,
    kubeconfig: Option<&kubernetes_rs_client::kubeconfig::KubeConfig>,
    client_connection: &crate::component_config::ClientConnectionConfiguration,
) -> Result<(
    Arc<kubernetes_rs_client::http::ApiClient>,
    Arc<kubernetes_rs_client::http::ApiClient>,
)> {
    use kubernetes_rs_client::http::ApiClient;
    let build_client = || -> Result<Arc<ApiClient>> {
        // The CA validates the server's TLS cert; client cert/key (when the
        // kubeconfig provides them) authenticate this component via mTLS (#1578).
        let mut client = ApiClient::with_tls(
            base_url,
            insecure,
            ca_pem.clone(),
            client_cert.clone().map(|p| p.into_bytes()),
            client_key.clone().map(|p| p.into_bytes()),
            None,
        )?;
        // The kubeconfig user's `token`, `tokenFile` or `exec`.
        if let Some(cfg) = kubeconfig {
            client = client.with_kubeconfig_credentials(cfg)?;
        }
        let client = client
            // `rest.SetKubernetesDefaults`: the component's default User-Agent.
            .with_default_user_agent(
                kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
            )
            // `kubeConfig.QPS/Burst = config.QPS/Burst` (options.go:390-391); QPS 0 and
            // burst 0 take client-go's defaults (rest/config.go:370-381).
            .with_client_go_rate_limit(
                f64::from(client_connection.qps),
                f64::from(client_connection.burst),
            )
            // `kubeConfig.AcceptContentTypes/ContentType` (options.go:388-389).
            .with_content_config(
                &client_connection.accept_content_types,
                &client_connection.content_type,
            )
            .with_added_user_agent("scheduler");
        Ok(Arc::new(client))
    };
    Ok((build_client()?, build_client()?))
}

/// The scheduler's `ComponentConfig` (`--config` or the defaults), defaulted:
/// what `cc.ComponentConfig` holds in `Run`.
pub fn load_component_config(
    args: &Args,
) -> Result<crate::component_config::KubeSchedulerConfiguration> {
    use crate::component_config::KubeSchedulerConfiguration;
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
pub fn effective_component_config(
    args: &Args,
    matches: &clap::ArgMatches,
    le: &LeaderElectionSettings,
) -> Result<crate::component_config::KubeSchedulerConfiguration> {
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
    // Not `set`: without a file, `leaderElect` keeps its default of true.
    if args.leader_elect.is_some() || args.enable_leader_election {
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
    // `Options.ApplyDeprecated` (options.go:135-160), reached only when
    // `--config` is unset (ApplyTo, options.go:224-227): each deprecated
    // client flag overrides the defaulted value only if it was passed.
    if no_file {
        let cc = &mut cfg.client_connection;
        if let Some(qps) = args.kube_api_qps {
            cc.qps = qps;
        }
        if let Some(burst) = args.kube_api_burst {
            cc.burst = burst;
        }
        if let Some(content_type) = &args.kube_api_content_type {
            cc.content_type = content_type.clone();
        }
        if let Some(profiling) = args.profiling {
            cfg.enable_profiling = Some(profiling);
        }
        if let Some(contention) = args.contention_profiling {
            cfg.enable_contention_profiling = Some(contention);
        }
    } else {
        // `Options.ApplyTo` (options.go:230-239) validates a `--config` file
        // once the leader-election flags are on it.
        let errs = cfg.validate_connection_and_leader_election();
        if !errs.is_empty() {
            let errs: Vec<String> = errs
                .iter()
                .map(|e| format!("{}: {}", e.field, e.error_body()))
                .collect();
            anyhow::bail!("--config: {}", errs.join(", "));
        }
    }
    Ok(cfg)
}

/// The elector's settings, read from the same effective config `/configz`
/// reports (`makeLeaderElectionConfig`, options.go:347-375).
pub fn leader_election_from_config(
    cfg: &crate::component_config::KubeSchedulerConfiguration,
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

type PodLister = Box<dyn Fn() -> Vec<Pod> + Send + Sync>;

/// The inputs of `/metrics/resources`, which is served before the scheduler and
/// its elector exist.
#[derive(Clone, Default)]
struct ResourceMetricsSources {
    elector: Arc<OnceLock<Arc<LeaderElector>>>,
    pods: Arc<OnceLock<PodLister>>,
}

impl ResourceMetricsSources {
    /// Without leader election this instance always counts as the leader
    /// (server.go:196-198).
    fn router(&self, leader_election: bool) -> Router {
        let (elector, pods) = (self.elector.clone(), self.pods.clone());
        crate::metrics_resources::router(
            Arc::new(move || !leader_election || elector.get().is_some_and(|e| e.is_leader())),
            Arc::new(move || pods.get().map(|list| list()).unwrap_or_default()),
        )
    }

    fn set<S: Storage + Send + Sync + 'static>(
        &self,
        scheduler: &Arc<Scheduler<S>>,
        elector: Option<&Arc<LeaderElector>>,
    ) {
        if let Some(elector) = elector {
            let _ = self.elector.set(elector.clone());
        }
        let scheduler = scheduler.clone();
        let _ = self.pods.set(Box::new(move || scheduler.listed_pods()));
    }
}

/// `legacyregistry.HandlerWithReset()` (server.go:358).
fn metrics_handler(metrics: Arc<MetricsRegistry>) -> axum::routing::MethodRouter {
    let registry = metrics.clone();
    kubernetes_rs_common::promhttp::handler_with_reset(
        move || registry.families(),
        move || metrics.reset(),
    )
}

/// The secure port's mux: `newEndpointsHandler`
/// (cmd/kube-scheduler/app/server.go:365-397), before the handler chain.
pub fn secure_app(
    component_config: &crate::component_config::KubeSchedulerConfiguration,
    metrics: Arc<MetricsRegistry>,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    healthz: crate::healthz::HealthzMaterial,
    resource_metrics: Router,
) -> Result<Router> {
    // Configz registration (cmd/kube-scheduler/app/server.go:179-185).
    let configz = Arc::new(crate::configz::ConfigRegistry::default());
    configz
        .new_config("componentconfig")
        .map_err(|e| anyhow::anyhow!("unable to register configz: {e}"))?;
    configz
        .set("componentconfig", serde_json::to_value(component_config)?)
        .map_err(|e| anyhow::anyhow!("unable to register configz: {e}"))?;
    let mut listed_paths = vec!["/metrics".to_string(), "/metrics/resources".to_string()];
    listed_paths.push(crate::configz::DEFAULT_CONFIGZ_PATH.to_string());
    listed_paths.push(kubernetes_rs_middleware::slis::SLIS_PATH.to_string());
    listed_paths.extend(healthz_paths());
    // `installMetricHandler` (server.go:356-357): `configz.InstallHandler(mux)`.
    let app = Router::new()
        .route("/metrics", metrics_handler(metrics))
        .merge(resource_metrics)
        .merge(crate::configz::install_handler(configz));
    let app = install_handler(app, healthz.checks);
    let app = install_livez_handler(app, vec![]);
    let app = install_readyz_handler(app, healthz.readyz_checks);
    // `slis.SLIMetricsWithReset{}.Install` (server.go:378).
    let mut app = kubernetes_rs_middleware::slis::install(app);
    // server.go:380-385: unlisted routes, so not part of `listed_paths`.
    // `enableContentionProfiling` is not read: upstream's
    // `SetBlockProfileRate(1)` feeds the Go runtime's `/debug/pprof/block`,
    // which a Rust binary does not have and this build does not serve.
    if component_config.enable_profiling == Some(true) {
        use kubernetes_rs_common::debug_routes::{glog_setter, install_debug_handlers};
        app = install_debug_handlers(app, Arc::new(glog_setter));
    }
    let app = install_statusz(app, flags, listed_paths);
    Ok(app)
}

/// Serve `/metrics`, `/metrics/resources`, `/healthz`, `/livez`, `/readyz`, `/statusz` and `/flagz`
/// over the secure port behind the authentication and authorization filters, as
/// `cmd/kube-scheduler/app/server.go:250-254` + `:340-352` (`buildHandlerChain`)
/// do. Health handlers are installed before statusz so `/statusz` lists them.
/// There is no insecure port upstream, and a failure to set up secure
/// serving is fatal.
pub async fn serve_secure(
    args: &Args,
    component_config: &crate::component_config::KubeSchedulerConfiguration,
    metrics: Arc<MetricsRegistry>,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    healthz: crate::healthz::HealthzMaterial,
    resource_metrics: Router,
) -> Result<()> {
    let component = component_secure_serving(args);
    let errs = component.validate();
    if !errs.is_empty() {
        anyhow::bail!("{}", aggregate_errors(&errs));
    }
    let app = secure_app(component_config, metrics, flags, healthz, resource_metrics)?;
    component
        .serve(app)
        .await
        .map_err(|e| anyhow::anyhow!("failed to start secure serving: {e}"))?;
    Ok(())
}

/// The binary's entry point: builds the multi-thread runtime and drives
/// [`run_cli`] to completion — what `#[tokio::main]` expands to, but done HERE.
///
/// This must be a plain (non-async) function in the library. A coroutine (async
/// body) is code-generated in every crate that instantiates it, so a bin doing
/// `#[tokio::main] async fn main() { cli::run_cli().await }` re-codegens the whole
/// `run_cli` future even though the function lives in the library.
pub fn main_blocking() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run_cli())
}

/// A Go duration flag. A negative value flushes like zero does, since every
/// elapsed time is longer than it.
fn parse_unschedulable_duration(value: &str) -> Result<std::time::Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(value)?;
    Ok(std::time::Duration::from_nanos(nanos.max(0) as u64))
}

/// The scheduler command line, run to completion (see [`main_blocking`]).
pub async fn run_cli() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd
        .clone()
        .get_matches_from(kubernetes_rs_common::command_line::args_os(&cmd));
    let flags = kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches);
    let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.version.print_and_exit_if_requested();

    // `ComponentGlobalsRegistry.Set()` (cmd/kube-scheduler/app/server.go:105) then
    // options `Validate` (compatibility/registry.go:430-451).
    let effective_version = kubernetes_rs_common::compatibility::apply_flags(
        &args.emulated_version,
        &args.min_compatibility_version,
        &args.feature_gates,
    )
    .map_err(|e| anyhow::anyhow!("invalid --feature-gates/--emulated-version: {e}"))?;
    // `logsapi.ValidateAndApply` runs after the gates are set: it validates the
    // logging flags against them (cmd/kube-scheduler/app/server.go).
    let _log_flush =
        kubernetes_rs_logging::init_from_flags("scheduler", &args.log_level, &args.logging)?;
    // `o.Metrics.Validate()` / `Apply()` (cmd/kube-scheduler/app/options).
    let errs = args.metrics.validate();
    if !errs.is_empty() {
        anyhow::bail!("{}", aggregate_errors(&errs));
    }
    args.metrics.apply();
    // `ComponentGlobalsRegistry.AddMetrics()` (cmd/kube-scheduler/app/server.go:165;
    // component-base/compatibility/registry.go:123-131): record `version_info`.
    kubernetes_rs_common::compat_version_metrics::add_metrics(
        kubernetes_rs_common::compatibility::DEFAULT_KUBE_COMPONENT,
        &effective_version,
    );
    // `legacyregistry` process collector, build info and
    // `featureGate.AddMetrics`.
    kubernetes_rs_common::component_metrics::register();
    kubernetes_rs_common::component_metrics::add_feature_metrics();

    let flag_le = args
        .leader_election_settings()
        .map_err(|e| anyhow::anyhow!(e))?;

    let component_config = effective_component_config(&args, &matches, &flag_le)?;
    let (le, _, _) = leader_election_from_config(&component_config)?;
    if let Some(out) = args.write_config_to.as_deref() {
        use crate::component_config::write_config;
        write_config(out, &component_config).map_err(|e| anyhow::anyhow!(e))?;
        info!(file = out, "Wrote configuration");
        kubernetes_rs_logging::flush_and_exit(kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT, 0);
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

    // API mode (in-cluster static pod): no storage backend; the leader-election
    // Lease goes through the api-server too. Reads come from informers; writes go through
    // the binding subresource + status + events. Resolve the api-server URL and
    // CA from --kubeconfig (preferred) or the explicit flags.
    if args.api_server_url.is_some() || args.kubeconfig.is_some() {
        return run_api_mode(args, &component_config, &profiles, flags, effective_version).await;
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
    let _ = crate::metrics::metrics();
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
        .then(|| Arc::new(HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT)));
    let mut healthz = build_healthz(
        watchdog.clone(),
        shutdown_initiated,
        handlers_synced.clone(),
    );
    let identity = leader_identity(le.enabled, args.leader_election_identity.clone())?;
    let candidate =
        coordinated_lease_candidate(identity.as_deref(), &effective_version, &mut healthz);
    let resource_metrics = ResourceMetricsSources::default();
    serve_secure(
        &args,
        &component_config,
        metrics_clone,
        flags,
        healthz,
        resource_metrics.router(le.enabled),
    )
    .await?;

    if let Some(candidate) = candidate {
        candidate.start(storage.clone(), &ctx);
    }
    let elector = le
        .enabled
        .then(|| {
            new_leader_elector(
                storage.clone(),
                &ctx,
                &component_config,
                identity,
                watchdog.clone(),
            )
        })
        .transpose()?;
    if args.leader_election_lock_key.is_some() {
        warn!("--leader-election-lock-key is ignored: the lock is a coordination.k8s.io Lease");
    }
    let scheduler = Arc::new(
        Scheduler::new_with_profiles(storage, args.interval, profiles.clone())
            .with_pod_max_in_unschedulable_pods_duration(
                args.pod_max_in_unschedulable_pods_duration,
            )
            .with_informer_stop(ctx.clone())
            .with_extenders(extenders)
            .with_handlers_synced(handlers_synced),
    );
    resource_metrics.set(&scheduler, elector.as_ref());
    run_scheduling(scheduler, elector, &ctx, profiles.delay_cache_until_active).await
}

/// `resourcelock.New` (client-go
/// tools/leaderelection/resourcelock/interface.go:113-126): only `leases` is
/// left.
pub fn check_resource_lock(lock: &str) -> Result<()> {
    match lock {
        "leases" => Ok(()),
        "endpoints" => anyhow::bail!("endpoints lock is removed, migrate to leases"),
        "configmaps" => anyhow::bail!("configmaps lock is removed, migrate to leases"),
        "endpointsleases" => {
            anyhow::bail!("endpointsleases lock is removed, migrate to leases")
        }
        "configmapsleases" => {
            anyhow::bail!("configmapsleases lock is removed, migrated to leases")
        }
        other => anyhow::bail!("Invalid lock-type {other}"),
    }
}

/// "Use the scheduler name in the first profile to record leader election."
/// (cmd/kube-scheduler/app/options/options.go, `Config`).
pub fn leader_election_event_source(
    cfg: &crate::component_config::KubeSchedulerConfiguration,
) -> String {
    match cfg.profiles.first() {
        Some(profile) => profile["schedulerName"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        None => profile::DEFAULT_SCHEDULER_NAME.to_string(),
    }
}

/// The lease candidate of coordinated leader election, to be started once
/// there is a client for it.
pub struct PendingLeaseCandidate {
    identity: String,
    spec: kubernetes_rs_common::resources::coordination::LeaseCandidateSpec,
    synced: Arc<AtomicBool>,
}

impl PendingLeaseCandidate {
    /// `go leaseCandidate.Run(ctx)` in `kube-system`.
    pub fn start<S>(self, storage: Arc<S>, ctx: &kubernetes_rs_common::signal::ShutdownContext)
    where
        S: kubernetes_rs_storage::Storage + Send + Sync + 'static,
    {
        let controller = kubernetes_rs_storage::lease_candidate::LeaseCandidateController::new(
            storage,
            "kube-system",
            self.identity,
            self.spec,
        )
        .with_synced_flag(self.synced);
        let ctx = ctx.clone();
        tokio::spawn(async move { controller.run(ctx).await });
    }
}

/// cmd/kube-scheduler/app/server.go:221-245: with leader election and
/// `CoordinatedLeaderElection`, a lease candidate for `kube-scheduler` and its
/// informer-sync check on `/readyz`.
pub fn coordinated_lease_candidate(
    identity: Option<&str>,
    effective_version: &kubernetes_rs_common::compatibility::EffectiveVersion,
    healthz: &mut crate::healthz::HealthzMaterial,
) -> Option<PendingLeaseCandidate> {
    let identity = identity?;
    if !kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::CoordinatedLeaderElection,
    ) {
        return None;
    }
    // `FinalizeVersion`: major.minor.patch.
    let finalize = |v: kubernetes_rs_common::feature_gates::Version| format!("{v}.0");
    let synced = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&synced);
    healthz
        .readyz_checks
        .push(Arc::new(informer_sync_healthz(move || {
            if flag.load(std::sync::atomic::Ordering::SeqCst) {
                Vec::new()
            } else {
                vec!["*v1beta1.LeaseCandidate".to_string()]
            }
        })));
    Some(PendingLeaseCandidate {
        identity: identity.to_string(),
        spec: kubernetes_rs_common::resources::coordination::LeaseCandidateSpec {
            lease_name: "kube-scheduler".to_string(),
            binary_version: finalize(effective_version.binary_version()),
            emulation_version: finalize(effective_version.emulation_version()),
            strategy: kubernetes_rs_common::resources::coordination::OLDEST_EMULATION_VERSION
                .to_string(),
            ..Default::default()
        },
        synced,
    })
}

/// The lock identity, when leader election is on.
fn leader_identity(enabled: bool, flag: Option<String>) -> Result<Option<String>> {
    Ok(match flag {
        _ if !enabled => None,
        Some(identity) => Some(identity),
        None => Some(kubernetes_rs_common::leaderelection::default_identity()?),
    })
}

/// `makeLeaderElectionConfig` (cmd/kube-scheduler/app/options/options.go:347-375):
/// the elector over a `Lease` reached through `lock_storage`.
fn new_leader_elector<L>(
    lock_storage: Arc<L>,
    ctx: &kubernetes_rs_common::signal::ShutdownContext,
    cfg: &crate::component_config::KubeSchedulerConfiguration,
    identity: Option<String>,
    watch_dog: Option<Arc<HealthzAdaptor>>,
) -> Result<Arc<kubernetes_rs_common::leaderelection::LeaderElector>>
where
    L: kubernetes_rs_storage::Storage + Send + Sync + 'static,
{
    check_resource_lock(&cfg.leader_election.resource_lock)?;
    let (le, namespace, name) = leader_election_from_config(cfg)?;
    let identity = match identity {
        Some(identity) => identity,
        None => kubernetes_rs_common::leaderelection::default_identity()?,
    };
    info!(identity = %identity, "Leader election enabled - starting in follower mode");

    // cmd/kube-scheduler/app/server.go:310-322 OnStoppedLeading: exit 0 if
    // asked to terminate, otherwise "Leaderelection lost" and exit 1.
    let stopped_ctx = ctx.clone();
    let elector = Arc::new(kubernetes_rs_common::leaderelection::LeaderElector::new(
        kubernetes_rs_common::leaderelection::ElectionConfig {
            lock: Arc::new(
                kubernetes_rs_storage::lease_lock::LeaseLock::new(
                    lock_storage.clone(),
                    namespace,
                    name,
                    identity,
                )
                // LockConfig.EventRecorder (options.go makeLeaderElectionConfig).
                .with_event_recorder(
                    kubernetes_rs_storage::EventRecorder::new(lock_storage),
                    &leader_election_event_source(cfg),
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
                        kubernetes_rs_logging::flush_and_exit(
                            kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                            0,
                        );
                    }
                    tracing::error!("Leaderelection lost");
                    kubernetes_rs_logging::flush_and_exit(
                        kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT,
                        1,
                    );
                }),
                on_new_leader: None,
            },
            watch_dog,
            // server.go:297-299
            coordinated: kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::CoordinatedLeaderElection,
            ),
        },
    )?);
    Ok(elector)
}

/// The rest of `Run` (cmd/kube-scheduler/app/server.go:286-345): start the
/// informers and schedule, while leading when `elector` is set.
async fn run_scheduling<S>(
    scheduler: Arc<Scheduler<S>>,
    elector: Option<Arc<kubernetes_rs_common::leaderelection::LeaderElector>>,
    ctx: &kubernetes_rs_common::signal::ShutdownContext,
    delay: bool,
) -> Result<()>
where
    S: kubernetes_rs_storage::Storage + Send + Sync + 'static,
{
    if let Some(elector) = elector {
        // `leaderElector.Run(ctx)` through `RunOrDie`, which registers the
        // watchdog (leaderelection.go:224-235); on cancel it releases the lock before
        // returning, then OnStoppedLeading exits 0.
        let election = {
            let (elector, ctx) = (elector.clone(), ctx.clone());
            tokio::spawn(async move { elector.run_or_die(ctx).await })
        };

        // server.go:292-294: unless `DelayCacheUntilActive`, the informers
        // start and sync before leader election.
        if !start_informers_or_cancel(&scheduler, ctx, Phase::BeforeElection, delay, true).await {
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
            if !start_informers_or_cancel(&scheduler, ctx, Phase::OnStartedLeading, delay, true)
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
        // No leader election: start immediately (server.go:292-294).
        if !start_informers_or_cancel(&scheduler, ctx, Phase::BeforeElection, delay, false).await {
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
pub async fn start_informers_or_cancel<S>(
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
/// event recorder) and runs the scheduling loop, leader-elected unless disabled.
pub async fn run_api_mode(
    args: Args,
    component_config: &crate::component_config::KubeSchedulerConfiguration,
    profiles: &profile::Map,
    flags: kubernetes_rs_common::flagz::NamedFlagSetsReader,
    effective_version: kubernetes_rs_common::compatibility::EffectiveVersion,
) -> Result<()> {
    use kubernetes_rs_client::kubeconfig::KubeConfig;

    // Metrics server (same as storage mode).
    // `metrics.Register()` (pkg/scheduler/metrics/metrics.go): the upstream
    // collectors in the process-wide registry `/metrics` serves.
    let _ = crate::metrics::metrics();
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
    let (le, _, _) = leader_election_from_config(component_config)?;
    let watchdog = le
        .enabled
        .then(|| Arc::new(HealthzAdaptor::new(HEALTHZ_WATCHDOG_TIMEOUT)));
    let mut healthz = build_healthz(
        watchdog.clone(),
        shutdown_initiated,
        handlers_synced.clone(),
    );
    let identity = leader_identity(le.enabled, args.leader_election_identity.clone())?;
    let candidate =
        coordinated_lease_candidate(identity.as_deref(), &effective_version, &mut healthz);
    let resource_metrics = ResourceMetricsSources::default();
    serve_secure(
        &args,
        component_config,
        metrics_clone,
        flags,
        healthz,
        resource_metrics.router(le.enabled),
    )
    .await?;

    // Resolve connection params. A kubeconfig wins for both server URL and CA;
    // --api-server-url overrides the server URL when provided.
    let mut kubeconfig = None;
    let (base_url, ca_pem, kube_insecure, client_cert, client_key) =
        if let Some(path) = args.kubeconfig.as_deref() {
            let mut cfg = KubeConfig::load_from_file_resolved(path)?;
            if args.insecure_skip_tls_verify {
                cfg.override_insecure_skip_tls_verify()?;
            }
            let server = args
                .api_server_url
                .clone()
                .or_else(|| cfg.get_server().ok())
                .ok_or_else(|| anyhow::anyhow!("kubeconfig has no server URL"))?;
            let ca = cfg.get_ca_cert_pem()?;
            let insecure = cfg.should_skip_tls_verify().unwrap_or(false);
            // Client cert/key for mTLS auth (#1578).
            let cert = cfg.get_client_cert_pem()?;
            let key = cfg.get_client_key_pem()?;
            kubeconfig = Some(cfg);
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

    // `createClients` (cmd/kube-scheduler/app/options/options.go:397-412):
    // the main client and the event client are each built from the same
    // kubeConfig with `clientset.NewForConfig`, and `RESTClientFor` gives
    // every client that carries no limiter its own (client-go
    // rest/config.go:370-381). So `clientConnection.qps/burst` is a budget per
    // client, not one shared by both: two clients, two limiters.
    let cc = &component_config.client_connection;
    let (client, event_client) = build_scheduler_clients(
        &base_url,
        insecure,
        ca_pem.clone(),
        client_cert.clone(),
        client_key.clone(),
        kubeconfig.as_ref(),
        cc,
    )?;

    let extenders = match &args.config {
        Some(path) => {
            scheduler_config::load_extenders(path).map_err(|e| anyhow::anyhow!("--config: {e}"))?
        }
        None => Vec::new(),
    };
    if let Some(candidate) = candidate {
        candidate.start(Arc::new(ApiStorage::new(Arc::clone(&client))), &ctx);
    }
    let backend = data_plane::ApiBackend::new(client).with_event_client(event_client);
    let scheduler = Arc::new(
        Scheduler::new_api_with_profiles(backend, args.interval, profiles.clone())
            .with_pod_max_in_unschedulable_pods_duration(
                args.pod_max_in_unschedulable_pods_duration,
            )
            .with_informer_stop(ctx.clone())
            .with_extenders(extenders)
            .with_handlers_synced(handlers_synced.clone()),
    );
    // `makeLeaderElectionConfig` builds its own client from the kubeConfig
    // and `NewFromKubeconfig` adds the `leader-election` user agent
    // (client-go tools/leaderelection/resourcelock/interface.go).
    let elector = if le.enabled {
        let (lock_client, _) = build_scheduler_clients(
            &base_url,
            insecure,
            ca_pem,
            client_cert,
            client_key,
            kubeconfig.as_ref(),
            cc,
        )?;
        let lock_client = Arc::into_inner(lock_client)
            .ok_or_else(|| anyhow::anyhow!("leader election client is shared"))?
            .with_added_user_agent("leader-election")
            // "Setting it to max(time.Second, RenewDeadline/2)" (:140-151).
            .with_request_timeout((le.renew_deadline / 2).max(std::time::Duration::from_secs(1)))?;
        Some(new_leader_elector(
            Arc::new(ApiStorage::new(Arc::new(lock_client))),
            &ctx,
            component_config,
            identity,
            watchdog,
        )?)
    } else {
        None
    };
    resource_metrics.set(&scheduler, elector.as_ref());
    info!("Scheduler starting (API mode)");
    run_scheduling(scheduler, elector, &ctx, profiles.delay_cache_until_active).await
}
