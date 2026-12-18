// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use kubernetes_rs_kubelet::{
    config, credentialprovider_plugin, eviction, image_gc, kubelet, node_ip, pluginmanager, server,
    server_auth, server_logs, serving_tls, volume_plugins,
};

use anyhow::{Context, Result};
use clap::Parser;
use config::{KubeletConfiguration, RuntimeConfig};
use eviction::{
    build_thresholds, parse_duration, parse_eviction_flag, EvictionManager, EvictionSignal,
};
use kubelet::Kubelet;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// kubernetes-rs Kubelet — node agent that manages containers.
///
/// ## Eviction flags (upstream parity)
///
/// The kubelet evicts pods when node resources fall below configured
/// thresholds. The following flags mirror upstream Kubernetes
/// (`cmd/kubelet/app/options/options.go`):
///
/// - `--eviction-hard` — comma-separated `<signal><op><value>` list. Crossing
///   a hard threshold immediately triggers eviction. Setting to the empty
///   string disables the eviction subsystem entirely (no node-condition
///   updates, no log spam). Default:
///   `memory.available<100Mi,nodefs.available<10%,nodefs.inodesFree<5%,imagefs.available<15%,imagefs.inodesFree<5%`.
/// - `--eviction-soft` — same format. Soft thresholds wait for the matching
///   `--eviction-soft-grace-period` entry before triggering. Default empty.
/// - `--eviction-soft-grace-period` — comma-separated `<signal>=<duration>`,
///   e.g. `memory.available=1m30s`.
/// - `--eviction-minimum-reclaim` — comma-separated `<signal>=<value>`. Used
///   when actually choosing how many bytes/inodes to reclaim per eviction
///   pass. Default empty.
/// - `--eviction-pressure-transition-period` — duration the kubelet stays in
///   a pressure state after the underlying signal recovers. Default `5m`.
///   This dampens flapping and prevents watch-event storms.
///
/// Supported signals: `memory.available`, `nodefs.available`,
/// `nodefs.inodesFree`, `imagefs.available`, `imagefs.inodesFree`,
/// `pid.available`. Only the `<` operator is supported (upstream parity).
#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-kubelet")]
#[command(about = "kubernetes-rs Kubelet - Node agent that manages containers", long_about = None)]
#[command(version)]
struct Args {
    /// Comma-separated `Gate=bool` pairs, e.g. `StorageCapacityScoring=true`
    /// (upstream `--feature-gates`, component-base featuregate `Set`).
    #[arg(long, default_value = "")]
    feature_gates: String,

    /// Etcd endpoints (comma-separated)
    #[arg(long, default_value = "http://localhost:2379")]
    etcd_servers: String,

    /// File or directory of `CredentialProviderConfig` files for image
    /// credential provider plugins (upstream `--image-credential-provider-config`).
    #[arg(long, default_value = "")]
    image_credential_provider_config: String,

    /// Directory the credential provider plugin binaries live in (upstream
    /// `--image-credential-provider-bin-dir`).
    #[arg(long, default_value = "")]
    image_credential_provider_bin_dir: String,

    /// Path to kubelet configuration file
    #[arg(long, value_name = "FILE")]
    config: Option<String>,

    /// Fail to start if swap is enabled (upstream `--fail-swap-on`,
    /// cmd/kubelet/app/options/options.go; default true via
    /// SetDefaults_KubeletConfiguration). An explicit `--fail-swap-on` overrides `failSwapOn` in `--config`.
    #[arg(long, value_name = "BOOL", action = clap::ArgAction::Set)]
    fail_swap_on: Option<bool>,

    /// Root directory for managing kubelet files (volume data, plugin state, etc.)
    #[arg(long, value_name = "DIR")]
    root_dir: Option<String>,

    /// Directory path for managing volume data
    #[arg(long, value_name = "DIR")]
    volume_dir: Option<String>,

    /// Directory where volume plugins are installed
    #[arg(long, value_name = "DIR")]
    volume_plugin_dir: Option<String>,

    /// Deprecated and rejected: upstream removed runonce mode
    /// (options.go:466, validation.go:153-155).
    /// pflag bool semantics: `--runonce` and `--runonce=false` both parse, and
    /// only an explicitly set flag overrides the config file
    /// (server.go kubeletConfigFlagPrecedence, fs.Visit).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    runonce: Option<bool>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long)]
    log_level: Option<String>,

    /// Sync interval in seconds
    #[arg(long)]
    sync_interval: Option<u64>,

    /// Metrics server port
    #[arg(long)]
    metrics_port: Option<u16>,

    /// IP address (or dual-stack pair "v4,v6") of the node (upstream
    /// `--node-ip`). Unspecified (`0.0.0.0`/`::`) selects the address family
    /// only. Parsed with `ParseNodeIPArgument` semantics.
    #[arg(long)]
    node_ip: Option<String>,

    /// If non-empty, use this string as the node's identification (Hostname
    /// address, `kubernetes.io/hostname` label) instead of the actual
    /// hostname (upstream `--hostname-override`, options.go:288). The node
    /// name is derived from the hostname (`RunKubelet`, server.go:1208-1211),
    /// so this also names the node; without it the OS hostname does.
    #[arg(long)]
    hostname_override: Option<String>,

    /// The provider for cloud services. Empty runs with no cloud provider;
    /// `external` runs with an external cloud provider (upstream
    /// `--cloud-provider`, options.go:295). Any other value is rejected, as
    /// built-in providers are removed (`NewMainKubelet`, kubelet.go:461-464).
    #[arg(long, default_value = "")]
    cloud_provider: String,

    /// Cluster DNS service IP address (dynamically discovered if not provided)
    #[arg(long)]
    cluster_dns: Option<String>,

    /// Resolver configuration file used as the basis for the container DNS
    /// resolution configuration (upstream `--resolv-conf`, default
    /// `/etc/resolv.conf`). Empty disables the host base: pods get a localhost
    /// nameserver.
    #[arg(long, default_value = "/etc/resolv.conf")]
    resolv_conf: String,

    /// Cluster domain suffix
    #[arg(long, default_value = "cluster.local")]
    cluster_domain: String,

    /// Container network to connect pods to
    #[arg(long, default_value = "kubernetes-rs-network")]
    network: String,

    /// Comma-separated list of unsafe sysctls (or `*`-suffixed patterns) to
    /// permit. Pods requesting an unsafe sysctl not in this list are rejected
    /// with reason SysctlForbidden. Mirrors upstream kubelet
    /// `--allowed-unsafe-sysctls`.
    #[arg(long, value_delimiter = ',')]
    allowed_unsafe_sysctls: Vec<String>,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    data_dir: String,

    /// Fallback api-server URL for API mode (e.g. https://api-server:6443).
    /// When --kubeconfig is set, the kubelet reads/writes cluster state through
    /// the api-server (StorageBackend::Api) and prefers the kubeconfig's
    /// `cluster.server` endpoint (upstream behaviour); this flag is used only
    /// when the kubeconfig omits a server.
    #[arg(long, default_value = "https://api-server:6443")]
    api_server_url: String,

    /// Path to a kubeconfig for API mode (CA + server). Presence selects API
    /// mode (in-cluster kubelet); absent = storage mode (all-in-one / legacy).
    #[arg(long)]
    kubeconfig: Option<String>,

    /// Skip TLS verification for the api-server connection in API mode (the
    /// kubeconfig CA normally validates the self-signed cert).
    #[arg(long)]
    insecure_skip_tls_verify: bool,

    /// `--anonymous-auth` (options.go:381): enables anonymous requests to the
    /// kubelet server. Default true without `--config`, false with it.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    anonymous_auth: Option<bool>,

    /// `--authentication-token-webhook` (options.go:385): TokenReview-backed
    /// bearer token authentication.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    authentication_token_webhook: Option<bool>,

    /// `--authentication-token-webhook-cache-ttl` (options.go:387), default 2m.
    #[arg(long, value_parser = parse_go_duration_flag)]
    authentication_token_webhook_cache_ttl: Option<std::time::Duration>,

    /// `--kube-api-qps` (options.go:484): QPS to use while talking with the
    /// api-server; overrides `kubeAPIQPS` (default 50, 0 means client-go's 5).
    #[arg(long, allow_negative_numbers = true)]
    kube_api_qps: Option<i32>,

    /// `--kube-api-burst` (options.go:485): burst to use while talking with
    /// the api-server; overrides `kubeAPIBurst` (default 100).
    #[arg(long, allow_negative_numbers = true)]
    kube_api_burst: Option<i32>,

    /// `--event-qps` (options.go:424): QPS to limit event creations; overrides
    /// `eventRecordQPS` (default 50, 0 means client-go's 5).
    #[arg(long, allow_negative_numbers = true)]
    event_qps: Option<i32>,

    /// `--event-burst` (options.go:425): maximum size of a bursty event burst;
    /// overrides `eventBurst` (default 100).
    #[arg(long, allow_negative_numbers = true)]
    event_burst: Option<i32>,

    /// `--tls-cert-file`: serving certificate for the kubelet API port, with
    /// `--tls-private-key-file`. When both are unset a self-signed pair is
    /// generated (cmd/kubelet/app/server.go).
    #[arg(long)]
    tls_cert_file: Option<String>,

    /// `--tls-private-key-file`: key for `--tls-cert-file`.
    #[arg(long)]
    tls_private_key_file: Option<String>,

    /// `--tls-cipher-suites` (options.go:411): comma-separated TLS 1.2 cipher
    /// suite names for the kubelet server; overrides `tlsCipherSuites`.
    #[arg(long, value_delimiter = ',')]
    tls_cipher_suites: Option<Vec<String>>,

    /// `--tls-min-version` (options.go:417): `VersionTLS12` or `VersionTLS13`;
    /// overrides `tlsMinVersion`.
    #[arg(long)]
    tls_min_version: Option<String>,

    /// `--client-ca-file` (options.go:389): PEM bundle for x509 client
    /// certificate authentication.
    #[arg(long)]
    client_ca_file: Option<String>,

    /// `--authorization-mode` (options.go:394): `AlwaysAllow` or `Webhook`.
    #[arg(long)]
    authorization_mode: Option<String>,

    /// `--authorization-webhook-cache-authorized-ttl` (options.go:397), default 5m.
    #[arg(long, value_parser = parse_go_duration_flag)]
    authorization_webhook_cache_authorized_ttl: Option<std::time::Duration>,

    /// `--authorization-webhook-cache-unauthorized-ttl` (options.go:399), default 30s.
    #[arg(long, value_parser = parse_go_duration_flag)]
    authorization_webhook_cache_unauthorized_ttl: Option<std::time::Duration>,

    /// `--minimum-container-ttl-duration` (options.go:308, deprecated upstream),
    /// default 0: the minimum age of a finished container before container GC
    /// may remove it.
    #[arg(long, value_parser = parse_go_duration_flag)]
    minimum_container_ttl_duration: Option<std::time::Duration>,

    /// `--maximum-dead-containers-per-container` (options.go:310, deprecated
    /// upstream), default 1: old instances kept per (pod, container).
    #[arg(long, default_value_t = 1, allow_hyphen_values = true)]
    maximum_dead_containers_per_container: i32,

    /// `--maximum-dead-containers` (options.go:312, deprecated upstream),
    /// default -1: old container instances kept globally, negative disables.
    #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
    maximum_dead_containers: i32,

    /// Hard eviction thresholds, upstream `<signal><op><value>` syntax.
    /// Empty string disables eviction. See module docs for details.
    #[arg(long, default_value = None)]
    eviction_hard: Option<String>,

    /// Soft eviction thresholds. Same format as `--eviction-hard`.
    #[arg(long, default_value = None)]
    eviction_soft: Option<String>,

    /// Soft eviction grace periods, `<signal>=<duration>` comma-separated.
    #[arg(long, default_value = None)]
    eviction_soft_grace_period: Option<String>,

    /// Minimum reclaim per eviction pass (accepted for upstream parity but
    /// not yet used by the reclaim logic).
    #[arg(long, default_value = None)]
    eviction_minimum_reclaim: Option<String>,

    /// Duration the kubelet stays in a pressure state after recovery.
    /// Default `5m`, matching upstream.
    #[arg(long, default_value = None)]
    eviction_pressure_transition_period: Option<String>,

    /// Maximum grace period (seconds) when terminating pods for a soft
    /// eviction threshold (upstream `--eviction-max-pod-grace-period`,
    /// options.go:492). Default 0; negative values are passed through.
    #[arg(long, allow_hyphen_values = true)]
    eviction_max_pod_grace_period: Option<i32>,

    /// Directory of static pod manifests (upstream --pod-manifest-path /
    /// staticPodPath). Disabled when unset.
    #[arg(long, value_name = "DIR")]
    pod_manifest_path: Option<std::path::PathBuf>,

    /// Comma-separated `key=value` label pairs to add to the node (upstream
    /// `--node-labels`, options.go:110,300-301). Applied at registration,
    /// overwriting the default labels.
    #[arg(long, value_delimiter = ',', value_name = "key=value")]
    node_labels: Vec<String>,
}

/// Parse `<signal>=<duration>,...` into a map. Empty/None → empty map.
fn parse_soft_grace_periods(raw: Option<&str>) -> Result<HashMap<EvictionSignal, Duration>> {
    let mut out = HashMap::new();
    let Some(raw) = raw else {
        return Ok(out);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(out);
    }
    for entry in trimmed.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (sig_str, dur_str) = entry
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid grace-period entry '{}'", entry))?;
        let signal = EvictionSignal::from_upstream_name(sig_str.trim())
            .ok_or_else(|| anyhow::anyhow!("unknown signal '{}' in grace-period", sig_str))?;
        let dur = parse_duration(dur_str.trim())
            .ok_or_else(|| anyhow::anyhow!("invalid duration '{}' in grace-period", dur_str))?;
        out.insert(signal, dur);
    }
    Ok(out)
}

/// Build the eviction manager from CLI flags (or upstream defaults).
fn build_eviction_manager(
    args: &Args,
    config_file: Option<&KubeletConfiguration>,
) -> Result<EvictionManager> {
    // Config-file `evictionPressureTransitionPeriod` (default 5m); the flag wins
    // (server.go kubeletConfigFlagPrecedence). See eviction.rs.
    let transition_period = eviction::resolve_transition_period(
        args.eviction_pressure_transition_period.as_deref(),
        config_file,
    )?;

    // Flag wins over the config file (kubeletConfigFlagPrecedence); unset is 0.
    let max_pod_grace = args
        .eviction_max_pod_grace_period
        .or_else(|| config_file.map(|c| c.effective_eviction_max_pod_grace_period()))
        .unwrap_or(0);

    // If the user did NOT pass --eviction-hard at all, we use upstream defaults.
    // If they passed an empty string, eviction is disabled.
    let (use_defaults, hard_raw, soft_raw) = match (&args.eviction_hard, &args.eviction_soft) {
        (None, None) => (true, "", ""),
        (Some(h), None) => (false, h.as_str(), ""),
        (None, Some(s)) => (false, "", s.as_str()),
        (Some(h), Some(s)) => (false, h.as_str(), s.as_str()),
    };

    if use_defaults {
        info!(
            "Eviction: using upstream default thresholds (transition_period = {:?})",
            transition_period
        );
        let defaults = EvictionManager::new();
        return Ok(
            EvictionManager::with_config(defaults.thresholds, transition_period)
                .with_max_pod_grace_period(max_pod_grace),
        );
    }

    let hard = parse_eviction_flag(hard_raw).context("parsing --eviction-hard")?;
    let soft = parse_eviction_flag(soft_raw).context("parsing --eviction-soft")?;
    let grace = parse_soft_grace_periods(args.eviction_soft_grace_period.as_deref())
        .context("parsing --eviction-soft-grace-period")?;

    if hard.is_empty() && soft.is_empty() {
        info!(
            "Eviction: explicitly disabled by empty --eviction-hard/--eviction-soft \
             (no node-condition updates, no eviction sync)"
        );
        return Ok(EvictionManager::with_config(Vec::new(), transition_period)
            .with_max_pod_grace_period(max_pod_grace));
    }

    let thresholds = build_thresholds(hard, soft, grace);
    info!(
        "Eviction: configured {} threshold(s), transition_period = {:?}",
        thresholds.len(),
        transition_period
    );
    Ok(EvictionManager::with_config(thresholds, transition_period)
        .with_max_pod_grace_period(max_pod_grace))
}

/// A Go `time.Duration` flag value (`fs.DurationVar`).
fn parse_go_duration_flag(s: &str) -> Result<std::time::Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    u64::try_from(nanos)
        .map(std::time::Duration::from_nanos)
        .map_err(|_| format!("negative duration {s}"))
}

/// Apply `--feature-gates` process-wide. Port of `featureGate.Set`
/// (staging/src/k8s.io/component-base/featuregate/feature_gate.go:340-359).
fn apply_feature_gates(args: &Args) -> Result<()> {
    kubernetes_rs_common::feature_gates::set_from_str(&args.feature_gates)
        .map_err(|e| anyhow::anyhow!("invalid --feature-gates: {e}"))?;
    Ok(())
}

/// Apply the config file's `featureGates` process-wide, then validate.
/// Port of cmd/kubelet/app/server.go: `kubeletConfigFlagPrecedence`
/// (:405-431) keeps flag gates over file gates, and
/// `DefaultMutableFeatureGate.SetFromMap(kc.FeatureGates)` (:204, :615) runs
/// before `ValidateKubeletServer`, which depends on the gates.
fn load_config_file(args: &Args, path: &str) -> Result<KubeletConfiguration> {
    let mut config = KubeletConfiguration::parse_file(path)?;
    let flag_keys: std::collections::HashSet<&str> = args
        .feature_gates
        .split(',')
        .filter_map(|kv| kv.split_once('=').map(|(k, _)| k.trim()))
        .collect();
    let from_file: Vec<(String, bool)> = config
        .feature_gates
        .iter()
        .flatten()
        .filter(|(k, _)| !flag_keys.contains(k.as_str()))
        .map(|(k, v)| (k.clone(), *v))
        .collect();
    // The flag value already lives in the process gates; dropping the file's
    // entry keeps validation's DeepCopy+SetFromMap from reverting it.
    if let Some(m) = config.feature_gates.as_mut() {
        m.retain(|k, _| !flag_keys.contains(k.as_str()));
    }
    kubernetes_rs_common::feature_gates::set_from_map(&from_file)
        .map_err(|e| anyhow::anyhow!("invalid featureGates in {path}: {e}"))?;
    // options.go: --runonce overrides the file's runOnce before validation.
    // server.go kubeletConfigFlagPrecedence: only an explicitly set flag wins.
    if let Some(v) = args.runonce {
        config.run_once = v;
    }
    config.validate()?;
    Ok(config)
}

/// kubelet.go:1783: the query-aware /logs/ handler needs both the (process)
/// gate and `enableSystemLogQuery`.
fn system_log_query_enabled(config_file: Option<&KubeletConfiguration>) -> bool {
    config::node_log_query_gate_enabled()
        && config_file.is_some_and(|c| c.system_log_query_enabled())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd.clone().get_matches();
    let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    apply_feature_gates(&args)?;
    // cmd/kubelet/app/server.go:270-275: once the feature gates are applied,
    // the flagz reader exists only when ComponentFlagz is enabled.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
    ) {
        server::set_flagz_reader(kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches));
    }

    // Load configuration file if specified
    let config_file = if let Some(config_path) = &args.config {
        info!("Loading kubelet configuration from: {}", config_path);
        Some(load_config_file(&args, config_path)?)
    } else {
        // options.go registers --runonce into KubeletConfiguration.RunOnce and
        // ValidateKubeletConfiguration (validation.go:153-155) rejects it, with
        // or without a config file: run the same validation on the flag-built
        // default config rather than an early exit.
        if let Some(v) = args.runonce {
            KubeletConfiguration {
                run_once: v,
                ..Default::default()
            }
            .validate()?;
        }
        None
    };

    // nodeStatusUpdateFrequency from the config file (None => upstream default 10s).
    let node_status_update_frequency = config_file
        .as_ref()
        .and_then(|c| c.node_status_update_frequency);

    // Client connection limits: an explicitly set flag wins over the config file
    // (server.go kubeletConfigFlagPrecedence), then the v1beta1 defaults
    // apply. The flags are validated like the file fields
    // (ValidateKubeletConfiguration validation.go:72-77, 111-116).
    let kube_api_qps = args
        .kube_api_qps
        .or(config_file.as_ref().and_then(|c| c.kube_api_qps));
    let kube_api_burst = args
        .kube_api_burst
        .or(config_file.as_ref().and_then(|c| c.kube_api_burst));
    let event_record_qps = args
        .event_qps
        .or(config_file.as_ref().and_then(|c| c.event_record_qps));
    let event_burst = args
        .event_burst
        .or(config_file.as_ref().and_then(|c| c.event_burst));
    let client_connection_errors = config::validate_client_connection(
        event_burst,
        event_record_qps,
        kube_api_burst,
        kube_api_qps,
    );
    if !client_connection_errors.is_empty() {
        anyhow::bail!(client_connection_errors.join("; "));
    }
    let limits = config::ClientConnectionLimits {
        kube_api_qps: kube_api_qps.unwrap_or(config::DEFAULT_KUBE_API_QPS),
        kube_api_burst: match kube_api_burst {
            None | Some(0) => config::DEFAULT_KUBE_API_BURST,
            Some(n) => n,
        },
        event_record_qps: event_record_qps.unwrap_or(config::DEFAULT_EVENT_RECORD_QPS),
        event_burst: match event_burst {
            None | Some(0) => config::DEFAULT_EVENT_BURST,
            Some(n) => n,
        },
    };

    // fileCheckFrequency from the config file (None => upstream default 20s).
    let file_check_frequency = config_file.as_ref().and_then(|c| c.file_check_frequency);
    // httpCheckFrequency / staticPodURL / staticPodURLHeader (kubelet.go:366-391).
    let http_check_frequency = config_file.as_ref().and_then(|c| c.http_check_frequency);
    let static_pod_url = config_file.as_ref().and_then(|c| c.static_pod_url.clone());
    let static_pod_url_header = config_file
        .as_ref()
        .and_then(|c| c.static_pod_url_header.clone())
        .unwrap_or_default();
    // nodeStatusReportFrequency (5m default, or nodeStatusUpdateFrequency when
    // only that was set explicitly; defaults.go).
    let node_status_report_frequency = config_file
        .as_ref()
        .map(|c| c.effective_node_status_report_frequency());

    // runtimeRequestTimeout from the config file (None => upstream default 2m).
    let runtime_request_timeout = config_file.as_ref().and_then(|c| c.runtime_request_timeout);

    // memorySwap.swapBehavior from the config file (empty => NoSwap).
    let memory_swap_behavior = config_file
        .as_ref()
        .map(|c| c.memory_swap.swap_behavior.clone())
        .unwrap_or_default();

    let node_status_max_images = config_file
        .as_ref()
        .map_or(50, |c| c.effective_node_status_max_images());

    // serializeImagePulls / maxParallelImagePulls (puller selection of
    // NewImageManager, image_manager.go:90-95).
    let (serialize_image_pulls, max_parallel_image_pulls) =
        config_file.as_ref().map_or((true, None), |c| {
            (
                c.effective_serialize_image_pulls(),
                c.max_parallel_image_pulls,
            )
        });

    // ImageGCPolicy (kubelet.go:509-515); unset fields take the v1beta1 defaults.
    let image_gc_policy = {
        let c = config_file.clone().unwrap_or_default();
        image_gc::ImageGcPolicy::from_config(&c)
    };

    // containerLog{MaxSize,MaxFiles,MaxWorkers,MonitorInterval} (kubelet.go:714-721).
    let container_log_config = config_file
        .clone()
        .unwrap_or_default()
        .effective_container_log_config();
    // volumeStatsAggPeriod (None => upstream default 1m).
    let volume_stats_agg_period = config_file.as_ref().and_then(|c| c.volume_stats_agg_period);

    // crashLoopBackOff.maxContainerRestartPeriod (None => 300s default).
    let crash_loop_backoff_max = config_file
        .as_ref()
        .and_then(|c| c.effective_max_container_restart_period_gated());

    // `failSwapOn` (NewContainerManager, container_manager_linux.go:210-224).
    // Default true as upstream (v1beta1/defaults.go SetDefaults_KubeletConfiguration);
    // deployments on swap hosts pass `--fail-swap-on=false` / `failSwapOn: false`.
    // A command-line flag overrides the config file, as upstream
    // (kubeletConfigFlagPrecedence, cmd/kubelet/app/server.go).
    let fail_swap_on = config::resolve_fail_swap_on(args.fail_swap_on, config_file.as_ref());
    if fail_swap_on {
        let swap_on = kubernetes_rs_kubelet::swap_util::is_swap_on()
            .map_err(|e| anyhow::anyhow!("failed to determine if swap is on: {e}"))?;
        kubernetes_rs_kubelet::swap_util::check_fail_swap_on(true, swap_on)
            .map_err(|e| anyhow::anyhow!(e))?;
    }

    // --node-labels (options.go:110,300-301): parse + validate, then thread
    // into the kubelet for the initial node registration.
    let node_labels = config::parse_node_labels(&args.node_labels)?;
    config::validate_node_labels(&node_labels)?;
    // registerWithTaints (types.go:883): applied at registration.
    let register_with_taints = config_file
        .as_ref()
        .and_then(|c| c.register_with_taints.clone())
        .unwrap_or_default();

    // Parse etcd endpoints
    let etcd_endpoints: Vec<String> = args
        .etcd_servers
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    // RunKubelet: ParseNodeIPArgument(kubeServer.NodeIP, kubeServer.CloudProvider)
    // (cmd/kubelet/app/server.go:1216-1222). The result is threaded into
    // `Kubelet::new_with_eviction` (createAndInitKubelet -> NewMainKubelet).
    let (node_ips, external_cloud_provider) =
        node_ip::node_ip_config(args.node_ip.as_deref().unwrap_or(""), &args.cloud_provider)
            .map_err(|e| anyhow::anyhow!(e))?;

    // RunKubelet: `nodeutil.GetHostname(kubeServer.HostnameOverride)`
    // (server.go:1208) then `nodeName := types.NodeName(hostname)` (:1211).
    let (node_name, hostname) =
        node_ip::resolve_node_identity(args.hostname_override.as_deref(), &|| {
            std::fs::read_to_string("/proc/sys/kernel/hostname")
        })
        .map_err(|e| anyhow::anyhow!(e))?;

    // `kuberuntime_manager.go:309-313`: when either flag is set, registering
    // the credential provider plugins must succeed or the kubelet exits.
    if !args.image_credential_provider_config.is_empty()
        || !args.image_credential_provider_bin_dir.is_empty()
    {
        // KubeletServiceAccountTokenForCredentialProviders is Beta (on) in 1.35.
        let (cfg, hash) = credentialprovider_plugin::register_credential_provider_plugins(
            &args.image_credential_provider_config,
            &args.image_credential_provider_bin_dir,
            true,
        )
        .map_err(|e| {
            tracing::error!("Failed to register CRI auth plugins: {e}");
            e
        })?;
        credentialprovider_plugin::register_validated_providers(
            &args.image_credential_provider_bin_dir,
            &cfg,
        )
        .map_err(|e| {
            tracing::error!("Failed to register CRI auth plugins: {e}");
            e
        })?;
        info!(
            "Registered {} image credential provider(s), config hash {hash}",
            cfg.providers.len()
        );
    }

    // Build eviction manager from CLI flags BEFORE consuming `args` into
    // RuntimeConfig::build — that call moves out several String fields.
    let eviction_manager = build_eviction_manager(&args, config_file.as_ref())?;

    // Build runtime configuration with proper precedence
    // enableDebuggingHandlers / enableSystemLogHandler (nil => true, v1beta1
    // defaults.go:122-124,280-282); read before the config file is consumed.
    let enable_debugging_handlers = config_file
        .as_ref()
        .is_none_or(|c| c.debugging_handlers_enabled());
    let enable_system_log_handler = config_file
        .as_ref()
        .is_none_or(|c| c.system_log_handler_enabled());
    let enable_system_log_query = system_log_query_enabled(config_file.as_ref());
    // enableProfilingHandler / enableContentionProfiling / enableDebugFlagsHandler
    // (v1beta1 defaults.go:283-288): only honoured under enableDebuggingHandlers.
    let enable_profiling_handler = config_file
        .as_ref()
        .is_none_or(|c| c.profiling_handler_enabled());
    let enable_contention_profiling = config_file
        .as_ref()
        .is_some_and(|c| c.contention_profiling_enabled());
    let enable_debug_flags_handler = config_file
        .as_ref()
        .is_none_or(|c| c.debug_flags_handler_enabled());

    let runtime_config = RuntimeConfig::build(
        args.root_dir,
        args.volume_dir,
        args.volume_plugin_dir,
        args.sync_interval,
        args.metrics_port,
        args.log_level,
        config_file.clone(),
        node_name,
        etcd_endpoints,
    )?;

    kubernetes_rs_common::tracing::init_basic_tracing("kubelet", &runtime_config.log_level)?;
    kubernetes_rs_common::dump::install_panic_hook("kubelet");

    info!(
        "Starting kubernetes-rs Kubelet {}",
        kubernetes_rs_common::build_info::version_line()
    );
    info!("{}", runtime_config.display());

    // Initialize storage. In API mode (--kubeconfig) the kubelet reads/writes
    // cluster state through the api-server via StorageBackend::Api; the rest of
    // the kubelet keeps its ordinary Arc<StorageBackend> handle unchanged.
    // The API client, kept for `BuildAuth` (`kubeDeps.KubeClient`); `None` in
    // standalone (storage) mode.
    let mut api_client: Option<Arc<kubernetes_rs_client::http::ApiClient>> = None;
    // The event and heartbeat clients (`kubeDeps.EventClient`,
    // `kubeDeps.HeartbeatClient`); `None` in standalone (storage) mode, where
    // the one storage handle serves everything.
    let mut event_storage: Option<Arc<StorageBackend>> = None;
    let mut heartbeat_storage: Option<Arc<StorageBackend>> = None;
    let storage = if let Some(kubeconfig) = args.kubeconfig.as_deref() {
        use kubernetes_rs_client::http::ApiClient;
        use kubernetes_rs_client::kubeconfig::KubeConfig;

        let cfg = KubeConfig::load_from_file(&std::path::PathBuf::from(kubeconfig))?;
        let ca_pem = cfg.get_ca_cert_pem().ok().flatten();
        let insecure =
            args.insecure_skip_tls_verify || cfg.should_skip_tls_verify().unwrap_or(false);
        // Client cert/key for mTLS auth (#1578).
        let client_cert = cfg.get_client_cert_pem().ok().flatten();
        let client_key = cfg.get_client_key_pem().ok().flatten();
        // Bearer token, when the kubeconfig user carries one (token auth).
        let token = cfg.get_token().ok().flatten();
        // Upstream kubelet takes the api-server endpoint from the kubeconfig's
        // `cluster.server`, NOT a separate flag. Honour that: prefer the
        // kubeconfig server (e.g. an IP literal `https://10.88.0.2:6443` that
        // resolves in a minimal microVM guest with no DNS / `/etc/hosts`) and
        // only fall back to `--api-server-url` when the kubeconfig omits it.
        // Previously the kubelet always used `--api-server-url` (default
        // `https://api-server:6443`), so a guest that couldn't resolve the
        // `api-server` hostname failed every request with an opaque
        // "Failed to send POST request" during node registration (M2b).
        let server = cfg
            .get_server()
            .unwrap_or_else(|_| args.api_server_url.clone());
        info!(
            "Kubelet API mode: api-server={}, ca={}, insecure={}, client-cert={}, token={}",
            server,
            ca_pem.is_some(),
            insecure,
            client_cert.is_some(),
            token.is_some()
        );
        // The CA validates the server's TLS cert; client cert/key (when the
        // kubeconfig provides them) authenticate the kubelet via mTLS (#1578).
        // `buildClients` (cmd/kubelet/app/server.go:685-735, 1092-1098) builds
        // THREE clients from the one kubeconfig, each with its own limiter
        // (RESTClientFor, client-go rest/config.go:370-381):
        //   * the API client: `kubeAPIQPS`/`kubeAPIBurst`;
        //   * the event client: `eventRecordQPS`/`eventBurst`;
        //   * the heartbeat client: QPS -1 (never throttled) and a request
        //     timeout of min(nodeStatusUpdateFrequency, nodeLeaseDuration), so
        //     a slow api-server cannot make a node status or lease update
        //     queue behind other traffic.
        let make_client = || -> Result<ApiClient> {
            Ok(ApiClient::with_tls(
                &server,
                insecure,
                ca_pem.clone(),
                client_cert.clone().map(|p| p.into_bytes()),
                client_key.clone().map(|p| p.into_bytes()),
                token.clone(),
            )?
            // `rest.SetKubernetesDefaults`: the component's default User-Agent.
            .with_default_user_agent(
                kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
            ))
        };
        let client = Arc::new(make_client()?.with_client_go_rate_limit(
            f64::from(limits.kube_api_qps),
            f64::from(limits.kube_api_burst),
        ));
        let event_client = Arc::new(make_client()?.with_client_go_rate_limit(
            f64::from(limits.event_record_qps),
            f64::from(limits.event_burst),
        ));
        // nodeLeaseDurationSeconds is fixed at 40 by the v1beta1 defaults.
        let heartbeat_timeout = node_status_update_frequency
            .filter(|d| !d.is_zero())
            .unwrap_or(std::time::Duration::from_secs(10))
            .min(std::time::Duration::from_secs(40));
        let heartbeat_client = Arc::new(
            make_client()?
                .with_rate_limit(-1.0, 0.0)
                .with_request_timeout(heartbeat_timeout)?,
        );
        event_storage = Some(Arc::new(StorageBackend::new_api(event_client)));
        heartbeat_storage = Some(Arc::new(StorageBackend::new_api(heartbeat_client)));
        api_client = Some(client.clone());
        Arc::new(StorageBackend::new_api(client))
    } else {
        let storage_config = match args.storage_backend.as_str() {
            #[cfg(feature = "sqlite")]
            "sqlite" => {
                info!("Using SQLite storage backend at: {}", args.data_dir);
                StorageConfig::Sqlite {
                    path: args.data_dir.clone(),
                }
            }
            _ => {
                info!("Connecting to etcd: {:?}", runtime_config.etcd_endpoints);
                StorageConfig::Etcd {
                    endpoints: runtime_config.etcd_endpoints.clone(),
                    tls: None,
                }
            }
        };
        Arc::new(StorageBackend::new(storage_config).await?)
    };

    // Discover cluster DNS IP if not provided
    let cluster_dns = match args.cluster_dns {
        Some(dns) => {
            info!("Using provided cluster DNS: {}", dns);
            dns
        }
        None => {
            info!("Discovering cluster DNS IP from kube-dns service...");
            use kubernetes_rs_common::resources::Service;
            use kubernetes_rs_storage::Storage;

            match storage
                .get::<Service>("/registry/services/kube-system/kube-dns")
                .await
            {
                Ok(service) => {
                    if let Some(ref cluster_ip) = service.spec.cluster_ip {
                        info!("Discovered cluster DNS IP: {}", cluster_ip);
                        cluster_ip.clone()
                    } else {
                        warn!("kube-dns service has no ClusterIP, falling back to 10.96.0.10");
                        "10.96.0.10".to_string()
                    }
                }
                Err(e) => {
                    warn!(
                        "Failed to discover cluster DNS IP: {}. Falling back to 10.96.0.10",
                        e
                    );
                    "10.96.0.10".to_string()
                }
            }
        }
    };

    // Initialize metrics
    let metrics = Arc::new(MetricsRegistry::new().with_kubelet_metrics()?);
    let metrics_clone = metrics.clone();
    let plugin_metrics = metrics.clone();

    // Convert RuntimeConfig to KubeletConfiguration for /configz endpoint
    let kubelet_config = KubeletConfiguration {
        api_version: "kubelet.config.k8s.io/v1beta1".to_string(),
        kind: "KubeletConfiguration".to_string(),
        root_dir: Some(runtime_config.root_dir.to_string_lossy().to_string()),
        volume_dir: Some(runtime_config.volume_dir.to_string_lossy().to_string()),
        volume_plugin_dir: Some(
            runtime_config
                .volume_plugin_dir
                .to_string_lossy()
                .to_string(),
        ),
        sync_frequency: Some(std::time::Duration::from_secs(
            runtime_config.sync_frequency,
        )),
        metrics_bind_port: Some(runtime_config.metrics_bind_port),
        log_level: Some(runtime_config.log_level.clone()),
        cluster_service_cidr: None, // Not exposed in config endpoint
        ..Default::default()
    };
    let kubelet_config = Arc::new(kubelet_config);
    let kubelet_config_clone = kubelet_config.clone();

    // Start metrics and config server
    let metrics_addr = format!("0.0.0.0:{}", runtime_config.metrics_bind_port);
    info!(
        "Starting kubelet API server on {} (metrics + configz)",
        metrics_addr
    );

    // Create kubelet before starting the API server so /healthz can read
    // the live sync-loop monitor.
    // `parseResourceList` (cmd/kubelet/app/server.go:1326) fails startup on an
    // unreservable resource or an unparseable/negative quantity.
    for reserved in [
        config_file
            .as_ref()
            .and_then(|c| c.system_reserved.as_ref()),
        config_file.as_ref().and_then(|c| c.kube_reserved.as_ref()),
    ] {
        kubernetes_rs_kubelet::reservation::parse_resource_list(reserved)
            .map_err(|e| anyhow::anyhow!("invalid node reservation: {e}"))?;
    }
    let kubelet = Arc::new(
        Kubelet::new_with_eviction(
            runtime_config.node_name.clone(),
            storage.clone(),
            runtime_config.sync_frequency,
            runtime_config.volume_dir.to_string_lossy().to_string(),
            cluster_dns,
            args.cluster_domain,
            args.network,
            runtime_config.kubernetes_service_host.clone(),
            runtime_config.root_dir.clone(),
            eviction_manager,
            runtime_config.metrics_bind_port,
            args.allowed_unsafe_sysctls.clone(),
            node_ips,
            external_cloud_provider,
            // Standalone kubelet: tokens come from the api-server's
            // TokenRequest; this signer is only the storage-direct fallback.
            kubernetes_rs_kubelet::kubelet::service_account_token_manager(&Default::default())?,
        )
        .await?
        .with_image_pull_manager(&config_file.clone().unwrap_or_default())
        .await?
        .with_hostname(&hostname)
        .with_resolv_conf(&args.resolv_conf)
        .with_pod_manifest_path(args.pod_manifest_path.clone())
        .with_event_storage(event_storage.clone())
        .with_heartbeat_storage(heartbeat_storage.clone())
        .with_node_status_update_frequency(node_status_update_frequency)
        .with_file_check_frequency(file_check_frequency)
        .with_http_check_frequency(http_check_frequency)
        .with_static_pod_url(static_pod_url.as_deref(), &static_pod_url_header)?
        .with_node_status_report_frequency(node_status_report_frequency)
        .with_runtime_request_timeout(runtime_request_timeout)
        .with_memory_swap_behavior(&memory_swap_behavior)
        .with_crash_loop_backoff_max(crash_loop_backoff_max)
        .with_image_pulls(serialize_image_pulls, max_parallel_image_pulls)
        .with_image_gc_policy(image_gc_policy)
        // `kubecontainer.GCPolicy{MinAge, MaxPerPodContainer, MaxContainers}`
        // (server.go:1306-1310).
        .with_container_gc_policy(
            kubernetes_rs_kubelet::cri_runtime::runtime::ContainerGcPolicy {
                min_age: args.minimum_container_ttl_duration.unwrap_or_default(),
                max_per_pod_container: i64::from(args.maximum_dead_containers_per_container),
                max_containers: i64::from(args.maximum_dead_containers),
            },
        )
        .with_container_log_config(container_log_config)
        .with_node_reserved(
            config_file.as_ref().and_then(|c| c.system_reserved.clone()),
            config_file.as_ref().and_then(|c| c.kube_reserved.clone()),
        )
        .with_volume_stats_agg_period(volume_stats_agg_period)
        .with_node_status_max_images(node_status_max_images)
        .with_shutdown_grace_periods(
            config_file.as_ref().and_then(|c| c.shutdown_grace_period),
            config_file
                .as_ref()
                .and_then(|c| c.shutdown_grace_period_critical_pods),
            config_file
                .as_ref()
                .and_then(|c| c.shutdown_grace_period_by_pod_priority.clone()),
        )
        .with_max_pods(
            config_file
                .as_ref()
                .map_or(110, |c| c.effective_max_pods() as i64),
            config_file
                .as_ref()
                .map_or(0, |c| c.effective_pods_per_core() as i64),
        )
        .with_node_labels(node_labels)
        .with_register_with_taints(register_with_taints),
    );

    kubelet.register_pod_certificate_metrics(&plugin_metrics.registry);

    // Plugin manager (`pkg/kubelet/pluginmanager`): watch
    // `<root>/plugins_registry` for CSI node-driver-registrar sockets and run
    // the registration handshake, which fills the CSI driver store. Upstream
    // wires it in `kubelet.go` (`pluginManager.AddHandler(pluginwatcherapi.CSIPlugin,
    // plugincache.PluginHandler(csi.PluginHandler))`).
    //
    // `RegisterPlugin` records each driver's `NodeGetInfo` on the Node and
    // CSINode (`nodeinfomanager.InstallCSIDriver`). Upstream sets `nim.nodeID`
    // (the Node's UID) in `csiPlugin.Init` -> `initializeCSINode`, before any
    // plugin can register, and keeps the kubelet NotReady until it succeeds
    // (`csi_plugin.go:374-415`, `SetKubeletError`); the same gate is applied
    // here and the plugin manager starts once it clears. As upstream
    // (`klog.Fatalf`, csi_plugin.go:413), exhausting the retries exits.
    {
        let registry_dir = pluginmanager::plugins_registry_dir(&runtime_config.root_dir);
        let nim = Arc::new(
            volume_plugins::nodeinfomanager::NodeInfoManager::new(
                runtime_config.node_name.clone(),
                storage.clone(),
            )
            .with_migrated_plugins(volume_plugins::nodeinfomanager::default_migrated_plugins()),
        );
        // `VerifyExhaustedResource` (`WaitForAttachAndMount`) refreshes the
        // CSINode allocatable count through the same node info manager.
        kubelet.volume_manager.set_node_info_installer(nim.clone());
        let klet = kubelet.clone();
        let updater_storage = storage.clone();
        // Set before the task spawns (csi_plugin.go:374) so the first Ready
        // post cannot race ahead of the gate.
        klet.set_kubelet_error(Some("CSINode is not yet initialized".into()));
        tokio::spawn(async move {
            let k = klet.clone();
            if let Err(e) = nim
                .initialize_csi_node_gating_ready(move |err| k.set_kubelet_error(err))
                .await
            {
                tracing::error!("{e}");
                std::process::exit(1);
            }
            let plugin_manager = pluginmanager::PluginManager::new(registry_dir);
            plugin_manager.register_metrics(&plugin_metrics.registry);
            let mut handler = pluginmanager::csi_handler::RegistrationHandler::new(nim.clone());
            // `csi_plugin.go:417-426`: the csiNodeUpdater runs only with the
            // `MutableCSINodeAllocatableCount` gate (on by default in 1.35).
            if kubernetes_rs_common::feature_gates::enabled(
                kubernetes_rs_common::feature_gates::Feature::MutableCSINodeAllocatableCount,
            ) {
                let updater = Arc::new(volume_plugins::csi_node_updater::CsiNodeUpdater::new(
                    updater_storage,
                    volume_plugins::csi_drivers_store::csi_drivers(),
                    nim,
                ));
                let u = updater.clone();
                tokio::spawn(async move { u.run().await });
                handler = handler.with_node_updater(updater);
            }
            plugin_manager.add_handler(pluginmanager::csi_handler::CSI_PLUGIN, Arc::new(handler));
            // The kubelet runs for the life of the process, so the stop
            // channel's sender is parked here and never dropped.
            let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
            match plugin_manager.run(stop_rx) {
                Ok(()) => {
                    let _keep = (plugin_manager, stop_tx);
                    std::future::pending::<()>().await;
                }
                Err(e) => warn!("Failed to start the kubelet plugin manager: {e}"),
            }
        });
    }

    // `getCheckpointsDir` (kubelet_getters.go:89): `<rootDir>/checkpoints`.
    let checkpoints_dir = runtime_config.root_dir.join("checkpoints");
    let server_state = server::ServerState {
        node_name: runtime_config.node_name.clone(),
        storage: storage.clone(),
        kubelet: Some(kubelet.clone()),
    };
    let tls_node_name = runtime_config.node_name.clone();

    // `BuildAuth` (cmd/kubelet/app/server.go:719-725): always built, and its
    // client-CA reload runs for the life of the process.
    let (authn_config, authz_config) = server_auth::resolve_auth_config(
        config_file.as_ref(),
        &server_auth::AuthFlags {
            anonymous_auth: args.anonymous_auth,
            authentication_token_webhook: args.authentication_token_webhook,
            authentication_token_webhook_cache_ttl: args.authentication_token_webhook_cache_ttl,
            client_ca_file: args.client_ca_file.clone(),
            authorization_mode: args.authorization_mode.clone(),
            authorization_webhook_cache_authorized_ttl: args
                .authorization_webhook_cache_authorized_ttl,
            authorization_webhook_cache_unauthorized_ttl: args
                .authorization_webhook_cache_unauthorized_ttl,
        },
    );
    let (auth, client_ca) = server_auth::build_auth(
        &runtime_config.node_name,
        api_client,
        &authn_config,
        &authz_config,
    )?;
    let (_auth_stop_tx, auth_stop_rx) = tokio::sync::watch::channel(false);
    if let Some(ca) = client_ca {
        tokio::spawn(ca.run(auth_stop_rx));
    }
    let client_ca_file =
        (!authn_config.client_ca_file.is_empty()).then(|| authn_config.client_ca_file.clone());
    let tls_cert_file = args.tls_cert_file.clone();
    let tls_private_key_file = args.tls_private_key_file.clone();
    // Flags override the config file (`kubeletFlags` applied over
    // `KubeletConfiguration`).
    let tls_cipher_suites = args
        .tls_cipher_suites
        .clone()
        .or_else(|| {
            config_file
                .as_ref()
                .and_then(|c| c.tls_cipher_suites.clone())
        })
        .unwrap_or_default();
    let tls_min_version = args
        .tls_min_version
        .clone()
        .or_else(|| config_file.as_ref().and_then(|c| c.tls_min_version.clone()))
        .unwrap_or_default();
    // server.go InitializeTLS: parse (and fail startup) before serving.
    let tls_policy = serving_tls::tls_policy(&tls_cipher_suites, &tls_min_version)?;
    tokio::spawn(async move {
        let _keep_auth_stop = _auth_stop_tx;
        let app = server::build_server_router(
            server_state,
            metrics_clone,
            kubelet_config_clone,
            server::ServerRouterOptions {
                enable_debugging_handlers,
                enable_system_log_handler,
                enable_system_log_query,
                enable_profiling_handler,
                enable_contention_profiling,
                enable_debug_flags_handler,
                checkpoints_dir,
                logs_root: std::path::PathBuf::from(server_logs::NODE_LOG_DIR),
            },
        );
        // server.go:312-314 `InstallAuthFilter`: wraps every route registered
        // above (and /statusz).
        let app = server_auth::install_auth_filter(app, Some(auth));
        // server.go:1176 `ServeHTTP`: request metrics outside the auth filter.
        let app = server::install_metrics_filter(
            app,
            server::MetricsBuckets::new_server(server::server_bucket_options(
                enable_debugging_handlers,
            )),
            true,
        );

        // Serve the kubelet API port over HTTPS (#1644): a vanilla api-server
        // proxies logs/exec/attach/metrics to `https://<nodeIP>:10250` and will
        // not talk plain HTTP to a kubelet.
        let addr: std::net::SocketAddr = metrics_addr.parse().expect("valid metrics addr");
        let tls_files = match (&tls_cert_file, &tls_private_key_file) {
            (Some(c), Some(k)) => Some((c.as_str(), k.as_str())),
            (None, None) => None,
            _ => panic!("--tls-cert-file and --tls-private-key-file must be set together"),
        };
        let tls = serving_tls::kubelet_serving_tls_with_policy(
            &tls_node_name,
            client_ca_file.as_deref(),
            tls_files,
            Some(&tls_policy),
        )
        .expect("build kubelet serving TLS config");
        axum_server::bind_rustls(addr, tls.clone())
            .acceptor(serving_tls::PeerCertAcceptor::new(tls))
            .serve(app.into_make_service())
            .await
            .unwrap();
    });

    // `go k.ListenAndServePodResources(ctx)` (`cmd/kubelet/app/server.go:1273`,
    // `Kubelet.ListenAndServePodResources`, `kubelet.go:3206`). The pods come
    // from the kubelet's pod manager; the device, CPU, memory and DRA
    // providers (upstream: the container manager) are the empty ones until
    // that manager is ported. As upstream (`os.Exit(1)`), failing to create the
    // listener or to serve exits the kubelet.
    {
        use kubernetes_rs_kubelet::podresources::{
            EmptyProvider, KubeletPodsProvider, PodResourcesMetrics, PodResourcesOptions,
            PodResourcesProviders,
        };
        let options = PodResourcesOptions::from_feature_gates();
        let pod_resources_metrics = Arc::new(PodResourcesMetrics::new());
        if let Err(e) = pod_resources_metrics.register(&metrics.registry, options.get) {
            warn!("Failed to register the PodResources endpoint metrics: {e}");
        }
        let empty = Arc::new(EmptyProvider);
        let providers = PodResourcesProviders {
            pods: Arc::new(KubeletPodsProvider {
                pod_manager: kubelet.pod_cache.clone(),
                node_name: kubelet.node_name.clone(),
                pod_states: kubelet.pod_states.clone(),
            }),
            devices: empty.clone(),
            cpus: empty.clone(),
            memory: empty.clone(),
            dynamic_resources: empty,
        };
        let socket = kubernetes_rs_kubelet::podresources::pod_resources_socket_path(
            &runtime_config.root_dir,
        );
        tokio::spawn(async move {
            if let Err(e) = kubernetes_rs_kubelet::podresources::listen_and_serve_pod_resources(
                &socket,
                providers,
                options,
                pod_resources_metrics,
                std::future::pending::<()>(),
            )
            .await
            {
                tracing::error!("Failed to serve the podresources API: {e}");
                std::process::exit(1);
            }
        });
    }

    kubelet.run().await?;

    Ok(())
}

#[cfg(test)]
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
