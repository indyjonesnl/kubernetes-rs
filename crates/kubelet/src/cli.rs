//! The `kubelet` command line: flag definitions, flag-to-config translation and
//! startup. Lives in the library (not `main.rs`) so the code is compiled once,
//! here, and the bin stays trivial. Public (but hidden) only so
//! `tests/it/cli_flags.rs` can exercise the flags.

use crate::{
    config, credentialprovider_plugin, eviction, image_gc, kubelet, node_ip, pluginmanager, server,
    server_auth, server_logs, serving_tls, volume_plugins,
};

use anyhow::{Context, Result};
use clap::builder::TypedValueParser;
use clap::Parser;
use config::{KubeletConfiguration, RuntimeConfig};
use eviction::{
    build_thresholds, parse_duration, parse_eviction_flag, EvictionManager, EvictionSignal,
};
use kubelet::Kubelet;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use kubernetes_rs_validation_base::sloppy::parse_ip_sloppy;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};

/// `pluginwatcherapi.DevicePlugin`.
const DEVICE_PLUGIN: &str = "DevicePlugin";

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
/// - `--eviction-minimum-reclaim` — comma-separated `<signal>=<value>`. A met
///   threshold stays met until the signal is this far above it. Default empty.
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
pub struct Args {
    /// Comma-separated `Gate=bool` pairs, e.g. `StorageCapacityScoring=true`
    /// (upstream `--feature-gates`, component-base featuregate `Set`).
    #[arg(long, default_value = "")]
    pub feature_gates: String,

    /// Etcd endpoints (comma-separated)
    #[arg(long, default_value = "http://localhost:2379")]
    pub etcd_servers: String,

    /// File or directory of `CredentialProviderConfig` files for image
    /// credential provider plugins (upstream `--image-credential-provider-config`).
    #[arg(long, default_value = "")]
    pub image_credential_provider_config: String,

    /// Directory the credential provider plugin binaries live in (upstream
    /// `--image-credential-provider-bin-dir`).
    #[arg(long, default_value = "")]
    pub image_credential_provider_bin_dir: String,

    /// Path to kubelet configuration file
    #[arg(long, value_name = "FILE")]
    pub config: Option<String>,

    /// Directory of `*.conf` drop-ins merged over `--config` in lexical order
    /// (upstream `--config-dir`).
    #[arg(long, value_name = "DIR")]
    pub config_dir: Option<String>,

    /// The endpoint of the container runtime service (upstream
    /// `--container-runtime-endpoint`). Overrides `containerRuntimeEndpoint` in
    /// `--config` and `CONTAINER_RUNTIME_ENDPOINT`.
    #[arg(long)]
    pub container_runtime_endpoint: Option<String>,

    /// Prevent the kubelet from starting on a host using cgroup v1 (upstream
    /// `--fail-cgroupv1`, default true). Overrides `failCgroupV1` in `--config`.
    #[arg(long = "fail-cgroupv1", value_name = "BOOL", num_args = 0..=1,
          default_missing_value = "true", require_equals = true,
          action = clap::ArgAction::Set)]
    pub fail_cgroupv1: Option<bool>,

    /// Register the node with the apiserver (upstream `--register-node`,
    /// default true). An explicit flag overrides `registerNode` in `--config`.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub register_node: Option<bool>,

    /// Unique identifier for the node in a machine database, set as
    /// `spec.providerID` at registration (upstream `--provider-id`). Overrides
    /// `providerID` in `--config`.
    #[arg(long)]
    pub provider_id: Option<String>,

    /// The CIDR to use for pod IP addresses, only used in standalone mode; in
    /// a cluster it comes from the Node (upstream `--pod-cidr`). Overrides
    /// `podCIDR` in `--config`.
    #[arg(long)]
    pub pod_cidr: Option<String>,

    /// Fail to start if swap is enabled (upstream `--fail-swap-on`,
    /// cmd/kubelet/app/options/options.go; default true via
    /// SetDefaults_KubeletConfiguration). An explicit `--fail-swap-on` overrides `failSwapOn` in `--config`.
    #[arg(long, value_name = "BOOL", action = clap::ArgAction::Set)]
    pub fail_swap_on: Option<bool>,

    /// Enable local ephemeral storage isolation (upstream
    /// `--local-storage-capacity-isolation`, default true). An explicit flag
    /// overrides `localStorageCapacityIsolation` in `--config`.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub local_storage_capacity_isolation: Option<bool>,

    /// Use `RuntimeDefault` as the default seccomp profile for all workloads
    /// (upstream `--seccomp-default`). Either this or `seccompDefault` in
    /// `--config` turns it on.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub seccomp_default: Option<bool>,

    /// Enforce CPU limits with the CFS quota (upstream `--cpu-cfs-quota`,
    /// default true). An explicit flag overrides `cpuCFSQuota` in `--config`.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, default_missing_value = "true",
          require_equals = true, action = clap::ArgAction::Set)]
    pub cpu_cfs_quota: Option<bool>,

    /// CFS quota period in nanoseconds (upstream `--cpu-cfs-quota-period`,
    /// default 100ms); other values need the `CustomCPUCFSQuotaPeriod` feature
    /// gate. Signed, so validation is what rejects a negative one.
    #[arg(long, value_parser = kubernetes_rs_common::go_duration::parse_go_duration, allow_hyphen_values = true)]
    pub cpu_cfs_quota_period: Option<i64>,

    /// Root directory for managing kubelet files (volume data, plugin state, etc.)
    #[arg(long, value_name = "DIR")]
    pub root_dir: Option<String>,

    /// Directory path for managing volume data
    #[arg(long, value_name = "DIR")]
    pub volume_dir: Option<String>,

    /// Directory where volume plugins are installed
    #[arg(long, value_name = "DIR")]
    pub volume_plugin_dir: Option<String>,

    /// Deprecated and rejected: upstream removed runonce mode
    /// (options.go:466, validation.go:153-155).
    /// pflag bool semantics: `--runonce` and `--runonce=false` both parse, and
    /// only an explicitly set flag overrides the config file
    /// (server.go kubeletConfigFlagPrecedence, fs.Visit).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub runonce: Option<bool>,

    /// Log level (trace, debug, info, warn, error)
    #[arg(long)]
    pub log_level: Option<String>,

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    #[command(flatten)]
    pub logging: kubernetes_rs_logging::LoggingArgs,

    #[command(flatten)]
    pub version: kubernetes_rs_logging::VersionArgs,

    /// Sync interval in seconds
    #[arg(long)]
    pub sync_interval: Option<u64>,

    /// The port for the kubelet to serve on (upstream `--port`, default 10250).
    #[arg(long, allow_negative_numbers = true)]
    pub port: Option<i32>,

    /// The IP address for the kubelet to serve on (upstream `--address`,
    /// default `0.0.0.0`; `::` listens on all families).
    #[arg(long)]
    pub address: Option<std::net::IpAddr>,

    /// The port of the localhost healthz endpoint, 0 to disable (upstream
    /// `--healthz-port`, default 10248).
    #[arg(long, allow_negative_numbers = true)]
    pub healthz_port: Option<i32>,

    /// The IP address for the healthz server to serve on (upstream
    /// `--healthz-bind-address`, default `127.0.0.1`).
    #[arg(long)]
    pub healthz_bind_address: Option<std::net::IpAddr>,

    /// IP address (or dual-stack pair "v4,v6") of the node (upstream
    /// `--node-ip`). Unspecified (`0.0.0.0`/`::`) selects the address family
    /// only. Parsed with `ParseNodeIPArgument` semantics.
    #[arg(long)]
    pub node_ip: Option<String>,

    /// If non-empty, use this string as the node's identification (Hostname
    /// address, `kubernetes.io/hostname` label) instead of the actual
    /// hostname (upstream `--hostname-override`, options.go:288). The node
    /// name is derived from the hostname (`RunKubelet`, server.go:1208-1211),
    /// so this also names the node; without it the OS hostname does.
    #[arg(long)]
    pub hostname_override: Option<String>,

    /// The provider for cloud services. Empty runs with no cloud provider;
    /// `external` runs with an external cloud provider (upstream
    /// `--cloud-provider`, options.go:295). Any other value is rejected, as
    /// built-in providers are removed (`NewMainKubelet`, kubelet.go:461-464).
    #[arg(long, default_value = "")]
    pub cloud_provider: String,

    /// Cluster DNS server IPs, comma-separated (default: none)
    #[arg(long)]
    pub cluster_dns: Option<String>,

    /// Resolver configuration file used as the basis for the container DNS
    /// resolution configuration (upstream `--resolv-conf`, default
    /// `/etc/resolv.conf`). Empty disables the host base: pods get a localhost
    /// nameserver.
    #[arg(long)]
    pub resolv_conf: Option<String>,

    /// Cluster domain suffix (default: none)
    #[arg(long)]
    pub cluster_domain: Option<String>,

    /// Container network to connect pods to
    #[arg(long, default_value = "kubernetes-rs-network")]
    pub network: String,

    /// Comma-separated list of unsafe sysctls (or `*`-suffixed patterns) to
    /// permit. Pods requesting an unsafe sysctl not in this list are rejected
    /// with reason SysctlForbidden. Mirrors upstream kubelet
    /// `--allowed-unsafe-sysctls`.
    #[arg(long, value_delimiter = ',')]
    pub allowed_unsafe_sysctls: Vec<String>,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    pub storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    pub data_dir: String,

    /// Fallback api-server URL for API mode (e.g. https://api-server:6443).
    /// When --kubeconfig is set, the kubelet reads/writes cluster state through
    /// the api-server (StorageBackend::Api) and prefers the kubeconfig's
    /// `cluster.server` endpoint (upstream behaviour); this flag is used only
    /// when the kubeconfig omits a server.
    #[arg(long, default_value = "https://api-server:6443")]
    pub api_server_url: String,

    /// Path to a kubeconfig for API mode (CA + server). Presence selects API
    /// mode (in-cluster kubelet); absent = storage mode (all-in-one / legacy).
    #[arg(long)]
    pub kubeconfig: Option<String>,

    /// Skip TLS verification for the api-server connection in API mode (the
    /// kubeconfig CA normally validates the self-signed cert).
    #[arg(long)]
    pub insecure_skip_tls_verify: bool,

    /// `--anonymous-auth` (options.go:381): enables anonymous requests to the
    /// kubelet server. Default true without `--config`, false with it.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub anonymous_auth: Option<bool>,

    /// `--authentication-token-webhook` (options.go:385): TokenReview-backed
    /// bearer token authentication.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub authentication_token_webhook: Option<bool>,

    /// `--authentication-token-webhook-cache-ttl` (options.go:387), default 2m.
    #[arg(long, value_parser = parse_go_duration_flag)]
    pub authentication_token_webhook_cache_ttl: Option<std::time::Duration>,

    /// `--kube-api-qps` (options.go:484): QPS to use while talking with the
    /// api-server; overrides `kubeAPIQPS` (default 50, 0 means client-go's 5).
    #[arg(long, allow_negative_numbers = true)]
    pub kube_api_qps: Option<i32>,

    /// `--kube-api-burst` (options.go:485): burst to use while talking with
    /// the api-server; overrides `kubeAPIBurst` (default 100).
    #[arg(long, allow_negative_numbers = true)]
    pub kube_api_burst: Option<i32>,

    /// `--kube-api-content-type` (options.go:483): content type of requests
    /// sent to the api-server; overrides `contentType` (default protobuf).
    #[arg(long)]
    pub kube_api_content_type: Option<String>,

    /// `--max-open-files` (options.go:481): files the kubelet process may
    /// open; overrides `maxOpenFiles` (default 1000000).
    #[arg(long, allow_negative_numbers = true)]
    pub max_open_files: Option<i64>,

    /// `--oom-score-adj` (options.go:431): `oom_score_adj` of the kubelet
    /// process; overrides `oomScoreAdj` (default -999).
    #[arg(long, allow_negative_numbers = true)]
    pub oom_score_adj: Option<i32>,

    /// `--event-qps` (options.go:424): QPS to limit event creations; overrides
    /// `eventRecordQPS` (default 50, 0 means client-go's 5).
    #[arg(long, allow_negative_numbers = true)]
    pub event_qps: Option<i32>,

    /// `--event-burst` (options.go:425): maximum size of a bursty event burst;
    /// overrides `eventBurst` (default 100).
    #[arg(long, allow_negative_numbers = true)]
    pub event_burst: Option<i32>,

    /// `--registry-qps` (options.go:422): limit registry pulls to this QPS, 0
    /// is unlimited; overrides `registryPullQPS`.
    #[arg(long, allow_negative_numbers = true)]
    pub registry_qps: Option<i32>,

    /// `--registry-burst` (options.go:423): size of a bursty pull, used when
    /// `--registry-qps` > 0; overrides `registryBurst`.
    #[arg(long, allow_negative_numbers = true)]
    pub registry_burst: Option<i32>,

    /// `--serialize-image-pulls` (options.go:486): pull images one at a time;
    /// overrides `serializeImagePulls`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub serialize_image_pulls: Option<bool>,

    /// `--lock-file` (options.go:304, alpha): a file the kubelet locks.
    #[arg(long, default_value = "")]
    pub lock_file: String,

    /// `--exit-on-lock-contention` (options.go:305): exit when another process
    /// opens the lock file.
    #[arg(long, value_name = "BOOL", num_args = 0..=1, require_equals = true,
        default_missing_value = "true", default_value_t = false, action = clap::ArgAction::Set)]
    pub exit_on_lock_contention: bool,

    /// `--enable-server` (options.go:362): run the kubelet server; overrides
    /// `enableServer`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub enable_server: Option<bool>,

    /// `--make-iptables-util-chains` (options.go:471): ensure the kubelet's
    /// iptables utility rules; overrides `makeIPTablesUtilChains`.
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub make_iptables_util_chains: Option<bool>,

    /// `--tls-cert-file`: serving certificate for the kubelet API port, with
    /// `--tls-private-key-file`. When both are unset a self-signed pair is
    /// generated (cmd/kubelet/app/server.go).
    #[arg(long)]
    pub tls_cert_file: Option<String>,

    /// `--tls-private-key-file`: key for `--tls-cert-file`.
    #[arg(long)]
    pub tls_private_key_file: Option<String>,

    /// `--tls-cipher-suites` (options.go:411): comma-separated TLS 1.2 cipher
    /// suite names for the kubelet server; overrides `tlsCipherSuites`.
    #[arg(long, value_delimiter = ',')]
    pub tls_cipher_suites: Option<Vec<String>>,

    /// `--tls-min-version` (options.go:417): `VersionTLS12` or `VersionTLS13`;
    /// overrides `tlsMinVersion`.
    #[arg(long)]
    pub tls_min_version: Option<String>,

    /// `--client-ca-file` (options.go:389): PEM bundle for x509 client
    /// certificate authentication.
    #[arg(long)]
    pub client_ca_file: Option<String>,

    /// `--authorization-mode` (options.go:394): `AlwaysAllow` or `Webhook`.
    #[arg(long)]
    pub authorization_mode: Option<String>,

    /// `--authorization-webhook-cache-authorized-ttl` (options.go:397), default 5m.
    #[arg(long, value_parser = parse_go_duration_flag)]
    pub authorization_webhook_cache_authorized_ttl: Option<std::time::Duration>,

    /// `--authorization-webhook-cache-unauthorized-ttl` (options.go:399), default 30s.
    #[arg(long, value_parser = parse_go_duration_flag)]
    pub authorization_webhook_cache_unauthorized_ttl: Option<std::time::Duration>,

    /// `--minimum-container-ttl-duration` (options.go:308, deprecated upstream),
    /// default 0: the minimum age of a finished container before container GC
    /// may remove it.
    #[arg(long, value_parser = parse_go_duration_flag)]
    pub minimum_container_ttl_duration: Option<std::time::Duration>,

    /// `--maximum-dead-containers-per-container` (options.go:310, deprecated
    /// upstream), default 1: old instances kept per (pod, container).
    #[arg(long, default_value_t = 1, allow_hyphen_values = true)]
    pub maximum_dead_containers_per_container: i32,

    /// `--maximum-dead-containers` (options.go:312, deprecated upstream),
    /// default -1: old container instances kept globally, negative disables.
    #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
    pub maximum_dead_containers: i32,

    /// Hard eviction thresholds, upstream `<signal><op><value>` syntax.
    /// Empty string disables eviction. See module docs for details.
    #[arg(long, default_value = None)]
    pub eviction_hard: Option<String>,

    /// Soft eviction thresholds. Same format as `--eviction-hard`.
    #[arg(long, default_value = None)]
    pub eviction_soft: Option<String>,

    /// Soft eviction grace periods, `<signal>=<duration>` comma-separated.
    #[arg(long, default_value = None)]
    pub eviction_soft_grace_period: Option<String>,

    /// Minimum reclaim per eviction pass (accepted for upstream parity but
    /// not yet used by the reclaim logic).
    #[arg(long, default_value = None)]
    pub eviction_minimum_reclaim: Option<String>,

    /// Duration the kubelet stays in a pressure state after recovery.
    /// Default `5m`, matching upstream.
    #[arg(long, default_value = None)]
    pub eviction_pressure_transition_period: Option<String>,

    /// Maximum grace period (seconds) when terminating pods for a soft
    /// eviction threshold (upstream `--eviction-max-pod-grace-period`,
    /// options.go:492). Default 0; negative values are passed through.
    #[arg(long, allow_hyphen_values = true)]
    pub eviction_max_pod_grace_period: Option<i32>,

    /// Integrate with the kernel memcg notification for memory eviction
    /// thresholds instead of only polling (upstream
    /// `--kernel-memcg-notification`, options.go:477).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    pub kernel_memcg_notification: Option<bool>,

    /// Directory of static pod manifests (upstream --pod-manifest-path /
    /// staticPodPath). Disabled when unset.
    #[arg(
        long,
        value_name = "DIR",
        // `--pod-manifest-path=` overrides the file's staticPodPath with none.
        value_parser = clap::builder::OsStringValueParser::new().map(std::path::PathBuf::from),
    )]
    pub pod_manifest_path: Option<std::path::PathBuf>,

    /// Comma-separated `key=value` label pairs to add to the node (upstream
    /// `--node-labels`, options.go:110,300-301). Applied at registration,
    /// overwriting the default labels.
    #[arg(long, value_delimiter = ',', value_name = "key=value")]
    pub node_labels: Vec<String>,

    #[command(flatten)]
    pub config_flags: crate::cli_config_flags::ConfigFlags,
}

/// Parse `<signal>=<duration>,...` into a map. Empty/None → empty map.
pub fn parse_soft_grace_periods(raw: Option<&str>) -> Result<HashMap<EvictionSignal, Duration>> {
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
pub fn build_eviction_manager(
    args: &Args,
    config_file: Option<&KubeletConfiguration>,
) -> Result<EvictionManager> {
    // Config-file `evictionPressureTransitionPeriod` (default 5m); the flag wins
    // (server.go kubeletConfigFlagPrecedence). See eviction.rs.
    let transition_period = eviction::resolve_transition_period(
        args.eviction_pressure_transition_period.as_deref(),
        config_file,
    )?;

    let enforce_node_allocatable = config_file.map_or_else(
        || vec!["pods".to_string()],
        KubeletConfiguration::effective_enforce_node_allocatable,
    );

    // Flag wins over the config file (kubeletConfigFlagPrecedence); unset is 0.
    let max_pod_grace = args
        .eviction_max_pod_grace_period
        .or_else(|| config_file.map(|c| c.effective_eviction_max_pod_grace_period()))
        .unwrap_or(0);

    // `kubeletConfigFlagPrecedence` (cmd/kubelet/app/server.go:405-431) re-parses
    // the flags over the config file, so a flag replaces that file map as a whole.
    // An empty `--eviction-hard` disables hard eviction.
    let hard = match (&args.eviction_hard, config_file) {
        (Some(flag), _) => Some(parse_eviction_flag(flag).context("parsing --eviction-hard")?),
        (None, Some(file)) => Some(
            eviction::parse_eviction_map(&file.effective_eviction_hard())
                .context("parsing evictionHard")?,
        ),
        (None, None) => None,
    };
    let soft = match &args.eviction_soft {
        Some(flag) => Some(parse_eviction_flag(flag).context("parsing --eviction-soft")?),
        None => config_file
            .and_then(|c| c.eviction_soft.as_ref())
            .map(eviction::parse_eviction_map)
            .transpose()
            .context("parsing evictionSoft")?,
    };
    let grace = match (&args.eviction_soft_grace_period, config_file) {
        (None, Some(file)) => file
            .eviction_soft_grace_period
            .as_ref()
            .map(eviction::parse_grace_period_map)
            .transpose()
            .context("parsing evictionSoftGracePeriod")?
            .unwrap_or_default(),
        (flag, _) => parse_soft_grace_periods(flag.as_deref())
            .context("parsing --eviction-soft-grace-period")?,
    };
    // `ParseThresholdConfig` parses whichever minimum reclaim wins.
    let minimum_reclaim = match &args.eviction_minimum_reclaim {
        Some(flag) => eviction::parse_map_string_string(flag)
            .and_then(|m| eviction::parse_minimum_reclaim(&m))
            .context("parsing --eviction-minimum-reclaim")?,
        None => config_file
            .and_then(|c| c.eviction_minimum_reclaim.as_ref())
            .map(eviction::parse_minimum_reclaim)
            .transpose()
            .context("parsing evictionMinimumReclaim")?
            .unwrap_or_default(),
    };

    // Neither a config file nor a threshold flag: upstream defaults.
    if hard.is_none() && soft.is_none() {
        info!(
            "Eviction: using upstream default thresholds (transition_period = {:?})",
            transition_period
        );
        let defaults = EvictionManager::new();
        return Ok(
            EvictionManager::with_config(defaults.thresholds, transition_period)
                .with_max_pod_grace_period(max_pod_grace)
                .with_minimum_reclaim(minimum_reclaim)
                .with_allocatable_thresholds(&enforce_node_allocatable),
        );
    }
    let hard = hard.unwrap_or_default();
    let soft = soft.unwrap_or_default();

    // `ParseThresholdConfig` (pkg/kubelet/eviction/helpers.go).
    if let Some(signal) = soft.keys().find(|s| !grace.contains_key(s)) {
        anyhow::bail!("grace period must be specified for the soft eviction threshold {signal:?}");
    }

    if hard.is_empty() && soft.is_empty() {
        info!(
            "Eviction: explicitly disabled by empty eviction thresholds \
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
        .with_max_pod_grace_period(max_pod_grace)
        .with_minimum_reclaim(minimum_reclaim)
        .with_allocatable_thresholds(&enforce_node_allocatable))
}

/// The pod DNS and sysctl settings.
#[derive(Debug, Clone, PartialEq)]
pub struct DnsSettings {
    /// `None`: neither source names one; `ClusterFirst` pods use the node DNS.
    pub cluster_dns: Option<String>,
    pub cluster_domain: String,
    pub resolv_conf: String,
    pub allowed_unsafe_sysctls: Vec<String>,
}

pub fn resolve_dns_settings(
    args: &Args,
    config_file: Option<&KubeletConfiguration>,
) -> DnsSettings {
    // A set flag replaces the file value (`kubeletConfigFlagPrecedence`,
    // cmd/kubelet/app/server.go:405-431).
    let cluster_dns = match &args.cluster_dns {
        Some(flag) => Some(flag.split(',').map(str::to_string).collect()),
        None => config_file
            .and_then(|c| c.cluster_dns.clone())
            .filter(|list| !list.is_empty()),
    };
    // `NewMainKubelet` (pkg/kubelet/kubelet.go:576-584).
    let cluster_dns = cluster_dns.map(|list: Vec<String>| {
        list.iter()
            .filter_map(|entry| {
                let ip = parse_ip_sloppy(entry.trim());
                if ip.is_none() {
                    info!("Invalid clusterDNS IP {entry:?}");
                }
                ip.map(|ip| ip.to_string())
            })
            .collect::<Vec<_>>()
            .join(",")
    });
    let file_string = |get: fn(&KubeletConfiguration) -> &Option<String>| {
        config_file.and_then(|c| get(c).clone())
    };
    DnsSettings {
        cluster_dns,
        cluster_domain: args
            .cluster_domain
            .clone()
            .or_else(|| file_string(|c| &c.cluster_domain))
            .unwrap_or_default(),
        resolv_conf: args
            .resolv_conf
            .clone()
            .or_else(|| file_string(|c| &c.resolv_conf))
            .unwrap_or_else(|| "/etc/resolv.conf".to_string()),
        allowed_unsafe_sysctls: if args.allowed_unsafe_sysctls.is_empty() {
            config_file
                .and_then(|c| c.allowed_unsafe_sysctls.clone())
                .unwrap_or_default()
        } else {
            args.allowed_unsafe_sysctls.clone()
        },
    }
}

/// A Go `time.Duration` flag value (`fs.DurationVar`).
pub fn parse_go_duration_flag(s: &str) -> Result<std::time::Duration, String> {
    let nanos = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    u64::try_from(nanos)
        .map(std::time::Duration::from_nanos)
        .map_err(|_| format!("negative duration {s}"))
}

/// Apply `--feature-gates` process-wide. Port of `featureGate.Set`
/// (staging/src/k8s.io/component-base/featuregate/feature_gate.go:340-359).
pub fn apply_feature_gates(args: &Args) -> Result<()> {
    kubernetes_rs_common::feature_gates::set_from_str(&args.feature_gates)
        .map_err(|e| anyhow::anyhow!("invalid --feature-gates: {e}"))?;
    Ok(())
}

/// Apply the config file's `featureGates` process-wide, then validate.
/// Port of cmd/kubelet/app/server.go: `kubeletConfigFlagPrecedence`
/// (:405-431) keeps flag gates over file gates, and
/// `DefaultMutableFeatureGate.SetFromMap(kc.FeatureGates)` (:204, :615) runs
/// before `ValidateKubeletServer`, which depends on the gates.
pub fn load_config_file(args: &Args, path: &str) -> Result<KubeletConfiguration> {
    apply_flag_precedence(args, KubeletConfiguration::parse_file(path)?, path)
}

/// The configuration `--config` and `--config-dir` describe (server.go:211-233),
/// with the flags over it; `None` when neither is given and no
/// [`ConfigFlags`](crate::cli_config_flags::ConfigFlags) flag is set.
pub fn load_configuration(args: &Args) -> Result<Option<KubeletConfiguration>> {
    let file = args.config.as_deref().filter(|p| !p.is_empty());
    let Some(dir) = args.config_dir.as_deref().filter(|d| !d.is_empty()) else {
        return match file {
            Some(path) => load_config_file(args, path).map(Some),
            // Without a file the flags go over the flag defaults.
            None if !args.config_flags.is_empty() => apply_flag_precedence(
                args,
                KubeletConfiguration::flag_defaults(),
                "the command line",
            )
            .map(Some),
            None => Ok(None),
        };
    };
    let config = KubeletConfiguration::parse_with_drop_ins(file.map(std::path::Path::new), dir)?;
    apply_flag_precedence(args, config, dir).map(Some)
}

/// `kubeletConfigFlagPrecedence` (server.go:405-431) over a decoded
/// configuration, then its validation. `source` names it in errors.
fn apply_flag_precedence(
    args: &Args,
    mut config: KubeletConfiguration,
    source: &str,
) -> Result<KubeletConfiguration> {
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
        .map_err(|e| anyhow::anyhow!("invalid featureGates in {source}: {e}"))?;
    // options.go: --runonce overrides the file's runOnce before validation.
    // server.go kubeletConfigFlagPrecedence: only an explicitly set flag wins.
    if let Some(v) = args.runonce {
        config.run_once = v;
    }
    apply_image_pull_flags(args, &mut config);
    apply_server_flags(args, &mut config);
    apply_healthz_flags(args, &mut config);
    apply_process_limit_flags(args, &mut config);
    apply_cpu_cfs_flags(args, &mut config);
    args.config_flags.apply(&mut config);
    config.validate()?;
    Ok(config)
}

/// `--cpu-cfs-quota` and `--cpu-cfs-quota-period` (options.go:468-469).
fn apply_cpu_cfs_flags(args: &Args, config: &mut KubeletConfiguration) {
    if let Some(v) = args.cpu_cfs_quota {
        config.cpu_cfs_quota = Some(v);
    }
    if let Some(v) = args.cpu_cfs_quota_period {
        config.cpu_cfs_quota_period = Some(v);
    }
}

/// The CFS settings the runtime gets, flags over the config file.
pub fn cpu_cfs(
    args: &Args,
    config: Option<&KubeletConfiguration>,
) -> crate::cri_runtime::translate::CpuCfs {
    let mut merged = config.cloned().unwrap_or_default();
    apply_cpu_cfs_flags(args, &mut merged);
    merged.effective_cpu_cfs()
}

/// The server half of `kubeletConfigFlagPrecedence` (server.go:408-431).
fn apply_server_flags(args: &Args, config: &mut KubeletConfiguration) {
    if let Some(v) = args.port {
        config.port = Some(v);
    }
    if let Some(v) = args.address {
        config.address = Some(v.to_string());
    }
    if let Some(v) = args.enable_server {
        config.enable_server = Some(v);
    }
    if let Some(v) = args.make_iptables_util_chains {
        config.make_iptables_util_chains = Some(v);
    }
    if let Some(v) = &args.tls_cert_file {
        config.tls_cert_file = Some(v.clone());
    }
    if let Some(v) = &args.tls_private_key_file {
        config.tls_private_key_file = Some(v.clone());
    }
}

/// Whether the kubelet server runs (server.go:1267): the flag over the config
/// file over the v1beta1 default of true (defaults.go:74-76).
pub fn server_enabled(args: &Args, config: Option<&KubeletConfiguration>) -> bool {
    args.enable_server
        .or(config.and_then(|c| c.enable_server))
        .unwrap_or(true)
}

/// Whether the kubelet installs its iptables utility rules: the flag over the
/// config file over the v1beta1 default of true (defaults.go:245-247).
pub fn make_iptables_util_chains(args: &Args, config: Option<&KubeletConfiguration>) -> bool {
    args.make_iptables_util_chains
        .or(config.and_then(|c| c.make_iptables_util_chains))
        .unwrap_or(true)
}

/// Where static pod manifests are read from: `--pod-manifest-path` over
/// `staticPodPath` (options.go:324, server.go:405-431). Empty disables them.
pub fn static_pod_path(
    args: &Args,
    config: Option<&KubeletConfiguration>,
) -> Option<std::path::PathBuf> {
    args.pod_manifest_path
        .clone()
        .or_else(|| config?.static_pod_path.as_deref().map(Into::into))
        .filter(|p| !p.as_os_str().is_empty())
}

/// The durations `NewMainKubelet` cannot start with. A file's zero is
/// defaulted on load, so a zero here is a flag's.
pub fn check_start_durations(config: Option<&KubeletConfiguration>) -> anyhow::Result<()> {
    let Some(config) = config else {
        return Ok(());
    };
    // kubelet.go:457-459.
    if let Some(ns) = config.sync_frequency.filter(|ns| *ns <= 0) {
        anyhow::bail!("invalid sync frequency {ns}");
    }
    // kubelet.go:408: `NewRemoteRuntimeService` validates the connection under
    // `context.WithTimeout(runtimeRequestTimeout)` (cri-client
    // remote_runtime.go:90-132), which has expired already.
    if config.runtime_request_timeout.is_some_and(|ns| ns <= 0) {
        anyhow::bail!("validate service connection: context deadline exceeded");
    }
    Ok(())
}

/// `NewSourceFile` hands `fileCheckFrequency` to `time.NewTicker`
/// (`config/file.go:93`), which panics on a non-positive interval. A file's
/// zero is defaulted on load, and without a static pod path there is no file source at all
/// (`kubelet.go:382-385`).
pub fn check_file_check_frequency(
    static_pod_path: Option<&std::path::Path>,
    config: Option<&KubeletConfiguration>,
) -> anyhow::Result<()> {
    let non_positive = config
        .and_then(|c| c.file_check_frequency)
        .is_some_and(|nanos| nanos <= 0);
    if non_positive && static_pod_path.is_some() {
        anyhow::bail!("non-positive interval for NewTicker: fileCheckFrequency");
    }
    Ok(())
}

/// The configured serving certificate and key, the flags over the config file;
/// `None` when neither is set, where a self-signed pair is used
/// (`InitializeTLS`, server.go:1100-1131).
pub fn serving_cert_files(
    args: &Args,
    config: Option<&KubeletConfiguration>,
) -> anyhow::Result<Option<(String, String)>> {
    let mut merged = config.cloned().unwrap_or_default();
    apply_server_flags(args, &mut merged);
    let set = |v: Option<String>| v.filter(|p| !p.is_empty());
    match (set(merged.tls_cert_file), set(merged.tls_private_key_file)) {
        (Some(cert), Some(key)) => Ok(Some((cert, key))),
        (None, None) => Ok(None),
        _ => anyhow::bail!("tlsCertFile and tlsPrivateKeyFile must be set together"),
    }
}

/// Where the kubelet server listens: the flags over the config file over the
/// v1beta1 defaults (defaults.go:86-91). A `--port` of 0 is invalid
/// (validation.go:132-134), a file's is the default.
pub fn server_listen_address(
    args: &Args,
    config: Option<&KubeletConfiguration>,
) -> anyhow::Result<std::net::SocketAddr> {
    let port = match args.port {
        Some(flag) => u16::try_from(flag)
            .ok()
            .filter(|p| *p != 0)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "invalid configuration: port (--port) {flag} must be between 1 and 65535, inclusive"
                )
            })?,
        None => config
            .and_then(|c| c.port)
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p != 0)
            .unwrap_or(10250),
    };
    let address = match args.address {
        Some(flag) => flag,
        None => match config.and_then(|c| c.address.as_deref()) {
            None | Some("") => std::net::Ipv4Addr::UNSPECIFIED.into(),
            Some(file) => file.parse().map_err(|_| {
                anyhow::anyhow!(
                    "invalid configuration: address (--address) {file:?} is not an IP address"
                )
            })?,
        },
    };
    Ok(std::net::SocketAddr::new(address, port))
}

/// The healthz half of `kubeletConfigFlagPrecedence` (server.go:408-431).
fn apply_healthz_flags(args: &Args, config: &mut KubeletConfiguration) {
    if let Some(v) = args.healthz_port {
        config.healthz_port = Some(v);
    }
    if let Some(v) = args.healthz_bind_address {
        config.healthz_bind_address = Some(v.to_string());
    }
}

fn apply_process_limit_flags(args: &Args, config: &mut KubeletConfiguration) {
    if let Some(v) = args.max_open_files {
        config.max_open_files = Some(v);
    }
    if let Some(v) = args.oom_score_adj {
        config.oom_score_adj = Some(v);
    }
}

/// `(oomScoreAdj, maxOpenFiles)` of the kubelet process: the flags over the
/// config file over the v1beta1 defaults (defaults.go:131-133, 214-216; a
/// file's `maxOpenFiles: 0` is the default, a flag's 0 is not).
pub fn process_limits(args: &Args, config: Option<&KubeletConfiguration>) -> (i32, i64) {
    let oom_score_adj = args
        .oom_score_adj
        .or(config.and_then(|c| c.oom_score_adj))
        .unwrap_or(-999);
    let max_open_files = args
        .max_open_files
        .or(config.and_then(|c| c.max_open_files).filter(|n| *n != 0))
        .unwrap_or(1_000_000);
    (oom_score_adj, max_open_files)
}

/// `ApplyOOMScoreAdj(0, ..)` (server.go:896-899) and `rlimit.SetNumFiles`
/// (server.go:1251-1254). Neither failure stops the kubelet.
fn apply_process_limits(oom_score_adj: i32, max_open_files: i64) {
    use kubernetes_rs_common::process::{apply_oom_score_adj_at, set_num_files};

    if let Err(e) = apply_oom_score_adj_at(std::path::Path::new("/proc"), oom_score_adj) {
        info!("Failed to ApplyOOMScoreAdj: {e}");
    }
    if let Err(e) = set_num_files(max_open_files as u64) {
        tracing::error!("Failed to set rlimit on max file handles: {e}");
    }
}

/// Where the localhost healthz server listens: the flags over the config file
/// over the v1beta1 defaults (defaults.go:125-130). `None` when the port is 0
/// (server.go:905).
pub fn healthz_listen_address(
    args: &Args,
    config: Option<&KubeletConfiguration>,
) -> Option<(String, u16)> {
    let mut merged = config.cloned().unwrap_or_default();
    apply_healthz_flags(args, &mut merged);
    let port = u16::try_from(merged.healthz_port.unwrap_or(10248)).ok()?;
    let address = merged
        .healthz_bind_address
        .filter(|a| !a.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    (port != 0).then_some((address, port))
}

/// The image-pull half of `kubeletConfigFlagPrecedence` (server.go:408-431):
/// an explicitly set flag overwrites the config file's field.
fn apply_image_pull_flags(args: &Args, config: &mut KubeletConfiguration) {
    if let Some(v) = args.registry_qps {
        config.registry_pull_qps = Some(v);
    }
    if let Some(v) = args.registry_burst {
        config.registry_burst = Some(v);
    }
    if let Some(v) = args.serialize_image_pulls {
        config.serialize_image_pulls = Some(v);
    }
}

/// The configuration the image manager is built from. A config file has the
/// flags applied already ([`load_config_file`]); without one they go on the
/// defaults, validated like the file's fields.
pub fn image_pull_config(
    args: &Args,
    config_file: Option<&KubeletConfiguration>,
) -> Result<KubeletConfiguration> {
    if let Some(config) = config_file {
        return Ok(config.clone());
    }
    let mut config = KubeletConfiguration::default();
    apply_image_pull_flags(args, &mut config);
    config.validate()?;
    Ok(config)
}

/// kubelet.go:1783: the query-aware /logs/ handler needs both the (process)
/// gate and `enableSystemLogQuery`.
pub fn system_log_query_enabled(config_file: Option<&KubeletConfiguration>) -> bool {
    config::node_log_query_gate_enabled()
        && config_file.is_some_and(|c| c.system_log_query_enabled())
}

/// The binary's entry point: builds the multi-thread runtime and drives
/// [`run_cli`] to completion — what `#[tokio::main]` expands to, but done HERE.
///
/// This must be a plain (non-async) function in the library. A coroutine (async
/// body) is code-generated in every crate that instantiates it, so a bin doing
/// `#[tokio::main] async fn main() { cli::run_cli().await }` re-codegens the whole
/// `run_cli` future even though the function lives in the library.
pub fn main_blocking() -> Result<()> {
    runtime()?.block_on(run_cli())
}

/// The runtime [`main_blocking`] drives. Workers get 8 MiB, as in the
/// all-in-one binary: the sync and CRI call chains are deep in a debug build
/// (#5781) and Linux commits stack pages lazily. Rust-specific: goroutine
/// stacks grow.
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(8 * 1024 * 1024)
        .build()
}

/// The flags `AddKubeletConfigFlags` registers and marks deprecated
/// (cmd/kubelet/app/options/options.go:324-362, release-1.35): every one of
/// them but `provider-id` and `fail-cgroupv1`.
const CONFIG_FILE_FLAGS: &str = "address allowed-unsafe-sysctls anonymous-auth \
    authentication-token-webhook authentication-token-webhook-cache-ttl authorization-mode \
    authorization-webhook-cache-authorized-ttl authorization-webhook-cache-unauthorized-ttl \
    cgroup-driver cgroup-root cgroups-per-qos client-ca-file cluster-dns cluster-domain \
    container-log-max-files container-log-max-size container-runtime-endpoint \
    contention-profiling cpu-cfs-quota cpu-cfs-quota-period cpu-manager-policy \
    cpu-manager-policy-options cpu-manager-reconcile-period enable-controller-attach-detach \
    enable-debugging-handlers enable-server enforce-node-allocatable event-burst event-qps \
    eviction-hard eviction-max-pod-grace-period eviction-minimum-reclaim \
    eviction-pressure-transition-period eviction-soft eviction-soft-grace-period fail-swap-on \
    feature-gates file-check-frequency hairpin-mode healthz-bind-address healthz-port \
    http-check-frequency image-gc-high-threshold image-gc-low-threshold image-service-endpoint \
    kernel-memcg-notification kube-api-burst kube-api-content-type kube-api-qps kube-reserved \
    kube-reserved-cgroup kubelet-cgroups local-storage-capacity-isolation \
    make-iptables-util-chains manifest-url manifest-url-header max-open-files max-pods \
    memory-manager-policy minimum-image-ttl-duration node-status-max-images \
    node-status-update-frequency oom-score-adj pod-cidr pod-manifest-path pod-max-pids \
    pods-per-core port protect-kernel-defaults qos-reserved read-only-port register-node \
    register-with-taints registry-burst registry-qps reserved-cpus reserved-memory resolv-conf \
    rotate-certificates rotate-server-certificates runonce runtime-request-timeout \
    serialize-image-pulls streaming-connection-idle-timeout sync-frequency system-cgroups \
    system-reserved system-reserved-cgroup tls-cert-file tls-cipher-suites tls-min-version \
    tls-private-key-file topology-manager-policy topology-manager-policy-options \
    topology-manager-scope volume-plugin-dir volume-stats-agg-period";

/// pflag's message for a use of the deprecated flag `name` (spf13/pflag
/// flag.go, `FlagSet.set`), or `None` when upstream does not deprecate it.
fn deprecation_message(name: &str) -> Option<&'static str> {
    match name {
        // options.go:308-313, the KubeletFlags half.
        "minimum-container-ttl-duration"
        | "maximum-dead-containers-per-container"
        | "maximum-dead-containers" => Some(
            "Use --eviction-hard or --eviction-soft instead. Will be removed in a future version.",
        ),
        // options.go:314-317. The parser does not accept these two yet (#5707).
        "experimental-mounter-path" => {
            Some("will be removed in 1.25 or later. in favor of using CSI.")
        }
        "experimental-allocatable-ignore-eviction" => Some("will be removed in 1.25 or later."),
        _ => CONFIG_FILE_FLAGS
            .split_whitespace()
            .any(|flag| flag == name)
            .then_some(
                "This parameter should be set via the config file specified by the Kubelet's \
                 --config flag. See \
                 https://kubernetes.io/docs/tasks/administer-cluster/kubelet-config-file/ \
                 for more information.",
            ),
    }
}

/// The warnings pflag prints while parsing `args`: one per use of a
/// deprecated flag, in command line order. `args` are already normalized
/// (`command_line::args_os`) and accepted by the parser.
pub fn flag_deprecation_warnings(args: &[std::ffi::OsString]) -> Vec<String> {
    args.iter()
        .skip(1)
        .filter_map(|arg| arg.to_str())
        .take_while(|arg| *arg != "--")
        .filter_map(|arg| {
            let flag = arg.strip_prefix("--")?;
            let name = flag.split_once('=').map_or(flag, |(name, _)| name);
            deprecation_message(name)
                .map(|message| format!("Flag --{name} has been deprecated, {message}"))
        })
        .collect()
}

/// The kubelet command line, run to completion (see [`main_blocking`]).
pub async fn run_cli() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let argv = kubernetes_rs_common::command_line::args_os(&cmd);
    let matches = cmd.clone().get_matches_from(argv.clone());
    for warning in flag_deprecation_warnings(&argv) {
        eprintln!("{warning}");
    }
    let args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.version.print_and_exit_if_requested();
    apply_feature_gates(&args)?;
    // cmd/kubelet/app/server.go:270-275: once the feature gates are applied,
    // the flagz reader exists only when ComponentFlagz is enabled.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
    ) {
        server::set_flagz_reader(kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches));
    }

    // Load the configuration file and drop-ins, if specified
    let config_file = if let Some(config) = load_configuration(&args)? {
        Some(config)
    } else {
        // options.go registers --runonce into KubeletConfiguration.RunOnce and
        // ValidateKubeletConfiguration (validation.go:153-155) rejects it, with
        // or without a config file: run the same validation on the flag-built
        // default config rather than an early exit.
        if args.runonce.is_some()
            || args.healthz_port.is_some()
            || args.max_open_files.is_some()
            || args.oom_score_adj.is_some()
            || args.cpu_cfs_quota_period.is_some()
        {
            let mut flags = KubeletConfiguration {
                run_once: args.runonce.unwrap_or_default(),
                ..Default::default()
            };
            apply_healthz_flags(&args, &mut flags);
            apply_process_limit_flags(&args, &mut flags);
            apply_cpu_cfs_flags(&args, &mut flags);
            flags.validate()?;
        }
        None
    };

    // server.go:629-645: the lock is taken before any client is built.
    let lock_contention = crate::lock_file::obtain(&args.lock_file, args.exit_on_lock_contention)?;

    // nodeStatusUpdateFrequency from the config file (None => upstream default 10s).
    let kernel_memcg_notification = args
        .kernel_memcg_notification
        .or_else(|| {
            config_file
                .as_ref()
                .and_then(|c| c.kernel_memcg_notification)
        })
        .unwrap_or(false);
    let node_status_update_frequency = config_file
        .as_ref()
        .map(|c| c.effective_node_status_update_frequency());
    let node_lease_duration_seconds = config_file
        .as_ref()
        .map_or(40, |c| c.effective_node_lease_duration_seconds());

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

    let (accept_content_types, content_type) = config::client_content_types(
        args.kube_api_content_type.as_deref(),
        config_file.as_ref().and_then(|c| c.content_type.as_deref()),
    );

    // fileCheckFrequency from the config file (None => upstream default 20s).
    let file_check_frequency = config_file
        .as_ref()
        .map(|c| c.effective_file_check_frequency());
    // httpCheckFrequency / staticPodURL / staticPodURLHeader (kubelet.go:366-391).
    let http_check_frequency = config_file
        .as_ref()
        .map(|c| c.effective_http_check_frequency());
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
    let runtime_request_timeout = config_file
        .as_ref()
        .map(|c| c.effective_runtime_request_timeout());

    // memorySwap.swapBehavior from the config file (empty => NoSwap).
    let memory_swap_behavior = config_file
        .as_ref()
        .map(|c| c.memory_swap.swap_behavior.clone())
        .unwrap_or_default();

    let memory_throttling_factor = config_file
        .as_ref()
        .map_or(crate::config::DEFAULT_MEMORY_THROTTLING_FACTOR, |c| {
            c.effective_memory_throttling_factor()
        });

    let node_status_max_images = config_file
        .as_ref()
        .map_or(50, |c| c.effective_node_status_max_images());

    // serializeImagePulls / maxParallelImagePulls (puller selection of
    // NewImageManager, image_manager.go:90-95).
    let image_pull_config = image_pull_config(&args, config_file.as_ref())?;
    let serialize_image_pulls = image_pull_config.effective_serialize_image_pulls();
    let max_parallel_image_pulls = image_pull_config.max_parallel_image_pulls;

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
    let volume_stats_agg_period = config_file
        .as_ref()
        .map(|c| c.effective_volume_stats_agg_period());

    // crashLoopBackOff.maxContainerRestartPeriod (None => 300s default).
    let crash_loop_backoff_max = config_file
        .as_ref()
        .and_then(|c| c.effective_max_container_restart_period_gated());

    // `containerRuntimeEndpoint`: set before the first CRI connection.
    if let Some(endpoint) = config::resolve_container_runtime_endpoint(
        args.container_runtime_endpoint.as_deref(),
        config_file.as_ref(),
    )? {
        kubernetes_rs_cri::stream::set_runtime_endpoint(endpoint);
    }
    let register_node = config::resolve_register_node(args.register_node, config_file.as_ref());
    let provider_id =
        config::resolve_provider_id(args.provider_id.as_deref(), config_file.as_ref());
    let pod_cidr = config::resolve_pod_cidr(args.pod_cidr.as_deref(), config_file.as_ref());

    // `failCgroupV1` (validation_linux.go:35-38), on the merged flag and file.
    config::check_fail_cgroup_v1(
        config::resolve_fail_cgroup_v1(args.fail_cgroupv1, config_file.as_ref()),
        crate::swap_util::is_cgroup2_unified_mode(),
    )?;

    // `failSwapOn` (NewContainerManager, container_manager_linux.go:210-224).
    // Default true as upstream (v1beta1/defaults.go SetDefaults_KubeletConfiguration);
    // deployments on swap hosts pass `--fail-swap-on=false` / `failSwapOn: false`.
    // A command-line flag overrides the config file, as upstream
    // (kubeletConfigFlagPrecedence, cmd/kubelet/app/server.go).
    let fail_swap_on = config::resolve_fail_swap_on(args.fail_swap_on, config_file.as_ref());
    let swap_on = crate::swap_util::is_swap_on()
        .map_err(|e| anyhow::anyhow!("failed to determine if swap is on: {e}"))?;
    crate::swap_util::check_fail_swap_on(fail_swap_on, swap_on).map_err(|e| anyhow::anyhow!(e))?;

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
    let credential_provider_config = if !args.image_credential_provider_config.is_empty()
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
        Some((args.image_credential_provider_bin_dir.clone(), cfg, hash))
    } else {
        None
    };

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

    let server_address = server_listen_address(&args, config_file.as_ref())?;
    let enable_server = server_enabled(&args, config_file.as_ref());
    let util_chains = make_iptables_util_chains(&args, config_file.as_ref());
    let pod_manifest_path = static_pod_path(&args, config_file.as_ref());
    check_start_durations(config_file.as_ref())?;
    check_file_check_frequency(pod_manifest_path.as_deref(), config_file.as_ref())?;
    let tls_files = serving_cert_files(&args, config_file.as_ref())?;
    let healthz_address = healthz_listen_address(&args, config_file.as_ref());
    let (oom_score_adj, max_open_files) = process_limits(&args, config_file.as_ref());
    let cpu_cfs_settings = cpu_cfs(&args, config_file.as_ref());
    let dns_settings = resolve_dns_settings(&args, config_file.as_ref());
    let logging_args = args.logging.clone();
    let runtime_config = RuntimeConfig::build(
        args.root_dir,
        args.volume_dir,
        args.volume_plugin_dir,
        args.sync_interval,
        Some(server_address.port()),
        args.log_level,
        config_file.clone(),
        node_name,
        etcd_endpoints,
    )?;

    let _log_flush = kubernetes_rs_logging::init_from_flags(
        "kubelet",
        &runtime_config.log_level,
        &logging_args,
    )?;
    kubernetes_rs_common::dump::install_panic_hook("kubelet");
    apply_process_limits(oom_score_adj, max_open_files);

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

        let mut cfg = KubeConfig::load_from_file_resolved(kubeconfig)?;
        if args.insecure_skip_tls_verify {
            cfg.override_insecure_skip_tls_verify()?;
        }
        let ca_pem = cfg.get_ca_cert_pem()?;
        let insecure =
            args.insecure_skip_tls_verify || cfg.should_skip_tls_verify().unwrap_or(false);
        // Client cert/key for mTLS auth (#1578).
        let (client_cert, client_key) = cfg.static_client_cert_pem()?;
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
            client_cert.is_some() || cfg.client_cert_files().is_some(),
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
            // `tokenFile` and `exec` users.
            .with_kubeconfig_credentials(&cfg)?
            // `rest.SetKubernetesDefaults`: the component's default User-Agent.
            .with_default_user_agent(
                kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
            )
            // `kubeClientConfigOverrides` (server.go:1179-1184): all three
            // clients are built from the one config.
            .with_content_config(&accept_content_types, &content_type))
        };
        let client = Arc::new(make_client()?.with_client_go_rate_limit(
            f64::from(limits.kube_api_qps),
            f64::from(limits.kube_api_burst),
        ));
        let event_client = Arc::new(make_client()?.with_client_go_rate_limit(
            f64::from(limits.event_record_qps),
            f64::from(limits.event_burst),
        ));
        // The minimum of the lease duration and the status update frequency
        // (cmd/kubelet/app/server.go:705-709).
        let lease_timeout = std::time::Duration::from_secs(node_lease_duration_seconds as u64);
        // A zero or negative frequency is not above the lease duration, so
        // upstream keeps it, and `http.Client` then has no timeout: zero here.
        let non_positive = config_file
            .as_ref()
            .is_some_and(|c| c.node_status_update_frequency.is_some_and(|ns| ns <= 0));
        let heartbeat_timeout = if non_positive {
            std::time::Duration::ZERO
        } else {
            node_status_update_frequency
                .filter(|d| !d.is_zero())
                .unwrap_or(std::time::Duration::from_secs(10))
                .min(lease_timeout)
        };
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

    // Upstream has no default and looks nothing up: an empty `clusterDNS`
    // leaves `ClusterFirst` pods on the node DNS with a `MissingClusterDNS`
    // event (pkg/kubelet/network/dns/dns.go).
    let cluster_dns = dns_settings.cluster_dns.clone().unwrap_or_default();

    // Initialize metrics
    kubernetes_rs_common::component_metrics::register();
    kubernetes_rs_common::component_metrics::add_feature_metrics();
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
        sync_frequency: Some(config::seconds_to_nanos(runtime_config.sync_frequency)),
        port: Some(i32::from(server_address.port())),
        address: Some(server_address.ip().to_string()),
        log_level: Some(runtime_config.log_level.clone()),
        cluster_service_cidr: None, // Not exposed in config endpoint
        ..Default::default()
    };
    let kubelet_config = Arc::new(kubelet_config);
    let kubelet_config_clone = kubelet_config.clone();

    // Start metrics and config server
    info!("Starting kubelet API server on {server_address} (metrics + configz)");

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
        crate::reservation::parse_resource_list(reserved)
            .map_err(|e| anyhow::anyhow!("invalid node reservation: {e}"))?;
    }
    let root_dir = runtime_config.root_dir.to_string_lossy().to_string();
    let kubelet = Arc::new(
        Kubelet::new_with_eviction(
            runtime_config.node_name.clone(),
            storage.clone(),
            runtime_config.sync_frequency,
            runtime_config.volume_dir.to_string_lossy().to_string(),
            cluster_dns,
            dns_settings.cluster_domain.clone(),
            args.network,
            runtime_config.kubernetes_service_host.clone(),
            runtime_config.root_dir.clone(),
            eviction_manager,
            runtime_config.port,
            dns_settings.allowed_unsafe_sysctls.clone(),
            node_ips,
            external_cloud_provider,
            // Standalone kubelet: tokens come from the api-server's
            // TokenRequest; this signer is only the storage-direct fallback.
            crate::kubelet::service_account_token_manager(&Default::default())?,
        )
        .await?
        .with_image_pull_manager(&image_pull_config)
        .await?
        .with_hostname(&hostname)
        .with_resolv_conf(&dns_settings.resolv_conf)
        .with_seccomp_default(config::resolve_seccomp_default(
            args.seccomp_default,
            config_file.as_ref(),
        ))
        .with_single_process_oom_kill(config_file.as_ref().and_then(|c| c.single_process_oom_kill))
        .with_cpu_cfs(cpu_cfs_settings)
        .with_pod_logs_dir(config_file.as_ref().and_then(|c| c.pod_logs_dir.as_deref()))?
        .with_container_logs_dir(
            kubernetes_rs_kubelet_runtime::legacy_logs::DEFAULT_CONTAINER_LOGS_DIR,
        )?
        .with_pod_manifest_path(pod_manifest_path)
        .with_event_storage(event_storage.clone())
        .with_heartbeat_storage(heartbeat_storage.clone())
        .with_node_status_update_frequency(node_status_update_frequency)
        .with_node_lease_duration_seconds(node_lease_duration_seconds)
        .with_kernel_memcg_notification(kernel_memcg_notification)
        .with_file_check_frequency(file_check_frequency)
        .with_http_check_frequency(http_check_frequency)
        .with_static_pod_url(static_pod_url.as_deref(), &static_pod_url_header)?
        .with_node_status_report_frequency(node_status_report_frequency)
        .with_runtime_request_timeout(runtime_request_timeout)
        .with_memory_swap_behavior(&memory_swap_behavior)
        .with_memory_qos(
            memory_throttling_factor,
            config_file
                .as_ref()
                .and_then(|c| c.system_reserved.as_ref()),
            config_file.as_ref().and_then(|c| c.kube_reserved.as_ref()),
        )
        .with_crash_loop_backoff_max(crash_loop_backoff_max)
        .with_image_pulls(serialize_image_pulls, max_parallel_image_pulls)
        .with_image_gc_policy(image_gc_policy)
        // `kubecontainer.GCPolicy{MinAge, MaxPerPodContainer, MaxContainers}`
        // (server.go:1306-1310).
        .with_container_gc_policy(crate::cri_runtime::runtime::ContainerGcPolicy {
            min_age: args.minimum_container_ttl_duration.unwrap_or_default(),
            max_per_pod_container: i64::from(args.maximum_dead_containers_per_container),
            max_containers: i64::from(args.maximum_dead_containers),
        })
        .with_container_log_config(container_log_config)
        .with_node_reserved(
            config_file.as_ref().and_then(|c| c.system_reserved.clone()),
            config_file.as_ref().and_then(|c| c.kube_reserved.clone()),
        )
        .with_volume_stats_agg_period(volume_stats_agg_period)
        .with_node_status_max_images(node_status_max_images)
        .with_local_storage_capacity_isolation(config::resolve_local_storage_capacity_isolation(
            args.local_storage_capacity_isolation,
            config_file.as_ref(),
        ))
        .with_shutdown_grace_periods(
            config_file
                .as_ref()
                .and_then(|c| c.effective_shutdown_grace_period()),
            config_file
                .as_ref()
                .and_then(|c| c.effective_shutdown_grace_period_critical_pods()),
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
        .with_register_with_taints(register_with_taints)
        .with_register_node(register_node)
        .with_provider_id(provider_id),
    );

    // `NewMainKubelet` (kubelet.go:884-886): the configured pod CIDR reaches
    // the runtime at start; a failure is only logged.
    if let Some(cidr) = &pod_cidr {
        if let (_, Err(e)) = kubelet.update_pod_cidr(cidr).await {
            tracing::error!("Pod CIDR update failed: {e}");
        }
    }

    // `kuberuntime_manager.go:309-313`: the providers are registered with the
    // kubelet's service account getter and token manager, before any pod syncs.
    if let Some((bin_dir, cfg, hash)) = credential_provider_config {
        credentialprovider_plugin::register_validated_providers(
            &bin_dir,
            &cfg,
            kubelet.runtime.credential_provider_service_accounts(),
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

    // Swap is on and allowed: warn when tmpfs cannot keep memory-backed
    // volumes out of it (container_manager_linux.go:226-232).
    if swap_on
        && !crate::swap_util::is_tmpfs_noswap_option_supported(
            &crate::volume_plugins::empty_dir::RealMounter,
            &root_dir,
        )
    {
        kubelet.record_memory_backed_volumes_on_disk().await;
    }

    kubelet.register_pod_certificate_metrics(&plugin_metrics.registry);
    kubelet.register_admission_metrics(&plugin_metrics.registry);

    // `Kubelet::run` starts it.
    let device_manager = kubelet.create_device_manager()?;
    let pod_resources_devices = device_manager.clone();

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
                kubernetes_rs_logging::flush_and_exit(kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT, 1);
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
            // `GetPluginRegistrationHandlers` (`kubelet.go:1763`).
            plugin_manager.add_handler(DEVICE_PLUGIN, device_manager.server().get_plugin_handler());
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
    // kubelet.go `Run`: `initNetworkUtil`.
    if util_chains {
        crate::network_util::init_network_util().await;
    }
    // server.go:905-914: the plain-HTTP healthz server, apart from the API port.
    if let Some((address, port)) = healthz_address {
        tokio::spawn(crate::healthz::serve(address, port));
    }
    // server.go:1267.
    if enable_server {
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
            let tls = serving_tls::kubelet_serving_tls_with_policy(
                &tls_node_name,
                client_ca_file.as_deref(),
                tls_files.as_ref().map(|(c, k)| (c.as_str(), k.as_str())),
                Some(&tls_policy),
            )
            .expect("build kubelet serving TLS config");
            axum_server::bind_rustls(server_address, tls.clone())
                .acceptor(serving_tls::PeerCertAcceptor::new(tls))
                .serve(app.into_make_service())
                .await
                .unwrap();
        });
    }

    // `go k.ListenAndServePodResources(ctx)` (`cmd/kubelet/app/server.go:1273`,
    // `Kubelet.ListenAndServePodResources`, `kubelet.go:3206`). The pods come
    // from the kubelet's pod manager and the devices from the device manager;
    // the CPU, memory and DRA providers (upstream: the container manager) are
    // the empty ones until those managers are ported. As upstream (`os.Exit(1)`), failing to create the
    // listener or to serve exits the kubelet.
    {
        use crate::podresources::{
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
            devices: pod_resources_devices,
            cpus: empty.clone(),
            memory: empty.clone(),
            dynamic_resources: empty,
        };
        let socket = crate::podresources::pod_resources_socket_path(&runtime_config.root_dir);
        tokio::spawn(async move {
            if let Err(e) = crate::podresources::listen_and_serve_pod_resources(
                &socket,
                providers,
                options,
                pod_resources_metrics,
                std::future::pending::<()>(),
            )
            .await
            {
                tracing::error!("Failed to serve the podresources API: {e}");
                kubernetes_rs_logging::flush_and_exit(kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT, 1);
            }
        });
    }

    let Some(contention) = lock_contention else {
        kubelet.run().await?;
        return Ok(());
    };
    tokio::select! {
        run = kubelet.run() => run?,
        // `<-done` (server.go:919-926): another kubelet wants the lock. Exit
        // rather than return, so no background task delays the handover.
        _ = contention => {
            kubernetes_rs_logging::flush_and_exit(kubernetes_rs_logging::EXIT_FLUSH_TIMEOUT, 0)
        }
    }

    Ok(())
}
