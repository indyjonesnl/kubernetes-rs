// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::{Context, Result};
use clap::Parser;
use kubernetes_rs_kube_proxy::KubeProxyConfig;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::sync::Arc;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-kube-proxy")]
#[command(about = "kubernetes-rs Kube-proxy - Network proxy for service load balancing")]
struct Args {
    /// Comma-separated `Gate=bool` pairs, e.g. `StorageCapacityScoring=true`
    /// (upstream `--feature-gates`, component-base featuregate `Set`).
    #[arg(long, default_value = "")]
    feature_gates: String,

    /// Path to a KubeProxyConfiguration file (options.go `--config`). When set
    /// it replaces the per-field flags it covers (options.go:215-231).
    #[arg(long)]
    config: Option<String>,

    /// Write the default configuration values, with the flags applied, to this
    /// file and exit (options.go `--write-config-to`).
    #[arg(long)]
    write_config_to: Option<String>,

    /// The `--config` file as loaded and defaulted.
    #[arg(skip)]
    loaded_config: Option<Box<kubernetes_rs_kube_proxy::config::KubeProxyConfiguration>>,

    /// Overrides kube-proxy's idea of what its node's primary IP is; no socket
    /// is bound to it (options.go `--bind-address`). Ignored when `--config`
    /// is set.
    #[arg(long, default_value = "", value_parser = parse_ip_flag)]
    bind_address: String,

    /// How often configuration from the apiserver is refreshed, default 15m
    /// (options.go `--config-sync-period`). The Services and EndpointSlices
    /// are listed every `--sync-interval`, well within it.
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    config_sync_period: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// The previous minor version for which to show hidden metrics
    /// (options.go `--show-hidden-metrics-for-version`).
    #[arg(long, default_value = "")]
    show_hidden_metrics_for_version: String,

    /// Deprecated: use `--healthz-bind-address`. 0 disables.
    #[arg(long)]
    healthz_port: Option<u16>,

    /// Deprecated: use `--metrics-bind-address`. 0 disables.
    #[arg(long)]
    metrics_port: Option<u16>,

    /// IPVS mode flags (options.go:147-154). The IPVS proxier is not ported
    /// (#4455); they are part of the configuration all the same.
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    ipvs_sync_period: Option<kubernetes_rs_kube_proxy::config::Duration>,
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    ipvs_min_sync_period: Option<kubernetes_rs_kube_proxy::config::Duration>,
    #[arg(long, default_value = "")]
    ipvs_scheduler: String,
    #[arg(long, value_delimiter = ',')]
    ipvs_exclude_cidrs: Vec<String>,
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false",
        value_parser = clap::value_parser!(bool),
    )]
    ipvs_strict_arp: bool,
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    ipvs_tcp_timeout: Option<kubernetes_rs_kube_proxy::config::Duration>,
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    ipvs_tcpfin_timeout: Option<kubernetes_rs_kube_proxy::config::Duration>,
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    ipvs_udp_timeout: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// Hostname override (options.go `--hostname-override`); trimmed and
    /// lower-cased, wins over the config file (processHostnameOverrideFlag).
    #[arg(long, default_value = "")]
    hostname_override: String,

    /// Node name. Not needed with `--cleanup` (`platformCleanup` runs before
    /// any node lookup, options.go:367-370) or `--write-config-to`.
    #[arg(
        long,
        default_value = "",
        required_unless_present_any = ["cleanup", "write_config_to"],
    )]
    node_name: String,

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

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    #[command(flatten)]
    logging: kubernetes_rs_logging::LoggingArgs,

    #[command(flatten)]
    version: kubernetes_rs_logging::VersionArgs,

    /// Sync interval in seconds
    #[arg(long, default_value = "1")]
    sync_interval: u64,

    /// How often iptables rules are re-synchronized (options.go:145
    /// `--iptables-sync-period`; default 30s). Ignored when `--config` is set.
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    iptables_sync_period: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// Minimum period between iptables rule resyncs; 0 resyncs on every change
    /// (options.go:146 `--iptables-min-sync-period`; default 1s). Ignored when
    /// `--config` is set.
    #[arg(long, value_parser = parse_duration_flag, allow_hyphen_values = true)]
    iptables_min_sync_period: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// `iptables.minSyncPeriod` from `--config`, in nanoseconds
    /// (`time.Duration` precision, so sub-millisecond values survive).
    #[arg(skip)]
    min_sync_period_ns: Option<u64>,

    /// `iptables.syncPeriod` from `--config`, in nanoseconds.
    #[arg(skip)]
    sync_period_ns: Option<u64>,

    /// The CIDR range(s) of the pods in the cluster (options.go
    /// `--cluster-cidr`; comma-separated for dual stack): with
    /// `--detect-local-mode=ClusterCIDR`, traffic from these sources is local.
    /// Ignored when `--config` is set.
    #[arg(long, default_value = "")]
    cluster_cidr: String,

    /// API server URL for API mode (e.g. https://localhost:6443). kube-proxy
    /// runs host-network, so this is the host-published api-server port, not the
    /// `api-server` compose DNS name.
    /// Also accepted as `--master` (upstream options.go:111: "The address of
    /// the Kubernetes API server (overrides any value in kubeconfig)"). Unset
    /// by default so a kubeconfig's own server is used (`createClient`,
    /// server.go:404-426).
    #[arg(long, alias = "master")]
    api_server_url: Option<String>,

    /// QPS to use while talking with kubernetes apiserver (upstream
    /// `--kube-api-qps`, options.go:114; default 5 from `defaults.go:129-131`).
    /// Replaced by `clientConnection.qps` when `--config` is set.
    #[arg(long, default_value_t = 5.0)]
    kube_api_qps: f32,

    /// Burst to use while talking with kubernetes apiserver (upstream
    /// `--kube-api-burst`, options.go:113; default 10 from `defaults.go:132-134`).
    /// Replaced by `clientConnection.burst` when `--config` is set.
    #[arg(long, default_value_t = 10)]
    kube_api_burst: i32,

    /// Content type of requests sent to apiserver (upstream
    /// `--kube-api-content-type`, options.go:112; protobuf by
    /// component-base `defaults.go:66-68`). Replaced by
    /// `clientConnection.contentType` when `--config` is set.
    #[arg(long, default_value = kubernetes_rs_client::content::PROTOBUF)]
    kube_api_content_type: String,

    /// `clientConnection.acceptContentTypes`; only `--config` sets it.
    #[arg(skip)]
    kube_api_accept_content_types: String,

    /// Path to a kubeconfig for API mode (CA + server). When set, kube-proxy
    /// reads Services/EndpointSlices from the api-server via
    /// ApiStorage instead of storage (in-cluster compose service). When unset,
    /// the storage backend is used (all-in-one / legacy path).
    #[arg(long)]
    kubeconfig: Option<String>,

    /// Skip TLS verification for the api-server connection in API mode (the
    /// kubeconfig CA normally validates the self-signed cert).
    #[arg(long)]
    insecure_skip_tls_verify: bool,

    /// Also run the node-network agent: write this node's CNI conflist from its
    /// `spec.podCIDR`, install host-gw routes to the other nodes' pod CIDRs, and
    /// keep cluster traffic out of the masquerade path. Requires the
    /// controller-manager to run with `--allocate-node-cidrs`.
    /// Upstream analogue: kindnetd.
    #[arg(long)]
    configure_node_network: bool,

    /// Path of the CNI conflist to write when `--configure-node-network` is set.
    /// Must be in the conf dir the container runtime watches.
    #[arg(long, default_value = "/etc/cni/net.d/10-kubernetes-rs.conflist")]
    cni_conf_path: String,

    /// Cluster-wide pod CIDR (the controller-manager's `--cluster-cidr`). Used as
    /// a no-masquerade CIDR so cross-node pod traffic keeps its source IP.
    #[arg(long, default_value = "10.244.0.0/16")]
    pod_cidr: String,

    /// IP address (and port) for the metrics/status server to serve on
    /// (upstream `--metrics-bind-address`; empty = `127.0.0.1:10249`, a bare IP
    /// gets port 10249).
    #[arg(long, default_value = "")]
    metrics_bind_address: String,

    /// Health listener address (options.go:118; defaults.go:47-50).
    #[arg(long, default_value = "0.0.0.0:10256")]
    healthz_bind_address: String,

    /// CIDRs of node addresses NodePort services listen on (options.go
    /// `--nodeport-addresses`); empty means all local addresses.
    #[arg(long, value_delimiter = ',')]
    nodeport_addresses: Vec<String>,

    /// Create the route_localnet-based rules that make NodePorts reachable on
    /// 127.0.0.0/8 (`--iptables-localhost-nodeports`, options.go; default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    iptables_localhost_nodeports: bool,

    /// Fwmark bit used for SNAT of masqueraded traffic, must be within [0, 31]
    /// (options.go `--iptables-masquerade-bit`).
    #[arg(long, default_value_t = 14)]
    iptables_masquerade_bit: i32,
    /// Which proxy mode to use (options.go `--proxy-mode`): blank or
    /// `iptables`; `ipvs`/`nftables` validate but have no proxier yet (#4455).
    #[arg(long, default_value = "")]
    proxy_mode: String,
    /// Perform the initialization that needs full root privileges, then exit
    /// (options.go:129 `--init-only`).
    #[arg(long)]
    init_only: bool,

    /// Mode to use to detect local traffic (options.go `--detect-local-mode`):
    /// ClusterCIDR, NodeCIDR, BridgeInterface, InterfaceNamePrefix or empty.
    #[arg(long, default_value = "")]
    detect_local_mode: String,

    /// Bridge interface name for `--detect-local-mode=BridgeInterface`.
    #[arg(long, default_value = "")]
    pod_bridge_interface: String,

    /// Interface name prefix for `--detect-local-mode=InterfaceNamePrefix`.
    #[arg(long, default_value = "")]
    pod_interface_name_prefix: String,

    /// The oom-score-adj value for the kube-proxy process, in [-1000, 1000]
    /// (options.go:157; default -999). Ignored when `--config` is specified.
    #[arg(long)]
    oom_score_adj: Option<i32>,

    /// Maximum number of NAT connections to track per CPU core (options.go:158;
    /// default 32768; 0 leaves the limit as-is and ignores `--conntrack-min`).
    #[arg(long)]
    conntrack_max_per_core: Option<i32>,

    /// Minimum number of conntrack entries to allocate (options.go:160;
    /// default 131072).
    #[arg(long)]
    conntrack_min: Option<i32>,

    /// Idle timeout for established TCP connections (options.go:163;
    /// default 24h; 0 leaves it as-is).
    #[arg(long, value_parser = parse_duration_flag)]
    conntrack_tcp_timeout_established: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// Idle timeout for TCP connections in CLOSE_WAIT (options.go:165;
    /// default 1h; 0 leaves it as-is).
    #[arg(long, value_parser = parse_duration_flag)]
    conntrack_tcp_timeout_close_wait: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// Set `nf_conntrack_tcp_be_liberal` to 1 (options.go:168).
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value = "false",
        value_parser = clap::value_parser!(bool),
    )]
    conntrack_tcp_be_liberal: bool,

    /// Idle timeout for UNREPLIED UDP connections (options.go:169; 0 = as-is).
    #[arg(long, value_parser = parse_duration_flag)]
    conntrack_udp_timeout: Option<kubernetes_rs_kube_proxy::config::Duration>,

    /// Idle timeout for ASSURED UDP connections (options.go:170; 0 = as-is).
    #[arg(long, value_parser = parse_duration_flag)]
    conntrack_udp_timeout_stream: Option<kubernetes_rs_kube_proxy::config::Duration>,
    /// SNAT all traffic sent via Service cluster IPs (options.go:134
    /// `--masquerade-all`). May be required with some CNI plugins.
    #[arg(long)]
    masquerade_all: bool,

    /// Exit after a diagnostic listener bind failure (options.go:120).
    #[arg(long)]
    bind_address_hard_fail: bool,

    /// Install `/debug/pprof/` and `/debug/flags/v` on the metrics server
    /// (options.go `--profiling`). Ignored when `--config` is specified
    /// (the config file wins).
    #[arg(long)]
    profiling: bool,

    /// If true, clean up the iptables rules and exit (options.go:104
    /// `--cleanup`; `CleanupAndExit`).
    #[arg(long)]
    cleanup: bool,
}

fn parse_duration_flag(s: &str) -> Result<kubernetes_rs_kube_proxy::config::Duration, String> {
    kubernetes_rs_common::go_duration::parse_go_duration(s)
        .map(kubernetes_rs_kube_proxy::config::Duration)
}

/// `utilflag.IPVar` (pkg/util/flag/flags.go): empty or an IP address.
fn parse_ip_flag(s: &str) -> Result<String, String> {
    if s.is_empty() || kubernetes_rs_kube_proxy::service_map::parse_ip_sloppy(s).is_some() {
        Ok(s.to_string())
    } else {
        Err(format!("{s:?} is not a valid IP address"))
    }
}

/// `addressFromDeprecatedFlags` (options.go `Complete`, only without
/// `--config` and `--write-config-to`): 0 disables the server, otherwise the
/// port, by default the server's own (`NewOptions`), completes an address that
/// has none.
fn apply_deprecated_port_flags(args: &mut Args) {
    use kubernetes_rs_kube_proxy::serve_metrics::{
        append_port_if_needed, PROXY_HEALTHZ_PORT, PROXY_STATUS_PORT,
    };
    match args.healthz_port.unwrap_or(PROXY_HEALTHZ_PORT) {
        0 => args.healthz_bind_address.clear(),
        port => args.healthz_bind_address = append_port_if_needed(&args.healthz_bind_address, port),
    }
    // A zero metrics port is applied in `kube_proxy_config`, where an empty
    // address still stands for the default.
    let port = args.metrics_port.unwrap_or(PROXY_STATUS_PORT);
    if port != 0 && !args.metrics_bind_address.is_empty() {
        args.metrics_bind_address = append_port_if_needed(&args.metrics_bind_address, port);
    }
}

/// The configuration the flags describe: the defaults (`NewOptions`) with each
/// flag bound over them, then `processV1Alpha1Flags` and
/// `processHostnameOverrideFlag`.
fn config_from_flags(
    args: &Args,
) -> Result<kubernetes_rs_kube_proxy::config::KubeProxyConfiguration> {
    use kubernetes_rs_kube_proxy::config as kpc;
    let mut c = kpc::KubeProxyConfiguration::default();
    kpc::set_defaults(&mut c);
    for gate in args
        .feature_gates
        .split(',')
        .filter(|g| !g.trim().is_empty())
    {
        let (name, value) = gate
            .split_once('=')
            .with_context(|| format!("invalid --feature-gates: missing bool value for {gate}"))?;
        let value = value
            .trim()
            .parse()
            .with_context(|| format!("invalid --feature-gates: invalid value of {name}"))?;
        c.feature_gates.insert(name.trim().to_string(), value);
    }
    c.logging = args.logging.to_config();
    c.client_connection.kubeconfig = args.kubeconfig.clone().unwrap_or_default();
    c.client_connection.qps = args.kube_api_qps;
    c.client_connection.burst = args.kube_api_burst;
    c.client_connection.content_type = args.kube_api_content_type.clone();
    if !args.bind_address.is_empty() {
        c.bind_address = args.bind_address.clone();
    }
    c.healthz_bind_address = args.healthz_bind_address.clone();
    if !args.metrics_bind_address.is_empty() {
        c.metrics_bind_address = args.metrics_bind_address.clone();
    }
    c.bind_address_hard_fail = args.bind_address_hard_fail;
    c.enable_profiling = args.profiling;
    c.show_hidden_metrics_for_version = args.show_hidden_metrics_for_version.clone();
    c.mode = args.proxy_mode.clone();
    c.iptables.masquerade_bit = Some(args.iptables_masquerade_bit);
    c.iptables.localhost_node_ports = Some(args.iptables_localhost_nodeports);
    c.iptables.masquerade_all = args.masquerade_all;
    c.nftables.masquerade_all = args.masquerade_all;
    let set = |to: &mut kpc::Duration, from: Option<kpc::Duration>| {
        if let Some(v) = from {
            *to = v;
        }
    };
    // The internal configuration has one pair of sync periods: the iptables
    // defaults, overridden by the selected mode's flags
    // (`processV1Alpha1Flags`), and stored in the selected mode's section
    // (conversion.go:40-58).
    let ipvs = c.mode == kpc::PROXY_MODE_IPVS;
    let (flag_sync, flag_min_sync) = if ipvs {
        (args.ipvs_sync_period, args.ipvs_min_sync_period)
    } else {
        (args.iptables_sync_period, args.iptables_min_sync_period)
    };
    let sync_period = flag_sync.unwrap_or(c.iptables.sync_period);
    let min_sync_period = flag_min_sync.unwrap_or(c.iptables.min_sync_period);
    if ipvs {
        (c.ipvs.sync_period, c.ipvs.min_sync_period) = (sync_period, min_sync_period);
    } else if c.mode == kpc::PROXY_MODE_NFTABLES {
        (c.nftables.sync_period, c.nftables.min_sync_period) = (sync_period, min_sync_period);
    } else {
        (c.iptables.sync_period, c.iptables.min_sync_period) = (sync_period, min_sync_period);
    }
    set(&mut c.ipvs.tcp_timeout, args.ipvs_tcp_timeout);
    set(&mut c.ipvs.tcp_fin_timeout, args.ipvs_tcpfin_timeout);
    set(&mut c.ipvs.udp_timeout, args.ipvs_udp_timeout);
    set(&mut c.config_sync_period, args.config_sync_period);
    c.ipvs.scheduler = args.ipvs_scheduler.clone();
    c.ipvs.exclude_cidrs = args.ipvs_exclude_cidrs.clone();
    c.ipvs.strict_arp = args.ipvs_strict_arp;
    c.detect_local_mode = args.detect_local_mode.clone();
    c.detect_local.bridge_interface = args.pod_bridge_interface.clone();
    c.detect_local.interface_name_prefix = args.pod_interface_name_prefix.clone();
    c.cluster_cidr = args.cluster_cidr.clone();
    c.node_port_addresses = args.nodeport_addresses.clone();
    (c.oom_score_adj, c.conntrack) = linux_platform_config(args);
    kpc::process_hostname_override(&mut c, &args.hostname_override)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(c)
}

/// `Options.Validate` over a resolved configuration.
fn validate_config(c: &kubernetes_rs_kube_proxy::config::KubeProxyConfiguration) -> Result<()> {
    use kubernetes_rs_kube_proxy::config as kpc;
    let errs: Vec<String> = kpc::validate(&kpc::convert_to_internal(c), cfg!(windows))
        .iter()
        .map(|e| format!("{}: {}", e.field, e.detail))
        .collect();
    if !errs.is_empty() {
        anyhow::bail!("invalid configuration: {}", errs.join("; "));
    }
    Ok(())
}

/// The process-level settings `ProxyServer` applies at startup: `Linux.OOMScoreAdj`
/// and `Linux.Conntrack`. Flags layer over the `SetDefaults_KubeProxyConfiguration`
/// defaults (options.go registers each flag with the defaulted value).
fn linux_platform_config(
    args: &Args,
) -> (
    Option<i32>,
    kubernetes_rs_kube_proxy::config::KubeProxyConntrackConfiguration,
) {
    use kubernetes_rs_kube_proxy::config as kpc;
    let mut d = kpc::KubeProxyConfiguration::default();
    kpc::set_defaults(&mut d);
    let mut ct = d.conntrack;
    if let Some(v) = args.conntrack_max_per_core {
        ct.max_per_core = Some(v);
    }
    if let Some(v) = args.conntrack_min {
        ct.min = Some(v);
    }
    if let Some(v) = args.conntrack_tcp_timeout_established {
        ct.tcp_established_timeout = Some(v);
    }
    if let Some(v) = args.conntrack_tcp_timeout_close_wait {
        ct.tcp_close_wait_timeout = Some(v);
    }
    ct.tcp_be_liberal = args.conntrack_tcp_be_liberal;
    if let Some(v) = args.conntrack_udp_timeout {
        ct.udp_timeout = v;
    }
    if let Some(v) = args.conntrack_udp_timeout_stream {
        ct.udp_stream_timeout = v;
    }
    (args.oom_score_adj.or(d.oom_score_adj), ct)
}

/// Defaults of `iptables.syncPeriod` / `minSyncPeriod` (v1alpha1
/// defaults.go), in nanoseconds.
const DEFAULT_SYNC_PERIOD_NS: i64 = 30_000_000_000;
const DEFAULT_MIN_SYNC_PERIOD_NS: i64 = 1_000_000_000;

/// The sync-period half of `processV1Alpha1Flags` (options.go:333-339), used
/// without `--config`, with the checks `Options.Validate` applies to the result
/// (validation.go:62-70).
fn apply_iptables_period_flags(args: &mut Args) -> Result<()> {
    // options.go:334,337: in IPVS mode the iptables flags do not apply.
    if args.proxy_mode == "ipvs" {
        return Ok(());
    }
    let sync = args.iptables_sync_period.map(|d| d.0);
    let min = args.iptables_min_sync_period.map(|d| d.0);
    let effective_sync = sync.unwrap_or(DEFAULT_SYNC_PERIOD_NS);
    let effective_min = min.unwrap_or(DEFAULT_MIN_SYNC_PERIOD_NS);
    if effective_sync <= 0 {
        anyhow::bail!("invalid --iptables-sync-period: must be greater than 0");
    }
    if effective_min < 0 {
        anyhow::bail!("invalid --iptables-min-sync-period: must be greater than or equal to 0");
    }
    if effective_min > effective_sync {
        anyhow::bail!(
            "invalid --iptables-sync-period: must be greater than or equal to --iptables-min-sync-period"
        );
    }
    args.sync_period_ns = sync.map(|v| v as u64);
    args.min_sync_period_ns = min.map(|v| v as u64);
    Ok(())
}

/// `copyLogsFromFlags` (options.go:257-288): a logging flag given on the
/// command line wins over the config file; `--vmodule` items go before the
/// file's.
fn copy_logs_from_flags(
    matches: &clap::ArgMatches,
    args: &kubernetes_rs_logging::LoggingArgs,
    to: &mut kubernetes_rs_kube_proxy::config::LoggingConfiguration,
) {
    let changed =
        |id: &str| matches.value_source(id) == Some(clap::parser::ValueSource::CommandLine);
    let from = args.to_config();
    if changed("logging_format") {
        to.format = from.format;
    }
    if changed("log_flush_frequency") {
        to.flush_frequency = from.flush_frequency;
    }
    if changed("v") {
        to.verbosity = from.verbosity;
    }
    if changed("vmodule") {
        let file = std::mem::replace(&mut to.vmodule, from.vmodule);
        to.vmodule.extend(file);
    }
    if changed("log_text_split_stream") {
        to.options.text.split_stream = from.options.text.split_stream;
    }
    if changed("log_text_info_buffer_size") {
        to.options.text.info_buffer_size = from.options.text.info_buffer_size;
    }
    if changed("log_json_split_stream") {
        to.options.json.split_stream = from.options.json.split_stream;
    }
    if changed("log_json_info_buffer_size") {
        to.options.json.info_buffer_size = from.options.json.info_buffer_size;
    }
}

/// `Options.Complete` (options.go:205-241) for `--config`: load the file,
/// apply `--hostname-override`, validate the fully resolved config
/// (`Options.Validate`) and let it replace the flag values it covers.
fn apply_config_file(args: &mut Args, matches: &clap::ArgMatches) -> Result<()> {
    use kubernetes_rs_kube_proxy::config as kpc;
    let Some(path) = args.config.clone() else {
        return Ok(());
    };
    let mut cfg = kpc::load_config_from_file(std::path::Path::new(&path))
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    kpc::process_hostname_override(&mut cfg, &args.hostname_override)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    copy_logs_from_flags(matches, &args.logging, &mut cfg.logging);
    let internal = kpc::convert_to_internal(&cfg);
    args.min_sync_period_ns = Some(internal.min_sync_period.0.max(0) as u64);
    args.sync_period_ns = Some(internal.sync_period.0.max(0) as u64);
    validate_config(&cfg)?;
    args.loaded_config = Some(Box::new(cfg.clone()));
    // The deprecated port flags do not apply with a config file.
    args.healthz_port = None;
    args.metrics_port = None;
    args.bind_address = cfg.bind_address.clone();
    // options.go Complete(): `o.config = c` also replaces the client-connection
    // flags (--kube-api-qps/-burst/-content-type); the file is defaulted, so
    // an absent value is 5 / 10 / protobuf (defaults.go:66-68,126-134).
    // `--kubeconfig` writes the same field (options.go:110) and `createClient`
    // reads `config.Kubeconfig` (server.go:404-426), so the file's value wins.
    args.kubeconfig = Some(cfg.client_connection.kubeconfig.clone()).filter(|k| !k.is_empty());
    args.kube_api_qps = cfg.client_connection.qps;
    args.kube_api_burst = cfg.client_connection.burst;
    args.kube_api_content_type = cfg.client_connection.content_type.clone();
    args.kube_api_accept_content_types = cfg.client_connection.accept_content_types.clone();
    args.healthz_bind_address = cfg.healthz_bind_address.clone();
    args.metrics_bind_address = cfg.metrics_bind_address.clone();
    args.nodeport_addresses = cfg.node_port_addresses.clone();
    args.iptables_localhost_nodeports = cfg.iptables.localhost_node_ports.unwrap_or(true);
    args.iptables_masquerade_bit = cfg.iptables.masquerade_bit.unwrap_or(14);
    args.bind_address_hard_fail = cfg.bind_address_hard_fail;
    args.profiling = cfg.enable_profiling;
    // The config file replaces the oom-score-adj / conntrack flags (options.go:215-231).
    args.oom_score_adj = cfg.oom_score_adj;
    args.conntrack_max_per_core = cfg.conntrack.max_per_core;
    args.conntrack_min = cfg.conntrack.min;
    args.conntrack_tcp_timeout_established = cfg.conntrack.tcp_established_timeout;
    args.conntrack_tcp_timeout_close_wait = cfg.conntrack.tcp_close_wait_timeout;
    args.conntrack_tcp_be_liberal = cfg.conntrack.tcp_be_liberal;
    args.conntrack_udp_timeout = Some(cfg.conntrack.udp_timeout);
    args.conntrack_udp_timeout_stream = Some(cfg.conntrack.udp_stream_timeout);
    // options.go Complete(): `o.config = c` replaces the flag-parsed config
    // wholesale, so `--proxy-mode` is ignored when `--config` is set.
    args.proxy_mode = cfg.mode.clone();
    args.masquerade_all = cfg.iptables.masquerade_all;
    args.detect_local_mode = cfg.detect_local_mode.clone();
    args.pod_bridge_interface = cfg.detect_local.bridge_interface.clone();
    args.pod_interface_name_prefix = cfg.detect_local.interface_name_prefix.clone();
    args.cluster_cidr = cfg.cluster_cidr.clone();
    if !cfg.feature_gates.is_empty() {
        let gates: Vec<String> = cfg
            .feature_gates
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        args.feature_gates = gates.join(",");
    }
    Ok(())
}

/// The connection `createClient` resolves (server.go:404-426).
struct ClientConnection {
    config: kubernetes_rs_client::config::ClientConfig,
    /// The loaded kubeconfig, for the user's `exec` plugin, which
    /// `ClientConfig` does not carry.
    kubeconfig: Option<kubernetes_rs_client::kubeconfig::KubeConfig>,
}

/// `createClient`'s config resolution (server.go:404-426):
/// - no kubeconfig and no master: `rest.InClusterConfig()` (here only when the
///   in-cluster environment is present, else `None` = kubernetes-rs-only
///   storage mode);
/// - otherwise the kubeconfig (if any) is loaded and a non-empty master
///   overrides its server (`ConfigOverrides{ClusterInfo.Server: master}`).
fn resolve_client_connection(
    kubeconfig: Option<&str>,
    master: Option<&str>,
    insecure_flag: bool,
    in_cluster_env: bool,
) -> Result<Option<ClientConnection>> {
    use kubernetes_rs_client::config::ClientConfig;
    use kubernetes_rs_client::kubeconfig::KubeConfig;

    let master = master.filter(|m| !m.is_empty());
    let kubeconfig = kubeconfig.filter(|k| !k.is_empty());
    let mut loaded = None;
    let config = match (kubeconfig, master) {
        (None, None) if in_cluster_env => ClientConfig::in_cluster()?,
        (None, None) => return Ok(None),
        (Some(path), master) => {
            let mut cfg = KubeConfig::load_from_file_resolved(path)?;
            if insecure_flag {
                cfg.override_insecure_skip_tls_verify()?;
            }
            let base_url = match master {
                Some(m) => m.to_string(),
                None => cfg.get_server()?,
            };
            // The kubeconfig user's credentials (clientcmd `AuthInfo`): a bearer
            // token, or a token file that is re-read per request; both survive a
            // master override, which only replaces the server address.
            let token_file = cfg
                .get_user(cfg.get_current_context()?)?
                .token_file
                .as_deref()
                .filter(|f| !f.is_empty())
                .map(std::path::PathBuf::from);
            let (client_cert_pem, client_key_pem) =
                cfg.static_client_cert_pem().unwrap_or_default();
            let config = ClientConfig {
                base_url,
                token: cfg.get_token()?.filter(|t| !t.is_empty()),
                bearer_token_file: token_file,
                ca_pem: cfg
                    .get_ca_cert_pem()?
                    .map(|b| String::from_utf8_lossy(&b).into_owned()),
                client_cert_pem,
                client_key_pem,
                insecure_skip_tls_verify: insecure_flag
                    || cfg.should_skip_tls_verify().unwrap_or(false),
            };
            loaded = Some(cfg);
            config
        }
        (None, Some(m)) => ClientConfig {
            base_url: m.to_string(),
            token: None,
            bearer_token_file: None,
            ca_pem: None,
            client_cert_pem: None,
            client_key_pem: None,
            insecure_skip_tls_verify: insecure_flag,
        },
    };
    Ok(Some(ClientConnection {
        config,
        kubeconfig: loaded,
    }))
}

/// `clientset.NewForConfig` for the resolved connection with
/// the content types and `kubeConfig.QPS/Burst` of `clientConnection`
/// (server.go:423-426).
fn build_api_client(
    conn: &ClientConnection,
    qps: f64,
    burst: f64,
    content: &kubernetes_rs_client::content::ContentConfig,
) -> Result<Arc<kubernetes_rs_client::http::ApiClient>> {
    let mut client = kubernetes_rs_client::http::ApiClient::from_config(&conn.config)?;
    if let Some(cfg) = &conn.kubeconfig {
        client = client.with_kubeconfig_credentials(cfg)?;
    }
    Ok(Arc::new(
        client
            // `rest.SetKubernetesDefaults`: the component's default User-Agent.
            .with_default_user_agent(
                kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
            )
            // `kubeConfig.QPS/Burst`: QPS 0 and burst 0 take client-go's defaults
            // (rest/config.go:370-381); a negative QPS disables throttling.
            .with_client_go_rate_limit(qps, burst)
            .with_content_config(&content.accept_content_types, &content.content_type),
    ))
}

/// Apply `--feature-gates` process-wide. Port of `featureGate.Set`
/// (staging/src/k8s.io/component-base/featuregate/feature_gate.go:340-359).
fn apply_feature_gates(args: &Args) -> Result<()> {
    kubernetes_rs_common::feature_gates::set_from_str(&args.feature_gates)
        .map_err(|e| anyhow::anyhow!("invalid --feature-gates: {e}"))?;
    Ok(())
}

/// `DetectLocal.ClusterCIDRs`: `--cluster-cidr` / `clusterCIDR`. The
/// node-network agent's `--pod-cidr` (kubernetes-rs-only) is the same range,
/// so it stands in when no cluster CIDR is configured.
fn detect_local_cluster_cidrs(args: &Args) -> Vec<String> {
    let cidrs = match args.cluster_cidr.as_str() {
        "" if args.configure_node_network => &args.pod_cidr,
        cidrs => cidrs,
    };
    cidrs
        .split(',')
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .collect()
}

/// The proxier settings the resolved flags describe.
fn kube_proxy_config(args: &Args) -> KubeProxyConfig {
    KubeProxyConfig {
        init_only: args.init_only,
        node_name: args.node_name.clone(),
        sync_interval: args.sync_interval,
        min_sync_period_ns: args.min_sync_period_ns.unwrap_or(1_000_000_000),
        sync_period_ns: args.sync_period_ns.unwrap_or(30_000_000_000),
        // The cluster pod CIDR keeps its source IPs; only
        // egress off-cluster is masqueraded (kindnetd masq.go:105).
        node_net: args.configure_node_network.then(|| {
            kubernetes_rs_kube_proxy::node_net::NodeNetConfig {
                node_name: args.node_name.clone(),
                cni_conf_path: args.cni_conf_path.clone(),
                no_masq_cidrs: vec![args.pod_cidr.clone()],
            }
        }),
        // `--metrics-bind-address`; empty gets the defaults.go:52-56 default.
        metrics_bind_address: if args.metrics_port == Some(0) {
            String::new()
        } else {
            kubernetes_rs_kube_proxy::serve_metrics::default_metrics_bind_address(
                &args.metrics_bind_address,
            )
        },
        bind_address: args.bind_address.clone(),
        enable_profiling: args.profiling,
        nodeport_addresses: args.nodeport_addresses.clone(),
        localhost_nodeports: args.iptables_localhost_nodeports,
        masquerade_bit: args.iptables_masquerade_bit as u32,
        // `platformApplyDefaults` (server_linux.go:61-64).
        detect_local_mode: if args.detect_local_mode.is_empty() {
            kubernetes_rs_kube_proxy::config::LOCAL_MODE_CLUSTER_CIDR.to_string()
        } else {
            args.detect_local_mode.clone()
        },
        detect_local_cluster_cidrs: detect_local_cluster_cidrs(args),
        pod_bridge_interface: args.pod_bridge_interface.clone(),
        pod_interface_name_prefix: args.pod_interface_name_prefix.clone(),
        masquerade_all: args.masquerade_all,
        // A config file replaces the flags; `sourceVip` has no Linux flag.
        ipvs_exclude_cidrs: args.loaded_config.as_ref().map_or_else(
            || args.ipvs_exclude_cidrs.clone(),
            |c| c.ipvs.exclude_cidrs.clone(),
        ),
        winkernel_source_vip: args
            .loaded_config
            .as_ref()
            .map(|c| c.winkernel.source_vip.clone())
            .unwrap_or_default(),
    }
}

/// Which backends' leftovers `platformCleanup` removes, as (iptables and
/// ipvs, nftables) (server_linux.go:81-84 `isIPTablesBased`, :427-440). An
/// empty `mode` is the Linux default, iptables.
fn leftovers_to_clean(mode: &str, cleanup_and_exit: bool) -> (bool, bool) {
    use kubernetes_rs_kube_proxy::config::{PROXY_MODE_IPTABLES, PROXY_MODE_IPVS};
    let iptables_based = matches!(mode, "" | PROXY_MODE_IPTABLES | PROXY_MODE_IPVS);
    (
        !iptables_based || cleanup_and_exit,
        iptables_based || cleanup_and_exit,
    )
}

/// `platformCleanup` (server_linux.go:427-445): remove the rules of every
/// backend not in use by `mode`, or of all of them with `--cleanup`.
fn platform_cleanup(mode: &str, cleanup_and_exit: bool) -> Result<()> {
    let (iptables_and_ipvs, nftables) = leftovers_to_clean(mode, cleanup_and_exit);
    let mut encountered_error = false;
    if iptables_and_ipvs {
        encountered_error |=
            kubernetes_rs_kube_proxy::iptables::IptablesManager::cleanup_leftovers();
        encountered_error |= kubernetes_rs_kube_proxy::ipvs::cleanup_leftovers();
    }
    if nftables {
        encountered_error |= kubernetes_rs_kube_proxy::nftables::cleanup_leftovers();
    }
    if encountered_error {
        anyhow::bail!("encountered an error while tearing down rules");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd
        .clone()
        .get_matches_from(kubernetes_rs_common::command_line::args_os(&cmd));
    let mut args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.version.print_and_exit_if_requested();
    if args.config.is_some() {
        apply_config_file(&mut args, &matches)?;
    } else {
        apply_iptables_period_flags(&mut args)?;
    }
    // `Options.Complete` and `Validate`, then `Run` writes the file and returns.
    if let Some(path) = args.write_config_to.clone() {
        let mut c = match &args.loaded_config {
            Some(c) => (**c).clone(),
            None => config_from_flags(&args)?,
        };
        kubernetes_rs_kube_proxy::config::platform_apply_defaults(&mut c);
        validate_config(&c)?;
        return kubernetes_rs_kube_proxy::config::write_config_file(
            &c,
            std::path::Path::new(&path),
        )
        .map_err(|e| anyhow::anyhow!("{e}"));
    }
    if args.config.is_none() {
        apply_deprecated_port_flags(&mut args);
        let mut c = config_from_flags(&args)?;
        kubernetes_rs_kube_proxy::config::platform_apply_defaults(&mut c);
        validate_config(&c)?;
    }
    // validation.go validateKubeProxyIPTablesConfiguration: masqueradeBit in [0, 31].
    if !(0..=31).contains(&args.iptables_masquerade_bit) {
        anyhow::bail!(
            "invalid --iptables-masquerade-bit {}: must be within the range [0, 31]",
            args.iptables_masquerade_bit
        );
    }
    if let Some(path) = args.config.clone() {
        // options.go initWatcher/runLoop: exit with an error when the file changes.
        let watcher =
            kubernetes_rs_kube_proxy::config::init_config_file_watcher(std::path::Path::new(&path))
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        tokio::spawn(async move {
            let msg = watcher.changed().await;
            eprintln!("kube-proxy: {msg}");
            kubernetes_rs_common::tracing::flush_and_exit(
                kubernetes_rs_common::tracing::EXIT_FLUSH_TIMEOUT,
                1,
            );
        });
    }
    apply_feature_gates(&args)?;
    // `legacyregistry` process collector, build info and
    // `featureGate.AddMetrics`.
    kubernetes_rs_common::component_metrics::register();
    kubernetes_rs_common::component_metrics::add_feature_metrics();

    // options.go:244-251: after the feature gates are applied, the flagz
    // reader exists only when ComponentFlagz is enabled.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
    ) {
        kubernetes_rs_kube_proxy::serve_metrics::set_flagz_reader(
            kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches),
        );
    }

    // `logsapi.ValidateAndApplyAsField(&opts.config.Logging, ...)`
    // (server.go:120-124). A config file's block was validated with the rest of
    // the file.
    let _log_flush = match &args.loaded_config {
        Some(c) => kubernetes_rs_logging::apply("kube-proxy", &args.log_level, &c.logging)?,
        None => {
            kubernetes_rs_logging::init_from_flags("kube-proxy", &args.log_level, &args.logging)?
        }
    };

    // `Options.Run` (options.go:367-372) always runs `platformCleanup`; its
    // error only matters with `--cleanup`, which then exits.
    let cleaned = platform_cleanup(&args.proxy_mode, args.cleanup);
    if args.cleanup {
        return cleaned;
    }
    // `newProxyServer` runs after the cleanup, so a mode whose proxier is not
    // implemented is reported only now.
    kubernetes_rs_kube_proxy::config::select_proxy_mode(&args.proxy_mode)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    info!(
        "Starting kubernetes-rs kube-proxy {}",
        kubernetes_rs_common::build_info::version_line()
    );

    // `ProxyServer.Run` applies OOMScoreAdj (server.go:537-542); `platformSetup`
    // tunes conntrack before the proxier is created (server_linux.go:71-79).
    let (oom_score_adj, conntrack) = linux_platform_config(&args);
    // platformSetup runs while the ProxyServer is constructed (server.go:248)
    // and OOMScoreAdj is applied afterwards in ProxyServer.Run (server.go:537-542),
    // so a setup failure exits before the adjustment.
    let read_only_sysfs = kubernetes_rs_kube_proxy::platform::platform_setup(&conntrack)?;
    if let Some(v) = oom_score_adj {
        kubernetes_rs_kube_proxy::platform::apply_oom_score_adj(v);
    }

    let config = kube_proxy_config(&args);

    let diagnostics = kubernetes_rs_kube_proxy::serve_metrics::DiagnosticsOptions {
        healthz_bind_address: if args.healthz_bind_address.is_empty() {
            String::new()
        } else {
            kubernetes_rs_kube_proxy::serve_metrics::append_port_if_needed(
                &args.healthz_bind_address,
                kubernetes_rs_kube_proxy::serve_metrics::PROXY_HEALTHZ_PORT,
            )
        },
        bind_address_hard_fail: args.bind_address_hard_fail,
    };

    // `createClient` (cmd/kube-proxy/app/server.go:404-426): neither a
    // kubeconfig nor a master URL means in-cluster config; otherwise the
    // kubeconfig is loaded and `--master` overrides its server. (The storage
    // path below is the kubernetes-rs-only all-in-one mode with no API client;
    // it is kept for when no API endpoint is configured at all.)
    let client_conn = resolve_client_connection(
        args.kubeconfig.as_deref(),
        args.api_server_url.as_deref(),
        args.insecure_skip_tls_verify,
        std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
            || std::env::var_os("KUBERNETES_SERVICE_HOST_OVERRIDE").is_some(),
    )?;
    if let Some(conn) = client_conn {
        info!(
            "Kube-proxy API mode: api-server={}, ca={}, insecure={}, client-cert={}",
            conn.config.base_url,
            conn.config.ca_pem.is_some(),
            conn.config.insecure_skip_tls_verify,
            conn.config.client_cert_pem.is_some()
        );
        let client = build_api_client(
            &conn,
            f64::from(args.kube_api_qps),
            f64::from(args.kube_api_burst),
            &kubernetes_rs_client::content::ContentConfig::new(
                args.kube_api_accept_content_types.as_str(),
                args.kube_api_content_type.as_str(),
            ),
        )?;
        if read_only_sysfs {
            kubernetes_rs_kube_proxy::platform::record_read_only_sysfs(
                Arc::new(ApiStorage::new(Arc::clone(&client))),
                &config.node_name,
            );
        }
        return kubernetes_rs_kube_proxy::run_with_api_and_diagnostics(client, config, diagnostics)
            .await;
    }

    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Using SQLite storage backend at: {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir,
            }
        }
        _ => {
            let endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Connecting to etcd at: {:?}", endpoints);
            StorageConfig::Etcd {
                endpoints,
                tls: None,
            }
        }
    };
    let storage = Arc::new(StorageBackend::new(storage_config).await?);
    if read_only_sysfs {
        kubernetes_rs_kube_proxy::platform::record_read_only_sysfs(
            Arc::clone(&storage),
            &config.node_name,
        );
    }

    kubernetes_rs_kube_proxy::run_with_diagnostics(storage, config, diagnostics).await
}

#[cfg(test)]
mod feature_gates_flag_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{enabled, reset_to_defaults, Feature};
    use serial_test::serial;

    fn parse(gates: &str) -> Args {
        let mut v: Vec<&str> = vec!["kube-proxy", "--node-name", "n"];
        v.push(gates);
        Args::try_parse_from(v).unwrap()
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
}

#[cfg(test)]
mod cleanup_flag_tests {
    use super::*;

    #[test]
    fn cleanup_flag_parses() {
        let a = Args::try_parse_from(["kube-proxy", "--node-name", "n", "--cleanup"]).unwrap();
        assert!(a.cleanup);
        let a = Args::try_parse_from(["kube-proxy", "--node-name", "n"]).unwrap();
        assert!(!a.cleanup);
    }

    #[test]
    fn cleans_the_backends_the_mode_does_not_use() {
        for mode in ["", "iptables", "ipvs"] {
            assert_eq!(leftovers_to_clean(mode, false), (false, true), "{mode}");
            assert_eq!(leftovers_to_clean(mode, true), (true, true), "{mode}");
        }
        assert_eq!(leftovers_to_clean("nftables", false), (true, false));
        assert_eq!(leftovers_to_clean("nftables", true), (true, true));
    }
}

#[cfg(test)]
mod platform_flags_tests {
    use super::*;

    fn parse(extra: &[&str]) -> Args {
        let mut v = vec!["kube-proxy", "--node-name", "n"];
        v.extend_from_slice(extra);
        Args::try_parse_from(v).unwrap()
    }

    // defaults.go:60-62,75-84: flags default to the SetDefaults values.
    #[test]
    fn defaults_match_set_defaults() {
        let (oom, ct) = linux_platform_config(&parse(&[]));
        assert_eq!(oom, Some(-999));
        assert_eq!(ct.max_per_core, Some(32 * 1024));
        assert_eq!(ct.min, Some(128 * 1024));
        assert_eq!(
            ct.tcp_established_timeout.map(|d| d.0),
            Some(24 * 3600 * 1_000_000_000)
        );
        assert_eq!(
            ct.tcp_close_wait_timeout.map(|d| d.0),
            Some(3600 * 1_000_000_000)
        );
        assert!(!ct.tcp_be_liberal);
    }

    // pflag bool: `--x=false` must parse (options.go:168).
    #[test]
    fn be_liberal_accepts_explicit_false() {
        let (_, ct) = linux_platform_config(&parse(&["--conntrack-tcp-be-liberal=false"]));
        assert!(!ct.tcp_be_liberal);
    }

    #[test]
    fn flags_override_defaults() {
        let (oom, ct) = linux_platform_config(&parse(&[
            "--oom-score-adj=-500",
            "--conntrack-max-per-core=0",
            "--conntrack-tcp-timeout-established=10m",
            "--conntrack-tcp-be-liberal",
            "--conntrack-udp-timeout=30s",
        ]));
        assert_eq!(oom, Some(-500));
        assert_eq!(ct.max_per_core, Some(0));
        assert_eq!(
            ct.tcp_established_timeout.map(|d| d.0),
            Some(600_000_000_000)
        );
        assert!(ct.tcp_be_liberal);
        assert_eq!(ct.udp_timeout.0, 30_000_000_000);
    }
}

#[cfg(test)]
mod init_only_flag_tests {
    use super::*;

    /// options.go:129 `--init-only` defaults to false and is a plain bool flag.
    #[test]
    fn init_only_flag_parses() {
        let off = Args::try_parse_from(["kube-proxy", "--node-name", "n"]).unwrap();
        assert!(!off.init_only);
        let on = Args::try_parse_from(["kube-proxy", "--node-name", "n", "--init-only"]).unwrap();
        assert!(on.init_only);
    }
}

#[cfg(test)]
mod client_connection_tests {
    use super::*;

    fn no_flags() -> clap::ArgMatches {
        <Args as clap::CommandFactory>::command().get_matches_from([
            "kube-proxy",
            "--node-name",
            "n",
        ])
    }

    fn parse(extra: &[&str]) -> Args {
        let mut v: Vec<&str> = vec!["kube-proxy", "--node-name", "n"];
        v.extend_from_slice(extra);
        Args::try_parse_from(v).unwrap()
    }

    /// `defaults.go:126-134`: ClientConnection QPS 5, burst 10, protobuf.
    #[test]
    fn client_connection_defaults() {
        let a = parse(&[]);
        assert_eq!(a.kube_api_qps, 5.0);
        assert_eq!(a.kube_api_burst, 10);
        assert_eq!(
            a.kube_api_content_type,
            "application/vnd.kubernetes.protobuf"
        );
    }

    /// options.go:111-114.
    #[test]
    fn kube_api_flags_and_master_are_accepted() {
        let a = parse(&[
            "--kube-api-qps=20",
            "--kube-api-burst=40",
            "--kube-api-content-type=application/json",
            "--master=https://10.0.0.1:6443",
        ]);
        assert_eq!(a.kube_api_content_type, "application/json");
        assert_eq!(a.kube_api_qps, 20.0);
        assert_eq!(a.kube_api_burst, 40);
        assert_eq!(a.api_server_url.as_deref(), Some("https://10.0.0.1:6443"));
    }

    /// options.go Complete(): the config file replaces the flag-parsed config
    /// wholesale, client-connection settings included.
    #[test]
    fn config_file_replaces_client_connection_flags() {
        let dir = std::env::temp_dir().join(format!("kp-cc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cfg.yaml");
        std::fs::write(
            &file,
            "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nkind: KubeProxyConfiguration\nclientConnection:\n  qps: 3\n  burst: 4\n  contentType: application/json\n  acceptContentTypes: application/yaml\n",
        )
        .unwrap();
        let mut a = parse(&[
            "--config",
            file.to_str().unwrap(),
            "--kube-api-qps=99",
            "--kube-api-burst=199",
            "--kube-api-content-type=application/yaml",
        ]);
        apply_config_file(&mut a, &no_flags()).unwrap();
        assert_eq!((a.kube_api_qps, a.kube_api_burst), (3.0, 4));
        assert_eq!(a.kube_api_content_type, "application/json");
        assert_eq!(a.kube_api_accept_content_types, "application/yaml");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A file that omits clientConnection gets the defaulted 5 / 10.
    #[test]
    fn config_file_without_client_connection_gets_defaults() {
        let dir = std::env::temp_dir().join(format!("kp-cc2-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("cfg.yaml");
        std::fs::write(
            &file,
            "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nkind: KubeProxyConfiguration\n",
        )
        .unwrap();
        let mut a = parse(&["--config", file.to_str().unwrap(), "--kube-api-qps=99"]);
        apply_config_file(&mut a, &no_flags()).unwrap();
        assert_eq!((a.kube_api_qps, a.kube_api_burst), (5.0, 10));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// server.go:423-426: the API client gets both content settings.
    #[tokio::test]
    async fn api_client_gets_the_content_types() {
        let dir = write_kubeconfig("http://127.0.0.1:1");
        let kc = dir.path().join("kc");
        let conn = resolve_client_connection(kc.to_str(), None, true, false)
            .unwrap()
            .unwrap();
        let content = kubernetes_rs_client::content::ContentConfig::new(
            "application/json",
            "application/vnd.kubernetes.protobuf",
        );
        let c = build_api_client(&conn, 5.0, 10.0, &content).unwrap();
        assert_eq!(c.content_config().accept_content_types, "application/json");
        assert_eq!(
            c.content_config().content_type,
            "application/vnd.kubernetes.protobuf"
        );
    }

    fn write_kubeconfig(server: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("kc"),
            format!(
                "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: {server}\n    insecure-skip-tls-verify: true\nusers:\n- name: u\n  user:\n    token: t\ncontexts:\n- name: x\n  context:\n    cluster: c\n    user: u\ncurrent-context: x\n"
            ),
        )
        .unwrap();
        dir
    }

    /// The insecure flag override clears the kubeconfig's CA without reading
    /// it (clientcmd client_config.go:586-590); without it an unreadable CA
    /// is an error.
    #[test]
    fn insecure_flag_ignores_an_unreadable_ca() {
        let dir = tempfile::tempdir().unwrap();
        let kc = dir.path().join("kc");
        std::fs::write(
            &kc,
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://kc.example:6443\n    certificate-authority: missing.crt\nusers:\n- name: u\n  user:\n    token: t\ncontexts:\n- name: x\n  context:\n    cluster: c\n    user: u\ncurrent-context: x\n",
        )
        .unwrap();
        let kc = kc.to_str().unwrap();
        let c = resolve_client_connection(Some(kc), None, true, false)
            .unwrap()
            .unwrap();
        assert!(c.config.insecure_skip_tls_verify);
        assert_eq!(c.config.ca_pem, None);
        assert!(resolve_client_connection(Some(kc), None, false, false).is_err());
    }

    /// Undecodable `certificate-authority-data` fails when clientcmd loads the
    /// file, so the insecure flag does not hide it.
    #[test]
    fn insecure_flag_keeps_undecodable_ca_data_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let kc = dir.path().join("kc");
        std::fs::write(
            &kc,
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://kc.example:6443\n    certificate-authority-data: '%%%'\nusers:\n- name: u\n  user:\n    token: t\ncontexts:\n- name: x\n  context:\n    cluster: c\n    user: u\ncurrent-context: x\n",
        )
        .unwrap();
        assert!(resolve_client_connection(kc.to_str(), None, true, false).is_err());
    }

    /// The override applies to the cluster before `ConfigToExecCluster` reads
    /// it (client_config.go:586-590): an exec plugin with `provideClusterInfo`
    /// needs no CA file and is told to skip verification.
    #[test]
    fn insecure_flag_applies_to_the_exec_cluster_info() {
        let dir = tempfile::tempdir().unwrap();
        let kc = dir.path().join("kc");
        std::fs::write(
            &kc,
            "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster:\n    server: https://kc.example:6443\n    certificate-authority: missing.crt\nusers:\n- name: u\n  user:\n    exec:\n      apiVersion: client.authentication.k8s.io/v1\n      command: plugin\n      interactiveMode: Never\n      provideClusterInfo: true\ncontexts:\n- name: x\n  context:\n    cluster: c\n    user: u\ncurrent-context: x\n",
        )
        .unwrap();
        let conn = resolve_client_connection(kc.to_str(), None, true, false)
            .unwrap()
            .unwrap();
        let cluster = conn.kubeconfig.as_ref().unwrap();
        assert!(cluster.should_skip_tls_verify().unwrap());
        assert_eq!(cluster.get_ca_cert_pem().unwrap(), None);
        build_api_client(&conn, 0.0, 0.0, &Default::default()).unwrap();
    }

    /// `options.go` Complete(): the config file's `clientConnection.kubeconfig`
    /// replaces `--kubeconfig` and is what `createClient` loads (server.go:404-426).
    #[test]
    fn config_file_kubeconfig_is_applied() {
        let dir = write_kubeconfig("https://kc.example:6443");
        let kc = dir.path().join("kc");
        let file = dir.path().join("cfg.yaml");
        std::fs::write(
            &file,
            format!(
                "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nkind: KubeProxyConfiguration\nclientConnection:\n  kubeconfig: {}\n",
                kc.display()
            ),
        )
        .unwrap();
        let mut a = parse(&["--config", file.to_str().unwrap()]);
        assert!(a.kubeconfig.is_none() && a.api_server_url.is_none());
        apply_config_file(&mut a, &no_flags()).unwrap();
        assert_eq!(a.kubeconfig.as_deref(), kc.to_str());
        let c = resolve_client_connection(a.kubeconfig.as_deref(), None, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(c.config.base_url, "https://kc.example:6443");
    }

    /// An HTTP server that records each request head, lowercased.
    async fn header_server() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let s2 = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let s2 = s2.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 {
                            return;
                        }
                        s2.lock()
                            .unwrap()
                            .push(String::from_utf8_lossy(&buf[..n]).to_lowercase());
                        let r = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}";
                        if s.write_all(r.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (url, seen)
    }

    /// `ResolveLocalPaths` (loader.go:497): a relative `tokenFile` is read from
    /// the kubeconfig's directory, not the working directory.
    #[tokio::test]
    async fn relative_token_file_is_resolved_against_the_kubeconfig() {
        let (url, seen) = header_server().await;
        let dir = write_kubeconfig(&url);
        let kc = dir.path().join("kc");
        let text = std::fs::read_to_string(&kc).unwrap();
        std::fs::write(
            &kc,
            text.replace("token: t\n", "tokenFile: credentials/token\n"),
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("credentials")).unwrap();
        std::fs::write(dir.path().join("credentials/token"), "filetok").unwrap();
        let conn = resolve_client_connection(kc.to_str(), None, true, false)
            .unwrap()
            .unwrap();
        let client = build_api_client(&conn, 100.0, 100.0, &Default::default()).unwrap();
        let _: serde_json::Value = client.get("/x").await.unwrap();
        let seen = seen.lock().unwrap();
        assert!(
            seen[0].contains("authorization: bearer filetok\r\n"),
            "{}",
            seen[0]
        );
    }

    /// The kubeconfig user's bearer token reaches the wire as `Authorization`,
    /// and survives a `--master` override (which only replaces the server).
    #[tokio::test]
    async fn kubeconfig_bearer_token_is_sent() {
        let (url, seen) = header_server().await;
        let dir = write_kubeconfig(&url);
        let kc = dir.path().join("kc");
        let kc = kc.to_str().unwrap();
        for master in [None, Some(url.as_str())] {
            let conn = resolve_client_connection(Some(kc), master, true, false)
                .unwrap()
                .unwrap();
            let c = build_api_client(&conn, 100.0, 100.0, &Default::default()).unwrap();
            let _: serde_json::Value = c.get("/x").await.unwrap();
        }
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for req in seen.iter() {
            assert!(req.contains("authorization: bearer t\r\n"), "{req}");
        }
    }

    /// `createClient` (server.go:404-426): the kubeconfig's server is used
    /// unless `--master` overrides it; with neither, in-cluster config (or the
    /// kubernetes-rs-only storage mode when there is no in-cluster env).
    #[test]
    fn master_follows_upstream_kubeconfig_precedence() {
        let dir = write_kubeconfig("https://kc.example:6443");
        let kc = dir.path().join("kc");
        let kc = kc.to_str().unwrap();

        // kubeconfig only: its server.
        let c = resolve_client_connection(Some(kc), None, false, false)
            .unwrap()
            .unwrap();
        assert_eq!(c.config.base_url, "https://kc.example:6443");
        assert!(c.config.insecure_skip_tls_verify);

        // kubeconfig + master: master overrides the server.
        let c = resolve_client_connection(Some(kc), Some("https://master:1"), false, false)
            .unwrap()
            .unwrap();
        assert_eq!(c.config.base_url, "https://master:1");

        // master only: no kubeconfig loaded.
        let c = resolve_client_connection(None, Some("https://master:1"), false, false)
            .unwrap()
            .unwrap();
        assert_eq!(c.config.base_url, "https://master:1");
        assert!(c.config.ca_pem.is_none());

        // an empty master is "not set" (`len(masterOverride) == 0`).
        let c = resolve_client_connection(Some(kc), Some(""), false, false)
            .unwrap()
            .unwrap();
        assert_eq!(c.config.base_url, "https://kc.example:6443");

        // neither, no in-cluster environment: no API client.
        assert!(resolve_client_connection(None, None, false, false)
            .unwrap()
            .is_none());
        // neither, in-cluster environment: `rest.InClusterConfig()`. It errors
        // without a projected token and succeeds inside a pod (CI runners);
        // either way it is taken, never the storage mode.
        match resolve_client_connection(None, None, false, true) {
            Ok(Some(c)) => assert!(c.config.bearer_token_file.is_some()),
            Ok(None) => panic!("in-cluster config was not attempted"),
            Err(_) => {}
        }
    }

    #[test]
    fn master_flag_has_no_default() {
        assert!(parse(&[]).api_server_url.is_none());
    }

    /// The configured QPS/burst reach the request path of the client kube-proxy
    /// builds: the burst is available at once, then requests wait at QPS;
    /// watches are exempt (rest/request.go:763-764); a negative QPS disables
    /// throttling (rest/config.go:370-381).
    #[tokio::test]
    async fn client_connection_limits_reach_the_request_path() {
        use std::time::{Duration, Instant};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 {
                            return;
                        }
                        let r = "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}";
                        if s.write_all(r.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        let conn = resolve_client_connection(None, Some(&url), true, false)
            .unwrap()
            .unwrap();

        // qps 0.5, burst 2: two requests at once, the third waits for the
        // next token, 2s after the bucket was created. The upper bounds only
        // have to stay below that, so a loaded machine does not trip them.
        let created = Instant::now();
        let c = build_api_client(&conn, 0.5, 2.0, &Default::default()).unwrap();
        for _ in 0..2 {
            let _: serde_json::Value = c.get("/x").await.unwrap();
        }
        // watches take no token
        for _ in 0..3 {
            c.get_stream("/x").await.unwrap();
        }
        assert!(
            created.elapsed() < Duration::from_millis(1800),
            "{:?}",
            created.elapsed()
        );
        let _: serde_json::Value = c.get("/x").await.unwrap();
        // A lower bound: load can only add to it.
        assert!(
            created.elapsed() >= Duration::from_millis(1900),
            "{:?}",
            created.elapsed()
        );

        // qps 0 / burst 0 -> client-go defaults 5/10.
        let d = build_api_client(&conn, 0.0, 0.0, &Default::default()).unwrap();
        assert_eq!((d.qps(), d.burst()), (5.0, 10.0));

        // negative QPS: unthrottled.
        let n = build_api_client(&conn, -1.0, 1.0, &Default::default()).unwrap();
        let t = Instant::now();
        // Throttled at the 5/10 defaults, 30 requests would take 4s.
        for _ in 0..30 {
            let _: serde_json::Value = n.get("/x").await.unwrap();
        }
        assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    }
}

#[cfg(test)]
mod iptables_period_flag_tests {
    use super::*;
    use clap::Parser;

    fn parse(extra: &[&str]) -> Args {
        let mut v = vec!["kube-proxy", "--node-name", "n"];
        v.extend_from_slice(extra);
        Args::try_parse_from(v).unwrap()
    }

    /// `processV1Alpha1Flags` (options.go:333-339).
    #[test]
    fn period_flags_set_the_sync_periods() {
        let mut args = parse(&[
            "--iptables-sync-period=1m",
            "--iptables-min-sync-period=500ms",
        ]);
        apply_iptables_period_flags(&mut args).unwrap();
        assert_eq!(args.sync_period_ns, Some(60_000_000_000));
        assert_eq!(args.min_sync_period_ns, Some(500_000_000));

        let mut args = parse(&["--iptables-min-sync-period=0s"]);
        apply_iptables_period_flags(&mut args).unwrap();
        assert_eq!(args.min_sync_period_ns, Some(0));
        assert_eq!(args.sync_period_ns, None);
    }

    /// options.go:334,337: both flags are ignored in IPVS mode.
    #[test]
    fn period_flags_are_ignored_in_ipvs_mode() {
        let mut args = parse(&["--proxy-mode=ipvs", "--iptables-sync-period=0s"]);
        apply_iptables_period_flags(&mut args).unwrap();
        assert_eq!(args.sync_period_ns, None);
    }

    /// validation.go:62-70.
    #[test]
    fn period_flags_are_validated() {
        for bad in [
            &["--iptables-sync-period=0s"][..],
            &["--iptables-min-sync-period=-1s"],
            &["--iptables-min-sync-period=1m"],
            &["--iptables-sync-period=500ms"],
        ] {
            assert!(
                apply_iptables_period_flags(&mut parse(bad)).is_err(),
                "{bad:?}"
            );
        }
    }
}

#[cfg(test)]
mod cluster_cidr_flag_tests {
    use super::*;

    fn no_flags() -> clap::ArgMatches {
        <Args as clap::CommandFactory>::command().get_matches_from([
            "kube-proxy",
            "--node-name",
            "n",
        ])
    }

    fn config(flags: &[&str]) -> KubeProxyConfig {
        let mut argv = vec!["kube-proxy", "--node-name", "n"];
        argv.extend_from_slice(flags);
        kube_proxy_config(&Args::try_parse_from(argv).unwrap())
    }

    /// `--cluster-cidr` is the pod CIDRs of `DetectLocal.ClusterCIDRs`
    /// (options.go `processV1Alpha1Flags`), not the Service range.
    #[test]
    fn cluster_cidr_is_the_pod_cidr_of_local_detection() {
        let c = config(&["--cluster-cidr", "10.1.0.0/16,fd00:1::/64"]);
        assert_eq!(c.detect_local_cluster_cidrs, ["10.1.0.0/16", "fd00:1::/64"]);
    }

    /// `platformApplyDefaults` (server_linux.go:61-64); unset CIDRs give no
    /// detector.
    #[test]
    fn detect_local_mode_defaults_to_cluster_cidr() {
        let c = config(&[]);
        assert_eq!(c.detect_local_mode, "ClusterCIDR");
        assert!(c.detect_local_cluster_cidrs.is_empty());
        let c = config(&["--detect-local-mode", "NodeCIDR"]);
        assert_eq!(c.detect_local_mode, "NodeCIDR");
    }

    /// The node-network agent's pod CIDR stands in when no cluster CIDR is
    /// configured.
    #[test]
    fn the_node_network_pod_cidr_is_the_fallback() {
        let c = config(&["--configure-node-network", "--pod-cidr", "10.42.0.0/16"]);
        assert_eq!(c.detect_local_cluster_cidrs, ["10.42.0.0/16"]);
    }

    /// `clusterCIDR` of `--config` is the same pod CIDR.
    #[test]
    fn config_file_cluster_cidr_is_the_pod_cidr() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nkind: KubeProxyConfiguration\nclusterCIDR: 10.7.0.0/16\n",
        )
        .unwrap();
        let mut args = Args::try_parse_from([
            "kube-proxy",
            "--node-name",
            "n",
            "--config",
            path.to_str().unwrap(),
        ])
        .unwrap();
        apply_config_file(&mut args, &no_flags()).unwrap();
        let c = kube_proxy_config(&args);
        assert_eq!(c.detect_local_cluster_cidrs, ["10.7.0.0/16"]);
        assert_eq!(c.detect_local_mode, "ClusterCIDR");
    }
}

#[cfg(test)]
mod deprecated_port_flag_tests {
    use super::*;

    fn args(flags: &[&str]) -> Args {
        let mut argv = vec!["kube-proxy", "--node-name", "n"];
        argv.extend_from_slice(flags);
        Args::try_parse_from(argv).unwrap()
    }

    /// `processV1Alpha1Flags` and conversion.go: the selected mode's flags
    /// land in the selected mode's section.
    #[test]
    fn sync_periods_follow_the_proxy_mode() {
        use kubernetes_rs_kube_proxy::config::Duration;
        let flags = [
            "--iptables-sync-period",
            "45s",
            "--iptables-min-sync-period",
            "5s",
            "--ipvs-sync-period",
            "50s",
            "--ipvs-min-sync-period",
            "6s",
        ];
        let config = |mode: &str| {
            let mut all = vec!["--proxy-mode", mode];
            all.extend_from_slice(&flags);
            config_from_flags(&args(&all)).unwrap()
        };
        let c = config("nftables");
        assert_eq!(c.nftables.sync_period, Duration::secs(45));
        assert_eq!(c.nftables.min_sync_period, Duration::secs(5));
        let c = config("ipvs");
        assert_eq!(c.ipvs.sync_period, Duration::secs(50));
        assert_eq!(c.ipvs.min_sync_period, Duration::secs(6));
        let c = config("iptables");
        assert_eq!(c.iptables.sync_period, Duration::secs(45));
        assert_eq!(c.iptables.min_sync_period, Duration::secs(5));
        // Without its own flag, ipvs keeps the common (iptables) default.
        let c = config_from_flags(&args(&["--proxy-mode", "ipvs"])).unwrap();
        assert_eq!(c.ipvs.min_sync_period, Duration::secs(1));
    }

    #[test]
    fn node_name_is_not_needed_to_clean_up_or_write_the_config() {
        for flags in [&["--cleanup"][..], &["--write-config-to", "f"]] {
            let argv = ["kube-proxy"].iter().chain(flags);
            assert!(Args::try_parse_from(argv).is_ok(), "{flags:?}");
        }
        assert!(Args::try_parse_from(["kube-proxy"]).is_err());
    }

    /// `addressFromDeprecatedFlags` (options.go): port 0 disables the server,
    /// otherwise the port completes an address that has none.
    #[test]
    fn deprecated_ports() {
        let mut a = args(&[
            "--healthz-bind-address",
            "127.0.0.2",
            "--metrics-bind-address",
            "127.0.0.3",
        ]);
        apply_deprecated_port_flags(&mut a);
        assert_eq!(a.healthz_bind_address, "127.0.0.2:10256");
        assert_eq!(a.metrics_bind_address, "127.0.0.3:10249");

        let mut a = args(&["--healthz-port", "0", "--metrics-port", "0"]);
        apply_deprecated_port_flags(&mut a);
        assert_eq!(a.healthz_bind_address, "");
        assert_eq!(kube_proxy_config(&a).metrics_bind_address, "");

        let mut a = args(&[
            "--healthz-bind-address",
            "127.0.0.2",
            "--healthz-port",
            "1234",
            "--metrics-bind-address",
            "127.0.0.3",
            "--metrics-port",
            "4321",
        ]);
        apply_deprecated_port_flags(&mut a);
        assert_eq!(a.healthz_bind_address, "127.0.0.2:1234");
        assert_eq!(kube_proxy_config(&a).metrics_bind_address, "127.0.0.3:4321");
    }
}

#[cfg(test)]
mod logging_flag_tests {
    use super::*;
    use kubernetes_rs_kube_proxy::config::LoggingConfiguration;

    const CONFIG: &str = "apiVersion: kubeproxy.config.k8s.io/v1alpha1
kind: KubeProxyConfiguration
logging:
  format: json
  flushFrequency: 1s
  verbosity: 10
";

    fn complete(config: &str, flags: &[&str]) -> LoggingConfiguration {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.yaml");
        std::fs::write(&file, config).unwrap();
        let mut argv = vec!["kube-proxy", "--node-name", "n", "--config"];
        argv.push(file.to_str().unwrap());
        argv.extend_from_slice(flags);
        let matches = <Args as clap::CommandFactory>::command().get_matches_from(argv);
        let mut args = <Args as clap::FromArgMatches>::from_arg_matches(&matches).unwrap();
        apply_config_file(&mut args, &matches).unwrap();
        args.loaded_config.unwrap().logging
    }

    // TestOptionsComplete "logging-config" (options_test.go).
    #[test]
    fn the_config_file_sets_logging() {
        let c = complete(CONFIG, &[]);
        assert_eq!(c.format, "json");
        assert_eq!(c.flush_frequency, 1_000_000_000);
        assert_eq!(c.verbosity, 10);
    }

    // TestOptionsComplete "both": flags win, `--vmodule` items come first.
    #[test]
    fn logging_flags_win_over_the_config_file() {
        let file = "apiVersion: kubeproxy.config.k8s.io/v1alpha1
kind: KubeProxyConfiguration
logging:
  verbosity: 10
  vmodule:
  - filePattern: foo
    verbosity: 6
";
        let c = complete(file, &["-v=7", "--vmodule", "goo=8"]);
        assert_eq!(c.verbosity, 7);
        let patterns: Vec<&str> = c.vmodule.iter().map(|i| i.file_pattern.as_str()).collect();
        assert_eq!(patterns, ["goo", "foo"]);
    }

    // `fsFlag.Changed`, not "differs from the default".
    #[test]
    fn a_flag_given_with_its_default_value_still_wins() {
        assert_eq!(complete(CONFIG, &["-v=0"]).verbosity, 0);
    }

    // options.go:176-178: without a file the flags are the configuration.
    #[test]
    fn logging_flags_reach_the_flag_built_config() {
        let args = Args::try_parse_from(["kube-proxy", "--node-name", "n", "-v=3"]).unwrap();
        assert_eq!(config_from_flags(&args).unwrap().logging.verbosity, 3);
    }
}
