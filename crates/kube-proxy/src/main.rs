// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::Parser;
use kubernetes_rs_kube_proxy::{
    iptables::{DEFAULT_CLUSTER_CIDR, DEFAULT_NODEPORT_RANGE},
    KubeProxyConfig,
};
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

    /// Hostname override (options.go `--hostname-override`); trimmed and
    /// lower-cased, wins over the config file (processHostnameOverrideFlag).
    #[arg(long, default_value = "")]
    hostname_override: String,

    /// Node name. Not needed with `--cleanup`: `platformCleanup` runs before
    /// any node lookup (options.go:367-370).
    #[arg(long, default_value_if("cleanup", "true", Some("")))]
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

    /// Sync interval in seconds
    #[arg(long, default_value = "1")]
    sync_interval: u64,

    /// `iptables.minSyncPeriod` from `--config`, in nanoseconds
    /// (`time.Duration` precision, so sub-millisecond values survive).
    #[arg(skip)]
    min_sync_period_ns: Option<u64>,

    /// `iptables.syncPeriod` from `--config`, in nanoseconds.
    #[arg(skip)]
    sync_period_ns: Option<u64>,

    /// ClusterIP CIDR — must match the apiserver's
    /// `--service-cluster-ip-range`. Used to scope the POSTROUTING
    /// MASQUERADE rule so it doesn't fire on non-cluster traffic.
    #[arg(long, default_value = DEFAULT_CLUSTER_CIDR)]
    cluster_cidr: String,

    /// NodePort range in iptables `start:end` form — must match the
    /// apiserver's `--service-node-port-range`. Hyphen also accepted
    /// (`30000-32767`) and normalized.
    #[arg(long, default_value = DEFAULT_NODEPORT_RANGE)]
    node_port_range: String,

    /// API server URL for API mode (e.g. https://localhost:6443). kube-proxy
    /// runs host-network, so this is the host-published api-server port, not the
    /// `api-server` compose DNS name.
    #[arg(long, default_value = "https://localhost:6443")]
    api_server_url: String,

    /// Path to a kubeconfig for API mode (CA + server). When set, kube-proxy
    /// reads Services/Endpoints/EndpointSlices from the api-server via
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

/// `Options.Complete` (options.go:205-241) for `--config`: load the file,
/// apply `--hostname-override`, validate the fully resolved config
/// (`Options.Validate`) and let it replace the flag values it covers.
fn apply_config_file(args: &mut Args) -> Result<()> {
    use kubernetes_rs_kube_proxy::config as kpc;
    let Some(path) = args.config.clone() else {
        return Ok(());
    };
    let mut cfg = kpc::load_config_from_file(std::path::Path::new(&path))
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    kpc::process_hostname_override(&mut cfg, &args.hostname_override)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let internal = kpc::convert_to_internal(&cfg);
    args.min_sync_period_ns = Some(internal.min_sync_period.0.max(0) as u64);
    args.sync_period_ns = Some(internal.sync_period.0.max(0) as u64);
    let errs = kpc::validate(&internal, cfg!(windows));
    if !errs.is_empty() {
        let msgs: Vec<String> = errs
            .iter()
            .map(|e| format!("{}: {}", e.field, e.detail))
            .collect();
        anyhow::bail!("invalid configuration: {}", msgs.join("; "));
    }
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
    if !cfg.cluster_cidr.is_empty() {
        args.cluster_cidr = cfg.cluster_cidr.clone();
    }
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

/// Apply `--feature-gates` process-wide. Port of `featureGate.Set`
/// (staging/src/k8s.io/component-base/featuregate/feature_gate.go:340-359).
fn apply_feature_gates(args: &Args) -> Result<()> {
    kubernetes_rs_common::feature_gates::set_from_str(&args.feature_gates)
        .map_err(|e| anyhow::anyhow!("invalid --feature-gates: {e}"))?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd.clone().get_matches();
    let mut args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    apply_config_file(&mut args)?;
    // validation.go validateKubeProxyIPTablesConfiguration: masqueradeBit in [0, 31].
    if !(0..=31).contains(&args.iptables_masquerade_bit) {
        anyhow::bail!(
            "invalid --iptables-masquerade-bit {}: must be within the range [0, 31]",
            args.iptables_masquerade_bit
        );
    }
    kubernetes_rs_kube_proxy::config::select_proxy_mode(&args.proxy_mode)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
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

    // options.go:244-251: after the feature gates are applied, the flagz
    // reader exists only when ComponentFlagz is enabled.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ComponentFlagz,
    ) {
        kubernetes_rs_kube_proxy::serve_metrics::set_flagz_reader(
            kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches),
        );
    }

    let _log_flush =
        kubernetes_rs_logging::init_from_flags("kube-proxy", &args.log_level, &args.logging)?;

    // `Options.Run`: `platformCleanup(.., o.CleanupAndExit)`; with `--cleanup`
    // the error (if any) is returned and the process exits (options.go:367-370).
    if args.cleanup {
        if kubernetes_rs_kube_proxy::iptables::IptablesManager::cleanup_leftovers(
            &args.cluster_cidr,
            &args.node_port_range.replace('-', ":"),
        ) {
            anyhow::bail!("encountered an error while tearing down rules");
        }
        return Ok(());
    }
    info!(
        "Starting kubernetes-rs kube-proxy {}",
        kubernetes_rs_common::build_info::version_line()
    );

    // `ProxyServer.Run` applies OOMScoreAdj (server.go:537-542); `platformSetup`
    // tunes conntrack before the proxier is created (server_linux.go:71-79).
    let (oom_score_adj, conntrack) = linux_platform_config(&args);
    // validateKubeProxyLinuxConfiguration (validation.go:119-129) applies to
    // the flag path too: oom-score-adj in [-1000, 1000], no negative conntrack.
    {
        use kubernetes_rs_kube_proxy::config as kpc;
        let mut c = kpc::KubeProxyConfiguration::default();
        kpc::set_defaults(&mut c);
        c.conntrack = conntrack.clone();
        c.oom_score_adj = oom_score_adj;
        let errs: Vec<String> = kpc::validate(&kpc::convert_to_internal(&c), cfg!(windows))
            .iter()
            .map(|e| format!("{}: {}", e.field, e.detail))
            .collect();
        if !errs.is_empty() {
            anyhow::bail!("invalid configuration: {}", errs.join("; "));
        }
    }
    // platformSetup runs while the ProxyServer is constructed (server.go:248)
    // and OOMScoreAdj is applied afterwards in ProxyServer.Run (server.go:537-542),
    // so a setup failure exits before the adjustment.
    kubernetes_rs_kube_proxy::platform::platform_setup(&conntrack)?;
    if let Some(v) = oom_score_adj {
        kubernetes_rs_kube_proxy::platform::apply_oom_score_adj(v);
    }

    let config = KubeProxyConfig {
        init_only: args.init_only,
        node_name: args.node_name.clone(),
        sync_interval: args.sync_interval,
        min_sync_period_ns: args.min_sync_period_ns.unwrap_or(1_000_000_000),
        sync_period_ns: args.sync_period_ns.unwrap_or(30_000_000_000),
        cluster_cidr: args.cluster_cidr.clone(),
        // Accept hyphen form (`30000-32767`) as a convenience — k8s and Go
        // flags use the hyphen, iptables wants the colon. Normalize here.
        nodeport_range: args.node_port_range.replace('-', ":"),
        // Cluster pod CIDR and Service CIDR both keep their source IPs; only
        // egress off-cluster is masqueraded (kindnetd masq.go:105).
        node_net: args.configure_node_network.then(|| {
            kubernetes_rs_kube_proxy::node_net::NodeNetConfig {
                node_name: args.node_name.clone(),
                cni_conf_path: args.cni_conf_path.clone(),
                no_masq_cidrs: vec![args.pod_cidr.clone(), args.cluster_cidr.clone()],
            }
        }),
        // `--metrics-bind-address`; empty gets the defaults.go:52-56 default.
        metrics_bind_address: kubernetes_rs_kube_proxy::serve_metrics::default_metrics_bind_address(
            &args.metrics_bind_address,
        ),
        enable_profiling: args.profiling,
        nodeport_addresses: args.nodeport_addresses.clone(),
        localhost_nodeports: args.iptables_localhost_nodeports,
        masquerade_bit: args.iptables_masquerade_bit as u32,
        detect_local_mode: args.detect_local_mode.clone(),
        detect_local_cluster_cidrs: args
            .pod_cidr
            .split(',')
            .filter(|c| !c.is_empty())
            .map(str::to_string)
            .collect(),
        pod_bridge_interface: args.pod_bridge_interface.clone(),
        pod_interface_name_prefix: args.pod_interface_name_prefix.clone(),
        masquerade_all: args.masquerade_all,
    };

    let diagnostics = kubernetes_rs_kube_proxy::serve_metrics::DiagnosticsOptions {
        healthz_bind_address: if args.healthz_bind_address.is_empty() {
            String::new()
        } else {
            kubernetes_rs_kube_proxy::serve_metrics::append_port_if_needed(
                &args.healthz_bind_address,
                10256,
            )
        },
        bind_address_hard_fail: args.bind_address_hard_fail,
    };

    // In-cluster path: read cluster state from the api-server (no storage handle).
    if let Some(kubeconfig) = args.kubeconfig.as_deref() {
        use kubernetes_rs_client::http::ApiClient;
        use kubernetes_rs_client::kubeconfig::KubeConfig;

        let cfg = KubeConfig::load_from_file(&std::path::PathBuf::from(kubeconfig))?;
        let ca_pem = cfg.get_ca_cert_pem().ok().flatten();
        let insecure =
            args.insecure_skip_tls_verify || cfg.should_skip_tls_verify().unwrap_or(false);
        // Client cert/key for mTLS auth (#1578).
        let client_cert = cfg.get_client_cert_pem().ok().flatten();
        let client_key = cfg.get_client_key_pem().ok().flatten();
        info!(
            "Kube-proxy API mode: api-server={}, ca={}, insecure={}, client-cert={}",
            args.api_server_url,
            ca_pem.is_some(),
            insecure,
            client_cert.is_some()
        );
        // The CA validates the server's TLS cert; client cert/key (when the
        // kubeconfig provides them) authenticate this component via mTLS (#1578).
        let client = Arc::new(
            ApiClient::with_tls(
                &args.api_server_url,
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
