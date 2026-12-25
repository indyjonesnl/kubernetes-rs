//! kubernetes-rs — all-in-one Kubernetes in a single binary.
//!
//! Runs the API server, scheduler, controller manager, kubelet, kube-proxy,
//! and cluster DNS as concurrent tokio tasks sharing a single storage backend.
//!
//! Usage:
//!   kubernetes-rs                                   # SQLite at ./data/kubernetes-rs.db
//!   kubernetes-rs --data-dir /var/lib/kubernetes-rs.db # custom path
//!   kubernetes-rs --etcd-servers http://etcd:2379    # use etcd instead

use anyhow::Result;
use clap::Parser;
use kubernetes_rs_middleware::healthz::MutableHealthzHandler;
use kubernetes_rs_middleware::secure_serving::ComponentSecureServing;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::sync::Arc;
use tracing::{error, info};

mod admin_rbac;
mod pki;

// Heap-profiling allocator (off by default; `--features dhat-heap`). Attributes
// the all-in-one's idle RAM by backtrace for #1138. Dumps `dhat-heap.json` when
// the profiler guard in `main` drops on a clean (SIGINT) shutdown.
#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x slower
// under multi-threaded lock contention — and lowers idle RSS (#1041). Gated so
// it never collides with dhat's allocator: when both features are on, dhat wins
// (heap profiling keeps working).
#[cfg(all(feature = "mimalloc", not(feature = "dhat-heap")))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs")]
#[command(about = "kubernetes-rs — all-in-one Kubernetes in a single binary")]
struct Args {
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

    /// Storage backend: "sqlite", "etcd", or "redis"
    #[arg(long, default_value = "sqlite")]
    storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    data_dir: String,

    /// Enable the in-process watch event bus (all-in-one fast path, #1039).
    /// On by default; pass `--in-process-bus false` to use native backend
    /// watches (e.g. for A/B benchmarking).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    in_process_bus: bool,

    /// Etcd endpoints, comma-separated (only used when --storage-backend=etcd)
    #[arg(long, default_value = "http://localhost:2379")]
    etcd_servers: String,

    /// `--etcd-compaction-interval` (server/options/etcd.go:193): the interval
    /// of compaction requests; `0` disables the apiserver's compaction.
    #[arg(
        long,
        default_value = "5m0s",
        value_parser = |s: &str| -> Result<std::time::Duration, String> {
            let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
            u64::try_from(ns)
                .map(std::time::Duration::from_nanos)
                .map_err(|_| format!("negative duration {s:?} is not allowed"))
        }
    )]
    etcd_compaction_interval: std::time::Duration,

    /// `--encryption-provider-config` (etcd.go:186): encrypt resources at
    /// rest. Handed to the storage the embedded api-server writes through.
    #[arg(long)]
    encryption_provider_config: Option<String>,

    /// `--encryption-provider-config-automatic-reload` (etcd.go:189).
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        action = clap::ArgAction::Set,
    )]
    encryption_provider_config_automatic_reload: bool,

    /// Redis URL (only used when --storage-backend=redis)
    #[arg(long, default_value = "redis://localhost:6379")]
    redis_url: String,

    /// API server bind address
    #[arg(long, default_value = "0.0.0.0:6443")]
    bind_address: String,

    /// Run a CSI external-attacher for a driver: `<driver-name>=<controller
    /// socket path>`. Repeatable. Same flag as the standalone controller-manager.
    #[arg(long = "csi-attacher", value_name = "DRIVER=SOCKET")]
    csi_attachers: Vec<String>,

    /// Secure port of the embedded controller-manager (HTTPS, authenticated
    /// and authorized: `/healthz`, `/metrics`). 0 disables it. Default is upstream
    /// kube-controller-manager's port (`ports.KubeControllerManagerPort`,
    /// pkg/cluster/ports/ports.go), matching the standalone controller-manager.
    #[arg(long, default_value_t = 10257)]
    controller_manager_metrics_port: u16,

    /// Sustained requests/second EACH embedded controller's api client may
    /// send (upstream `--kube-api-qps`, default 20:
    /// `pkg/controller/apis/config/v1alpha1/defaults.go:59`). One limiter per
    /// controller, not shared (#1863); same flag and default as the
    /// standalone controller-manager. `<= 0` disables client-side throttling.
    #[arg(long, default_value_t = kubernetes_rs_client::ratelimit::CONTROLLER_MANAGER_QPS)]
    kube_api_qps: f64,

    /// Burst each embedded controller's api client may send at once (upstream
    /// `--kube-api-burst`, default 30: `defaults.go:62`).
    #[arg(long, default_value_t = kubernetes_rs_client::ratelimit::CONTROLLER_MANAGER_BURST)]
    kube_api_burst: f64,

    /// Upstream kube-controller-manager `--controllers`
    /// (`controller-manager/options/generic.go:65`): which controllers run; `*`
    /// is every controller on by default, `-name` disables one. Empty means `*`.
    #[arg(long, value_delimiter = ',')]
    controllers: Vec<String>,

    /// Run the bootstrap signer (`bootstrapsigner`). Upstream registers it
    /// `isDisabledByDefault: true` (cmd/kube-controller-manager/app/bootstrap.go:60),
    /// so it is opt-in here too; same flag as the standalone controller-manager.
    #[arg(long = "bootstrap-signer-controller", default_value_t = false)]
    bootstrap_signer_controller: bool,

    /// Run the bootstrap token cleaner (`tokencleaner`). Upstream registers it
    /// `isDisabledByDefault: true` (cmd/kube-controller-manager/app/bootstrap.go:60),
    /// so it is opt-in here too; same flag as the standalone controller-manager.
    #[arg(long = "token-cleaner-controller", default_value_t = false)]
    token_cleaner_controller: bool,

    /// Run the SELinux warning controller (`selinux-warning-controller`): a
    /// warning event and metric when two pods share a volume with conflicting
    /// SELinux labels. Upstream registers it `isDisabledByDefault: true`
    /// (cmd/kube-controller-manager/app/core.go:1107-1120) and requires the
    /// `SELinuxChangePolicy` feature gate (`feature_gates_enabled()`,
    /// controllers/selinux_warning/mod.rs), so it is opt-in here too; same
    /// flag as the standalone controller-manager.
    #[arg(long = "selinux-warning-controller", default_value_t = false)]
    selinux_warning_controller: bool,

    /// Node name for the embedded kubelet
    #[arg(long, default_value = "node-1")]
    node_name: String,

    /// Volume directory for pod volumes
    #[arg(long, default_value = "./data/volumes")]
    volume_dir: String,

    /// Resolver configuration file that pods' DNS settings are based on
    /// (kubelet `--resolv-conf`).
    #[arg(long, default_value = "/etc/resolv.conf")]
    resolv_conf: String,

    /// Cluster DNS IP
    #[arg(long, default_value = "10.96.0.10")]
    cluster_dns: String,

    /// Container network name
    #[arg(long, default_value = "kubernetes-rs-network")]
    network: String,

    /// Accepted for existing command lines: the api-server always serves TLS,
    /// as kube-apiserver does.
    #[arg(long)]
    tls: bool,

    /// Where the PKI and `admin.conf` are generated when `--tls-cert-file` and
    /// `--tls-key-file` are not given (`kubeadm init --cert-dir`).
    /// Default: `pki` next to `--data-dir`.
    #[arg(long)]
    cert_dir: Option<std::path::PathBuf>,

    /// TLS certificate file
    #[arg(long)]
    tls_cert_file: Option<String>,

    /// TLS private key file
    #[arg(long)]
    tls_key_file: Option<String>,

    /// TLS Subject Alternative Names (comma-separated)
    #[arg(long, default_value = "localhost,127.0.0.1")]
    tls_san: String,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    /// Endpoints, EndpointSlice and mirroring controller flags.
    #[command(flatten)]
    endpoint_flags: kubernetes_rs_controller_manager::flags_endpoint::EndpointFlags,

    #[command(flatten)]
    logging: kubernetes_rs_logging::LoggingArgs,

    #[command(flatten)]
    version: kubernetes_rs_logging::VersionArgs,

    /// Allow privileged containers and Windows HostProcess pods (the embedded
    /// kube-apiserver's `--allow-privileged`, options.go:107, default false).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    allow_privileged: Option<bool>,

    /// The embedded kube-apiserver's `--min-request-timeout`
    /// (server_run_options.go:378, default 1800 seconds): a watch with no
    /// `timeoutSeconds` is served for a random duration between this and twice
    /// this.
    #[arg(long, allow_negative_numbers = true)]
    min_request_timeout: Option<i64>,

    /// The embedded kube-apiserver's `--shutdown-delay-duration`
    /// (server_run_options.go:387): keep serving, with `/readyz` failing, for
    /// this long after the stop signal.
    #[arg(
        long,
        default_value = "0s",
        allow_negative_numbers = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    shutdown_delay_duration: i64,

    /// The embedded kube-apiserver's `--shutdown-send-retry-after`
    /// (server_run_options.go:392): keep listening until the requests in flight
    /// drain, rejecting new ones with `Retry-After`.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    shutdown_send_retry_after: bool,

    /// The embedded kube-apiserver's
    /// `--shutdown-watch-termination-grace-period` (server_run_options.go:397):
    /// the longest to wait for active watches to drain.
    #[arg(
        long,
        default_value = "0s",
        allow_negative_numbers = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    shutdown_watch_termination_grace_period: i64,

    /// Controller sync interval in seconds
    #[arg(long, default_value = "5")]
    sync_interval: u64,

    /// The file path to a pod definition used as a template for NFS persistent
    /// volume recycling (`--pv-recycler-pod-template-filepath-nfs`,
    /// `options/persistentvolumebindercontroller.go:37`).
    #[arg(long, default_value = "")]
    pv_recycler_pod_template_filepath_nfs: String,

    /// The minimum ActiveDeadlineSeconds to use for an NFS Recycler pod.
    #[arg(long, default_value_t = 300)]
    pv_recycler_minimum_timeout_nfs: i32,

    /// the increment of time added per Gi to ActiveDeadlineSeconds for an NFS
    /// scrubber pod.
    #[arg(long, default_value_t = 30)]
    pv_recycler_increment_timeout_nfs: i32,

    /// The file path to a pod definition used as a template for HostPath
    /// persistent volume recycling. This is for development and testing only
    /// and will not work in a multi-node cluster.
    #[arg(long, default_value = "")]
    pv_recycler_pod_template_filepath_hostpath: String,

    /// The minimum ActiveDeadlineSeconds to use for a HostPath Recycler pod.
    /// This is for development and testing only and will not work in a
    /// multi-node cluster.
    #[arg(long, default_value_t = 60)]
    pv_recycler_minimum_timeout_hostpath: i32,

    /// the increment of time added per Gi to ActiveDeadlineSeconds for a
    /// HostPath scrubber pod. This is for development and testing only and
    /// will not work in a multi-node cluster. (Upstream registers this one as
    /// `--pv-recycler-timeout-increment-hostpath`:
    /// `persistentvolumebindercontroller.go:42`.)
    #[arg(long, default_value_t = 30)]
    pv_recycler_timeout_increment_hostpath: i32,

    /// Enable HostPath PV provisioning when running without a cloud provider.
    /// This is for development and testing only and will not work in a
    /// multi-node cluster (`persistentvolumebindercontroller.go:43`).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value_t = false)]
    enable_hostpath_provisioner: bool,

    /// Enable dynamic provisioning for environments that support it
    /// (`persistentvolumebindercontroller.go:44`).
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true", default_value_t = true, action = clap::ArgAction::Set)]
    enable_dynamic_provisioning: bool,

    /// Scheduler interval in seconds
    #[arg(long, default_value = "2")]
    scheduler_interval: u64,

    /// Path to a KubeSchedulerConfiguration file (upstream kube-scheduler
    /// `--config`). Only `profiles[0].pluginConfig[VolumeBinding].args` is
    /// consumed, as in the standalone scheduler binary (#3202).
    #[arg(long)]
    scheduler_config: Option<String>,

    /// Kubelet sync interval in seconds
    #[arg(long, default_value = "3")]
    kubelet_sync_interval: u64,

    /// IP address (or dual-stack pair "v4,v6") of the embedded kubelet's node
    /// (upstream kubelet `--node-ip`, same semantics).
    #[arg(long, default_value = "")]
    node_ip: String,

    /// Hostname override of the embedded kubelet (upstream kubelet
    /// `--hostname-override`); empty uses `--node-name`.
    #[arg(long, default_value = "")]
    hostname_override: String,

    /// Cloud provider of the embedded kubelet: empty, or `external` (upstream
    /// kubelet `--cloud-provider`).
    #[arg(long, default_value = "")]
    cloud_provider: String,

    /// Kube-proxy sync interval in seconds
    #[arg(long, default_value = "1")]
    proxy_sync_interval: u64,

    /// ClusterIP range(s) for Services: one CIDR, or two of different IP
    /// families (dual-stack), comma-separated
    /// (`--service-cluster-ip-range`). Handed to the embedded api-server; the
    /// `kubernetes` Service address and the kubelet's
    /// `KUBERNETES_SERVICE_HOST` derive from its first address.
    #[arg(long, default_value = kubernetes_rs_api_server::registry::core::service::ipranges::DEFAULT_SERVICE_CLUSTER_IP_RANGE)]
    service_cluster_ip_range: String,

    /// `--enable-aggregator-routing`: turns on aggregator routing requests to
    /// endpoints IP rather than cluster IP. Handed to the embedded api-server.
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true,
        default_value_t = false,
        action = clap::ArgAction::Set,
    )]
    enable_aggregator_routing: bool,

    /// Pod-network CIDR(s). Two consumers share this flag:
    ///
    /// * node IPAM (`--allocate-node-cidrs`): the range carved into per-node
    ///   `spec.podCIDR` subnets, as kube-controller-manager's `--cluster-cidr`
    ///   (`cmd/kube-controller-manager/app/options/nodeipamcontroller.go`).
    ///   Required when `--allocate-node-cidrs` is set.
    /// * kube-proxy: the pod CIDRs of its `ClusterCIDR` local-traffic
    ///   detection (kube-proxy `--cluster-cidr`).
    #[arg(long)]
    cluster_cidr: Option<String>,

    /// Allocate `node.spec.podCIDR` from `--cluster-cidr` (the node-ipam
    /// controller). Off by default, as upstream kube-controller-manager
    /// `--allocate-node-cidrs` (`options/kubecloudshared.go`, consumed by
    /// `startNodeIpamController`, `app/core.go:106`). A pflag bool: bare
    /// `--allocate-node-cidrs` or `=true|false`. Needed by CNI plugins that
    /// take their subnet from the node object (Flannel `--kube-subnet-mgr`).
    #[arg(
        long,
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        default_value_t = false,
        action = clap::ArgAction::Set,
    )]
    allocate_node_cidrs: bool,

    /// Per-node pod-CIDR mask size for a single-stack cluster (default 24 for
    /// IPv4, 64 for IPv6). Not allowed with a dual-stack `--cluster-cidr`.
    /// Same flag and semantics as the standalone controller-manager.
    #[arg(long, default_value_t = 0)]
    node_cidr_mask_size: u8,

    /// IPv4 per-node pod-CIDR mask size in a dual-stack cluster (default 24).
    #[arg(long, default_value_t = 0)]
    node_cidr_mask_size_ipv4: u8,

    /// IPv6 per-node pod-CIDR mask size in a dual-stack cluster (default 64).
    #[arg(long, default_value_t = 0)]
    node_cidr_mask_size_ipv6: u8,

    /// Disable kube-proxy (useful when iptables is not available)
    #[arg(long)]
    disable_proxy: bool,

    /// Kubernetes service host override for pods (e.g. "api-server" in containerized deployments).
    /// Falls back to KUBERNETES_SERVICE_HOST_OVERRIDE env var if not set.
    #[arg(long)]
    kubernetes_service_host: Option<String>,

    /// Client CA certificate file for mTLS client certificate authentication
    #[arg(long)]
    client_ca_file: Option<String>,

    /// Amount of time to retain events, as a Go duration (`--event-ttl`). `0`
    /// keeps them forever.
    #[arg(
        long,
        default_value = "1h",
        value_parser = kubernetes_rs_api_server::registry::core::event::parse_event_ttl
    )]
    event_ttl: u64,

    /// `--service-account-*` / `--api-audiences` (#2713).
    #[command(flatten)]
    service_account: kubernetes_rs_api_server::ServiceAccountArgs,

    /// `--authorization-mode` (#2854).
    #[command(flatten)]
    authorization: kubernetes_rs_api_server::authorizer::AuthorizationArgs,

    /// `--enable-admission-plugins` / `--disable-admission-plugins` /
    /// `--admission-control` (#3415).
    #[command(flatten)]
    admission: kubernetes_rs_api_server::admission::plugins::AdmissionArgs,
    /// `--requestheader-*` front-proxy authentication (#3414).
    #[command(flatten)]
    request_header:
        kubernetes_rs_api_server::request_header_authentication::RequestHeaderAuthenticationArgs,

    /// `--proxy-client-cert-file` (controlplane options.go:174): the client
    /// certificate the aggregator presents to APIService backends.
    #[arg(long)]
    proxy_client_cert_file: Option<String>,

    /// `--proxy-client-key-file`: its key.
    #[arg(long)]
    proxy_client_key_file: Option<String>,
}

/// The Endpoints, EndpointSlice and mirroring option validation, as in the
/// standalone controller-manager.
fn validate_endpoint_flags(args: &Args) -> Result<()> {
    let errs = args.endpoint_flags.validate();
    if !errs.is_empty() {
        anyhow::bail!("invalid flags: {}", errs.join("; "));
    }
    Ok(())
}

/// `Validate` (controller-manager/options/generic.go:114-122): an unknown
/// controller name fails startup.
fn validate_controllers(args: &Args) -> Result<()> {
    let errs = kubernetes_rs_controller_manager::validate_controllers_flag(&args.controllers);
    if !errs.is_empty() {
        anyhow::bail!("invalid --controllers: {}", errs.join("; "));
    }
    Ok(())
}

/// The command line, with kubeadm's `--authorization-mode=Node,RBAC`
/// (cmd/kubeadm/app/phases/controlplane/manifests.go) as the default:
/// kube-apiserver's own is `AlwaysAllow`, and this binary stands for a cluster
/// kubeadm set up.
fn command() -> clap::Command {
    <Args as clap::CommandFactory>::command()
        .mut_arg("authorization_mode", |a| a.default_value("Node,RBAC"))
}

/// Generate the PKI and `admin.conf` and point the flags that were not given at
/// them, unless the serving certificate is the caller's.
fn apply_generated_pki(args: &mut Args) -> Result<Option<pki::Pki>> {
    if args.tls_cert_file.is_some() || args.tls_key_file.is_some() {
        return Ok(None);
    }
    let dir = args.cert_dir.clone().unwrap_or_else(|| {
        std::path::Path::new(&args.data_dir)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("pki")
    });
    let service_ip =
        kubernetes_rs_api_server::registry::core::service::ipranges::ServiceIpRanges::parse(
            &args.service_cluster_ip_range,
        )
        .map_err(|e| anyhow::anyhow!(e))?
        .api_server_service_ip();
    let port = args.bind_address.rsplit(':').next().unwrap_or("6443");
    let advertise =
        kubernetes_rs_api_server::bootstrap::AdvertiseAddress::new(None, &args.bind_address)
            .resolve();
    // `GetAPIServerAltNames` (cmd/kubeadm/app/util/pkiutil/pki_helpers.go),
    // plus `--tls-san`.
    let mut dns_names: Vec<String> = [
        "kubernetes",
        "kubernetes.default",
        "kubernetes.default.svc",
        "kubernetes.default.svc.cluster.local",
        "localhost",
    ]
    .map(String::from)
    .to_vec();
    dns_names.push(args.node_name.clone());
    let mut ips = vec![std::net::IpAddr::from([127, 0, 0, 1]), service_ip];
    match &advertise {
        Ok(ip) => ips.push(*ip),
        Err(e) => tracing::warn!("no advertise address for the serving certificate: {e}"),
    }
    for san in args
        .tls_san
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match san.parse() {
            Ok(ip) => ips.push(ip),
            Err(_) => dns_names.push(san.to_string()),
        }
    }
    dns_names.sort();
    dns_names.dedup();
    ips.sort();
    ips.dedup();
    let pki = pki::ensure(
        &dir,
        &pki::PkiOptions {
            dns_names,
            ips,
            server: format!("https://127.0.0.1:{port}"),
        },
    )?;

    args.tls_cert_file = Some(pki.path("apiserver.crt"));
    args.tls_key_file = Some(pki.path("apiserver.key"));
    args.client_ca_file
        .get_or_insert_with(|| pki.path("ca.crt"));
    let sa = &mut args.service_account;
    if sa.service_account_signing_key_file.is_none() && sa.service_account_key_file.is_empty() {
        sa.service_account_signing_key_file = Some(pki.path("sa.key"));
        sa.service_account_key_file = vec![pki.path("sa.pub")];
        // Required with a signing key; kubeadm's value (manifests.go).
        if sa.service_account_issuer.is_empty() {
            sa.service_account_issuer = vec!["https://kubernetes.default.svc.cluster.local".into()];
        }
    }
    // The front proxy, with kubeadm's header names (manifests.go).
    let rh = &mut args.request_header;
    if rh.client_ca_file.is_empty() {
        rh.client_ca_file = pki.path("front-proxy-ca.crt");
        rh.allowed_names = vec!["front-proxy-client".into()];
        rh.username_headers = vec!["X-Remote-User".into()];
        rh.group_headers = vec!["X-Remote-Group".into()];
        rh.extra_headers_prefix = vec!["X-Remote-Extra-".into()];
    }
    if args.proxy_client_cert_file.is_none() && args.proxy_client_key_file.is_none() {
        args.proxy_client_cert_file = Some(pki.path("front-proxy-client.crt"));
        args.proxy_client_key_file = Some(pki.path("front-proxy-client.key"));
    }
    // Unless the environment names a kubelet client identity.
    if matches!(kubernetes_rs_streamproxy::kubelet_client_paths(), Ok(None)) {
        kubernetes_rs_streamproxy::set_kubelet_client_paths(
            pki.path("apiserver-kubelet-client.crt").into(),
            pki.path("apiserver-kubelet-client.key").into(),
        )
        .map_err(|e| anyhow::anyhow!(e))?;
    }
    info!("Administrator kubeconfig: {}", pki.path("admin.conf"));
    Ok(Some(pki))
}

/// A client for the kubeconfig `pki::ensure` wrote at `path`.
fn kubeconfig_client(path: &str) -> Result<kubernetes_rs_client::http::ApiClient> {
    let config = kubernetes_rs_client::kubeconfig::KubeConfig::load_from_file_resolved(path)?;
    kubernetes_rs_client::http::ApiClient::with_tls(
        &config.get_server()?,
        false,
        config.get_ca_cert_pem()?,
        config.get_client_cert_pem()?.map(String::into_bytes),
        config.get_client_key_pem()?.map(String::into_bytes),
        None,
    )
}

fn main() -> Result<()> {
    // Hold the dhat profiler for the whole process; it writes dhat-heap.json
    // when dropped (after block_on returns on a SIGINT shutdown).
    #[cfg(feature = "dhat-heap")]
    let _dhat = dhat::Profiler::new_heap();
    // Cumulative allocation counters every 60s (stderr, grep `dhat-stats`), so
    // allocation rates can be read off two lines instead of needing a mid-run
    // dump: churn = d(total_blocks)/dt, d(total_bytes)/dt.
    #[cfg(feature = "dhat-heap")]
    std::thread::spawn(|| loop {
        std::thread::sleep(std::time::Duration::from_secs(60));
        let st = dhat::HeapStats::get();
        eprintln!(
            "dhat-stats total_blocks={} total_bytes={} curr_blocks={} curr_bytes={}",
            st.total_blocks, st.total_bytes, st.curr_blocks, st.curr_bytes
        );
    });

    // The all-in-one packs the api-server, scheduler, controller-manager,
    // kubelet, and kube-proxy into one tokio runtime. The api-server's request
    // path (routing → admission → mutating/validating webhooks → watch fan-out)
    // produces deep async call chains, and creating pods overflows tokio's
    // default 2 MiB worker-thread stack (`fatal runtime error: stack overflow`).
    // Multi-container compose runs each component as its own process and isn't
    // affected; only the single-runtime all-in-one is. Give workers an 8 MiB
    // stack — virtual reservation only (Linux commits stack pages lazily), so
    // no idle-RAM cost. See #1135.
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all().thread_stack_size(8 * 1024 * 1024);
    // Idle-RSS sizing (#3852): see `default_worker_threads`.
    let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    if let Some(n) = default_worker_threads(std::env::var_os("TOKIO_WORKER_THREADS"), cpus) {
        builder.worker_threads(n);
    }
    builder.build()?.block_on(async_main())
}

/// Most tokio worker threads the all-in-one starts by default.
///
/// DELIBERATE DEVIATION from k3s (docs/PERFORMANCE.md, "Tokio worker threads"): Go sizes
/// `GOMAXPROCS` to the CPU count and, since Go 1.25, to the cgroup CPU limit
/// (runtime/cgroup_linux.go `adjustCgroupGOMAXPROCS`), and k3s sets no cap, so
/// a 24-core host runs 24 Ps. Each tokio worker here also brings a per-thread
/// allocator heap, so on a many-core host idle RSS grows with the core count
/// (#3852: 24 cores 428 MiB vs 4 workers 341 MiB with mimalloc). The control
/// plane is I/O bound, so the cap is a footprint trade; measured in #3852.
const MAX_DEFAULT_WORKER_THREADS: usize = 4;

/// Worker-thread count to configure on the runtime, or `None` to leave tokio's
/// own default. `TOKIO_WORKER_THREADS` (any value, even invalid: tokio parses
/// and validates it) always wins, so operators can still override the cap.
/// `cpus` is `std::thread::available_parallelism()`, which honours the
/// affinity mask and the cgroup CPU quota like Go's container-aware GOMAXPROCS.
fn default_worker_threads(env_override: Option<std::ffi::OsString>, cpus: usize) -> Option<usize> {
    if env_override.is_some() {
        return None;
    }
    Some(cpus.clamp(1, MAX_DEFAULT_WORKER_THREADS))
}

/// Apply `--emulated-version`, `--min-compatibility-version` and
/// `--feature-gates` process-wide: `ComponentGlobalsRegistry.Set()` then
/// `Validate()` (staging/src/k8s.io/component-base/compatibility/registry.go:344-451).
fn apply_feature_gates(
    args: &Args,
) -> Result<kubernetes_rs_common::compatibility::EffectiveVersion> {
    let effective_version = kubernetes_rs_common::compatibility::apply_flags(
        &args.emulated_version,
        &args.min_compatibility_version,
        &args.feature_gates,
    )
    .map_err(|e| anyhow::anyhow!("invalid --feature-gates/--emulated-version: {e}"))?;
    // `ComponentGlobalsRegistry.AddMetrics()` as in each component's server.go
    // (kube-apiserver :116, kube-controller-manager :146, kube-scheduler :165);
    // component-base/compatibility/registry.go:123-131: record `version_info`.
    kubernetes_rs_common::compat_version_metrics::add_metrics(
        kubernetes_rs_common::compatibility::DEFAULT_KUBE_COMPONENT,
        &effective_version,
    );
    // `legacyregistry` process collector, build info and
    // `featureGate.AddMetrics`.
    kubernetes_rs_common::component_metrics::register();
    kubernetes_rs_common::component_metrics::add_feature_metrics();
    Ok(effective_version)
}

/// kube-controller-manager's secure serving options
/// (cmd/kube-controller-manager/app/options/options.go:224-238), delegating
/// with `kubeconfig` and verifying client certificates against `client_ca`.
fn controller_manager_secure_serving(
    port: u16,
    client_ca: Option<&str>,
    kubeconfig: Option<&str>,
) -> ComponentSecureServing {
    let mut c = ComponentSecureServing::for_controller_manager();
    c.secure_serving.bind_port = i32::from(port);
    if let Some(path) = kubeconfig {
        c.authentication.remote_kubeconfig_file = path.to_string();
        c.authorization.remote_kubeconfig_file = path.to_string();
    }
    if let Some(ca) = client_ca {
        c.authentication.client_ca = ca.to_string();
    }
    c
}

/// Serve `app` on the controller-manager's secure port. A certificate, listener
/// or configuration error is fatal, as `Run`'s is
/// (`cmd/kube-controller-manager/app/controllermanager.go:236-241`). Delegated
/// authentication reads its configuration from the api-server, which is still
/// starting in this process: only that lookup is retried.
fn spawn_controller_manager_secure_serving(
    mut serving: ComponentSecureServing,
    app: axum::Router,
) -> Result<()> {
    serving.authentication.in_cluster_lookup_retry = Some(std::time::Duration::from_secs(5));
    let fail = |e: String| anyhow::anyhow!("failed to start secure serving: {e}");
    let Some(info) = serving.bind().map_err(fail)? else {
        return Ok(());
    };
    tokio::spawn(async move {
        if let Err(e) = serving.serve_bound(info, app).await {
            error!("controller-manager: {}", fail(e));
            std::process::exit(1);
        }
    });
    Ok(())
}

/// Build the embedded scheduler config, loading `--scheduler-config` when set.
fn scheduler_config_from_args(args: &Args) -> Result<kubernetes_rs_scheduler::SchedulerConfig> {
    let profiles = match &args.scheduler_config {
        Some(path) => kubernetes_rs_scheduler::scheduler_config::load_profiles(path)
            .map_err(|e| anyhow::anyhow!("--scheduler-config: {e}"))?,
        None => kubernetes_rs_scheduler::profile::Map::new_map(vec![
            kubernetes_rs_scheduler::profile::Profile::named(
                kubernetes_rs_scheduler::profile::DEFAULT_SCHEDULER_NAME,
            ),
        ])
        .map_err(|e| anyhow::anyhow!(e))?,
    };
    Ok(kubernetes_rs_scheduler::SchedulerConfig {
        interval: args.scheduler_interval,
        profiles,
    })
}

/// `capabilities.Setup(opts.AllowPrivileged, ...)`
/// (cmd/kube-apiserver/app/server.go:212). Once per process, so it must run
/// before anything validates a pod.
fn apply_allow_privileged(args: &Args) {
    kubernetes_rs_common::capabilities::setup(args.allow_privileged.unwrap_or(false));
}

/// `ServerRunOptions.Validate` and `ApplyTo` for `--min-request-timeout`
/// (server_run_options.go:212, :155), for the embedded api-server.
fn apply_min_request_timeout(args: &Args) -> Result<()> {
    kubernetes_rs_api_server::upstream_flags::apply_min_request_timeout(args.min_request_timeout)
}

/// `ServerRunOptions.Validate` and `ApplyTo` for the `--shutdown-*` flags of the
/// embedded api-server. `ShutdownTimeout` is `--request-timeout`'s default.
fn shutdown_config(args: &Args) -> Result<kubernetes_rs_api_server::lifecycle::ShutdownConfig> {
    kubernetes_rs_api_server::cli::validate_shutdown_durations(
        args.shutdown_delay_duration,
        args.shutdown_watch_termination_grace_period,
    )?;
    Ok(
        kubernetes_rs_api_server::lifecycle::ShutdownConfig::from_flags(
            args.shutdown_delay_duration,
            args.shutdown_send_retry_after,
            args.shutdown_watch_termination_grace_period,
            std::time::Duration::from_secs(60),
        ),
    )
}

async fn async_main() -> Result<()> {
    // `fs.Changed` for the legacy authorization flags needs the raw matches.
    let matches = command().get_matches();
    let mut args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.version.print_and_exit_if_requested();
    args.authorization.mark_legacy_flags_set(&matches);
    // Before anything is built (cmd/kube-apiserver/app/server.go:72): a signal
    // that arrives during startup goes through the graceful termination.
    let shutdown_ctx = kubernetes_rs_common::signal::setup_signal_context();
    args.tls = true;
    args.admission
        .validate_and_install()
        .map_err(|e| anyhow::anyhow!("invalid admission flags: {e}"))?;
    let effective_version = apply_feature_gates(&args)?;
    // `flagz.NamedFlagSetsReader`, for the controller-manager's mux.
    let flags = kubernetes_rs_common::flagz::flags_from_clap(&command(), &matches);
    apply_allow_privileged(&args);
    apply_min_request_timeout(&args)?;
    validate_controllers(&args)?;
    validate_endpoint_flags(&args)?;
    let shutdown = shutdown_config(&args)?;
    // Gates first: the StorageCapacityScoring default for VolumeBinding args reads them.
    let sched_config = scheduler_config_from_args(&args)?;
    // Built before `args` is partially moved below.
    let pv_recycler = recycler_config_from_args(&args)?;
    // Likewise: validates `--allocate-node-cidrs` / `--cluster-cidr` up front, so a
    // bad range fails at startup (`NodeIPAMControllerOptions.Validate`).
    let node_ipam = node_ipam_config(&args)?;

    let _log_flush =
        kubernetes_rs_logging::init_from_flags("kubernetes-rs", &args.log_level, &args.logging)?;
    let generated_pki = apply_generated_pki(&mut args)?;

    kubernetes_rs_common::dump::install_panic_hook("kubernetes-rs");

    info!(
        "Starting kubernetes-rs (all-in-one) {}",
        kubernetes_rs_common::build_info::version_line()
    );

    // Initialize storage — all components share one instance
    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Storage: SQLite at {}", args.data_dir);
            StorageConfig::Sqlite {
                path: args.data_dir,
            }
        }
        "etcd" => {
            let endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Storage: etcd at {:?}", endpoints);
            StorageConfig::Etcd {
                endpoints,
                tls: None,
            }
        }
        #[cfg(feature = "redis")]
        "redis" => {
            info!("Storage: Redis at {}", args.redis_url);
            StorageConfig::Redis {
                url: args.redis_url,
            }
        }
        other => {
            anyhow::bail!(
                "Unknown storage backend: {}. Use 'sqlite', 'etcd', or 'redis'.",
                other
            );
        }
    };
    let (transformers, reload_controller) = match &args.encryption_provider_config {
        Some(path) => {
            let (handle, controller) =
                kubernetes_rs_api_server::encryption_reload::load_transformers(
                    path,
                    args.encryption_provider_config_automatic_reload,
                )?;
            (Some(handle), controller)
        }
        // EtcdOptions.Validate (etcd.go:115).
        None if args.encryption_provider_config_automatic_reload => anyhow::bail!(
            "--encryption-provider-config-automatic-reload must be set with --encryption-provider-config"
        ),
        None => (None, None),
    };
    let mut storage = StorageBackend::new_with_options(
        storage_config,
        args.etcd_compaction_interval,
        transformers,
    )
    .await?
    // The embedded api-server does not start without its etcd.
    .wait_for_etcd()
    .await?;
    if args.in_process_bus {
        storage.enable_event_bus();
        info!("In-process watch event bus: ENABLED (internal consumers use the fast path)");
    } else {
        info!("In-process watch event bus: disabled (native backend watches)");
    }
    let storage = Arc::new(storage);

    info!("Storage initialized, starting components...");

    // --- API Server ---
    // `validateClusterIPFlags`: refuse to start on a bad range.
    let service_ranges =
        kubernetes_rs_api_server::registry::core::service::ipranges::ServiceIpRanges::parse(
            &args.service_cluster_ip_range,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
    // Thread --event-ttl to every in-process EventRecorder (#3026).
    kubernetes_rs_storage::event_recorder::set_process_event_ttl(args.event_ttl);
    let api_storage = storage.clone();
    // The embedded components authenticate to the embedded api-server with its
    // loopback token (`system:apiserver`, `system:masters`): they are one
    // process and one trust domain with it, like upstream's in-process
    // controllers on `LoopbackClientConfig`.
    let loopback_token = Some(kubernetes_rs_api_server::new_loopback_token());
    let mut api_config = kubernetes_rs_api_server::ApiServerConfig {
        bind_address: args.bind_address.clone(),
        loopback_token: loopback_token.clone(),
        tls: args.tls,
        tls_cert_file: args.tls_cert_file.clone(),
        tls_key_file: args.tls_key_file.clone(),
        tls_self_signed: args.tls,
        tls_san: args.tls_san.clone(),
        client_ca_file: args.client_ca_file.clone(),
        service_cluster_ip_range: args.service_cluster_ip_range.clone(),
        enable_aggregator_routing: args.enable_aggregator_routing,
        event_ttl: args.event_ttl,
        service_account: args.service_account.to_options(),
        authorization_mode: args.authorization.authorization_mode.clone(),
        authorization_policy_file: args.authorization.authorization_policy_file.clone(),
        authorization_webhook: args.authorization.webhook.clone(),
        authorization_config: args.authorization.authorization_config.clone(),
        authorization_legacy_flags_set: args.authorization.legacy_flags_set,
        request_header: args.request_header.clone(),
        ..Default::default()
    };
    // kube-aggregator apiserver.go:297-307: a bad pair stops startup.
    kubernetes_rs_api_server::handlers::aggregator::install_proxy_client_certs(
        args.proxy_client_cert_file.as_deref(),
        args.proxy_client_key_file.as_deref(),
    )?;
    let prepared_tls = kubernetes_rs_api_server::prepare_tls_for_config(&api_config)?;
    let cm_ca_pem = prepared_tls
        .as_ref()
        .and_then(|prepared| prepared.ca_cert_pem().map(str::to_string));
    api_config.prepared_tls = prepared_tls;
    let api_stop = kubernetes_rs_api_server::lifecycle::LifecycleSignal::new("Stop");
    api_config.stop = api_stop.clone();
    api_config.shutdown = shutdown;
    if let Some(controller) = reload_controller {
        kubernetes_rs_api_server::encryption_reload::register_post_start_hook(
            kubernetes_rs_api_server::post_start_hooks::global(),
            controller,
            api_stop.clone(),
        );
    }
    let api_handle = tokio::spawn(async move {
        kubernetes_rs_api_server::run(api_storage, api_config)
            .await
            .inspect_err(|e| error!("API server error: {}", e))
    });

    // Give API server a moment to bind before starting clients. After a stop
    // signal there is nothing to start them for.
    tokio::select! {
        _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {}
        _ = shutdown_ctx.cancelled() => {
            return serve_until_shutdown(api_handle, shutdown_ctx.cancelled(), api_stop).await;
        }
    }

    // Embedded clients (scheduler, controller-manager, DNS) reach the
    // api-server over loopback, matching the trust boundary the compose path
    // enforces: only the api-server touches storage (#1128). The self-signed
    // loopback cert is not verified. The port is derived from the api-server
    // bind address; fall back to 6443.
    let api_port = args
        .bind_address
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(6443);
    let loopback_url = format!("https://127.0.0.1:{api_port}");

    // `kubeadm init`'s bindings for the generated administrator and kubelet
    // client certificates.
    if let Some(pki) = &generated_pki {
        let admin = kubeconfig_client(&pki.path("admin.conf"))?;
        let super_admin = kubeconfig_client(&pki.path("super-admin.conf"))?;
        tokio::spawn(async move {
            if let Err(e) = admin_rbac::ensure(&admin, &super_admin).await {
                error!("Administrator RBAC: {e}");
            }
        });
    }

    // --- Scheduler ---
    let sched_client = Arc::new(
        kubernetes_rs_client::http::ApiClient::new(
            &loopback_url,
            args.tls,
            loopback_token.clone(),
        )?
        // `rest.SetKubernetesDefaults`: the component's default User-Agent.
        .with_default_user_agent(
            kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
        )
        // Upstream's scheduler is its own process and cancels its context on
        // the stop signal (cmd/kube-scheduler/app/server.go:151-156): its
        // requests and watches end, and do not hold up the api-server.
        .with_context(shutdown_ctx.clone()),
    );
    info!("Scheduler reading cluster state from embedded api-server at {loopback_url}");
    let sched_stop = shutdown_ctx.clone();
    tokio::spawn(async move {
        if let Err(e) =
            kubernetes_rs_scheduler::run_with_api(sched_client, sched_config, sched_stop).await
        {
            error!("Scheduler error: {}", e);
        }
    });

    // --- Controller Manager ---
    // The HPA metrics client talks to the in-process api-server over loopback
    // with the same credential as the other embedded clients.
    let metrics_config = Some(
        kubernetes_rs_controller_manager::controllers::hpa_metrics_client::HttpMetricsConfig {
            api_server_url: loopback_url.clone(),
            ca_pem: None,
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
            token: loopback_token.clone(),
            insecure_skip_tls_verify: true,
            api_client: None,
        },
    );
    // `--csi-attacher DRIVER=SOCKET`, same spec as the standalone binary (#3128).
    let csi_attachers = args
        .csi_attachers
        .iter()
        .map(|spec| {
            spec.split_once('=')
                .map(|(d, s)| (d.to_string(), s.to_string()))
                .ok_or_else(|| {
                    anyhow::anyhow!("--csi-attacher {spec:?}: expected <driver-name>=<socket path>")
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cm_config = kubernetes_rs_controller_manager::ControllerManagerConfig {
        // kubeadm's `--use-service-account-credentials=true`. Tokens can only
        // be issued with a signing key.
        use_service_account_credentials: args
            .service_account
            .service_account_signing_key_file
            .is_some(),
        node_lifecycle: Default::default(),
        csr_signing: Default::default(),
        controllers: args.controllers.clone(),
        concurrent_syncs: Default::default(),
        // The all-in-one has no `--enable-garbage-collector`; upstream default.
        enable_garbage_collector: true,
        csr_sar_reviewer: None,
        sync_interval: args.sync_interval,
        hpa: Default::default(),
        node_eviction: Default::default(),
        attach_detach: Default::default(),
        endpoints: args.endpoint_flags.endpoints_options(),
        endpointslice: args.endpoint_flags.endpointslice_options(),
        endpointslice_mirroring: args.endpoint_flags.mirroring_options(),
        // `newPersistentVolumeBinderController` (core.go:322-325): a bad
        // recycler template aborts startup.
        pv_recycler,
        pv_dynamic_provisioning: args.enable_dynamic_provisioning,
        sync_periods: Default::default(),
        metrics_config,
        ca_cert_pem: cm_ca_pem,
        // `startNodeIpamController` (app/core.go:106): node IPAM runs only with
        // `--allocate-node-cidrs`, exactly as the standalone controller-manager.
        node_ipam,
        csi_attachers,
        bootstrap_signer_controller: args.bootstrap_signer_controller,
        selinux_warning_controller: args.selinux_warning_controller,
        terminated_pod_gc_threshold:
            kubernetes_rs_controller_manager::controllers::podgc::DEFAULT_TERMINATED_POD_GC_THRESHOLD,
        token_cleaner_controller: args.token_cleaner_controller,
        service_cluster_ip_range: args.service_cluster_ip_range.clone(),
        legacy_sa_token_clean_up_period:
            kubernetes_rs_controller_manager::controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEAN_UP_PERIOD,
        // The all-in-one binary hands the api-server's signing key to the
        // controller-manager, as kube-controller-manager's
        // `--service-account-private-key-file` (service_accounts.go:47-77).
        service_account_private_key_file: args
            .service_account
            .service_account_signing_key_file
            .as_ref()
            .map(std::path::PathBuf::from),
    };
    // The controller-manager reaches cluster state through the embedded
    // api-server over the same loopback client as scheduler/DNS (#1128),
    // rather than the StorageBackend directly.
    let cm_client = Arc::new(
        kubernetes_rs_client::http::ApiClient::new(
            &loopback_url,
            args.tls,
            loopback_token.clone(),
        )?
        // The SKELETON: `run_with_api` clones it once per controller and
        // each clone gets its own limiter at this QPS/burst
        // (`clientbuilder/client_builder.go:40-47`).
        .with_rate_limit(args.kube_api_qps, args.kube_api_burst)
        // `rest.SetKubernetesDefaults`; each controller's clone appends
        // its name (`AddUserAgent`).
        .with_default_user_agent(
            kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
        )
        // As the scheduler's. kube-controller-manager installs no signal
        // handler (cmd/kube-controller-manager/app/controllermanager.go:136),
        // so the signal ends its process and with it its connections.
        .with_context(shutdown_ctx.clone()),
    );
    // The embedded controller-manager's flags, as `/configz` reports them.
    let mut cm_args = <kubernetes_rs_controller_manager::cli::Args as clap::Parser>::parse_from([
        "kube-controller-manager",
    ]);
    cm_args.controllers = args.controllers.clone();
    cm_args.cloud_provider = Some(args.cloud_provider.clone());
    // The embedded controller-manager does not campaign for a Lease.
    cm_args.leader_elect = Some(false);
    cm_args.endpoint_flags = args.endpoint_flags.clone();
    cm_args.kube_api_qps = args.kube_api_qps;
    cm_args.kube_api_burst = args.kube_api_burst;
    cm_args.use_service_account_credentials = Some(
        args.service_account
            .service_account_signing_key_file
            .is_some(),
    );
    cm_args.service_account_private_key_file = args
        .service_account
        .service_account_signing_key_file
        .clone();
    cm_args.allocate_node_cidrs = args.allocate_node_cidrs;
    cm_args.cluster_cidr = args.cluster_cidr.clone();
    cm_args.node_cidr_mask_size = args.node_cidr_mask_size;
    cm_args.node_cidr_mask_size_ipv4 = args.node_cidr_mask_size_ipv4;
    cm_args.node_cidr_mask_size_ipv6 = args.node_cidr_mask_size_ipv6;
    cm_args.service_cluster_ip_range = Some(args.service_cluster_ip_range.clone());
    cm_args.sync_period_volume_flags.enable_hostpath_provisioner = args.enable_hostpath_provisioner;
    cm_args.sync_period_volume_flags.enable_dynamic_provisioning = args.enable_dynamic_provisioning;
    cm_args.pv_recycler_minimum_timeout_nfs = args.pv_recycler_minimum_timeout_nfs;
    cm_args.pv_recycler_pod_template_filepath_nfs =
        args.pv_recycler_pod_template_filepath_nfs.clone();
    cm_args.pv_recycler_increment_timeout_nfs = args.pv_recycler_increment_timeout_nfs;
    cm_args.pv_recycler_pod_template_filepath_hostpath =
        args.pv_recycler_pod_template_filepath_hostpath.clone();
    cm_args.pv_recycler_minimum_timeout_hostpath = args.pv_recycler_minimum_timeout_hostpath;
    cm_args.pv_recycler_timeout_increment_hostpath = args.pv_recycler_timeout_increment_hostpath;
    info!("Controller manager reading cluster state from embedded api-server at {loopback_url}");
    // API mode has no leader election: /healthz serves the ping fallback until
    // the controllers are built.
    let cm_healthz = MutableHealthzHandler::new(Vec::new());
    spawn_controller_manager_secure_serving(
        controller_manager_secure_serving(
            args.controller_manager_metrics_port,
            args.client_ca_file.as_deref(),
            generated_pki
                .as_ref()
                .map(|pki| pki.path("admin.conf"))
                .as_deref(),
        ),
        // The standalone controller-manager's mux (`NewBaseHandler`,
        // staging/src/k8s.io/controller-manager/app/serve.go, and
        // cmd/kube-controller-manager/app/controllermanager.go:214-234);
        // `--profiling` keeps its default, on.
        kubernetes_rs_controller_manager::cli::secure_app(
            None,
            kubernetes_rs_controller_manager::controllers::metrics_handler(),
            effective_version,
            flags,
            cm_healthz.clone(),
            kubernetes_rs_controller_manager::component_config::component_config(&cm_args),
        ),
    )?;
    tokio::spawn(async move {
        if let Err(e) = kubernetes_rs_controller_manager::run_with_api_and_healthz(
            cm_client,
            cm_config,
            Some(cm_healthz),
        )
        .await
        {
            error!("Controller manager error: {}", e);
        }
    });

    // Pod networking is provided entirely by the CNI plugin (via the
    // kubelet's CRI backend); kubernetes-rs runs no in-process network stack.

    // --- Kubelet ---
    let kubelet_storage = storage.clone();
    let kubelet_config = kubernetes_rs_kubelet::KubeletConfig {
        node_name: args.node_name.clone(),
        volume_dir: args.volume_dir,
        cluster_dns: args.cluster_dns,
        cluster_domain: "cluster.local".to_string(),
        resolv_conf: args.resolv_conf,
        network: args.network,
        sync_interval: args.kubelet_sync_interval,
        metrics_port: 10250,
        node_ip: args.node_ip.clone(),
        cloud_provider: args.cloud_provider.clone(),
        hostname_override: args.hostname_override.clone(),
        service_account: args.service_account.to_options(),
        kubernetes_service_host: args
            .kubernetes_service_host
            .clone()
            .or_else(|| std::env::var("KUBERNETES_SERVICE_HOST_OVERRIDE").ok())
            .unwrap_or_else(|| service_ranges.api_server_service_ip().to_string()),
    };
    tokio::spawn(async move {
        if let Err(e) = kubernetes_rs_kubelet::run(kubelet_storage, kubelet_config).await {
            error!("Kubelet error: {}", e);
        }
    });

    // --- Kube-proxy ---
    if !args.disable_proxy {
        let proxy_storage = storage.clone();
        let proxy_config = kubernetes_rs_kube_proxy::KubeProxyConfig {
            node_name: args.node_name,
            sync_interval: args.proxy_sync_interval,
            // kube-proxy's `platformApplyDefaults` (server_linux.go:61-64).
            detect_local_mode: kubernetes_rs_kube_proxy::config::LOCAL_MODE_CLUSTER_CIDR
                .to_string(),
            detect_local_cluster_cidrs: kube_proxy_cluster_cidrs(args.cluster_cidr.as_deref()),
            // The all-in-one binary is a single node in a single network
            // namespace: there is no peer pod CIDR to route to and no per-node
            // conflist to derive, so the node-network agent stays off and the
            // image's cluster-wide CNI config keeps applying (#1691).
            node_net: None,
            // MetricsBindAddress default (defaults.go:52-56).
            metrics_bind_address:
                kubernetes_rs_kube_proxy::serve_metrics::default_metrics_bind_address(""),
            nodeport_addresses: Vec::new(),
            localhost_nodeports: true,
            ..Default::default()
        };
        tokio::spawn(async move {
            if let Err(e) = kubernetes_rs_kube_proxy::run(proxy_storage, proxy_config).await {
                error!("Kube-proxy error: {}", e);
            }
        });
    } else {
        info!("Kube-proxy disabled");
    }

    info!("All components started");

    // The API server task blocks on its listener — wait for it or ctrl-c
    serve_until_shutdown(api_handle, shutdown_ctx.cancelled(), api_stop).await?;

    Ok(())
}

/// Wait for the api-server to stop or for the stop signal. On the signal, stop
/// the api-server and wait for its `[graceful-termination]` sequence
/// (genericapiserver.go:525-700): the pre-shutdown hooks while it still serves,
/// then the drain of the requests in flight. Its error is `Run`'s.
async fn serve_until_shutdown(
    mut api_handle: tokio::task::JoinHandle<Result<()>>,
    stop: impl std::future::Future<Output = ()>,
    api_stop: kubernetes_rs_api_server::lifecycle::LifecycleSignal,
) -> Result<()> {
    tokio::select! {
        result = &mut api_handle => result?,
        _ = stop => {
            info!("Received shutdown signal, stopping kubernetes-rs");
            api_stop.signal();
            api_handle.await?
        }
    }
}

/// The recycler plugin config the `--pv-recycler-*` flags describe, built as
/// `newPersistentVolumeBinderController` (`cmd/kube-controller-manager/app/core.go:322-325`)
/// probes the volume plugins; failure aborts startup.
/// kube-proxy's `DetectLocal.ClusterCIDRs` from `--cluster-cidr`.
fn kube_proxy_cluster_cidrs(cluster_cidr: Option<&str>) -> Vec<String> {
    cluster_cidr
        .unwrap_or_default()
        .split(',')
        .filter(|c| !c.is_empty())
        .map(str::to_string)
        .collect()
}

/// Node-IPAM configuration from the all-in-one flags, or `None` when
/// `--allocate-node-cidrs` is off. Same resolution as the standalone
/// controller-manager's `node_ipam_params` (`crates/controller-manager/src/cli.rs`),
/// i.e. upstream `startNodeIpamController` (`app/core.go:106`) +
/// `NodeIPAMControllerOptions.Validate`.
fn node_ipam_config(
    args: &Args,
) -> anyhow::Result<Option<kubernetes_rs_controller_manager::controllers::node_ipam::NodeIpamConfig>>
{
    use kubernetes_rs_controller_manager::controllers::node_ipam::{
        NodeCidrMaskSizes, NodeIpamConfig,
    };
    if !args.allocate_node_cidrs {
        return Ok(None);
    }
    let cidr = args.cluster_cidr.as_deref().ok_or_else(|| {
        anyhow::anyhow!("--cluster-cidr is required when --allocate-node-cidrs is set")
    })?;
    NodeIpamConfig::from_flags(
        cidr,
        NodeCidrMaskSizes {
            general: args.node_cidr_mask_size,
            ipv4: args.node_cidr_mask_size_ipv4,
            ipv6: args.node_cidr_mask_size_ipv6,
        },
        Some(&args.service_cluster_ip_range),
    )
    .map(Some)
    .map_err(|e| anyhow::anyhow!(e))
}

fn recycler_config_from_args(
    args: &Args,
) -> anyhow::Result<kubernetes_rs_controller_manager::controllers::pv_recycler::RecyclerConfig> {
    use kubernetes_rs_controller_manager::controllers::pv_recycler::{
        PersistentVolumeRecyclerConfiguration, RecyclerConfig,
    };
    RecyclerConfig::from_configuration(&PersistentVolumeRecyclerConfiguration {
        minimum_timeout_nfs: args.pv_recycler_minimum_timeout_nfs,
        pod_template_file_path_nfs: args.pv_recycler_pod_template_filepath_nfs.clone(),
        increment_timeout_nfs: args.pv_recycler_increment_timeout_nfs,
        minimum_timeout_host_path: args.pv_recycler_minimum_timeout_hostpath,
        pod_template_file_path_host_path: args.pv_recycler_pod_template_filepath_hostpath.clone(),
        increment_timeout_host_path: args.pv_recycler_timeout_increment_hostpath,
    })
    .map(|c| c.with_host_path_provisioning(args.enable_hostpath_provisioner))
    .map_err(|e| {
        anyhow::anyhow!(
            "failed to probe volume plugins when starting persistentvolume controller: {e}"
        )
    })
}

#[cfg(test)]
mod pv_recycler_flag_tests {
    use super::*;

    #[test]
    fn endpoint_flags_reach_the_controller_options() {
        let a = Args::try_parse_from([
            "kubernetes-rs",
            "--concurrent-endpoint-syncs=7",
            "--endpoint-updates-batch-period=2s",
            "--concurrent-service-endpoint-syncs=9",
            "--endpointslice-updates-batch-period=3s",
            "--max-endpoints-per-slice=50",
        ])
        .unwrap();
        let endpoints = a.endpoint_flags.endpoints_options();
        assert_eq!(endpoints.concurrent_syncs, 7);
        assert_eq!(endpoints.batch_period, std::time::Duration::from_secs(2));
        let slices = a.endpoint_flags.endpointslice_options();
        assert_eq!(slices.concurrent_syncs, 9);
        assert_eq!(slices.batch_period, std::time::Duration::from_secs(3));
        assert_eq!(slices.max_endpoints_per_slice, 50);
    }

    /// `persistentvolumebindercontroller.go:37-42` names; defaults
    /// `config/v1alpha1/defaults.go:81-92` (hostPath increment flag is
    /// `--pv-recycler-timeout-increment-hostpath`).
    #[test]
    fn recycler_flags_parse_with_upstream_names_and_defaults() {
        let a = Args::try_parse_from(["kubernetes-rs"]).unwrap();
        assert_eq!(a.pv_recycler_minimum_timeout_nfs, 300);
        assert_eq!(a.pv_recycler_increment_timeout_nfs, 30);
        assert_eq!(a.pv_recycler_minimum_timeout_hostpath, 60);
        assert_eq!(a.pv_recycler_timeout_increment_hostpath, 30);
        assert_eq!(a.pv_recycler_pod_template_filepath_nfs, "");
        assert_eq!(a.pv_recycler_pod_template_filepath_hostpath, "");
        let a = Args::try_parse_from([
            "kubernetes-rs",
            "--pv-recycler-minimum-timeout-nfs=1",
            "--pv-recycler-increment-timeout-nfs=2",
            "--pv-recycler-minimum-timeout-hostpath=3",
            "--pv-recycler-timeout-increment-hostpath=4",
            "--pv-recycler-pod-template-filepath-nfs=/a",
            "--pv-recycler-pod-template-filepath-hostpath=/b",
        ])
        .unwrap();
        assert_eq!(a.pv_recycler_minimum_timeout_nfs, 1);
        assert_eq!(a.pv_recycler_increment_timeout_nfs, 2);
        assert_eq!(a.pv_recycler_minimum_timeout_hostpath, 3);
        assert_eq!(a.pv_recycler_timeout_increment_hostpath, 4);
        assert_eq!(a.pv_recycler_pod_template_filepath_nfs, "/a");
        assert_eq!(a.pv_recycler_pod_template_filepath_hostpath, "/b");
    }

    #[test]
    fn an_unknown_controller_name_is_rejected() {
        let a = Args::try_parse_from(["kubernetes-rs", "--controllers=*,nope"]).unwrap();
        let err = validate_controllers(&a).unwrap_err().to_string();
        assert!(err.contains("nope"), "{err}");
    }

    #[test]
    fn recycler_timeouts_reach_config() {
        let a = Args::try_parse_from([
            "kubernetes-rs",
            "--pv-recycler-minimum-timeout-nfs=11",
            "--pv-recycler-timeout-increment-hostpath=7",
        ])
        .unwrap();
        let c = recycler_config_from_args(&a).unwrap();
        assert_eq!(c.nfs.recycler_minimum_timeout, 11);
        assert_eq!(c.host_path.recycler_timeout_increment, 7);
    }

    /// core.go:324's wrapper around the plugin probe error.
    #[test]
    fn bad_template_file_aborts_startup() {
        let a = Args::try_parse_from([
            "kubernetes-rs",
            "--pv-recycler-pod-template-filepath-nfs=/nonexistent/pod.yaml",
        ])
        .unwrap();
        let err = recycler_config_from_args(&a).unwrap_err();
        assert!(err.to_string().starts_with(
            "failed to probe volume plugins when starting persistentvolume controller: failed to read file path /nonexistent/pod.yaml: "
        ), "{err}");
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use kubernetes_rs_api_server::lifecycle::LifecycleSignal;

    /// The stop signal reaches the api-server, and the process waits for its
    /// graceful termination (genericapiserver.go:525-700).
    #[tokio::test]
    async fn the_stop_signal_waits_for_the_api_server_to_terminate() {
        let api_stop = LifecycleSignal::new("Stop");
        let stopped = api_stop.clone();
        let drained = LifecycleSignal::new("Drained");
        let drain = drained.clone();
        let api = tokio::spawn(async move {
            stopped.signaled().await;
            drain.signaled().await;
            Ok(())
        });
        let run = tokio::spawn(serve_until_shutdown(
            api,
            std::future::ready(()),
            api_stop.clone(),
        ));
        api_stop.signaled().await;
        tokio::task::yield_now().await;
        assert!(!run.is_finished());
        drained.signal();
        run.await.unwrap().unwrap();
    }

    /// `Run`'s error, e.g. a failed pre-shutdown hook
    /// (genericapiserver.go:715-719), is the process's.
    #[tokio::test]
    async fn an_api_server_error_fails_the_process() {
        let api = tokio::spawn(async { Err(anyhow::anyhow!("boom")) });
        let err = serve_until_shutdown(api, std::future::ready(()), LifecycleSignal::new("Stop"))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "boom");
    }

    #[test]
    fn shutdown_flags_reach_the_api_server() {
        let parse = |args: &[&str]| {
            Args::try_parse_from(std::iter::once("kubernetes-rs").chain(args.iter().copied()))
                .unwrap()
        };
        let c = shutdown_config(&parse(&[
            "--shutdown-delay-duration=2s",
            "--shutdown-send-retry-after",
            "--shutdown-watch-termination-grace-period=3s",
        ]))
        .unwrap();
        assert_eq!(c.delay_duration, std::time::Duration::from_secs(2));
        assert!(c.send_retry_after);
        assert_eq!(
            c.watch_termination_grace_period,
            std::time::Duration::from_secs(3)
        );
        assert_eq!(c.timeout, std::time::Duration::from_secs(60));
        let err = shutdown_config(&parse(&["--shutdown-delay-duration=-1s"])).unwrap_err();
        assert_eq!(
            err.to_string(),
            "--shutdown-delay-duration can not be negative value"
        );
    }
}

#[cfg(test)]
mod feature_gates_flag_tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{enabled, reset_to_defaults, Feature};
    use serial_test::serial;

    fn parse(gates: &str) -> Args {
        let mut v: Vec<&str> = vec!["kubernetes-rs"];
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

    /// #3202: all-in-one accepts --scheduler-config like the standalone
    /// scheduler's --config.
    #[test]
    #[serial]
    fn scheduler_config_flag_feeds_volume_binding_args() {
        let dir = std::env::temp_dir().join(format!("aio-sched-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("c.yaml");
        std::fs::write(
            &f,
            "profiles:\n- pluginConfig:\n  - name: VolumeBinding\n    args:\n      bindTimeoutSeconds: 7\n",
        )
        .unwrap();
        let args =
            Args::try_parse_from(["kubernetes-rs", "--scheduler-config", f.to_str().unwrap()])
                .unwrap();
        let cfg = scheduler_config_from_args(&args).unwrap();
        assert_eq!(
            cfg.profiles
                .get("default-scheduler")
                .unwrap()
                .volume_bind_timeout,
            std::time::Duration::from_secs(7)
        );
        let none = scheduler_config_from_args(&parse("--scheduler-interval=3")).unwrap();
        assert_eq!(none.interval, 3);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod allow_privileged_tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn allow_privileged_flag_reaches_capabilities() {
        use kubernetes_rs_common::capabilities;
        for (argv, want) in [
            (vec!["kubernetes-rs"], false),
            (vec!["kubernetes-rs", "--allow-privileged"], true),
            (vec!["kubernetes-rs", "--allow-privileged=true"], true),
            (vec!["kubernetes-rs", "--allow-privileged=false"], false),
        ] {
            capabilities::reset_for_test();
            apply_allow_privileged(&Args::try_parse_from(argv.clone()).unwrap());
            assert_eq!(capabilities::get().allow_privileged, want, "{argv:?}");
        }
        capabilities::reset_for_test();
    }
}

#[cfg(test)]
mod min_request_timeout_tests {
    use super::*;
    use kubernetes_rs_apiserver_handlers_core::watch::{set_min_request_timeout, watch_timeout};
    use std::time::Duration;

    #[test]
    #[serial_test::serial]
    fn min_request_timeout_flag_reaches_the_watch_handler() {
        let parse = |flag| Args::try_parse_from(["kubernetes-rs", flag]).unwrap();

        apply_min_request_timeout(&parse("--min-request-timeout=7")).unwrap();
        let got = watch_timeout(None);
        set_min_request_timeout(Duration::from_secs(1800));
        assert!(
            (Duration::from_secs(7)..Duration::from_secs(14)).contains(&got),
            "{got:?}"
        );

        let err = apply_min_request_timeout(&parse("--min-request-timeout=-1")).unwrap_err();
        assert_eq!(
            err.to_string(),
            "--min-request-timeout can not be negative value"
        );
    }
}

#[cfg(test)]
mod controller_manager_metrics_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    /// #2481 item 2: the embedded controller-manager serves `GET /metrics` on
    /// `--controller-manager-metrics-port` (upstream kube-controller-manager
    /// default `ports.KubeControllerManagerPort` = 10257), 0 disables it.
    #[test]
    fn metrics_port_flag_defaults_to_10257() {
        let a = Args::try_parse_from(["kubernetes-rs"]).unwrap();
        assert_eq!(a.controller_manager_metrics_port, 10257);
        let a = Args::try_parse_from(["kubernetes-rs", "--controller-manager-metrics-port", "0"])
            .unwrap();
        assert_eq!(a.controller_manager_metrics_port, 0);
    }

    /// An api-server that is not ready for the first configmap lookup, has no
    /// RBAC binding for the second and denies every SubjectAccessReview.
    async fn fake_apiserver() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let lookups = Arc::new(AtomicUsize::new(0));
        let seen = lookups.clone();
        let app = axum::Router::new().fallback(
            move |method: axum::http::Method, body: axum::body::Bytes| {
                let seen = seen.clone();
                async move {
                    use axum::response::IntoResponse;
                    if method == axum::http::Method::GET {
                        let status = match seen.fetch_add(1, Ordering::SeqCst) {
                            0 => axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            1 => axum::http::StatusCode::FORBIDDEN,
                            _ => axum::http::StatusCode::NOT_FOUND,
                        };
                        return status.into_response();
                    }
                    let mut review: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    review["status"] = serde_json::json!({"allowed": false});
                    axum::Json(review).into_response()
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (addr, lookups)
    }

    fn kubeconfig(dir: &std::path::Path, server: std::net::SocketAddr) -> String {
        let path = dir.join("kubeconfig");
        std::fs::write(
            &path,
            format!(
                "apiVersion: v1\nkind: Config\ncurrent-context: c\n\
                 clusters:\n- name: c\n  cluster:\n    server: http://{server}\n\
                 users:\n- name: u\n  user: {{}}\n\
                 contexts:\n- name: c\n  context:\n    cluster: c\n    user: u\n"
            ),
        )
        .unwrap();
        path.to_str().unwrap().to_string()
    }

    /// #2481: the secure port is TLS; `/healthz` is always allowed and
    /// `/metrics` is not for an anonymous caller. The delegation lookup that
    /// fails while the api-server starts is retried.
    #[tokio::test]
    async fn secure_port_guards_metrics() {
        let (apiserver, lookups) = fake_apiserver().await;
        let dir = tempfile::tempdir().unwrap();
        let kubeconfig = kubeconfig(dir.path(), apiserver);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut serving =
            controller_manager_secure_serving(addr.port(), None, Some(kubeconfig.as_str()));
        serving.secure_serving.listener = Some(listener);
        serving.authentication.in_cluster_lookup_retry = Some(std::time::Duration::from_millis(10));
        let mux = kubernetes_rs_controller_manager::cli::secure_app(
            None,
            axum::routing::get(|| async { "cm_marker 1\n" }),
            kubernetes_rs_common::compatibility::EffectiveVersion::from_string("1.35", "", "")
                .unwrap(),
            Default::default(),
            MutableHealthzHandler::new(Vec::new()),
            serde_json::Value::Null,
        );
        let _handle = serving.serve(mux).await.unwrap();
        assert!(lookups.load(Ordering::SeqCst) >= 3);
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .unwrap();
        let status = |path: &'static str| {
            let request = client.get(format!("https://{addr}{path}"));
            async move { request.send().await.unwrap().status().as_u16() }
        };
        assert_eq!(status("/healthz").await, 200);
        assert_eq!(status("/metrics").await, 403);
    }

    /// A lookup that a later attempt cannot fix fails instead of being retried.
    #[tokio::test]
    async fn permanent_lookup_error_is_not_retried() {
        let err = lookup_failure(axum::http::StatusCode::BAD_REQUEST).await;
        assert!(err.contains("request-header-client-ca-file"), "{err}");
    }

    /// A 403 that outlasts the RBAC bootstrap fails too.
    #[tokio::test]
    async fn forbidden_lookup_is_retried_for_a_bounded_time() {
        let err = lookup_failure(axum::http::StatusCode::FORBIDDEN).await;
        assert!(err.contains("request-header-client-ca-file"), "{err}");
    }

    /// The error of serving against an api-server that always answers `status`.
    async fn lookup_failure(status: axum::http::StatusCode) -> String {
        let app = axum::Router::new().fallback(move || async move { status });
        let apiserver = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = apiserver.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(apiserver, app).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        let kubeconfig = kubeconfig(dir.path(), server);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut serving = controller_manager_secure_serving(port, None, Some(kubeconfig.as_str()));
        serving.secure_serving.listener = Some(listener);
        serving.authentication.in_cluster_lookup_retry = Some(std::time::Duration::from_millis(10));
        serving.authentication.in_cluster_lookup_forbidden_timeout =
            std::time::Duration::from_millis(50);
        let served = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            serving.serve(axum::Router::new()),
        )
        .await
        .expect("the lookup is retried without end");
        served.err().expect("serving fails")
    }

    /// A port that cannot be listened on stops the process from starting.
    #[tokio::test]
    async fn listener_error_is_fatal() {
        let taken = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
        let port = taken.local_addr().unwrap().port();
        let serving = controller_manager_secure_serving(port, None, None);
        let err = spawn_controller_manager_secure_serving(serving, axum::Router::new())
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to create listener"), "{err}");
    }
}

#[cfg(test)]
mod kube_proxy_cidr_tests {
    use super::*;

    #[test]
    fn cluster_cidr_is_unset_by_default() {
        let a = Args::try_parse_from(["kubernetes-rs"]).unwrap();
        assert!(a.cluster_cidr.is_none());
    }

    /// `--cluster-cidr` is the pod CIDRs, as kube-proxy's.
    #[test]
    fn cluster_cidr_is_the_pod_cidrs_of_local_detection() {
        assert_eq!(
            kube_proxy_cluster_cidrs(Some("10.244.0.0/16,fd00::/56")),
            ["10.244.0.0/16", "fd00::/56"]
        );
        assert!(kube_proxy_cluster_cidrs(None).is_empty());
    }
}

#[cfg(test)]
mod node_ipam_flag_tests {
    use super::*;

    fn parse(extra: &[&str]) -> Args {
        let mut v = vec!["kubernetes-rs"];
        v.extend_from_slice(extra);
        Args::try_parse_from(v).unwrap()
    }

    #[test]
    fn off_by_default() {
        assert!(node_ipam_config(&parse(&[])).unwrap().is_none());
        // A cluster CIDR alone (kube-proxy's use of the flag) does not enable it.
        let a = parse(&["--cluster-cidr", "10.244.0.0/16"]);
        assert!(node_ipam_config(&a).unwrap().is_none());
    }

    #[test]
    fn allocate_requires_cluster_cidr() {
        let err = node_ipam_config(&parse(&["--allocate-node-cidrs"])).unwrap_err();
        assert_eq!(
            err.to_string(),
            "--cluster-cidr is required when --allocate-node-cidrs is set"
        );
    }

    #[test]
    fn enabled_with_cluster_cidr() {
        for flag in ["--allocate-node-cidrs", "--allocate-node-cidrs=true"] {
            let a = parse(&[flag, "--cluster-cidr", "10.244.0.0/16"]);
            assert!(node_ipam_config(&a).unwrap().is_some(), "{flag}");
        }
        let a = parse(&[
            "--allocate-node-cidrs=false",
            "--cluster-cidr",
            "10.244.0.0/16",
        ]);
        assert!(node_ipam_config(&a).unwrap().is_none());
    }

    #[test]
    fn invalid_cluster_cidr_is_rejected() {
        let a = parse(&["--allocate-node-cidrs", "--cluster-cidr", "not-a-cidr"]);
        assert!(node_ipam_config(&a).is_err());
    }
}

#[cfg(test)]
mod worker_threads_tests {
    use super::*;

    #[test]
    fn caps_many_core_hosts() {
        assert_eq!(
            default_worker_threads(None, 24),
            Some(MAX_DEFAULT_WORKER_THREADS)
        );
        assert_eq!(
            default_worker_threads(None, MAX_DEFAULT_WORKER_THREADS + 1),
            Some(MAX_DEFAULT_WORKER_THREADS)
        );
    }

    #[test]
    fn small_hosts_use_every_cpu() {
        assert_eq!(default_worker_threads(None, 1), Some(1));
        assert_eq!(default_worker_threads(None, 0), Some(1));
        assert_eq!(
            default_worker_threads(None, MAX_DEFAULT_WORKER_THREADS),
            Some(MAX_DEFAULT_WORKER_THREADS)
        );
    }

    #[test]
    fn env_override_is_left_to_tokio() {
        assert_eq!(default_worker_threads(Some("64".into()), 4), None);
        assert_eq!(default_worker_threads(Some("".into()), 4), None);
    }
}

#[cfg(test)]
mod selinux_warning_controller_flag_tests {
    use super::*;

    /// The flag defaults to off, matching upstream's
    /// `isDisabledByDefault: true` (cmd/kube-controller-manager/app/core.go:1107).
    #[test]
    fn defaults_to_false() {
        let a = Args::try_parse_from(["kubernetes-rs"]).unwrap();
        assert!(!a.selinux_warning_controller);
    }

    /// The flag opts the embedded controller in — same spelling and default
    /// as the standalone controller-manager binary. `cm_config` is built from
    /// these args (`selinux_warning_controller: args.selinux_warning_controller`).
    #[test]
    fn flag_opts_in() {
        let a = Args::try_parse_from(["kubernetes-rs", "--selinux-warning-controller"]).unwrap();
        assert!(a.selinux_warning_controller);
    }
}

#[cfg(test)]
mod default_authorization_tests {
    use super::*;

    fn parse(argv: &[&str]) -> Args {
        let matches = command().try_get_matches_from(argv).unwrap();
        <Args as clap::FromArgMatches>::from_arg_matches(&matches).unwrap()
    }

    /// kubeadm's chain unless told otherwise.
    #[test]
    fn node_and_rbac_by_default() {
        let args = parse(&["kubernetes-rs"]);
        assert_eq!(args.authorization.authorization_mode, ["Node", "RBAC"]);
        let args = parse(&["kubernetes-rs", "--authorization-mode=AlwaysAllow"]);
        assert_eq!(args.authorization.authorization_mode, ["AlwaysAllow"]);
    }
}
