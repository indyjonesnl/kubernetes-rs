pub mod canary;
mod changes;
pub mod config;
pub mod conntrack;
pub mod conntrack_sysctl;
pub mod endpoints_map;
pub mod endpointslice_cache;
mod informers;
pub mod iptables;
mod iptables_wait;
pub mod ipvs;
mod lifecycle_events;
pub mod linebuffer;
pub mod localdetector;
pub mod nfacct;
pub mod nftables;
pub mod node_ips;
pub mod node_manager;
pub mod node_net;
mod node_topology;
pub mod nodeport_addresses;
pub mod platform;
pub mod proxier_rules;
pub mod proxy;
pub mod runner;
pub mod serve_metrics;
pub mod service_health;
pub mod service_map;
pub mod topology;

use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_client::reflector::{ApiListWatch, ListWatch};
use kubernetes_rs_common::resources::{EndpointSlice, Node, Service};
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_storage::{Storage, StorageBackend};
use proxy::KubeProxy;
use std::sync::Arc;
use tracing::{info, warn};

/// Configuration for the kube-proxy component.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KubeProxyConfig {
    /// `--init-only` (options.go `InitAndExit`): do the privileged init, then exit.
    pub init_only: bool,
    pub node_name: String,
    pub sync_interval: u64,
    /// `iptables.minSyncPeriod` in nanoseconds (`time.Duration`, defaults.go:227, 1s): the
    /// minimum time between two proxier syncs (`BoundedFrequencyRunner`).
    pub min_sync_period_ns: u64,
    /// `iptables.syncPeriod` in nanoseconds (`time.Duration`, defaults.go:226, 30s): how soon
    /// a failed sync is retried (`NewBoundedFrequencyRunner`'s retry interval).
    pub sync_period_ns: u64,
    /// `bindAddress`: overrides the node's primary IP when specified.
    pub bind_address: String,
    /// When set, kube-proxy also acts as the node's network agent: it writes the
    /// CNI conflist for this node's `spec.podCIDR`, installs host-gw routes to
    /// the other nodes' pod CIDRs, and keeps cluster traffic out of the
    /// masquerade path. Upstream analogue: kindnetd (see [`node_net`]).
    pub node_net: Option<node_net::NodeNetConfig>,
    /// `MetricsBindAddress` (KubeProxyConfiguration): where the metrics/status
    /// server listens; empty disables it. Defaults per
    /// [`serve_metrics::default_metrics_bind_address`].
    pub metrics_bind_address: String,
    /// `EnableProfiling` (KubeProxyConfiguration.EnableProfiling, options.go
    /// `--profiling`): install `/debug/pprof/` and `/debug/flags/v` on the
    /// metrics server. Defaults to false.
    pub enable_profiling: bool,
    /// `--nodeport-addresses` (KubeProxyConfiguration.NodePortAddresses): CIDRs
    /// of both families; empty means all local addresses.
    pub nodeport_addresses: Vec<String>,
    /// `--iptables-localhost-nodeports` (`iptables.localhostNodePorts`, default true).
    pub localhost_nodeports: bool,
    /// `--iptables-masquerade-bit` (default 14, options.go / defaults.go).
    pub masquerade_bit: u32,
    /// `--detect-local-mode` (KubeProxyConfiguration.DetectLocalMode); empty means
    /// no local-traffic detection (`LocalModeUnspecified`).
    pub detect_local_mode: String,
    /// `DetectLocal.ClusterCIDRs` (`--cluster-cidr` / `clusterCIDR`).
    pub detect_local_cluster_cidrs: Vec<String>,
    /// `--pod-bridge-interface` (DetectLocal.BridgeInterface).
    pub pod_bridge_interface: String,
    /// `--pod-interface-name-prefix` (DetectLocal.InterfaceNamePrefix).
    pub pod_interface_name_prefix: String,
    /// `--masquerade-all` (`Linux.MasqueradeAll`).
    pub masquerade_all: bool,
    /// `ipvs.excludeCIDRs` and `winkernel.sourceVip`: nothing programs them,
    /// but the startup checks report a wrong IP family.
    pub ipvs_exclude_cidrs: Vec<String>,
    pub winkernel_source_vip: String,
}

impl Default for KubeProxyConfig {
    fn default() -> Self {
        Self {
            init_only: false,
            node_name: String::new(),
            sync_interval: 1,
            min_sync_period_ns: 1_000_000_000,
            sync_period_ns: 30_000_000_000,
            bind_address: String::new(),
            node_net: None,
            metrics_bind_address: serve_metrics::default_metrics_bind_address(""),
            enable_profiling: false,
            nodeport_addresses: Vec::new(),
            localhost_nodeports: true,
            masquerade_bit: 14,
            detect_local_mode: String::new(),
            detect_local_cluster_cidrs: Vec::new(),
            pod_bridge_interface: String::new(),
            pod_interface_name_prefix: String::new(),
            masquerade_all: false,
            ipvs_exclude_cidrs: Vec::new(),
            winkernel_source_vip: String::new(),
        }
    }
}

/// Run kube-proxy against a storage backend directly (all-in-one binary).
pub async fn run(storage: Arc<StorageBackend>, config: KubeProxyConfig) -> anyhow::Result<()> {
    run_with_diagnostics(
        storage,
        config,
        serve_metrics::DiagnosticsOptions::default(),
    )
    .await
}

/// Run kube-proxy as an api-server client: Services/EndpointSlices are
/// read through [`ApiStorage`] over REST, with no direct storage handle. Used by
/// the in-cluster compose service (host network → published api-server port).
pub async fn run_with_api(client: Arc<ApiClient>, config: KubeProxyConfig) -> anyhow::Result<()> {
    run_with_api_and_diagnostics(client, config, serve_metrics::DiagnosticsOptions::default()).await
}

/// Run with explicit diagnostic listener options.
pub async fn run_with_diagnostics(
    storage: Arc<StorageBackend>,
    config: KubeProxyConfig,
    diagnostics: serve_metrics::DiagnosticsOptions,
) -> anyhow::Result<()> {
    run_proxy(storage, None, config, diagnostics).await
}

/// Run as an API client with explicit diagnostic listener options.
pub async fn run_with_api_and_diagnostics(
    client: Arc<ApiClient>,
    config: KubeProxyConfig,
    diagnostics: serve_metrics::DiagnosticsOptions,
) -> anyhow::Result<()> {
    let storage = Arc::new(ApiStorage::new(Arc::clone(&client)));
    run_proxy(storage, Some(client), config, diagnostics).await
}

/// Port of the `watchPodCIDRs` wait in `newNodeManager`
/// (pkg/proxy/node.go:100-117): poll until the node has `spec.podCIDRs`, else
/// fail with the same two timeout errors.
async fn wait_for_node_pod_cidrs<S: Storage + Send + Sync>(
    storage: &S,
    node_name: &str,
    poll_interval: std::time::Duration,
    timeout: std::time::Duration,
) -> anyhow::Result<Vec<String>> {
    use kubernetes_rs_common::resources::Node;
    let key = format!("/registry/nodes/{node_name}");
    let deadline = tokio::time::Instant::now() + timeout;
    let mut exists;
    loop {
        let node = storage.get::<Node>(&key).await.ok();
        exists = node.is_some();
        if let Some(spec) = node.and_then(|n| n.spec) {
            if let Some(cidrs) = spec.pod_cidrs.filter(|c| !c.is_empty()) {
                return Ok(cidrs);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(poll_interval).await;
    }
    if exists {
        anyhow::bail!("timeout waiting for PodCIDR allocation on node {node_name:?}")
    } else {
        anyhow::bail!("timeout waiting for node {node_name:?} to exist")
    }
}

/// The kube-proxy sync loop, generic over the storage seam so the same iptables
/// logic runs against either a real `StorageBackend` or [`ApiStorage`].
async fn run_proxy<S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    // The informers list and watch through it when there is one.
    api: Option<Arc<ApiClient>>,
    mut config: KubeProxyConfig,
    diagnostics: serve_metrics::DiagnosticsOptions,
) -> anyhow::Result<()> {
    // validateKubeProxyIPTablesConfiguration MasqueradeBit (validation.go:94-116):
    // enforce [0, 31] here too, not only in the CLI, and before any blocking
    // startup (iptables check, NodeCIDR wait), since `1 << bit` overflows.
    if config.masquerade_bit > 31 {
        anyhow::bail!(
            "invalid iptables masquerade bit {}: must be within the range [0, 31]",
            config.masquerade_bit
        );
    }

    info!(
        "Starting kubernetes-rs Kube-proxy for node: {}",
        config.node_name
    );

    // newProxyServer (cmd/kube-proxy/app/server.go): NewNodeManager waits for
    // the node's IPs, then for its podCIDRs with NodeCIDR.
    let raw_node_ips = node_ips::wait_for_node_ips(
        storage.as_ref(),
        &config.node_name,
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(30),
    )
    .await;
    // server_linux.go:getLocalDetectors; NodeCIDR needs the node's podCIDRs, which
    // NewNodeManager waits for (node.go:100-117, 1s poll, 5m timeout).
    let node_pod_cidrs = if config.detect_local_mode == config::LOCAL_MODE_NODE_CIDR {
        wait_for_node_pod_cidrs(
            storage.as_ref(),
            &config.node_name,
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(300),
        )
        .await?
    } else {
        Vec::new()
    };
    // detectNodeIPs, the `primary` expansion and the bad-config checks.
    let detected = node_ips::detect_node_ips(&raw_node_ips, &config.bind_address);
    config.nodeport_addresses =
        node_ips::resolve_node_port_addresses(&config.nodeport_addresses, &detected);
    node_ips::check_startup_config(&config, &diagnostics, &detected, &node_pod_cidrs)?;

    // options.go:374-381 / iptables/proxier.go:257-260: with --init-only, do
    // the privileged system setup (sysctls) and exit before any proxier runs.
    if config.init_only {
        iptables::IptablesManager::new()
            .with_nodeport_addresses(&config.nodeport_addresses, config.localhost_nodeports)
            .init_only_sysctls()?;
        info!("System initialized and --init-only specified");
        return Ok(());
    }

    // iptables invocation is blocking; offload to a worker thread so the runtime
    // is not stalled even briefly during startup.
    match tokio::task::spawn_blocking(check_iptables).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            warn!("iptables check failed: {}. Some features may not work.", e);
            warn!("Kube-proxy requires iptables to be installed and accessible.");
        }
        Err(e) => {
            warn!(
                "iptables check task panicked: {}. Some features may not work.",
                e
            );
            warn!("Kube-proxy requires iptables to be installed and accessible.");
        }
    }

    // `NodeManager.OnNodeChange` (node.go:175-186): with `watchPodCIDRs`
    // (DetectLocalModeNodeCIDR) a PodCIDR change exits the process.
    if config.detect_local_mode == config::LOCAL_MODE_NODE_CIDR {
        node_manager::watch_pod_cidrs(
            Arc::clone(&storage),
            config.node_name.clone(),
            node_pod_cidrs.clone(),
            Arc::new(|code| {
                // Flush buffered log output so the "PodCIDRs changed" line
                // is not lost when the process exits (klog.FlushAndExit).
                kubernetes_rs_common::tracing::flush_and_exit(
                    kubernetes_rs_common::tracing::EXIT_FLUSH_TIMEOUT,
                    code,
                )
            }),
        );
    }
    let (local_detector_v4, _local_detector_v6) = iptables::get_local_detectors(
        &config.detect_local_mode,
        &config.detect_local_cluster_cidrs,
        &node_pod_cidrs,
        &config.pod_bridge_interface,
        &config.pod_interface_name_prefix,
    );

    let kube_proxy = Arc::new(tokio::sync::Mutex::new(
        KubeProxy::new_with_nodeport_addresses(
            Arc::clone(&storage),
            config.node_name.clone(),
            &config.nodeport_addresses,
            config.localhost_nodeports,
        )?
        .with_local_detector(local_detector_v4)
        .with_masquerade_bit(config.masquerade_bit)
        .with_masquerade_all(config.masquerade_all),
    ));
    kube_proxy
        .lock()
        .await
        .set_sync_period(std::time::Duration::from_nanos(config.sync_period_ns));
    kube_proxy
        .lock()
        .await
        .set_bind_address(&config.bind_address);

    // newProxyServer's configz registration is fatal on duplicate names and
    // stores the effective component config (server.go:189-193). Serialize the
    // native Rust config, including the separate diagnostic listener options.
    let configs = serve_metrics::config_registry();
    configs
        .register(serve_metrics::CONFIG_GROUP)
        .map_err(|error| anyhow::anyhow!("unable to register configz: {error}"))?;
    let mut effective_config = serde_json::to_value(&config)?;
    effective_config["healthzBindAddress"] = diagnostics.healthz_bind_address.clone().into();
    effective_config["bindAddressHardFail"] = diagnostics.bind_address_hard_fail.into();
    configs.set(serve_metrics::CONFIG_GROUP, effective_config)?;

    // server.go:244-245,558-561; the existing proxier programs IPv4 iptables.
    let health = serve_metrics::ProxyHealthServer::new(std::time::Duration::from_secs(
        config.sync_interval.saturating_mul(2),
    ));
    health.watch_node(Arc::clone(&storage), config.node_name.clone());
    // SyncLoop reports its initial update before it begins (proxier.go:533-535).
    health.updated("IPv4");
    // SyncLoop synthesizes the "last change queued" time while the informers
    // sync (iptables/proxier.go:537-539).
    serve_metrics::set_to_current_time(
        &serve_metrics::kube_proxy_metrics()
            .sync_proxy_rules_last_queued_timestamp
            .with_label_values(&["IPv4"]),
    );
    // `proxier.syncRunner` (iptables/proxier.go:313): governs calls to
    // syncProxyRules. A failed sync is retried after `syncPeriod`; a full
    // resync happens at least every `FullSyncPeriod` (proxyutil, 1h).
    let sync_runner = {
        let proxy = Arc::clone(&kube_proxy);
        let health = health.clone();
        let min = std::time::Duration::from_nanos(config.min_sync_period_ns);
        let retry = std::time::Duration::from_nanos(config.sync_period_ns);
        Arc::new(runner::BoundedFrequencyRunner::new(
            "sync-runner",
            move || {
                let proxy = Arc::clone(&proxy);
                let health = health.clone();
                async move {
                    let mut proxy = proxy.lock().await;
                    match proxy.sync_proxy_rules().await {
                        Ok(()) => {
                            // Updated only after successful dataplane sync (proxier.go:1521-1522);
                            // an uninitialized proxier syncs nothing (:752-756).
                            if proxy.is_initialized() {
                                health.updated("IPv4");
                            }
                            Ok(())
                        }
                        Err(e) => {
                            tracing::error!("sync error: {}", e);
                            Err(e.to_string())
                        }
                    }
                }
            },
            min,
            retry.max(min),
            FULL_SYNC_PERIOD,
        ))
    };
    // `SyncLoop` (proxier.go:532-541): synthesize the "last change queued"
    // time while the watches are syncing, then run the runner.
    queue_sync_metrics();
    {
        let sync_runner = Arc::clone(&sync_runner);
        tokio::spawn(async move {
            info!("Kube-proxy sync runner started");
            sync_runner.loop_(std::future::pending()).await;
        });
    }
    let run_now: Arc<dyn Fn() + Send + Sync> = {
        let sync_runner = Arc::clone(&sync_runner);
        Arc::new(move || sync_runner.run())
    };

    let _canary_guard = {
        let force = kube_proxy.lock().await.force_sync_handle();
        let ops = Arc::new(iptables::IptablesManager::new());
        // proxier.go:315: Monitor(kubeProxyCanaryChain, [mangle, nat, filter],
        // forceSyncProxyRules, syncPeriod).
        let reload = canary::force_sync_reload(force, Arc::clone(&run_now));
        canary::spawn_monitor(
            ops,
            reload,
            std::time::Duration::from_nanos(config.sync_period_ns),
        )
    };

    // iptables/proxier.go:267 NewServiceHealthServer(nodeName, recorder,
    // nodePortAddresses, healthzServer). The recorder comes from the shared
    // storage recorder (server.go:234-235 builds the upstream one from the
    // broadcaster); the in-process convention (kubelet image_gc_cri.rs)
    // stamps the node name as the event source host.
    let health_node_ips = service_health::node_ips_for_health(
        &nodeport_addresses::NodePortAddresses::new(
            nodeport_addresses::IpFamily::IPv4,
            &config.nodeport_addresses,
        ),
        &nodeport_addresses::ProcNetworkInterfacer,
    );
    let event_recorder = Arc::new(service_health::StorageEventRecorder::new(
        Arc::clone(&storage),
        service_health::KUBE_PROXY_COMPONENT,
    ));
    kube_proxy.lock().await.set_service_health_server(Arc::new(
        service_health::new_std_service_health_server(
            &config.node_name,
            Some(Arc::clone(&event_recorder) as Arc<dyn service_health::EventRecorder>),
            health_node_ips,
            Arc::new(health.clone()),
        ),
    ));
    // One channel per listener: each has its own event reason.
    let (healthz_errors, healthz_failed) = tokio::sync::mpsc::unbounded_channel();
    let (metrics_errors, metrics_failed) = tokio::sync::mpsc::unbounded_channel();
    let hard_fail = diagnostics.bind_address_hard_fail;
    health.serve_with_errors(
        diagnostics.healthz_bind_address,
        hard_fail.then_some(healthz_errors),
    );
    serve_metrics::serve_metrics_with_errors(
        config.metrics_bind_address.clone(),
        "iptables",
        hard_fail.then_some(metrics_errors),
        config.enable_profiling,
    );

    lifecycle_events::birth_cry(&event_recorder, &config.node_name);

    // ProxyServer.Run (server.go:626-631) waits for listener errors
    // independently of informer/sync work. Failed watch establishment must
    // not postpone BindAddressHardFail.
    let node_name = config.node_name.clone();
    tokio::select! {
        result = run_loop(storage, api, kube_proxy, config, health, run_now) => result,
        error = lifecycle_events::listener_failure(
            &event_recorder, &node_name, healthz_failed, metrics_failed,
        ) => Err(error),
    }
}

async fn run_loop<S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    api: Option<Arc<ApiClient>>,
    kube_proxy: Arc<tokio::sync::Mutex<proxy::KubeProxy<S>>>,
    config: KubeProxyConfig,
    health: serve_metrics::ProxyHealthServer,
    run_now: Arc<dyn Fn() + Send + Sync>,
) -> anyhow::Result<()> {
    info!("Kube-proxy initialized successfully");
    info!("Syncing services every {} seconds", config.sync_interval);

    // Node-network agent (kindnetd equivalent): per-node CNI config + host-gw
    // routes + masquerade policy, driven by node.spec.podCIDR. Runs on its own
    // ticker so a slow Service sync never stalls pod networking.
    if let Some(node_net_cfg) = config.node_net.clone() {
        let node_storage = Arc::clone(&storage);
        let tick = tokio::time::Duration::from_secs(config.sync_interval.max(1));
        info!(
            "Node-network agent enabled for {} (cni config: {})",
            node_net_cfg.node_name, node_net_cfg.cni_conf_path
        );
        tokio::spawn(async move {
            loop {
                match node_storage.list::<Node>("/registry/nodes/").await {
                    Ok(nodes) => {
                        let cfg = node_net_cfg.clone();
                        // iptables / ip route are blocking syscalls.
                        if let Err(e) = tokio::task::spawn_blocking(move || {
                            node_net::reconcile_node_network(&nodes, &cfg)
                        })
                        .await
                        {
                            warn!("node-network reconcile task failed: {}", e);
                        }
                    }
                    Err(e) => warn!("node-network: failed to list nodes: {}", e),
                }
                tokio::time::sleep(tick).await;
            }
        });
    }

    // `Proxier.Sync` (proxier.go:523-529).
    let request_sync = {
        let run_now = Arc::clone(&run_now);
        let health = health.clone();
        move || {
            health.queued_update("IPv4");
            queue_sync_metrics();
            run_now();
        }
    };

    // SIGTERM is what `docker stop` (and Kubernetes pod termination) sends.
    // Without an explicit handler, tokio just lets the process get killed
    // and the IptablesManager::Drop never runs — leaving the host's
    // iptables polluted with KUBERNETES_RS-* chains and jump rules.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");

    // `NewNodeTopologyConfig` (cmd/kube-proxy/app/server.go:616) on the
    // `NodeManager`'s informer, which holds this Node only
    // (pkg/proxy/node.go:75-78).
    let topology = node_topology::NodeTopologyHandler::new(request_sync.clone());
    let nodes: Arc<dyn ListWatch<Node>> = match &api {
        Some(client) => Arc::new(ApiListWatch::new(
            Arc::clone(client),
            node_topology::node_list_path(&config.node_name),
        )),
        None => Arc::new(node_topology::NodeListWatch::new(
            Arc::clone(&storage),
            &config.node_name,
        )),
    };
    let handler = ProxierHandler {
        proxy: kube_proxy,
        request_sync,
        run_now,
    };
    let services = informers::list_watch::<S, Service>(
        &storage,
        api.as_ref(),
        "/registry/services/",
        "/api/v1/services",
    );
    let slices = informers::list_watch::<S, EndpointSlice>(
        &storage,
        api.as_ref(),
        "/registry/endpointslices/",
        "/apis/discovery.k8s.io/v1/endpointslices",
    );
    let informers = futures::future::join3(
        informers::run_informer(services, informers::service_key, &handler),
        informers::run_informer(slices, informers::endpoint_slice_key, &handler),
        informers::run_informer(nodes, |n: &Node| n.metadata.name.clone(), &topology),
    );
    tokio::select! {
        (never, _, _) = informers => match never {},
        _ = tokio::signal::ctrl_c() => info!("Received SIGINT — shutting down"),
        _ = sigterm.recv() => info!("Received SIGTERM — shutting down"),
    }
    Ok(())
}

/// The proxier as the informers' event handler.
struct ProxierHandler<S: Storage, R: Fn() + Send + Sync> {
    proxy: Arc<tokio::sync::Mutex<proxy::KubeProxy<S>>>,
    /// `Proxier.Sync`.
    request_sync: R,
    run_now: Arc<dyn Fn() + Send + Sync>,
}

impl<S, R> informers::Handler<Service> for ProxierHandler<S, R>
where
    S: Storage + Send + Sync + 'static,
    R: Fn() + Send + Sync,
{
    async fn on_change(&self, (old, new): informers::Change<Service>) {
        if self
            .proxy
            .lock()
            .await
            .on_service(old.as_ref(), new.as_ref())
        {
            (self.request_sync)();
        }
    }

    async fn on_synced(&self) {
        self.proxy.lock().await.on_services_synced();
        // `OnServiceSynced` syncs unconditionally (proxier.go:576-577).
        (self.run_now)();
    }
}

impl<S, R> informers::Handler<EndpointSlice> for ProxierHandler<S, R>
where
    S: Storage + Send + Sync + 'static,
    R: Fn() + Send + Sync,
{
    async fn on_change(&self, (old, new): informers::Change<EndpointSlice>) {
        if self
            .proxy
            .lock()
            .await
            .on_endpoint_slice(old.as_ref(), new.as_ref())
        {
            (self.request_sync)();
        }
    }

    async fn on_synced(&self) {
        self.proxy.lock().await.on_endpoint_slices_synced();
        (self.run_now)();
    }
}

/// `proxyutil.FullSyncPeriod` (pkg/proxy/util/utils.go): the longest a proxier
/// goes without a full resync.
const FULL_SYNC_PERIOD: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// `metrics.SyncProxyRulesLastQueuedTimestamp...SetToCurrentTime()`
/// (iptables/proxier.go:527,539).
fn queue_sync_metrics() {
    serve_metrics::set_to_current_time(
        &serve_metrics::kube_proxy_metrics()
            .sync_proxy_rules_last_queued_timestamp
            .with_label_values(&["IPv4"]),
    );
}

fn check_iptables() -> anyhow::Result<()> {
    // Resolve via $PATH + sbin fallbacks like upstream's bare-name exec
    // (pkg/util/iptables/iptables.go cmdIPTables); a hardcoded
    // /usr/sbin/iptables-legacy fails with ENOENT on Alpine (#1581).
    let bin = ["iptables", "iptables-nft", "iptables-legacy"]
        .iter()
        .find_map(|n| crate::iptables::resolve_binary(n))
        .ok_or_else(|| anyhow::anyhow!("no iptables binary found"))?;
    let output = std::process::Command::new(bin).arg("--version").output()?;

    if output.status.success() {
        let version = String::from_utf8_lossy(&output.stdout);
        info!("iptables version: {}", version.trim());
        Ok(())
    } else {
        Err(anyhow::anyhow!("iptables-legacy not available"))
    }
}
