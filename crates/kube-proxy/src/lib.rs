pub mod canary;
pub mod config;
pub mod conntrack;
pub mod conntrack_sysctl;
pub mod endpoints_map;
pub mod endpointslice_cache;
pub mod iptables;
pub mod linebuffer;
pub mod localdetector;
pub mod node_manager;
pub mod node_net;
pub mod nodeport_addresses;
pub mod platform;
pub mod proxier_rules;
pub mod proxy;
pub mod runner;
pub mod serve_metrics;
pub mod service_health;
pub mod service_map;
pub mod topology;

use futures::StreamExt;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_storage::api_storage::ApiStorage;
use kubernetes_rs_storage::{Storage, StorageBackend, WorkQueue, RECONCILE_ALL_SENTINEL};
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
    /// ClusterIP CIDR — must match the apiserver's
    /// `--service-cluster-ip-range`. Defaults to k8s' `10.96.0.0/12`.
    /// Used to scope POSTROUTING MASQUERADE so it doesn't fire on
    /// non-cluster traffic (e.g. Docker's own DNS DNAT).
    pub cluster_cidr: String,
    /// NodePort range in iptables `start:end` form — must match the
    /// apiserver's `--service-node-port-range`. Defaults to `30000:32767`.
    pub nodeport_range: String,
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
    /// `DetectLocal.ClusterCIDRs` (`--cluster-cidr` upstream; `--pod-cidr` here).
    pub detect_local_cluster_cidrs: Vec<String>,
    /// `--pod-bridge-interface` (DetectLocal.BridgeInterface).
    pub pod_bridge_interface: String,
    /// `--pod-interface-name-prefix` (DetectLocal.InterfaceNamePrefix).
    pub pod_interface_name_prefix: String,
    /// `--masquerade-all` (`Linux.MasqueradeAll`).
    pub masquerade_all: bool,
}

impl Default for KubeProxyConfig {
    fn default() -> Self {
        Self {
            init_only: false,
            node_name: String::new(),
            sync_interval: 1,
            cluster_cidr: iptables::DEFAULT_CLUSTER_CIDR.to_string(),
            nodeport_range: iptables::DEFAULT_NODEPORT_RANGE.to_string(),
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

/// Run kube-proxy as an api-server client: Services/Endpoints/EndpointSlices are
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
    run_proxy(storage, config, diagnostics).await
}

/// Run as an API client with explicit diagnostic listener options.
pub async fn run_with_api_and_diagnostics(
    client: Arc<ApiClient>,
    config: KubeProxyConfig,
    diagnostics: serve_metrics::DiagnosticsOptions,
) -> anyhow::Result<()> {
    run_proxy(Arc::new(ApiStorage::new(client)), config, diagnostics).await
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
    config: KubeProxyConfig,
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

    // options.go:374-381 / iptables/proxier.go:257-260: with --init-only, do
    // the privileged system setup (sysctls) and exit before any proxier runs.
    if config.init_only {
        iptables::IptablesManager::new(config.cluster_cidr.clone(), config.nodeport_range.clone())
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
    // `NodeManager.OnNodeChange` (node.go:175-186): with `watchPodCIDRs`
    // (DetectLocalModeNodeCIDR) a PodCIDR change exits the process.
    if config.detect_local_mode == config::LOCAL_MODE_NODE_CIDR {
        node_manager::watch_pod_cidrs(
            Arc::clone(&storage),
            config.node_name.clone(),
            node_pod_cidrs.clone(),
            Arc::new(|code| {
                // Flush buffered log output so the "PodCIDRs changed" line
                // is not lost when the process exits.
                use std::io::Write;
                let _ = std::io::stdout().flush();
                let _ = std::io::stderr().flush();
                std::process::exit(code)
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
            config.cluster_cidr.clone(),
            config.nodeport_range.clone(),
            config.node_name.clone(),
            &config.nodeport_addresses,
            config.localhost_nodeports,
        )?
        .with_local_detector(local_detector_v4)
        .with_masquerade_bit(config.masquerade_bit)
        .with_masquerade_all(config.masquerade_all),
    ));

    // The proxier's syncRunner equivalent: one queue the watch loop and the
    // canary monitor both feed, drained by the sync worker in `run_loop`.
    let queue = WorkQueue::new();

    let _canary_guard = {
        let force = kube_proxy.lock().await.force_sync_handle();
        let ops = Arc::new(iptables::IptablesManager::new(
            config.cluster_cidr.clone(),
            config.nodeport_range.clone(),
        ));
        // proxier.go:315: Monitor(kubeProxyCanaryChain, [mangle, nat, filter],
        // forceSyncProxyRules, syncPeriod).
        let reload =
            canary::force_sync_reload(force, queue.clone(), tokio::runtime::Handle::current());
        canary::spawn_monitor(
            ops,
            reload,
            std::time::Duration::from_secs(config.sync_interval.max(1)),
        )
    };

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
            Some(event_recorder),
            health_node_ips,
            Arc::new(health.clone()),
        ),
    ));
    let (errors, mut diagnostic_errors) = tokio::sync::mpsc::unbounded_channel();
    let errors = diagnostics.bind_address_hard_fail.then_some(errors);
    health.serve_with_errors(diagnostics.healthz_bind_address, errors.clone());
    serve_metrics::serve_metrics_with_errors(
        config.metrics_bind_address.clone(),
        "iptables",
        errors,
        config.enable_profiling,
    );

    // ProxyServer.Run (server.go:626-631) waits for listener errors
    // independently of informer/sync work. Failed watch establishment must
    // not postpone BindAddressHardFail.
    tokio::select! {
        result = run_loop(storage, config, kube_proxy, health, queue) => result,
        Some(error) = diagnostic_errors.recv() => Err(error),
    }
}

async fn run_loop<S: Storage + Send + Sync + 'static>(
    storage: Arc<S>,
    config: KubeProxyConfig,
    kube_proxy: Arc<tokio::sync::Mutex<KubeProxy<S>>>,
    health: serve_metrics::ProxyHealthServer,
    queue: WorkQueue,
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
                match node_storage
                    .list::<kubernetes_rs_common::resources::Node>("/registry/nodes/")
                    .await
                {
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

    let sync_interval = tokio::time::Duration::from_secs(config.sync_interval);

    let worker_queue = queue.clone();
    let worker_proxy = Arc::clone(&kube_proxy);
    let worker_health = health.clone();
    tokio::spawn(async move {
        info!("Kube-proxy worker started");
        while let Some(key) = worker_queue.get().await {
            info!("Kube-proxy worker processing key: {}", key);
            match worker_proxy.lock().await.sync().await {
                Ok(()) => {
                    // Updated only after successful dataplane sync (proxier.go:1521-1522).
                    worker_health.updated("IPv4");
                    worker_queue.forget(&key).await;
                }
                Err(e) => {
                    tracing::error!("sync error: {}", e);
                    worker_queue.requeue_rate_limited(key.clone()).await;
                }
            }
            worker_queue.done(&key).await;
        }
    });

    // SIGTERM is what `docker stop` (and Kubernetes pod termination) sends.
    // Without an explicit handler, tokio just lets the process get killed
    // and the IptablesManager::Drop never runs — leaving the host's
    // iptables polluted with KUBERNETES_RS-* chains and jump rules.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("install SIGTERM handler");

    loop {
        queue.add(RECONCILE_ALL_SENTINEL.into()).await;

        // Watch services, endpoints, AND endpointslices for fast iptables updates.
        // K8s kube-proxy watches all three resource types to react immediately
        // when backends change.
        let svc_watch = storage.watch("/registry/services/").await;
        let ep_watch = storage.watch("/registry/endpoints/").await;
        let es_watch = storage.watch("/registry/endpointslices/").await;
        // Watch pods so that hostPort changes (new pod scheduled, pod IP
        // assigned, pod deleted) trigger a fast KUBE-HOSTPORTS rebuild.
        let pod_watch = storage.watch("/registry/pods/").await;

        let mut svc_watch = match svc_watch {
            Ok(w) => w,
            Err(e) => {
                tracing::error!("Failed to establish service watch: {}, retrying", e);
                tokio::time::sleep(sync_interval).await;
                continue;
            }
        };
        let mut ep_watch = match ep_watch {
            Ok(w) => w,
            Err(e) => {
                tracing::error!("Failed to establish endpoints watch: {}, retrying", e);
                tokio::time::sleep(sync_interval).await;
                continue;
            }
        };
        let mut es_watch = match es_watch {
            Ok(w) => w,
            Err(e) => {
                tracing::error!("Failed to establish endpointslice watch: {}, retrying", e);
                tokio::time::sleep(sync_interval).await;
                continue;
            }
        };
        let mut pod_watch = match pod_watch {
            Ok(w) => w,
            Err(e) => {
                tracing::error!("Failed to establish pod watch: {}, retrying", e);
                tokio::time::sleep(sync_interval).await;
                continue;
            }
        };

        // Periodic resync as a safety net — 10s keeps iptables fresh even if
        // watch events are missed.
        let mut resync = tokio::time::interval(std::time::Duration::from_secs(10));
        resync.tick().await; // consume the immediate first tick

        let mut watch_broken = false;
        while !watch_broken {
            tokio::select! {
                event = svc_watch.next() => {
                    match event {
                        Some(Ok(_)) => {
                            // Proxier.Sync (iptables/proxier.go:523-528).
                            {
                                health.queued_update("IPv4");
                                serve_metrics::set_to_current_time(
                                    &serve_metrics::kube_proxy_metrics()
                                        .sync_proxy_rules_last_queued_timestamp
                                        .with_label_values(&["IPv4"]),
                                );
                            }
                            queue.add(RECONCILE_ALL_SENTINEL.into()).await;
                        }
                        Some(Err(e)) => {
                            tracing::warn!("Service watch error: {}, reconnecting", e);
                            watch_broken = true;
                        }
                        None => {
                            tracing::warn!("Service watch stream ended, reconnecting");
                            watch_broken = true;
                        }
                    }
                }
                event = ep_watch.next() => {
                    match event {
                        Some(Ok(_)) => {
                            // Proxier.Sync (iptables/proxier.go:523-528).
                            {
                                health.queued_update("IPv4");
                                serve_metrics::set_to_current_time(
                                    &serve_metrics::kube_proxy_metrics()
                                        .sync_proxy_rules_last_queued_timestamp
                                        .with_label_values(&["IPv4"]),
                                );
                            }
                            queue.add(RECONCILE_ALL_SENTINEL.into()).await;
                        }
                        Some(Err(e)) => {
                            tracing::warn!("Endpoints watch error: {}, reconnecting", e);
                            watch_broken = true;
                        }
                        None => {
                            tracing::warn!("Endpoints watch stream ended, reconnecting");
                            watch_broken = true;
                        }
                    }
                }
                event = es_watch.next() => {
                    match event {
                        Some(Ok(_)) => {
                            // Proxier.Sync (iptables/proxier.go:523-528).
                            {
                                health.queued_update("IPv4");
                                serve_metrics::set_to_current_time(
                                    &serve_metrics::kube_proxy_metrics()
                                        .sync_proxy_rules_last_queued_timestamp
                                        .with_label_values(&["IPv4"]),
                                );
                            }
                            queue.add(RECONCILE_ALL_SENTINEL.into()).await;
                        }
                        Some(Err(e)) => {
                            tracing::warn!("EndpointSlice watch error: {}, reconnecting", e);
                            watch_broken = true;
                        }
                        None => {
                            tracing::warn!("EndpointSlice watch stream ended, reconnecting");
                            watch_broken = true;
                        }
                    }
                }
                event = pod_watch.next() => {
                    match event {
                        Some(Ok(_)) => {
                            // Proxier.Sync (iptables/proxier.go:523-528).
                            {
                                health.queued_update("IPv4");
                                serve_metrics::set_to_current_time(
                                    &serve_metrics::kube_proxy_metrics()
                                        .sync_proxy_rules_last_queued_timestamp
                                        .with_label_values(&["IPv4"]),
                                );
                            }
                            queue.add(RECONCILE_ALL_SENTINEL.into()).await;
                        }
                        Some(Err(e)) => {
                            tracing::warn!("Pod watch error: {}, reconnecting", e);
                            watch_broken = true;
                        }
                        None => {
                            tracing::warn!("Pod watch stream ended, reconnecting");
                            watch_broken = true;
                        }
                    }
                }
                _ = resync.tick() => {
                    queue.add(RECONCILE_ALL_SENTINEL.into()).await;
                }
                _ = tokio::signal::ctrl_c() => {
                    info!("Received SIGINT — shutting down");
                    return Ok(());
                }
                _ = sigterm.recv() => {
                    info!("Received SIGTERM — shutting down");
                    return Ok(());
                }
            }
        }
    }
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
