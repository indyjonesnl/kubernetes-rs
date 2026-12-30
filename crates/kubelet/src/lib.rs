pub mod admission_metrics;
pub mod allocation;
pub mod apparmor;
pub mod certificate;
#[doc(hidden)]
pub mod cli;
pub mod cli_config_flags;
pub mod container_statuses;
pub mod cri_stats_provider;
pub mod declared_features;
pub mod devicemanager;
pub mod dra;
pub mod dra_plugin;
pub mod eviction_notifier;
pub mod healthz;
pub mod host_port;
pub mod host_stats_provider;
pub mod image_gc_cri;
pub mod kubelet;
pub mod lock_file;
// `kubelet_network_linux.go` / `kubelet_network_others.go` (release-1.35):
// only Linux has iptables rules to install.
#[cfg(target_os = "linux")]
pub mod network_util;
#[cfg(not(target_os = "linux"))]
#[path = "network_util_others.rs"]
pub mod network_util;
pub mod node_log_query;
pub mod node_startup_latency_tracker;
pub mod node_stats;
pub mod node_status;
pub mod nodeshutdown;
pub mod oom_watcher;
pub mod pluginmanager;
pub mod pod_conditions;
pub mod pod_features;
pub mod pod_phase;
pub mod pod_startup_latency_tracker;
pub mod pod_status;
pub mod podresources;
pub mod poll;
pub mod reservation;
pub mod resize_action;
pub mod server;
pub mod server_auth;
pub mod server_cri_metrics;
pub mod server_debug;
pub mod server_log_metrics;
pub mod server_logs;
pub mod server_machine_metrics;
pub mod server_resource_metrics;
pub mod server_stats;
pub mod server_volume_stats_metrics;
pub mod serving_tls;
pub mod static_pod_url;
pub mod static_pod_watch;
pub mod streaming_server;
pub mod sync_locks;
pub mod sync_loop_monitor;
pub mod sysctl;
pub mod topology;
pub use kubernetes_rs_kubelet_volume::volume_plugins;
pub mod watchdog;

// The runtime modules live in `kubernetes-rs-kubelet-runtime`.
pub use kubernetes_rs_kubelet_runtime::{
    cgroup_name, config, container_log_manager, cpuset, credentialprovider,
    credentialprovider_plugin, cri_runtime, eviction, flowcontrol, image_gc, image_manager, labels,
    lifecycle, lifecycle_predicate, managed_hosts, memory_qos, node_ip, pidlimit, pod_util,
    preemption, qos_policy, runtime_state, server_metrics_endpoints, static_pods, swap_util,
    userns, volume_manager, volumes,
};

// The leaf modules live in `kubernetes-rs-kubelet-core`; re-exported so
// `kubelet::<module>` keeps resolving.
#[cfg(target_os = "linux")]
pub use kubernetes_rs_kubelet_core::fsquota;
pub use kubernetes_rs_kubelet_core::{
    atomic_writer, clustertrustbundle, cm_helpers, downward_api, events, go_selinux,
    go_selinux_label, machine_info, pod_dirs, podcertificate, removeall, runtime, server_metrics,
    token_manager, volume_ownership,
};

pub use kubelet::PodWorkerState;

use config::KubeletConfiguration;
use kubernetes_rs_storage::{Storage, StorageBackend};
use std::sync::Arc;
use tracing::info;

/// Configuration for the kubelet component.
pub struct KubeletConfig {
    pub node_name: String,
    pub volume_dir: String,
    pub cluster_dns: String,
    pub cluster_domain: String,
    /// Kubelet `--resolv-conf`.
    pub resolv_conf: String,
    pub network: String,
    pub sync_interval: u64,
    pub metrics_port: u16,
    pub kubernetes_service_host: String,
    /// Kubelet `--node-ip` (empty = unset).
    pub node_ip: String,
    /// Kubelet `--cloud-provider` (empty or `external`).
    pub cloud_provider: String,
    /// Kubelet `--hostname-override` (empty = use `node_name` as the
    /// hostname).
    pub hostname_override: String,
    /// The co-located api-server's `--service-account-*` / `--api-audiences`
    /// options, so the storage-direct token fallback signs with the same key
    /// and issuer (all-in-one only; see
    /// [`kubelet::service_account_token_manager`]).
    pub service_account: kubernetes_rs_common::auth::ServiceAccountOptions,
}

impl Default for KubeletConfig {
    fn default() -> Self {
        Self {
            node_name: "node-1".to_string(),
            volume_dir: "./volumes".to_string(),
            cluster_dns: "10.96.0.10".to_string(),
            cluster_domain: "cluster.local".to_string(),
            resolv_conf: "/etc/resolv.conf".to_string(),
            network: "kubernetes-rs-network".to_string(),
            sync_interval: 3,
            metrics_port: 10250,
            kubernetes_service_host: String::new(),
            node_ip: String::new(),
            cloud_provider: String::new(),
            hostname_override: String::new(),
            service_account: Default::default(),
        }
    }
}

/// Run the kubelet component.
///
/// This is the main entry point for embedding the kubelet in the all-in-one binary.
/// Starts the kubelet sync loop and metrics server, blocks until shutdown.
pub async fn run(storage: Arc<StorageBackend>, config: KubeletConfig) -> anyhow::Result<()> {
    info!(
        "Starting kubernetes-rs Kubelet for node: {}",
        config.node_name
    );

    // RunKubelet: ParseNodeIPArgument + NewMainKubelet's cloud-provider gate
    // (server.go:1216-1222, kubelet.go:461-464, 619).
    let (node_ips, external_cloud_provider) =
        node_ip::node_ip_config(&config.node_ip, &config.cloud_provider)
            .map_err(|e| anyhow::anyhow!(e))?;

    // RunKubelet: `nodeutil.GetHostname(kubeServer.HostnameOverride)`
    // (server.go:1208); `node_name` stands in for the hostname when unset.
    let hostname = node_ip::get_hostname(
        if config.hostname_override.is_empty() {
            &config.node_name
        } else {
            &config.hostname_override
        },
        &|| Ok(String::new()),
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    // Discover cluster DNS if not hardcoded
    let cluster_dns = {
        use kubernetes_rs_common::resources::Service;
        match storage
            .get::<Service>("/registry/services/kube-system/kube-dns")
            .await
        {
            Ok(service) => {
                if let Some(ref cluster_ip) = service.spec.cluster_ip {
                    info!("Discovered cluster DNS IP: {}", cluster_ip);
                    cluster_ip.clone()
                } else {
                    config.cluster_dns.clone()
                }
            }
            Err(_) => config.cluster_dns.clone(),
        }
    };

    // kubelet.go `Run`: `initNetworkUtil` (`makeIPTablesUtilChains` defaults to
    // true and the all-in-one binary has no config for it).
    network_util::init_network_util().await;

    // Metrics server
    let metrics = Arc::new(
        kubernetes_rs_common::observability::MetricsRegistry::new().with_kubelet_metrics()?,
    );
    let metrics_clone = metrics.clone();

    let kubelet_config = KubeletConfiguration {
        api_version: "kubelet.config.k8s.io/v1beta1".to_string(),
        kind: "KubeletConfiguration".to_string(),
        root_dir: None,
        volume_dir: Some(config.volume_dir.clone()),
        volume_plugin_dir: None,
        sync_frequency: Some(crate::config::seconds_to_nanos(config.sync_interval)),
        port: Some(i32::from(config.metrics_port)),
        log_level: Some("info".to_string()),
        cluster_service_cidr: None,
        ..Default::default()
    };
    let kubelet_config = Arc::new(kubelet_config);
    let kubelet_config_clone = kubelet_config.clone();

    let metrics_addr = format!("0.0.0.0:{}", config.metrics_port);
    info!(
        "Starting kubelet API server on {} (metrics + configz)",
        metrics_addr
    );

    // For the all-in-one binary, derive the statvfs root from the volume dir's
    // parent (or default to /var/lib/kubelet). Eviction config uses upstream
    // defaults; CLI overrides are only available via the standalone `kubelet`
    // binary today.
    let eviction_root = std::path::PathBuf::from(&config.volume_dir)
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| std::path::PathBuf::from("/var/lib/kubelet"));

    let k = Arc::new(
        kubelet::Kubelet::new_with_eviction(
            config.node_name.clone(),
            storage.clone(),
            config.sync_interval,
            config.volume_dir,
            cluster_dns,
            config.cluster_domain,
            config.network,
            config.kubernetes_service_host,
            eviction_root,
            // The all-in-one binary runs upstream's defaults
            // (`enforceNodeAllocatable: [pods]`).
            eviction::EvictionManager::new().with_allocatable_thresholds(&["pods".to_string()]),
            config.metrics_port,
            // The all-in-one binary doesn't expose --allowed-unsafe-sysctls;
            // default to none (unsafe sysctls rejected with SysctlForbidden).
            Vec::new(),
            node_ips,
            external_cloud_provider,
            kubelet::service_account_token_manager(&config.service_account)?,
        )
        .await?
        .with_image_pull_manager(&config::KubeletConfiguration::default())
        .await?
        .with_hostname(&hostname)
        .with_resolv_conf(&config.resolv_conf)
        .with_container_logs_dir(
            kubernetes_rs_kubelet_runtime::legacy_logs::DEFAULT_CONTAINER_LOGS_DIR,
        )?
        // Upstream defaults (imageGC{High,Low}ThresholdPercent 85/80,
        // imageMinimumGCAge 2m, imageMaximumGCAge 0); the all-in-one binary
        // takes no KubeletConfiguration file.
        .with_image_gc_policy(image_gc::ImageGcPolicy::from_config(
            &config::KubeletConfiguration::default(),
        ))
        .with_container_log_config(
            config::KubeletConfiguration::default().effective_container_log_config(),
        ),
    );

    k.register_pod_certificate_metrics(&metrics.registry);
    k.register_admission_metrics(&metrics.registry);
    // Plugins register over `kubelet.sock`; this binary has no plugin watcher.
    k.create_device_manager()?;

    let server_state = server::ServerState {
        node_name: config.node_name.clone(),
        storage: storage.clone(),
        kubelet: Some(k.clone()),
    };
    let tls_node_name = config.node_name.clone();
    // `BuildAuth` with `kubeDeps.KubeClient == nil` and the legacy flag
    // defaults (`applyLegacyDefaults`): anonymous requests, `AlwaysAllow`.
    let (authn_config, authz_config) =
        server_auth::resolve_auth_config(None, &server_auth::AuthFlags::default());
    let (auth, _client_ca) =
        server_auth::build_auth(&config.node_name, None, &authn_config, &authz_config)?;
    tokio::spawn(async move {
        use axum::{routing::get, Json, Router};
        let app = Router::new()
            .route("/metrics", get(|| async move { metrics_clone.gather() }))
            .route(
                "/configz",
                get(|| async move { Json(kubelet_config_clone.as_ref().clone()) }),
            )
            .merge(server::read_only_router(server_state));
        // The all-in-one binary has no kubelet config file: upstream defaults
        // (enableDebuggingHandlers / enableSystemLogHandler = true).
        let app = server_logs::install_logs_handlers(
            app,
            true,
            true,
            false,
            std::path::PathBuf::from(server_logs::NODE_LOG_DIR),
        );
        // server.go:328 `installStatusZ()`: last, over the routes registered so far.
        // No kubelet config file here: `EnableDebuggingHandlers` defaults to
        // true; the exec/attach/run handlers are not part of this binary.
        // Only `Container.Handle`d paths are registered (see
        // `server::registered_handle_paths`); this binary serves /metrics,
        // /healthz and /configz of those.
        let registered: Vec<String> = [
            "/healthz",
            "/healthz/ping",
            "/healthz/log",
            "/healthz/syncloop",
            "/metrics",
            "/configz",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let app = server::install_statusz(app, registered);
        let app = server_auth::install_auth_filter(app, Some(auth));
        // server.go:1176 `ServeHTTP`: request metrics outside the auth filter.
        let app = server::install_metrics_filter(
            app,
            server::MetricsBuckets::new_server(server::server_bucket_options(true)),
            true,
        );
        // Serve the kubelet API port over HTTPS (#1644) — a Kubernetes
        // api-server proxies logs/exec/attach/metrics via `https://…:10250`.
        let addr: std::net::SocketAddr = metrics_addr.parse().expect("valid metrics addr");
        let tls = serving_tls::kubelet_serving_tls(&tls_node_name)
            .expect("build kubelet serving TLS config");
        axum_server::bind_rustls(addr, tls)
            .serve(app.into_make_service())
            .await
            .unwrap();
    });

    k.run().await?;

    Ok(())
}
