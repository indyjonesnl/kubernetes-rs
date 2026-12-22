//! kubernetes-rs DNS server binary entrypoint.
//!
//! Same CLI surface as the other kubernetes-rs service binaries: storage
//! backend selection, log level, bind addresses, cluster zone. Also
//! supports an api-server data source (`--api-server-url`, or implicit
//! in-cluster config when running as a pod) so the binary can run as a
//! kube-system Deployment without direct storage access.

// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::Result;
use clap::Parser;
use kubernetes_rs_client::config::{ClientConfig, SA_DIR};
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_dns::{run, run_with_api, DnsConfig};
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tracing::info;

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-dns")]
#[command(about = "kubernetes-rs DNS server - authoritative cluster DNS")]
struct Args {
    /// Etcd endpoints (comma-separated). Defaults to
    /// `http://localhost:2379` when storage mode is selected.
    #[arg(long)]
    etcd_servers: Option<String>,

    /// Storage backend: "etcd" or "sqlite". Defaults to "etcd" when
    /// storage mode is selected.
    #[arg(long)]
    storage_backend: Option<String>,

    /// API server URL (e.g. https://api-server:6443). When set, dns reads
    /// cluster state via the API instead of storage. When neither this
    /// nor any storage flag is set, the standard in-cluster config
    /// (serviceaccount token + KUBERNETES_SERVICE_HOST) is tried first.
    #[arg(long)]
    api_server_url: Option<String>,

    /// Bearer token file for --api-server-url (defaults to the in-cluster
    /// serviceaccount token when running as a pod).
    #[arg(long)]
    token_file: Option<String>,

    /// SQLite database path (only used when --storage-backend=sqlite).
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    data_dir: String,

    /// Log level (trace|debug|info|warn|error).
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Comma-separated `Gate=bool` pairs; the logging flags below have alpha
    /// and beta options that are gated.
    #[arg(long, default_value = "")]
    feature_gates: String,

    /// Upstream component-base logging flags (`-v`, `--vmodule`,
    /// `--logging-format`, `--log-flush-frequency`, `--log-*`).
    #[command(flatten)]
    logging: kubernetes_rs_logging::LoggingArgs,

    /// Cluster zone suffix. Defaults to `cluster.local`.
    #[arg(long, default_value = "cluster.local")]
    cluster_zone: String,

    /// UDP bind address (host:port).
    #[arg(long, default_value = "0.0.0.0:53")]
    udp_bind: String,

    /// TCP bind address (host:port).
    #[arg(long, default_value = "0.0.0.0:53")]
    tcp_bind: String,

    /// Upstream resolver(s) for names outside the cluster zones: IP,
    /// IP:port or a resolv.conf-style file (CoreDNS `forward . /etc/resolv.conf`).
    /// Repeat or comma-separate. Pass an empty value to disable forwarding.
    #[arg(long, default_value = "/etc/resolv.conf", value_delimiter = ',')]
    forward: Vec<String>,

    /// Upstream selection policy: random|round_robin|sequential.
    #[arg(long, default_value = "random")]
    forward_policy: String,

    /// Disable the CoreDNS `loop` self-probe run when forwarding.
    #[arg(long)]
    no_loop_detect: bool,

    /// Full-resync interval in seconds (safety net for missed watches).
    #[arg(long, default_value = "30")]
    resync_interval: u64,
}

/// Resolve the API-mode client config, if API mode applies.
///
/// Explicit `--api-server-url` always wins (token from `--token-file`,
/// falling back to the serviceaccount projection; CA from the
/// serviceaccount projection). Otherwise, when no storage flag was
/// passed, try the standard in-cluster config so the binary works
/// arg-free as a pod.
fn resolve_api_config(args: &Args) -> Result<Option<ClientConfig>> {
    if let Some(url) = &args.api_server_url {
        let sa_dir = Path::new(SA_DIR);
        let token = match &args.token_file {
            Some(file) => Some(
                std::fs::read_to_string(file)
                    .map_err(|e| anyhow::anyhow!("reading --token-file {file}: {e}"))?
                    .trim()
                    .to_string(),
            ),
            None => std::fs::read_to_string(sa_dir.join("token"))
                .ok()
                .map(|t| t.trim().to_string()),
        };
        let ca_pem = std::fs::read_to_string(sa_dir.join("ca.crt")).ok();
        return Ok(Some(ClientConfig {
            base_url: url.clone(),
            token,
            ca_pem,
            // DNS runs in-cluster with the SA bearer token, not a client cert.
            client_cert_pem: None,
            client_key_pem: None,
            // DNS trusts the SA CA (or system roots); no insecure override.
            insecure_skip_tls_verify: false,
            bearer_token_file: None,
        }));
    }
    if args.etcd_servers.is_none() && args.storage_backend.is_none() {
        // No explicit source selected — prefer in-cluster config when the
        // pod environment provides one.
        return Ok(ClientConfig::in_cluster().ok());
    }
    Ok(None)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    // Before logging: its flags are validated against the gates.
    kubernetes_rs_common::feature_gates::set_from_str(&args.feature_gates)
        .map_err(|e| anyhow::anyhow!("invalid --feature-gates: {e}"))?;
    let _log_flush = kubernetes_rs_logging::init_from_flags("dns", &args.log_level, &args.logging)?;
    tracing::info!(
        "Starting kubernetes-rs DNS {}",
        kubernetes_rs_common::build_info::version_line()
    );

    let udp_bind: SocketAddr = args.udp_bind.parse()?;
    let tcp_bind: SocketAddr = args.tcp_bind.parse()?;

    let config = DnsConfig {
        cluster_zone: args.cluster_zone.clone(),
        udp_bind,
        tcp_bind,
        resync_interval: args.resync_interval,
        forward: args
            .forward
            .iter()
            .filter(|s| !s.is_empty())
            .cloned()
            .collect(),
        forward_policy: args
            .forward_policy
            .parse()
            .map_err(|e: String| anyhow::anyhow!("--forward-policy: {e}"))?,
        loop_detect: !args.no_loop_detect,
    };

    if let Some(client_config) = resolve_api_config(&args)? {
        info!(
            "Using api-server data source at: {}",
            client_config.base_url
        );
        let client = Arc::new(
            ApiClient::from_config(&client_config)?
                // `rest.SetKubernetesDefaults`: the component's default User-Agent.
                .with_default_user_agent(
                    kubernetes_rs_common::compatibility::default_kubernetes_user_agent(),
                ),
        );
        return run_with_api(client, config).await;
    }

    let storage_backend = args.storage_backend.as_deref().unwrap_or("etcd");
    let storage_config = match storage_backend {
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
                .as_deref()
                .unwrap_or("http://localhost:2379")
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

    run(storage, config).await
}
