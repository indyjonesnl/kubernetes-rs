// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod upstream_flags;
// The bin shares the lib's modules (and so its process-global state) rather
// than recompiling them as a second copy of the crate.
use kubernetes_rs_api_server::{
    admission, audit, bootstrap, flow_control, flow_control_filter, flow_control_stats_poller,
    lifecycle, max_in_flight_filter, post_start_hooks, prometheus_client, registry,
    request_timeout, router, state, zpages,
};

use anyhow::{Context, Result};
use axum_server::tls_rustls::RustlsConfig;
use clap::Parser;
use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::{StorageBackend, StorageConfig};
use prometheus_client::PrometheusClient;
use state::ApiServerState;
use std::sync::Arc;
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "kubernetes-rs-api-server")]
#[command(about = "kubernetes-rs API Server - Kubernetes API reimplemented in Rust")]
struct Args {
    /// A port range to reserve for services with NodePort visibility. This
    /// must not overlap with the ephemeral port range on nodes. Example:
    /// '30000-32767'. Inclusive at both ends of the range
    /// (cmd/kube-apiserver/app/options/options.go:124).
    #[arg(long, default_value = "30000-32767")]
    service_node_port_range:
        kubernetes_rs_api_server::registry::core::service::portallocator::PortRange,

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

    /// Address to bind to
    #[arg(long, default_value = "0.0.0.0:6443")]
    bind_address: String,

    /// The IP address on which to advertise the apiserver to members of the
    /// cluster (the `kubernetes` Endpoints). If blank or unspecified, the
    /// host of `--bind-address` is used, resolved to the host's default
    /// address of its family (upstream `--advertise-address`).
    #[arg(long)]
    advertise_address: Option<std::net::IpAddr>,

    /// The hostname to use when generating externalized URLs for this master
    /// (e.g. OpenID Discovery); the secure port is appended when it has none
    /// (upstream `--external-hostname`).
    #[arg(long)]
    external_hostname: Option<String>,

    /// Etcd endpoints (comma-separated)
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

    /// `--etcd-healthcheck-timeout` (server/options/etcd.go:202): the timeout
    /// of the `etcd` check on `/healthz` and `/livez`; `0` keeps the 2s default.
    #[arg(
        long,
        default_value = "2s",
        value_parser = |s: &str| -> Result<std::time::Duration, String> {
            let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
            u64::try_from(ns)
                .map(std::time::Duration::from_nanos)
                .map_err(|_| format!("negative duration {s:?} is not allowed"))
        }
    )]
    etcd_healthcheck_timeout: std::time::Duration,

    /// `--etcd-readycheck-timeout` (server/options/etcd.go:205): the timeout
    /// of the `etcd-readiness` check on `/readyz`; `0` keeps the 2s default.
    #[arg(
        long,
        default_value = "2s",
        value_parser = |s: &str| -> Result<std::time::Duration, String> {
            let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
            u64::try_from(ns)
                .map(std::time::Duration::from_nanos)
                .map_err(|_| format!("negative duration {s:?} is not allowed"))
        }
    )]
    etcd_readycheck_timeout: std::time::Duration,

    /// Log level
    #[arg(long, default_value = "info")]
    log_level: String,

    /// JWT secret for service account tokens
    #[arg(long, default_value = "kubernetes-rs-secret-change-in-production")]
    jwt_secret: String,

    #[command(flatten)]
    service_account: kubernetes_rs_api_server::ServiceAccountArgs,

    /// `--authorization-mode` (#2854).
    #[command(flatten)]
    authorization: kubernetes_rs_api_server::authorizer::AuthorizationArgs,

    /// `--enable-admission-plugins` / `--disable-admission-plugins` /
    /// `--admission-control` (#3415).
    #[command(flatten)]
    admission: admission::plugins::AdmissionArgs,
    /// `--requestheader-*` front-proxy authentication (#3414).
    #[command(flatten)]
    request_header:
        kubernetes_rs_api_server::request_header_authentication::RequestHeaderAuthenticationArgs,

    /// `--egress-selector-config-file` (#3416).
    #[command(flatten)]
    egress_selector: kubernetes_rs_api_server::egress_selector::EgressSelectorArgs,

    /// `--enable-aggregator-routing`: turns on aggregator routing requests to
    /// endpoints IP rather than cluster IP (options.go `EnableAggregatorRouting`).
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true,
        default_value_t = false,
        action = clap::ArgAction::Set,
    )]
    enable_aggregator_routing: bool,

    /// Upstream kube-apiserver flags accepted for kubeadm/Talos argv
    /// compatibility (`--secure-port`, ignored-with-WARN flags, #3908).
    #[command(flatten)]
    upstream: upstream_flags::UpstreamCompatArgs,

    /// Enable TLS/HTTPS
    #[arg(long)]
    tls: bool,

    /// TLS certificate file (PEM format)
    #[arg(long)]
    tls_cert_file: Option<String>,

    /// TLS private key file (PEM format); upstream `--tls-private-key-file`
    #[arg(long, alias = "tls-private-key-file")]
    tls_key_file: Option<String>,

    /// Generate self-signed certificate if TLS files not provided
    #[arg(long)]
    tls_self_signed: bool,

    /// Subject Alternative Names for self-signed cert (comma-separated)
    #[arg(long, default_value = "localhost,127.0.0.1")]
    tls_san: String,

    /// Skip authentication and authorization (INSECURE - development only)
    #[arg(long)]
    skip_auth: bool,

    /// Storage backend: "etcd" or "sqlite"
    #[arg(long, default_value = "etcd")]
    storage_backend: String,

    /// SQLite database path (only used when --storage-backend=sqlite)
    #[arg(long, default_value = "./data/kubernetes-rs.db")]
    data_dir: String,

    /// Prometheus server URL for custom metrics (optional)
    #[arg(long)]
    prometheus_url: Option<String>,

    /// ClusterIP range(s) for Services: one CIDR, or two of different IP
    /// families (dual-stack), comma-separated (`--service-cluster-ip-range`).
    #[arg(long, default_value = "10.96.0.0/12")]
    service_cluster_ip_range: String,

    /// Client CA certificate file for mTLS client certificate authentication
    #[arg(long)]
    client_ca_file: Option<String>,

    /// File with the admission control configuration (an
    /// `AdmissionConfiguration`); only the `PodSecurity` plugin's
    /// `exemptions` are read (kube-apiserver `--admission-control-config-file`).
    #[arg(long)]
    admission_control_config_file: Option<String>,

    /// Amount of time to retain events, as a Go duration (`--event-ttl`,
    /// pkg/controlplane/apiserver/options/options.go:162). `0` keeps them
    /// forever.
    #[arg(
        long,
        default_value = "1h",
        value_parser = registry::core::event::parse_event_ttl
    )]
    event_ttl: u64,

    /// `--aggregator-reject-forwarding-redirect`: "Aggregator reject forwarding
    /// redirect response back to client." (pkg/controlplane/apiserver/options/options.go:204,
    /// default true).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    aggregator_reject_forwarding_redirect: bool,

    /// Install the API Priority and Fairness request filter
    /// (`WithPriorityAndFairness`, server/config.go:1027). Upstream enables it
    /// by default (`APIPriorityAndFairness` is GA); it is opt-in here until a
    /// sig-api-machinery conformance run has exercised it.
    #[arg(long, default_value_t = false)]
    enable_priority_and_fairness: bool,

    /// `--request-timeout` (server/config.go:445): the maximum a
    /// non-long-running request may take (`WithRequestDeadline`); a request's
    /// own `?timeout=` can only shorten it.
    #[arg(
        long,
        default_value = "1m0s",
        value_parser = |s: &str| -> Result<std::time::Duration, String> {
            let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
            u64::try_from(ns)
                .map(std::time::Duration::from_nanos)
                .map_err(|_| format!("negative duration {s:?} is not allowed"))
        }
    )]
    request_timeout: std::time::Duration,

    /// `--shutdown-delay-duration` (server/options/server_run_options.go:387,
    /// default 0 from `NewConfig`, config.go:449): the time to keep serving
    /// normally (with `/readyz` failing) after termination starts. A Go
    /// duration in nanoseconds; negative values are rejected by
    /// [`validate_shutdown_options`] as upstream `Validate` does.
    #[arg(
        long,
        default_value = "0s",
        allow_negative_numbers = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    shutdown_delay_duration: i64,

    /// `--shutdown-send-retry-after` (server_run_options.go:392): keep listening
    /// until in-flight non-long-running requests drain, rejecting new ones with
    /// `Retry-After` and `Connection: close`.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    shutdown_send_retry_after: bool,

    /// `--shutdown-watch-termination-grace-period` (server_run_options.go:397):
    /// the maximum time to wait for active watches to drain during shutdown.
    #[arg(
        long,
        default_value = "0s",
        allow_negative_numbers = true,
        value_parser = kubernetes_rs_common::go_duration::parse_go_duration
    )]
    shutdown_watch_termination_grace_period: i64,

    /// `--max-requests-inflight` (server/config.go:443): the limit on
    /// concurrent read-only requests when APF is off (`WithMaxInFlightLimit`),
    /// and with `--max-mutating-requests-inflight` the server concurrency limit
    /// APF divides between priority levels. 0 means no limit.
    #[arg(long, allow_negative_numbers = true, default_value_t = flow_control::DEFAULT_MAX_REQUESTS_IN_FLIGHT)]
    max_requests_inflight: i64,

    /// `--max-mutating-requests-inflight` (server/config.go:444).
    #[arg(long, allow_negative_numbers = true, default_value_t = flow_control::DEFAULT_MAX_MUTATING_REQUESTS_IN_FLIGHT)]
    max_mutating_requests_inflight: i64,

    /// Path to the file that defines the audit policy configuration
    /// (`--audit-policy-file`, pkg/server/options/audit.go:258).
    #[arg(long)]
    audit_policy_file: Option<String>,

    /// Path of the file audit events are written to; `-` is stdout
    /// (`--audit-log-path`, options/audit.go:436).
    #[arg(long)]
    audit_log_path: Option<String>,

    /// Format of saved audits (`--audit-log-format`, options/audit.go:444);
    /// only `json` is supported.
    #[arg(long, default_value = "json")]
    audit_log_format: String,

    /// `--audit-log-maxage` (options/audit.go:438): days to retain rotated
    /// audit logs, by the timestamp in their name; 0 keeps them.
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    audit_log_maxage: i64,

    /// `--audit-log-maxbackup` (options/audit.go:440): rotated files to
    /// retain; 0 means no limit.
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    audit_log_maxbackup: i64,

    /// `--audit-log-maxsize` (options/audit.go:442): megabytes before the
    /// log is rotated; 0 means lumberjack's 100.
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    audit_log_maxsize: i64,

    /// `--audit-log-compress` (options/audit.go:450): gzip rotated files.
    #[arg(long, default_value_t = false)]
    audit_log_compress: bool,

    /// `--audit-log-mode` (AuditBatchOptions.AddFlags, options/audit.go:357):
    /// batch, blocking or blocking-strict.
    #[arg(long, default_value = "blocking")]
    audit_log_mode: String,

    /// `--audit-log-batch-buffer-size` (options/audit.go:362).
    #[arg(long, default_value_t = 10000, allow_negative_numbers = true)]
    audit_log_batch_buffer_size: i64,

    /// `--audit-log-batch-max-size` (options/audit.go:365); the log default
    /// is 1 (`defaultLogBatchConfig`).
    #[arg(long, default_value_t = 1, allow_negative_numbers = true)]
    audit_log_batch_max_size: i64,

    /// `--audit-log-batch-max-wait` (options/audit.go:367).
    #[arg(
        long,
        default_value = "0s",
        value_parser = kubernetes_rs_api_server::authorization_webhook::parse_go_duration
    )]
    audit_log_batch_max_wait: std::time::Duration,

    /// `--audit-log-batch-throttle-enable` (options/audit.go:370).
    #[arg(long, default_value_t = false, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    audit_log_batch_throttle_enable: bool,

    /// `--audit-log-batch-throttle-qps` (options/audit.go:372).
    #[arg(long, default_value_t = 0.0, allow_negative_numbers = true)]
    audit_log_batch_throttle_qps: f32,

    /// `--audit-log-batch-throttle-burst` (options/audit.go:375).
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    audit_log_batch_throttle_burst: i64,

    /// `--audit-log-truncate-enabled` (AuditTruncateOptions.AddFlags,
    /// options/audit.go:415).
    #[arg(long, default_value_t = false, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    audit_log_truncate_enabled: bool,

    /// `--audit-log-truncate-max-batch-size` (options/audit.go:418).
    #[arg(long, default_value_t = 10 * 1024 * 1024, allow_negative_numbers = true)]
    audit_log_truncate_max_batch_size: i64,

    /// `--audit-log-truncate-max-event-size` (options/audit.go:422).
    #[arg(long, default_value_t = 100 * 1024, allow_negative_numbers = true)]
    audit_log_truncate_max_event_size: i64,

    /// `--audit-webhook-config-file` (options/audit.go:539): kubeconfig
    /// defining the audit webhook.
    #[arg(long)]
    audit_webhook_config_file: Option<String>,

    /// `--audit-webhook-initial-backoff` (options/audit.go:541); the
    /// deprecated `--audit-webhook-batch-initial-backoff` sets the same value.
    #[arg(
        long,
        alias = "audit-webhook-batch-initial-backoff",
        default_value = "10s",
        value_parser = kubernetes_rs_api_server::authorization_webhook::parse_go_duration
    )]
    audit_webhook_initial_backoff: std::time::Duration,

    /// `--audit-webhook-version` (options/audit.go:547).
    #[arg(long, default_value = "audit.k8s.io/v1")]
    audit_webhook_version: String,

    /// `--audit-webhook-mode` (AuditBatchOptions.AddFlags, options/audit.go:357):
    /// batch, blocking or blocking-strict.
    #[arg(long, default_value = "batch")]
    audit_webhook_mode: String,

    /// `--audit-webhook-batch-buffer-size` (options/audit.go:362).
    #[arg(long, default_value_t = 10000, allow_negative_numbers = true)]
    audit_webhook_batch_buffer_size: i64,

    /// `--audit-webhook-batch-max-size` (options/audit.go:365).
    #[arg(long, default_value_t = 400, allow_negative_numbers = true)]
    audit_webhook_batch_max_size: i64,

    /// `--audit-webhook-batch-max-wait` (options/audit.go:367).
    #[arg(
        long,
        default_value = "30s",
        value_parser = kubernetes_rs_api_server::authorization_webhook::parse_go_duration
    )]
    audit_webhook_batch_max_wait: std::time::Duration,

    /// `--audit-webhook-batch-throttle-enable` (options/audit.go:370).
    #[arg(long, default_value_t = true, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    audit_webhook_batch_throttle_enable: bool,

    /// `--audit-webhook-batch-throttle-qps` (options/audit.go:372).
    #[arg(long, default_value_t = 10.0, allow_negative_numbers = true)]
    audit_webhook_batch_throttle_qps: f32,

    /// `--audit-webhook-batch-throttle-burst` (options/audit.go:375).
    #[arg(long, default_value_t = 15, allow_negative_numbers = true)]
    audit_webhook_batch_throttle_burst: i64,

    /// `--audit-webhook-truncate-enabled` (AuditTruncateOptions.AddFlags,
    /// options/audit.go:415).
    #[arg(long, default_value_t = false, num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    audit_webhook_truncate_enabled: bool,

    /// `--audit-webhook-truncate-max-batch-size` (options/audit.go:418).
    #[arg(long, default_value_t = 10 * 1024 * 1024, allow_negative_numbers = true)]
    audit_webhook_truncate_max_batch_size: i64,

    /// `--audit-webhook-truncate-max-event-size` (options/audit.go:422).
    #[arg(long, default_value_t = 100 * 1024, allow_negative_numbers = true)]
    audit_webhook_truncate_max_event_size: i64,
}

/// The `AuditWebhookOptions` the `--audit-webhook-*` flags describe.
fn audit_webhook_options(args: &Args) -> kubernetes_rs_api_server::audit_webhook::WebhookOptions {
    use kubernetes_rs_api_server::audit_webhook::{BatchConfig, BatchOptions, WebhookOptions};
    // `int` flags: a negative value is kept so `Validate` can reject it.
    let pos = |v: i64| v.max(0) as usize;
    WebhookOptions {
        config_file: args.audit_webhook_config_file.clone(),
        initial_backoff: args.audit_webhook_initial_backoff,
        group_version: args.audit_webhook_version.clone(),
        batch: BatchOptions {
            mode: args.audit_webhook_mode.clone(),
            batch_config: BatchConfig {
                buffer_size: pos(args.audit_webhook_batch_buffer_size),
                max_batch_size: pos(args.audit_webhook_batch_max_size),
                max_batch_wait: args.audit_webhook_batch_max_wait,
                throttle_enable: args.audit_webhook_batch_throttle_enable,
                throttle_qps: args.audit_webhook_batch_throttle_qps,
                throttle_burst: pos(args.audit_webhook_batch_throttle_burst),
                async_delegate: true,
            },
        },
        truncate: kubernetes_rs_api_server::audit_truncate::TruncateOptions {
            enabled: args.audit_webhook_truncate_enabled,
            config: kubernetes_rs_api_server::audit_truncate::TruncateConfig {
                max_event_size: args.audit_webhook_truncate_max_event_size,
                max_batch_size: args.audit_webhook_truncate_max_batch_size,
            },
        },
    }
}

/// The `AuditBatchOptions` the `--audit-log-mode`/`--audit-log-batch-*` flags
/// describe.
fn audit_log_batch_options(args: &Args) -> kubernetes_rs_api_server::audit_webhook::BatchOptions {
    use kubernetes_rs_api_server::audit_webhook::{BatchConfig, BatchOptions};
    let pos = |v: i64| v.max(0) as usize;
    BatchOptions {
        mode: args.audit_log_mode.clone(),
        batch_config: BatchConfig {
            buffer_size: pos(args.audit_log_batch_buffer_size),
            max_batch_size: pos(args.audit_log_batch_max_size),
            max_batch_wait: args.audit_log_batch_max_wait,
            throttle_enable: args.audit_log_batch_throttle_enable,
            throttle_qps: args.audit_log_batch_throttle_qps,
            throttle_burst: pos(args.audit_log_batch_throttle_burst),
            // `defaultLogBatchConfig`: asynchronous log threads only add lock
            // contention; there is no flag for it.
            async_delegate: false,
        },
    }
}

/// The `AuditTruncateOptions` the `--audit-log-truncate-*` flags describe.
fn audit_log_truncate_options(
    args: &Args,
) -> kubernetes_rs_api_server::audit_truncate::TruncateOptions {
    use kubernetes_rs_api_server::audit_truncate::{TruncateConfig, TruncateOptions};
    TruncateOptions {
        enabled: args.audit_log_truncate_enabled,
        config: TruncateConfig {
            max_event_size: args.audit_log_truncate_max_event_size,
            max_batch_size: args.audit_log_truncate_max_batch_size,
        },
    }
}

/// `AuditLogOptions.Validate` (options/audit.go:453) for the rotation flags.
fn audit_rotation_options(
    args: &Args,
) -> Result<kubernetes_rs_common::audit_rotate::RotationOptions> {
    let mut errs = Vec::new();
    for (flag, v) in [
        ("--audit-log-maxage", args.audit_log_maxage),
        ("--audit-log-maxbackup", args.audit_log_maxbackup),
        ("--audit-log-maxsize", args.audit_log_maxsize),
    ] {
        if v < 0 {
            errs.push(format!("{flag} {v} can't be a negative number"));
        }
    }
    if !errs.is_empty() {
        anyhow::bail!("{}", errs.join("; "));
    }
    Ok(kubernetes_rs_common::audit_rotate::RotationOptions {
        max_size_mb: args.audit_log_maxsize as u64,
        max_age_days: args.audit_log_maxage as u64,
        max_backups: args.audit_log_maxbackup as usize,
        compress: args.audit_log_compress,
    })
}

/// `--audit-policy-file` + `--audit-log-path` build the audit pipeline.
/// Like `WithAudit` (filters/audit.go:42), a missing policy or sink leaves
/// auditing off.
async fn install_audit_from_flags(
    args: &Args,
) -> Result<Vec<std::sync::Arc<kubernetes_rs_api_server::audit_webhook::BufferedBackend>>> {
    if args.audit_log_format != "json" {
        anyhow::bail!(
            "invalid audit log format {:?}: only \"json\" is supported",
            args.audit_log_format
        );
    }
    // `AuditLogOptions.Validate` only checks when the backend is enabled
    // (`enabled()` is Path != "").
    let rotation = if args.audit_log_path.is_some() {
        audit_log_batch_options(args)
            .validate("log")
            .map_err(|e| anyhow::anyhow!("invalid audit log flags: {e}"))?;
        audit_log_truncate_options(args)
            .validate("log")
            .map_err(|e| anyhow::anyhow!("invalid audit log flags: {e}"))?;
        audit_rotation_options(args)?
    } else {
        Default::default()
    };
    // `AuditWebhookOptions.Validate` (only when the webhook is enabled).
    let webhook = audit_webhook_options(args);
    let errs = webhook.validate();
    if !errs.is_empty() {
        anyhow::bail!("invalid audit webhook flags: {}", errs.join(", "));
    }
    // `ApplyTo` (options/audit.go:280-338): without a policy no events are
    // recorded for either backend.
    let Some(policy_file) = &args.audit_policy_file else {
        if args.audit_log_path.is_some() || webhook.enabled() {
            warn!(
                "no audit policy file provided, no events will be recorded for the log or webhook backend"
            );
        }
        return Ok(Vec::new());
    };
    let yaml = std::fs::read_to_string(policy_file)
        .with_context(|| format!("reading --audit-policy-file {policy_file}"))?;
    let policy = audit::Policy::from_yaml(&yaml)
        .map_err(|e| anyhow::anyhow!("{e}: from file {policy_file}"))?;
    let mut sinks: Vec<std::sync::Arc<dyn kubernetes_rs_common::audit::AuditBackend>> = Vec::new();
    let mut buffered = Vec::new();
    if let Some(log_path) = &args.audit_log_path {
        let log: std::sync::Arc<dyn kubernetes_rs_common::audit::AuditBackend> = if log_path == "-"
        {
            std::sync::Arc::new(audit::StdoutAuditBackend)
        } else {
            // `AuditLogOptions.getWriter`: a lumberjack writer over the file.
            std::sync::Arc::new(
                kubernetes_rs_common::audit_rotate::RotatingFileAuditBackend::new(
                    log_path, rotation,
                )
                .with_context(|| format!("opening --audit-log-path {log_path}"))?,
            )
        };
        // `AuditLogOptions.newBackend`: log, then the batch wrap, then truncate.
        let (log, b) = audit_log_batch_options(args).wrap_backend(std::sync::Arc::new(
            kubernetes_rs_api_server::audit_webhook::LogDelegate(log),
        ));
        buffered.extend(b);
        sinks.push(audit_log_truncate_options(args).wrap_backend(log));
    }
    if webhook.enabled() {
        let (backend, b) = webhook.new_backend()?;
        sinks.push(backend);
        buffered.extend(b);
    }
    // `c.AuditBackend = appendBackend(logBackend, dynamicBackend)`.
    let sink: std::sync::Arc<dyn kubernetes_rs_common::audit::AuditBackend> = match sinks.len() {
        0 => {
            warn!("auditing needs --audit-log-path or --audit-webhook-config-file; it is off");
            return Ok(Vec::new());
        }
        1 => sinks.remove(0),
        _ => std::sync::Arc::new(kubernetes_rs_api_server::audit_webhook::UnionBackend(sinks)),
    };
    audit::install_audit(audit::AuditConfig { policy, sink });
    Ok(buffered)
}

/// Flush the buffered audit backends once the requests in flight have drained.
///
/// Upstream runs each backend with `drainedCh.Signaled()` (genericapiserver.go
/// `s.AuditBackend.Run(drainedCh.Signaled())`) and calls `Shutdown` once it
/// closes (plugin/pkg/audit/buffered/buffered.go `Run`): buffered events are
/// sent and in-flight deliveries awaited before the process exits.
async fn flush_audit_backends(
    buffered: &[std::sync::Arc<kubernetes_rs_api_server::audit_webhook::BufferedBackend>],
) {
    if buffered.is_empty() {
        return;
    }
    info!("Shutting down audit backends");
    for b in buffered {
        b.shutdown().await;
    }
}

/// `SetupSignalContext` (apiserver/pkg/server/signal.go): the first
/// SIGTERM/SIGINT signals `stop` (starting the graceful termination), a second
/// one exits the process at once.
fn spawn_stop_signal_handler(stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal) {
    use tokio::signal::unix::{signal, SignalKind};
    let (Ok(mut term), Ok(mut int)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        return;
    };
    tokio::spawn(async move {
        tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
        info!("Received termination signal, starting graceful shutdown");
        stop.signal();
        tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
        std::process::exit(1);
    });
}

/// `ServerRunOptions.Validate` for the shutdown options
/// (server/options/server_run_options.go:220-226).
fn validate_shutdown_options(args: &Args) -> Result<()> {
    let mut errs = Vec::new();
    if args.shutdown_delay_duration < 0 {
        errs.push("--shutdown-delay-duration can not be negative value");
    }
    if args.shutdown_watch_termination_grace_period < 0 {
        errs.push(
            "shutdown-watch-termination-grace-period, if provided, can not be a negative value",
        );
    }
    match errs.as_slice() {
        [] => Ok(()),
        [e] => anyhow::bail!("{e}"),
        many => anyhow::bail!("[{}]", many.join(", ")),
    }
}

/// Apply `--emulated-version`, `--min-compatibility-version` and
/// `--feature-gates`: `ComponentGlobalsRegistry.Set()` then `Validate()`
/// (cmd/kube-apiserver/app/server.go:84-87; staging/src/k8s.io/component-base/compatibility/registry.go:344-451).
fn apply_feature_gates(args: &Args) -> Result<()> {
    let effective_version = kubernetes_rs_common::compatibility::apply_flags(
        &args.emulated_version,
        &args.min_compatibility_version,
        &args.feature_gates,
    )
    .map_err(|e| anyhow::anyhow!("invalid --feature-gates/--emulated-version: {e}"))?;
    // `ComponentGlobalsRegistry.AddMetrics()` (cmd/kube-apiserver/app/server.go:116;
    // component-base/compatibility/registry.go:123-131): record `version_info`.
    kubernetes_rs_common::compat_version_metrics::add_metrics(
        kubernetes_rs_common::compatibility::DEFAULT_KUBE_COMPONENT,
        &effective_version,
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    // `fs.Changed` for the legacy authorization flags needs the raw matches.
    let cmd = <Args as clap::CommandFactory>::command();
    let matches = cmd.clone().get_matches();
    // `s.Flagz = flagz.NamedFlagSetsReader{FlagSets: namedFlagSets}`
    // (cmd/kube-apiserver/app/server.go:131-134).
    zpages::set_flagz_reader(kubernetes_rs_common::flagz::flags_from_clap(&cmd, &matches));
    let mut args = <Args as clap::FromArgMatches>::from_arg_matches(&matches)
        .map_err(|e| e.exit())
        .unwrap();
    args.authorization.mark_legacy_flags_set(&matches);
    // pflag prints `Flag --x has been deprecated, <msg>` to stderr at parse time.
    for msg in args.upstream.deprecation_notices() {
        eprintln!("{msg}");
    }
    args.upstream.validate()?;
    validate_shutdown_options(&args)?;
    // `--tls-min-version` / `--tls-cipher-suites` (serving.go:186-193): a bad
    // value stops startup; a good one constrains every serving listener.
    if let Some(policy) = args.upstream.tls_policy().map_err(|e| anyhow::anyhow!(e))? {
        kubernetes_rs_common::tls::set_serving_tls_policy(policy);
    }
    // `--disable-http2-serving` (serving.go:168): `h2` leaves the ALPN list.
    kubernetes_rs_common::tls::set_disable_http2_serving(
        args.upstream.disable_http2_serving == Some(true),
    );
    args.bind_address =
        upstream_flags::resolve_bind_address(&args.bind_address, args.upstream.secure_port)?;
    // Upstream serves TLS whenever a serving cert/key is configured.
    args.tls |= upstream_flags::implies_tls(&args.tls_cert_file, &args.tls_key_file);
    // `s.Admission.Validate()` + `ApplyTo` (#3415): a bad plugin flag stops startup.
    args.admission
        .validate_and_install()
        .map_err(|e| anyhow::anyhow!("invalid admission flags: {e}"))?;
    let request_header = args
        .request_header
        .resolve(args.client_ca_file.as_deref())?;
    request_timeout::set_request_timeout(args.request_timeout);
    apply_feature_gates(&args)?;
    args.upstream.apply_runtime_config()?;
    args.upstream.apply_watch_cache()?;
    // `TracingOptions.ApplyTo` (options/tracing.go:67): an unreadable or invalid
    // `--tracing-config-file` stops startup.
    if let Some(f) = args
        .upstream
        .tracing_config_file
        .as_deref()
        .filter(|f| !f.is_empty())
    {
        // Span export (tracing.NewProvider) is not implemented; the file is
        // validated only.
        kubernetes_rs_api_server::tracing_config::load_tracing_config(f)
            .map_err(|e| anyhow::anyhow!(e))?;
    }
    args.upstream.apply_storage_media_type()?;
    // `--allow-privileged` (options.go:107, server.go:212): `capabilities.Setup`.
    args.upstream.apply_allow_privileged();
    // `--authentication-token-webhook-config-file` (config.go:195).
    args.upstream.apply_oidc_authenticator()?;
    args.upstream
        .apply_authentication_config(&args.service_account.service_account_issuer)?;
    // `ToAuthenticationConfig` (authentication.go:616-620): `--api-audiences`,
    // defaulting to the service account issuers.
    let api_audiences = if args.service_account.api_audiences.is_empty() {
        args.service_account.service_account_issuer.clone()
    } else {
        args.service_account.api_audiences.clone()
    };
    args.upstream
        .apply_webhook_token_authenticator(&api_audiences)?;
    // `ServerRunOptions.Validate` (server_run_options.go:197-203).
    let limit_errs = max_in_flight_filter::validate_limits(
        args.max_requests_inflight,
        args.max_mutating_requests_inflight,
    );
    if !limit_errs.is_empty() {
        anyhow::bail!("invalid flags: {}", limit_errs.join(", "));
    }
    // `validateClusterIPFlags`: refuse to start on a bad range.
    let service_ranges =
        registry::core::service::ipranges::ServiceIpRanges::parse(&args.service_cluster_ip_range)
            .map_err(|e| anyhow::anyhow!(e))?;

    kubernetes_rs_common::tracing::init_basic_tracing("api-server", &args.log_level)?;
    // The audit metrics register at init upstream (audit/metrics.go).
    kubernetes_rs_api_server::audit_metrics::register_metrics();
    kubernetes_rs_common::dump::install_panic_hook("api-server");
    // `--enable-bootstrap-token-auth` (authentication.go:367): adds the
    // bootstrap-token authenticator to the chain (config.go:156).
    if args.upstream.enable_bootstrap_token_auth == Some(true) {
        kubernetes_rs_middleware::set_bootstrap_token_authenticator(std::sync::Arc::new(
            kubernetes_rs_api_server::bootstrap_token_authenticator::ChainBootstrapTokenAuthenticator,
        ));
    }

    // `--token-auth-file` (authenticator/config.go:134
    // `newAuthenticatorFromTokenFile`): a bad file stops startup.
    if let Some(path) = &args.upstream.token_auth_file {
        let a = kubernetes_rs_middleware::tokenfile::TokenFileAuthenticator::from_csv_path(path)
            .map_err(|e| anyhow::anyhow!("--token-auth-file: {e}"))?;
        info!("Loaded {} static tokens from {path}", a.len());
        kubernetes_rs_middleware::set_token_file_authenticator(std::sync::Arc::new(a));
    }

    for msg in args.upstream.ignored_flags() {
        warn!("{msg}");
    }
    for msg in args.upstream.partial_flags() {
        warn!("{msg}");
    }
    // `--kubelet-certificate-authority`: the kubelet client transport verifies
    // serving certs against it (kubelet_client.go:114-128). Upstream builds
    // that transport at startup and fails on an unreadable CA
    // (`NewNodeConnectionInfoGetter` error), so load it once here.
    if let Some(ca) = &args.upstream.kubelet_certificate_authority {
        kubernetes_rs_streamproxy::set_kubelet_certificate_authority(ca.into())
            .map_err(|e| anyhow::anyhow!(e))?;
        kubernetes_rs_streamproxy::kubelet_ca_roots()
            .map_err(|e| anyhow::anyhow!("--kubelet-certificate-authority: {e}"))?;
    }

    // `--kubelet-client-certificate` / `--kubelet-client-key` (options.go:143-146):
    // the kubelet client identity the proxy transport presents to the kubelet.
    // Upstream builds the transport at startup (`NewNodeConnectionInfoGetter`)
    // whether or not the flags are set, and fails on an unreadable or invalid
    // CA or unreadable credential file (`transport.New` error), but not on a
    // readable malformed pair, which fails per connection (the cert loader is
    // deferred). So apply the flags, then run the startup half of the transport
    // build (flags, env, default files; absent default files stay optional).
    args.upstream
        .apply_kubelet_client_paths()
        .map_err(|e| anyhow::anyhow!("--kubelet-client-certificate/--kubelet-client-key: {e}"))?;
    kubernetes_rs_streamproxy::check_kubelet_transport_startup()
        .map_err(|e| anyhow::anyhow!("kubelet TLS configuration: {e}"))?;

    // `--max-connection-bytes-per-sec` -> `capabilities.Initialize`
    // (pkg/capabilities/capabilities.go:33), read by the throttled upgrade-aware
    // proxy (pod exec/attach/portforward).
    kubernetes_rs_streamproxy::set_max_bytes_per_sec(args.upstream.max_connection_bytes_per_sec);

    kubernetes_rs_api_server::handlers::node_conn::set_preferred_address_types(
        args.upstream.kubelet_preferred_address_types.clone(),
    );

    let mut image_policy_config = None;
    if let Some(path) = &args.admission_control_config_file {
        let yaml = std::fs::read_to_string(path)
            .with_context(|| format!("reading --admission-control-config-file {path}"))?;
        let exemptions = admission::PodSecurityExemptions::from_admission_configuration(
            &yaml,
            std::path::Path::new(path),
        )
        .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?;
        admission::install_pod_security_exemptions(exemptions);
        let limited = admission::resourcequota::config::from_admission_configuration(
            &yaml,
            std::path::Path::new(path),
        )
        .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?;
        admission::resourcequota::config::install_limited_resources(limited);
        admission::pod_plugins::install_from_admission_configuration(
            &yaml,
            std::path::Path::new(path),
        )
        .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?;
        image_policy_config = admission::config::plugin_configuration_for(
            &yaml,
            std::path::Path::new(path),
            "ImagePolicyWebhook",
        )
        .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?;
        // The webhook plugins' `kubeConfigFile` (webhook/config/kubeconfig.go
        // `LoadConfig`) feeds each plugin's own `AuthenticationInfoResolver`.
        use kubernetes_rs_admission_webhook::transport::Plugin;
        for (plugin, name) in [
            (Plugin::Validating, "ValidatingAdmissionWebhook"),
            (Plugin::Mutating, "MutatingAdmissionWebhook"),
        ] {
            let Some(cfg) = admission::config::plugin_configuration_for(
                &yaml,
                std::path::Path::new(path),
                name,
            )
            .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?
            else {
                continue;
            };
            let kubeconfig = kubernetes_rs_admission_webhook::auth_info::load_kubeconfig_path(&cfg)
                .map_err(|e| anyhow::anyhow!("{name} configuration: {e}"))?;
            kubernetes_rs_admission_webhook::auth_info::set_auth_info_resolver(
                plugin,
                kubernetes_rs_admission_webhook::auth_info::AuthInfoResolver::from_kubeconfig_path(
                    &kubeconfig,
                )
                .map_err(|e| anyhow::anyhow!("{name} kubeConfigFile {kubeconfig}: {e}"))?,
            );
        }
    }
    admission::image_policy::install_from_config(image_policy_config.as_deref())?;
    // `eventratelimit.Register` builds the plugin when it is enabled, and
    // fails the server's start on a missing or invalid configuration
    // (admission.go:46-62: `LoadConfiguration(nil)` is the empty default,
    // which `ValidateConfiguration` rejects as "must not be empty").
    if admission::plugins::enabled(admission::event_rate_limit::PLUGIN_NAME) {
        let config = match &args.admission_control_config_file {
            Some(path) => {
                let yaml = std::fs::read_to_string(path)
                    .with_context(|| format!("reading --admission-control-config-file {path}"))?;
                admission::config::plugin_configuration_for(
                    &yaml,
                    std::path::Path::new(path),
                    admission::event_rate_limit::PLUGIN_NAME,
                )
                .map_err(|e| anyhow::anyhow!("parsing {path}: {e}"))?
            }
            None => None,
        };
        let plugin = admission::event_rate_limit::EventRateLimit::from_config(config.as_deref())
            .map_err(|e| {
                anyhow::anyhow!(
                    "failed to initialize plugin {}: {e}",
                    admission::event_rate_limit::PLUGIN_NAME
                )
            })?;
        admission::event_rate_limit::install(plugin);
    }

    let audit_buffered = install_audit_from_flags(&args).await?;

    info!(
        "Starting kubernetes-rs API Server {}",
        kubernetes_rs_common::build_info::version_line()
    );

    // Initialize storage
    let storage_config = match args.storage_backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            info!("Using SQLite storage backend at: {}", args.data_dir);
            if args.upstream.etcd_cafile.is_some()
                || args.upstream.etcd_certfile.is_some()
                || args.upstream.etcd_keyfile.is_some()
            {
                warn!(
                    "--etcd-cafile/--etcd-certfile/--etcd-keyfile are ignored with --storage-backend=sqlite"
                );
            }
            StorageConfig::Sqlite {
                path: args.data_dir.clone(),
            }
        }
        _ => {
            let etcd_endpoints: Vec<String> = args
                .etcd_servers
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            info!("Connecting to etcd: {:?}", etcd_endpoints);
            // `--etcd-cafile` / `--etcd-certfile` / `--etcd-keyfile`
            // (etcd.go:177-183): load and validate the client TLS config once
            // at startup; a failure stops the server here, before serving.
            let etcd_tls = args.upstream.etcd_tls()?;
            StorageConfig::Etcd {
                endpoints: etcd_endpoints,
                tls: etcd_tls,
            }
        }
    };
    // `--etcd-servers-overrides` is validated like `EtcdOptions.Validate`
    // (etcd.go:111); routing a resource to its own etcd is not implemented.
    if !args.upstream.etcd_servers_overrides()?.is_empty() {
        warn!("--etcd-servers-overrides is validated but not applied: all resources use --etcd-servers");
    }
    // `--encryption-provider-config` (LoadEncryptionConfig,
    // encryptionconfig/config.go:226): a bad file stops startup, as upstream.
    // The server's "Stop" lifecycle signal (`ctx` of `RunWithContext`), created
    // early so the reload controller's `Run(ctx)` ends with the server.
    let stop = kubernetes_rs_middleware::lifecycle::LifecycleSignal::new("Stop");
    let transformers = match &args.upstream.encryption_provider_config {
        Some(path) => {
            let (set, hash) =
                kubernetes_rs_api_server::encryption_config::load_encryption_config_with_hash(path)
                    .map_err(|e| anyhow::anyhow!("--encryption-provider-config: {e}"))?;
            info!("Encryption at rest configured from {path}");
            let handle = kubernetes_rs_storage::transform::TransformerHandle::new(Arc::new(set));
            // etcd.go:304 `start-encryption-provider-config-automatic-reload`.
            if args.upstream.encryption_provider_config_automatic_reload == Some(true) {
                use kubernetes_rs_api_server::encryption_reload as er;
                let api_server_id = std::env::var("HOSTNAME").unwrap_or_default();
                kubernetes_rs_api_server::encryption_config_metrics::record_encryption_config_last_config_info(
                    &api_server_id,
                    &hash,
                );
                let controller = er::DynamicEncryptionConfigContent::new(
                    "encryption-provider-config-automatic-reload-controller",
                    path,
                    handle.clone(),
                    &hash,
                    &api_server_id,
                );
                tokio::spawn(controller.run(er::FILE_CHANGE_POLL_DURATION, stop.clone()));
            }
            Some(handle)
        }
        None => None,
    };
    let storage = Arc::new(
        StorageBackend::new_with_options(
            storage_config,
            args.etcd_compaction_interval,
            transformers,
        )
        .await?
        .with_etcd_key_prefix(&args.upstream.etcd_prefix),
    );

    // Initialize TokenManager — prefer RSA keys for RS256 (K8s OIDC compatible),
    // fall back to HMAC HS256 if no RSA keys found.
    info!("Initializing TokenManager");
    let service_account = args.service_account.to_options();
    let token_manager = Arc::new(
        TokenManager::new_auto(args.jwt_secret.as_bytes())
            .with_service_account_options(&service_account)?
            .with_external_address(kubernetes_rs_api_server::bootstrap::external_address(
                args.external_hostname.as_deref(),
                kubernetes_rs_api_server::bootstrap::AdvertiseAddress::new(
                    args.advertise_address,
                    &args.bind_address,
                ),
                &args.bind_address,
            )?),
    );
    kubernetes_rs_api_server::log_openid_metadata_status(&token_manager);

    // Egress selector and aggregator service resolver, installed as `run` does
    // and before the authorizer takes the selector's `Lookup`.
    kubernetes_rs_api_server::install_server_options(&kubernetes_rs_api_server::ApiServerConfig {
        bind_address: args.bind_address.clone(),
        egress_selector_config_file: args.egress_selector.config_file.clone(),
        enable_aggregator_routing: args.enable_aggregator_routing,
        ..Default::default()
    })?;

    // Authorizer chain, shared with the all-in-one entry point (#2679).
    if args.skip_auth {
        warn!("⚠️  AUTHENTICATION AND AUTHORIZATION DISABLED - INSECURE MODE");
        warn!("⚠️  Using AlwaysAllowAuthorizer - all requests will be permitted");
        warn!("⚠️  This should ONLY be used in development/testing environments");
    }
    let authorizer = kubernetes_rs_api_server::authorizer::build_authorizer_with_config(
        storage.clone(),
        args.skip_auth,
        &args.authorization.authorization_mode,
        &args.authorization.authorization_policy_file,
        &args.authorization.webhook,
        &args.authorization.authorization_config,
        args.authorization.legacy_flags_set,
    )?;

    // Initialize Metrics Registry
    info!("Initializing Metrics Registry");
    let metrics = Arc::new(MetricsRegistry::new().with_api_server_metrics()?);

    let api_config = kubernetes_rs_api_server::ApiServerConfig {
        bind_address: args.bind_address.clone(),
        advertise_address: args.advertise_address,
        external_hostname: args.external_hostname.clone(),
        tls: args.tls,
        tls_cert_file: args.tls_cert_file.clone(),
        tls_key_file: args.tls_key_file.clone(),
        tls_self_signed: args.tls_self_signed,
        tls_san: args.tls_san.clone(),
        skip_auth: args.skip_auth,
        client_ca_file: args.client_ca_file.clone(),
        service_node_port_range: args.service_node_port_range,
        service_account,
        authorization_mode: args.authorization.authorization_mode.clone(),
        authorization_policy_file: args.authorization.authorization_policy_file.clone(),
        authorization_webhook: args.authorization.webhook.clone(),
        authorization_config: args.authorization.authorization_config.clone(),
        authorization_legacy_flags_set: args.authorization.legacy_flags_set,
        egress_selector_config_file: args.egress_selector.config_file.clone(),
        enable_aggregator_routing: args.enable_aggregator_routing,
        ..Default::default()
    };
    let prepared_tls = kubernetes_rs_api_server::prepare_tls_for_config(&api_config)?;
    let ca_cert_pem = prepared_tls
        .as_ref()
        .and_then(|prepared| prepared.ca_cert_pem().map(str::to_string));

    // Bootstrap kubernetes Service Endpoints with dynamic IP discovery
    let api_port = args
        .bind_address
        .split(':')
        .next_back()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(6443);

    // `NewDynamicServingContentFromFiles("aggregator-proxy-cert", ...)` +
    // `RunOnce` (kube-aggregator apiserver.go:297-307): a bad pair stops startup.
    kubernetes_rs_api_server::handlers::aggregator::install_proxy_client_certs(
        args.upstream.proxy_client_cert_file.as_deref(),
        args.upstream.proxy_client_key_file.as_deref(),
    )?;

    let crd_controllers: Arc<registry::apiextensions::controller_queue::CrdControllers> =
        Default::default();
    kubernetes_rs_api_server::startup::register_post_start_hooks(
        storage.clone(),
        api_port,
        service_ranges.api_server_service_ip(),
        kubernetes_rs_api_server::bootstrap::AdvertiseAddress::new(
            args.advertise_address,
            &args.bind_address,
        ),
        service_ranges.cidrs(),
        kubernetes_rs_api_server::startup::ClusterAuthnInputs {
            ca_cert_pem: ca_cert_pem.as_deref(),
            client_ca_file: args.client_ca_file.as_deref(),
            request_header: request_header.as_ref(),
        },
        {
            let c = Arc::clone(&crd_controllers);
            move |s| {
                registry::apiextensions::customresourcedefinition::start_controllers(s, c);
            }
        },
    )
    .await;

    // Initialize Prometheus client for custom metrics (if URL provided)
    let prometheus_client = if let Some(url) = args.prometheus_url {
        info!("Initializing Prometheus client: {}", url);
        match PrometheusClient::new(url.clone()) {
            Ok(client) => {
                info!("Prometheus client initialized successfully");
                Some(Arc::new(client))
            }
            Err(e) => {
                warn!("Failed to initialize Prometheus client: {}. Custom metrics will return mock data.", e);
                None
            }
        }
    } else {
        info!("Prometheus URL not provided, custom metrics will return mock data");
        None
    };

    kubernetes_rs_api_server::upgrade_aware::set_reject_forwarding_redirects(
        args.aggregator_reject_forwarding_redirect,
    );
    // API Priority and Fairness: installed before the router is built, which
    // layers it on the protected routes when present (#2704).
    post_start_hooks::register_generic_server_hooks(
        post_start_hooks::global(),
        kubernetes_rs_api_server::shared_informer_factory::global(),
        storage.clone(),
        args.enable_priority_and_fairness,
    );
    let mut apf_debug: Option<Arc<dyn kubernetes_rs_api_server::flow_control_debug::ApfDebug>> =
        None;
    if args.enable_priority_and_fairness {
        let engine = Arc::new(flow_control::FlowControlEngine::with_limits(
            storage.clone(),
            args.max_requests_inflight,
            args.max_mutating_requests_inflight,
        ));
        engine
            .initialize()
            .await
            .map_err(|e| anyhow::anyhow!("initializing API Priority and Fairness: {e}"))?;
        apf_debug = Some(engine.clone());
        let apf = Arc::new(flow_control_filter::ApfFilter::new(
            engine.clone(),
            flow_control_filter::DEFAULT_REQUEST_TIMEOUT / 4,
        ));
        // The `priority-and-fairness-config-consumer`, `priority-and-fairness-filter`
        // and `storage-object-count-tracker-hook` post-start hooks
        // (server/config.go:921-970). The senders live for the process; the
        // server never signals stop.
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        std::mem::forget(stop_tx);
        let tracker = apf.object_count_tracker();
        flow_control_filter::register_post_start_hooks(
            post_start_hooks::global(),
            engine,
            tracker.clone(),
            stop_rx.clone(),
        );
        // `Store.startObservingCount` (store.go:1638): poll the stores' object
        // counts into the tracker for the list estimator.
        tokio::spawn(flow_control_stats_poller::run(
            storage.clone(),
            tracker,
            flow_control_stats_poller::COUNT_METRIC_POLL_PERIOD,
            stop_rx,
        ));
        flow_control_filter::install_flow_control(apf);
        info!("API Priority and Fairness enabled");
    } else {
        // `c.FlowControl == nil`: `WithMaxInFlightLimit` (server/config.go:1033).
        // A limit of 0 leaves that kind of request unlimited.
        if let Some(limits) = max_in_flight_filter::MaxInFlight::new(
            args.max_requests_inflight as usize,
            args.max_mutating_requests_inflight as usize,
        ) {
            max_in_flight_filter::install_max_in_flight(Arc::new(limits));
            info!(
                "Max-in-flight limiter enabled: {} read-only, {} mutating",
                args.max_requests_inflight, args.max_mutating_requests_inflight
            );
        }
        // `storage-object-count-tracker-hook` is registered whenever the
        // tracker exists (server/config.go:961-970), APF or not.
        flow_control_filter::register_object_count_tracker_hook_without_apf(
            post_start_hooks::global(),
        );
    }

    // Create shared state with CA certificate and Prometheus client
    // `generic.Plugin.ValidateInitialization` starts the MutatingAdmissionPolicy
    // source when the gate is on (generic/plugin.go:137-198); `None` otherwise.
    let mutating_admission_policy =
        admission::policy_install::new_mutating_policy_plugin(storage.clone(), authorizer.clone())
            .await;

    let state = Arc::new(
        ApiServerState::new(storage, token_manager, authorizer, metrics, args.skip_auth)
            .with_apf_debug(apf_debug)
            .with_mutating_admission_policy(mutating_admission_policy)
            .with_service_cluster_ip_ranges(&service_ranges)
            .with_ca_cert(ca_cert_pem)
            .with_extension(crd_controllers)
            .with_service_node_port_range(registry::core::service::portallocator::PortRange {
                base: args.service_node_port_range.base,
                size: args.service_node_port_range.size,
            })
            .with_event_ttl(args.event_ttl)
            .with_etcd_check_timeouts(args.etcd_healthcheck_timeout, args.etcd_readycheck_timeout)
            .with_profiling_enabled(args.upstream.profiling_enabled())
            .with_contention_profiling_enabled(args.upstream.contention_profiling_enabled())
            .with_prometheus_client(prometheus_client)
            .with_anonymous_enabled(args.upstream.anonymous_enabled())
            .with_cors(args.upstream.cors().map_err(anyhow::Error::msg)?)
            .with_hsts(args.upstream.hsts().map_err(anyhow::Error::msg)?),
    );

    // The ClusterIP and NodePort repair loops; startup waits for their
    // first passes. The ClusterIP repair also creates the IPAddress of
    // every Service stored without one.
    bootstrap::start_service_ip_repair_controllers(&state).await?;

    // Build router
    // `Config.ShutdownSendRetryAfter` / `ShutdownWatchTerminationGracePeriod`
    // gate the retry-after / watch-termination filters in
    // `DefaultBuildHandlerChain` (config.go:1072-1082); set before the chain
    // is built.
    lifecycle::configure(
        args.shutdown_send_retry_after,
        std::time::Duration::from_nanos(args.shutdown_watch_termination_grace_period.max(0) as u64),
    );
    let app = router::build_router(state);
    // server/config.go:1075:
    //   `c.SecureServing != nil && !c.SecureServing.DisableHTTP2 && c.GoawayChance > 0`
    // mounts WithProbabilisticGoaway. The filter marks the response; the
    // connection is closed by `accept_loop`'s per-connection GOAWAY
    // (`CloseOnResponse`), so the TLS listener below is served by it then.
    let goaway_chance = args
        .upstream
        .goaway_chance
        .filter(|c| *c > 0.0 && args.tls && args.upstream.disable_http2_serving != Some(true));
    let app = match goaway_chance {
        Some(chance) => {
            kubernetes_rs_middleware::secure_serving::filters::with_probabilistic_goaway(
                app, chance,
            )
        }
        None => app,
    };

    // `--debug-socket-path`: serve the unprotected /debug/pprof and /debug/flags
    // routes on an unauthenticated unix socket (installAPI, config.go:1111-1116;
    // genericapiserver.go:534-537). Errors are logged and the socket simply stops
    // serving -- the main server keeps running, as upstream does.
    if let Some(socket_path) = args.upstream.debug_socket_path.clone() {
        let app = kubernetes_rs_api_server::debug_socket::build_debug_socket_router(matches!(
            args.upstream.contention_profiling,
            Some(true)
        ));
        tokio::spawn(async move {
            if let Err(e) =
                kubernetes_rs_api_server::debug_socket::run_debug_socket(&socket_path, app).await
            {
                warn!("debug socket: {e:#}");
            }
        });
    }

    // `RunWithContext`'s [graceful-termination] sequence
    // (server/genericapiserver.go:525-700), started on SIGTERM/SIGINT.
    let shutdown_cfg = kubernetes_rs_api_server::lifecycle::ShutdownConfig::from_flags(
        args.shutdown_delay_duration,
        args.shutdown_send_retry_after,
        args.shutdown_watch_termination_grace_period,
        args.request_timeout,
    );
    let listener_stopped =
        kubernetes_rs_middleware::lifecycle::LifecycleSignal::new("ListenerStopped");
    let lifecycle = kubernetes_rs_api_server::lifecycle::lifecycle();
    let (stop_http_server, termination) =
        lifecycle.graceful_termination(&shutdown_cfg, stop.clone(), listener_stopped.clone());
    let drained = lifecycle.signals.in_flight_requests_drained.clone();
    let termination = tokio::spawn(async move {
        termination.await;
        drained.signaled().await;
        flush_audit_backends(&audit_buffered).await;
    });
    // The `MuxAndDiscoveryComplete` goroutine of `RunWithContext`
    // (genericapiserver.go:541-556).
    kubernetes_rs_api_server::lifecycle::watch_mux_and_discovery_complete(stop.clone());
    spawn_stop_signal_handler(stop);
    let http_server_shutdown_timeout = shutdown_cfg.http_server_shutdown_timeout();
    // `stopHTTPServerCtx`: the HTTP server stops listening (and drains
    // connections for `shutdownTimeout`) when this signal fires.
    let server_handle = axum_server::Handle::new();
    {
        let (handle, stop_http) = (server_handle.clone(), stop_http_server.clone());
        tokio::spawn(async move {
            stop_http.signaled().await;
            handle.graceful_shutdown(Some(http_server_shutdown_timeout));
        });
    }

    // Start server (with or without TLS)
    if args.tls {
        info!("TLS enabled - starting HTTPS server");

        let tls_config = prepared_tls
            .ok_or_else(|| anyhow::anyhow!("TLS config unavailable"))?
            .into_tls_config();

        // `--client-ca-file` enables x509 client-cert authentication: build an
        // mTLS server config (client cert OPTIONAL — bearer-token clients still
        // connect) and serve via PeerCertAcceptor so the verified cert reaches
        // handlers for CN→user / O→groups mapping (#1129). Without it, plain
        // serving-only TLS as before.
        let client_cas = kubernetes_rs_api_server::request_header_authentication::client_ca_files(
            args.client_ca_file.as_deref(),
            request_header.as_ref(),
        );
        let client_cert_authn = !client_cas.is_empty();
        // `--client-ca-file` / `--requestheader-client-ca-file` are dynamic CA
        // providers: edits to the files take effect without a restart (#3426).
        let (mtls, plain_config) = if client_cert_authn {
            info!(
                "Client certificate authentication enabled (CAs: {})",
                client_cas.join(", ")
            );
            (
                Some(
                    kubernetes_rs_api_server::request_header_authentication::mtls_acceptor(
                        tls_config,
                        args.client_ca_file.as_deref(),
                        request_header.as_ref(),
                    )?,
                ),
                None,
            )
        } else {
            (
                None,
                Some(RustlsConfig::from_config(tls_config.into_server_config()?)),
            )
        };

        info!("HTTPS server listening on {}", args.bind_address);
        let addr = args.bind_address.parse()?;

        // Configure HTTP/2 settings to match K8s API server (see [`tune_http2`]).
        // `apply_http2_tuning!` keeps the two acceptor branches (mTLS vs
        // serving-only) in sync.
        macro_rules! apply_http2_tuning {
            ($server:expr) => {{
                tune_http2($server.http_builder());
            }};
        }

        if goaway_chance.is_some() {
            // Per-connection GOAWAY needs the hyper connection, which
            // `axum_server` does not expose: serve with the shared accept loop
            // (`CloseOnResponse` -> `Connection::graceful_shutdown`).
            let acceptor = match mtls {
                Some((acceptor, ca_reload)) => {
                    // The CA/cert reload tasks must outlive the server.
                    std::mem::forget(ca_reload);
                    acceptor
                }
                None => kubernetes_rs_api_server::peer_cert_acceptor::PeerCertAcceptor::new(
                    plain_config.expect("set when no client CA"),
                ),
            };
            let mut builder =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
            tune_http2(&mut builder);
            let listener = tokio::net::TcpListener::bind(addr).await?;
            // `stopHTTPServerCtx` -> `server.Shutdown(ctx)` with
            // `shutdownTimeout` (secure_serving.go:233-243): stop accepting,
            // GOAWAY and drain connections, drop what is left after the timeout.
            let serve_handle = kubernetes_rs_middleware::secure_serving::serve::ServeHandle::new();
            {
                let (handle, stop_http) = (serve_handle.clone(), stop_http_server.clone());
                tokio::spawn(async move {
                    stop_http.signaled().await;
                    handle.graceful_shutdown(Some(http_server_shutdown_timeout));
                });
            }
            // Falls through to the shared epilogue below.
            kubernetes_rs_middleware::secure_serving::serve::accept_loop(
                listener,
                app,
                acceptor,
                builder,
                serve_handle,
            )
            .await?;
        } else if let Some((acceptor, _ca_reload)) = mtls {
            let mut server = axum_server::bind(addr).acceptor(acceptor);
            apply_http2_tuning!(server);
            server
                .handle(server_handle.clone())
                .serve(kubernetes_rs_api_server::serve_service(app))
                .await?;
        } else {
            let mut server =
                axum_server::bind_rustls(addr, plain_config.expect("set when no client CA"));
            apply_http2_tuning!(server);
            server
                .handle(server_handle.clone())
                .serve(kubernetes_rs_api_server::serve_service(app))
                .await?;
        }
    } else {
        info!("TLS disabled - starting HTTP server (not recommended for production)");
        info!("API Server listening on {}", args.bind_address);
        // Served by `axum_server` so the shared handle enforces the
        // `shutdownTimeout` (secure_serving.go:233-243): `axum::serve`'s
        // graceful shutdown waits for every connection without a bound.
        // `TcpListener::bind` accepted a `host:port` name (`localhost:6443`):
        // keep that by resolving it first, as `axum_server::bind` wants an address.
        let addr = tokio::net::lookup_host(&args.bind_address)
            .await?
            .next()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "--bind-address {} resolved to no address",
                    args.bind_address
                )
            })?;
        axum_server::bind(addr)
            .handle(server_handle.clone())
            .serve(kubernetes_rs_api_server::serve_service(app))
            .await?;
    }

    // The listener is closed and its connections drained: signal
    // `HTTPServerStoppedListening` and wait for the audit backends to flush.
    listener_stopped.signal();
    let _ = termination.await;
    Ok(())
}

/// HTTP/2 settings matching K8s secure_serving.go:175-199: MaxConcurrentStreams
/// 100 / MaxUploadBufferPerStream 256KB / IdleTimeout 90s upstream.
///
/// Hyper defaults (64KB window, 200 streams) cause watch stream stalls with many
/// concurrent watches: the flow control windows fill up and events can't be
/// delivered, causing client-go's "Watch failed: context canceled" errors.
fn tune_http2(
    builder: &mut hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
) {
    // Set timer first: required for HTTP/2 keepalive to function.
    builder
        .http2()
        .timer(hyper_util::rt::TokioTimer::new())
        .initial_stream_window_size(256 * 1024) // 256KB per stream (K8s: 256KB)
        .initial_connection_window_size(256 * 1024 * 100) // 25MB total (K8s: 256KB * 100)
        .max_concurrent_streams(1000) // watch timeout (2min) handles stream recycling
        // HTTP/2 PING keepalive: network intermediaries (Podman Machine
        // virtio-net, Docker Desktop proxy) may close idle TCP connections,
        // killing watch streams with "context canceled". K8s Go server uses
        // net.KeepAlive = 3 minutes on the TCP listener.
        .keep_alive_interval(std::time::Duration::from_secs(30))
        .keep_alive_timeout(std::time::Duration::from_secs(20));
}

#[cfg(test)]
mod tests {
    use super::*;
    use kubernetes_rs_common::feature_gates::{self, Feature};

    /// Shutdown flags (server_run_options.go:387-399): defaults, parsing and
    /// `Validate`.
    #[test]
    fn shutdown_flags() {
        let a = |extra: &[&str]| {
            let mut v = vec!["api-server"];
            v.extend_from_slice(extra);
            Args::try_parse_from(v).unwrap()
        };
        let d = a(&[]);
        assert_eq!(d.shutdown_delay_duration, 0);
        assert!(!d.shutdown_send_retry_after);
        assert_eq!(d.shutdown_watch_termination_grace_period, 0);
        assert!(validate_shutdown_options(&d).is_ok());
        let s = a(&[
            "--shutdown-delay-duration=70s",
            "--shutdown-send-retry-after",
            "--shutdown-watch-termination-grace-period=1m",
        ]);
        assert_eq!(s.shutdown_delay_duration, 70_000_000_000);
        assert!(s.shutdown_send_retry_after);
        assert_eq!(s.shutdown_watch_termination_grace_period, 60_000_000_000);
        assert!(!a(&["--shutdown-send-retry-after=false"]).shutdown_send_retry_after);
        assert!(a(&["--shutdown-send-retry-after=true"]).shutdown_send_retry_after);
        // pflag gives a bool NoOptDefVal "true", so `--flag false` leaves
        // `false` as a positional; the separated form must be rejected.
        assert!(
            Args::try_parse_from(["api-server", "--shutdown-send-retry-after", "false"]).is_err()
        );
        let e = validate_shutdown_options(&a(&["--shutdown-delay-duration=-1s"])).unwrap_err();
        assert_eq!(
            e.to_string(),
            "--shutdown-delay-duration can not be negative value"
        );
        let e = validate_shutdown_options(&a(&[
            "--shutdown-delay-duration=-1s",
            "--shutdown-watch-termination-grace-period=-2s",
        ]))
        .unwrap_err();
        assert!(e.to_string().starts_with("[--shutdown-delay-duration"));
        assert!(Args::try_parse_from(["api-server", "--shutdown-delay-duration=abc"]).is_err());
    }

    /// `--etcd-compaction-interval` (server/options/etcd.go:193): default
    /// `DefaultCompactInterval` (5m), a Go duration, `0` disables.
    #[test]
    fn etcd_compaction_interval_flag() {
        let d = |extra: &[&str]| {
            let mut a = vec!["api-server"];
            a.extend_from_slice(extra);
            Args::try_parse_from(a).unwrap().etcd_compaction_interval
        };
        assert_eq!(d(&[]), std::time::Duration::from_secs(300));
        assert_eq!(
            d(&["--etcd-compaction-interval=10m"]),
            std::time::Duration::from_secs(600)
        );
        assert_eq!(
            d(&["--etcd-compaction-interval=0"]),
            std::time::Duration::ZERO
        );
        assert!(Args::try_parse_from(["api-server", "--etcd-compaction-interval=-1s"]).is_err());
        assert!(Args::try_parse_from(["api-server", "--etcd-compaction-interval=abc"]).is_err());
    }

    /// `--etcd-healthcheck-timeout` / `--etcd-readycheck-timeout`
    /// (server/options/etcd.go:202-206): Go durations defaulting to 2s.
    #[test]
    fn etcd_check_timeout_flags() {
        let parse = |extra: &[&str]| {
            let mut a = vec!["api-server"];
            a.extend_from_slice(extra);
            Args::try_parse_from(a).unwrap()
        };
        let a = parse(&[]);
        assert_eq!(
            a.etcd_healthcheck_timeout,
            std::time::Duration::from_secs(2)
        );
        assert_eq!(a.etcd_readycheck_timeout, std::time::Duration::from_secs(2));
        let a = parse(&[
            "--etcd-healthcheck-timeout=500ms",
            "--etcd-readycheck-timeout=5s",
        ]);
        assert_eq!(
            a.etcd_healthcheck_timeout,
            std::time::Duration::from_millis(500)
        );
        assert_eq!(a.etcd_readycheck_timeout, std::time::Duration::from_secs(5));
        assert!(Args::try_parse_from(["api-server", "--etcd-readycheck-timeout=-1s"]).is_err());
    }

    /// `--feature-gates` must parse and be applicable (upstream
    /// `featureGate.AddFlag`, component-base/featuregate/feature_gate.go:912).
    #[test]
    #[serial_test::serial]
    fn feature_gates_flag_enables_cross_namespace_volume_data_source() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from([
            "api-server",
            "--feature-gates=CrossNamespaceVolumeDataSource=true",
        ])
        .expect("--feature-gates must be accepted");
        let _guard = feature_gates::with_feature(Feature::CrossNamespaceVolumeDataSource, false);
        apply_feature_gates(&args).unwrap();
        assert!(feature_gates::enabled(
            Feature::CrossNamespaceVolumeDataSource
        ));
        feature_gates::reset_to_defaults();
    }

    /// `--emulated-version` / `--min-compatibility-version` reach the gates
    /// (compatibility/registry.go:344-428): a 1.35-only gate is PreAlpha at 1.34.
    #[test]
    #[serial_test::serial]
    fn emulated_version_flag_changes_gate_defaults() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from([
            "api-server",
            "--emulated-version=1.34",
            "--min-compatibility-version=1.33",
        ])
        .unwrap();
        apply_feature_gates(&args).unwrap();
        assert_eq!(
            feature_gates::emulation_version().to_string(),
            "1.34",
            "emulation version"
        );
        assert!(!feature_gates::enabled(
            Feature::StructuredAuthenticationConfigurationJWKSMetrics
        ));
        let args = Args::try_parse_from(["api-server", "--emulated-version=1.30"]).unwrap();
        let err = apply_feature_gates(&args).unwrap_err().to_string();
        assert!(
            err.contains("emulation version 1.30 is not between [1.32, 1.35]"),
            "{err}"
        );
        feature_gates::reset_to_defaults();
    }

    #[test]
    #[serial_test::serial]
    fn feature_gates_flag_rejects_unknown_gate() {
        feature_gates::reset_to_defaults();
        let args = Args::try_parse_from(["api-server", "--feature-gates=NoSuchGate=true"]).unwrap();
        assert!(apply_feature_gates(&args).is_err());
        feature_gates::reset_to_defaults();
    }
}
