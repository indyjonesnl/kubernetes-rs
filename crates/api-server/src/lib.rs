// Modules name the shared process-global state through the extern crate path
// (`kubernetes_rs_api_server::...`), which `self` aliases here.
extern crate self as kubernetes_rs_api_server;

pub use kubernetes_rs_admission_webhook as admission_webhook;
pub use kubernetes_rs_admission_webhook::cel_evaluators as cel;
pub use kubernetes_rs_apiserver_admission as admission;
pub use kubernetes_rs_apiserver_aggregator::{
    aggregated_discovery, aggregator, aggregator_mux, apiservice_registration, openapi_aggregator,
    openapiv3_aggregator, upgrade_aware,
};
pub use kubernetes_rs_apiserver_bootstrap as bootstrap;
pub use kubernetes_rs_apiserver_core::{
    abac, apiserver_identity, apiserver_request_metrics, audit, audit_metrics,
    authorization_config, authorization_config_metrics, authorization_match_conditions,
    authorization_metrics, authorization_reload, authorization_webhook,
    authorization_webhook_metrics, authorizer, cache_metrics, cache_watcher, deprecation,
    dynamic_certificates, egress_http, egress_selector, flow_control, flow_control_conc_alloc,
    flow_control_debug, flow_control_integrator, flow_control_metrics, flow_control_queueset,
    list_options, list_revision, node_graph_populator, node_restriction, patch, post_start_hooks,
    pre_shutdown_hooks, request_scope, response, served_rest_mapper, shared_informer_factory,
    watch_cache,
};
pub use kubernetes_rs_apiserver_endpoints::{endpoints, state};
pub use kubernetes_rs_apiserver_plumbing::{
    audit_format, audit_truncate, audit_webhook, authentication_config, authentication_reload,
    authorization_filter, autoregister, bootstrap_token_authenticator, crd_openapi,
    crdregistration, debug_socket, encryption_config, encryption_config_metrics, encryption_kms,
    encryption_reload, flow_control_filter, flow_control_object_count, flow_control_stats_poller,
    flow_control_watch_tracker, flow_control_work_estimator, gnostic, konnectivity, kube_openapi,
    legacy_token_tracking, lifecycle, max_in_flight_filter, negotiated_error, oidc_authenticator,
    openapi, openapiconv, peer_cert_acceptor, request_header_authentication, request_timeout,
    storage_readiness_hook, streaming, trace_provider, tracing_config, watch_websocket,
    watcher_bookmark, webhook_transport,
};
pub use kubernetes_rs_middleware::{cbor, set_loopback_token};
#[doc(hidden)]
pub mod cli;
pub mod handlers;
#[doc(hidden)]
pub mod upstream_flags;
pub use kubernetes_rs_admission_webhook::service_resolver;
pub use kubernetes_rs_middleware as middleware;
pub mod negotiate_input;
pub mod negotiate_output;
/// The registry layer: the shared base crate plus the slices that moved into the handler crates (#5497),
/// re-exported together so `registry::<group>` paths keep working.
pub mod registry {
    pub use kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration;
    pub use kubernetes_rs_apiserver_handlers_apiextensions::registry::apiregistration;
    pub use kubernetes_rs_apiserver_handlers_auth::registry::certificates;
    pub use kubernetes_rs_apiserver_handlers_core_misc::registry::discovery;
    pub use kubernetes_rs_apiserver_handlers_sched_net::registry::{
        coordination, node, resource, scheduling,
    };
    pub use kubernetes_rs_apiserver_handlers_storage::registry::{
        apiserverinternal, storage, storagemigration,
    };
    pub use kubernetes_rs_apiserver_handlers_workloads::registry::{apps, autoscaling, batch};
    pub use kubernetes_rs_apiserver_registry::*;
    pub use kubernetes_rs_apiserver_registry_apiextensions as apiextensions;
    pub use kubernetes_rs_apiserver_registry_apiextensions::conversion;
    pub use kubernetes_rs_apiserver_registry_core as core;
}
pub use kubernetes_rs_protobuf as protobuf;
pub use registry::{conversion, fieldmanager, ssa};
pub mod legacy_watch;
pub mod root_index;
pub mod router;
pub mod server_debug;
pub mod startup;
pub mod zpages;

use kubernetes_rs_common::auth::TokenManager;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_common::tls::TlsConfig;
use kubernetes_rs_middleware::secure_serving::serve::RustlsConfig;
use kubernetes_rs_storage::StorageBackend;
use state::ApiServerState;
use std::sync::Arc;
use tracing::{info, warn};

/// Resolve the cluster **CA** certificate PEM that gets embedded as `ca.crt` in
/// ServiceAccount token secrets and `kube-root-ca.crt` ConfigMaps.
///
/// This MUST be the issuing CA, not the api-server's serving cert. The two used
/// to be the same self-signed CA:TRUE cert, so handing back the serving cert
/// happened to work; now the serving cert is a leaf (CA:FALSE) signed by a
/// separate CA, and embedding the leaf makes in-cluster clients reject the
/// api-server with `UnknownIssuer`. Prefer an explicit CA file, then the CA
/// sitting next to the serving cert, then the well-known deploy paths; fall back
/// to the serving cert only when no CA file exists (self-signed / legacy setups).
pub fn resolve_ca_cert_pem(cert_file: Option<&str>, serving_cert_pem: &str) -> String {
    let mut candidates: Vec<String> = Vec::new();
    if let Ok(p) = std::env::var("CA_CERT_PATH") {
        candidates.push(p);
    }
    if let Some(cf) = cert_file {
        if let Some(dir) = std::path::Path::new(cf).parent() {
            candidates.push(dir.join("ca.crt").to_string_lossy().into_owned());
        }
    }
    candidates.push("/etc/kubernetes/pki/ca.crt".to_string());
    if let Ok(home) = std::env::var("HOME") {
        candidates.push(format!("{home}/.kubernetes-rs/certs/ca.crt"));
    }

    for path in &candidates {
        if let Ok(pem) = std::fs::read_to_string(path) {
            if pem.contains("BEGIN CERTIFICATE") {
                info!("Loaded cluster CA for SA tokens / kube-root-ca from {path}");
                return pem;
            }
        }
    }
    warn!(
        "No separate CA cert found (tried {:?}); falling back to the serving cert. \
         In-cluster clients using a strict TLS stack may fail to verify the api-server.",
        candidates
    );
    serving_cert_pem.to_string()
}

/// TLS material prepared from [`ApiServerConfig`].
///
/// When a self-signed certificate is generated, this keeps the generated key
/// pair together with the CA PEM derived from that same certificate so embedded
/// components can trust the exact cert the API server will serve.
pub struct PreparedTlsConfig {
    tls_config: TlsConfig,
    ca_cert_pem: Option<String>,
}

impl PreparedTlsConfig {
    pub fn ca_cert_pem(&self) -> Option<&str> {
        self.ca_cert_pem.as_deref()
    }

    pub fn into_tls_config(self) -> TlsConfig {
        self.tls_config
    }
}

/// Load or generate TLS material for an `ApiServerConfig`.
///
/// Returns `None` when TLS is disabled.
pub fn prepare_tls_for_config(
    config: &ApiServerConfig,
) -> anyhow::Result<Option<PreparedTlsConfig>> {
    if !config.tls {
        return Ok(None);
    }
    let tls_config = if let (Some(ref cert_file), Some(ref key_file)) =
        (&config.tls_cert_file, &config.tls_key_file)
    {
        TlsConfig::from_pem_files(cert_file, key_file)?
    } else if config.tls_self_signed {
        let sans: Vec<String> = config
            .tls_san
            .split(',')
            .map(|s| s.trim().to_string())
            .collect();
        TlsConfig::generate_self_signed("kubernetes-rs-api", sans)?
    } else {
        anyhow::bail!("TLS enabled but no certificate provided");
    };
    let ca_cert_pem = tls_config
        .cert_pem
        .as_deref()
        .map(|serving| resolve_ca_cert_pem(config.tls_cert_file.as_deref(), serving));
    Ok(Some(PreparedTlsConfig {
        tls_config,
        ca_cert_pem,
    }))
}

/// Configuration for the API server component.
pub struct ApiServerConfig {
    pub bind_address: String,
    /// The bearer token of the loopback client (`LoopbackClientConfig`),
    /// installed only with TLS. `None`: a random per-process one. The
    /// all-in-one binary sets it so its in-process components can use it.
    pub loopback_token: Option<String>,
    /// `--advertise-address`: the IP the `kubernetes` Endpoints advertise.
    /// Unset -> resolved from `bind_address` (`utilnet.ResolveBindAddress`).
    pub advertise_address: Option<std::net::IpAddr>,
    /// `--external-hostname` (`ServerRunOptions.ExternalHost`): the host of
    /// externalized URLs such as the OIDC `jwks_uri`.
    pub external_hostname: Option<String>,
    pub jwt_secret: String,
    /// `--service-account-key-file` / `--service-account-signing-key-file` /
    /// `--service-account-issuer` / `--api-audiences` (#1575).
    pub service_account: kubernetes_rs_common::auth::ServiceAccountOptions,
    pub tls: bool,
    pub tls_cert_file: Option<String>,
    pub tls_key_file: Option<String>,
    pub tls_self_signed: bool,
    pub tls_san: String,
    /// `--anonymous-auth` (authentication.go:359, :600): when false,
    /// unauthenticated requests are rejected with 401 instead of being
    /// admitted as `system:anonymous`. Upstream default: true, and forced off
    /// under the `AlwaysAllow` mode (`ApplyAuthorization`).
    pub anonymous_enabled: bool,
    /// `--authorization-mode`; empty means the default `Node,RBAC` (#2854).
    pub authorization_mode: Vec<String>,
    /// `--authorization-policy-file` for ABAC mode.
    pub authorization_policy_file: String,
    /// `--authorization-webhook-*` (#2895).
    pub authorization_webhook: authorization_webhook::AuthorizationWebhookArgs,
    /// `--authorization-config` (#3294); mutually exclusive with the legacy
    /// flags above.
    pub authorization_config: String,
    /// `AreLegacyFlagsSet` (authorization.go:200-211).
    pub authorization_legacy_flags_set: bool,
    /// `--egress-selector-config-file` (#3416); empty means dial directly.
    pub egress_selector_config_file: String,
    /// `--enable-aggregator-routing` (`ServerRunOptions.EnableAggregatorRouting`):
    /// route aggregated requests to endpoint IPs rather than the ClusterIP.
    pub enable_aggregator_routing: bool,
    /// Path to client CA certificate for x509 client-certificate authentication.
    /// When set, the API server verifies any client cert presented against this
    /// CA and maps its Subject CN→username and O→groups (#1129). The cert is
    /// OPTIONAL — bearer-token clients still connect; presenting one is just an
    /// additional way to authenticate.
    pub client_ca_file: Option<String>,
    /// `--requestheader-*` front-proxy authentication flags (#3414).
    pub request_header: request_header_authentication::RequestHeaderAuthenticationArgs,
    /// Preloaded/generated TLS material. Embedded callers can set this after
    /// calling [`prepare_tls_for_config`] so the CA handed to other components
    /// matches the certificate served by the API server.
    pub prepared_tls: Option<PreparedTlsConfig>,
    /// `--service-node-port-range` (cmd/kube-apiserver/app/options/options.go:
    /// 124): the range NodePorts are allocated from. A zero-size range means
    /// unspecified and falls back to 30000-32767 (pkg/controlplane/
    /// instance.go:285-291).
    pub service_node_port_range: registry::core::service::portallocator::PortRange,
    /// `--service-cluster-ip-range`: one CIDR, or two of different IP
    /// families, comma-separated.
    pub service_cluster_ip_range: String,
    /// `--event-ttl` in seconds: how long an Event lives after its last write
    /// (`0` keeps events forever).
    pub event_ttl: u64,
    /// The `ctx` of `RunWithContext`: once signaled, `run` goes through the
    /// `[graceful-termination]` sequence and returns. The default is never
    /// signaled.
    pub stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal,
    /// The `--shutdown-*` options of that sequence.
    pub shutdown: lifecycle::ShutdownConfig,
}

/// The `--service-account-*` / `--api-audiences` flags, shared by the
/// `api-server` and all-in-one binaries (#1575, #2713). Help text and flag
/// names follow `ServiceAccountAuthenticationOptions.AddFlags`
/// (pkg/kubeapiserver/options/authentication.go:431-470).
#[derive(clap::Args, Debug, Clone)]
pub struct ServiceAccountArgs {
    /// File containing PEM-encoded x509 RSA or ECDSA private or public keys,
    /// used to verify ServiceAccount tokens. The specified file can contain
    /// multiple keys, and the flag can be specified multiple times with
    /// different files. Must be specified when
    /// --service-account-signing-key-file is provided
    /// (pkg/kubeapiserver/options/authentication.go:432-437).
    #[arg(long = "service-account-key-file")]
    pub service_account_key_file: Vec<String>,

    /// Path to the file that contains the current private key of the service
    /// account token issuer. The issuer will sign issued ID tokens with this
    /// private key (pkg/controlplane/apiserver/options/options.go:207).
    #[arg(long = "service-account-signing-key-file")]
    pub service_account_signing_key_file: Option<String>,

    /// Identifier of the service account token issuer. The issuer will assert
    /// this identifier in "iss" claim of issued tokens. When this flag is
    /// specified multiple times, the first is used to generate tokens and all
    /// are used to determine which issuers are accepted
    /// (pkg/kubeapiserver/options/authentication.go:442-452).
    #[arg(long = "service-account-issuer")]
    pub service_account_issuer: Vec<String>,

    /// Identifiers of the API. The service account token authenticator will
    /// validate that tokens used against the API are bound to at least one of
    /// these audiences. If the --service-account-issuer flag is configured and
    /// this flag is not, this field defaults to a single element list
    /// containing the issuer URL
    /// (pkg/kubeapiserver/options/authentication.go:352).
    #[arg(long = "api-audiences", value_delimiter = ',')]
    pub api_audiences: Vec<String>,

    /// The maximum validity duration of a token created by the service account
    /// token issuer, as a Go duration (e.g. 24h). If an otherwise valid
    /// TokenRequest with a validity duration larger than this value is
    /// requested, a token will be issued with a validity duration of this
    /// value (authentication.go:459-462).
    #[arg(
        long = "service-account-max-token-expiration",
        value_parser = parse_go_duration_arg
    )]
    pub service_account_max_token_expiration: Option<std::time::Duration>,

    /// Overrides the URI for the JSON Web Key Set in the discovery doc served
    /// at /.well-known/openid-configuration. This flag is useful if the
    /// discovery doc and key set are served to relying parties from a URL
    /// other than the API server's external address
    /// (pkg/kubeapiserver/options/authentication.go:454-458).
    #[arg(long = "service-account-jwks-uri")]
    pub service_account_jwks_uri: Option<String>,
    /// If true, validate ServiceAccount tokens exist in etcd as part of
    /// authentication (authentication.go:439-440; default true).
    #[arg(
        long = "service-account-lookup",
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    pub service_account_lookup: bool,
    /// Turns on projected service account expiration extension during token
    /// generation, which helps safe transition from legacy token to bound
    /// service account token feature. If enabled, admission injected tokens
    /// are extended up to 1 year to prevent unexpected failure during
    /// transition, ignoring service-account-max-token-expiration
    /// (authentication.go:464-468; default true, authentication.go:227).
    #[arg(
        long = "service-account-extend-token-expiration",
        default_value_t = true,
        action = clap::ArgAction::Set,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    pub service_account_extend_token_expiration: bool,
}

fn parse_go_duration_arg(s: &str) -> std::result::Result<std::time::Duration, String> {
    let ns = kubernetes_rs_common::go_duration::parse_go_duration(s)?;
    // A negative duration is below the 1h lower bound upstream rejects; map it
    // to zero here would silently mean "unset", so refuse it at parse time.
    u64::try_from(ns)
        .map(std::time::Duration::from_nanos)
        .map_err(|_| format!("negative duration {s:?} is not allowed"))
}

impl Default for ServiceAccountArgs {
    fn default() -> Self {
        Self {
            service_account_key_file: Vec::new(),
            service_account_signing_key_file: None,
            service_account_issuer: Vec::new(),
            api_audiences: Vec::new(),
            service_account_max_token_expiration: None,
            service_account_jwks_uri: None,
            // WithServiceAccounts: Lookup = true (authentication.go:226)
            service_account_lookup: true,
            service_account_extend_token_expiration: true,
        }
    }
}

impl ServiceAccountArgs {
    pub fn to_options(&self) -> kubernetes_rs_common::auth::ServiceAccountOptions {
        kubernetes_rs_common::auth::ServiceAccountOptions {
            key_files: self.service_account_key_file.clone(),
            signing_key_file: self.service_account_signing_key_file.clone(),
            issuers: self.service_account_issuer.clone(),
            api_audiences: self.api_audiences.clone(),
            max_expiration: self.service_account_max_token_expiration,
            jwks_uri: self.service_account_jwks_uri.clone(),
            lookup: self.service_account_lookup,
            extend_expiration: self.service_account_extend_token_expiration,
        }
    }
}

impl Default for ApiServerConfig {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0:6443".to_string(),
            loopback_token: None,
            advertise_address: None,
            external_hostname: None,
            jwt_secret: "kubernetes-rs-secret-change-in-production".to_string(),
            service_account: Default::default(),
            tls: false,
            tls_cert_file: None,
            tls_key_file: None,
            tls_self_signed: false,
            tls_san: "localhost,127.0.0.1".to_string(),
            anonymous_enabled: true,
            authorization_mode: Vec::new(),
            authorization_policy_file: String::new(),
            authorization_webhook: Default::default(),
            authorization_config: String::new(),
            authorization_legacy_flags_set: false,
            egress_selector_config_file: String::new(),
            enable_aggregator_routing: false,
            client_ca_file: None,
            request_header: Default::default(),
            prepared_tls: None,
            service_node_port_range:
                registry::core::service::portallocator::DEFAULT_SERVICE_NODE_PORT_RANGE,
            service_cluster_ip_range:
                registry::core::service::ipranges::DEFAULT_SERVICE_CLUSTER_IP_RANGE.to_string(),
            event_ttl: registry::core::event::DEFAULT_EVENT_TTL_SECONDS,
            stop: kubernetes_rs_middleware::lifecycle::LifecycleSignal::new("Stop"),
            shutdown: Default::default(),
        }
    }
}

/// The startup log of `NewOpenIDMetadataProvider`'s failure
/// (`controlplane/apiserver/server.go:109-123`): an error when an issuer is
/// set (the operator expects the endpoints), info otherwise.
pub fn log_openid_metadata_status(token_manager: &TokenManager) {
    if let Err(e) = token_manager.openid_config_json() {
        let msg = format!(
            "Could not construct pre-rendered responses for ServiceAccountIssuerDiscovery endpoints. Endpoints will not be enabled. Error: {e}"
        );
        if token_manager.issuer().is_some() {
            tracing::error!("{msg}");
        } else {
            info!("{msg}");
        }
    }
}

/// Serve `app` on `listener` until `stop_http_server` fires, then stop
/// listening and drain for `shutdown_timeout` (`stopHTTPServerCtx` ->
/// `server.Shutdown(ctx)`, server/secure_serving.go:233-243). Every api-server
/// listener is served here: TLS with an `acceptor`, plain HTTP without, the
/// peer address as `ConnectInfo` (`http.Request.RemoteAddr`), and a GOAWAY for
/// a response marked `CloseConnection`.
pub async fn serve_listener(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    acceptor: Option<peer_cert_acceptor::PeerCertAcceptor>,
    stop_http_server: lifecycle::LifecycleSignal,
    shutdown_timeout: std::time::Duration,
    http2_max_streams_per_connection: i32,
) -> std::io::Result<()> {
    use kubernetes_rs_middleware::secure_serving::serve::{
        accept_loop, configure_http_server, ServeHandle,
    };
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    configure_http_server(&mut builder, false, http2_max_streams_per_connection);
    let handle = ServeHandle::new();
    let stopper = tokio::spawn({
        let handle = handle.clone();
        async move {
            stop_http_server.signaled().await;
            handle.graceful_shutdown(Some(shutdown_timeout));
        }
    });
    let result = accept_loop(listener, app, acceptor, builder, handle).await;
    stopper.abort();
    result
}

/// A fresh loopback bearer token (`NewLoopbackClientConfig`'s `uuid.NewString()`,
/// server/config_selfclient.go).
pub fn new_loopback_token() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

/// The process-wide options both entry points (this crate's `run` and the
/// standalone `api-server` binary) install before serving, so a flag cannot
/// take effect in one and be ignored in the other:
///
/// - `EgressSelectorOptions.Validate` then `ApplyTo`
///   (pkg/server/options/egress_selector.go:80, :55); before the authorizer is
///   built, as `BuildAuthorizer` takes the selector's `Lookup`
///   (config.go:167, :245).
/// - `buildServiceResolver(opts.EnableAggregatorRouting,
///   LoopbackClientConfig.Host, ..)` (cmd/kube-apiserver/app/server.go:283).
/// - the webhook client's egress-aware dial
///   (`NewDefaultAuthenticationInfoResolverWrapper`).
pub fn install_server_options(config: &ApiServerConfig) -> anyhow::Result<()> {
    let egress_errs = egress_selector::validate_options(&config.egress_selector_config_file);
    if !egress_errs.is_empty() {
        anyhow::bail!("{}", egress_errs.join(", "));
    }
    egress_selector::set_egress_selector(
        egress_selector::apply_to(&config.egress_selector_config_file)
            .map_err(|e| anyhow::anyhow!(e))?,
    );
    service_resolver::set_service_resolver(service_resolver::ServiceResolver::new(
        config.enable_aggregator_routing,
        config
            .bind_address
            .parse::<std::net::SocketAddr>()
            .ok()
            .map(|a| ("127.0.0.1".to_string(), a.port())),
    ));
    // `LoopbackClientConfig` (`SecureServingInfo.NewLoopbackClientConfig`,
    // server/config_selfclient.go:50-61; nil without TLS): a per-process
    // random bearer token the authentication chain accepts as
    // `system:apiserver` (`system:masters`), the self-signed loopback
    // certificate as the CA, and the `apiserver-loopback-client` server name
    // that selects that certificate via SNI. The webhook resolver wrapper
    // returns it for `kubernetes.default.svc:443` (authentication.go:55-57,
    // :80-82). The token is only ever issued with TLS to verify.
    if config.tls {
        let loopback_ca = kubernetes_rs_common::tls::install_loopback_cert()?;
        let loopback_token = config
            .loopback_token
            .clone()
            .unwrap_or_else(new_loopback_token);
        kubernetes_rs_middleware::set_loopback_token(loopback_token.clone());
        kubernetes_rs_admission_webhook::auth_info::set_loopback_credentials(
            kubernetes_rs_admission_webhook::auth_info::ClientCredentials {
                bearer_token: Some(loopback_token),
                tls_ca_pem: Some(loopback_ca.into_bytes()),
                tls_server_name: Some(
                    kubernetes_rs_common::tls::LOOPBACK_CLIENT_SERVER_NAME.to_string(),
                ),
                ..Default::default()
            },
        );
    }
    // The webhook client's dial: `NewDefaultAuthenticationInfoResolverWrapper`
    // (util/webhook/authentication.go:46), built from the same egress selector.
    kubernetes_rs_admission_webhook::transport::set_transport(std::sync::Arc::new(
        webhook_transport::EgressWebhookTransport::new(egress_selector::egress_selector()),
    ));
    Ok(())
}

/// The end of [`run`] when the stop signal ended its startup.
async fn stopped_during_startup(config: &ApiServerConfig) -> anyhow::Result<()> {
    lifecycle::lifecycle()
        .terminate_before_serving(&config.shutdown, config.stop.clone())
        .await
        .map_err(anyhow::Error::msg)
}

/// Run the API server component.
///
/// This is the main entry point for embedding the API server in the all-in-one binary.
/// Starts the HTTPS/HTTP server and blocks until `config.stop` is signaled and
/// the `[graceful-termination]` sequence is done.
pub async fn run(storage: Arc<StorageBackend>, mut config: ApiServerConfig) -> anyhow::Result<()> {
    info!("Starting kubernetes-rs API Server");

    // `validateClusterIPFlags`: refuse to start on a bad range.
    let service_ranges =
        registry::core::service::ipranges::ServiceIpRanges::parse(&config.service_cluster_ip_range)
            .map_err(|e| anyhow::anyhow!(e))?;

    // `--requestheader-*` (#3414): validated before anything starts.
    let request_header = config
        .request_header
        .resolve(config.client_ca_file.as_deref())?;

    let token_manager = Arc::new(
        TokenManager::new_auto(config.jwt_secret.as_bytes())
            .with_service_account_options(&config.service_account)?
            .with_external_address(bootstrap::external_address(
                config.external_hostname.as_deref(),
                bootstrap::AdvertiseAddress::new(config.advertise_address, &config.bind_address),
                &config.bind_address,
            )?),
    );
    log_openid_metadata_status(&token_manager);

    // `NewConfig` passes `DefaultAPIResourceConfigSource()` whether or not
    // `--runtime-config` is given; this entry point has no such flag.
    upstream_flags::apply_runtime_config(&[])?;

    install_server_options(&config)?;
    // `matchPolicy: Equivalent` over CRD served versions (generic/webhook.go `ShouldCallHook`).
    kubernetes_rs_admission_webhook::equivalent::set_equivalence_provider(std::sync::Arc::new(
        conversion::CrdEquivalence {
            storage: storage.clone(),
        },
    ));

    let authorizer = authorizer::build_authorizer_with_config(
        storage.clone(),
        &config.authorization_mode,
        &config.authorization_policy_file,
        &config.authorization_webhook,
        &config.authorization_config,
        config.authorization_legacy_flags_set,
    )?;

    let metrics = Arc::new(MetricsRegistry::new().with_api_server_metrics()?);

    // Generate or load the TLS config once so that the serving cert and the
    // kube-root-ca.crt written into SA volumes are always the same certificate.
    // Previously a second call to generate_self_signed at the server-bind site
    // produced a different random key pair, causing in-cluster kube clients
    // (flanneld, etc.) to fail TLS verification (M2a fix).
    let prepared_tls = if config.tls {
        info!("TLS enabled - loading/generating certificates");
        if let Some(prepared) = config.prepared_tls.take() {
            Some(prepared)
        } else {
            prepare_tls_for_config(&config)?
        }
    } else {
        None
    };
    let ca_cert_pem = prepared_tls
        .as_ref()
        .and_then(|prepared| prepared.ca_cert_pem().map(str::to_string));

    // Bootstrap kubernetes Service
    let api_port = config
        .bind_address
        .split(':')
        .next_back()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(6443);

    // This entry point never enables APF (no `--enable-priority-and-fairness`).
    post_start_hooks::register_generic_server_hooks(
        post_start_hooks::global(),
        shared_informer_factory::global(),
        storage.clone(),
        false,
    );
    // So `WithMaxInFlightLimit` stands in for it (server/config.go:1033), at
    // the flags' upstream defaults.
    if let Some(limits) = max_in_flight_filter::MaxInFlight::new(
        flow_control::DEFAULT_MAX_REQUESTS_IN_FLIGHT as usize,
        flow_control::DEFAULT_MAX_MUTATING_REQUESTS_IN_FLIGHT as usize,
    ) {
        max_in_flight_filter::install_max_in_flight(Arc::new(limits));
    }
    // `storage-object-count-tracker-hook` (server/config.go:961-970) is
    // registered with APF off too, as `main.rs` does.
    flow_control_filter::register_object_count_tracker_hook_without_apf(post_start_hooks::global());
    let crd_controllers: Arc<registry::apiextensions::controller_queue::CrdControllers> =
        Default::default();
    let registration = startup::register_post_start_hooks(
        storage.clone(),
        api_port,
        service_ranges.api_server_service_ip(),
        bootstrap::AdvertiseAddress::new(config.advertise_address, &config.bind_address),
        service_ranges.cidrs(),
        startup::ClusterAuthnInputs {
            ca_cert_pem: ca_cert_pem.as_deref(),
            client_ca_file: config.client_ca_file.as_deref(),
            request_header: request_header.as_ref(),
        },
        {
            let c = Arc::clone(&crd_controllers);
            move |s| {
                registry::apiextensions::customresourcedefinition::start_controllers(s, c);
            }
        },
    );
    if lifecycle::start_unless_stopped(&config.shutdown, config.stop.clone(), registration)
        .await
        .is_none()
    {
        return stopped_during_startup(&config).await;
    }

    // `generic.Plugin.ValidateInitialization` starts the MutatingAdmissionPolicy
    // source when the gate is on (generic/plugin.go:137-198); `None` otherwise.
    let mutating_admission_policy = crate::admission::policy_install::new_mutating_policy_plugin(
        storage.clone(),
        authorizer.clone(),
    )
    .await;

    let state = Arc::new(
        ApiServerState::new(storage, token_manager, authorizer, metrics)
            .with_mutating_admission_policy(mutating_admission_policy)
            .with_service_cluster_ip_ranges(&service_ranges)
            .with_ca_cert(ca_cert_pem)
            .with_extension(crd_controllers)
            .with_service_node_port_range(config.service_node_port_range)
            .with_event_ttl(config.event_ttl)
            .with_anonymous_enabled(authorizer::apply_authorization_to_anonymous(
                config.anonymous_enabled,
                &authorizer::complete_authorization_modes(
                    &config.authorization_config,
                    &config.authorization_mode,
                ),
            )),
    );

    // The ClusterIP and NodePort repair loops; startup waits for their
    // first passes. The ClusterIP repair also creates the IPAddress of
    // every Service stored without one.
    let repairs = bootstrap::start_service_ip_repair_controllers(&state);
    let Some(repairs) =
        lifecycle::start_unless_stopped(&config.shutdown, config.stop.clone(), repairs).await
    else {
        return stopped_during_startup(&config).await;
    };
    repairs?;

    // Gates of the retry-after / watch-termination filters; set before the
    // chain is built.
    lifecycle::configure(
        config.shutdown.send_retry_after,
        config.shutdown.watch_termination_grace_period,
    );
    let app = router::build_router(state);
    // `RunWithContext`'s [graceful-termination] sequence
    // (genericapiserver.go:525-700), as `cli::run_cli` runs it.
    let listener_stopped = lifecycle::LifecycleSignal::new("ListenerStopped");
    let (stop_http_server, termination) = lifecycle::lifecycle().graceful_termination(
        &config.shutdown,
        config.stop.clone(),
        listener_stopped.clone(),
    );
    // The `MuxAndDiscoveryComplete` goroutine of `RunWithContext`
    // (genericapiserver.go:541-556).
    lifecycle::watch_mux_and_discovery_complete(config.stop.clone());
    let shutdown_timeout = config.shutdown.http_server_shutdown_timeout();

    let serve = async {
        if config.tls {
            // Reuse the cert generated/loaded above so the serving cert matches
            // the one written into kube-root-ca.crt / SA volumes.
            let tls_config = prepared_tls
                .ok_or_else(|| anyhow::anyhow!("TLS config unavailable"))?
                .into_tls_config();

            let client_cas = request_header_authentication::client_ca_files(
                config.client_ca_file.as_deref(),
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
                    Some(request_header_authentication::mtls_acceptor(
                        tls_config,
                        config.client_ca_file.as_deref(),
                        request_header.as_ref(),
                    )?),
                    None,
                )
            } else {
                (
                    None,
                    Some(RustlsConfig::from_config(tls_config.into_server_config()?)),
                )
            };
            // The CA reload tasks live as long as the server.
            let (acceptor, _ca_reload) = match mtls {
                Some((acceptor, ca_reload)) => (acceptor, Some(ca_reload)),
                None => (
                    peer_cert_acceptor::PeerCertAcceptor::new(
                        plain_config.expect("set when no client CA"),
                    )
                    .with_handshake_error_metric(),
                    None,
                ),
            };
            info!("HTTPS server listening on {}", config.bind_address);
            let listener = tokio::net::TcpListener::bind(&config.bind_address).await?;
            serve_listener(
                listener,
                app,
                Some(acceptor),
                stop_http_server,
                shutdown_timeout,
                0,
            )
            .await?;
        } else {
            info!(
                "API Server listening on {} (HTTP, no TLS)",
                config.bind_address
            );
            let listener = tokio::net::TcpListener::bind(&config.bind_address).await?;
            serve_listener(listener, app, None, stop_http_server, shutdown_timeout, 0).await?;
        }
        anyhow::Ok(())
    };

    lifecycle::run_to_termination(serve, listener_stopped, async {
        termination.await.map_err(anyhow::Error::msg)
    })
    .await
}
