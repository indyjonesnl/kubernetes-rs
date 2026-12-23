use kubernetes_rs_admission_webhook::AdmissionWebhookManager;
use kubernetes_rs_apiserver_admission::policy_plugin::MutatingPolicyPlugin;
use kubernetes_rs_apiserver_core::watch_cache::WatchCache;
use kubernetes_rs_apiserver_service_alloc::alloc::ClusterIpAllocators;
use kubernetes_rs_apiserver_service_alloc::allocator::{storage::Etcd, AllocationBitmap};
use kubernetes_rs_apiserver_service_alloc::ipranges::ServiceIpRanges;
use kubernetes_rs_apiserver_service_alloc::portallocator::{
    PortAllocator, PortRange, DEFAULT_SERVICE_NODE_PORT_RANGE,
};
use kubernetes_rs_common::auth::{BootstrapTokenManager, TokenManager};
use kubernetes_rs_common::authz::Authorizer;
use kubernetes_rs_common::observability::MetricsRegistry;
use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;

/// The checks of one `--etcd-servers-overrides` server list.
pub struct OverrideChecks {
    pub health: kubernetes_rs_storage::readiness::ReadinessCheck,
    pub ready: kubernetes_rs_storage::readiness::ReadinessCheck,
}

/// `addEtcdHealthEndpoint` (server/options/etcd.go): each override gets the
/// default storage config's check timeouts.
fn override_checks(
    storage: &StorageBackend,
    healthcheck: std::time::Duration,
    readycheck: std::time::Duration,
) -> Arc<Vec<OverrideChecks>> {
    use kubernetes_rs_storage::readiness::*;
    Arc::new(
        storage
            .etcd_override_health_targets()
            .iter()
            .map(|_| OverrideChecks {
                health: ReadinessCheck::new(healthcheck, DEFAULT_HEALTHCHECK_TIMEOUT),
                ready: ReadinessCheck::new(readycheck, DEFAULT_READINESS_TIMEOUT),
            })
            .collect(),
    )
}

/// Shared state for the API server
pub struct ApiServerState {
    pub storage: Arc<StorageBackend>,
    /// The `etcd` check of `/healthz` and `/livez` (`CreateHealthCheck`,
    /// `--etcd-healthcheck-timeout`) and the `etcd-readiness` check of
    /// `/readyz` (`CreateReadyCheck`, `--etcd-readycheck-timeout`): each owns
    /// its timeout and rate limiter (factory/etcd3.go:153-223), so they live
    /// as long as the server, not as long as a request.
    pub storage_health_check: Arc<kubernetes_rs_storage::readiness::ReadinessCheck>,
    pub storage_ready_check: Arc<kubernetes_rs_storage::readiness::ReadinessCheck>,
    /// The `etcd-override-{i}` and `etcd-override-readiness-{i}` checks, one
    /// pair per [`StorageBackend::etcd_override_health_targets`] entry.
    pub storage_override_checks: Arc<Vec<OverrideChecks>>,
    pub token_manager: Arc<TokenManager>,
    /// The cache in front of the token authenticators, shared by the
    /// authentication filter and TokenReview.
    pub token_cache: Arc<kubernetes_rs_middleware::token_union::TokenUnionCache>,
    pub bootstrap_token_manager: Arc<BootstrapTokenManager>,
    pub authorizer: Arc<dyn Authorizer>,
    /// The authorizer for the callers that reach it outside the
    /// `WithAuthorization` filter (the reviewed subject of a
    /// SubjectAccessReview, impersonation, admission, RBAC escalation
    /// checks). The same authorizer as [`Self::authorizer`]; neither records
    /// the filter's metrics.
    pub unfiltered_authorizer: Arc<dyn Authorizer>,
    pub metrics: Arc<MetricsRegistry>,
    /// The API Priority and Fairness controller behind
    /// `/debug/api_priority_and_fairness/*` (`cfgCtlr.Install`); `None` when
    /// flow control is off.
    pub apf_debug: Option<Arc<dyn kubernetes_rs_apiserver_core::flow_control_debug::ApfDebug>>,
    /// `--anonymous-auth` (authentication.go:359, :600): when false,
    /// unauthenticated requests are rejected with 401 instead of being
    /// admitted as `system:anonymous`. Defaults to true (upstream default).
    pub anonymous_enabled: bool,
    /// `anonymous.conditions` of `--authentication-config`: the only paths
    /// that may be anonymous. Empty means every path.
    pub anonymous_paths: Arc<std::collections::HashSet<String>>,
    /// `--profiling`: whether the `/debug/pprof` and `/debug/flags` routes
    /// are installed (`--profiling=false` leaves them absent). Defaults to
    /// upstream's default (`EnableProfiling: true`, config.go:440).
    pub profiling_enabled: bool,
    /// `--contention-profiling` (config.go:440 has no default; `false`).
    pub contention_profiling_enabled: bool,
    /// `--cors-allowed-origins` (`WithCORS`, server/config.go:1056): `None`
    /// when no origin pattern is configured ("no CORS support is installed").
    pub cors: Option<Arc<kubernetes_rs_middleware::cors::Cors>>,
    /// `--strict-transport-security-directives` (`WithHSTS`,
    /// server/config.go:1076): the `Strict-Transport-Security` value, `None`
    /// when no directive is configured.
    pub hsts: Option<Arc<axum::http::HeaderValue>>,
    /// The ClusterIP allocator of the primary (IPv4) family: IPAddress
    /// objects out of the ServiceCIDRs.
    pub cluster_ip_allocators: Arc<ClusterIpAllocators<StorageBackend>>,
    /// The service NodePort allocator, persisted as the
    /// `/registry/ranges/servicenodeports` RangeAllocation.
    pub node_port_allocator: Arc<PortAllocator>,
    /// The same storage-backed allocator as the repair loop's
    /// `RangeRegistry`.
    pub node_port_registry: Arc<Etcd<StorageBackend>>,
    pub webhook_manager: Arc<AdmissionWebhookManager<StorageBackend>>,
    pub watch_cache: Arc<WatchCache>,
    pub ca_cert_pem: Option<String>,
    /// `--event-ttl` in seconds: how long an Event lives after its last write
    /// (`ControlPlane.EventTTL`, pkg/controlplane/apiserver/config.go:75).
    pub event_ttl: u64,
    /// The MutatingAdmissionPolicy plugin (#2910), run at the head of
    /// `Admission::admit` while `Feature::MutatingAdmissionPolicy` is on.
    /// `None` until a policy source is installed.
    pub mutating_admission_policy: Option<Arc<MutatingPolicyPlugin>>,
    /// State owned by a handler group, kept out of this layer by type: the CRD
    /// controllers' workqueue is one (`apiserver-handlers-apiextensions` reads
    /// it back with [`Self::extension`]). See [`crate::extensions`].
    pub extensions: crate::extensions::Extensions,
    /// The RESTMapper over the served resources: one per process, with the
    /// periodic `Reset` of the kube-controller-manager's mapper (#3595).
    pub served_rest_mapper: Arc<kubernetes_rs_apiserver_core::served_rest_mapper::ServedRestMapper>,
}

/// `newServiceIPAllocators`' NodePort half (storage_core.go:484-495): one
/// bitmap with the static-band offset, persisted under
/// `/ranges/servicenodeports`, shared with the repair loop.
fn new_node_port_allocator(
    storage: &Arc<StorageBackend>,
    pr: PortRange,
) -> (Arc<Etcd<StorageBackend>>, Arc<PortAllocator>) {
    let offset = kubernetes_rs_apiserver_service_alloc::portallocator::calculate_range_offset(pr);
    let registry = Arc::new(Etcd::new(
        AllocationBitmap::with_offset(pr.size, pr.to_string(), offset),
        storage.clone(),
        "/registry/ranges/servicenodeports",
        "servicenodeportallocations",
    ));
    let backing = registry.clone();
    let allocator = Arc::new(
        PortAllocator::new(pr, Box::new(move |_, _, _| Ok(Box::new(backing))))
            .expect("the NodePort allocator factory cannot fail"),
    );
    (registry, allocator)
}

impl ApiServerState {
    pub fn new(
        storage: Arc<StorageBackend>,
        token_manager: Arc<TokenManager>,
        authorizer: Arc<dyn Authorizer>,
        metrics: Arc<MetricsRegistry>,
    ) -> Self {
        // `GetObjectDefaulter()` for the webhook dispatcher's defaulting of a patched
        // object (webhook/mutating/dispatcher.go:390).
        let webhook_manager = Arc::new(
            AdmissionWebhookManager::new(storage.clone())
                .with_post_patch_defaulter(Arc::new(
                    kubernetes_rs_apiserver_admission::policy_install::SchemeObjectDefaulter,
                ))
                // The webhook plugins' `SetAuthorizer` (WantsAuthorizer).
                .with_authorizer(authorizer.clone()),
        );
        let watch_cache = Arc::new(WatchCache::new(storage.clone()));
        // Reclaim per-prefix replay-ring memory once a prefix's watchers drop to
        // zero (#1089).
        watch_cache.spawn_idle_gc();

        // `newServiceIPAllocators` (pkg/registry/core/rest/storage_core.go:
        // 484-495): one bitmap with the static-band offset, persisted under
        // `/ranges/servicenodeports`, shared with the repair loop.
        let (node_port_registry, node_port_allocator) =
            new_node_port_allocator(&storage, DEFAULT_SERVICE_NODE_PORT_RANGE);

        // `NewMetaAllocator` per configured family (storage_core.go:
        // 397-403, 469-481); the default `--service-cluster-ip-range` is
        // single-stack IPv4, see `with_service_cluster_ip_ranges`.
        let cluster_ip_allocators = Arc::new(ClusterIpAllocators::new(
            storage.clone(),
            &ServiceIpRanges::default().families(),
        ));

        kubernetes_rs_common::authz_filter_metrics::register_metrics();
        kubernetes_rs_middleware::authentication_metrics::register_metrics();

        let served_rest_mapper =
            kubernetes_rs_apiserver_core::served_rest_mapper::new_served_rest_mapper(
                storage.clone(),
            );
        kubernetes_rs_apiserver_core::served_rest_mapper::spawn_periodic_reset(&served_rest_mapper);

        Self {
            storage_override_checks: override_checks(
                &storage,
                Default::default(),
                Default::default(),
            ),
            storage,
            storage_health_check: Arc::new(kubernetes_rs_storage::readiness::ReadinessCheck::new(
                Default::default(),
                kubernetes_rs_storage::readiness::DEFAULT_HEALTHCHECK_TIMEOUT,
            )),
            storage_ready_check: Arc::new(kubernetes_rs_storage::readiness::ReadinessCheck::new(
                Default::default(),
                kubernetes_rs_storage::readiness::DEFAULT_READINESS_TIMEOUT,
            )),
            token_manager,
            token_cache: Arc::default(),
            bootstrap_token_manager: Arc::new(BootstrapTokenManager::new()),
            // The `WithAuthorization` filter records the metrics, once per
            // request (authorization_filter.rs); the per-handler checks that
            // remain must not count again.
            authorizer: Arc::new(
                kubernetes_rs_apiserver_core::request_scope::RequestInfoAuthorizer::new(
                    authorizer.clone(),
                ),
            ),
            unfiltered_authorizer: authorizer,
            metrics,
            apf_debug: None,
            anonymous_enabled: true,
            anonymous_paths: Default::default(),
            profiling_enabled: true,
            contention_profiling_enabled: false,
            cors: None,
            hsts: None,
            cluster_ip_allocators,
            node_port_allocator,
            node_port_registry,
            webhook_manager,
            watch_cache,
            ca_cert_pem: None,
            event_ttl: kubernetes_rs_storage::event_recorder::DEFAULT_EVENT_TTL_SECONDS,
            mutating_admission_policy: None,
            extensions: Default::default(),
            served_rest_mapper,
        }
    }

    /// Set `--anonymous-auth`, the flag that decides whether unauthenticated
    /// requests are admitted as `system:anonymous` (authentication.go:359,
    /// :600). `true` (the default, upstream's default) admits anonymous;
    /// `false` rejects them with 401.
    /// Serve the APF debug dumps from `apf_debug` (flow control on).
    pub fn with_apf_debug(
        mut self,
        apf_debug: Option<Arc<dyn kubernetes_rs_apiserver_core::flow_control_debug::ApfDebug>>,
    ) -> Self {
        self.apf_debug = apf_debug;
        self
    }

    pub fn with_anonymous_enabled(mut self, enabled: bool) -> Self {
        self.anonymous_enabled = enabled;
        self
    }

    pub fn with_anonymous_paths(mut self, paths: impl IntoIterator<Item = String>) -> Self {
        self.anonymous_paths = Arc::new(paths.into_iter().collect());
        self
    }

    /// Install `WithCORS` for `--cors-allowed-origins` (`None`: no filter).
    pub fn with_cors(mut self, cors: Option<kubernetes_rs_middleware::cors::Cors>) -> Self {
        self.cors = cors.map(Arc::new);
        self
    }

    /// Install `WithHSTS` for `--strict-transport-security-directives`
    /// (`None`: no filter).
    pub fn with_hsts(mut self, hsts: Option<axum::http::HeaderValue>) -> Self {
        self.hsts = hsts.map(Arc::new);
        self
    }

    /// Install `value` as this state's slot of type `T`, replacing the lazily
    /// created default. The CRD controllers use it to share one queue with the
    /// post-start hook that resyncs them, so the request path and the resync
    /// feed one set of controllers (apiserver.go:244-252).
    pub fn with_extension<T: Send + Sync + 'static>(self, value: Arc<T>) -> Self {
        self.extensions.insert(value);
        self
    }

    /// This state's slot of type `T`, created with `T::default()` on first use.
    pub fn extension<T: Default + Send + Sync + 'static>(&self) -> Arc<T> {
        self.extensions.get_or_default()
    }

    /// Use `pr` as the NodePort range (`--service-node-port-range`,
    /// cmd/kube-apiserver/app/options/options.go:124), rebuilding the
    /// allocator and the registry the repair loop shares with it
    /// (pkg/controlplane/instance.go:397 -> storage_core.go:484-495). An
    /// unset range (`Size == 0`) keeps the default, as
    /// pkg/controlplane/instance.go:285-291 does.
    pub fn with_service_node_port_range(mut self, pr: PortRange) -> Self {
        if pr.size == 0 {
            return self;
        }
        let (registry, allocator) = new_node_port_allocator(&self.storage, pr);
        self.node_port_registry = registry;
        self.node_port_allocator = allocator;
        self
    }

    /// Allocate ClusterIPs from `ranges` (`--service-cluster-ip-range`): one
    /// allocator per family, primary first.
    pub fn with_service_cluster_ip_ranges(mut self, ranges: &ServiceIpRanges) -> Self {
        self.cluster_ip_allocators = Arc::new(ClusterIpAllocators::new(
            self.storage.clone(),
            &ranges.families(),
        ));
        self
    }

    /// `--etcd-healthcheck-timeout` / `--etcd-readycheck-timeout`
    /// (server/options/etcd.go:202-206); zero keeps the 2s default
    /// (factory/etcd3.go:112-126).
    pub fn with_etcd_check_timeouts(
        mut self,
        healthcheck: std::time::Duration,
        readycheck: std::time::Duration,
    ) -> Self {
        use kubernetes_rs_storage::readiness::*;
        self.storage_health_check = Arc::new(ReadinessCheck::new(
            healthcheck,
            DEFAULT_HEALTHCHECK_TIMEOUT,
        ));
        self.storage_ready_check =
            Arc::new(ReadinessCheck::new(readycheck, DEFAULT_READINESS_TIMEOUT));
        self.storage_override_checks = override_checks(&self.storage, healthcheck, readycheck);
        self
    }

    /// Set `--event-ttl`, in seconds; `0` keeps events forever.
    pub fn with_event_ttl(mut self, seconds: u64) -> Self {
        self.event_ttl = seconds;
        self
    }

    /// Set `--profiling` (`--profiling=false` disables the
    /// `/debug/pprof` and `/debug/flags` routes).
    pub fn with_profiling_enabled(mut self, enabled: bool) -> Self {
        self.profiling_enabled = enabled;
        self
    }

    /// Set `--contention-profiling` (`EnableContentionProfiling`).
    pub fn with_contention_profiling_enabled(mut self, enabled: bool) -> Self {
        self.contention_profiling_enabled = enabled;
        self
    }

    /// Install the MutatingAdmissionPolicy plugin (#2910); `None` (the gate
    /// is off, see `admission::policy_install::new_mutating_policy_plugin`)
    /// installs nothing.
    pub fn with_mutating_admission_policy(
        mut self,
        plugin: impl Into<Option<Arc<MutatingPolicyPlugin>>>,
    ) -> Self {
        self.mutating_admission_policy = plugin.into();
        self
    }

    /// Set the CA certificate PEM for distribution to service accounts
    pub fn with_ca_cert(mut self, ca_cert_pem: Option<String>) -> Self {
        self.ca_cert_pem = ca_cert_pem;
        self
    }
}
