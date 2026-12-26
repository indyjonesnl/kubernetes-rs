// Library interface for controller-manager
#[doc(hidden)]
pub mod cli;
pub mod clients;
pub mod cloud_provider;
pub mod component_config;
pub mod controller_selector;
pub mod controllers;
pub mod flags_attach_detach;
pub mod flags_cloud_shared;
pub mod flags_concurrent_syncs;
pub use kubernetes_rs_controller_certs::flags_csr_signing;
pub mod flags_endpoint;
pub mod flags_node_lifecycle;
pub mod flags_sync_period_volume;
pub mod healthz;
pub mod leader_migration;
pub use clients::{
    ControllerClients, NAMESPACE_BURST_FACTOR, NAMESPACE_CONTROLLER_CLIENT, NAMESPACE_QPS_FACTOR,
    TOKENS_CONTROLLER_CLIENT,
};
pub use controllers::*;
/// `--controllers` validation, for every binary that takes the flag.
pub use kubernetes_rs_controller_core::known_controllers::validate_controllers_flag;

use controllers::{
    apiservice::APIServiceAvailabilityController,
    clusterrole_aggregation::ClusterRoleAggregationController,
    cronjob::CronJobController,
    daemonset::DaemonSetController,
    deployment::DeploymentController,
    dynamic_provisioner::DynamicProvisionerController,
    endpoints::EndpointsController,
    endpointslice::EndpointSliceController,
    endpointslicemirroring::EndpointSliceMirroringController,
    ephemeral_volume::EphemeralVolumeController,
    garbage_collector::GarbageCollector,
    hpa::HorizontalPodAutoscalerController,
    hpa_metrics_client::HttpMetricsConfig,
    job::JobController,
    namespace::NamespaceController,
    node::NodeController,
    pod_disruption_budget::{PodDisruptionBudgetController, StalePodDisruptionController},
    priorityclass::PriorityClassController,
    pv_binder::PVBinderController,
    pv_protection::PvProtectionController,
    pvc_protection::PvcProtectionController,
    replicaset::ReplicaSetController,
    replicationcontroller::ReplicationControllerController,
    resource_quota::ResourceQuotaController,
    service::ServiceController,
    serviceaccount::ServiceAccountController,
    servicecidr::ServiceCIDRController,
    statefulset::StatefulSetController,
    storage_class::StorageClassController,
    storageversiongc::StorageVersionGCController,
    ttl::TtlController,
    ttl_after_finished::TTLAfterFinishedController,
    vac_protection::VacProtectionController,
    volume_expansion::VolumeExpansionController,
};
use flags_concurrent_syncs::workers;
use kubernetes_rs_client::http::ApiClient;
use kubernetes_rs_middleware::healthz::MutableHealthzHandler;
use kubernetes_rs_storage::{Storage, StorageBackend};
use leader_migration::FilterResult;
use std::sync::Arc;
use tracing::{error, info};

/// Run a controller loop under crash supervision.
///
/// A controller that panics inside `tokio::spawn` dies **silently**: the panic
/// is captured in a `JoinHandle` nobody joins, the task disappears, and the
/// resource it reconciles is simply never reconciled again. That is exactly how
/// #1775 presented — quota `status.used` stopped being published under
/// conformance load, and restarting the controller-manager "fixed" it. The
/// panic seen live was:
///
/// ```text
/// thread 'tokio-rt-worker' panicked at futures-util/src/stream/unfold.rs:108:21:
/// Unfold must not be polled after it returned `Poll::Ready(None)`
/// ```
///
/// Upstream never lets a controller crash take reconciliation with it: every
/// controller loop runs under `runtime.HandleCrash` and is driven by
/// `wait.UntilWithContext`, so a crash is logged and the loop restarts
/// (`k8s.io/apimachinery/pkg/util/runtime/runtime.go`,
/// `k8s.io/apimachinery/pkg/util/wait/backoff.go`). This is that behaviour: log
/// loudly, then restart with capped exponential backoff.
///
/// `make_future` is called once per attempt, so each restart gets a fresh
/// future. `max_attempts` is `None` in production (restart forever) and `Some(n)`
/// in tests so they terminate; `backoff_base` is the first delay (doubling to a
/// 30s cap) and is `Duration::ZERO` in tests.
pub async fn supervise_controller<F, Fut>(
    name: &str,
    max_attempts: Option<u32>,
    backoff_base: std::time::Duration,
    mut make_future: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    use futures::FutureExt;

    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        let outcome = std::panic::AssertUnwindSafe(make_future())
            .catch_unwind()
            .await;

        match outcome {
            Ok(()) => {
                // A controller's run() is an infinite loop, so returning at all
                // means it gave up (usually after logging its own error).
                error!("{name} returned unexpectedly (attempt {attempt}); restarting");
            }
            Err(panic) => {
                let detail = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "<non-string panic payload>".to_string());
                error!("{name} PANICKED (attempt {attempt}): {detail}; restarting");
            }
        }

        if let Some(limit) = max_attempts {
            if attempt >= limit {
                error!("{name} exceeded {limit} attempts; giving up");
                return;
            }
        }

        // Capped exponential backoff, doubling per attempt up to 30s.
        if !backoff_base.is_zero() {
            let factor = 1u32 << std::cmp::min(attempt.saturating_sub(1), 5);
            let delay = std::cmp::min(backoff_base * factor, std::time::Duration::from_secs(30));
            tokio::time::sleep(delay).await;
        }
    }
}

/// The `--horizontal-pod-autoscaler-*` flags (`HPAControllerConfiguration`,
/// cmd/kube-controller-manager/app/options/hpacontroller.go).
#[derive(Clone, Copy, Debug)]
pub struct HpaOptions {
    pub tolerance: f64,
    pub sync_period: std::time::Duration,
    pub downscale_stabilization: std::time::Duration,
    pub cpu_initialization_period: std::time::Duration,
    pub initial_readiness_delay: std::time::Duration,
}

/// `pkg/controller/podautoscaler/config/v1alpha1/defaults.go`.
impl Default for HpaOptions {
    fn default() -> Self {
        use std::time::Duration;
        Self {
            tolerance: 0.1,
            sync_period: Duration::from_secs(15),
            downscale_stabilization: Duration::from_secs(300),
            cpu_initialization_period: Duration::from_secs(300),
            initial_readiness_delay: Duration::from_secs(30),
        }
    }
}

/// The attach/detach controller's flags
/// (cmd/kube-controller-manager/app/options/attachdetachcontroller.go).
#[derive(Clone, Debug)]
pub struct AttachDetachOptions {
    /// `ReconcilerMaxWaitForUnmountDuration` (default 6m).
    pub max_wait_for_unmount_seconds: u64,
    pub flags: flags_attach_detach::AttachDetachFlags,
}

impl Default for AttachDetachOptions {
    fn default() -> Self {
        Self {
            max_wait_for_unmount_seconds: 360,
            flags: Default::default(),
        }
    }
}

/// Configuration for the controller-manager component.
#[derive(Clone)]
pub struct ControllerManagerConfig {
    /// `--controllers` (`controller-manager/options/generic.go:65`); empty means
    /// `*`. Every controller with a kube-controller-manager name is gated on it.
    pub controllers: Vec<String>,
    /// `--enable-garbage-collector`
    /// (`options/garbagecollectorcontroller.go:37`), default true.
    pub enable_garbage_collector: bool,
    pub sync_interval: u64,
    /// The node-lifecycle controller's grace and monitor periods.
    pub node_lifecycle: flags_node_lifecycle::NodeLifecycleFlags,
    /// The HorizontalPodAutoscaler controller's flags.
    pub hpa: HpaOptions,
    /// The node-lifecycle controller's eviction rate and zone flags.
    pub node_eviction: controllers::node_lifecycle_zone::EvictionConfig,
    /// The attach/detach controller's flags.
    pub attach_detach: AttachDetachOptions,
    /// The `--concurrent-endpoint-syncs` and
    /// `--endpoint-updates-batch-period` flags of the Endpoints controller.
    pub endpoints: controllers::endpoints::Options,
    /// The EndpointSlice controller's sync concurrency and batch period flags.
    pub endpointslice: controllers::endpointslice::Options,
    /// The `--mirroring-*` flags of the EndpointSlice mirroring controller.
    pub endpointslice_mirroring: controllers::endpointslicemirroring::Options,
    /// Recycler plugin config of the PV binder, from the `--pv-recycler-*`
    /// flags (`ProbeProvisionableRecyclableVolumePlugins`, `plugins.go:100-120`).
    pub pv_recycler: controllers::pv_recycler::RecyclerConfig,
    /// `--enable-dynamic-provisioning`.
    pub pv_dynamic_provisioning: bool,
    /// `--namespace-sync-period` and `--pvclaimbinder-sync-period`.
    pub sync_periods: flags_sync_period_volume::SyncPeriodVolumeFlags,
    /// Metrics client config for the HPA controller. When `None`,
    /// `HttpMetricsConfig::default()` is used (api-server:6443 + /etc/kubernetes/pki).
    pub metrics_config: Option<HttpMetricsConfig>,
    /// Cluster CA cert PEM, threaded to the root CA cert publisher, which
    /// keeps `kube-root-ca.crt` in every namespace. `None` disables it.
    pub ca_cert_pem: Option<String>,
    /// Node-IPAM config (pod-CIDR allocation). `None` disables it, matching
    /// upstream `--allocate-node-cidrs=false`.
    pub node_ipam: Option<crate::controllers::node_ipam::NodeIpamConfig>,
    /// `--legacy-service-account-token-clean-up-period`: how long a legacy
    /// service-account token must be unused before the cleaner removes it
    /// (`pkg/controller/serviceaccount/config/v1alpha1/defaults.go:44`:
    /// 365 days; see `DEFAULT_CLEAN_UP_PERIOD`).
    pub legacy_sa_token_clean_up_period: std::time::Duration,
    /// One CSI external-attacher per `(driver name, controller socket)`: the
    /// `--csi-attacher DRIVER=SOCKET` flag of the standalone binary (#1460).
    /// Upstream runs each external-attacher as its own sidecar per driver
    /// (kubernetes-csi/external-attacher `cmd/csi-attacher/main.go`,
    /// `--csi-address`), so there is one attacher per entry. Empty = none.
    pub csi_attachers: Vec<(String, String)>,
    /// Run the bootstrap signer. Upstream registers it
    /// `isDisabledByDefault: true` (`cmd/kube-controller-manager/app/bootstrap.go:35`),
    /// so it is opt-in (`--bootstrap-signer-controller`).
    pub bootstrap_signer_controller: bool,
    /// Run the SELinux warning controller (`selinux-warning-controller`,
    /// `isDisabledByDefault: true`, requires the `SELinuxChangePolicy` gate;
    /// `cmd/kube-controller-manager/app/core.go:1107`). Opt-in
    /// (`--selinux-warning-controller`).
    pub selinux_warning_controller: bool,
    /// `--terminated-pod-gc-threshold` (`PodGCControllerConfiguration.
    /// TerminatedPodGCThreshold`, default 12500): terminated pods tolerated
    /// before the pod GC deletes the oldest; `<= 0` disables that pass.
    pub terminated_pod_gc_threshold: i32,
    /// Run the bootstrap token cleaner. Upstream registers it
    /// `isDisabledByDefault: true` (`cmd/kube-controller-manager/app/bootstrap.go:59`),
    /// so it is opt-in (`--token-cleaner-controller`).
    pub token_cleaner_controller: bool,
    /// `--service-cluster-ip-range` of the api-server this controller-manager
    /// serves: the range the Service controller allocates ClusterIPs from and
    /// whose first address it reserves for `default/kubernetes`
    /// (#2446 item 3). Empty is the default range.
    pub service_cluster_ip_range: String,
    /// `--service-account-private-key-file`
    /// (`SAControllerConfiguration.ServiceAccountKeyFile`): the private key the
    /// tokens controller signs legacy `kubernetes.io/service-account-token`
    /// Secrets with (cmd/kube-controller-manager/app/service_accounts.go:45-80).
    /// RSA or ECDSA. `None` disables the tokens controller.
    pub service_account_private_key_file: Option<std::path::PathBuf>,
    /// Creates the SubjectAccessReviews of the CSR approver
    /// (`sarApprover.authorize`, pkg/controller/certificates/approver/sarapprove.go:118-137).
    /// `run_with_api` fills it with an `ApiSubjectAccessReviewer` on the
    /// `certificate-controller` client when `None`. [`run`] has no api-server
    /// to review against and fills it with a `StorageSubjectAccessReviewer`.
    pub csr_sar_reviewer:
        Option<Arc<dyn crate::controllers::csr_sar_approver::SubjectAccessReviewer>>,
    /// `--use-service-account-credentials` (kubecloudshared.go:57): each
    /// controller authenticates as its own `kube-system` ServiceAccount. API
    /// mode only ([`run_with_api`]).
    pub use_service_account_credentials: bool,
    /// CSR signing/approving configuration (`--cluster-signing-*`,
    /// `--controllers` roles); see [`flags_csr_signing::CsrSigningConfig`].
    pub csr_signing: flags_csr_signing::CsrSigningConfig,
    /// `--concurrent-*-syncs`: each controller's worker count.
    pub concurrent_syncs: flags_concurrent_syncs::ConcurrentSyncsFlags,
}

/// Run the controller-manager against a storage backend directly (all-in-one
/// binary's storage mode, and the standalone binary).
pub async fn run(
    storage: Arc<StorageBackend>,
    mut config: ControllerManagerConfig,
) -> anyhow::Result<()> {
    if config.csr_sar_reviewer.is_none() {
        config.csr_sar_reviewer = Some(Arc::new(
            crate::controllers::csr_sar_approver::StorageSubjectAccessReviewer::new(
                storage.clone(),
            ),
        ));
    }
    run_controllers(move |_name| storage.clone(), config, None, None).await
}

/// Run the controller-manager as an api-server client: every controller's
/// `Storage` calls are proxied to the api-server over REST via [`ApiStorage`],
/// with no direct storage handle. This is the in-process counterpart of an
/// in-cluster controller-manager — the all-in-one binary calls this with an
/// [`ApiClient`] pointed at its embedded api-server over loopback, so
/// dns/scheduler/controller-manager all share the same trust boundary (only
/// the api-server touches storage).
pub async fn run_with_api(
    client: Arc<ApiClient>,
    config: ControllerManagerConfig,
) -> anyhow::Result<()> {
    run_with_api_and_healthz(client, config, None).await
}

/// [`run_with_api`], adding the per-controller checks to the served
/// `/healthz` once the controllers are built.
pub async fn run_with_api_and_healthz(
    client: Arc<ApiClient>,
    config: ControllerManagerConfig,
    healthz: Option<Arc<MutableHealthzHandler>>,
) -> anyhow::Result<()> {
    run_with_api_and_migration(client, config, healthz, None).await
}

/// Leader migration in API mode: the filter, and the wait for the migration
/// lock, begun once the main lock's controllers are built.
pub struct ApiModeMigration {
    pub migrator: leader_migration::LeaderMigrator,
    pub leading: futures::future::BoxFuture<'static, ()>,
}

/// [`run_with_api_and_healthz`], starting the migrated controllers only once
/// the migration lock is held too.
pub async fn run_with_api_and_migration(
    client: Arc<ApiClient>,
    config: ControllerManagerConfig,
    healthz: Option<Arc<MutableHealthzHandler>>,
    migration: Option<ApiModeMigration>,
) -> anyhow::Result<()> {
    let clients = ControllerClients::new(client, config.use_service_account_credentials);
    let base = clients.base_storage();
    let mut config = config;
    // One client for the CSR controller's operations and its
    // SubjectAccessReviews, as the approver's (certificates.go:195).
    let certificate_client = clients.client(CERTIFICATE_CONTROLLER_CLIENT);
    if config.csr_sar_reviewer.is_none() {
        config.csr_sar_reviewer = Some(Arc::new(
            crate::controllers::csr_sar_approver::ApiSubjectAccessReviewer::new(
                certificate_client.clone(),
            ),
        ));
    }
    if config.use_service_account_credentials {
        // The metrics clients come from the `horizontal-pod-autoscaler` client
        // config (cmd/kube-controller-manager/app/autoscaling.go).
        if let Some(metrics) = config.metrics_config.as_mut() {
            metrics.api_client = Some(controllers::hpa_metrics_client::MetricsApiClient(
                clients.client("HorizontalPodAutoscaler"),
            ));
        }
    }
    // Wrap each per-controller `ApiStorage` in `StorageBackend::Api` so API mode
    // and direct mode share ONE instantiation of `run_controllers` /
    // `try_spawn_controllers` (S = `StorageBackend`). Instantiating every
    // generic controller for `ApiStorage` as well compiled the whole controller
    // graph twice (llvm-lines: ~1.85M lines per storage type), and that
    // codegen is the serial tail of a cold build. Rust build-time concern;
    // upstream (Go) has no monomorphization equivalent.
    run_controllers(
        move |name| {
            Arc::new(StorageBackend::Api(base.with_client(api_mode_client(
                &clients,
                &certificate_client,
                name,
            ))))
        },
        config,
        healthz,
        migration,
    )
    .await
}

/// The api client one controller talks through when all share one identity:
/// see [`ControllerClients::client`].
pub fn controller_client(skeleton: &ApiClient, name: &str) -> Arc<ApiClient> {
    Arc::new(clients::scale_for(name, skeleton.for_controller(name)))
}

/// The client of one `storage_for` name: the CSR controller's is
/// `certificate_client`, every other controller gets its own
/// ([`ControllerClients::client`]).
pub fn api_mode_client(
    clients: &ControllerClients,
    certificate_client: &Arc<ApiClient>,
    name: &str,
) -> Arc<ApiClient> {
    if name == "CertificateSigningRequest" {
        certificate_client.clone()
    } else {
        clients.client(name)
    }
}

/// `controllerContext.NewClient("certificate-controller")`
/// (`cmd/kube-controller-manager/app/certificates.go:70,195`).
pub const CERTIFICATE_CONTROLLER_CLIENT: &str = "certificate-controller";

/// Spawn all controllers as tokio tasks and wait for ctrl-c. Generic over the
/// storage seam so the SAME controllers run against either a real
/// `StorageBackend` or [`ApiStorage`].
///
/// `storage_for(name)` is called exactly once per controller, so a caller can
/// hand each controller its own api client and therefore its own rate limiter
/// (#1863). Upstream does the same: `ClientBuilder.ClientOrDie(name)` per
/// controller (`cmd/kube-controller-manager/app/controllermanager.go`), cloning
/// the skeleton config (`clientbuilder/client_builder.go:40-47`).
async fn run_controllers<S, F>(
    storage_for: F,
    config: ControllerManagerConfig,
    healthz: Option<Arc<MutableHealthzHandler>>,
    migration: Option<ApiModeMigration>,
) -> anyhow::Result<()>
where
    S: Storage + Send + Sync + 'static,
    F: Fn(&'static str) -> Arc<S>,
{
    info!("Starting kubernetes-rs Controller Manager");
    let _handles = match migration {
        None => build_controllers(&storage_for, config, healthz.as_deref(), None, None)?,
        Some(ApiModeMigration { migrator, leading }) => {
            let main = (&migrator, FilterResult::ControllerNonMigrated);
            let ready = Arc::new(tokio::sync::Notify::new());
            let mut handles = build_controllers(
                &storage_for,
                config.clone(),
                healthz.as_deref(),
                Some(main),
                Some(ready.clone()),
            )?;
            // The tokens controller first, then the migration lock
            // (`<-leaderMigrator.MigrationReady`).
            ready.notified().await;
            leading.await;
            info!("leader migration: starting migrated controllers.");
            let migrated = (&migrator, FilterResult::ControllerMigrated);
            handles.extend(build_controllers(
                &storage_for,
                config,
                healthz.as_deref(),
                Some(migrated),
                None,
            )?);
            handles
        }
    };
    info!("All controllers started successfully");

    // Keep alive until shutdown
    tokio::signal::ctrl_c().await?;
    info!("Shutting down controller manager");

    Ok(())
}

/// Spawn the controllers of `group` and add their `/healthz` checks.
fn build_controllers<S, F>(
    storage_for: &F,
    mut config: ControllerManagerConfig,
    healthz: Option<&MutableHealthzHandler>,
    group: Option<(&leader_migration::LeaderMigrator, FilterResult)>,
    migration_ready: Option<Arc<tokio::sync::Notify>>,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>>
where
    S: Storage + Send + Sync + 'static,
    F: Fn(&'static str) -> Arc<S>,
{
    if let Some((migrator, group)) = group {
        config.csr_signing =
            leader_migration::csr_signing_in_group(config.csr_signing, migrator, group);
    }
    // `storage_for` is called for each controller that is built.
    let clients = std::sync::Mutex::new(Vec::new());
    let facts = crate::healthz::BuildFacts::from(&config);
    let handles = try_spawn_controllers_in_group(
        |name| {
            clients.lock().unwrap().push(name);
            storage_for(name)
        },
        config,
        group,
        migration_ready,
    )?;
    // `BuildControllers`: `healthzHandler.AddHealthChecker(checks...)`.
    if let Some(healthz) = healthz {
        healthz.add_health_checkers(crate::healthz::built_controller_checks(
            &clients.lock().unwrap(),
            &facts,
        ));
    }
    Ok(handles)
}

/// Spawn every controller, one task each, returning the task handles.
///
/// Panics if `config.csr_signing` is invalid (e.g. an unreadable
/// `--cluster-signing-cert-file`); use [`try_spawn_controllers`] to get the error.
pub fn spawn_controllers<S, F>(
    storage_for: F,
    config: ControllerManagerConfig,
) -> Vec<tokio::task::JoinHandle<()>>
where
    S: Storage + Send + Sync + 'static,
    F: Fn(&'static str) -> Arc<S>,
{
    try_spawn_controllers(storage_for, config).expect("invalid controller-manager configuration")
}

/// [`spawn_controllers`], returning a startup error (certificates.go:75-78
/// aborts startup when a signer's CA cannot be loaded).
pub fn try_spawn_controllers<S, F>(
    storage_for: F,
    config: ControllerManagerConfig,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>>
where
    S: Storage + Send + Sync + 'static,
    F: Fn(&'static str) -> Arc<S>,
{
    try_spawn_controllers_in_group(storage_for, config, None, None)
}

/// [`try_spawn_controllers`], under leader migration: only the controllers the
/// migrator's filter puts in `group`, those of one lock
/// (`filteredControllerDescriptors`,
/// cmd/kube-controller-manager/app/controllermanager.go). `migration_ready` is
/// notified when the ServiceAccount tokens controller, one of the main lock's,
/// starts (`leaderMigrator.MigrationReady`), or at once if it is not built.
pub fn try_spawn_controllers_in_group<S, F>(
    storage_for: F,
    config: ControllerManagerConfig,
    group: Option<(
        &leader_migration::LeaderMigrator,
        leader_migration::FilterResult,
    )>,
    migration_ready: Option<Arc<tokio::sync::Notify>>,
) -> anyhow::Result<Vec<tokio::task::JoinHandle<()>>>
where
    S: Storage + Send + Sync + 'static,
    F: Fn(&'static str) -> Arc<S>,
{
    let interval = config.sync_interval;
    let hpa_metrics_cfg = config.metrics_config.unwrap_or_default();
    let mut handles = Vec::new();

    // `IsControllerEnabled` (controllermanager.go). The library's enabling
    // booleans take a controller out of `ControllersDisabledByDefault`.
    let selector = controller_selector::ControllerSelector::new(&config.controllers)
        .enable_by_flag(&[
            (
                "bootstrap-signer-controller",
                config.bootstrap_signer_controller,
            ),
            ("token-cleaner-controller", config.token_cleaner_controller),
            (
                "selinux-warning-controller",
                config.selinux_warning_controller,
            ),
        ])
        .in_group(group);
    // A disabled controller gets no client.
    let client =
        |name: &'static str, display: &str| selector.is_enabled(display).then(|| storage_for(name));
    // The two CSR roles are separate upstream controllers (certificates.go:40-125);
    // with both off nothing is constructed.
    //
    // It is built (and validated) before ANY controller task is spawned:
    // upstream `BuildControllers` constructs every controller first and only
    // then `RunControllers` starts any, so a constructor error (e.g. an
    // unreadable signer CA, certificates.go:75-78) aborts before anything runs
    // (cmd/kube-controller-manager/app/controllermanager.go:255-269, :564-648).
    let mut csr_signing = config.csr_signing.clone();
    csr_signing.signing_enabled &= selector.csr_signing_enabled();
    csr_signing.approving_enabled &= selector.csr_approving_enabled();
    // The signer and the approver may be under different locks.
    if let Some((migrator, group)) = group {
        csr_signing = leader_migration::csr_signing_in_group(csr_signing, migrator, group);
    }
    // `newServiceAccountTokenController` (service_accounts.go:47-58): no key,
    // no controller, and a bad one fails startup.
    let sa_signing_key = config
        .service_account_private_key_file
        .as_deref()
        .filter(|p| !p.as_os_str().is_empty())
        .map(controllers::serviceaccount::load_signing_key_file)
        .transpose()?;
    let csr_controller = if csr_signing.signing_enabled || csr_signing.approving_enabled {
        let mut c = csr_signing.build_controller(storage_for("CertificateSigningRequest"))?;
        if let Some(reviewer) = config.csr_sar_reviewer.clone() {
            c = c.with_sar_reviewer(reviewer);
        }
        Some(c)
    } else {
        info!("CertificateSigningRequest controller is disabled by --controllers");
        None
    };
    // cmd/kube-controller-manager/app/storageversionmigrator.go:60-62.
    cli::check_storage_version_migrator_requirements(
        controllers::storage_version_migrator::feature_enabled()
            && selector.is_enabled("Storage version migrator"),
        config.enable_garbage_collector,
    )?;

    // No leader election in all-in-one mode — single instance
    // Spawn all controllers
    if let Some(s) = client("Deployment", "Deployment controller") {
        let deployment_workers = workers(config.concurrent_syncs.concurrent_deployment_syncs);
        handles.push(tokio::spawn(async move {
            let c =
                Arc::new(DeploymentController::new(s, interval).with_workers(deployment_workers));
            if let Err(e) = c.run().await {
                error!("Deployment controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("ReplicationController", "ReplicationController controller") {
        let rc_workers = workers(config.concurrent_syncs.concurrent_rc_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                ReplicationControllerController::new(s, interval).with_workers(rc_workers),
            );
            if let Err(e) = c.run().await {
                error!("ReplicationController controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("ReplicaSet", "ReplicaSet controller") {
        let replicaset_workers = workers(config.concurrent_syncs.concurrent_replicaset_syncs);
        handles.push(tokio::spawn(async move {
            let c =
                Arc::new(ReplicaSetController::new(s, interval).with_workers(replicaset_workers));
            if let Err(e) = c.run().await {
                error!("ReplicaSet controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("StatefulSet", "StatefulSet controller") {
        let statefulset_workers = workers(config.concurrent_syncs.concurrent_statefulset_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(StatefulSetController::new(s).with_workers(statefulset_workers));
            if let Err(e) = c.run().await {
                error!("StatefulSet controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("DaemonSet", "DaemonSet controller") {
        let daemonset_workers = workers(config.concurrent_syncs.concurrent_daemonset_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(DaemonSetController::new(s).with_workers(daemonset_workers));
            if let Err(e) = c.run().await {
                error!("DaemonSet controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("Job", "Job controller") {
        let job_workers = workers(config.concurrent_syncs.concurrent_job_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(JobController::new(s).with_workers(job_workers));
            if let Err(e) = c.run().await {
                error!("Job controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("CronJob", "CronJob controller") {
        let cron_job_workers = workers(config.concurrent_syncs.concurrent_cron_job_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(CronJobController::new(s).with_workers(cron_job_workers));
            if let Err(e) = c.run().await {
                error!("CronJob controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("PVBinder", "PV/PVC Binder controller") {
        let pv_recycler = config.pv_recycler.clone();
        let pv_dynamic_provisioning = config.pv_dynamic_provisioning;
        let pv_sync_period = config.sync_periods.pv_claim_binder_sync_period();
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                PVBinderController::new(s)
                    .with_recycler_config(pv_recycler)
                    .with_dynamic_provisioning(pv_dynamic_provisioning)
                    .with_sync_period(pv_sync_period),
            );
            if let Err(e) = c.run().await {
                error!("PV/PVC Binder controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("PvcProtection", "PVC protection controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(PvcProtectionController::new(s));
            if let Err(e) = c.run().await {
                error!("PVC protection controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("EphemeralVolume", "Ephemeral volume controller") {
        let ephemeral_workers = workers(config.concurrent_syncs.concurrent_ephemeralvolume_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(EphemeralVolumeController::new(s).with_workers(ephemeral_workers));
            if let Err(e) = c.run().await {
                error!("Ephemeral volume controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("PvProtection", "PV protection controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(PvProtectionController::new(s));
            if let Err(e) = c.run().await {
                error!("PV protection controller error: {}", e);
            }
        }));
    }

    // `vacprotection.NewVACProtectionController` (cmd/kube-controller-manager/
    // app/core.go `newVolumeAttributesClassProtectionControllerDescriptor`): without it
    // a VolumeAttributesClass keeps `kubernetes.io/vac-protection` forever and
    // its DELETE never completes (#4367). cli.rs already starts it.
    if let Some(s) = client("VacProtection", "VAC protection controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(VacProtectionController::new(s));
            if let Err(e) = c.run().await {
                error!("VAC protection controller error: {}", e);
            }
        }));
    }

    if selector.is_enabled("Dynamic Provisioner controller") {
        let s = storage_for("DynamicProvisioner");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(DynamicProvisionerController::new(s));
            if let Err(e) = c.run().await {
                error!("Dynamic Provisioner controller error: {}", e);
            }
        }));
    }

    // One CSI external-attacher per driver (#3128), mirroring the standalone
    // binary's `--csi-attacher` loop.
    let csi_attachers = config
        .csi_attachers
        .iter()
        .filter(|_| selector.is_enabled("CSI attacher"));
    for (driver, socket) in csi_attachers {
        let s = storage_for("CSIAttacher");
        let attacher = Arc::new(controllers::csi_attacher::CsiAttacher::new(
            s,
            driver,
            kubernetes_rs_csi::controller_client::CsiControllerClient::with_endpoint(socket)
                .with_timeout(kubernetes_rs_csi::controller_client::DEFAULT_ATTACHER_TIMEOUT)
                .with_driver_name_timeout(
                    kubernetes_rs_csi::controller_client::ATTACHER_DRIVER_NAME_TIMEOUT,
                ),
        ));
        handles.push(tokio::spawn(async move {
            if let Err(e) = attacher.run().await {
                // csi-attacher main.go: `klog.FlushAndExit(.., 1)`; the supervisor
                // restarts the process rather than leaving the attacher dead.
                error!("CSI attacher error: {e}");
                kubernetes_rs_common::tracing::flush_and_exit(
                    kubernetes_rs_common::tracing::EXIT_FLUSH_TIMEOUT,
                    1,
                );
            }
        }));
    }

    if selector.is_enabled("AttachDetach controller") {
        let s = storage_for("AttachDetach");
        let options = config.attach_detach;
        let c = Arc::new(
            controllers::attach_detach::AttachDetachController::new(s)
                .with_max_wait_for_unmount(std::time::Duration::from_secs(
                    options.max_wait_for_unmount_seconds,
                ))
                .with_disable_force_detach_on_timeout(options.flags.disable_force_detach_on_timeout)
                .with_reconciler_sync_period(options.flags.reconciler_sync_period())
                .with_disable_reconciliation_sync(
                    options.flags.disable_attach_detach_reconcile_sync,
                ),
        );
        handles.push(tokio::spawn(async move {
            if let Err(e) = c.run().await {
                error!("AttachDetach controller error: {e}");
            }
        }));
    }

    // `newBootstrapSignerController` (bootstrap.go:30-53), disabled by default.
    if let Some(s) = client("BootstrapSigner", "BootstrapSigner controller") {
        let c = Arc::new(controllers::bootstrap_signer::Signer::new(s));
        handles.push(tokio::spawn(async move {
            if let Err(e) = c.run().await {
                error!("BootstrapSigner controller error: {e}");
            }
        }));
    }

    // `newTokenCleanerController` (bootstrap.go:55-80), disabled by default.
    if let Some(s) = client("TokenCleaner", "TokenCleaner controller") {
        let c = Arc::new(controllers::bootstrap_token_cleaner::TokenCleaner::new(s));
        handles.push(tokio::spawn(async move {
            if let Err(e) = c.run().await {
                error!("TokenCleaner controller error: {e}");
            }
        }));
    }

    // `newSELinuxWarningControllerDescriptor` (core.go:1107), disabled by default.
    if controllers::selinux_warning::feature_gates_enabled()
        && selector.is_enabled("SELinuxWarning controller")
    {
        let s = storage_for("SELinuxWarning");
        let c = Arc::new(controllers::selinux_warning::SELinuxWarningController::new(
            s,
        ));
        handles.push(tokio::spawn(async move {
            if let Err(e) = c.run().await {
                error!("SELinux warning controller error: {e}");
            }
        }));
    }

    if let Some(s) = client("VolumeExpansion", "Volume Expansion controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(VolumeExpansionController::new(s));
            if let Err(e) = c.run().await {
                error!("Volume Expansion controller error: {}", e);
            }
        }));
    }

    if selector.is_enabled("StorageClass controller") {
        let s = storage_for("StorageClass");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(StorageClassController::new(s));
            if let Err(e) = c.run().await {
                error!("StorageClass controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("Endpoints", "Endpoints controller") {
        let options = config.endpoints;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(EndpointsController::with_options(s, options));
            if let Err(e) = c.run().await {
                error!("Endpoints controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("EndpointSlice", "EndpointSlice controller") {
        let options = config.endpointslice;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(EndpointSliceController::with_options(s, options));
            if let Err(e) = c.run().await {
                error!("EndpointSlice controller error: {}", e);
            }
        }));
    }

    // `newEndpointSliceMirroringControllerDescriptor`
    // (cmd/kube-controller-manager/app/discovery.go).
    if let Some(s) = client(
        "EndpointSliceMirroring",
        "EndpointSliceMirroring controller",
    ) {
        let options = config.endpointslice_mirroring;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(EndpointSliceMirroringController::with_options(s, options));
            if let Err(e) = c.run().await {
                error!("EndpointSliceMirroring controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("ResourceQuota", "ResourceQuota controller") {
        let resource_quota_workers =
            workers(config.concurrent_syncs.concurrent_resource_quota_syncs);
        let resource_quota_resync = config.sync_periods.resource_quota_resync_period();
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                ResourceQuotaController::new(s)
                    .with_workers(resource_quota_workers)
                    .with_resync_period(resource_quota_resync),
            );
            if let Err(e) = c.run().await {
                error!("ResourceQuota controller error: {}", e);
            }
        }));
    }

    if config.enable_garbage_collector {
        if let Some(s) = client("GarbageCollector", "Garbage Collector") {
            let gc_workers = workers(config.concurrent_syncs.concurrent_gc_syncs);
            handles.push(tokio::spawn(async move {
                let c = GarbageCollector::new(s).with_workers(gc_workers);
                c.run().await;
            }));
        }
    }

    if let Some(s) = client("HorizontalPodAutoscaler", "HPA controller") {
        let horizontal_pod_autoscaler_workers = workers(
            config
                .concurrent_syncs
                .concurrent_horizontal_pod_autoscaler_syncs,
        );
        let hpa = config.hpa;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                HorizontalPodAutoscalerController::with_config(s, hpa_metrics_cfg)
                    .with_tolerance(hpa.tolerance)
                    .with_sync_period(hpa.sync_period)
                    .with_timing(
                        hpa.downscale_stabilization,
                        hpa.cpu_initialization_period,
                        hpa.initial_readiness_delay,
                    )
                    .with_workers(horizontal_pod_autoscaler_workers),
            );
            if let Err(e) = c.run().await {
                error!("HPA controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("TTLController", "TTL controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(TtlController::new(s));
            if let Err(e) = c.run().await {
                error!("TTL controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("TTL", "TTL after finished controller") {
        let ttl_after_finished_workers =
            workers(config.concurrent_syncs.concurrent_ttl_after_finished_syncs);
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                TTLAfterFinishedController::new(s).with_workers(ttl_after_finished_workers),
            );
            if let Err(e) = c.run().await {
                error!("TTL after finished controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("PodDisruptionBudget", "PodDisruptionBudget controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(PodDisruptionBudgetController::new(s));
            if let Err(e) = c.run().await {
                error!("PodDisruptionBudget controller error: {}", e);
            }
        }));
    }

    if selector.is_enabled("StalePodDisruption controller") {
        let s = storage_for("StalePodDisruption");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(StalePodDisruptionController::new(s));
            if let Err(e) = c.run().await {
                error!("StalePodDisruption controller error: {}", e);
            }
        }));
    }

    // Same construction as the storage-direct binary (certificates.go:40-125).
    if let Some(csr_controller) = csr_controller {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(csr_controller);
            if let Err(e) = c.run().await {
                error!("CertificateSigningRequest controller error: {}", e);
            }
        }));
    }

    // `newPodGarbageCollectorController`
    // (cmd/kube-controller-manager/app/core.go:564-576).
    if let Some(s) = client("PodGarbageCollector", "PodGC controller") {
        let threshold = config.terminated_pod_gc_threshold;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(controllers::podgc::PodGcController::new(s, threshold));
            if let Err(e) = c.run().await {
                error!("PodGC controller error: {}", e);
            }
        }));
    }

    // `newDeviceTaintEvictionController` (cmd/kube-controller-manager/app/
    // core.go:251-284), registered only with `DynamicResourceAllocation` and
    // `DRADeviceTaints` enabled (`requiredFeatureGates`).
    if controllers::device_taint_eviction::feature_enabled()
        && selector.is_enabled("DeviceTaintEviction controller")
    {
        let s = storage_for("DeviceTaintEviction");
        let device_taint_workers = workers(
            config
                .concurrent_syncs
                .concurrent_device_taint_eviction_syncs,
        );
        handles.push(tokio::spawn(async move {
            let c =
                Arc::new(controllers::device_taint_eviction::DeviceTaintEvictionController::new(s));
            if let Err(e) = c.run(device_taint_workers).await {
                error!("DeviceTaintEviction controller error: {}", e);
            }
        }));
    }

    // `newSVMController` (cmd/kube-controller-manager/app/
    // storageversionmigrator.go:33-110), registered only with the
    // `StorageVersionMigrator` gate on. Runs `SVMController` and
    // `ResourceVersionController` together (`concurrentRun`).
    if controllers::storage_version_migrator::feature_enabled()
        && selector.is_enabled("Storage version migrator")
    {
        let s = storage_for("StorageVersionMigrator");
        handles.push(tokio::spawn(async move {
            if let Err(e) = controllers::storage_version_migrator::run_controllers(s).await {
                error!("StorageVersionMigrator controller error: {}", e);
            }
        }));
    }

    // `newResourceClaimController` (cmd/kube-controller-manager/app/core.go:463-499),
    // registered only with `DynamicResourceAllocation` enabled (`requiredFeatureGates`).
    if controllers::resourceclaim::feature_enabled()
        && selector.is_enabled("ResourceClaim controller")
    {
        let s = storage_for("ResourceClaim");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(controllers::resourceclaim::ResourceClaimController::new(
                s,
                controllers::resourceclaim::Features::from_gates(),
            ));
            if let Err(e) = c.run().await {
                error!("ResourceClaim controller error: {}", e);
            }
        }));
    }

    // `newCertificateSigningRequestCleanerController`
    // (cmd/kube-controller-manager/app/certificates.go:217-230).
    if let Some(s) = client("CertificateSigningRequestCleaner", "CSR cleaner controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(controllers::csr_cleaner::CsrCleanerController::new(s));
            if let Err(e) = c.run().await {
                error!("CSR cleaner controller error: {}", e);
            }
        }));
    }

    // `newKubeAPIServerSignerClusterTrustBundledPublisherController`
    // (cmd/kube-controller-manager/app/certificates.go:289-353), gated on
    // the ClusterTrustBundle feature gate; skipped without a root CA.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::ClusterTrustBundle,
    ) && selector.is_enabled("ClusterTrustBundle publisher")
    {
        let s = storage_for("ClusterTrustBundlePublisher");
        match controllers::clustertrustbundle_publisher::ClusterTrustBundlePublisher::for_kube_apiserver_serving(
            s,
            config.ca_cert_pem.as_deref(),
        ) {
            Ok(Some(c)) => {
                let c = Arc::new(c);
                handles.push(tokio::spawn(async move {
                    if let Err(e) = c.run().await {
                        error!("ClusterTrustBundle publisher error: {}", e);
                    }
                }));
            }
            Ok(None) => {}
            Err(e) => error!("ClusterTrustBundle publisher not started: {}", e),
        }
    }

    // `newPodCertificateRequestCleanerController`
    // (cmd/kube-controller-manager/app/certificates.go:232-253), gated on the
    // `PodCertificateRequest` feature gate.
    if kubernetes_rs_common::feature_gates::enabled(
        kubernetes_rs_common::feature_gates::Feature::PodCertificateRequest,
    ) && selector.is_enabled("PodCertificateRequest cleaner controller")
    {
        let s = storage_for("PodCertificateRequestCleaner");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(controllers::pcr_cleaner::PcrCleanerController::new(s));
            if let Err(e) = c.run().await {
                error!("PodCertificateRequest cleaner controller error: {}", e);
            }
        }));
    }

    // `newValidatingAdmissionPolicyStatusController`
    // (cmd/kube-controller-manager/app/validatingadmissionpolicystatus.go:41-77):
    // no feature gate, enabled by default.
    if let Some(s) = client(
        "ValidatingAdmissionPolicyStatus",
        "ValidatingAdmissionPolicy status controller",
    ) {
        let validating_admission_policy_status_workers = workers(
            config
                .concurrent_syncs
                .concurrent_validating_admission_policy_status_syncs,
        );
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                controllers::vap_status::VapStatusController::new(s)
                    .with_workers(validating_admission_policy_status_workers),
            );
            if let Err(e) = c.run().await {
                error!("ValidatingAdmissionPolicy status controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client(NAMESPACE_CONTROLLER_CLIENT, "Namespace controller") {
        let namespace_workers = workers(config.concurrent_syncs.concurrent_namespace_syncs);
        let namespace_resync = config.sync_periods.namespace_resync_period();
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                NamespaceController::new(s)
                    .with_workers(namespace_workers)
                    .with_resync_period(namespace_resync),
            );
            if let Err(e) = c.run().await {
                error!("Namespace controller error: {}", e);
            }
        }));
    }

    // newRootCACertificatePublisherController
    // (cmd/kube-controller-manager/app/certificates.go:263).
    let root_ca = config.ca_cert_pem.clone().filter(|c| !c.is_empty());
    if let Some(root_ca) = root_ca.filter(|_| selector.is_enabled("Root CA cert publisher")) {
        let s = storage_for("RootCACertPublisher");
        handles.push(tokio::spawn(async move {
            let c =
                Arc::new(controllers::root_ca_cert_publisher::RootCACertPublisher::new(s, root_ca));
            if let Err(e) = c.run().await {
                error!("Root CA cert publisher error: {}", e);
            }
        }));
    }

    if let Some(s) = client("TaintEviction", "TaintEviction controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(controllers::taint_eviction::TaintEvictionController::new(s));
            if let Err(e) = c.run().await {
                error!("TaintEviction controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("ClusterRoleAggregation", "ClusterRoleAggregator controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(ClusterRoleAggregationController::new(s));
            if let Err(e) = c.run().await {
                error!("ClusterRoleAggregator controller error: {}", e);
            }
        }));
    }

    // `newServiceAccountTokenController`: always under the main lock and
    // whatever `--controllers` says (`requiresSpecialHandling`), so it has no
    // upstream name to filter by here (controllermanager.go, `Run`).
    let tokens_selected = selector.is_enabled("ServiceAccount token controller");
    if let Some(key) = sa_signing_key.filter(|_| tokens_selected) {
        let s = storage_for(TOKENS_CONTROLLER_CLIENT);
        let token_workers = workers(
            config
                .concurrent_syncs
                .concurrent_serviceaccount_token_syncs,
        );
        let sa_ca = config.ca_cert_pem.clone();
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                ServiceAccountController::new(s)
                    .with_token_workers(token_workers)
                    .with_ca_cert(sa_ca)
                    .with_signing_key(key),
            );
            // `close(leaderMigrator.MigrationReady)` right before `ctrl.Run`.
            if let Some(ready) = migration_ready {
                ready.notify_one();
            }
            if let Err(e) = c.run_tokens_controller().await {
                error!("ServiceAccount token controller error: {}", e);
            }
        }));
    } else {
        if tokens_selected {
            info!("ServiceAccount token controller is disabled because there is no private key");
        }
        // Nothing to wait for.
        if let Some(ready) = migration_ready {
            ready.notify_one();
        }
    }

    if let Some(s) = client("ServiceAccount", "ServiceAccount controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(ServiceAccountController::new(s));
            if let Err(e) = c.run_service_accounts_controller().await {
                error!("ServiceAccount controller error: {}", e);
            }
        }));
    }

    // `newLegacyServiceAccountTokenCleanerController`
    // (cmd/kube-controller-manager/app/core.go:933-963).
    if let Some(s) = client(
        "LegacyServiceAccountTokenCleaner",
        "LegacyServiceAccountTokenCleaner controller",
    ) {
        let clean_up_period = config.legacy_sa_token_clean_up_period;
        handles.push(tokio::spawn(async move {
            let options =
            controllers::legacy_serviceaccount_token_cleaner::LegacySATokenCleanerOptions {
                clean_up_period,
                sync_interval:
                    controllers::legacy_serviceaccount_token_cleaner::DEFAULT_CLEANER_SYNC_INTERVAL,
            };
            match controllers::legacy_serviceaccount_token_cleaner::LegacySATokenCleaner::new(
                s, options,
            ) {
                Ok(c) => {
                    if let Err(e) = Arc::new(c).run().await {
                        error!("LegacyServiceAccountTokenCleaner controller error: {}", e);
                    }
                }
                Err(e) => error!("failed to init the legacy service account token cleaner: {e}"),
            }
        }));
    }

    if selector.is_enabled("Service controller") {
        let s = storage_for("Service");
        let service_range = config.service_cluster_ip_range.clone();
        handles.push(tokio::spawn(async move {
            let c = match ServiceController::new(s).with_service_cluster_ip_range(&service_range) {
                Ok(c) => Arc::new(c),
                Err(e) => {
                    error!("Service controller: invalid --service-cluster-ip-range: {e}");
                    return;
                }
            };
            if let Err(e) = c.run().await {
                error!("Service controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("Node", "Node controller") {
        let node_lifecycle = config.node_lifecycle.clone();
        let node_eviction = config.node_eviction;
        handles.push(tokio::spawn(async move {
            let c = Arc::new(
                NodeController::with_eviction_config(s, node_eviction)
                    .with_grace_periods(
                        node_lifecycle.node_startup_grace_period,
                        node_lifecycle.node_monitor_grace_period,
                    )
                    .with_monitor_period(node_lifecycle.node_monitor_period),
            );
            if let Err(e) = c.run().await {
                error!("Node controller error: {}", e);
            }
        }));
    }

    let ipam = config.node_ipam.clone();
    if let Some(ipam) = ipam.filter(|_| selector.is_enabled("Node IPAM controller")) {
        let s = storage_for("NodeIPAM");
        handles.push(tokio::spawn(async move {
            if let Err(e) = controllers::node_ipam::run_node_ipam(s, ipam).await {
                error!("Node IPAM controller error: {}", e);
            }
        }));
    }

    if selector.is_enabled("PriorityClass controller") {
        let s = storage_for("PriorityClass");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(PriorityClassController::new(s));
            if let Err(e) = c.run().await {
                error!("PriorityClass controller error: {}", e);
            }
        }));
    }

    if selector.is_enabled("APIService availability controller") {
        let s = storage_for("APIServiceAvailability");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(APIServiceAvailabilityController::new(s));
            if let Err(e) = c.run().await {
                error!("APIService availability controller error: {}", e);
            }
        }));
    }

    if let Some(s) = client("ServiceCIDR", "ServiceCIDR controller") {
        handles.push(tokio::spawn(async move {
            let c = Arc::new(ServiceCIDRController::new(s));
            if let Err(e) = c.run().await {
                error!("ServiceCIDR controller error: {}", e);
            }
        }));
    }

    // Upstream `storage-version-garbage-collector-controller` requires both
    // APIServerIdentity and StorageVersionAPI (core.go descriptor).
    if controllers::storageversiongc::gates_enabled()
        && selector.is_enabled("StorageVersionGC controller")
    {
        let s = storage_for("StorageVersionGC");
        handles.push(tokio::spawn(async move {
            let c = Arc::new(StorageVersionGCController::new(s));
            if let Err(e) = c.run().await {
                error!("StorageVersionGC controller error: {}", e);
            }
        }));
    }

    Ok(handles)
}
