//! The single startup path shared by `main.rs` and [`crate::run`].
//!
//! Upstream has exactly one place where post-start hooks are registered:
//! `cmd/kube-apiserver/app/server.go:148` `Run` -> `CreateServerChain` ->
//! `server.PrepareRun()` (`:167`), with the hooks added via
//! `AddPostStartHookOrDie` in `pkg/controlplane/apiserver/server.go:146-319`
//! and `pkg/controlplane/instance.go:360-370`. The binary and the all-in-one
//! `run()` used to each carry a copy of this block, so a hook added to one
//! shipped missing from the other (#2490). Add new hooks HERE only; the
//! `startup_hooks_single_path` test enforces it.

use crate::{
    apiserver_identity, bootstrap, legacy_token_tracking, registry, storage_readiness_hook,
};
use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;
use tracing::warn;

/// What the ClusterAuthenticationTrust controller publishes
/// (`ClusterAuthenticationInfo`, pkg/controlplane/apiserver/config.go:344-357).
#[derive(Clone, Copy, Default)]
pub struct ClusterAuthnInputs<'a> {
    pub ca_cert_pem: Option<&'a str>,
    /// `--client-ca-file`.
    pub client_ca_file: Option<&'a str>,
    /// `--requestheader-*`, when `--requestheader-client-ca-file` is set.
    pub request_header: Option<&'a crate::request_header_authentication::RequestHeaderTrust>,
}

/// Bootstrap objects and register every apiserver post-start hook/controller.
pub async fn register_post_start_hooks(
    storage: Arc<StorageBackend>,
    api_port: u16,
    service_ip: std::net::IpAddr,
    advertise: bootstrap::AdvertiseAddress,
    service_cidrs: Vec<String>,
    authn: ClusterAuthnInputs<'_>,
    spawn_crd_resync: impl FnOnce(Arc<StorageBackend>),
) {
    // Keep the kubernetes endpoint tracking the live api-server IP across
    // container recreates / IP changes (upstream EndpointReconciler, #1188).
    // Its pre-shutdown hook is registered before anything writes the endpoint
    // (instance.go:364-367), so that a startup abandoned at any point still
    // removes it.
    let pre_shutdown_hooks = &crate::lifecycle::lifecycle().pre_shutdown_hooks;
    bootstrap::spawn_endpoint_reconciler(
        pre_shutdown_hooks,
        storage.clone(),
        api_port,
        service_ip,
        advertise,
    );

    if let Err(e) =
        bootstrap::bootstrap_kubernetes_service(storage.clone(), api_port, service_ip, advertise)
            .await
    {
        warn!(
            "Failed to bootstrap kubernetes Service Endpoints: {}. Continuing anyway.",
            e
        );
    }
    // systemnamespaces controller (upstream pkg/controlplane/controller/
    // systemnamespaces): NamespaceLifecycle needs these to exist (#2533).
    if let Err(e) = bootstrap::bootstrap_system_namespaces(storage.as_ref()).await {
        warn!(
            "Failed to bootstrap system namespaces: {}. Continuing anyway.",
            e
        );
    }
    // `rbac/bootstrap-roles` PostStartHook (upstream pkg/registry/rbac/rest/
    // storage_rbac.go:131-179), same as main.rs: the SAME hook, awaited so a
    // fresh store is never served with an empty RBAC policy (#2490).
    let _ = bootstrap::spawn_rbac_bootstrap_roles_hook(storage.clone()).await;
    // scheduling/bootstrap-system-priority-classes PostStartHook (upstream
    // pkg/registry/scheduling/rest/storage_scheduling.go), same as main.rs.
    bootstrap::spawn_system_priority_classes_hook(storage.clone());
    // priority-and-fairness-config-producer (storage_flowcontrol.go:104-162),
    // registered with the flowcontrol API group.
    if kubernetes_rs_discovery::runtime_config_serves_version("flowcontrol.apiserver.k8s.io", "v1")
    {
        let shutdown = crate::lifecycle::lifecycle()
            .signals
            .shutdown_initiated
            .clone();
        bootstrap::apf_ensurer::spawn_apf_config_producer_hook(storage.clone(), async move {
            shutdown.signaled().await
        });
    }
    // start-system-namespaces-controller (server.go:145).
    bootstrap::spawn_system_namespaces_controller(storage.clone());
    // storage-readiness PostStartHook (server.go:315-317), behind
    // WatchCacheInitializationPostStartHook (off by default).
    storage_readiness_hook::spawn_for_backend(storage.clone());
    // Aggregation layer: probe aggregated APIService backends and set their
    // Available condition (upstream kube-aggregator availability controller,
    // which lives in the apiserver — not KCM).
    bootstrap::spawn_apiservice_availability_controller(storage.clone());

    // kube-apiserver-autoregistration PostStartHook + autoregister-completion
    // boot-sequence check (upstream pkg/controlplane/apiserver/aggregator.go:150-193).
    crate::autoregister::spawn_autoregistration(
        storage.clone(),
        kubernetes_rs_discovery::delegate_listed_paths(),
    );

    // start-kube-aggregator-informers (kube-aggregator apiserver.go:316).
    crate::post_start_hooks::register_aggregator_informers_hook(crate::post_start_hooks::global());

    // aggregator-reload-proxy-client-cert (kube-aggregator apiserver.go:297-313),
    // only when --proxy-client-cert-file/--proxy-client-key-file were given.
    if let Some(certs) = crate::handlers::aggregator::proxy_client_certs() {
        crate::post_start_hooks::register_aggregator_reload_proxy_client_cert_hook(
            crate::post_start_hooks::global(),
            certs.clone(),
        );
    }

    // apiservice-registration-controller + apiservice-discovery-controller
    // PostStartHooks (kube-aggregator apiserver.go:368-420).
    crate::apiservice_registration::spawn_apiservice_registration_hooks(storage.clone());

    // The caller owns the CRD controllers (the same `CrdControllers` its
    // `ApiServerState` feeds from requests): `lib.rs` and the binary each
    // compile their own `registry`, so the hook is passed in rather than named
    // here.
    // CRD controllers' resync (upstream post-start hook, apiextensions-apiserver
    // pkg/apiserver/apiserver.go:244-252): retries a CRD left Terminating.
    spawn_crd_resync(storage.clone());
    // crd-informer-synced (apiserver.go:263): not ready until the CRDs are readable.
    // `RegisterMuxAndDiscoveryCompleteSignal("CRDInformerHasNotSynced", ...)`
    // (apiextensions-apiserver/pkg/apiserver/apiserver.go:133-139).
    let crd_informer_synced =
        kubernetes_rs_middleware::lifecycle::LifecycleSignal::new("CRDInformerHasNotSynced");
    if let Err(e) = crate::lifecycle::register_mux_and_discovery_complete_signal(
        "CRDInformerHasNotSynced",
        crd_informer_synced.clone(),
    ) {
        tracing::error!("{e}");
    }
    registry::apiextensions::customresourcedefinition::spawn_crd_informer_synced_hook(
        storage.clone(),
        crd_informer_synced,
    );

    // start-legacy-token-tracking-controller (server.go:319-322).
    legacy_token_tracking::spawn_legacy_token_tracking_controller(storage.clone());
    // start-kube-apiserver-identity-lease-{controller,garbage-collector} (server.go:295,:304).
    apiserver_identity::spawn_identity_hooks(pre_shutdown_hooks, storage.clone());

    // The `kubernetes` ServiceCIDR, owned by the apiserver-side
    // default-ServiceCIDR controller (upstream
    // `pkg/controlplane/controller/defaultservicecidr`). Reconciles rather than
    // create-once: dual-stack upgrade, flag-mismatch warning, and `Ready=True`
    // only when the persisted CIDRs match this api-server's configuration.
    bootstrap::start_default_servicecidr_controller(storage.clone(), service_cidrs).await;

    // kube-system/extension-apiserver-authentication, kept by the
    // apiserver-side ClusterAuthenticationTrust controller (upstream
    // `pkg/controlplane/controller/clusterauthenticationtrust`).
    if let Err(e) =
        bootstrap::bootstrap_extension_apiserver_authentication_rbac(storage.clone()).await
    {
        warn!(
            "Failed to bootstrap extension-apiserver-authentication RBAC: {e}. Continuing anyway."
        );
    }
    bootstrap::spawn_cluster_authentication_trust_controller(
        storage.clone(),
        bootstrap::cluster_authentication_info(
            authn.ca_cert_pem,
            authn.client_ca_file,
            authn.request_header,
        ),
    );
}
