//! Post-start hook registry. The registry itself (`PostStartHooks`, `global()`,
//! `spawn_*`, hook names) lives in [`crate::registry::post_start_hooks`] and is
//! re-exported here; this module keeps the registrations that need the shared
//! informer factory and the dynamic certificate loaders.

use crate::shared_informer_factory::SharedInformerFactory;
use kubernetes_rs_storage::StorageBackend;
use std::sync::Arc;

pub use crate::registry::post_start_hooks::*;

/// The hooks `GenericAPIServer.New` / `AdmissionOptions.ApplyTo` register that
/// are not owned by any one subsystem (#3664). Each only starts background
/// work and returns nil, so each finishes at once and is never fatal.
///
/// Lives here (not in `startup`) because `main.rs` and `lib.rs` each compile
/// their own `post_start_hooks`/`global()`, and the registry that `/readyz`
/// reads is the one in the same crate as the router.
///
/// - `generic-apiserver-start-informers` (config.go:899-917):
///   `c.SharedInformerFactory.Start(stop)` plus the `informer-sync` readyz
///   check (`InformerSyncHealthz`: every *started* informer `HasSynced`),
///   both backed by [`SharedInformerFactory`]. The informers registered with
///   the factory today are those of the plugins that consume it (the
///   namespace informer of `namespace_exists`); handlers elsewhere still read
///   storage directly, so the factory holds only what a consumer asked for.
/// - `start-apiserver-admission-initializer` (options/admission.go:151-170):
///   `discoveryRESTMapper.Reset()` every 30s for the admission plugins'
///   REST mapper. Admission here resolves resources without a cached
///   discovery mapper, so there is no cache to reset (deliberate deviation).
/// - `max-in-flight-filter` (config.go:949-958): registered only when APF is
///   off (`c.FlowControl == nil`); starts the executing-request watermark
///   flush (`StartMaxInFlightWatermarkMaintenance`, filters/maxinflight.go:91-105).
///   The executing watermark is fed by `max_in_flight_filter`
///   (`WithMaxInFlightLimit`); with APF on, `priority-and-fairness-filter`
///   owns the same flush.
pub fn register_generic_server_hooks(
    registry: &PostStartHooks,
    factory: &Arc<SharedInformerFactory>,
    storage: Arc<StorageBackend>,
    apf_enabled: bool,
) {
    // The namespace informer NamespaceLifecycle / NamespaceAutoProvision take
    // from the factory (`namespace/lifecycle/admission.go:SetExternalKubeInformerFactory`),
    // registered before `Start` as upstream's plugin initializers do.
    factory.informer_for("namespaces", &storage);
    let start_factory = factory.clone();
    spawn_starting_hook_with(
        registry,
        GENERIC_APISERVER_START_INFORMERS_HOOK,
        move || start_factory.start(),
    );
    let check_factory = factory.clone();
    registry.register_boot_check(INFORMER_SYNC_CHECK, move || {
        check_factory.informer_sync_check()
    });
    spawn_starting_hook_with(registry, ADMISSION_INITIALIZER_HOOK, || {});
    if !apf_enabled {
        spawn_starting_hook_with(registry, MAX_IN_FLIGHT_FILTER_HOOK, || {
            crate::apiserver_request_metrics::start_watermark_maintenance();
        });
    }
}

/// `aggregator-reload-proxy-client-cert` (kube-aggregator/pkg/apiserver/
/// apiserver.go:310-313): `go aggregatorProxyCerts.Run(postStartHookContext, 1)`
/// then returns nil, so it finishes at once and is never fatal. Registered
/// only when `--proxy-client-cert-file` and `--proxy-client-key-file` were
/// both given (apiserver.go:297).
pub const AGGREGATOR_RELOAD_PROXY_CLIENT_CERT_HOOK: &str = "aggregator-reload-proxy-client-cert";

/// Register [`AGGREGATOR_RELOAD_PROXY_CLIENT_CERT_HOOK`] on `registry` for
/// `certs`, and add `listener` (upstream: the
/// `APIServiceRegistrationController`) to it. The context never cancels for
/// the process lifetime, so the reload tasks are left running.
pub fn register_aggregator_reload_proxy_client_cert_hook(
    registry: &PostStartHooks,
    certs: Arc<crate::dynamic_certificates::DynamicCertKeyPairContent>,
) {
    spawn_starting_hook_with(
        registry,
        AGGREGATOR_RELOAD_PROXY_CLIENT_CERT_HOOK,
        move || {
            drop(certs.run());
        },
    );
}
