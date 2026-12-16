//! Route table for the core-misc handlers: every `.route(...)` the router used to register for them (#5497).
//! `api-server` merges it into the protected router, so the auth layers still apply to every route.

use axum::{
    routing::{get, put},
    Router,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use std::sync::Arc;

/// The core-misc group's routes, not yet layered with auth or state.
pub fn routes() -> Router<Arc<ApiServerState>> {
    Router::new()
        // Core v1 API
        .route(
            "/api/v1/namespaces",
            get(crate::namespace::list).post(crate::namespace::create),
        )
        .route(
            "/api/v1/namespaces/:name",
            get(crate::namespace::get)
                .put(crate::namespace::update)
                .patch(crate::namespace::patch)
                .delete(crate::namespace::delete_ns),
        )
        .route(
            "/api/v1/namespaces/:name/status",
            get(crate::namespace::get_status)
                .put(crate::namespace::update_status)
                .patch(crate::namespace::patch_status),
        )
        .route(
            "/api/v1/namespaces/:name/finalize",
            put(crate::namespace::finalize),
        )
        // Watch namespaces (cluster-scoped)
        .route(
            "/api/v1/watch/namespaces",
            get(crate::watches::watch_namespaces),
        )
        // ComponentStatus (cluster-scoped, deprecated but still used)
        .route(
            "/api/v1/componentstatuses",
            get(crate::componentstatus::list),
        )
        .route(
            "/api/v1/componentstatuses/:name",
            get(crate::componentstatus::get),
        )
        // Services
        .route(
            "/api/v1/namespaces/:namespace/services",
            get(crate::service::list)
                .post(crate::service::create)
                .delete(crate::service::deletecollection_services),
        )
        .route(
            "/api/v1/namespaces/:namespace/services/:name",
            get(crate::service::get)
                .put(crate::service::update)
                .patch(crate::service::patch)
                .delete(crate::service::delete_service),
        )
        .route(
            "/api/v1/namespaces/:namespace/services/:name/status",
            get(crate::service::get_status)
                .put(crate::service::update_status)
                .patch(crate::service::patch_status),
        )
        // Watch services in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/services",
            get(crate::watches::watch_services),
        )
        // Watch services (all namespaces, legacy /watch/ prefix)
        .route(
            "/api/v1/watch/services",
            get(crate::watches::watch_all_services),
        )
        // Services (all namespaces)
        .route("/api/v1/services", get(crate::service::list_all_services))
        // Endpoints
        .route(
            "/api/v1/namespaces/:namespace/endpoints",
            get(crate::endpoints::list_endpoints)
                .post(crate::endpoints::create_endpoints)
                .delete(crate::endpoints::deletecollection_endpoints),
        )
        .route(
            "/api/v1/namespaces/:namespace/endpoints/:name",
            get(crate::endpoints::get_endpoints)
                .put(crate::endpoints::update_endpoints)
                .patch(crate::endpoints::patch_endpoints)
                .delete(crate::endpoints::delete_endpoints),
        )
        .route(
            "/api/v1/endpoints",
            get(crate::endpoints::list_all_endpoints),
        )
        // Watch endpoints in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/endpoints",
            get(crate::watches::watch_endpoints),
        )
        // ConfigMaps
        .route(
            "/api/v1/namespaces/:namespace/configmaps",
            get(crate::configmap::list)
                .post(crate::configmap::create)
                .delete(crate::configmap::deletecollection_configmaps),
        )
        .route(
            "/api/v1/namespaces/:namespace/configmaps/:name",
            get(crate::configmap::get)
                .put(crate::configmap::update)
                .patch(crate::configmap::patch)
                .delete(crate::configmap::delete_configmap),
        )
        // ConfigMaps (all namespaces)
        .route(
            "/api/v1/configmaps",
            get(crate::configmap::list_all_configmaps),
        )
        // Watch configmaps in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/configmaps",
            get(crate::watches::watch_configmaps),
        )
        // Secrets
        .route(
            "/api/v1/namespaces/:namespace/secrets",
            get(crate::secret::list)
                .post(crate::secret::create)
                .delete(crate::secret::deletecollection_secrets),
        )
        .route(
            "/api/v1/namespaces/:namespace/secrets/:name",
            get(crate::secret::get)
                .put(crate::secret::update)
                .patch(crate::secret::patch)
                .delete(crate::secret::delete_secret),
        )
        // Secrets (all namespaces)
        .route("/api/v1/secrets", get(crate::secret::list_all_secrets))
        // Watch secrets in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/secrets",
            get(crate::watches::watch_secrets),
        )
        // ServiceAccounts
        .route(
            "/api/v1/namespaces/:namespace/serviceaccounts",
            get(crate::service_account::list)
                .post(crate::service_account::create)
                .delete(crate::service_account::deletecollection_serviceaccounts),
        )
        .route(
            "/api/v1/namespaces/:namespace/serviceaccounts/:name",
            get(crate::service_account::get)
                .put(crate::service_account::update)
                .patch(crate::service_account::patch)
                .delete(crate::service_account::delete_service_account),
        )
        // ServiceAccounts (all namespaces)
        .route(
            "/api/v1/serviceaccounts",
            get(crate::service_account::list_all_serviceaccounts),
        )
        // Watch serviceaccounts in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/serviceaccounts",
            get(crate::watches::watch_serviceaccounts),
        )
        // Storage v1 API - PersistentVolumes (cluster-scoped)
        .route(
            "/api/v1/persistentvolumes",
            get(crate::persistentvolume::list_pvs)
                .post(crate::persistentvolume::create_pv)
                .delete(crate::persistentvolume::deletecollection_persistentvolumes),
        )
        .route(
            "/api/v1/persistentvolumes/:name",
            get(crate::persistentvolume::get_pv)
                .put(crate::persistentvolume::update_pv)
                .patch(crate::persistentvolume::patch_pv)
                .delete(crate::persistentvolume::delete_pv),
        )
        .route(
            "/api/v1/persistentvolumes/:name/status",
            get(crate::persistentvolume::get_status)
                .put(crate::persistentvolume::update_status)
                .patch(crate::persistentvolume::patch_status),
        )
        // Watch persistentvolumes (cluster-scoped)
        .route(
            "/api/v1/watch/persistentvolumes",
            get(crate::watches::watch_persistentvolumes),
        )
        // PersistentVolumeClaims (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/persistentvolumeclaims",
            get(crate::persistentvolumeclaim::list_pvcs)
                .post(crate::persistentvolumeclaim::create_pvc)
                .delete(crate::persistentvolumeclaim::deletecollection_persistentvolumeclaims),
        )
        .route(
            "/api/v1/namespaces/:namespace/persistentvolumeclaims/:name",
            get(crate::persistentvolumeclaim::get_pvc)
                .put(crate::persistentvolumeclaim::update_pvc)
                .patch(crate::persistentvolumeclaim::patch_pvc)
                .delete(crate::persistentvolumeclaim::delete_pvc),
        )
        .route(
            "/api/v1/namespaces/:namespace/persistentvolumeclaims/:name/status",
            get(crate::persistentvolumeclaim::get_status)
                .put(crate::persistentvolumeclaim::update_status)
                .patch(crate::persistentvolumeclaim::patch_status),
        )
        // PersistentVolumeClaims (all namespaces)
        .route(
            "/api/v1/persistentvolumeclaims",
            get(crate::persistentvolumeclaim::list_all_pvcs),
        )
        // Watch persistentvolumeclaims in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/persistentvolumeclaims",
            get(crate::watches::watch_persistentvolumeclaims),
        )
        // Events (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/events",
            get(crate::event::list)
                .post(crate::event::create)
                .delete(crate::event::deletecollection_events),
        )
        .route(
            "/api/v1/namespaces/:namespace/events/:name",
            get(crate::event::get)
                .put(crate::event::update)
                .patch(crate::event::patch)
                .delete(crate::event::delete),
        )
        // Events (all namespaces)
        .route("/api/v1/events", get(crate::event::list_all))
        // Watch events in a namespace
        .route(
            "/api/v1/watch/namespaces/:namespace/events",
            get(crate::watches::watch_events),
        )
        // Events via events.k8s.io/v1 API group (separate handlers for correct apiVersion)
        .route(
            "/apis/events.k8s.io/v1/namespaces/:namespace/events",
            get(crate::event::list_events_v1)
                .post(crate::event::create)
                .delete(crate::event::deletecollection_events),
        )
        .route(
            "/apis/events.k8s.io/v1/namespaces/:namespace/events/:name",
            get(crate::event::get)
                .put(crate::event::update)
                .patch(crate::event::patch)
                .delete(crate::event::delete),
        )
        .route(
            "/apis/events.k8s.io/v1/events",
            get(crate::event::list_all_events_v1),
        )
        // ResourceQuotas (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/resourcequotas",
            get(crate::resourcequota::list)
                .post(crate::resourcequota::create)
                .delete(crate::resourcequota::deletecollection_resourcequotas),
        )
        .route(
            "/api/v1/namespaces/:namespace/resourcequotas/:name",
            get(crate::resourcequota::get)
                .put(crate::resourcequota::update)
                .patch(crate::resourcequota::patch)
                .delete(crate::resourcequota::delete),
        )
        .route(
            "/api/v1/namespaces/:namespace/resourcequotas/:name/status",
            get(crate::resourcequota::get_status)
                .put(crate::resourcequota::update_status)
                .patch(crate::resourcequota::patch_status),
        )
        .route(
            "/api/v1/watch/namespaces/:namespace/resourcequotas",
            get(crate::watches::watch_resourcequotas),
        )
        // ResourceQuotas (all namespaces)
        .route(
            "/api/v1/resourcequotas",
            get(crate::resourcequota::list_all),
        )
        .route(
            "/api/v1/watch/resourcequotas",
            get(crate::watches::watch_resourcequotas_all),
        )
        // LimitRanges (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/limitranges",
            get(crate::limitrange::list)
                .post(crate::limitrange::create)
                .delete(crate::limitrange::deletecollection_limitranges),
        )
        .route(
            "/api/v1/namespaces/:namespace/limitranges/:name",
            get(crate::limitrange::get)
                .put(crate::limitrange::update)
                .patch(crate::limitrange::patch)
                .delete(crate::limitrange::delete),
        )
        // LimitRanges (all namespaces)
        .route("/api/v1/limitranges", get(crate::limitrange::list_all))
        // Discovery API - EndpointSlices (namespace-scoped)
        .route(
            "/apis/discovery.k8s.io/v1/namespaces/:namespace/endpointslices",
            get(crate::endpointslice::list_endpointslices)
                .post(crate::endpointslice::create_endpointslice)
                .delete(crate::endpointslice::deletecollection_endpointslices),
        )
        .route(
            "/apis/discovery.k8s.io/v1/namespaces/:namespace/endpointslices/:name",
            get(crate::endpointslice::get_endpointslice)
                .put(crate::endpointslice::update_endpointslice)
                .patch(crate::endpointslice::patch_endpointslice)
                .delete(crate::endpointslice::delete_endpointslice),
        )
        // EndpointSlices (all namespaces)
        .route(
            "/apis/discovery.k8s.io/v1/endpointslices",
            get(crate::endpointslice::list_all_endpointslices),
        )
        // Watch endpointslices in a namespace
        .route(
            "/apis/discovery.k8s.io/v1/watch/namespaces/:namespace/endpointslices",
            get(crate::watches::watch_endpointslices),
        )
        // Core v1 API - PodTemplates (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/podtemplates",
            get(crate::podtemplate::list_podtemplates)
                .post(crate::podtemplate::create_podtemplate)
                .delete(crate::podtemplate::deletecollection_podtemplates),
        )
        .route(
            "/api/v1/namespaces/:namespace/podtemplates/:name",
            get(crate::podtemplate::get_podtemplate)
                .put(crate::podtemplate::update_podtemplate)
                .patch(crate::podtemplate::patch_podtemplate)
                .delete(crate::podtemplate::delete_podtemplate),
        )
        // PodTemplates (all namespaces)
        .route(
            "/api/v1/podtemplates",
            get(crate::podtemplate::list_all_podtemplates),
        )
        // Core v1 API - ReplicationControllers (namespace-scoped)
        .route(
            "/api/v1/namespaces/:namespace/replicationcontrollers",
            get(crate::replicationcontroller::list_replicationcontrollers)
                .post(crate::replicationcontroller::create_replicationcontroller)
                .delete(crate::replicationcontroller::deletecollection_replicationcontrollers),
        )
        .route(
            "/api/v1/namespaces/:namespace/replicationcontrollers/:name",
            get(crate::replicationcontroller::get_replicationcontroller)
                .put(crate::replicationcontroller::update_replicationcontroller)
                .patch(crate::replicationcontroller::patch_replicationcontroller)
                .delete(crate::replicationcontroller::delete_replicationcontroller),
        )
        .route(
            "/api/v1/namespaces/:namespace/replicationcontrollers/:name/status",
            get(crate::replicationcontroller::get_status)
                .put(crate::replicationcontroller::update_status)
                .patch(crate::replicationcontroller::patch_status),
        )
        .route(
            "/api/v1/namespaces/:namespace/replicationcontrollers/:name/scale",
            get(crate::replicationcontroller::get_scale)
                .put(crate::replicationcontroller::update_scale)
                .patch(crate::replicationcontroller::patch_scale),
        )
        // ReplicationControllers (all namespaces)
        .route(
            "/api/v1/replicationcontrollers",
            get(crate::replicationcontroller::list_all_replicationcontrollers),
        )
        .route(
            "/api/v1/watch/namespaces/:namespace/limitranges",
            get(crate::watches::watch_limitranges),
        )
        .route(
            "/api/v1/watch/namespaces/:namespace/replicationcontrollers",
            get(crate::watches::watch_replicationcontrollers),
        )
        .route(
            "/api/v1/watch/namespaces/:namespace/podtemplates",
            get(crate::watches::watch_podtemplates),
        )
}
