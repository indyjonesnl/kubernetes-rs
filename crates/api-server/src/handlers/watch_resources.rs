//! Per-resource watch endpoints (`watch_pods`, `watch_services`, ...): thin wrappers over the generic watch core in
//! [`super::watch`]. They live apart from the core so the core does not depend on the resource modules whose
//! feature gates and converters some of them call (#5497).

use super::watch::{watch_cluster_scoped_converted, WatchParams};
use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Query, State},
    response::Response,
    Extension,
};
use kubernetes_rs_common::Result;
use std::sync::Arc;

pub use kubernetes_rs_apiserver_handlers_workloads::watches::{
    watch_controllerrevisions, watch_cronjobs, watch_daemonsets, watch_deployments, watch_jobs,
    watch_poddisruptionbudgets, watch_poddisruptionbudgets_all, watch_replicasets,
    watch_statefulsets,
};

pub use kubernetes_rs_apiserver_handlers_core_pod::watches::{watch_nodes, watch_pods};

pub use kubernetes_rs_apiserver_handlers_core_misc::watches::{
    watch_all_services, watch_configmaps, watch_endpoints, watch_endpointslices, watch_events,
    watch_limitranges, watch_namespaces, watch_persistentvolumeclaims, watch_persistentvolumes,
    watch_podtemplates, watch_replicationcontrollers, watch_resourcequotas,
    watch_resourcequotas_all, watch_secrets, watch_serviceaccounts, watch_services,
};

pub use kubernetes_rs_apiserver_handlers_storage::watches::{
    watch_storageclasses, watch_storageversionmigrations,
};

pub use kubernetes_rs_apiserver_handlers_auth::watches::{
    watch_all_podcertificaterequests, watch_certificatesigningrequests, watch_clusterrolebindings,
    watch_clusterroles, watch_clustertrustbundles, watch_podcertificaterequests,
    watch_rolebindings, watch_roles,
};

pub use kubernetes_rs_apiserver_handlers_sched_net::watches::{
    watch_ingresses, watch_ipaddresses, watch_leases, watch_networkpolicies, watch_priorityclasses,
    watch_runtimeclasses, watch_servicecidrs,
};

pub use kubernetes_rs_apiserver_handlers_apiextensions::watches::watch_crds;

/// Watch validatingwebhookconfigurations (cluster-scoped)
pub async fn watch_validatingwebhookconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::ValidatingWebhookConfiguration>(
        state,
        auth_ctx,
        "validatingwebhookconfigurations",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::webhookconfiguration::validating::convert_to_internal,
), None)
    .await
}

/// Watch mutatingwebhookconfigurations (cluster-scoped)
pub async fn watch_mutatingwebhookconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::MutatingWebhookConfiguration>(
        state,
        auth_ctx,
        "mutatingwebhookconfigurations",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::webhookconfiguration::mutating::convert_to_internal,
), None)
    .await
}

/// Watch validatingadmissionpolicies (cluster-scoped)
pub async fn watch_validatingadmissionpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::ValidatingAdmissionPolicy>(
        state,
        auth_ctx,
        "validatingadmissionpolicies",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::validatingadmissionpolicy::convert_to_internal,
), None)
    .await
}

/// Watch validatingadmissionpolicybindings (cluster-scoped)
pub async fn watch_validatingadmissionpolicybindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::ValidatingAdmissionPolicyBinding>(
        state,
        auth_ctx,
        "validatingadmissionpolicybindings",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::validatingadmissionpolicybinding::convert_to_internal,
), None)
    .await
}

/// Watch mutatingadmissionpolicies (cluster-scoped,
/// admissionregistration.k8s.io/v1beta1, 404 unless the gate is on)
pub async fn watch_mutatingadmissionpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::mutating_admission_policy::gate()?;
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::MutatingAdmissionPolicy>(
        state,
        auth_ctx,
        "mutatingadmissionpolicies",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::mutatingadmissionpolicy::convert_to_internal,
), None)
    .await
}

/// Watch mutatingadmissionpolicybindings (cluster-scoped,
/// admissionregistration.k8s.io/v1beta1, 404 unless the gate is on)
pub async fn watch_mutatingadmissionpolicybindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::mutating_admission_policy::gate()?;
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::MutatingAdmissionPolicyBinding>(
        state,
        auth_ctx,
        "mutatingadmissionpolicybindings",
        "admissionregistration.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_handlers_admissionregistration::registry::admissionregistration::mutatingadmissionpolicybinding::convert_to_internal,
), None)
    .await
}

/// Watch flowschemas (cluster-scoped)
pub async fn watch_flowschemas(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::FlowSchema>(
        state,
        auth_ctx,
        "flowschemas",
        "flowcontrol.apiserver.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::flowcontrol::flowschema::convert_to_internal,
        ),
        None,
    )
    .await
}

/// Watch prioritylevelconfigurations (cluster-scoped)
pub async fn watch_prioritylevelconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::PriorityLevelConfiguration>(
        state,
        auth_ctx,
        "prioritylevelconfigurations",
        "flowcontrol.apiserver.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_registry::flowcontrol::prioritylevelconfiguration::convert_to_internal,
), None)
    .await
}
