//! Per-resource watch endpoints (`watch_pods`, `watch_services`, ...): thin wrappers over the generic watch core in
//! [`super::watch`]. They live apart from the core so the core does not depend on the resource modules whose
//! feature gates and converters some of them call (#5497).

use super::watch::{
    watch_cluster_scoped, watch_cluster_scoped_converted, watch_namespaced,
    watch_namespaced_converted, WatchParams,
};
use crate::{middleware::AuthContext, state::ApiServerState};
use axum::{
    extract::{Path, Query, State},
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_common::Result;
use std::sync::Arc;

/// Watch pods in a namespace
pub async fn watch_pods(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_namespaced::<kubernetes_rs_common::resources::Pod>(
        state, auth_ctx, namespace, "pods", "", params,
    )
    .await
}

/// Watch services in a namespace
pub async fn watch_services(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    let converter = crate::handlers::service::default_on_read_watch_converter(
        state.cluster_ip_allocators.primary_family(),
    );
    watch_namespaced_converted::<kubernetes_rs_common::resources::Service>(
        state, auth_ctx, namespace, "services", "", params, converter, None,
    )
    .await
}

/// Watch services across all namespaces via the legacy `/watch/` prefix
/// (installer.go registers `<root>/watch/<resource>` for the all-namespaces
/// scope too). Same decorator as `list_all_services?watch=true`.
pub async fn watch_all_services(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    let converter = crate::handlers::service::default_on_read_watch_converter(
        state.cluster_ip_allocators.primary_family(),
    );
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::Service>(
        state, auth_ctx, "services", "", params, converter, None,
    )
    .await
}

/// Watch deployments in a namespace
pub async fn watch_deployments(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_namespaced::<kubernetes_rs_common::resources::Deployment>(
        state,
        auth_ctx,
        namespace,
        "deployments",
        "apps",
        params,
    )
    .await
}

/// Watch configmaps in a namespace
pub async fn watch_configmaps(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_namespaced::<kubernetes_rs_common::resources::ConfigMap>(
        state,
        auth_ctx,
        namespace,
        "configmaps",
        "",
        params,
    )
    .await
}

/// Watch secrets in a namespace
pub async fn watch_secrets(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_namespaced::<kubernetes_rs_common::resources::Secret>(
        state, auth_ctx, namespace, "secrets", "", params,
    )
    .await
}

/// Watch nodes (cluster-scoped)
pub async fn watch_nodes(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::Node>(
        state, auth_ctx, "nodes", "", params,
    )
    .await
}

/// Watch namespaces (cluster-scoped)
pub async fn watch_namespaces(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::Namespace>(
        state,
        auth_ctx,
        "namespaces",
        "",
        params,
    )
    .await
}

/// Watch endpoints in a namespace
pub async fn watch_endpoints(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Endpoints>(
        state,
        auth_ctx,
        namespace,
        "endpoints",
        "",
        params,
    )
    .await
}

/// Watch endpointslices in a namespace
pub async fn watch_endpointslices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::EndpointSlice>(
        state,
        auth_ctx,
        namespace,
        "endpointslices",
        "discovery.k8s.io",
        params,
    )
    .await
}

/// Watch statefulsets in a namespace
pub async fn watch_statefulsets(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::StatefulSet>(
        state,
        auth_ctx,
        namespace,
        "statefulsets",
        "apps",
        params,
    )
    .await
}

/// Watch replicasets in a namespace
pub async fn watch_replicasets(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::ReplicaSet>(
        state,
        auth_ctx,
        namespace,
        "replicasets",
        "apps",
        params,
    )
    .await
}

/// Watch daemonsets in a namespace
pub async fn watch_daemonsets(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::DaemonSet>(
        state,
        auth_ctx,
        namespace,
        "daemonsets",
        "apps",
        params,
    )
    .await
}

/// Watch jobs in a namespace
pub async fn watch_jobs(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Job>(
        state, auth_ctx, namespace, "jobs", "batch", params,
    )
    .await
}

/// Watch cronjobs in a namespace
pub async fn watch_cronjobs(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::CronJob>(
        state, auth_ctx, namespace, "cronjobs", "batch", params,
    )
    .await
}

/// Watch events in a namespace
pub async fn watch_events(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Event>(
        state, auth_ctx, namespace, "events", "", params,
    )
    .await
}

/// Watch serviceaccounts in a namespace
pub async fn watch_serviceaccounts(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::ServiceAccount>(
        state,
        auth_ctx,
        namespace,
        "serviceaccounts",
        "",
        params,
    )
    .await
}

/// Watch persistentvolumes (cluster-scoped)
pub async fn watch_persistentvolumes(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::PersistentVolume>(
        state,
        auth_ctx,
        "persistentvolumes",
        "",
        params,
    )
    .await
}

/// Watch persistentvolumeclaims in a namespace
pub async fn watch_persistentvolumeclaims(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::PersistentVolumeClaim>(
        state,
        auth_ctx,
        namespace,
        "persistentvolumeclaims",
        "",
        params,
    )
    .await
}

/// Watch runtimeclasses (cluster-scoped)
pub async fn watch_runtimeclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::RuntimeClass>(
        state,
        auth_ctx,
        "runtimeclasses",
        "node.k8s.io",
        params,
    )
    .await
}

/// Watch resourcequotas in a namespace
pub async fn watch_resourcequotas(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::ResourceQuota>(
        state,
        auth_ctx,
        namespace,
        "resourcequotas",
        "",
        params,
    )
    .await
}

/// Watch resourcequotas across all namespaces
pub async fn watch_resourcequotas_all(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ResourceQuota>(
        state,
        auth_ctx,
        "resourcequotas",
        "",
        params,
    )
    .await
}

/// Watch servicecidrs (cluster-scoped)
pub async fn watch_servicecidrs(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ServiceCIDR>(
        state,
        auth_ctx,
        "servicecidrs",
        "networking.k8s.io",
        params,
    )
    .await
}

/// Watch ipaddresses (cluster-scoped)
pub async fn watch_ipaddresses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::IPAddress>(
        state,
        auth_ctx,
        "ipaddresses",
        "networking.k8s.io",
        params,
    )
    .await
}

/// Watch customresourcedefinitions (cluster-scoped)
pub async fn watch_crds(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::CustomResourceDefinition>(
        state,
        auth_ctx,
        "customresourcedefinitions",
        "apiextensions.k8s.io",
        params,
    )
    .await
}

/// Watch validatingwebhookconfigurations (cluster-scoped)
pub async fn watch_validatingwebhookconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ValidatingWebhookConfiguration>(
        state,
        auth_ctx,
        "validatingwebhookconfigurations",
        "admissionregistration.k8s.io",
        params,
    )
    .await
}

/// Watch mutatingwebhookconfigurations (cluster-scoped)
pub async fn watch_mutatingwebhookconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::MutatingWebhookConfiguration>(
        state,
        auth_ctx,
        "mutatingwebhookconfigurations",
        "admissionregistration.k8s.io",
        params,
    )
    .await
}

/// Watch validatingadmissionpolicies (cluster-scoped)
pub async fn watch_validatingadmissionpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ValidatingAdmissionPolicy>(
        state,
        auth_ctx,
        "validatingadmissionpolicies",
        "admissionregistration.k8s.io",
        params,
    )
    .await
}

/// Watch validatingadmissionpolicybindings (cluster-scoped)
pub async fn watch_validatingadmissionpolicybindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ValidatingAdmissionPolicyBinding>(
        state,
        auth_ctx,
        "validatingadmissionpolicybindings",
        "admissionregistration.k8s.io",
        params,
    )
    .await
}

/// Watch poddisruptionbudgets in a namespace
pub async fn watch_poddisruptionbudgets(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::PodDisruptionBudget>(
        state,
        auth_ctx,
        namespace,
        "poddisruptionbudgets",
        "policy",
        params,
    )
    .await
}

/// Watch poddisruptionbudgets across all namespaces
pub async fn watch_poddisruptionbudgets_all(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::PodDisruptionBudget>(
        state,
        auth_ctx,
        "poddisruptionbudgets",
        "policy",
        params,
    )
    .await
}

/// Watch limitranges in a namespace
pub async fn watch_limitranges(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::LimitRange>(
        state,
        auth_ctx,
        namespace,
        "limitranges",
        "",
        params,
    )
    .await
}

/// Watch replicationcontrollers in a namespace
pub async fn watch_replicationcontrollers(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::ReplicationController>(
        state,
        auth_ctx,
        namespace,
        "replicationcontrollers",
        "",
        params,
    )
    .await
}

/// Watch priorityclasses (cluster-scoped)
pub async fn watch_priorityclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::PriorityClass>(
        state,
        auth_ctx,
        "priorityclasses",
        "scheduling.k8s.io",
        params,
    )
    .await
}

/// Watch storageclasses (cluster-scoped)
pub async fn watch_storageclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::StorageClass>(
        state,
        auth_ctx,
        "storageclasses",
        "storage.k8s.io",
        params,
    )
    .await
}

/// Watch clusterroles (cluster-scoped)
pub async fn watch_clusterroles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ClusterRole>(
        state,
        auth_ctx,
        "clusterroles",
        "rbac.authorization.k8s.io",
        params,
    )
    .await
}

/// Watch clusterrolebindings (cluster-scoped)
pub async fn watch_clusterrolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::ClusterRoleBinding>(
        state,
        auth_ctx,
        "clusterrolebindings",
        "rbac.authorization.k8s.io",
        params,
    )
    .await
}

/// Watch roles in a namespace
pub async fn watch_roles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Role>(
        state,
        auth_ctx,
        namespace,
        "roles",
        "rbac.authorization.k8s.io",
        params,
    )
    .await
}

/// Watch rolebindings in a namespace
pub async fn watch_rolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::RoleBinding>(
        state,
        auth_ctx,
        namespace,
        "rolebindings",
        "rbac.authorization.k8s.io",
        params,
    )
    .await
}

/// Watch leases in a namespace
pub async fn watch_leases(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Lease>(
        state,
        auth_ctx,
        namespace,
        "leases",
        "coordination.k8s.io",
        params,
    )
    .await
}

/// Watch ingresses in a namespace
pub async fn watch_ingresses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::Ingress>(
        state,
        auth_ctx,
        namespace,
        "ingresses",
        "networking.k8s.io",
        params,
    )
    .await
}

/// Watch networkpolicies in a namespace
pub async fn watch_networkpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::NetworkPolicy>(
        state,
        auth_ctx,
        namespace,
        "networkpolicies",
        "networking.k8s.io",
        params,
    )
    .await
}

/// Watch certificatesigningrequests (cluster-scoped)
pub async fn watch_certificatesigningrequests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::CertificateSigningRequest>(
        state,
        auth_ctx,
        "certificatesigningrequests",
        "certificates.k8s.io",
        params,
    )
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
    watch_cluster_scoped::<kubernetes_rs_common::resources::MutatingAdmissionPolicy>(
        state,
        auth_ctx,
        "mutatingadmissionpolicies",
        "admissionregistration.k8s.io",
        params,
    )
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
    watch_cluster_scoped::<kubernetes_rs_common::resources::MutatingAdmissionPolicyBinding>(
        state,
        auth_ctx,
        "mutatingadmissionpolicybindings",
        "admissionregistration.k8s.io",
        params,
    )
    .await
}

/// Legacy `GET /apis/storagemigration.k8s.io/v1beta1/watch/storageversionmigrations`
/// (the deprecated `/watch/` path prefix upstream still serves for every
/// resource; same stream as `?watch=true` on the list route).
pub async fn watch_storageversionmigrations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::storageversionmigration::gate()?;
    watch_cluster_scoped::<
        kubernetes_rs_common::resources::storageversionmigration::StorageVersionMigration,
    >(
        state,
        auth_ctx,
        "storageversionmigrations",
        "storagemigration.k8s.io",
        params,
    )
    .await
}

/// Watch clustertrustbundles (cluster-scoped, certificates.k8s.io/v1beta1)
pub async fn watch_clustertrustbundles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::clustertrustbundle::gate()?;
    watch_cluster_scoped::<kubernetes_rs_common::resources::ClusterTrustBundle>(
        state,
        auth_ctx,
        "clustertrustbundles",
        "certificates.k8s.io",
        params,
    )
    .await
}

/// Watch podcertificaterequests in a namespace (certificates.k8s.io/v1beta1,
/// 404 unless the PodCertificateRequest gate is on). The deprecated `/watch/`
/// route installer.go registers for the namespaced scope.
pub async fn watch_podcertificaterequests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::podcertificaterequest::gate()?;
    watch_namespaced::<kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest>(
        state,
        auth_ctx,
        namespace,
        "podcertificaterequests",
        "certificates.k8s.io",
        params,
    )
    .await
}

/// Watch podcertificaterequests across all namespaces via the `/watch/`
/// prefix (installer.go registers it for the all-namespaces scope too).
pub async fn watch_all_podcertificaterequests(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::handlers::podcertificaterequest::gate()?;
    watch_cluster_scoped::<
        kubernetes_rs_common::resources::podcertificaterequest::PodCertificateRequest,
    >(
        state,
        auth_ctx,
        "podcertificaterequests",
        "certificates.k8s.io",
        params,
    )
    .await
}

/// Watch flowschemas (cluster-scoped)
pub async fn watch_flowschemas(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::FlowSchema>(
        state,
        auth_ctx,
        "flowschemas",
        "flowcontrol.apiserver.k8s.io",
        params,
    )
    .await
}

/// Watch prioritylevelconfigurations (cluster-scoped)
pub async fn watch_prioritylevelconfigurations(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped::<kubernetes_rs_common::resources::PriorityLevelConfiguration>(
        state,
        auth_ctx,
        "prioritylevelconfigurations",
        "flowcontrol.apiserver.k8s.io",
        params,
    )
    .await
}

/// Watch podtemplates in a namespace
pub async fn watch_podtemplates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::PodTemplate>(
        state,
        auth_ctx,
        namespace,
        "podtemplates",
        "",
        params,
    )
    .await
}

/// Watch controllerrevisions in a namespace
pub async fn watch_controllerrevisions(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_namespaced::<kubernetes_rs_common::resources::ControllerRevision>(
        state,
        auth_ctx,
        namespace,
        "controllerrevisions",
        "apps",
        params,
    )
    .await
}
