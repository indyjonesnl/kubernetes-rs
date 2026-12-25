//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Path, Query, State},
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{
    watch_cluster_scoped, watch_cluster_scoped_converted, watch_namespaced,
    watch_namespaced_converted, WatchParams,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;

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
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::ClusterRoleBinding>(
        state,
        auth_ctx,
        "clusterrolebindings",
        "rbac.authorization.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::rbac::clusterrolebinding::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::RoleBinding>(
        state,
        auth_ctx,
        namespace,
        "rolebindings",
        "rbac.authorization.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::rbac::rolebinding::convert_to_internal,
        ),
        None,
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

/// Watch clustertrustbundles (cluster-scoped, certificates.k8s.io/v1beta1)
pub async fn watch_clustertrustbundles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::clustertrustbundle::gate()?;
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
    crate::podcertificaterequest::gate()?;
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
    crate::podcertificaterequest::gate()?;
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
