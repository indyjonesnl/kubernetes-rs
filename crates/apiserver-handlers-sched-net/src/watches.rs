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

use crate::versioned::ServedVersion;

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

/// Watch servicecidrs (cluster-scoped)
pub async fn watch_servicecidrs<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::versioned::watch_cluster_scoped::<V, kubernetes_rs_common::resources::ServiceCIDR>(
        state,
        auth_ctx,
        "servicecidrs",
        "ServiceCIDR",
        params,
    )
    .await
}

/// Watch ipaddresses (cluster-scoped)
pub async fn watch_ipaddresses<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    crate::versioned::watch_cluster_scoped::<V, kubernetes_rs_common::resources::IPAddress>(
        state,
        auth_ctx,
        "ipaddresses",
        "IPAddress",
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
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::PriorityClass>(
        state,
        auth_ctx,
        "priorityclasses",
        "scheduling.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::scheduling::priorityclass::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::NetworkPolicy>(
        state,
        auth_ctx,
        namespace,
        "networkpolicies",
        "networking.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::networking::networkpolicy::convert_to_internal,
        ),
        None,
    )
    .await
}
