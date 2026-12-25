//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Path, Query, State},
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{
    watch_cluster_scoped_converted, watch_namespaced, watch_namespaced_converted, WatchParams,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;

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
    watch_namespaced_converted::<kubernetes_rs_common::resources::Secret>(
        state,
        auth_ctx,
        namespace,
        "secrets",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::secret::convert_to_internal,
        ),
        None,
    )
    .await
}

/// Watch namespaces (cluster-scoped)
pub async fn watch_namespaces(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::Namespace>(
        state,
        auth_ctx,
        "namespaces",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::namespace::convert_to_internal,
        ),
        None,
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
