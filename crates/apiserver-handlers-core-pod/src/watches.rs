//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Path, Query, State},
    response::IntoResponse,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{
    watch_cluster_scoped, watch_namespaced, WatchParams,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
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
