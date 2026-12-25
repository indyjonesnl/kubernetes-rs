//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Query, State},
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{watch_cluster_scoped_converted, WatchParams};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;

/// Watch customresourcedefinitions (cluster-scoped)
pub async fn watch_crds(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::CustomResourceDefinition>(
        state,
        auth_ctx,
        "customresourcedefinitions",
        "apiextensions.k8s.io",
        params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
kubernetes_rs_apiserver_registry_apiextensions::customresourcedefinition::convert_to_internal,
), None)
    .await
}
