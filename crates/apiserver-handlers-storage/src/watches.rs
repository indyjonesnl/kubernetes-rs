//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Query, State},
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{
    watch_cluster_scoped, watch_cluster_scoped_converted, WatchParams,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;

/// Watch storageclasses (cluster-scoped)
pub async fn watch_storageclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::StorageClass>(
        state,
        auth_ctx,
        "storageclasses",
        "storage.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::storage::storageclass::convert_to_internal,
        ),
        None,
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
    crate::storageversionmigration::gate()?;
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
