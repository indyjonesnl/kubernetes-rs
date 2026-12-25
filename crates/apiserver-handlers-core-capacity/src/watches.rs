//! Watch endpoints of this crate's resources, moved out of `api-server`'s `handlers::watch_resources` (#5497).

use axum::{
    extract::{Path, Query, State},
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::{
    watch_cluster_scoped_converted, watch_namespaced_converted, WatchParams,
};
use kubernetes_rs_common::Result;
use kubernetes_rs_middleware::AuthContext;
use std::sync::Arc;

/// Watch persistentvolumes (cluster-scoped)
pub async fn watch_persistentvolumes(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::PersistentVolume>(
        state,
        auth_ctx,
        "persistentvolumes",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::persistentvolume::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::PersistentVolumeClaim>(
        state,
        auth_ctx,
        namespace,
        "persistentvolumeclaims",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::persistentvolumeclaim::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::ResourceQuota>(
        state,
        auth_ctx,
        namespace,
        "resourcequotas",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::resourcequota::convert_to_internal,
        ),
        None,
    )
    .await
}

/// Watch resourcequotas across all namespaces
pub async fn watch_resourcequotas_all(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::ResourceQuota>(
        state,
        auth_ctx,
        "resourcequotas",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::resourcequota::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::LimitRange>(
        state,
        auth_ctx,
        namespace,
        "limitranges",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::limitrange::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::ReplicationController>(
        state,
        auth_ctx,
        namespace,
        "replicationcontrollers",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::replicationcontroller::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::PodTemplate>(
        state,
        auth_ctx,
        namespace,
        "podtemplates",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::podtemplate::convert_to_internal,
        ),
        None,
    )
    .await
}
