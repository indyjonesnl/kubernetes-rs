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

/// Watch deployments in a namespace
pub async fn watch_deployments(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<impl IntoResponse> {
    watch_namespaced_converted::<kubernetes_rs_common::resources::Deployment>(
        state,
        auth_ctx,
        namespace,
        "deployments",
        "apps",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::apps::deployment::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::StatefulSet>(
        state,
        auth_ctx,
        namespace,
        "statefulsets",
        "apps",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::apps::statefulset::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::ReplicaSet>(
        state,
        auth_ctx,
        namespace,
        "replicasets",
        "apps",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::apps::replicaset::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::DaemonSet>(
        state,
        auth_ctx,
        namespace,
        "daemonsets",
        "apps",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::apps::daemonset::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::Job>(
        state,
        auth_ctx,
        namespace,
        "jobs",
        "batch",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::batch::job::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::CronJob>(
        state,
        auth_ctx,
        namespace,
        "cronjobs",
        "batch",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::batch::cronjob::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::PodDisruptionBudget>(
        state,
        auth_ctx,
        namespace,
        "poddisruptionbudgets",
        "policy",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::policy::poddisruptionbudget::convert_to_internal,
        ),
        None,
    )
    .await
}

/// Watch poddisruptionbudgets across all namespaces
pub async fn watch_poddisruptionbudgets_all(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::PodDisruptionBudget>(
        state,
        auth_ctx,
        "poddisruptionbudgets",
        "policy",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry::policy::poddisruptionbudget::convert_to_internal,
        ),
        None,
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
