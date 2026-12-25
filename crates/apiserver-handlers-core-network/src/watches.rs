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

/// Watch services in a namespace
pub async fn watch_services(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
) -> Result<Response> {
    let converter = crate::service::default_on_read_watch_converter(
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
    let converter = crate::service::default_on_read_watch_converter(
        state.cluster_ip_allocators.primary_family(),
    );
    watch_cluster_scoped_converted::<kubernetes_rs_common::resources::Service>(
        state, auth_ctx, "services", "", params, converter, None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::Endpoints>(
        state,
        auth_ctx,
        namespace,
        "endpoints",
        "",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            kubernetes_rs_apiserver_registry_core::endpoint::convert_to_internal,
        ),
        None,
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
    watch_namespaced_converted::<kubernetes_rs_common::resources::EndpointSlice>(
        state,
        auth_ctx,
        namespace,
        "endpointslices",
        "discovery.k8s.io",
        params,
        kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
            crate::registry::discovery::endpointslice::convert_to_internal,
        ),
        None,
    )
    .await
}
