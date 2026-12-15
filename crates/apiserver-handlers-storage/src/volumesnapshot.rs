//! VolumeSnapshot endpoints.
//!
//! Writes, and the `/status` subresource, go through the generic endpoint
//! handlers and [`kubernetes_rs_apiserver_registry::generic::Store`] with the strategies of
//! [`kubernetes_rs_apiserver_registry::snapshot::volumesnapshot`] — the apiextensions-apiserver's
//! custom-resource strategy wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. Lists and watches are
//! still served here directly.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::snapshot::volumesnapshot;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::VolumeSnapshot,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The VolumeSnapshot `RequestScope`: `snapshot.storage.k8s.io/v1`
/// `VolumeSnapshot` served as `volumesnapshots` (or its `/status`).
fn scope(
    state: &ApiServerState,
    subresource: Option<&'static str>,
) -> RequestScope<VolumeSnapshot> {
    let (store, status_store) = volumesnapshot::new_stores(state.storage.clone());
    RequestScope {
        kind: GroupVersionKind {
            group: "snapshot.storage.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "VolumeSnapshot".to_string(),
        },
        resource: GroupVersionResource {
            group: "snapshot.storage.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "volumesnapshots".to_string(),
        },
        subresource,
        store: Box::new(if subresource.is_some() {
            status_store
        } else {
            store
        }),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<VolumeSnapshot>),
        convert_to_internal: None,
        patch_conversion: None,
        forbid_create: false,
    }
}

/// The patch type of a PATCH. The content-type middleware moves a JSON patch
/// type to `x-original-content-type` so the body extracts as JSON.
fn patch_content_type(headers: &HeaderMap) -> &str {
    headers
        .get("x-original-content-type")
        .or_else(|| headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

pub async fn create_volumesnapshot(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn get_volumesnapshot(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

pub async fn update_volumesnapshot(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_volumesnapshot(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_volumesnapshot(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_volumesnapshots(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

/// GET `/status`: the status subresource's Get is the store's Get.
pub async fn get_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

/// PUT `/status`.
pub async fn update_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

/// PATCH `/status`.
pub async fn patch_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn list_volumesnapshots(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced::<VolumeSnapshot>(
            state,
            auth_ctx,
            namespace,
            "volumesnapshots",
            "snapshot.storage.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
        )
        .await;
    }

    debug!("Listing VolumeSnapshots in namespace: {}", namespace);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "volumesnapshots")
        .with_api_group("snapshot.storage.k8s.io")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("volumesnapshots", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut vss = kubernetes_rs_apiserver_core::list_options::list_items::<VolumeSnapshot, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut vss,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "snapshot.storage.k8s.io",
            "v1",
            "VolumeSnapshot",
        ),
    )?;

    let mut list = List::new("VolumeSnapshotList", "snapshot.storage.k8s.io/v1", vss);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_options::list_resource_version(
            &state.storage,
            &params,
            &list.items,
        )
        .await,
    );
    Ok(axum::response::IntoResponse::into_response(
        kubernetes_rs_apiserver_core::audit::json_response(list),
    ))
}

pub async fn list_all_volumesnapshots(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<VolumeSnapshot>(
            state,
            auth_ctx,
            "volumesnapshots",
            "snapshot.storage.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
        )
        .await;
    }

    debug!("Listing all VolumeSnapshots");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "volumesnapshots")
        .with_api_group("snapshot.storage.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("volumesnapshots", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut vss = kubernetes_rs_apiserver_core::list_options::list_items::<VolumeSnapshot, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut vss,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "snapshot.storage.k8s.io",
            "v1",
            "VolumeSnapshot",
        ),
    )?;

    let mut list = List::new("VolumeSnapshotList", "snapshot.storage.k8s.io/v1", vss);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_options::list_resource_version(
            &state.storage,
            &params,
            &list.items,
        )
        .await,
    );
    Ok(axum::response::IntoResponse::into_response(
        kubernetes_rs_apiserver_core::audit::json_response(list),
    ))
}
