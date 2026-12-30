//! VolumeAttributesClass endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the VolumeAttributesClass strategy
//! ([`crate::registry::storage::volumeattributesclass`]) — upstream's
//! `pkg/registry/storage/volumeattributesclass/storage` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. Lists and watches are
//! still served here directly.

use crate::registry::storage::volumeattributesclass;
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::Response,
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::csi::VolumeAttributesClass,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The VolumeAttributesClass `RequestScope`: `storage.k8s.io/v1` `VolumeAttributesClass` served as
/// `volumeattributesclasses`, backed by `volumeattributesclass.NewREST`.
fn scope(state: &ApiServerState) -> RequestScope<VolumeAttributesClass> {
    RequestScope {
        kind: GroupVersionKind {
            group: "storage.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "VolumeAttributesClass".to_string(),
        },
        resource: GroupVersionResource {
            group: "storage.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "volumeattributesclasses".to_string(),
        },
        subresource: None,
        store: Box::new(volumeattributesclass::new_store(state.storage.clone())),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<VolumeAttributesClass>),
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

pub async fn create_volumeattributesclass(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(&state, &scope(&state), &auth_ctx.user, None, &params, &body).await
}

pub async fn get_volumeattributesclass(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(&state, &scope(&state), &auth_ctx.user, None, &name, &params).await
}

pub async fn update_volumeattributesclass(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_volumeattributesclass(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_volumeattributesclass(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_volumeattributesclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(&state, &scope(&state), &auth_ctx.user, None, &params, &body).await
}

pub async fn list_volumeattributesclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    debug!("Listing all VolumeAttributesClasses");

    // Honor `?watch=true` on the collection endpoint (informer/Lens path).
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<
            VolumeAttributesClass,
        >(
            state,
            auth_ctx,
            "volumeattributesclasses",
            "storage.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
        )
        .await;
    }

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "volumeattributesclasses")
        .with_api_group("storage.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("volumeattributesclasses", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut vacs =
        kubernetes_rs_apiserver_core::list_options::list_items::<VolumeAttributesClass, _>(
            &*state.storage,
            &prefix,
            &params,
        )
        .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut vacs,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "storage.k8s.io",
            "v1",
            "VolumeAttributesClass",
        ),
    )?;

    let mut list = List::new("VolumeAttributesClassList", "storage.k8s.io/v1", vacs);
    kubernetes_rs_apiserver_core::list_options::paginate_list(&mut list.items, &params)?
        .apply(&mut list.metadata);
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
