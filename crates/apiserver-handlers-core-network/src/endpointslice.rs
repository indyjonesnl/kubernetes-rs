//! EndpointSlice endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the EndpointSlice strategy
//! ([`crate::registry::discovery::endpointslice`]) — upstream's
//! `pkg/registry/discovery/endpointslice/storage` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. Lists and watches are
//! still served here directly.

use crate::registry::discovery::endpointslice;
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_handlers_core::watch::WatchParams;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::EndpointSlice,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The EndpointSlice `RequestScope`: `discovery.k8s.io/v1` `EndpointSlice`
/// served as `endpointslices`, backed by `endpointslice.NewREST`.
fn scope(state: &ApiServerState) -> RequestScope<EndpointSlice> {
    RequestScope {
        kind: GroupVersionKind {
            group: "discovery.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "EndpointSlice".to_string(),
        },
        resource: GroupVersionResource {
            group: "discovery.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "endpointslices".to_string(),
        },
        subresource: None,
        store: Box::new(endpointslice::new_store(state.storage.clone())),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<EndpointSlice>),
        convert_to_internal: Some(endpointslice::convert_to_internal),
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

pub async fn create_endpointslice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn get_endpointslice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

pub async fn update_endpointslice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_endpointslice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_endpointslice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_endpointslices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

/// List endpointslices in namespace
pub async fn list_endpointslices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<WatchParams>,
    Query(list_options): Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    debug!("Listing endpointslices in namespace: {}", namespace);

    // Check if this is a watch request
    if params.watch.unwrap_or(false) {
        return crate::watches::watch_endpointslices(
            State(state),
            Extension(auth_ctx),
            Path(namespace),
            Query(params),
        )
        .await;
    }

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "endpointslices")
        .with_namespace(&namespace)
        .with_api_group("discovery.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("endpointslices", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &list_options)
        .await?;

    let mut endpointslices = kubernetes_rs_apiserver_core::list_options::list_items::<
        EndpointSlice,
        _,
    >(&*state.storage, &prefix, &list_options)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    endpointslices
        .iter_mut()
        .for_each(endpointslice::convert_to_internal);

    // Apply field and label selector filtering
    let mut params_map = HashMap::new();
    if let Some(fs) = params.field_selector {
        params_map.insert("fieldSelector".to_string(), fs);
    }
    if let Some(ls) = params.label_selector {
        params_map.insert("labelSelector".to_string(), ls);
    }
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut endpointslices,
        &params_map,
        kubernetes_rs_common::field_label::ResourceType::new(
            "discovery.k8s.io",
            "v1",
            "EndpointSlice",
        ),
    )?;

    let mut list = List::new("EndpointSliceList", "discovery.k8s.io/v1", endpointslices);
    kubernetes_rs_apiserver_core::list_options::paginate_list(&mut list.items, &list_options)?
        .apply(&mut list.metadata);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_options::list_resource_version(
            &state.storage,
            &list_options,
            &list.items,
        )
        .await,
    );
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}

/// List all endpointslices across all namespaces
pub async fn list_all_endpointslices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<WatchParams>,
    Query(list_options): Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    debug!("Listing all endpointslices");

    // Check if this is a watch request
    if params.watch.unwrap_or(false) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            EndpointSlice,
        >(
            state,
            auth_ctx,
            "endpointslices",
            "discovery.k8s.io",
            params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                crate::registry::discovery::endpointslice::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    // Check authorization (cluster-wide list)
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "endpointslices")
        .with_api_group("discovery.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("endpointslices", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &list_options)
        .await?;

    let mut endpointslices = kubernetes_rs_apiserver_core::list_options::list_items::<
        EndpointSlice,
        _,
    >(&*state.storage, &prefix, &list_options)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    endpointslices
        .iter_mut()
        .for_each(endpointslice::convert_to_internal);

    // Apply field and label selector filtering
    let mut params_map = HashMap::new();
    if let Some(fs) = params.field_selector {
        params_map.insert("fieldSelector".to_string(), fs);
    }
    if let Some(ls) = params.label_selector {
        params_map.insert("labelSelector".to_string(), ls);
    }
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut endpointslices,
        &params_map,
        kubernetes_rs_common::field_label::ResourceType::new(
            "discovery.k8s.io",
            "v1",
            "EndpointSlice",
        ),
    )?;

    let mut list = List::new("EndpointSliceList", "discovery.k8s.io/v1", endpointslices);
    kubernetes_rs_apiserver_core::list_options::paginate_list(&mut list.items, &list_options)?
        .apply(&mut list.metadata);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_options::list_resource_version(
            &state.storage,
            &list_options,
            &list.items,
        )
        .await,
    );
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}
