//! LimitRange endpoints.
//!
//! Writes go through the
//! generic endpoint handlers and [`kubernetes_rs_apiserver_registry::generic::Store`] with the
//! LimitRange strategies ([`kubernetes_rs_apiserver_registry_core::limitrange`]) — upstream's
//! `pkg/registry/core/limitrange/storage` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. Lists and watches are
//! still served here directly.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry_core::limitrange;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::LimitRange,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The LimitRange `RequestScope`: `v1` `LimitRange` served as
/// `limitranges`, backed by `limitrange.NewREST`'s store.
fn scope(state: &ApiServerState) -> RequestScope<LimitRange> {
    let store = limitrange::new_store(state.storage.clone());
    RequestScope {
        kind: GroupVersionKind {
            group: String::new(),
            version: "v1".to_string(),
            kind: "LimitRange".to_string(),
        },
        resource: GroupVersionResource {
            group: String::new(),
            version: "v1".to_string(),
            resource: "limitranges".to_string(),
        },
        subresource: None,
        store: Box::new(store),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<LimitRange>),
        convert_to_internal: Some(limitrange::convert_to_internal),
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

pub async fn create(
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

pub async fn get(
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

pub async fn update(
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

pub async fn patch(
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

pub async fn delete(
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

pub async fn deletecollection_limitranges(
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

pub async fn list(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced_converted::<
            LimitRange,
        >(
            state,
            auth_ctx,
            namespace,
            "limitranges",
            "",
            watch_params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry_core::limitrange::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    debug!("Listing LimitRanges in namespace: {}", namespace);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "limitranges")
        .with_api_group("")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("limitranges", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut limit_ranges = kubernetes_rs_apiserver_core::list_options::list_items::<LimitRange, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    limit_ranges
        .iter_mut()
        .for_each(limitrange::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut limit_ranges,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new("", "v1", "LimitRange"),
    )?;

    let mut list = List::new("LimitRangeList", "v1", limit_ranges);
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
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}

pub async fn list_all(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            LimitRange,
        >(
            state,
            auth_ctx,
            "limitranges",
            "",
            watch_params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry_core::limitrange::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    debug!("Listing all LimitRanges");

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "limitranges").with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("limitranges", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut limit_ranges = kubernetes_rs_apiserver_core::list_options::list_items::<LimitRange, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    limit_ranges
        .iter_mut()
        .for_each(limitrange::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut limit_ranges,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new("", "v1", "LimitRange"),
    )?;

    let mut list = List::new("LimitRangeList", "v1", limit_ranges);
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
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}
