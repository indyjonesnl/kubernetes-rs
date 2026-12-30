//! APIService endpoints (`apiregistration.k8s.io/v1`).
//!
//! Writes, and the `/status` subresource, go through the generic endpoint
//! handlers and [`kubernetes_rs_apiserver_registry::generic::Store`] with the APIService
//! strategies ([`crate::registry::apiregistration::apiservice`]) -- the
//! kube-aggregator's `pkg/registry/apiservice` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. Lists and watches are
//! still served here directly. The proxy half of the aggregator lives in
//! [`kubernetes_rs_apiserver_core::aggregator`].

use crate::registry::apiregistration::apiservice;
use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::APIService,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;

/// The APIService `RequestScope`: `apiregistration.k8s.io/v1` `APIService`
/// served as `apiservices` (or its `/status`), backed by `etcd.NewREST` and
/// `NewStatusREST`.
fn scope(state: &ApiServerState, subresource: Option<&'static str>) -> RequestScope<APIService> {
    let store: Box<dyn kubernetes_rs_apiserver_registry::rest::RestStorage<APIService>> =
        match subresource {
            Some(_) => Box::new(apiservice::new_status_store(state.storage.clone())),
            None => Box::new(apiservice::new_store(state.storage.clone())),
        };
    RequestScope {
        kind: GroupVersionKind {
            group: "apiregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "APIService".to_string(),
        },
        resource: GroupVersionResource {
            group: "apiregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "apiservices".to_string(),
        },
        subresource,
        store,
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<APIService>),
        convert_to_internal: Some(apiservice::convert_to_internal),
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

pub async fn create_apiservice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

pub async fn get_apiservice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await
}

pub async fn update_apiservice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_apiservice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_apiservice(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_apiservices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

/// GET `/status`: `StatusREST.Get` is the store's `Get` (etcd.go:149-152).
pub async fn get_apiservice_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await
}

/// PUT `/status`.
pub async fn update_apiservice_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

/// PATCH `/status`.
pub async fn patch_apiservice_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

/// List (or watch) all APIServices.
pub async fn list_apiservices(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_json(
            state,
            auth_ctx,
            "apiservices",
            "apiregistration.k8s.io",
            watch_params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                crate::registry::apiregistration::apiservice::convert_to_internal,
            ),
        )
        .await;
    }

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "apiservices")
        .with_api_group("apiregistration.k8s.io");
    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(kubernetes_rs_common::Error::Forbidden(reason)),
    }

    let prefix = build_prefix("apiservices", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut items = kubernetes_rs_apiserver_core::list_options::list_items::<APIService, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    items.iter_mut().for_each(apiservice::convert_to_internal);

    // `?labelSelector=` / `?fieldSelector=` narrow the list, as upstream's
    // `Store.List` does through its predicate.
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut items,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "apiregistration.k8s.io",
            "v1",
            "APIService",
        ),
    )?;

    let mut list = List::new("APIServiceList", "apiregistration.k8s.io/v1", items);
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
