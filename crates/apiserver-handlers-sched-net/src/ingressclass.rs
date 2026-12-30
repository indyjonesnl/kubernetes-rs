//! Generic Store endpoints for IngressClass; list/watch retain their existing implementation.
//! Port of pkg/registry/networking/ingressclass/storage/storage.go and apiserver endpoints/handlers.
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
    resources::IngressClass,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::{collections::HashMap, sync::Arc};
use tracing::debug;
fn scope(state: &ApiServerState, subresource: Option<&'static str>) -> RequestScope<IngressClass> {
    let store = kubernetes_rs_apiserver_registry::networking::ingressclass::new_store(
        state.storage.clone(),
    );
    RequestScope {
        kind: GroupVersionKind {
            group: "networking.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "IngressClass".to_string(),
        },
        resource: GroupVersionResource {
            group: "networking.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "ingressclasses".to_string(),
        },
        subresource,
        store: Box::new(store),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<IngressClass>),
        convert_to_internal: Some(
            kubernetes_rs_apiserver_registry::networking::ingressclass::convert_to_internal,
        ),
        patch_conversion: None,
        forbid_create: false,
    }
}
fn patch_content_type(headers: &HeaderMap) -> &str {
    headers
        .get("x-original-content-type")
        .or_else(|| headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

pub async fn create_ingressclass(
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

pub async fn get_ingressclass(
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

pub async fn update_ingressclass(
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

pub async fn patch_ingressclass(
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

pub async fn delete_ingressclass(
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

pub async fn deletecollection_ingressclasses(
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

pub async fn list_ingressclasses(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            IngressClass,
        >(
            state,
            auth_ctx,
            "ingressclasses",
            "networking.k8s.io",
            watch_params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry::networking::ingressclass::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    debug!("Listing IngressClasses");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "ingressclasses")
        .with_api_group("networking.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("ingressclasses", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut ingress_classes: Vec<IngressClass> =
        kubernetes_rs_apiserver_core::list_options::list_items(&*state.storage, &prefix, &params)
            .await?;
    // The storage codec defaults every object it decodes (#6087).
    ingress_classes
        .iter_mut()
        .for_each(kubernetes_rs_apiserver_registry::networking::ingressclass::convert_to_internal);
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut ingress_classes,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "networking.k8s.io",
            "v1",
            "IngressClass",
        ),
    )?;

    let mut list = List::new("IngressClassList", "networking.k8s.io/v1", ingress_classes);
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
