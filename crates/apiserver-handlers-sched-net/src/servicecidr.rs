//! Generic Store endpoints for ServiceCIDR and its `/status`; list/watch retain
//! their existing implementation.
//! Port of pkg/registry/networking/servicecidr/storage/storage.go and apiserver endpoints/handlers.
//!
//! The `networking.k8s.io/service-cidr-finalizer` protection is client-side
//! upstream (pkg/controller/servicecidrs/servicecidrs_controller.go:61, :420-456):
//! the controller adds the finalizer and removes it once no IPAddress is left
//! in the range. The server runs no extra delete check
//! (servicecidr/strategy.go has no `CheckGracefulDelete`), so the counterpart
//! is `crates/controller-manager/src/controllers/servicecidr.rs`.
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
    resources::ServiceCIDR,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

use crate::versioned::{
    encode_response, list_response, watch_cluster_scoped, ServedVersion, GROUP,
};

fn scope<V: ServedVersion>(
    state: &ApiServerState,
    subresource: Option<&'static str>,
) -> RequestScope<ServiceCIDR> {
    let store: Box<dyn kubernetes_rs_apiserver_registry::rest::RestStorage<ServiceCIDR>> =
        match subresource {
            Some(_) => Box::new(
                kubernetes_rs_apiserver_registry::networking::servicecidr::new_status_store(
                    state.storage.clone(),
                ),
            ),
            None => Box::new(
                kubernetes_rs_apiserver_registry::networking::servicecidr::new_store(
                    state.storage.clone(),
                ),
            ),
        };
    RequestScope {
        kind: GroupVersionKind {
            group: "networking.k8s.io".to_string(),
            version: V::VERSION.to_string(),
            kind: "ServiceCIDR".to_string(),
        },
        resource: GroupVersionResource {
            group: "networking.k8s.io".to_string(),
            version: V::VERSION.to_string(),
            resource: "servicecidrs".to_string(),
        },
        subresource,
        store,
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ServiceCIDR>),
        convert_to_internal: Some(V::convert_to_internal::<ServiceCIDR>),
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

pub async fn create_servicecidr<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::create_resource(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn get_servicecidr<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    let out = endpoints::get_resource(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn update_servicecidr<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::update_resource(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn patch_servicecidr<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::patch_resource(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn delete_servicecidr<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::delete_resource(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn deletecollection_servicecidrs<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::delete_collection(
        &state,
        &scope::<V>(&state, None),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

/// GET `/status`: `StatusREST.Get` is the store's `Get` (storage.go:83-85).
pub async fn get_status<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    let out = endpoints::get_resource(
        &state,
        &scope::<V>(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await?;
    encode_response::<V>(out).await
}

/// PUT `/status`: `StatusREST.Update` (storage.go:88-92).
pub async fn update_status<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::update_resource(
        &state,
        &scope::<V>(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

/// PATCH `/status`: a patch into `StatusREST.Update`.
pub async fn patch_status<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::patch_resource(
        &state,
        &scope::<V>(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn list_servicecidrs<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    debug!("Listing ServiceCIDRs");

    // Honor `?watch=true` on the collection endpoint (informer/Lens path).
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return watch_cluster_scoped::<V, ServiceCIDR>(
            state,
            auth_ctx,
            "servicecidrs",
            "ServiceCIDR",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
        )
        .await;
    }

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "servicecidrs").with_api_group(GROUP);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("servicecidrs", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let servicecidrs = kubernetes_rs_apiserver_core::list_options::list_items::<ServiceCIDR, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    let mut list = List::new("ServiceCIDRList", V::API_VERSION, servicecidrs);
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
    list_response::<V>(&list)
}
