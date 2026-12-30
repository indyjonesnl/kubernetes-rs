//! Generic Store endpoints for IPAddress; list/watch retain their existing implementation.
//! Port of pkg/registry/networking/ipaddress/storage/storage.go and apiserver endpoints/handlers.
//! The service IP allocator (`registry::core::service::ipallocator`) writes
//! IPAddress objects through `endpoints::ipaddress_loopback::Loopback`,
//! the Store plus admission, as upstream's loopback client does.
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
    resources::IPAddress,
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

fn scope<V: ServedVersion>(state: &ApiServerState) -> RequestScope<IPAddress> {
    let store =
        kubernetes_rs_apiserver_registry::networking::ipaddress::new_store(state.storage.clone());
    RequestScope {
        kind: GroupVersionKind {
            group: "networking.k8s.io".to_string(),
            version: V::VERSION.to_string(),
            kind: "IPAddress".to_string(),
        },
        resource: GroupVersionResource {
            group: "networking.k8s.io".to_string(),
            version: V::VERSION.to_string(),
            resource: "ipaddresses".to_string(),
        },
        subresource: None,
        store: Box::new(store),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<IPAddress>),
        convert_to_internal: Some(V::convert_to_internal::<IPAddress>),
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

pub async fn create_ipaddress<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::create_resource(
        &state,
        &scope::<V>(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn get_ipaddress<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    let out = endpoints::get_resource(
        &state,
        &scope::<V>(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn update_ipaddress<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::update_resource(
        &state,
        &scope::<V>(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn patch_ipaddress<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::patch_resource(
        &state,
        &scope::<V>(&state),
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

pub async fn delete_ipaddress<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::delete_resource(
        &state,
        &scope::<V>(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn deletecollection_ipaddresses<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    let out = endpoints::delete_collection(
        &state,
        &scope::<V>(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await?;
    encode_response::<V>(out).await
}

pub async fn list_ipaddresses<V: ServedVersion>(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return watch_cluster_scoped::<V, IPAddress>(
            state,
            auth_ctx,
            "ipaddresses",
            "IPAddress",
            watch_params,
        )
        .await;
    }

    debug!("Listing IPAddresses");

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "ipaddresses").with_api_group(GROUP);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("ipaddresses", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut ipaddresses = kubernetes_rs_apiserver_core::list_options::list_items::<IPAddress, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut ipaddresses,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(GROUP, V::VERSION, "IPAddress"),
    )?;

    let mut list = List::new("IPAddressList", V::API_VERSION, ipaddresses);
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
