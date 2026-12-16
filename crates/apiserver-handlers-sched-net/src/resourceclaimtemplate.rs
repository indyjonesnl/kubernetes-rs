//! ResourceClaimTemplate endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the ResourceClaimTemplate strategy
//! ([`kubernetes_rs_apiserver_registry::resource::resourceclaimtemplate`]) — upstream's
//! `pkg/registry/resource/resourceclaimtemplate/storage` wired into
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
use kubernetes_rs_apiserver_registry::resource::resourceclaimtemplate;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::ResourceClaimTemplate,
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

/// The ResourceClaimTemplate `RequestScope`: `resource.k8s.io/v1` `ResourceClaimTemplate` served as
/// `resourceclaimtemplates`.
fn scope(state: &ApiServerState) -> RequestScope<ResourceClaimTemplate> {
    RequestScope {
        kind: GroupVersionKind {
            group: "resource.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "ResourceClaimTemplate".to_string(),
        },
        resource: GroupVersionResource {
            group: "resource.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "resourceclaimtemplates".to_string(),
        },
        subresource: None,
        store: Box::new(resourceclaimtemplate::new_store(state.storage.clone())),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ResourceClaimTemplate>),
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

pub async fn create_resourceclaimtemplate(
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

pub async fn get_resourceclaimtemplate(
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

pub async fn list_resourceclaimtemplates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        info!(
            "Starting watch for resourceclaimtemplates in namespace: {}",
            namespace
        );
        let watch_params = kubernetes_rs_apiserver_handlers_core::watch::WatchParams {
            resource_version:
                kubernetes_rs_apiserver_handlers_core::watch::normalize_resource_version(
                    params.get("resourceVersion").cloned(),
                ),
            timeout_seconds: params
                .get("timeoutSeconds")
                .and_then(|v| v.parse::<u64>().ok()),
            label_selector: params.get("labelSelector").cloned(),
            field_selector: params.get("fieldSelector").cloned(),
            watch: Some(true),
            allow_watch_bookmarks: params
                .get("allowWatchBookmarks")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
            send_initial_events: params
                .get("sendInitialEvents")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
        };
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced_json(
            state,
            auth_ctx,
            namespace,
            "resourceclaimtemplates",
            "resource.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing ResourceClaimTemplates in namespace: {}", namespace);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "resourceclaimtemplates")
        .with_api_group("resource.k8s.io")
        .with_namespace(&namespace);

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("resourceclaimtemplates", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut templates: Vec<ResourceClaimTemplate> =
        kubernetes_rs_apiserver_core::list_options::list_items(&*state.storage, &prefix, &params)
            .await?;

    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut templates,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "resource.k8s.io",
            "v1",
            "ResourceClaimTemplate",
        ),
    )?;

    let mut list = List::new("ResourceClaimTemplateList", "resource.k8s.io/v1", templates);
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

pub async fn list_all_resourceclaimtemplates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        info!("Starting watch for all resourceclaimtemplates");
        let watch_params = kubernetes_rs_apiserver_handlers_core::watch::WatchParams {
            resource_version:
                kubernetes_rs_apiserver_handlers_core::watch::normalize_resource_version(
                    params.get("resourceVersion").cloned(),
                ),
            timeout_seconds: params
                .get("timeoutSeconds")
                .and_then(|v| v.parse::<u64>().ok()),
            label_selector: params.get("labelSelector").cloned(),
            field_selector: params.get("fieldSelector").cloned(),
            watch: Some(true),
            allow_watch_bookmarks: params
                .get("allowWatchBookmarks")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
            send_initial_events: params
                .get("sendInitialEvents")
                .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
        };
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_json(
            state,
            auth_ctx,
            "resourceclaimtemplates",
            "resource.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing all ResourceClaimTemplates");

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "resourceclaimtemplates")
        .with_api_group("resource.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("resourceclaimtemplates", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut templates: Vec<ResourceClaimTemplate> =
        kubernetes_rs_apiserver_core::list_options::list_items(&*state.storage, &prefix, &params)
            .await?;

    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut templates,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "resource.k8s.io",
            "v1",
            "ResourceClaimTemplate",
        ),
    )?;

    let mut list = List::new("ResourceClaimTemplateList", "resource.k8s.io/v1", templates);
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

pub async fn update_resourceclaimtemplate(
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

pub async fn patch_resourceclaimtemplate(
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

pub async fn delete_resourceclaimtemplate(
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

pub async fn deletecollection_resourceclaimtemplates(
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
