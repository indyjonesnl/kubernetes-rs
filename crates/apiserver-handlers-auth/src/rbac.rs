//! RBAC endpoints: Role, RoleBinding, ClusterRole, ClusterRoleBinding.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the RBAC strategies
//! ([`kubernetes_rs_apiserver_registry::rbac`]) — upstream's `pkg/registry/rbac/<kind>/storage`
//! and `policybased` wrappers wired into `endpoints/handlers/{create,update,
//! patch,delete}.go`. Lists and watches are still served here directly.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rbac::{clusterrole, clusterrolebinding, role, rolebinding};
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::{ClusterRole, ClusterRoleBinding, Role, RoleBinding},
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The patch type of a PATCH. The content-type middleware moves a JSON patch
/// type to `x-original-content-type` so the body extracts as JSON.
fn patch_content_type(headers: &HeaderMap) -> &str {
    headers
        .get("x-original-content-type")
        .or_else(|| headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

fn gvk(kind: &str) -> GroupVersionKind {
    GroupVersionKind {
        group: "rbac.authorization.k8s.io".to_string(),
        version: "v1".to_string(),
        kind: kind.to_string(),
    }
}

fn gvr(resource: &str) -> GroupVersionResource {
    GroupVersionResource {
        group: "rbac.authorization.k8s.io".to_string(),
        version: "v1".to_string(),
        resource: resource.to_string(),
    }
}

/// The Role `RequestScope`: `rbac.authorization.k8s.io/v1` `Role` served
/// as `roles`, backed by `role::new_store` (the policybased storage).
fn role_scope(state: &ApiServerState) -> RequestScope<Role> {
    RequestScope {
        kind: gvk("Role"),
        resource: gvr("roles"),
        subresource: None,
        store: Box::new(role::new_store(
            state.storage.clone(),
            state.unfiltered_authorizer.clone(),
        )),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<Role>),
        convert_to_internal: None,
        patch_conversion: None,
        forbid_create: false,
    }
}

pub async fn create_role(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn get_role(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

pub async fn update_role(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_role(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_role(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_roles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &role_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn list_roles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced::<Role>(
            state,
            auth_ctx,
            namespace,
            "roles",
            "rbac.authorization.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing roles in namespace: {}", namespace);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "roles")
        .with_namespace(&namespace)
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("roles", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut roles = kubernetes_rs_apiserver_core::list_options::list_items::<Role, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut roles,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "Role",
        ),
    )?;

    let mut list = List::new("RoleList", "rbac.authorization.k8s.io/v1", roles);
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

/// List all roles across all namespaces
pub async fn list_all_roles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<Role>(
            state,
            auth_ctx,
            "roles",
            "rbac.authorization.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing all roles");

    // Check authorization (cluster-wide list)
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "roles")
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("roles", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut roles = kubernetes_rs_apiserver_core::list_options::list_items::<Role, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut roles,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "Role",
        ),
    )?;

    let mut list = List::new("RoleList", "rbac.authorization.k8s.io/v1", roles);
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

/// The RoleBinding `RequestScope`: `rbac.authorization.k8s.io/v1` `RoleBinding` served
/// as `rolebindings`, backed by `rolebinding::new_store` (the policybased storage).
fn rolebinding_scope(state: &ApiServerState) -> RequestScope<RoleBinding> {
    RequestScope {
        kind: gvk("RoleBinding"),
        resource: gvr("rolebindings"),
        subresource: None,
        store: Box::new(rolebinding::new_store(
            state.storage.clone(),
            state.unfiltered_authorizer.clone(),
        )),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<RoleBinding>),
        convert_to_internal: Some(rolebinding::convert_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

pub async fn create_rolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn get_rolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

pub async fn update_rolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_rolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_rolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_rolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &rolebinding_scope(&state),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

pub async fn list_rolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced_converted::<
            RoleBinding,
        >(
            state,
            auth_ctx,
            namespace,
            "rolebindings",
            "rbac.authorization.k8s.io",
            watch_params,
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry::rbac::rolebinding::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    debug!("Listing rolebindings in namespace: {}", namespace);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "rolebindings")
        .with_namespace(&namespace)
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("rolebindings", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut rolebindings =
        kubernetes_rs_apiserver_core::list_options::list_items::<RoleBinding, _>(
            &*state.storage,
            &prefix,
            &params,
        )
        .await?;
    // The storage codec defaults every object it decodes (#6087).
    rolebindings
        .iter_mut()
        .for_each(rolebinding::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut rolebindings,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "RoleBinding",
        ),
    )?;

    let mut list = List::new(
        "RoleBindingList",
        "rbac.authorization.k8s.io/v1",
        rolebindings,
    );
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

/// List all rolebindings across all namespaces
pub async fn list_all_rolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    // Honor `?watch=true` on the all-namespaces collection (informer/Lens path).
    // Mirrors list_all_roles: the all-NS watch is just the no-namespace prefix,
    // so it routes through watch_cluster_scoped.
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            RoleBinding,
        >(
            state,
            auth_ctx,
            "rolebindings",
            "rbac.authorization.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry::rbac::rolebinding::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    debug!("Listing all rolebindings");

    // Check authorization (cluster-wide list)
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "rolebindings")
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("rolebindings", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut rolebindings =
        kubernetes_rs_apiserver_core::list_options::list_items::<RoleBinding, _>(
            &*state.storage,
            &prefix,
            &params,
        )
        .await?;
    // The storage codec defaults every object it decodes (#6087).
    rolebindings
        .iter_mut()
        .for_each(rolebinding::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut rolebindings,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "RoleBinding",
        ),
    )?;

    let mut list = List::new(
        "RoleBindingList",
        "rbac.authorization.k8s.io/v1",
        rolebindings,
    );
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

/// The ClusterRole `RequestScope`: `rbac.authorization.k8s.io/v1` `ClusterRole` served
/// as `clusterroles`, backed by `clusterrole::new_store` (the policybased storage).
fn clusterrole_scope(state: &ApiServerState) -> RequestScope<ClusterRole> {
    RequestScope {
        kind: gvk("ClusterRole"),
        resource: gvr("clusterroles"),
        subresource: None,
        store: Box::new(clusterrole::new_store(
            state.storage.clone(),
            state.unfiltered_authorizer.clone(),
        )),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ClusterRole>),
        convert_to_internal: None,
        patch_conversion: None,
        forbid_create: false,
    }
}

pub async fn create_clusterrole(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

pub async fn get_clusterrole(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await
}

pub async fn update_clusterrole(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_clusterrole(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_clusterrole(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_clusterroles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &clusterrole_scope(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

pub async fn list_clusterroles(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    debug!("Listing clusterroles");

    // Honor `?watch=true` on the collection endpoint (what Lens / client-go
    // informers use). Without this the legacy `/watch/clusterroles` subpath is
    // the only way to stream, so list-then-watch clients never see updates.
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<ClusterRole>(
            state,
            auth_ctx,
            "clusterroles",
            "rbac.authorization.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
        )
        .await;
    }

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "clusterroles")
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("clusterroles", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut clusterroles =
        kubernetes_rs_apiserver_core::list_options::list_items::<ClusterRole, _>(
            &*state.storage,
            &prefix,
            &params,
        )
        .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut clusterroles,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "ClusterRole",
        ),
    )?;

    let mut list = List::new(
        "ClusterRoleList",
        "rbac.authorization.k8s.io/v1",
        clusterroles,
    );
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

/// The ClusterRoleBinding `RequestScope`: `rbac.authorization.k8s.io/v1` `ClusterRoleBinding` served
/// as `clusterrolebindings`, backed by `clusterrolebinding::new_store` (the policybased storage).
fn clusterrolebinding_scope(state: &ApiServerState) -> RequestScope<ClusterRoleBinding> {
    RequestScope {
        kind: gvk("ClusterRoleBinding"),
        resource: gvr("clusterrolebindings"),
        subresource: None,
        store: Box::new(clusterrolebinding::new_store(
            state.storage.clone(),
            state.unfiltered_authorizer.clone(),
        )),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ClusterRoleBinding>),
        convert_to_internal: Some(clusterrolebinding::convert_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

pub async fn create_clusterrolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::create_resource(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

pub async fn get_clusterrolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await
}

pub async fn update_clusterrolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn patch_clusterrolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_clusterrolebinding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_clusterrolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &clusterrolebinding_scope(&state),
        &auth_ctx.user,
        None,
        &params,
        &body,
    )
    .await
}

pub async fn list_clusterrolebindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<axum::response::Response> {
    debug!("Listing clusterrolebindings");

    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            ClusterRoleBinding,
        >(
            state,
            auth_ctx,
            "clusterrolebindings",
            "rbac.authorization.k8s.io",
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
            kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
                kubernetes_rs_apiserver_registry::rbac::clusterrolebinding::convert_to_internal,
            ),
            None,
        )
        .await;
    }

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "clusterrolebindings")
        .with_api_group("rbac.authorization.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("clusterrolebindings", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut clusterrolebindings = kubernetes_rs_apiserver_core::list_options::list_items::<
        ClusterRoleBinding,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    clusterrolebindings
        .iter_mut()
        .for_each(clusterrolebinding::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut clusterrolebindings,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "rbac.authorization.k8s.io",
            "v1",
            "ClusterRoleBinding",
        ),
    )?;

    let mut list = List::new(
        "ClusterRoleBindingList",
        "rbac.authorization.k8s.io/v1",
        clusterrolebindings,
    );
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
