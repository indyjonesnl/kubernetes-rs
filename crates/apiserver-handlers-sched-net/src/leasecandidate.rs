//! `coordination.k8s.io/v1beta1` LeaseCandidate endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the LeaseCandidate strategy
//! ([`kubernetes_rs_apiserver_registry::coordination::leasecandidate`]), upstream's
//! `pkg/registry/coordination/leasecandidate/storage`.
//!
//! The API is served only under the `CoordinatedLeaderElection` feature gate
//! (beta, off by default in 1.35; `pkg/features/kube_features.go:2021`); with
//! it off every verb is a 404, as for a resource that was never installed.
//! Only `v1beta1` is routed here; `v1alpha2` follows in a separate slice.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::coordination::leasecandidate;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    feature_gates::{enabled, Feature},
    resources::LeaseCandidate,
    Error, List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

/// The 404 of a resource whose storage was not installed because the
/// `CoordinatedLeaderElection` gate is off.
pub fn gate() -> Result<()> {
    if enabled(Feature::CoordinatedLeaderElection) {
        Ok(())
    } else {
        Err(Error::NotFound(
            "the server could not find the requested resource".to_string(),
        ))
    }
}

/// The LeaseCandidate `RequestScope`: `coordination.k8s.io/v1beta1`
/// `LeaseCandidate` served as `leasecandidates`.
fn scope(state: &ApiServerState) -> RequestScope<LeaseCandidate> {
    RequestScope {
        kind: GroupVersionKind {
            group: "coordination.k8s.io".to_string(),
            version: "v1beta1".to_string(),
            kind: "LeaseCandidate".to_string(),
        },
        resource: GroupVersionResource {
            group: "coordination.k8s.io".to_string(),
            version: "v1beta1".to_string(),
            resource: "leasecandidates".to_string(),
        },
        subresource: None,
        store: Box::new(leasecandidate::new_store(state.storage.clone())),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<LeaseCandidate>),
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

pub async fn create(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    gate()?;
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
    gate()?;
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
    gate()?;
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
    gate()?;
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

pub async fn delete_leasecandidate(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    gate()?;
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

pub async fn deletecollection_leasecandidates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    gate()?;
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
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    gate()?;
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        // ValidateListOptions: sendInitialEvents needs resourceVersionMatch=NotOlderThan,
        // an unsupported resourceVersionMatch is a 422 (apimachinery
        // meta/internalversion/validation/validation.go:28-76).
        kubernetes_rs_apiserver_core::list_revision::validate_synthesized_list_options(&params)?;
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
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced::<LeaseCandidate>(
            state,
            auth_ctx,
            namespace,
            "leasecandidates",
            "coordination.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing leasecandidates in namespace: {}", namespace);

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "leasecandidates")
        .with_namespace(&namespace)
        .with_api_group("coordination.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("leasecandidates", Some(&namespace));
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut leasecandidates: Vec<LeaseCandidate> =
        kubernetes_rs_apiserver_core::list_options::list_items(&*state.storage, &prefix, &params)
            .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut leasecandidates,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "coordination.k8s.io",
            "v1beta1",
            "LeaseCandidate",
        ),
    )?;

    let mut list = List::new(
        "LeaseCandidateList",
        "coordination.k8s.io/v1beta1",
        leasecandidates,
    );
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

/// List all leasecandidates across all namespaces
pub async fn list_all_leasecandidates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    gate()?;
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        // ValidateListOptions: sendInitialEvents needs resourceVersionMatch=NotOlderThan,
        // an unsupported resourceVersionMatch is a 422 (apimachinery
        // meta/internalversion/validation/validation.go:28-76).
        kubernetes_rs_apiserver_core::list_revision::validate_synthesized_list_options(&params)?;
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
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<LeaseCandidate>(
            state,
            auth_ctx,
            "leasecandidates",
            "coordination.k8s.io",
            watch_params,
        )
        .await;
    }

    debug!("Listing all leasecandidates");

    // Check authorization (cluster-wide list)
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "leasecandidates")
        .with_api_group("coordination.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("leasecandidates", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut leasecandidates = kubernetes_rs_apiserver_core::list_options::list_items::<
        LeaseCandidate,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut leasecandidates,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "coordination.k8s.io",
            "v1beta1",
            "LeaseCandidate",
        ),
    )?;

    let mut list = List::new(
        "LeaseCandidateList",
        "coordination.k8s.io/v1beta1",
        leasecandidates,
    );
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

/// Watch leasecandidates in a namespace.
pub async fn watch_leasecandidates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<kubernetes_rs_apiserver_handlers_core::watch::WatchParams>,
    Query(list_options): Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    gate()?;
    // WatchOptions are validated like a list with watch=true.
    let mut opts = list_options;
    opts.insert("watch".to_string(), "true".to_string());
    kubernetes_rs_apiserver_core::list_revision::validate_synthesized_list_options(&opts)?;
    kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced::<LeaseCandidate>(
        state,
        auth_ctx,
        namespace,
        "leasecandidates",
        "coordination.k8s.io",
        params,
    )
    .await
}

/// Watch leasecandidates across all namespaces.
pub async fn watch_all_leasecandidates(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<kubernetes_rs_apiserver_handlers_core::watch::WatchParams>,
    Query(list_options): Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    gate()?;
    // WatchOptions are validated like a list with watch=true.
    let mut opts = list_options;
    opts.insert("watch".to_string(), "true".to_string());
    kubernetes_rs_apiserver_core::list_revision::validate_synthesized_list_options(&opts)?;
    kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<LeaseCandidate>(
        state,
        auth_ctx,
        "leasecandidates",
        "coordination.k8s.io",
        params,
    )
    .await
}
