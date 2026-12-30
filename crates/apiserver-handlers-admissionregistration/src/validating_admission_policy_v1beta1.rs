//! ValidatingAdmissionPolicy and ValidatingAdmissionPolicyBinding endpoints at
//! `admissionregistration.k8s.io/v1beta1` (#2847).
//!
//! Upstream's `v1beta1Storage`
//! (`pkg/registry/admissionregistration/rest/storage_apiserver.go:155-185`)
//! installs the same `NewREST` stores of `validatingadmissionpolicies`
//! (+`/status`) and `validatingadmissionpolicybindings` that v1 uses, so both
//! versions read and write one storage whose version is v1. The v1beta1 and v1
//! types are field-for-field identical
//! (`staging/src/k8s.io/api/admissionregistration/v1beta1/types.go`), so the
//! conversion (`pkg/apis/admissionregistration/v1beta1/zz_generated.conversion.go`)
//! is the `apiVersion` alone: a request body is stored as v1
//! ([`convert_policy_to_internal`]) and every response, list item and watch
//! event is encoded back as v1beta1 ([`to_v1beta1`]), as `EncoderForVersion`
//! does. Defaulting is shared too
//! (`pkg/apis/admissionregistration/v1beta1/defaults.go` equals the v1 one).
//!
//! Served only while `admissionregistration.k8s.io/v1beta1` is enabled; see
//! [`crate::mutating_admission_policy`] for the gate that stands in
//! for `--runtime-config`.

use crate::mutating_admission_policy::gate;
use crate::registry::admissionregistration::{
    validatingadmissionpolicy, validatingadmissionpolicybinding,
};
use crate::validating_admission_policy::{patch_content_type, store_crud_handlers};
use axum::{
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{header, HeaderMap},
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::{ValidatingAdmissionPolicy, ValidatingAdmissionPolicyBinding},
    Error, List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;

const GROUP: &str = "admissionregistration.k8s.io";
const VERSION: &str = "v1beta1";
const STORED_API_VERSION: &str = "admissionregistration.k8s.io/v1";
const SERVED_API_VERSION: &str = "admissionregistration.k8s.io/v1beta1";

/// A body decoded at v1beta1 is stored as v1 (the storage version), then
/// defaulted as v1 is.
fn convert_policy_to_internal(policy: &mut ValidatingAdmissionPolicy) {
    policy.api_version = STORED_API_VERSION.to_string();
    validatingadmissionpolicy::convert_to_internal(policy);
}

fn convert_binding_to_internal(binding: &mut ValidatingAdmissionPolicyBinding) {
    binding.api_version = STORED_API_VERSION.to_string();
    validatingadmissionpolicybinding::convert_to_internal(binding);
}

/// A stored object, list, or watch event in the v1beta1 encoding.
pub(crate) fn to_v1beta1(value: &mut serde_json::Value) {
    let restamp = |v: &mut serde_json::Value| {
        if v.get("apiVersion").and_then(|a| a.as_str()) == Some(STORED_API_VERSION) {
            v["apiVersion"] = serde_json::json!(SERVED_API_VERSION);
        }
    };
    restamp(value);
    if let Some(items) = value.get_mut("items").and_then(|i| i.as_array_mut()) {
        items.iter_mut().for_each(restamp);
    }
}

async fn convert_response(response: Response) -> Result<Response> {
    if !response.status().is_success() {
        return Ok(response);
    }
    let (mut parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|e| Error::Internal(e.to_string()))?;
    let out = match serde_json::from_slice::<serde_json::Value>(&bytes) {
        Ok(mut value) => {
            to_v1beta1(&mut value);
            serde_json::to_vec(&value).unwrap_or_else(|_| bytes.to_vec())
        }
        Err(_) => bytes.to_vec(),
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    Ok(Response::from_parts(parts, Body::from(out)))
}

/// Every streamed object (initial `ADDED`s, `DELETED`, ...) decoded with
/// `decode` and served as v1beta1.
fn watch_converter(
    decode: kubernetes_rs_apiserver_handlers_core::watch::WatchObjectConverter,
) -> kubernetes_rs_apiserver_handlers_core::watch::WatchObjectConverter {
    Arc::new(move |val: serde_json::Value| {
        let decoded = decode(val);
        Box::pin(async move {
            let mut val = decoded.await?;
            to_v1beta1(&mut val);
            Ok(val)
        })
    })
}

// ===== ValidatingAdmissionPolicy =====

fn policy_scope(
    state: &ApiServerState,
    subresource: Option<&'static str>,
) -> RequestScope<ValidatingAdmissionPolicy> {
    let (store, status_store) = validatingadmissionpolicy::new_stores(
        state.storage.clone(),
        state.unfiltered_authorizer.clone(),
    );
    RequestScope {
        kind: GroupVersionKind {
            group: GROUP.to_string(),
            version: VERSION.to_string(),
            kind: "ValidatingAdmissionPolicy".to_string(),
        },
        resource: GroupVersionResource {
            group: GROUP.to_string(),
            version: VERSION.to_string(),
            resource: "validatingadmissionpolicies".to_string(),
        },
        subresource,
        store: Box::new(if subresource.is_some() {
            status_store
        } else {
            store
        }),
        apply: Some(
            kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ValidatingAdmissionPolicy>,
        ),
        convert_to_internal: Some(convert_policy_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

fn policy_main_scope(state: &ApiServerState) -> RequestScope<ValidatingAdmissionPolicy> {
    policy_scope(state, None)
}

store_crud_handlers!(
    scope: policy_main_scope,
    create: create_validating_admission_policy,
    get: get_validating_admission_policy,
    update: update_validating_admission_policy,
    patch: patch_validating_admission_policy,
    delete: delete_validating_admission_policy,
    deletecollection: deletecollection_validatingadmissionpolicies,
    gate: gate,
    convert: convert_response,
);

pub async fn list_validating_admission_policies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    gate()?;
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            ValidatingAdmissionPolicy,
        >(
            state,
            auth_ctx,
            "validatingadmissionpolicies",
            GROUP,
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
            watch_converter(kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::validatingadmissionpolicy::convert_to_internal,
)),
            Some((
                "ValidatingAdmissionPolicy".to_string(),
                SERVED_API_VERSION.to_string(),
            )),
        )
        .await;
    }

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "validatingadmissionpolicies")
        .with_api_group(GROUP);
    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(Error::Forbidden(reason)),
    }

    let prefix = build_prefix("validatingadmissionpolicies", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;
    let mut items = kubernetes_rs_apiserver_core::list_options::list_items::<
        ValidatingAdmissionPolicy,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    items
        .iter_mut()
        .for_each(validatingadmissionpolicy::convert_to_internal);
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut items,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "admissionregistration.k8s.io",
            "v1beta1",
            "ValidatingAdmissionPolicy",
        ),
    )?;

    let mut list = List::new("ValidatingAdmissionPolicyList", SERVED_API_VERSION, items);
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
    let mut value = serde_json::to_value(&list).map_err(|e| Error::Internal(e.to_string()))?;
    to_v1beta1(&mut value);
    Ok(kubernetes_rs_apiserver_core::audit::json_response(value).into_response())
}

/// GET `/status`.
pub async fn get_validating_admission_policy_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    gate()?;
    let out = endpoints::get_resource(
        &state,
        &policy_scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
    )
    .await?;
    convert_response(out).await
}

/// PUT `/status`.
pub async fn update_validating_admission_policy_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    gate()?;
    let out = endpoints::update_resource(
        &state,
        &policy_scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        &body,
    )
    .await?;
    convert_response(out).await
}

/// PATCH `/status`.
pub async fn patch_validating_admission_policy_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(name): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    gate()?;
    let out = endpoints::patch_resource(
        &state,
        &policy_scope(&state, Some("status")),
        &auth_ctx.user,
        None,
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await?;
    convert_response(out).await
}

// ===== ValidatingAdmissionPolicyBinding =====

fn binding_scope(state: &ApiServerState) -> RequestScope<ValidatingAdmissionPolicyBinding> {
    RequestScope {
        kind: GroupVersionKind {
            group: GROUP.to_string(),
            version: VERSION.to_string(),
            kind: "ValidatingAdmissionPolicyBinding".to_string(),
        },
        resource: GroupVersionResource {
            group: GROUP.to_string(),
            version: VERSION.to_string(),
            resource: "validatingadmissionpolicybindings".to_string(),
        },
        subresource: None,
        store: Box::new(validatingadmissionpolicybinding::new_store(
            state.storage.clone(),
            state.unfiltered_authorizer.clone(),
        )),
        apply: Some(
            kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ValidatingAdmissionPolicyBinding>,
        ),
        convert_to_internal: Some(convert_binding_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

store_crud_handlers!(
    scope: binding_scope,
    create: create_validating_admission_policy_binding,
    get: get_validating_admission_policy_binding,
    update: update_validating_admission_policy_binding,
    patch: patch_validating_admission_policy_binding,
    delete: delete_validating_admission_policy_binding,
    deletecollection: deletecollection_validatingadmissionpolicybindings,
    gate: gate,
    convert: convert_response,
);

pub async fn list_validating_admission_policy_bindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response> {
    gate()?;
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            ValidatingAdmissionPolicyBinding,
        >(
            state,
            auth_ctx,
            "validatingadmissionpolicybindings",
            GROUP,
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params),
            watch_converter(kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::validatingadmissionpolicybinding::convert_to_internal,
)),
            Some((
                "ValidatingAdmissionPolicyBinding".to_string(),
                SERVED_API_VERSION.to_string(),
            )),
        )
        .await;
    }

    let attrs = RequestAttributes::new(auth_ctx.user, "list", "validatingadmissionpolicybindings")
        .with_api_group(GROUP);
    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => return Err(Error::Forbidden(reason)),
    }

    let prefix = build_prefix("validatingadmissionpolicybindings", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;
    let mut items = kubernetes_rs_apiserver_core::list_options::list_items::<
        ValidatingAdmissionPolicyBinding,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    items
        .iter_mut()
        .for_each(validatingadmissionpolicybinding::convert_to_internal);
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut items,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "admissionregistration.k8s.io",
            "v1beta1",
            "ValidatingAdmissionPolicyBinding",
        ),
    )?;

    let mut list = List::new(
        "ValidatingAdmissionPolicyBindingList",
        SERVED_API_VERSION,
        items,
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
    let mut value = serde_json::to_value(&list).map_err(|e| Error::Internal(e.to_string()))?;
    to_v1beta1(&mut value);
    Ok(kubernetes_rs_apiserver_core::audit::json_response(value).into_response())
}

/// Watch `validatingadmissionpolicies` at v1beta1 (404 unless the gate is on).
pub async fn watch_validatingadmissionpolicies(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<kubernetes_rs_apiserver_handlers_core::watch::WatchParams>,
) -> Result<Response> {
    gate()?;
    kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
        ValidatingAdmissionPolicy,
    >(
        state,
        auth_ctx,
        "validatingadmissionpolicies",
        GROUP,
        params,
        watch_converter(kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::validatingadmissionpolicy::convert_to_internal,
)),
        Some((
            "ValidatingAdmissionPolicy".to_string(),
            SERVED_API_VERSION.to_string(),
        )),
    )
    .await
}

/// Watch `validatingadmissionpolicybindings` at v1beta1.
pub async fn watch_validatingadmissionpolicybindings(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Query(params): Query<kubernetes_rs_apiserver_handlers_core::watch::WatchParams>,
) -> Result<Response> {
    gate()?;
    kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
        ValidatingAdmissionPolicyBinding,
    >(
        state,
        auth_ctx,
        "validatingadmissionpolicybindings",
        GROUP,
        params,
        watch_converter(kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::validatingadmissionpolicybinding::convert_to_internal,
)),
        Some((
            "ValidatingAdmissionPolicyBinding".to_string(),
            SERVED_API_VERSION.to_string(),
        )),
    )
    .await
}
