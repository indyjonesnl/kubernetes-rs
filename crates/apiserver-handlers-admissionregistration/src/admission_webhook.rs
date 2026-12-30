//! ValidatingWebhookConfiguration and MutatingWebhookConfiguration endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the strategies of
//! [`crate::registry::admissionregistration::webhookconfiguration`] — upstream's
//! `pkg/registry/admissionregistration/{validating,mutating}webhookconfiguration/storage`
//! wired into `endpoints/handlers/{create,update,patch,delete}.go`. Lists and
//! watches are still served here directly.

use crate::registry::admissionregistration::webhookconfiguration::{mutating, validating};
use axum::{
    extract::State,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::RequestScope;
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    resources::{MutatingWebhookConfiguration, ValidatingWebhookConfiguration},
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::sync::Arc;
use tracing::debug;

/// The six CRUD handlers of a webhook-configuration resource: the same
/// `endpoints::handlers` calls as
/// [`crate::validating_admission_policy::store_crud_handlers`], with
/// the response run through `endpoints::negotiate` (upstream's
/// `transformResponseObject` serializer choice, `endpoints/handlers/response.go`)
/// so `Accept: application/vnd.kubernetes.protobuf` gets a protobuf body.
macro_rules! webhook_crud_handlers {
    (
        scope: $scope:ident,
        create: $create:ident,
        get: $get:ident,
        update: $update:ident,
        patch: $patch:ident,
        delete: $delete:ident,
        deletecollection: $deletecollection:ident $(,)?
    ) => {
        pub async fn $create(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
            body: axum::body::Bytes,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::create_resource(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &params,
                &body,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }

        pub async fn $get(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Path(name): axum::extract::Path<String>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::get_resource(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &name,
                &params,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }

        pub async fn $update(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Path(name): axum::extract::Path<String>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
            body: axum::body::Bytes,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::update_resource(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &name,
                &params,
                &body,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }

        pub async fn $patch(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Path(name): axum::extract::Path<String>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
            body: axum::body::Bytes,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::patch_resource(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &name,
                &params,
                crate::validating_admission_policy::patch_content_type(&headers),
                &body,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }

        pub async fn $delete(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Path(name): axum::extract::Path<String>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
            body: axum::body::Bytes,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::delete_resource(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &name,
                &params,
                &body,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }

        pub async fn $deletecollection(
            State(state): State<Arc<ApiServerState>>,
            Extension(auth_ctx): Extension<AuthContext>,
            axum::extract::Query(params): axum::extract::Query<
                std::collections::HashMap<String, String>,
            >,
            headers: axum::http::HeaderMap,
            body: axum::body::Bytes,
        ) -> Result<Response> {
            let out = kubernetes_rs_apiserver_endpoints::endpoints::handlers::delete_collection(
                &state,
                &$scope(&state),
                &auth_ctx.user,
                None,
                &params,
                &body,
            )
            .await?;
            Ok(
                kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(&headers, out)
                    .await,
            )
        }
    };
}

// ===== ValidatingWebhookConfiguration =====

/// The ValidatingWebhookConfiguration `RequestScope`, backed by its `NewREST`.
fn validating_scope(state: &ApiServerState) -> RequestScope<ValidatingWebhookConfiguration> {
    RequestScope {
        kind: GroupVersionKind {
            group: "admissionregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "ValidatingWebhookConfiguration".to_string(),
        },
        resource: GroupVersionResource {
            group: "admissionregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "validatingwebhookconfigurations".to_string(),
        },
        subresource: None,
        store: Box::new(validating::new_store(state.storage.clone())),
        apply: Some(
            kubernetes_rs_apiserver_registry::ssa::apply_legacy::<ValidatingWebhookConfiguration>,
        ),
        convert_to_internal: Some(validating::convert_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

webhook_crud_handlers!(
    scope: validating_scope,
    create: create_validating_webhook,
    get: get_validating_webhook,
    update: update_validating_webhook,
    patch: patch_validating_webhook,
    delete: delete_validating_webhook,
    deletecollection: deletecollection_validatingwebhookconfigurations,
);

pub async fn list_validating_webhooks(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    headers: axum::http::HeaderMap,
) -> Result<Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            ValidatingWebhookConfiguration,
        >(
            state,
            auth_ctx,
            "validatingwebhookconfigurations",
            "admissionregistration.k8s.io",
            watch_params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::webhookconfiguration::validating::convert_to_internal,
), None)
        .await;
    }

    debug!("Listing ValidatingWebhookConfigurations");

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "validatingwebhookconfigurations")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("validatingwebhookconfigurations", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut configs = kubernetes_rs_apiserver_core::list_options::list_items::<
        ValidatingWebhookConfiguration,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    configs.iter_mut().for_each(validating::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut configs,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "admissionregistration.k8s.io",
            "v1",
            "ValidatingWebhookConfiguration",
        ),
    )?;

    let mut list = List::new(
        "ValidatingWebhookConfigurationList",
        "admissionregistration.k8s.io/v1",
        configs,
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
    Ok(
        kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(
            &headers,
            kubernetes_rs_apiserver_core::audit::json_response(list).into_response(),
        )
        .await,
    )
}

// ===== MutatingWebhookConfiguration =====

/// The MutatingWebhookConfiguration `RequestScope`, backed by its `NewREST`.
fn mutating_scope(state: &ApiServerState) -> RequestScope<MutatingWebhookConfiguration> {
    RequestScope {
        kind: GroupVersionKind {
            group: "admissionregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "MutatingWebhookConfiguration".to_string(),
        },
        resource: GroupVersionResource {
            group: "admissionregistration.k8s.io".to_string(),
            version: "v1".to_string(),
            resource: "mutatingwebhookconfigurations".to_string(),
        },
        subresource: None,
        store: Box::new(mutating::new_store(state.storage.clone())),
        apply: Some(
            kubernetes_rs_apiserver_registry::ssa::apply_legacy::<MutatingWebhookConfiguration>,
        ),
        convert_to_internal: Some(mutating::convert_to_internal),
        patch_conversion: None,
        forbid_create: false,
    }
}

webhook_crud_handlers!(
    scope: mutating_scope,
    create: create_mutating_webhook,
    get: get_mutating_webhook,
    update: update_mutating_webhook,
    patch: patch_mutating_webhook,
    delete: delete_mutating_webhook,
    deletecollection: deletecollection_mutatingwebhookconfigurations,
);

pub async fn list_mutating_webhooks(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    headers: axum::http::HeaderMap,
) -> Result<Response> {
    if kubernetes_rs_apiserver_handlers_core::watch::is_watch_request(&params) {
        let watch_params =
            kubernetes_rs_apiserver_handlers_core::watch::watch_params_from_query(&params);
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_converted::<
            MutatingWebhookConfiguration,
        >(
            state,
            auth_ctx,
            "mutatingwebhookconfigurations",
            "admissionregistration.k8s.io",
            watch_params, kubernetes_rs_apiserver_handlers_core::watch::decoding_converter(
crate::registry::admissionregistration::webhookconfiguration::mutating::convert_to_internal,
), None)
        .await;
    }

    debug!("Listing MutatingWebhookConfigurations");

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "mutatingwebhookconfigurations")
        .with_api_group("admissionregistration.k8s.io");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    let prefix = build_prefix("mutatingwebhookconfigurations", None);
    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let mut configs = kubernetes_rs_apiserver_core::list_options::list_items::<
        MutatingWebhookConfiguration,
        _,
    >(&*state.storage, &prefix, &params)
    .await?;
    // The storage codec defaults every object it decodes (#6087).
    configs.iter_mut().for_each(mutating::convert_to_internal);

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut configs,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new(
            "admissionregistration.k8s.io",
            "v1",
            "MutatingWebhookConfiguration",
        ),
    )?;

    let mut list = List::new(
        "MutatingWebhookConfigurationList",
        "admissionregistration.k8s.io/v1",
        configs,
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
    Ok(
        kubernetes_rs_apiserver_endpoints::endpoints::handlers::negotiate(
            &headers,
            kubernetes_rs_apiserver_core::audit::json_response(list).into_response(),
        )
        .await,
    )
}
