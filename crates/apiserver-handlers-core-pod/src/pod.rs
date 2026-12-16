//! Pod endpoints.
//!
//! Writes go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the Pod strategies
//! ([`kubernetes_rs_apiserver_registry_core::pod`]) — upstream's
//! `pkg/registry/core/pod/storage` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go`. The admission the
//! pod handlers used to run inline is the in-tree chain of
//! [`kubernetes_rs_apiserver_endpoints::endpoints::handlers::Admission`]. Lists and watches are still
//! served here directly; `/eviction` keeps its own handler.

use axum::{
    body::Bytes,
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    Extension,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry::rest::{RequestContext, RestStorage};
use kubernetes_rs_apiserver_registry_core::pod;
use kubernetes_rs_common::{
    admission::{GroupVersionKind, GroupVersionResource},
    authz::{Decision, RequestAttributes},
    dump::decode_request_body,
    resources::{Binding, Pod},
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::build_prefix;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

/// The Pod `RequestScope`: `v1` `Pod` served as `pods` (or one of its
/// subresources), backed by `pod.NewStorage`'s stores.
fn scope(state: &ApiServerState, subresource: Option<&'static str>) -> RequestScope<Pod> {
    let store: Box<dyn RestStorage<Pod>> = match subresource {
        Some("ephemeralcontainers") => {
            Box::new(pod::new_ephemeral_containers_store(state.storage.clone()))
        }
        Some("resize") => Box::new(pod::new_resize_store(state.storage.clone())),
        Some("status") => Box::new(pod::new_status_store(state.storage.clone())),
        // `BindingREST` is not a `RestStorage<Pod>`; `create_binding` builds
        // its own. The scope only names the resource for authorization.
        _ => Box::new(pod::new_store(state.storage.clone())),
    };
    RequestScope {
        kind: GroupVersionKind {
            group: String::new(),
            version: "v1".to_string(),
            kind: "Pod".to_string(),
        },
        resource: GroupVersionResource {
            group: String::new(),
            version: "v1".to_string(),
            resource: "pods".to_string(),
        },
        subresource,
        store,
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<Pod>),
        convert_to_internal: Some(pod::convert_to_internal),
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

/// Attach the opt-in so the response middleware emits a native protobuf
/// envelope when the client negotiates `application/vnd.kubernetes.protobuf`.
/// The native encoder (`kubernetes_rs_apiserver_core::response::NativePodProtoEncoder`) writes real
/// protobuf derived from `crate::protobuf::PROTO_REGISTRY`, which is what
/// client-go's typed decoder needs (it never consults `Unknown.contentType`).
fn with_proto_opt_in(mut resp: Response) -> Response {
    resp.extensions_mut()
        .insert(kubernetes_rs_apiserver_core::response::NativeProtoOptIn::pod());
    resp
}

pub async fn create(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Creating pod in namespace {}", namespace);
    let resp = endpoints::create_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await?;
    Ok(with_proto_opt_in(resp))
}

pub async fn get(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    debug!("Getting pod: {}/{}", namespace, name);
    let resp = endpoints::get_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await?;
    Ok(with_proto_opt_in(resp))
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
        &scope(&state, None),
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
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

pub async fn delete_pod(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_resource(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

pub async fn deletecollection_pods(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::delete_collection(
        &state,
        &scope(&state, None),
        &auth_ctx.user,
        Some(&namespace),
        &params,
        &body,
    )
    .await
}

/// GET `/ephemeralcontainers`: `EphemeralContainersREST.Get` is the store's.
pub async fn get_ephemeralcontainers(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, Some("ephemeralcontainers")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

/// PUT `/ephemeralcontainers`: `EphemeralContainersREST.Update`.
pub async fn update_ephemeralcontainers(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, Some("ephemeralcontainers")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

/// PATCH `/ephemeralcontainers`: a patch into `EphemeralContainersREST.Update`.
pub async fn patch_ephemeralcontainers(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, Some("ephemeralcontainers")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

/// GET `/resize`: `ResizeREST.Get` is the store's.
pub async fn get_resize(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, Some("resize")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

/// PUT `/resize`: `ResizeREST.Update` (storage.go).
pub async fn update_resize(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, Some("resize")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

/// PATCH `/resize`: a patch into `ResizeREST.Update`.
pub async fn patch_resize(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, Some("resize")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

/// GET `/status`: `StatusREST.Get` is the store's (storage.go).
pub async fn get_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    endpoints::get_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
    )
    .await
}

/// PUT `/status`: `StatusREST.Update` (storage.go).
pub async fn update_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    endpoints::update_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        &body,
    )
    .await
}

/// PATCH `/status`: a patch into `StatusREST.Update`.
pub async fn patch_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    endpoints::patch_resource(
        &state,
        &scope(&state, Some("status")),
        &auth_ctx.user,
        Some(&namespace),
        &name,
        &params,
        patch_content_type(&headers),
        &body,
    )
    .await
}

/// POST `/binding`: `BindingREST.Create` as a named create
/// (`handlers.CreateNamedResource`, create.go, over a `Binding`).
pub async fn create_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    create_binding_for(state, auth_ctx, namespace, Some(name), params, body).await
}

/// POST `/api/v1/namespaces/{namespace}/bindings`: `LegacyBindingREST.Create`
/// (pkg/registry/core/pod/storage/storage.go:341-348), a plain create
/// (`handlers.CreateResource`) of a `Binding` on the `bindings` resource, which
/// takes the pod's name from the object's metadata and delegates to the same
/// `BindingREST.Create` as `pods/{name}/binding`.
pub async fn create_legacy_binding(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    create_binding_for(state, auth_ctx, namespace, None, params, body).await
}

/// `name` is the URL's pod name for `pods/{name}/binding`; `None` is the legacy
/// `bindings` resource, whose request has no name (the authorizer sees none and
/// the audit ref has none) and whose pod is `binding.metadata.name`.
async fn create_binding_for(
    state: Arc<ApiServerState>,
    auth_ctx: AuthContext,
    namespace: String,
    name: Option<String>,
    params: HashMap<String, String>,
    body: Bytes,
) -> Result<Response> {
    use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::{
        Admission, CreateValidation, OperationOptions,
    };
    use kubernetes_rs_common::admission::Operation;

    let legacy = name.is_none();
    info!(
        "Creating binding for pod {}/{}",
        namespace,
        name.as_deref().unwrap_or("(from body)")
    );
    let mut scope = scope(&state, Some("binding"));
    if legacy {
        // The legacy storage is registered as the `bindings` resource
        // (installer.go: `"bindings": podStorage.LegacyBinding`), not as a
        // subresource of pods.
        scope.resource.resource = "bindings".to_string();
        scope.subresource = None;
    }
    endpoints::authorize(
        &state,
        &auth_ctx.user,
        "create",
        &scope.resource,
        scope.subresource,
        Some(&namespace),
        name.as_deref(),
    )
    .await?;

    let options =
        kubernetes_rs_apiserver_endpoints::endpoints::handlers::create::checked_create_options(
            &params,
        )?;
    let dry_run = endpoints::is_dry_run(options.dry_run.as_deref());

    let mut binding: Binding = decode_request_body(&body)?;
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &binding,
        (
            &scope.resource.group,
            &scope.resource.version,
            &scope.resource.resource,
        ),
        scope.subresource,
    );
    // `CreateNamedResource` (create.go:119-140): the strict serializer is used
    // for Warn (the default, `fieldValidation("")`) and Strict; Warn turns the
    // strict decoding errors into warnings, Strict rejects them.
    let decode_warnings = kubernetes_rs_apiserver_defaults::validation::validate_strict_fields(
        &params, &body, &binding,
    )?;
    // create.go:165-180: system fields are wiped unless the storage is a
    // `SubresourceObjectMetaPreserver` serving a subresource. `BindingREST`
    // (pods/binding) is, and keeps the UID and resourceVersion as the pod's
    // preconditions (storage.go:207-212); `LegacyBindingREST` is neither a
    // preserver nor a subresource, so its UID, creationTimestamp and deletion
    // fields are cleared (`WipeObjectMetaSystemFields`, rest/meta.go:30-36;
    // resourceVersion is left, so it stays a precondition).
    if legacy {
        kubernetes_rs_apiserver_registry::rest::wipe_object_meta_system_fields(
            &mut binding.metadata,
        );
    }
    // create.go:175: the object's namespace defaults to the request's, and a
    // different one is a 400, before admission sees the object.
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        Some(&namespace),
        &mut binding.metadata,
    )?;
    // `LegacyBindingREST.Create`: the pod is the Binding's own name.
    let name = name.unwrap_or_else(|| binding.metadata.name.clone());
    let ctx = RequestContext::new(Some(&namespace)).with_user(&auth_ctx.user);
    let ctx = if legacy { ctx } else { ctx.with_name(&name) };
    for warning in decode_warnings {
        ctx.add_warning(warning);
    }
    // `CreateNamedResource` (create.go): mutating admission on the Binding,
    // then the storage's create with validating admission as its callback.
    // The in-tree `PodTopologyLabels` plugin is among the mutators
    // (`admitBinding`), so it runs on the Binding first.
    admit_binding_topology_labels(&state, &mut binding).await?;
    let kind = GroupVersionKind {
        group: String::new(),
        version: "v1".to_string(),
        kind: "Binding".to_string(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &scope.resource,
        subresource: scope.subresource,
        namespace: Some(&namespace),
        user: &auth_ctx.user,
        dry_run,
        forbid_create: false,
        options: OperationOptions::write(
            options.dry_run.clone(),
            options.field_manager.clone(),
            options.field_validation.clone(),
        ),
    };
    let binding = admission.admit(Operation::Create, binding, None).await?;
    let validation = CreateValidation {
        admission: &admission,
        authorize_create: false,
    };
    pod::BindingRest::new(state.storage.clone())
        .create(&ctx, &name, &binding, Some(&validation), dry_run)
        .await?;
    Ok(endpoints::respond(
        axum::http::StatusCode::CREATED,
        &kubernetes_rs_common::Status::success(),
        &ctx,
    ))
}

/// POST `/eviction`: `EvictionREST.Create` as a named create
/// (`handlers.CreateNamedResource`, create.go, over a `policy/v1` `Eviction`).
pub async fn create_eviction(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((namespace, name)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    use kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::{
        Admission, CreateValidation, OperationOptions,
    };
    use kubernetes_rs_common::admission::Operation;
    use kubernetes_rs_common::resources::Eviction;
    use kubernetes_rs_common::Error;

    info!("Creating eviction for pod {}/{}", namespace, name);
    let scope = scope(&state, Some("eviction"));
    endpoints::authorize(
        &state,
        &auth_ctx.user,
        "create",
        &scope.resource,
        scope.subresource,
        Some(&namespace),
        Some(&name),
    )
    .await?;

    let options =
        kubernetes_rs_apiserver_endpoints::endpoints::handlers::create::checked_create_options(
            &params,
        )?;
    let dry_run = endpoints::is_dry_run(options.dry_run.as_deref());

    // `EvictionREST.AcceptsGroupVersion` (eviction.go:87-95): both policy/v1
    // and policy/v1beta1 bodies are acceptable.
    let value: serde_json::Value = serde_json::from_slice(&body).map_err(|_| {
        decode_request_body::<Eviction>(&body)
            .err()
            .unwrap_or_else(|| Error::BadRequest("the request body is not valid JSON".to_string()))
    })?;
    if let Some(api_version) = value
        .get("apiVersion")
        .and_then(|v| v.as_str())
        .filter(|v| !v.is_empty())
    {
        if api_version != "policy/v1" && api_version != "policy/v1beta1" {
            return Err(Error::BadRequest(format!(
                "the API version in the data ({api_version}) does not match the expected API version (policy/v1)"
            )));
        }
    }
    let mut eviction: Eviction = decode_request_body(&body)?;
    if eviction.type_meta.kind.is_empty() {
        eviction.type_meta.kind = "Eviction".to_string();
    }
    if eviction.type_meta.api_version.is_empty() {
        eviction.type_meta.api_version = "policy/v1".to_string();
    }
    // create.go:161: `audit.LogRequestObject`, once the body is decoded.
    kubernetes_rs_apiserver_core::audit::log_request_object(
        &eviction,
        (
            &scope.resource.group,
            &scope.resource.version,
            &scope.resource.resource,
        ),
        scope.subresource,
    );

    let ctx = RequestContext::new(Some(&namespace))
        .with_user(&auth_ctx.user)
        .with_name(&name)
        .with_group_version("policy", "v1");
    kubernetes_rs_apiserver_registry::rest::ensure_object_namespace_matches_request_namespace(
        Some(&namespace),
        &mut eviction.metadata,
    )?;

    let kind = GroupVersionKind {
        group: "policy".to_string(),
        version: "v1".to_string(),
        kind: "Eviction".to_string(),
    };
    let admission = Admission {
        state: &state,
        kind: &kind,
        resource: &scope.resource,
        subresource: scope.subresource,
        namespace: Some(&namespace),
        user: &auth_ctx.user,
        dry_run,
        forbid_create: false,
        options: OperationOptions::write(
            options.dry_run.clone(),
            options.field_manager.clone(),
            options.field_validation.clone(),
        ),
    };
    // Mutating admission, then the storage's create with validating
    // admission as its callback (create.go:202-209).
    let eviction = admission.admit(Operation::Create, eviction, None).await?;
    let validation = CreateValidation {
        admission: &admission,
        authorize_create: false,
    };
    let status = pod::new_eviction_rest(state.storage.clone())
        .create(&ctx, &name, eviction, Some(&validation), &options)
        .await?;

    // create.go:227-231: a result `Status` without a code is a 201; one with
    // a code (the 500 for a pod under several budgets) is written as it is.
    let code = status.code.unwrap_or(201);
    let mut status = status;
    status.code = Some(code);
    Ok(endpoints::respond(
        axum::http::StatusCode::from_u16(code)
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR),
        &status,
        &ctx,
    ))
}

/// `podtopologylabels.Plugin.admitBinding`
/// (plugin/pkg/admission/podtopologylabels/admission.go): the node's
/// topology labels go onto the Binding, and `BindingREST` copies them to the
/// pod. Gated by `PodTopologyLabelsAdmission`; a node that is not there is
/// ignored, "to avoid risking breaking compatibility/behaviour".
async fn admit_binding_topology_labels(
    state: &ApiServerState,
    binding: &mut Binding,
) -> Result<()> {
    use kubernetes_rs_common::feature_gates::{enabled, Feature};
    if !kubernetes_rs_apiserver_admission::plugins::enabled("PodTopologyLabels")
        || !enabled(Feature::PodTopologyLabelsAdmission)
    {
        return Ok(());
    }
    // other fields are not set by the default scheduler for the binding
    // target, so only check the Kind.
    if binding.target.kind.as_deref() != Some("Node") {
        return Ok(());
    }
    let labels = kubernetes_rs_apiserver_endpoints::endpoints::handlers::admission::topology_labels_for_node_name(
        &*state.storage,
        &binding.target.name,
    )
    .await?;
    if !labels.is_empty() {
        binding
            .metadata
            .labels
            .get_or_insert_with(Default::default)
            .extend(labels);
    }
    Ok(())
}

pub async fn list(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        info!("Starting watch for pods in namespace: {}", namespace);
        // Parse WatchParams from the query parameters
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
        return kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced::<Pod>(
            state,
            auth_ctx,
            namespace,
            "pods",
            "",
            watch_params,
        )
        .await;
    }

    debug!("Listing pods in namespace: {}", namespace);

    // Check authorization
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "pods")
        .with_namespace(&namespace)
        .with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    // ValidateListOptions + the resourceVersion floor (#2224).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let prefix = build_prefix("pods", Some(&namespace));
    let mut pods: Vec<Pod> =
        kubernetes_rs_apiserver_core::list_options::list_items(&*state.storage, &prefix, &params)
            .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut pods,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
    )?;

    // Deterministic sort by (namespace, name) so `?continue` chains are
    // stable regardless of underlying storage iteration order. The offset
    // helper below relies on a total, repeatable order across pages.
    pods.sort_by(|a, b| {
        a.metadata
            .namespace
            .cmp(&b.metadata.namespace)
            .then_with(|| a.metadata.name.cmp(&b.metadata.name))
    });

    // Parse pagination parameters
    let limit = params.get("limit").and_then(|l| l.parse::<i64>().ok());
    let continue_token = params.get("continue").cloned();

    let pagination_params = kubernetes_rs_common::PaginationParams {
        limit,
        continue_token,
    };

    // Use the current etcd revision as the list resourceVersion.
    // K8s returns the etcd revision at the time of the LIST, not the max item RV.
    // This ensures LIST+WATCH consistency AND that successive lists have different RVs.
    // The list RV must never fall below an item this same list returns.
    // Upstream gets both from one etcd range response; here the store
    // revision and the items are read separately, so take the max (#1825).
    let resource_version = kubernetes_rs_apiserver_core::list_options::list_resource_version(
        &state.storage,
        &params,
        &pods,
    )
    .await;

    // Apply pagination
    let paginated = match kubernetes_rs_common::paginate(pods, pagination_params, &resource_version)
    {
        Ok(p) => p,
        Err(e) => {
            if e.message.contains("410 Gone") {
                let mut status = kubernetes_rs_common::Status::failure(&e.message, "Expired", 410);
                if let Some(token) = e.fresh_continue_token {
                    status.metadata = Some(kubernetes_rs_common::ListMeta {
                        resource_version: Some(resource_version),
                        continue_token: Some(token),
                        remaining_item_count: None,
                    });
                }
                return Ok((
                    axum::http::StatusCode::GONE,
                    kubernetes_rs_apiserver_core::audit::json_response(status),
                )
                    .into_response());
            }
            return Err(kubernetes_rs_common::Error::InvalidResource(e.message));
        }
    };

    // Check if table format is requested
    let accept = headers.get("accept").and_then(|v| v.to_str().ok());
    if kubernetes_rs_middleware::table::wants_table(accept) {
        let table = kubernetes_rs_middleware::table::pods_table(
            paginated.items,
            Some(resource_version.clone()),
        );
        return Ok(kubernetes_rs_apiserver_core::audit::json_response(table).into_response());
    }

    // Wrap in proper List object with pagination metadata
    let mut list = List::new("PodList", "v1", paginated.items);
    list.metadata.continue_token = paginated.continue_token;
    list.metadata.remaining_item_count = paginated.remaining_item_count;
    list.metadata.resource_version = Some(paginated.resource_version);

    // Attach the PodList opt-in so the response middleware emits a native
    // protobuf envelope when the client negotiates
    // `application/vnd.kubernetes.protobuf`. See `build_pod_response` for
    // the encoder rationale.
    let mut resp = kubernetes_rs_apiserver_core::audit::json_response(list).into_response();
    resp.extensions_mut()
        .insert(kubernetes_rs_apiserver_core::response::NativeProtoOptIn::pod_list());
    Ok(resp)
}

/// List all pods across all namespaces
pub async fn list_all_pods(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    headers: HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<axum::response::Response> {
    // Check if this is a watch request
    if params
        .get("watch")
        .and_then(|v| kubernetes_rs_apiserver_handlers_core::watch::parse_k8s_bool(v))
        .unwrap_or(false)
    {
        info!("Watch request for all pods");
        // Parse WatchParams from the query parameters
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
        return kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped::<Pod>(
            state,
            auth_ctx,
            "pods",
            "",
            watch_params,
        )
        .await;
    }

    debug!("Listing all pods");

    // Check authorization (cluster-wide list)
    let attrs = RequestAttributes::new(auth_ctx.user, "list", "pods").with_api_group("");

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    // ValidateListOptions + the resourceVersion floor (#2224).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    let prefix = build_prefix("pods", None);
    let mut pods = kubernetes_rs_apiserver_core::list_options::list_items::<Pod, _>(
        &*state.storage,
        &prefix,
        &params,
    )
    .await?;

    // Apply field and label selector filtering
    kubernetes_rs_apiserver_defaults::filtering::apply_selectors(
        &mut pods,
        &params,
        kubernetes_rs_common::field_label::ResourceType::new("", "v1", "Pod"),
    )?;

    // Deterministic sort by (namespace, name) so `?continue` chains are
    // stable regardless of underlying storage iteration order. The offset
    // helper below relies on a total, repeatable order across pages.
    pods.sort_by(|a, b| {
        a.metadata
            .namespace
            .cmp(&b.metadata.namespace)
            .then_with(|| a.metadata.name.cmp(&b.metadata.name))
    });

    // Parse pagination parameters
    let limit = params.get("limit").and_then(|l| l.parse::<i64>().ok());
    let continue_token = params.get("continue").cloned();

    let pagination_params = kubernetes_rs_common::PaginationParams {
        limit,
        continue_token,
    };

    // The list RV must never fall below an item this same list returns.
    // Upstream gets both from one etcd range response; here the store
    // revision and the items are read separately, so take the max (#1825).
    let resource_version = kubernetes_rs_apiserver_core::list_options::list_resource_version(
        &state.storage,
        &params,
        &pods,
    )
    .await;

    // Apply pagination
    let paginated = match kubernetes_rs_common::paginate(pods, pagination_params, &resource_version)
    {
        Ok(p) => p,
        Err(e) => {
            if e.message.contains("410 Gone") {
                let mut status = kubernetes_rs_common::Status::failure(&e.message, "Expired", 410);
                if let Some(token) = e.fresh_continue_token {
                    status.metadata = Some(kubernetes_rs_common::ListMeta {
                        resource_version: Some(resource_version),
                        continue_token: Some(token),
                        remaining_item_count: None,
                    });
                }
                return Ok((
                    axum::http::StatusCode::GONE,
                    kubernetes_rs_apiserver_core::audit::json_response(status),
                )
                    .into_response());
            }
            return Err(kubernetes_rs_common::Error::InvalidResource(e.message));
        }
    };

    // Check if table format is requested
    let accept = headers.get("accept").and_then(|v| v.to_str().ok());
    if kubernetes_rs_middleware::table::wants_table(accept) {
        let table = kubernetes_rs_middleware::table::pods_table(
            paginated.items,
            Some(resource_version.clone()),
        );
        return Ok(kubernetes_rs_apiserver_core::audit::json_response(table).into_response());
    }

    // Wrap in proper List object with pagination metadata
    let mut list = List::new("PodList", "v1", paginated.items);
    list.metadata.continue_token = paginated.continue_token;
    list.metadata.remaining_item_count = paginated.remaining_item_count;
    list.metadata.resource_version = Some(paginated.resource_version);

    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}
