//! Custom Resource (CR) API handlers for dynamically created CRDs
//!
//! Create, get, update, patch, delete, deletecollection and the `/status`
//! subresource go through the generic endpoint handlers and
//! [`kubernetes_rs_apiserver_registry::generic::Store`] with the custom resource strategies
//! ([`kubernetes_rs_apiserver_registry_apiextensions::customresource`]) — the
//! apiextensions-apiserver's `pkg/registry/customresource` wired into
//! `endpoints/handlers/{create,update,patch,delete}.go` by
//! `pkg/apiserver/customresource_handler.go`. Lists, watches and `/scale` are
//! still served here directly.

use axum::response::IntoResponse;
use axum::{
    body::Bytes,
    extract::{Path, State},
    response::Response,
    Extension, Json,
};
use kubernetes_rs_apiserver_endpoints::endpoints::handlers::{self as endpoints, RequestScope};
use kubernetes_rs_apiserver_endpoints::state::ApiServerState;
use kubernetes_rs_apiserver_registry_apiextensions::controllers::{
    find_crd_condition, ESTABLISHED, NAMES_ACCEPTED, TERMINATING,
};
use kubernetes_rs_apiserver_registry_apiextensions::customresource::{
    new_scale_rest, CustomResourceRest, StrictMode,
};
use kubernetes_rs_common::admission::{GroupVersionKind, GroupVersionResource};
use kubernetes_rs_common::{
    authz::{Decision, RequestAttributes},
    resources::{CustomResource, CustomResourceDefinition, Scale},
    List, Result,
};
use kubernetes_rs_middleware::AuthContext;
use kubernetes_rs_storage::{build_key, build_prefix, Storage};
use kubernetes_rs_validation::crd::is_crd_condition_true;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};

pub use kubernetes_rs_apiserver_registry_apiextensions::crd_schema::{
    apply_schema_defaults, has_cel_rules, serving_structural_schema, validate_custom_resource,
    validate_custom_resource_phase, validate_custom_resource_with_old,
    validate_field_selector_paths, CrPhase,
};

/// The CRD serving `plural.group` at `version`, or `NotFound`: upstream's
/// `crdHandler.ServeHTTP` answers a request for a CRD that is missing, whose
/// version is not served, or whose `/status` is not enabled with a 404
/// (customresource_handler.go:299-352).
async fn serving_crd(
    state: &ApiServerState,
    group: &str,
    version: &str,
    plural: &str,
    subresource: Option<&str>,
) -> Result<Arc<CustomResourceDefinition>> {
    let crd = get_crd_for_resource(state, &format!("{plural}.{group}"))
        .await
        .map_err(|_| serving_not_found())?;
    check_serving(&crd, version, subresource)?;
    Ok(Arc::new(crd))
}

fn serving_not_found() -> kubernetes_rs_common::Error {
    kubernetes_rs_common::Error::NotFound(
        "the server could not find the requested resource".to_string(),
    )
}

/// The version/subresource/condition gates of `crdHandler.ServeHTTP`
/// (customresource_handler.go:283-293 and :299-352).
pub fn check_serving(
    crd: &CustomResourceDefinition,
    version: &str,
    subresource: Option<&str>,
) -> Result<()> {
    let served = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .ok_or_else(serving_not_found)?;
    if !served.served {
        return Err(serving_not_found());
    }
    if subresource == Some("status")
        && !served
            .subresources
            .as_ref()
            .is_some_and(|s| s.status.is_some())
    {
        return Err(serving_not_found());
    }
    // customresource_handler.go:288-293 — "There is a small chance that a CRD
    // is being served because NamesAccepted condition is true, but it becomes
    // 'unserved' because another names update leads to a conflict and
    // EstablishingController wasn't fast enough to put the CRD into the
    // Established condition. We accept this as the problem is small and
    // self-healing."
    //
    //   if !apiextensionshelpers.IsCRDConditionTrue(crd, apiextensionsv1.NamesAccepted) &&
    //       !apiextensionshelpers.IsCRDConditionTrue(crd, apiextensionsv1.Established) {
    //       r.delegate.ServeHTTP(w, req)   // -> 404
    //       return
    //   }
    if !is_crd_condition_true(crd, NAMES_ACCEPTED) && !is_crd_condition_true(crd, ESTABLISHED) {
        return Err(serving_not_found());
    }
    Ok(())
}

/// customresource_handler.go:381-387, the `create` verb: a CRD whose
/// Established condition transitioned under two seconds ago holds the create
/// for two seconds, so a follow-up get/update/delete served by an apiserver
/// that has not yet observed Established does not 404.
///
///   justCreated := time.Since(apiextensionshelpers.FindCRDCondition(crd, apiextensionsv1.Established).LastTransitionTime.Time) < 2*time.Second
///   if justCreated {
///       time.Sleep(2 * time.Second)
///   }
fn just_created(crd: &CustomResourceDefinition) -> bool {
    find_crd_condition(crd, ESTABLISHED)
        .and_then(|c| c.last_transition_time.as_deref())
        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
        .is_some_and(|t| chrono::Utc::now().signed_duration_since(t) < chrono::Duration::seconds(2))
}

/// The `RequestScope` of a custom resource (or its `/status`) at one served
/// version, built from the CRD the way `getOrCreateServingInfoFor` builds the
/// per-version serving info (customresource_handler.go:700-1000).
fn scope(
    state: &ApiServerState,
    crd: &Arc<CustomResourceDefinition>,
    version: &str,
    subresource: Option<&'static str>,
    strict: StrictMode,
) -> RequestScope<CustomResource> {
    let group = crd.spec.group.clone();
    RequestScope {
        kind: GroupVersionKind {
            group: group.clone(),
            version: version.to_string(),
            kind: crd.spec.names.kind.clone(),
        },
        resource: GroupVersionResource {
            group,
            version: version.to_string(),
            resource: crd.spec.names.plural.clone(),
        },
        subresource,
        store: Box::new(CustomResourceRest::new(
            state.storage.clone(),
            crd.clone(),
            version,
            subresource.is_some(),
            strict,
        )),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<CustomResource>),
        convert_to_internal: None,
        patch_conversion: None,
        // customresource_handler.go:388-401: `terminating :=
        // IsCRDConditionTrue(crd, Terminating)` wraps the `create` and
        // `patch` verbs' admission in `forbidCreateAdmission`; `update` and
        // the rest use `r.admission` as is. The Update handler builds its own
        // admission and ignores this flag, as upstream's does.
        forbid_create: is_crd_condition_true(crd, TERMINATING),
    }
}

/// Which strict verdict a `fieldValidation=Strict` request gets.
///
/// Only a server-side apply reports the typed conversion's
/// `.path: field not declared in schema` (fieldmanager's `Apply`,
/// patch.go:500-543; test/e2e/apimachinery/field_validation.go:458-461,
/// :607-610). Every other PATCH type (JSON, merge, strategic) strict-decodes
/// the patched object (patch.go:331-363, :750-783) and so reports the
/// `StrictDecodingError` of the pruner's paths, as a create does.
fn strict_mode(params: &HashMap<String, String>, apply_patch: bool) -> StrictMode {
    match params.get("fieldValidation").map(String::as_str) {
        Some("Strict") if apply_patch => StrictMode::Patch,
        Some("Strict") => StrictMode::Write,
        _ => StrictMode::Off,
    }
}

/// Whether a PATCH content type is server-side apply (`types.ApplyPatchType`).
fn is_apply_patch(content_type: &str) -> bool {
    content_type
        .split(';')
        .next()
        .is_some_and(|t| t.trim() == "application/apply-patch+yaml")
}

/// The patch type of a PATCH. The content-type middleware moves a JSON patch
/// type to `x-original-content-type` so the body extracts as JSON.
fn patch_content_type(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-original-content-type")
        .or_else(|| headers.get(axum::http::header::CONTENT_TYPE))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

fn query_params(uri: &axum::http::Uri) -> HashMap<String, String> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default()
}

/// Create a new custom resource instance
pub async fn create_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace)): Path<(String, String, String, Option<String>)>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Creating custom resource {group}/{version}/{plural}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    if just_created(&crd) {
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
    endpoints::create_resource(
        &state,
        &scope(&state, &crd, &version, None, strict_mode(&params, false)),
        &auth_ctx.user,
        namespace.as_deref(),
        &params,
        &body,
    )
    .await
}

/// Get a specific custom resource instance
pub async fn get_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    headers: axum::http::HeaderMap,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    info!("Getting custom resource {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    let resp = endpoints::get_resource(
        &state,
        &scope(&state, &crd, &version, None, StrictMode::Off),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
    )
    .await?;
    if !requests_table(&headers) {
        return Ok(resp);
    }
    table_response(&crd, &version, resp).await
}

/// Whether the request negotiated `as=Table` — the only case the CRD's
/// printer columns matter. Every other Accept keeps the pre-existing path.
fn requests_table(headers: &axum::http::HeaderMap) -> bool {
    let accept = headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok());
    kubernetes_rs_middleware::table::wants_table(accept)
}

/// `tableconvertor.New(getColumnsForVersion(crd, version))` +
/// `ConvertToTable` (customresource_handler.go:843-851) applied to a
/// successful JSON response. A response that is not a 200 JSON document (an
/// error Status, a non-JSON encoding) is passed through untouched. The
/// middleware passes a body that is already a Table through verbatim.
async fn table_response(
    crd: &CustomResourceDefinition,
    version: &str,
    resp: Response,
) -> Result<Response> {
    use kubernetes_rs_apiserver_registry_apiextensions::tableconvertor::{
        columns_for_version, TableConvertor,
    };
    let is_json = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("application/json"));
    if resp.status() != axum::http::StatusCode::OK || !is_json {
        return Ok(resp);
    }
    let (parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|e| kubernetes_rs_common::Error::Internal(e.to_string()))?;
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Ok(Response::from_parts(parts, axum::body::Body::from(bytes)));
    };
    let Some(columns) = columns_for_version(crd, version) else {
        return Ok(Response::from_parts(parts, axum::body::Body::from(bytes)));
    };
    // An unparsable printer column is logged and the convertor built so far is
    // served (customresource_handler.go:848-851).
    let (convertor, err) = TableConvertor::new(&columns);
    if let Some(err) = err {
        debug!(
            "The CRD for {} has an invalid printer specification, falling back to default printing: {err}",
            crd.spec.names.kind
        );
    }
    // `TableOptions.NoHeaders` is `json:"-"` (apimachinery
    // pkg/apis/meta/v1/types.go:1539-1541): a request cannot set it. Only
    // `watchEmbeddedEncoder.doEncode` (apiserver pkg/endpoints/handlers/
    // response.go:91-92) does, which the watch path handles.
    let table = convertor.convert_to_table(&value, false);
    let mut out = Json(table).into_response();
    for (k, v) in parts.headers.iter() {
        if k != axum::http::header::CONTENT_TYPE && k != axum::http::header::CONTENT_LENGTH {
            out.headers_mut().append(k.clone(), v.clone());
        }
    }
    Ok(out)
}

/// List custom resource instances
pub async fn list_custom_resources(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace)): Path<(String, String, String, Option<String>)>,
    headers: axum::http::HeaderMap,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> Result<Response> {
    debug!("Listing custom resources {}/{}/{}", group, version, plural);

    // Find the CRD for this resource type
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;

    // Check authorization
    let attrs = if let Some(ref ns) = namespace {
        RequestAttributes::new(auth_ctx.user.clone(), "list", &plural)
            .with_api_group(&group)
            .with_namespace(ns)
    } else {
        RequestAttributes::new(auth_ctx.user, "list", &plural).with_api_group(&group)
    };

    match state.authorizer.authorize(&attrs).await? {
        Decision::Allow => {}
        Decision::Deny(reason) => {
            return Err(kubernetes_rs_common::Error::Forbidden(reason));
        }
    }

    // Reject field selectors that target paths the CRD version did not
    // expose via `x-kubernetes-selectable-fields`. Upstream K8s only allows
    // `metadata.name` / `metadata.namespace` plus the explicitly declared
    // selectable paths.
    if let Some(fs) = params.get("fieldSelector").filter(|s| !s.is_empty()) {
        validate_field_selector_paths(&crd, &version, fs)?;
    }

    // Build storage prefix
    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);
    let prefix = if let Some(ref ns) = namespace {
        build_prefix(&resource_type, Some(ns))
    } else {
        build_prefix(&resource_type, None)
    };

    // ValidateListOptions + the resourceVersion floor (#2683).
    kubernetes_rs_apiserver_core::list_options::prepare_list(&*state.storage, &params).await?;

    // The storage codec drops a malformed root `metadata` field before the
    // typed decode (#3468).
    let mut crs: Vec<CustomResource> = kubernetes_rs_apiserver_core::list_options::list_items::<
        serde_json::Value,
        _,
    >(&*state.storage, &prefix, &params)
    .await?
    .into_iter()
    .map(|mut value| {
        kubernetes_rs_apiserver_registry_apiextensions::customresource::drop_invalid_root_metadata(
            &mut value,
        );
        serde_json::from_value(value).map_err(kubernetes_rs_common::Error::Serialization)
    })
    .collect::<kubernetes_rs_common::Result<_>>()?;

    // Apply schema defaults on read (K8s "defaulting on read")
    let strategy = kubernetes_rs_apiserver_registry_apiextensions::customresource::Strategy::new(
        std::sync::Arc::new((*crd).clone()),
        &version,
    );
    for cr in &mut crs {
        strategy.decode_stored(cr);
        apply_schema_defaults(&crd, &version, cr);
    }

    // Convert any CR whose stored version differs from the request version.
    // `convert_custom_resources` batches Webhook calls into a single
    // ConversionReview round-trip (mirrors upstream non-homogeneous list path).
    crs = kubernetes_rs_apiserver_registry_apiextensions::conversion::convert_custom_resources(
        &crd,
        crs,
        &version,
        &state.storage,
    )
    .await?;

    // Filter by field selector (e.g. spec.color=red, driven by the version's
    // x-kubernetes-selectable-fields) and label selector. The shared helper
    // serialises each CR exactly once. Runs AFTER conversion so the selector
    // sees the requested-version field layout.
    kubernetes_rs_apiserver_defaults::filtering::apply_custom_resource_selectors(
        &mut crs, &params,
    )?;

    // The list envelope MUST carry the typed list kind + the CRD's
    // group/version (e.g. CertificateList / cert-manager.io/v1), not the
    // generic ("List","v1"). A typed client (controller-runtime, cert-manager)
    // decodes a LIST against its registered scheme; "List"/"v1" isn't
    // registered there, so the list fails ("no kind \"List\" is registered for
    // version \"v1\"") and the informer never populates.
    let list_kind = crd
        .spec
        .names
        .list_kind
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("{}List", crd.spec.names.kind));
    let list_api_version = format!("{group}/{version}");
    let mut list = List::new(&list_kind, &list_api_version, crs);
    list.metadata.resource_version = Some(
        kubernetes_rs_apiserver_core::list_options::list_resource_version(
            &state.storage,
            &params,
            &list.items,
        )
        .await,
    );
    if requests_table(&headers) {
        let resp = kubernetes_rs_apiserver_core::audit::json_response(list).into_response();
        return table_response(&crd, &version, resp).await;
    }
    Ok(kubernetes_rs_apiserver_core::audit::json_response(list).into_response())
}

/// DELETE on a custom-resource collection (`deletecollection`).
///
/// The dynamic client's `DeleteCollection` (used by the
/// `CustomResourceFieldSelectors` conformance test) issues
/// `DELETE /apis/{group}/{version}/namespaces/{ns}/{plural}?fieldSelector=...`.
/// `CustomResourceRest::delete_collection` runs LIST's pipeline (selectable
/// paths -> default -> convert -> label/field selectors) so a field selector
/// on a non-storage version selects against the requested version's layout.
// Called directly by the CRD fallback rather than routed, so the request parts
// arrive as plain arguments instead of extractors.
#[allow(clippy::too_many_arguments)]
pub async fn deletecollection_custom_resources(
    state: Arc<ApiServerState>,
    auth_ctx: AuthContext,
    group: String,
    version: String,
    plural: String,
    namespace: Option<String>,
    params: HashMap<String, String>,
    body: Bytes,
) -> Result<Response> {
    info!(
        "DeleteCollection custom resources {}/{}/{} (ns={:?}) params={:?}",
        group, version, plural, namespace, params
    );
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::delete_collection(
        &state,
        &scope(&state, &crd, &version, None, StrictMode::Off),
        &auth_ctx.user,
        namespace.as_deref(),
        &params,
        &body,
    )
    .await
}

/// Watch custom resources, converting every streamed object to the requested
/// API `version` before field-selector filtering and emission — the watch-side
/// counterpart to [`list_custom_resources`] (which converts at the
/// `convert_custom_resources` call above).
///
/// Without this, a watch on a non-storage version (e.g. `v2` of a CRD whose
/// storage version is `v1`) would field-select against the stored-version
/// layout and emit stored-version objects, breaking the
/// `CustomResourceFieldSelectors` conformance test.
pub async fn watch_custom_resources(
    state: Arc<ApiServerState>,
    auth_ctx: AuthContext,
    group: &str,
    version: &str,
    plural: &str,
    namespace: Option<String>,
    watch_params: kubernetes_rs_apiserver_handlers_core::watch::WatchParams,
) -> Result<axum::response::Response> {
    let crd = serving_crd(&state, group, version, plural, None).await?;

    // Same selectable-path gate LIST applies: reject selectors on paths the
    // CRD version did not declare via `x-kubernetes-selectable-fields`.
    if let Some(fs) = watch_params
        .field_selector
        .as_deref()
        .filter(|s| !s.is_empty())
    {
        validate_field_selector_paths(&crd, version, fs)?;
    }

    let resource_type = format!("{}_{}", group.replace('.', "_"), plural);

    // `scope.TableConvertor` of the served version, for `as=Table` watches
    // (`watchEmbeddedEncoder`); the columns are the CRD's, which the
    // middleware cannot know.
    let table_convertor = watch_table_convertor(&crd, version);

    // Stamp watch bookmarks with the CRD's real Kind + apiVersion (captured
    // before `crd` moves into the converter). The generic resource_type
    // heuristic would mangle a CR's resource_type (e.g.
    // `cert-manager_io_certificates` → `Cert-manager_io_certificate`), and a
    // bad bookmark kind breaks typed-client watch decoding (controller-runtime
    // / cert-manager informers re-list in a hot loop).
    let bookmark_gvk = Some((crd.spec.names.kind.clone(), format!("{group}/{version}")));

    // Per-object converter: stored-version JSON -> requested-version JSON.
    // Best-effort — on any failure the original object passes through unchanged,
    // mirroring how LIST tolerates objects that won't convert.
    let crd = Arc::new(crd);
    let target_version = version.to_string();
    let storage = state.storage.clone();
    let converter: kubernetes_rs_apiserver_handlers_core::watch::WatchObjectConverter = Arc::new(
        move |val: serde_json::Value| {
            let crd = crd.clone();
            let target_version = target_version.clone();
            let storage = storage.clone();
            Box::pin(async move {
                // A watch decodes its events through the storage codec, which
                // runs `dropInvalidMetadata` on the root `metadata`
                // (customresource_handler.go:1280-1283, 1415-1421) (#3950).
                let mut val = val;
                kubernetes_rs_apiserver_registry_apiextensions::customresource::drop_invalid_root_metadata(
                    &mut val,
                );
                let cr: CustomResource = match serde_json::from_value(val.clone()) {
                    Ok(c) => c,
                    Err(_) => return val,
                };
                match kubernetes_rs_apiserver_registry_apiextensions::conversion::convert_custom_resource(
                    &crd,
                    cr,
                    &target_version,
                    &storage,
                )
                .await
                {
                    Ok(converted) => serde_json::to_value(converted).unwrap_or(val),
                    Err(_) => val,
                }
            })
        },
    );

    let mut response = match namespace {
        Some(ns) => {
            kubernetes_rs_apiserver_handlers_core::watch::watch_namespaced_custom::<CustomResource>(
                state,
                auth_ctx,
                ns,
                &resource_type,
                group,
                watch_params,
                converter,
                bookmark_gvk,
            )
            .await
        }
        None => {
            kubernetes_rs_apiserver_handlers_core::watch::watch_cluster_scoped_custom::<
                CustomResource,
            >(
                state,
                auth_ctx,
                &resource_type,
                group,
                watch_params,
                converter,
                bookmark_gvk,
            )
            .await
        }
    }?;
    if let Some(convertor) = table_convertor {
        response.extensions_mut().insert(convertor);
    }
    Ok(response)
}

/// `tableconvertor.New(getColumnsForVersion(crd, version))` as the watch
/// encoder calls it.
fn watch_table_convertor(
    crd: &CustomResourceDefinition,
    version: &str,
) -> Option<kubernetes_rs_middleware::table_include_object::WatchTableConvertor> {
    use kubernetes_rs_apiserver_registry_apiextensions::tableconvertor::{
        columns_for_version, TableConvertor,
    };
    let columns = columns_for_version(crd, version)?;
    let (convertor, err) = TableConvertor::new(&columns);
    if let Some(err) = err {
        debug!(
            "The CRD for {} has an invalid printer specification, falling back to default printing: {err}",
            crd.spec.names.kind
        );
    }
    Some(
        kubernetes_rs_middleware::table_include_object::WatchTableConvertor(Arc::new(
            move |object: &serde_json::Value, no_headers: bool| {
                serde_json::to_value(convertor.convert_to_table(object, no_headers))
                    .unwrap_or_else(|_| object.clone())
            },
        )),
    )
}

/// Update a custom resource instance
pub async fn update_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Updating custom resource {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::update_resource(
        &state,
        &scope(&state, &crd, &version, None, strict_mode(&params, false)),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &body,
    )
    .await
}

/// Read the parts of a PATCH request the endpoint handler needs.
async fn patch_request(
    req: axum::extract::Request,
) -> Result<(HashMap<String, String>, String, Bytes)> {
    let (parts, body) = req.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX).await.map_err(|e| {
        kubernetes_rs_common::Error::BadRequest(format!("Failed to read patch body: {e}"))
    })?;
    Ok((
        query_params(&parts.uri),
        patch_content_type(&parts.headers),
        body,
    ))
}

/// Patch a custom resource instance (JSON Patch, JSON Merge Patch, or
/// server-side apply)
pub async fn patch_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    req: axum::extract::Request,
) -> Result<Response> {
    info!("Patching custom resource {group}/{version}/{plural}: {name}");
    let (params, content_type, body) = patch_request(req).await?;
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::patch_resource(
        &state,
        &scope(
            &state,
            &crd,
            &version,
            None,
            strict_mode(&params, is_apply_patch(&content_type)),
        ),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &content_type,
        &body,
    )
    .await
}

/// Patch the status subresource of a custom resource
pub async fn patch_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    req: axum::extract::Request,
) -> Result<Response> {
    info!("Patching custom resource status {group}/{version}/{plural}: {name}");
    let (params, content_type, body) = patch_request(req).await?;
    let crd = serving_crd(&state, &group, &version, &plural, Some("status")).await?;
    endpoints::patch_resource(
        &state,
        &scope(
            &state,
            &crd,
            &version,
            Some("status"),
            strict_mode(&params, is_apply_patch(&content_type)),
        ),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &content_type,
        &body,
    )
    .await
}

/// Delete a custom resource instance
pub async fn delete_custom_resource(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Deleting custom resource {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::delete_resource(
        &state,
        &scope(&state, &crd, &version, None, StrictMode::Off),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &body,
    )
    .await
}

/// Helper to get CRD from storage
async fn get_crd_for_resource(
    state: &ApiServerState,
    crd_name: &str,
) -> Result<CustomResourceDefinition> {
    let key = build_key("customresourcedefinitions", None, crd_name);
    state.storage.get(&key).await
}

/// Get the status subresource of a custom resource: `StatusREST.Get` is the
/// store's `Get`, so the whole object comes back (etcd.go:195-198).
pub async fn get_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    info!("Getting custom resource status {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, Some("status")).await?;
    endpoints::get_resource(
        &state,
        &scope(&state, &crd, &version, Some("status"), StrictMode::Off),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
    )
    .await
}

/// Update the status subresource of a custom resource. The request body is
/// the full object; the status strategy persists only its `.status`
/// (status_strategy.go:62-86).
pub async fn update_custom_resource_status(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Updating custom resource status {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, Some("status")).await?;
    endpoints::update_resource(
        &state,
        &scope(
            &state,
            &crd,
            &version,
            Some("status"),
            strict_mode(&params, false),
        ),
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &body,
    )
    .await
}

/// The `/scale` `RequestScope`: `autoscaling/v1` `Scale` served as
/// `<plural>/scale` over `ScaleREST` (customresource_handler.go:1005-1040,
/// registry/customresource/etcd.go:129-256). `NotFound` when the version
/// does not enable `scale` (customresource_handler.go:349).
fn scale_scope(
    state: &ApiServerState,
    crd: &Arc<CustomResourceDefinition>,
    version: &str,
) -> Result<RequestScope<Scale>> {
    let store = new_scale_rest(state.storage.clone(), crd.clone(), version).ok_or_else(|| {
        kubernetes_rs_common::Error::NotFound(
            "the server could not find the requested resource".to_string(),
        )
    })?;
    Ok(RequestScope {
        kind: GroupVersionKind {
            group: "autoscaling".to_string(),
            version: "v1".to_string(),
            kind: "Scale".to_string(),
        },
        resource: GroupVersionResource {
            group: crd.spec.group.clone(),
            version: version.to_string(),
            resource: crd.spec.names.plural.clone(),
        },
        subresource: Some("scale"),
        store: Box::new(store),
        apply: Some(kubernetes_rs_apiserver_registry::ssa::apply_legacy::<Scale>),
        convert_to_internal: None,
        patch_conversion: None,
        forbid_create: is_crd_condition_true(crd, TERMINATING),
    })
}

/// Get the scale subresource of a custom resource: `ScaleREST.Get`
/// (etcd.go:157-177).
pub async fn get_custom_resource_scale(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Result<Response> {
    info!("Getting custom resource scale {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::get_resource(
        &state,
        &scale_scope(&state, &crd, &version)?,
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
    )
    .await
}

/// Update the scale subresource of a custom resource: `ScaleREST.Update`
/// (etcd.go:179-216).
pub async fn update_custom_resource_scale(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    body: Bytes,
) -> Result<Response> {
    info!("Updating custom resource scale {group}/{version}/{plural}: {name}");
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::update_resource(
        &state,
        &scale_scope(&state, &crd, &version)?,
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &body,
    )
    .await
}

/// Patch the scale subresource of a custom resource: a patch of the Scale
/// into `ScaleREST.Update`.
pub async fn patch_custom_resource_scale(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<AuthContext>,
    Path((group, version, plural, namespace, name)): Path<(
        String,
        String,
        String,
        Option<String>,
        String,
    )>,
    req: axum::extract::Request,
) -> Result<Response> {
    info!("Patching custom resource scale {group}/{version}/{plural}: {name}");
    let (params, content_type, body) = patch_request(req).await?;
    let crd = serving_crd(&state, &group, &version, &plural, None).await?;
    endpoints::patch_resource(
        &state,
        &scale_scope(&state, &crd, &version)?,
        &auth_ctx.user,
        namespace.as_deref(),
        &name,
        &params,
        &content_type,
        &body,
    )
    .await
}
