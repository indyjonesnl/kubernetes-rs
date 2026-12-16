use crate::{handlers, middleware, state::ApiServerState};
use axum::{
    extract::{Request, State},
    http::{Method, StatusCode, Uri},
    middleware as axum_middleware,
    response::{IntoResponse, Response},
    routing::get,
    Extension, Router,
};
use kubernetes_rs_common::resources::CustomResourceDefinition;
use kubernetes_rs_storage::{build_key, Storage};
use std::sync::Arc;
use tower_http::trace::TraceLayer;
use tracing::{debug, warn};

/// `/api` and `/apis` answer through `WriteObjectNegotiated`
/// (staging/src/k8s.io/apiserver/pkg/endpoints/discovery/legacy.go
/// `ServeHTTP`, root.go `rootAPIHandler.ServeHTTP`; the root and legacy codecs
/// also carry the protobuf serializer for `APIVersions` / `APIGroupList`), so a
/// client that negotiates `application/vnd.kubernetes.protobuf` gets the
/// protobuf envelope. `/version` is not negotiated upstream
/// (`routes/version.go` `WriteRawJSON`).
async fn negotiate_discovery(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use kubernetes_rs_discovery::negotiation::{
        negotiate_output_media_type, DefaultEndpointRestrictions, SUPPORTED_MEDIA_TYPES,
    };
    let header = |headers: &axum::http::HeaderMap, name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string()
    };
    let accept = header(req.headers(), axum::http::header::ACCEPT);
    let user_agent = header(req.headers(), axum::http::header::USER_AGENT);
    let query = req.uri().query().unwrap_or("").to_string();
    let resp = next.run(req).await;
    // The aggregated handler answers first when the Accept header names
    // `apidiscovery.k8s.io/v2 APIGroupDiscoveryList` (aggregated/wrapper.go
    // `WrappedHandler.ServeHTTP`); that document is JSON and is not re-encoded.
    let aggregated = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.contains("APIGroupDiscoveryList"));
    // A 304 is written by the aggregated-discovery etag handler directly
    // (`ServeHTTPWithETag`, discovery/aggregated/etag.go), never through
    // `WriteObjectNegotiated`, and it carries no Content-Type to recognise.
    if aggregated || resp.status() == StatusCode::NOT_MODIFIED {
        return resp;
    }
    // `WriteObjectNegotiated` -> `NegotiateOutputMediaType` with
    // `DefaultEndpointRestrictions` (negotiation/negotiate.go:49-63): the
    // first Accept clause (by q-value, then specificity) that a supported
    // serializer satisfies wins; protobuf only when it is that choice.
    match negotiate_output_media_type(
        &accept,
        &query,
        &user_agent,
        &SUPPORTED_MEDIA_TYPES,
        &DefaultEndpointRestrictions,
    ) {
        Ok((_, info, _)) if info.media_type == "application/vnd.kubernetes.protobuf" => {
            crate::endpoints::handlers::rest::encode_protobuf(resp).await
        }
        // `WriteObjectNegotiated` (responsewriters/writers.go:333-344): when
        // negotiation fails and the original status was not an error, the
        // `NewNotAcceptableError` Status (negotiation/errors.go:37-48,
        // `ErrorToAPIStatus` adds kind/apiVersion) is written with
        // `WriteRawJSON` at 406. Only 200..400 is negotiated; any other original
        // status keeps its response (writers.go:338).
        Err(message) if (200..400).contains(&resp.status().as_u16()) => {
            let mut status = kubernetes_rs_common::types::Status::failure(
                message,
                "NotAcceptable",
                StatusCode::NOT_ACCEPTABLE.as_u16(),
            );
            // Go's empty `ListMeta` serialises as `"metadata": {}`; our
            // `ListMeta::default()` would add `resourceVersion: "0"`.
            status.metadata = Some(kubernetes_rs_common::types::ListMeta {
                resource_version: None,
                continue_token: None,
                remaining_item_count: None,
            });
            kubernetes_rs_middleware::negotiated_error::write_raw_json(
                StatusCode::NOT_ACCEPTABLE,
                &status,
            )
        }
        Ok((_, info, _)) if info.media_type == "application/yaml" => encode_yaml(resp).await,
        _ => resp,
    }
}

/// The yaml serializer of the legacy codec factory (codec_factory.go
/// `newSerializersForScheme`), selected by `NegotiateOutputMediaType` for
/// `application/yaml`: the same object, encoded as YAML. Only successful JSON
/// responses are re-encoded (an error Status stays JSON, as in
/// [`crate::endpoints::handlers::rest::encode_protobuf`]).
async fn encode_yaml(resp: Response) -> Response {
    let json_ok = resp.status().is_success()
        && resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/json"));
    if !json_ok {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(json) = axum::body::to_bytes(body, usize::MAX).await else {
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "failed to read the response",
        )
            .into_response();
    };
    let yaml = serde_json::from_slice::<serde_json::Value>(&json)
        .ok()
        .and_then(|v| serde_yaml::to_string(&v).ok());
    let Some(yaml) = yaml else {
        return Response::from_parts(parts, axum::body::Body::from(json));
    };
    parts.headers.insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/yaml"),
    );
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(parts, axum::body::Body::from(yaml))
}

/// See the layer above: any non-read request that touches a
/// `validatingwebhookconfigurations` / `mutatingwebhookconfigurations` path
/// drops the cached configurations once the handler has written.
async fn invalidate_webhook_config_cache(
    State(state): State<Arc<ApiServerState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let touches = !matches!(
        req.method(),
        &axum::http::Method::GET | &axum::http::Method::HEAD
    ) && {
        let p = req.uri().path();
        p.contains("/validatingwebhookconfigurations")
            || p.contains("/mutatingwebhookconfigurations")
    };
    let resp = next.run(req).await;
    if touches {
        state.webhook_manager.invalidate_configurations();
    }
    resp
}

/// Serve the `/apis` discovery document, then (for the aggregated
/// `apidiscovery.k8s.io/v2` inline-resources format) inline each
/// aggregated/extension API group's resources.
///
/// The `kubernetes-rs-discovery` crate is storage-only and cannot HTTP-proxy to
/// an extension apiserver, so it emits `resources: []` for APIService-backed
/// groups. Here in the router we have the full [`ApiServerState`] (aggregator
/// proxy machinery), so we fill those in via
/// [`crate::handlers::aggregator::aggregated_discovery_resources`]. Built-in / CRD
/// groups already carry their resources and have no APIService backend, so they
/// are left untouched (the resolve returns `None`). See issue #1046 / PR #1010.
async fn api_groups_with_aggregated_resources(
    state: Arc<ApiServerState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let resp = handlers::discovery::get_api_groups(Some(state.storage.clone()), headers).await;

    // Only the aggregated v2 inline-resources document carries per-version
    // `resources` arrays to enrich; the legacy `APIGroupList` has none.
    let is_aggregated = resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("APIGroupDiscoveryList"))
        .unwrap_or(false);
    if !is_aggregated {
        return apis_handler_group_list(resp).await;
    }

    let (parts, body) = resp.into_parts();
    let bytes = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(b) => b,
        Err(_) => return Response::from_parts(parts, axum::body::Body::empty()),
    };
    let mut doc: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => return Response::from_parts(parts, axum::body::Body::from(bytes)),
    };

    let mut changed = false;
    if let Some(items) = doc.get_mut("items").and_then(|v| v.as_array_mut()) {
        for item in items.iter_mut() {
            let Some(group) = item
                .pointer("/metadata/name")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
            else {
                continue;
            };
            let Some(versions) = item.get_mut("versions").and_then(|v| v.as_array_mut()) else {
                continue;
            };
            for ver in versions.iter_mut() {
                let empty = ver
                    .get("resources")
                    .and_then(|v| v.as_array())
                    .map(|a| a.is_empty())
                    .unwrap_or(false);
                if !empty {
                    continue;
                }
                let Some(version) = ver
                    .get("version")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                else {
                    continue;
                };
                // Serve the discovery manager's merged document
                // (kube-aggregator handler_discovery.go `discoveryManager`:
                // the aggregated `/apis` handler serves what
                // `syncAPIService` merged, with its `freshness`). A GV the
                // manager has not merged yet, or one it could only mark
                // Stale with no resources (backend not Available yet), falls
                // back to the per-request fetch below -- a deviation kept
                // until the manager's resync covers that window.
                if let Some(entry) = kubernetes_rs_api_server::apiservice_registration::merged_discovery()
                    .groups()
                    .get(&group)
                    .and_then(|vs| vs.get(&version))
                    .filter(|e| {
                        e.freshness
                            == kubernetes_rs_api_server::apiservice_registration::DiscoveryFreshness::Current
                            || !e.resources.is_empty()
                    })
                {
                    ver["resources"] = serde_json::Value::Array(entry.resources.clone());
                    ver["freshness"] = serde_json::Value::String(
                        match entry.freshness {
                            kubernetes_rs_api_server::apiservice_registration::DiscoveryFreshness::Current => {
                                "Current"
                            }
                            kubernetes_rs_api_server::apiservice_registration::DiscoveryFreshness::Stale => "Stale",
                        }
                        .to_string(),
                    );
                    changed = true;
                    continue;
                }
                if let Some(resources) =
                    handlers::aggregator::aggregated_discovery_resources(&state, &group, &version)
                        .await
                {
                    ver["resources"] = serde_json::Value::Array(resources);
                    changed = true;
                }
            }
        }
    }

    if !changed {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }
    let new_bytes = serde_json::to_vec(&doc).unwrap_or_else(|_| bytes.to_vec());
    Response::from_parts(parts, axum::body::Body::from(new_bytes))
}

/// `apisHandler.ServeHTTP` (kube-aggregator `handler_apis.go`) for the legacy
/// `APIGroupList` document.
///
/// Upstream registers `apisHandler` on `/apis` behind
/// `WrapAggregatedDiscoveryToHandler`: a request that negotiates
/// `apidiscovery.k8s.io` is answered from the aggregated-discovery manager (the
/// branch above, which is left alone), every other request falls through to
/// `apisHandler`, which lists APIServices, runs `SortedByGroupAndVersion` and
/// appends each group via `convertToDiscoveryAPIGroup`.
///
/// The built-in and CRD groups come from `get_api_groups`; the groups of
/// APIServices that proxy to an extension apiserver (`spec.service` set) are
/// rebuilt here from the registration controller's mounted handlers
/// ([`crate::aggregator_mux::apis_handler_groups`]), replacing the
/// storage-ordered approximation the storage-only discovery crate emits, and
/// are appended in upstream's order. Local APIServices (`spec.service` unset)
/// describe built-in groups that discovery already carries. Without an
/// installed registration controller the response is returned unchanged.
async fn apis_handler_group_list(resp: Response) -> Response {
    let Some(mgr) = crate::aggregator_mux::active_handler_manager() else {
        return resp;
    };
    let services = mgr.api_services();
    let remote: std::collections::HashSet<String> = services
        .iter()
        .filter(|a| a.spec.service.is_some() && !a.spec.group.is_empty())
        .map(|a| a.spec.group.clone())
        .collect();
    if remote.is_empty() {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        return Response::from_parts(parts, axum::body::Body::empty());
    };
    let Ok(mut doc) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    let Some(groups) = doc.get_mut("groups").and_then(|g| g.as_array_mut()) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    groups.retain(|g| {
        g.get("name")
            .and_then(|n| n.as_str())
            .is_none_or(|n| !remote.contains(n))
    });
    let remote_services: Vec<_> = services
        .into_iter()
        .filter(|a| remote.contains(&a.spec.group))
        .collect();
    groups.extend(crate::aggregator_mux::apis_handler_groups(&remote_services));
    let new_bytes = serde_json::to_vec(&doc).unwrap_or_else(|_| bytes.to_vec());
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(parts, axum::body::Body::from(new_bytes))
}

/// Fallback handler for custom resources defined by CRDs
/// This handler is called for any route not matched by the static routes
/// It checks if the request matches a CRD and routes to the appropriate handler
///
/// `notfoundhandler.New` at the end of the delegation chain
/// (util/notfoundhandler/not_found_handler.go:47-69): a request nothing
/// served (`Err(NOT_FOUND)`) that was made before all known HTTP paths were
/// installed gets a 503, not a 404.
async fn custom_resource_fallback(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<crate::middleware::AuthContext>,
    uri: Uri,
    method: Method,
    req: Request,
) -> Result<Response, StatusCode> {
    // The request is consumed by the inner handler; keep what the not-found
    // handler needs (the request-time marker, `Accept`, the query).
    let incomplete = !crate::lifecycle::no_mux_and_discovery_incomplete_key(&req);
    let headers = req.headers().clone();
    let query = req.uri().query().map(str::to_owned);
    match custom_resource_fallback_inner(State(state), Extension(auth_ctx), uri, method, req).await
    {
        Err(StatusCode::NOT_FOUND) => crate::lifecycle::not_found_handler_unavailable_for(
            incomplete,
            &headers,
            query.as_deref(),
        )
        .ok_or(StatusCode::NOT_FOUND),
        other => other,
    }
}

async fn custom_resource_fallback_inner(
    State(state): State<Arc<ApiServerState>>,
    Extension(auth_ctx): Extension<crate::middleware::AuthContext>,
    uri: Uri,
    method: Method,
    req: Request,
) -> Result<Response, StatusCode> {
    let path = uri.path();
    debug!("Fallback handler called for path: {}", path);

    // Parse URI to extract custom resource information
    // Expected formats:
    //  - /apis/{group}/{version}/{plural}  (list cluster-scoped)
    //  - /apis/{group}/{version}/{plural}/{name}  (get/update/delete cluster-scoped)
    //  - /apis/{group}/{version}/namespaces/{namespace}/{plural}  (list namespaced)
    //  - /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}  (get/update/delete namespaced)
    //  - /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}/status  (status subresource)
    //  - /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}/scale  (scale subresource)

    if !path.starts_with("/apis/") {
        return Err(StatusCode::NOT_FOUND);
    }

    let parts: Vec<&str> = path.trim_start_matches("/apis/").split('/').collect();

    // Check for API aggregation — if an APIService is registered for this
    // group/version, proxy the request to the backing service's pod.
    if parts.len() >= 2 {
        let group = parts[0];
        let version = parts[1];
        // Routing is driven by the handlers the apiservice-registration
        // controller installed (kube-aggregator `AddAPIService` mounts a
        // `proxyHandler` per APIService on the mux). A version with no mounted
        // handler is not aggregated. Only when no registration controller is
        // running (a router built without the startup hooks) is the APIService
        // resolved from storage per request.
        let resolved = match crate::aggregator_mux::active_handler_manager() {
            Some(mgr) => match mgr.proxy_handler(group, version) {
                Some(h) => {
                    handlers::aggregator::resolve_aggregator_target_for_handler(
                        state.storage.as_ref(),
                        group,
                        version,
                        &h,
                    )
                    .await
                }
                None => Ok(None),
            },
            None => handlers::aggregator::resolve_aggregator_target(&state, group, version).await,
        };
        match resolved {
            Ok(Some(target)) => {
                debug!(
                    "API aggregation: proxying {}/{} -> {}:{}",
                    group, version, target.host, target.port
                );
                return Ok(handlers::aggregator::proxy_request(&target, &auth_ctx, req).await);
            }
            Ok(None) => { /* not an aggregated group; continue to CRD logic */ }
            Err(resp) => return Ok(resp),
        }
    }

    // Handle /apis/{group} — return APIGroup info for the group
    if parts.len() == 1 && !parts[0].is_empty() {
        let group_name = parts[0];
        // Delegate to the same handler as `/apis/{group}/` so both spellings
        // agree: upstream serves one APIGroup per group from a single handler
        // (staging/src/k8s.io/apiserver/pkg/endpoints/discovery/group.go:71-73
        // `APIGroupHandler.ServeHTTP`) and an unknown group is a 404.
        let resp = handlers::discovery::get_api_group(
            Some(state.storage.clone()),
            axum::extract::Path(group_name.to_string()),
        )
        .await;
        if resp.status() != StatusCode::NOT_FOUND {
            return Ok(resp);
        }
        // Not built-in or CRD: an aggregated APIService group is still served,
        // by the `apiGroupHandler` the registration controller mounted for it
        // (handler_apis.go `apiGroupHandler.ServeHTTP`).
        if let Some(mgr) = crate::aggregator_mux::active_handler_manager() {
            return Ok(match mgr.serve_api_group(group_name) {
                Some(crate::aggregator_mux::ApiGroupResponse::Group(g)) => {
                    axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header("Content-Type", "application/json")
                        .body(axum::body::Body::from(g.to_string()))
                        .unwrap()
                }
                // `http.Error(w, "", http.StatusNotFound)`
                Some(crate::aggregator_mux::ApiGroupResponse::NotFound) => {
                    axum::response::Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(axum::body::Body::empty())
                        .unwrap()
                }
                // No group handler mounted / no APIServices: the delegate's
                // answer (the built-in 404 above).
                Some(crate::aggregator_mux::ApiGroupResponse::Delegate) | None => resp,
            });
        }
        let aggregated = handlers::aggregator::list_registered_apiservice_groups(&state).await;
        if let Some(g) = aggregated
            .into_iter()
            .find(|g| g.get("name").and_then(|n| n.as_str()) == Some(group_name))
        {
            let mut g = g;
            g["kind"] = serde_json::json!("APIGroup");
            g["apiVersion"] = serde_json::json!("v1");
            return Ok(axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(g.to_string()))
                .unwrap());
        }
        return Ok(resp);
    }

    // Handle /apis/{group}/{version} — return APIResourceList for CRDs in this group/version
    if parts.len() == 2 && !parts[0].is_empty() && !parts[1].is_empty() {
        let group_name = parts[0];
        let version_name = parts[1];
        let prefix = kubernetes_rs_storage::build_prefix("customresourcedefinitions", None);
        let crds: Vec<CustomResourceDefinition> =
            state.storage.list(&prefix).await.unwrap_or_default();
        let mut resources = Vec::new();
        // customresource_discovery_controller.go:105: only Established CRDs
        // are in discovery.
        for crd in crds.iter().filter(|c| {
            kubernetes_rs_common::validation::crd::is_crd_condition_true(c, "Established")
        }) {
            if crd.spec.group != group_name {
                continue;
            }
            let has_version = crd
                .spec
                .versions
                .iter()
                .any(|v| v.name == version_name && v.served);
            if !has_version {
                continue;
            }
            let namespaced =
                crd.spec.scope == kubernetes_rs_common::resources::ResourceScope::Namespaced;
            let verbs = vec![
                "create",
                "delete",
                "deletecollection",
                "get",
                "list",
                "patch",
                "update",
                "watch",
            ];
            // customresource_discovery_controller.go:133-135: the hash of the
            // storage:true version (the last one, as upstream's loop
            // overwrites), with the CRD's Spec.Names.Kind.
            let storage_version_hash =
                crd.spec.versions.iter().rev().find(|v| v.storage).map(|v| {
                    kubernetes_rs_common::resource_encoding::storage_version_hash::storage_version_hash(
                        &crd.spec.group,
                        &v.name,
                        &crd.spec.names.kind,
                    )
                });
            let mut res = serde_json::json!({
                "name": crd.spec.names.plural,
                "singularName": crd.spec.names.singular,
                "namespaced": namespaced,
                "kind": crd.spec.names.kind,
                "verbs": verbs,
            });
            // `omitempty`: absent when no version is the storage version.
            if let Some(h) = storage_version_hash {
                res["storageVersionHash"] = serde_json::json!(h);
            }
            if let Some(ref short) = crd.spec.names.short_names {
                res["shortNames"] = serde_json::json!(short);
            }
            if let Some(ref categories) = crd.spec.names.categories {
                res["categories"] = serde_json::json!(categories);
            }
            resources.push(res);
            // Add status and scale subresources if defined
            if let Some(ver) = crd.spec.versions.iter().find(|v| v.name == version_name) {
                if let Some(ref sub) = ver.subresources {
                    if sub.status.is_some() {
                        resources.push(serde_json::json!({
                            "name": format!("{}/status", crd.spec.names.plural),
                            "singularName": "",
                            "namespaced": namespaced,
                            "kind": crd.spec.names.kind,
                            "verbs": ["get", "patch", "update"],
                        }));
                    }
                    if sub.scale.is_some() {
                        resources.push(serde_json::json!({
                            "name": format!("{}/scale", crd.spec.names.plural),
                            "singularName": "",
                            "namespaced": namespaced,
                            "kind": "Scale",
                            "group": "autoscaling",
                            "version": "v1",
                            "verbs": ["get", "patch", "update"],
                        }));
                    }
                }
            }
        }
        let resource_list = serde_json::json!({
            "kind": "APIResourceList",
            "apiVersion": "v1",
            "groupVersion": format!("{}/{}", group_name, version_name),
            "resources": resources,
        });
        return Ok(axum::response::Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "application/json")
            .body(axum::body::Body::from(resource_list.to_string()))
            .unwrap());
    }

    // Parse the path components
    let (group, version, plural, namespace, name, subresource) = match parts.as_slice() {
        // Namespaced collection: /apis/{group}/{version}/namespaces/{namespace}/{plural}
        // GET = list, POST = create, DELETE = deletecollection.
        [group, version, "namespaces", namespace, plural]
            if method == Method::GET || method == Method::POST || method == Method::DELETE =>
        {
            (*group, *version, *plural, Some(*namespace), None, None)
        }
        // Namespaced resource: /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}
        [group, version, "namespaces", namespace, plural, name] => (
            *group,
            *version,
            *plural,
            Some(*namespace),
            Some(*name),
            None,
        ),
        // Namespaced subresource: /apis/{group}/{version}/namespaces/{namespace}/{plural}/{name}/{subresource}
        [group, version, "namespaces", namespace, plural, name, subresource] => (
            *group,
            *version,
            *plural,
            Some(*namespace),
            Some(*name),
            Some(*subresource),
        ),
        // Cluster-scoped collection: /apis/{group}/{version}/{plural}
        // GET = list, POST = create, DELETE = deletecollection.
        [group, version, plural]
            if method == Method::GET || method == Method::POST || method == Method::DELETE =>
        {
            (*group, *version, *plural, None, None, None)
        }
        // Cluster-scoped resource: /apis/{group}/{version}/{plural}/{name}
        [group, version, plural, name] => (*group, *version, *plural, None, Some(*name), None),
        // Cluster-scoped subresource: /apis/{group}/{version}/{plural}/{name}/{subresource}
        [group, version, plural, name, subresource] => (
            *group,
            *version,
            *plural,
            None,
            Some(*name),
            Some(*subresource),
        ),
        _ => {
            return Err(StatusCode::NOT_FOUND);
        }
    };

    // Build CRD name from plural and group
    let crd_name = format!("{}.{}", plural, group);
    let crd_key = build_key("customresourcedefinitions", None, &crd_name);

    // Check if this CRD exists
    let crd: Result<CustomResourceDefinition, _> = state.storage.get(&crd_key).await;

    if crd.is_err() {
        debug!("No CRD found for {}.{}, returning 404", plural, group);
        return Err(StatusCode::NOT_FOUND);
    }

    let crd = crd.unwrap();
    debug!("Found CRD {} for request", crd_name);

    // customresource_handler.go:268-280 crdHandler.ServeHTTP: "if the scope in
    // the CRD and the scope in request differ (with exception of the verbs in
    // possiblyAcrossAllNamespacesVerbs for namespaced resources), pass request
    // to the delegate, which is supposed to lead to a 404."
    //
    //   namespacedCRD, namespacedReq := crd.Spec.Scope == apiextensionsv1.NamespaceScoped, len(requestInfo.Namespace) > 0
    //   if !namespacedCRD && namespacedReq { delegate; return }
    //   if namespacedCRD && !namespacedReq && !possiblyAcrossAllNamespacesVerbs.Has(requestInfo.Verb) { delegate; return }
    //
    // possiblyAcrossAllNamespacesVerbs = list, watch (customresource_handler.go:226),
    // i.e. a GET on a collection; a GET with a name is `get`.
    let namespaced_crd =
        crd.spec.scope == kubernetes_rs_common::resources::ResourceScope::Namespaced;
    let namespaced_req = namespace.is_some_and(|ns| !ns.is_empty());
    let possibly_across_all_namespaces = method == Method::GET && name.is_none();
    if (!namespaced_crd && namespaced_req)
        || (namespaced_crd && !namespaced_req && !possibly_across_all_namespaces)
    {
        debug!("CRD {crd_name} scope differs from request scope, returning 404");
        return Err(StatusCode::NOT_FOUND);
    }

    // Route to the appropriate custom resource handler based on method and path
    let response = match (method.clone(), name, subresource) {
        // DELETE to collection endpoint = deletecollection
        (Method::DELETE, None, None) => {
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;

            match handlers::custom_resource::deletecollection_custom_resources(
                state.clone(),
                auth_ctx.clone(),
                group.to_string(),
                version.to_string(),
                plural.to_string(),
                namespace.map(|s| s.to_string()),
                query_params,
                body,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error deleting custom resource collection: {}", e);
                    e.into_response()
                }
            }
        }
        // POST to list endpoint = create
        (Method::POST, None, None) => {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;

            // Parse query parameters from URI
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            match handlers::custom_resource::create_custom_resource(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                )),
                axum::extract::Query(query_params),
                body,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error creating custom resource: {}", e);
                    e.into_response()
                }
            }
        }
        // GET with no name = list (or watch if ?watch=true)
        (Method::GET, None, None) => {
            // Parse query params to check for watch
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();
            let is_watch = query_params
                .get("watch")
                .and_then(|v| crate::handlers::watch::parse_k8s_bool(v))
                .unwrap_or(false);

            if is_watch {
                // Watch custom resources. The handler converts every streamed
                // object to the requested API version before field-selector
                // filtering (mirrors the LIST path), so a watch on a non-storage
                // version selects/emits the requested-version layout.
                let watch_params = crate::handlers::watch::WatchParams {
                    resource_version: crate::handlers::watch::normalize_resource_version(
                        query_params.get("resourceVersion").cloned(),
                    ),
                    timeout_seconds: query_params
                        .get("timeoutSeconds")
                        .and_then(|v| v.parse::<u64>().ok()),
                    label_selector: query_params.get("labelSelector").cloned(),
                    field_selector: query_params.get("fieldSelector").cloned(),
                    watch: Some(true),
                    allow_watch_bookmarks: query_params
                        .get("allowWatchBookmarks")
                        .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
                    send_initial_events: query_params
                        .get("sendInitialEvents")
                        .map(|v| kubernetes_rs_common::query::k8s_query_bool(v)),
                };
                match handlers::custom_resource::watch_custom_resources(
                    state.clone(),
                    auth_ctx.clone(),
                    group,
                    version,
                    plural,
                    namespace.map(|ns| ns.to_string()),
                    watch_params,
                )
                .await
                {
                    Ok(resp) => resp,
                    Err(e) => {
                        warn!("Error watching custom resources: {}", e);
                        e.into_response()
                    }
                }
            } else {
                match handlers::custom_resource::list_custom_resources(
                    State(state.clone()),
                    Extension(auth_ctx.clone()),
                    axum::extract::Path((
                        group.to_string(),
                        version.to_string(),
                        plural.to_string(),
                        namespace.map(|s| s.to_string()),
                    )),
                    req.headers().clone(),
                    axum::extract::Query(query_params),
                )
                .await
                {
                    Ok(json) => json.into_response(),
                    Err(e) => {
                        warn!("Error listing custom resources: {}", e);
                        e.into_response()
                    }
                }
            }
        }
        // GET with name = get
        (Method::GET, Some(name), None) => {
            match handlers::custom_resource::get_custom_resource(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                req.headers().clone(),
                axum::extract::Query(
                    uri.query()
                        .map(|q| {
                            url::form_urlencoded::parse(q.as_bytes())
                                .into_owned()
                                .collect()
                        })
                        .unwrap_or_default(),
                ),
            )
            .await
            {
                Ok(json) => json.into_response(),
                Err(e) => {
                    warn!("Error getting custom resource: {}", e);
                    e.into_response()
                }
            }
        }
        // PUT with name = update
        (Method::PUT, Some(name), None) => {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;

            // Parse query parameters from URI
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            match handlers::custom_resource::update_custom_resource(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(query_params),
                body,
            )
            .await
            {
                Ok(json) => json.into_response(),
                Err(e) => {
                    warn!("Error updating custom resource: {}", e);
                    e.into_response()
                }
            }
        }
        // DELETE with name = delete
        (Method::DELETE, Some(name), None) => {
            // Parse query parameters from URI
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;

            match handlers::custom_resource::delete_custom_resource(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(query_params),
                body,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error deleting custom resource: {}", e);
                    e.into_response()
                }
            }
        }
        // PATCH with name = patch
        (Method::PATCH, Some(name), None) => {
            // Reconstruct the request for the patch handler
            let (parts, body) = req.into_parts();
            let reconstructed_req = Request::from_parts(parts, body);

            match handlers::custom_resource::patch_custom_resource(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                reconstructed_req,
            )
            .await
            {
                Ok(json) => json.into_response(),
                Err(e) => {
                    // Use Error's IntoResponse which returns proper K8s
                    // Status JSON with correct HTTP status codes (422 for
                    // InvalidResource, etc). Previously returned 500 text/plain.
                    e.into_response()
                }
            }
        }
        // Status subresource endpoints
        (Method::GET, Some(name), Some("status")) => {
            match handlers::custom_resource::get_custom_resource_status(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(
                    uri.query()
                        .map(|q| {
                            url::form_urlencoded::parse(q.as_bytes())
                                .into_owned()
                                .collect()
                        })
                        .unwrap_or_default(),
                ),
            )
            .await
            {
                Ok(json) => json.into_response(),
                Err(e) => {
                    warn!("Error getting custom resource status: {}", e);
                    e.into_response()
                }
            }
        }
        (Method::PUT, Some(name), Some("status")) => {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            match handlers::custom_resource::update_custom_resource_status(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(query_params),
                body,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error updating custom resource status: {}", e);
                    e.into_response()
                }
            }
        }
        (Method::PATCH, Some(name), Some("status")) => {
            // Reconstruct the request for the patch handler
            let (parts, body) = req.into_parts();
            let reconstructed_req = Request::from_parts(parts, body);

            match handlers::custom_resource::patch_custom_resource_status(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                reconstructed_req,
            )
            .await
            {
                Ok(json) => json.into_response(),
                Err(e) => {
                    warn!("Error patching custom resource status: {}", e);
                    e.into_response()
                }
            }
        }
        // Scale subresource endpoints
        (Method::GET, Some(name), Some("scale")) => {
            match handlers::custom_resource::get_custom_resource_scale(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(
                    uri.query()
                        .map(|q| {
                            url::form_urlencoded::parse(q.as_bytes())
                                .into_owned()
                                .collect()
                        })
                        .unwrap_or_default(),
                ),
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error getting custom resource scale: {}", e);
                    e.into_response()
                }
            }
        }
        (Method::PUT, Some(name), Some("scale")) => {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            let query_params: std::collections::HashMap<String, String> = uri
                .query()
                .map(|q| {
                    url::form_urlencoded::parse(q.as_bytes())
                        .into_owned()
                        .collect()
                })
                .unwrap_or_default();

            match handlers::custom_resource::update_custom_resource_scale(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                axum::extract::Query(query_params),
                body,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error updating custom resource scale: {}", e);
                    e.into_response()
                }
            }
        }
        (Method::PATCH, Some(name), Some("scale")) => {
            let (parts, body) = req.into_parts();
            let reconstructed_req = Request::from_parts(parts, body);

            match handlers::custom_resource::patch_custom_resource_scale(
                State(state.clone()),
                Extension(auth_ctx.clone()),
                axum::extract::Path((
                    group.to_string(),
                    version.to_string(),
                    plural.to_string(),
                    namespace.map(|s| s.to_string()),
                    name.to_string(),
                )),
                reconstructed_req,
            )
            .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("Error patching custom resource scale: {}", e);
                    e.into_response()
                }
            }
        }
        _ => {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
    };

    Ok(response)
}

/// `filterlatency.TrackStarted(handler, tp, name)` (filterlatency.go:36): a
/// layer immediately outside the filter `name`.
macro_rules! filter_latency_started {
    ($name:literal) => {
        axum_middleware::from_fn(|req: axum::extract::Request, next: axum_middleware::Next| {
            kubernetes_rs_middleware::filter_latency::track_started($name, req, next)
        })
    };
}

/// `filterlatency.TrackCompleted` (filterlatency.go:46): a layer immediately
/// inside the filter, observing `apiserver_request_filter_duration_seconds`.
use kubernetes_rs_middleware::filter_latency::track_completed as filter_latency_completed;

pub fn build_router(state: Arc<ApiServerState>) -> Router {
    build_router_with_lifecycle(state, crate::lifecycle::lifecycle())
}

/// [`build_router`] with the `WithMuxAndDiscoveryComplete` filter reading `l`
/// instead of the process-wide singleton (production passes the singleton).
/// Tests pass a fresh instance, as upstream's tests construct fresh lifecycle
/// signals per test (mux_discovery_complete_test.go).
pub fn build_router_with_lifecycle(
    state: Arc<ApiServerState>,
    mux_lifecycle: &'static crate::lifecycle::ApiServerLifecycle,
) -> Router {
    // Every Service write allocates through the router's own handlers, so
    // the allocators' loopback is installed where the finished state lands.
    crate::endpoints::ipaddress_loopback::install(&state);
    let skip_auth = state.skip_auth;

    // Routes that don't require authentication
    let public_routes = Router::new()
        .route("/healthz", get(handlers::health::healthz))
        .route("/healthz/*name", get(handlers::health::healthz_check))
        .route("/livez", get(handlers::health::livez))
        .route("/livez/*name", get(handlers::health::livez_check))
        .route("/readyz", get(handlers::health::readyz))
        .route("/readyz/*name", get(handlers::health::readyz_check))
        .route("/metrics", get(handlers::health::metrics))
        // OIDC discovery endpoints for service account issuer
        .route(
            "/.well-known/openid-configuration",
            get(handlers::health::openid_configuration),
        )
        .route("/openid/v1/jwks", get(handlers::health::openid_jwks));

    // Discovery and OpenAPI endpoints get Cache-Control: no-cache, private
    // so kubectl always re-fetches and sees newly created CRDs.
    // K8s ref: aggregated discovery uses ETag + `public` (kept below);
    // everything else defaults to no-cache (WithCacheControl).
    let discovery_routes = Router::new()
        .route(
            "/api",
            get(handlers::discovery::get_core_api)
                .layer(axum::middleware::from_fn(negotiate_discovery)),
        )
        .route(
            "/api/",
            get(handlers::discovery::get_core_api)
                .layer(axum::middleware::from_fn(negotiate_discovery)),
        )
        .route("/api/v1", get(handlers::discovery::get_core_resources))
        .route("/api/v1/", get(handlers::discovery::get_core_resources))
        .route(
            "/apis",
            get(
                |State(s): State<Arc<ApiServerState>>, headers: axum::http::HeaderMap| async move {
                    api_groups_with_aggregated_resources(s, headers).await
                },
            )
            .layer(axum::middleware::from_fn(negotiate_discovery)),
        )
        .route(
            "/apis/",
            get(
                |State(s): State<Arc<ApiServerState>>, headers: axum::http::HeaderMap| async move {
                    api_groups_with_aggregated_resources(s, headers).await
                },
            )
            .layer(axum::middleware::from_fn(negotiate_discovery)),
        )
        .route(
            "/apis/:group/",
            get(
                |State(s): State<Arc<ApiServerState>>,
                 axum::extract::Path(group): axum::extract::Path<String>| async move {
                    handlers::discovery::get_api_group(
                        Some(s.storage.clone()),
                        axum::extract::Path(group),
                    )
                    .await
                },
            ),
        )
        .route(
            "/apis/apps/v1",
            get(handlers::discovery::get_apps_v1_resources),
        )
        .route(
            "/apis/batch/v1",
            get(handlers::discovery::get_batch_v1_resources),
        )
        .route(
            "/apis/networking.k8s.io/v1",
            get(handlers::discovery::get_networking_v1_resources),
        )
        .route(
            "/apis/rbac.authorization.k8s.io/v1",
            get(handlers::discovery::get_rbac_v1_resources),
        )
        .route(
            "/apis/storage.k8s.io/v1",
            get(handlers::discovery::get_storage_v1_resources),
        )
        .route(
            "/apis/scheduling.k8s.io/v1",
            get(handlers::discovery::get_scheduling_v1_resources),
        )
        .route(
            "/apis/apiextensions.k8s.io/v1",
            get(handlers::discovery::get_apiextensions_v1_resources),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1",
            get(handlers::discovery::get_admissionregistration_v1_resources),
        )
        .route(
            "/apis/coordination.k8s.io/v1",
            get(handlers::discovery::get_coordination_v1_resources),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1",
            get(handlers::discovery::get_flowcontrol_v1_resources),
        )
        .route(
            "/apis/certificates.k8s.io/v1",
            get(handlers::discovery::get_certificates_v1_resources),
        )
        .route(
            "/apis/certificates.k8s.io/v1beta1",
            get(handlers::discovery::get_certificates_v1beta1_resources),
        )
        .route(
            "/apis/certificates.k8s.io/v1alpha1",
            get(handlers::discovery::get_certificates_v1alpha1_resources),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1",
            get(handlers::discovery::get_admissionregistration_v1beta1_resources),
        )
        .route(
            "/apis/storagemigration.k8s.io/v1beta1",
            get(handlers::discovery::get_storagemigration_v1beta1_resources),
        )
        .route(
            "/apis/snapshot.storage.k8s.io/v1",
            get(handlers::discovery::get_snapshot_v1_resources),
        )
        .route(
            "/apis/discovery.k8s.io/v1",
            get(handlers::discovery::get_discovery_v1_resources),
        )
        .route(
            "/apis/autoscaling/v1",
            get(handlers::discovery::get_autoscaling_v1_resources),
        )
        .route(
            "/apis/autoscaling/v2",
            get(handlers::discovery::get_autoscaling_v2_resources),
        )
        .route(
            "/apis/policy/v1",
            get(handlers::discovery::get_policy_v1_resources),
        )
        .route(
            "/apis/node.k8s.io/v1",
            get(handlers::discovery::get_node_v1_resources),
        )
        .route(
            "/apis/authentication.k8s.io/v1",
            get(handlers::discovery::get_authentication_v1_resources),
        )
        .route(
            "/apis/authorization.k8s.io/v1",
            get(handlers::discovery::get_authorization_v1_resources),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1",
            get(handlers::discovery::get_metrics_v1beta1_resources),
        )
        .route(
            "/apis/custom.metrics.k8s.io/v1beta2",
            get(handlers::discovery::get_custom_metrics_v1beta2_resources),
        )
        .route(
            "/apis/external.metrics.k8s.io/v1beta1",
            get(handlers::discovery::get_external_metrics_v1beta1_resources),
        )
        .route(
            "/apis/resource.k8s.io/v1",
            get(handlers::discovery::get_resource_v1_resources),
        )
        .route(
            "/apis/resource.k8s.io/v1alpha3",
            get(handlers::discovery::get_resource_v1alpha3_resources),
        )
        .route(
            "/apis/events.k8s.io/v1",
            get(handlers::discovery::get_events_v1_resources),
        )
        .route(
            "/apis/apiregistration.k8s.io/v1",
            get(handlers::discovery::get_apiregistration_v1_resources),
        )
        // APIService CRUD routes live in protected_routes (below) because the
        // handlers consume `Extension<AuthContext>` which is only injected by
        // the protected_routes auth middleware. Wiring them here previously
        // produced a 500 on every request — the extension extractor failed
        // before the handler ran.
        .route("/version", get(handlers::discovery::get_version))
        // OpenAPI spec endpoints
        .route("/openapi/v2", get(handlers::openapi::get_swagger_spec))
        // `specProxier.register` wraps both handlers in
        // `metrics.InstrumentHandlerFunc` (subresource `openapi/v3` and
        // `openapi/v3/`).
        .route(
            "/openapi/v3",
            get(handlers::openapi::get_openapi_spec).layer(axum_middleware::from_fn(
                |req, next| {
                    crate::apiserver_request_metrics::instrument_handler_func(
                        "openapi/v3",
                        req,
                        next,
                    )
                },
            )),
        )
        .route(
            "/openapi/v3/*path",
            get(handlers::openapi::get_openapi_spec_path).layer(axum_middleware::from_fn(
                |req, next| {
                    crate::apiserver_request_metrics::instrument_handler_func(
                        "openapi/v3/",
                        req,
                        next,
                    )
                },
            )),
        )
        .layer(axum_middleware::map_response(
            |mut response: Response| async move {
                // `WithCacheControl` (filters/cachecontrol.go:25-35): only a
                // default, set "if it is not already set". Aggregated
                // discovery sets `Cache-Control: public` next to its ETag.
                if !response
                    .headers()
                    .contains_key(axum::http::header::CACHE_CONTROL)
                {
                    response.headers_mut().insert(
                        axum::http::header::CACHE_CONTROL,
                        "no-cache, private".parse().unwrap(),
                    );
                }
                response
            },
        ));

    let public_routes = public_routes.merge(discovery_routes);

    // Routes that require authentication (unless skip_auth is enabled)
    let mut protected_routes = Router::new()
        // FlowControl API Priority and Fairness - PriorityLevelConfigurations (cluster-scoped)
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations",
            get(handlers::flowcontrol::list_priority_level_configurations)
                .post(handlers::flowcontrol::create_priority_level_configuration)
                .delete(handlers::flowcontrol::deletecollection_prioritylevelconfigurations),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations/:name",
            get(handlers::flowcontrol::get_priority_level_configuration)
                .put(handlers::flowcontrol::update_priority_level_configuration)
                .patch(handlers::flowcontrol::patch_priority_level_configuration)
                .delete(handlers::flowcontrol::delete_priority_level_configuration),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/prioritylevelconfigurations/:name/status",
            get(handlers::flowcontrol::get_priority_level_configuration_status)
                .put(handlers::flowcontrol::update_priority_level_configuration_status)
                .patch(handlers::flowcontrol::patch_priority_level_configuration_status),
        )
        // FlowControl API - FlowSchemas (cluster-scoped)
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas",
            get(handlers::flowcontrol::list_flow_schemas)
                .post(handlers::flowcontrol::create_flow_schema)
                .delete(handlers::flowcontrol::deletecollection_flowschemas),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas/:name",
            get(handlers::flowcontrol::get_flow_schema)
                .put(handlers::flowcontrol::update_flow_schema)
                .patch(handlers::flowcontrol::patch_flow_schema)
                .delete(handlers::flowcontrol::delete_flow_schema),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/flowschemas/:name/status",
            get(handlers::flowcontrol::get_flow_schema_status)
                .put(handlers::flowcontrol::update_flow_schema_status)
                .patch(handlers::flowcontrol::patch_flow_schema_status),
        )
        // Metrics API - metrics.k8s.io/v1beta1
        .route(
            "/apis/metrics.k8s.io/v1beta1/nodes/:name",
            get(handlers::metrics::get_node_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/nodes",
            get(handlers::metrics::list_node_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/namespaces/:namespace/pods/:name",
            get(handlers::metrics::get_pod_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/namespaces/:namespace/pods",
            get(handlers::metrics::list_pod_metrics),
        )
        .route(
            "/apis/metrics.k8s.io/v1beta1/pods",
            get(handlers::metrics::list_all_pod_metrics),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/watch/validatingwebhookconfigurations",
            get(handlers::watch_resources::watch_validatingwebhookconfigurations),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/watch/mutatingwebhookconfigurations",
            get(handlers::watch_resources::watch_mutatingwebhookconfigurations),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/watch/validatingadmissionpolicies",
            get(handlers::watch_resources::watch_validatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1/watch/validatingadmissionpolicybindings",
            get(handlers::watch_resources::watch_validatingadmissionpolicybindings),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/watch/mutatingadmissionpolicies",
            get(handlers::watch_resources::watch_mutatingadmissionpolicies),
        )
        .route(
            "/apis/admissionregistration.k8s.io/v1beta1/watch/mutatingadmissionpolicybindings",
            get(handlers::watch_resources::watch_mutatingadmissionpolicybindings),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/watch/flowschemas",
            get(handlers::watch_resources::watch_flowschemas),
        )
        .route(
            "/apis/flowcontrol.apiserver.k8s.io/v1/watch/prioritylevelconfigurations",
            get(handlers::watch_resources::watch_prioritylevelconfigurations),
        )
        // CRD fallback — must be inside protected_routes so auth middleware applies
        // Per-group routes, each defined next to its handlers (#5497).
        .merge(kubernetes_rs_apiserver_handlers_admissionregistration::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_apiextensions::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_auth::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_core_misc::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_core_pod::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_sched_net::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_storage::routes::routes())
        .merge(kubernetes_rs_apiserver_handlers_workloads::routes::routes())
        .fallback(custom_resource_fallback);

    // `/statusz` and `/flagz` behind ComponentStatusz / ComponentFlagz; in
    // protected_routes so they are authenticated and authorized (#3436).
    protected_routes = crate::zpages::install(protected_routes);
    // `cfgCtlr.Install(c)` (apf_controller_debug.go:41): the APF dump routes,
    // present only when flow control is enabled.
    protected_routes =
        crate::flow_control_debug::install(protected_routes, state.apf_debug.clone());

    // `--runtime-config`: a disabled group/version/resource has no route
    // (genericapiserver.go `InstallAPIGroups`; `ResourceEnabled` per storage
    // provider), so it is a 404 after authn/authz. Innermost layer.
    protected_routes = protected_routes.layer(axum_middleware::from_fn(runtime_config_gate));
    // Disabled resources are also absent from the per-version resource lists.
    protected_routes = protected_routes.layer(axum_middleware::from_fn(
        runtime_config_filter_resource_list,
    ));
    // `/debug/pprof` and `/debug/flags` (apiserver/pkg/server/config.go:
    // 1103-1112, `installAPI`): in protected_routes so they are authenticated
    // and authorized; no routes at all when --profiling=false.
    protected_routes = crate::server_debug::install_profiling_handler(
        protected_routes,
        state.profiling_enabled,
        state.contention_profiling_enabled,
        std::sync::Arc::new(crate::server_debug::glog_setter),
    );

    // `installAPI` (config.go:1114-1123): with --profiling the metrics handler is
    // `MetricsWithReset` (adds DELETE, which resets the metrics); otherwise
    // `DefaultMetrics` (GET only). DELETE sits in protected_routes so it is
    // authenticated and authorized; GET /metrics stays on its existing route.
    if state.profiling_enabled {
        protected_routes = protected_routes.route(
            "/metrics",
            axum::routing::delete(handlers::health::metrics_reset),
        );
    }

    // Conditionally apply authentication middleware
    if skip_auth {
        // In skip-auth mode, inject a default admin user context
        protected_routes = protected_routes
            // Added first, so it runs LAST before the handler — after auth,
            // matching upstream, where admission runs after authn/authz.
            // Rejects creating content in a Terminating namespace (#1846).
            .layer(axum_middleware::from_fn(
                crate::admission::namespace_plugins::namespace_lifecycle_gate,
            ))
            // Decodes DeleteOptions once for every DELETE, so no handler has to
            // read the body itself and none can forget to. Upstream does this
            // in the endpoint handler, before the registry
            // (endpoints/handlers/delete.go:86).
            .layer(axum_middleware::from_fn(
                middleware::delete_options_middleware,
            ))
            // Runs after normalize_content_type (added below) so the body is
            // always JSON here: synthesise metadata.name from generateName for
            // every create handler in one place (#1052).
            .layer(axum_middleware::from_fn(
                middleware::generate_name_middleware,
            ));
        // WithPriorityAndFairness sits after authentication, audit and
        // impersonation, before authorization (server/config.go:1015-1043).
        // Added before the audit layer so it runs inside it; absent unless
        // --enable-priority-and-fairness installed it.
        // `InstrumentRouteFunc` wraps the route itself (inside APF), so it
        // counts every request the handler chain serves.
        protected_routes = protected_routes.layer(axum_middleware::from_fn(
            crate::apiserver_request_metrics::instrument_request,
        ));
        // `AddWarningsHandler` (installer.go:814): a deprecated route's
        // `Warning:` header, added once the request reached the route.
        protected_routes = protected_routes.layer(axum_middleware::from_fn(
            crate::deprecation::warnings::add_endpoint_warnings,
        ));
        // The legacy `v1.` APIService's `/api` proxy: reached after
        // authentication and authorization, before local handling.
        protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
            state.clone(),
            handlers::aggregator::legacy_api_proxy,
        ));
        // A write to a webhook configuration invalidates the admission
        // webhook configuration cache at once, so the next request sees it
        // without waiting for the cache's watch event.
        protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
            state.clone(),
            invalidate_webhook_config_cache,
        ));
        // WithAuthorization is the innermost filter: after authentication,
        // audit, impersonation and priority-and-fairness, around the handler
        // (server/config.go:1015-1043).
        protected_routes = protected_routes
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn_with_state(
                state.authorizer.clone(),
                crate::authorization_filter::with_authorization,
            ))
            .layer(filter_latency_started!("authorization"));
        if let Some(apf) = crate::flow_control_filter::installed() {
            protected_routes = protected_routes
                .layer(axum_middleware::from_fn(filter_latency_completed))
                .layer(axum_middleware::from_fn_with_state(
                    apf,
                    crate::flow_control_filter::priority_and_fairness::<
                        kubernetes_rs_storage::StorageBackend,
                    >,
                ))
                .layer(filter_latency_started!("priorityandfairness"));
        }
        // `c.FlowControl == nil`: WithMaxInFlightLimit stands in for APF
        // (server/config.go:1033).
        else if let Some(limits) = crate::max_in_flight_filter::installed() {
            protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
                limits,
                crate::max_in_flight_filter::with_max_in_flight_limit,
            ));
        }
        protected_routes = protected_routes
            // WithAudit sits after authentication and before the handler's
            // authorization/admission (server/config.go DefaultBuildHandlerChain).
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn(crate::audit::audit_middleware))
            .layer(filter_latency_started!("audit"))
            // The field manager names an Update's manager after the user agent
            // (handlers/create.go:259-282 `managerOrUserAgent`).
            .layer(axum_middleware::from_fn(
                crate::fieldmanager::user_agent_middleware,
            ))
            .layer(axum_middleware::from_fn(
                middleware::normalize_content_type_middleware,
            ))
            .layer(axum_middleware::from_fn(
                crate::request_scope::request_scope_gvk_middleware,
            ))
            // `SerializeObject` negotiates gzip for every API response
            // (responsewriters/writers.go:104-110); outside the content
            // negotiation above so it sees the final body.
            .layer(axum_middleware::from_fn(
                kubernetes_rs_middleware::compression::gzip_response_middleware,
            ))
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn(middleware::skip_auth_middleware))
            .layer(filter_latency_started!("authentication"))
            .layer(axum_middleware::from_fn(
                crate::apiserver_request_metrics::with_latency_trackers_filter,
            ))
            // namespace_lifecycle_middleware reads the namespace; the
            // normal-auth branch below already layers this for auth.
            .layer(Extension(state.storage.clone()))
            // The impersonation gate inside skip_auth_middleware authorizes the
            // `impersonate` verb against this authorizer.
            .layer(Extension(state.unfiltered_authorizer.clone()));
    } else {
        // In normal mode, apply full authentication
        protected_routes = protected_routes
            // Added first, so it runs LAST before the handler — after auth,
            // matching upstream, where admission runs after authn/authz.
            // Rejects creating content in a Terminating namespace (#1846).
            .layer(axum_middleware::from_fn(
                crate::admission::namespace_plugins::namespace_lifecycle_gate,
            ))
            // Decodes DeleteOptions once for every DELETE, so no handler has to
            // read the body itself and none can forget to. Upstream does this
            // in the endpoint handler, before the registry
            // (endpoints/handlers/delete.go:86).
            .layer(axum_middleware::from_fn(
                middleware::delete_options_middleware,
            ))
            // Runs after normalize_content_type (added below) so the body is
            // always JSON here: synthesise metadata.name from generateName for
            // every create handler in one place (#1052).
            .layer(axum_middleware::from_fn(
                middleware::generate_name_middleware,
            ));
        // WithPriorityAndFairness sits after authentication, audit and
        // impersonation, before authorization (server/config.go:1015-1043).
        // Added before the audit layer so it runs inside it; absent unless
        // --enable-priority-and-fairness installed it.
        // `InstrumentRouteFunc` wraps the route itself (inside APF), so it
        // counts every request the handler chain serves.
        protected_routes = protected_routes.layer(axum_middleware::from_fn(
            crate::apiserver_request_metrics::instrument_request,
        ));
        // `AddWarningsHandler` (installer.go:814): a deprecated route's
        // `Warning:` header, added once the request reached the route.
        protected_routes = protected_routes.layer(axum_middleware::from_fn(
            crate::deprecation::warnings::add_endpoint_warnings,
        ));
        // The legacy `v1.` APIService's `/api` proxy: reached after
        // authentication and authorization, before local handling.
        protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
            state.clone(),
            handlers::aggregator::legacy_api_proxy,
        ));
        // A write to a webhook configuration invalidates the admission
        // webhook configuration cache at once, so the next request sees it
        // without waiting for the cache's watch event.
        protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
            state.clone(),
            invalidate_webhook_config_cache,
        ));
        // WithAuthorization is the innermost filter: after authentication,
        // audit, impersonation and priority-and-fairness, around the handler
        // (server/config.go:1015-1043).
        protected_routes = protected_routes
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn_with_state(
                state.authorizer.clone(),
                crate::authorization_filter::with_authorization,
            ))
            .layer(filter_latency_started!("authorization"));
        if let Some(apf) = crate::flow_control_filter::installed() {
            protected_routes = protected_routes
                .layer(axum_middleware::from_fn(filter_latency_completed))
                .layer(axum_middleware::from_fn_with_state(
                    apf,
                    crate::flow_control_filter::priority_and_fairness::<
                        kubernetes_rs_storage::StorageBackend,
                    >,
                ))
                .layer(filter_latency_started!("priorityandfairness"));
        }
        // `c.FlowControl == nil`: WithMaxInFlightLimit stands in for APF
        // (server/config.go:1033).
        else if let Some(limits) = crate::max_in_flight_filter::installed() {
            protected_routes = protected_routes.layer(axum_middleware::from_fn_with_state(
                limits,
                crate::max_in_flight_filter::with_max_in_flight_limit,
            ));
        }
        protected_routes = protected_routes
            // WithAudit sits after authentication and before the handler's
            // authorization/admission (server/config.go DefaultBuildHandlerChain).
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn(crate::audit::audit_middleware))
            .layer(filter_latency_started!("audit"))
            // The field manager names an Update's manager after the user agent
            // (handlers/create.go:259-282 `managerOrUserAgent`).
            .layer(axum_middleware::from_fn(
                crate::fieldmanager::user_agent_middleware,
            ))
            .layer(axum_middleware::from_fn(
                middleware::normalize_content_type_middleware,
            ))
            .layer(axum_middleware::from_fn(
                crate::request_scope::request_scope_gvk_middleware,
            ))
            // `SerializeObject` negotiates gzip for every API response
            // (responsewriters/writers.go:104-110); outside the content
            // negotiation above so it sees the final body.
            .layer(axum_middleware::from_fn(
                kubernetes_rs_middleware::compression::gzip_response_middleware,
            ))
            .layer(axum_middleware::from_fn(filter_latency_completed))
            .layer(axum_middleware::from_fn(middleware::auth_middleware))
            .layer(filter_latency_started!("authentication"))
            // `WithLatencyTrackers` wraps authentication (server/config.go:1084).
            .layer(axum_middleware::from_fn(
                crate::apiserver_request_metrics::with_latency_trackers_filter,
            ))
            .layer(Extension(state.token_manager.clone()))
            .layer(Extension(state.storage.clone()))
            .layer(Extension(state.unfiltered_authorizer.clone()))
            // `--anonymous-auth`, read by auth_middleware so an unauthenticated
            // request is admitted as `system:anonymous` only when it is allowed.
            .layer(Extension(state.anonymous_enabled));
    }

    // Combine routes and add shared state.
    let app = Router::new().merge(public_routes).merge(protected_routes);

    let app = app
        .layer(TraceLayer::new_for_http())
        .with_state(state.clone())
        // `WithCORS` (server/config.go:1056-1059), inside the warning recorder and
        // outside authentication; absent when `--cors-allowed-origins` is empty.
        .layer(axum::middleware::from_fn_with_state(
            state.cors.clone(),
            |axum::extract::State(cors): axum::extract::State<
                Option<Arc<kubernetes_rs_middleware::cors::Cors>>,
            >,
             req: axum::extract::Request,
             next: axum::middleware::Next| async move {
                match cors {
                    Some(cors) => {
                        kubernetes_rs_middleware::cors::with_cors(
                            axum::extract::State(cors),
                            req,
                            next,
                        )
                        .await
                    }
                    None => next.run(req).await,
                }
            },
        ))
        // `WithWarningRecorder` (server/config.go:1061): one recorder per request,
        // shared by the route's AddWarningsHandler and every `AddWarning`; inside
        // the timeout filter, outside authentication.
        .layer(axum::middleware::from_fn(
            kubernetes_rs_middleware::warning::with_warning_recorder,
        ))
        // `WithRequestDeadline` + `WithTimeoutForNonLongRunningRequests`: inside
        // request-info, outside every other filter (server/config.go:1065-1071).
        .layer(axum::middleware::from_fn(
            crate::request_timeout::request_timeout_middleware,
        ));

    // `WithWaitGroup` is unconditional; `WithWatchTerminationDuringShutdown`
    // is installed only when `ShutdownWatchTerminationGracePeriod > 0` and
    // `WithRetryAfter` only when `ShutdownSendRetryAfter`
    // (`DefaultBuildHandlerChain`, server/config.go:1072-1082). Inside
    // request-info, outside the timeout filters; inactive until the
    // shutdown sequence signals them.
    let mut app = app.layer(axum::middleware::from_fn(
        crate::lifecycle::wait_group_middleware,
    ));
    if crate::lifecycle::lifecycle().watch_termination_enabled() {
        app = app.layer(axum::middleware::from_fn(
            crate::lifecycle::watch_termination_middleware,
        ));
    }
    if crate::lifecycle::lifecycle().send_retry_after() {
        app = app.layer(axum::middleware::from_fn(
            crate::lifecycle::retry_after_middleware,
        ));
    }
    let app = app
        .layer(axum::middleware::from_fn(
            crate::middleware::capture_payload,
        ))
        // `WithHSTS` (server/config.go:1076), outside the timeout filters; absent
        // when `--strict-transport-security-directives` is empty.
        .layer(axum::middleware::from_fn_with_state(
            state.hsts.clone(),
            |axum::extract::State(hsts): axum::extract::State<
                Option<Arc<axum::http::HeaderValue>>,
            >,
             req: axum::extract::Request,
             next: axum::middleware::Next| async move {
                kubernetes_rs_middleware::hsts::with_hsts(hsts, req, next).await
            },
        ))
        // `request.WithRequestInfo`: the request's RequestInfo for the authorizers
        // (#3159).
        .layer(axum::middleware::from_fn(
            crate::request_scope::request_info_middleware,
        ))
        // The first value of `watch` / `fieldSelector` / `labelSelector` is the
        // one both RequestInfo and the handlers see (requestinfo.go:225-275).
        .layer(axum::middleware::from_fn(
            crate::request_scope::first_value_query_middleware,
        ))
        // Carries the revision a LIST was read at to the RV it stamps (#3078).
        .layer(axum::middleware::from_fn(
            crate::handlers::list_options::list_snapshot_middleware,
        ))
        // `WithMuxAndDiscoveryComplete` (server/config.go:1093).
        .layer(axum::middleware::from_fn(move |r, n| {
            crate::lifecycle::mux_and_discovery_complete_with(mux_lifecycle, r, n)
        }))
        // `WithPanicRecovery` (apiserver/pkg/server/filters/wrap.go:30-58): the
        // outermost recovery; a panicking handler answers `http.Error(w,
        // "This request caused apiserver to panic. Look in the logs for
        // details.", 500)` instead of dropping the connection.
        // `responsewriters.ErrorNegotiated` for every `Error::into_response`
        // body (#3578): re-encode per the request's Accept.
        .layer(axum::middleware::from_fn(
            crate::negotiated_error::negotiate_error_middleware,
        ))
        .layer(tower_http::catch_panic::CatchPanicLayer::custom(
            |_panic: Box<dyn std::any::Any + Send + 'static>| {
                tracing::error!("apiserver panic'd");
                // `http.Error`: text/plain body plus a trailing newline.
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    [(
                        axum::http::header::CONTENT_TYPE,
                        "text/plain; charset=utf-8",
                    )],
                    "This request caused apiserver to panic. Look in the logs for details.\n",
                )
                    .into_response()
            },
        ));

    // go-restful routes `/path` and `/path/` to the same handler (its router
    // matches on the cleaned path), so `/apis/apps/v1/` is `/apis/apps/v1`. Axum
    // does not, and a layer on a `Router` runs *after* it has routed, so the
    // slash is stripped by a layer on an outer router whose only route is the
    // fallback to the real one: it runs before the real router matches.
    Router::new()
        .fallback_service(app)
        .layer(axum_middleware::map_request(strip_trailing_slash))
}

/// Strip trailing slashes from a non-root path before routing (but not under
/// `/debug/pprof` or `/debug/flags`: the upstream debug routes distinguish the
/// bare path (302 to the trailing-slash form) from the trailing-slash form (the
/// index), so the slash carries meaning there).
async fn strip_trailing_slash(mut req: axum::extract::Request) -> axum::extract::Request {
    let path = req.uri().path();
    if path.len() > 1
        && path.ends_with('/')
        && !path.starts_with("/debug/pprof")
        && !path.starts_with("/debug/flags")
    {
        let new_path = path.trim_end_matches('/');
        // A path of only slashes trims to empty: keep the root.
        let new_path = if new_path.is_empty() { "/" } else { new_path };
        if let Ok(new_uri) = axum::http::Uri::builder()
            .path_and_query(if let Some(q) = req.uri().query() {
                format!("{new_path}?{q}")
            } else {
                new_path.to_string()
            })
            .build()
        {
            *req.uri_mut() = new_uri;
        }
    }
    req
}

/// 404 for requests naming a version or resource disabled by `--runtime-config`.
async fn runtime_config_gate(
    req: axum::extract::Request,
    next: axum_middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if crate::request_scope::runtime_config_serves_request(
        req.method(),
        req.uri().path(),
        req.uri().query(),
    ) {
        next.run(req).await
    } else {
        kubernetes_rs_common::Error::NotFound(
            "the server could not find the requested resource".to_string(),
        )
        .into_response()
    }
}

/// Remove `--runtime-config`-disabled resources from the JSON `APIResourceList`
/// of `/api/<v>` and `/apis/<g>/<v>` (upstream never installs, so never lists,
/// them: `APIGroupVersion.InstallREST` after `NewRESTStorage`'s `ResourceEnabled`).
async fn runtime_config_filter_resource_list(
    req: axum::extract::Request,
    next: axum_middleware::Next,
) -> axum::response::Response {
    let path = req.uri().path().to_string();
    let gv = kubernetes_rs_discovery::resource_list_path_gv(&path)
        .map(|(g, v)| (g.to_string(), v.to_string()));
    let resp = next.run(req).await;
    let Some((group, version)) = gv else {
        return resp;
    };
    let is_json = resp.status().is_success()
        && resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("application/json"));
    if !is_json {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 16 * 1024 * 1024).await else {
        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let mut out = bytes.to_vec();
    if let Ok(mut doc) = serde_json::from_slice::<serde_json::Value>(&bytes) {
        if kubernetes_rs_discovery::filter_resource_list(&group, &version, &mut doc) {
            if let Ok(v) = serde_json::to_vec(&doc) {
                out = v;
            }
        }
    }
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    axum::response::Response::from_parts(parts, axum::body::Body::from(out))
}

#[cfg(test)]
mod discovery_negotiation_tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    async fn get(accept: &str) -> Response {
        let app = Router::new().route(
            "/api",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "kind": "APIVersions",
                    "versions": ["v1"],
                    "serverAddressByClientCIDRs": [{"clientCIDR": "0.0.0.0/0", "serverAddress": "10.0.0.1:6443"}]
                }))
            })
            .layer(axum::middleware::from_fn(negotiate_discovery)),
        );
        app.oneshot(
            axum::http::Request::builder()
                .uri("/api")
                .header("accept", accept)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn api_versions_negotiates_protobuf() {
        let resp = get("application/vnd.kubernetes.protobuf").await;
        assert_eq!(
            resp.headers()["content-type"],
            "application/vnd.kubernetes.protobuf"
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..4], b"k8s\0");
    }

    #[tokio::test]
    async fn api_versions_negotiates_yaml() {
        let resp = get("application/yaml").await;
        assert_eq!(resp.headers()["content-type"], "application/yaml");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("kind: APIVersions"), "{text}");
        // json outranks yaml by order at equal q; q decides otherwise.
        let resp = get("application/json, application/yaml").await;
        assert_eq!(resp.headers()["content-type"], "application/json");
        let resp = get("application/json;q=0.5, application/yaml").await;
        assert_eq!(resp.headers()["content-type"], "application/yaml");
        let resp = get("*/*").await;
        assert_eq!(resp.headers()["content-type"], "application/json");
    }

    #[tokio::test]
    async fn json_stays_json() {
        let resp = get("application/json").await;
        assert_eq!(resp.headers()["content-type"], "application/json");
    }
    async fn get_with(path: &str, accept: &str, handler: axum::routing::MethodRouter) -> Response {
        Router::new()
            .route(
                path,
                handler.layer(axum::middleware::from_fn(negotiate_discovery)),
            )
            .oneshot(
                axum::http::Request::builder()
                    .uri(path)
                    .header("accept", accept)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    const PROTOBUF: &str = "application/vnd.kubernetes.protobuf";

    // negotiate.go `NegotiateMediaTypeOptions`: clauses are tried in
    // preference order, so an earlier JSON clause beats a later protobuf one.
    #[tokio::test]
    async fn earlier_json_clause_beats_later_protobuf() {
        for accept in [
            "application/json, application/vnd.kubernetes.protobuf",
            "application/vnd.kubernetes.protobuf;q=0.5, application/json",
        ] {
            let resp = get(accept).await;
            assert_eq!(
                resp.headers()["content-type"],
                "application/json",
                "{accept}"
            );
        }
        let resp = get("application/vnd.kubernetes.protobuf, application/json").await;
        assert_eq!(resp.headers()["content-type"], PROTOBUF);
    }

    // kubectl/client-go send the aggregated-discovery clause first with
    // protobuf only as a fallback; the aggregated JSON document is served
    // (aggregated/wrapper.go `WrappedHandler.ServeHTTP`).
    #[tokio::test]
    async fn aggregated_clause_keeps_json_with_protobuf_fallback() {
        let accept = "application/json;as=APIGroupDiscoveryList;v=v2;g=apidiscovery.k8s.io, \
                      application/vnd.kubernetes.protobuf";
        let resp = get_with(
            "/api",
            accept,
            axum::routing::get(handlers::discovery::get_core_api),
        )
        .await;
        let ct = resp.headers()["content-type"].to_str().unwrap().to_string();
        assert!(ct.starts_with("application/json"), "{ct}");
        assert!(ct.contains("APIGroupDiscoveryList"), "{ct}");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(doc["kind"], "APIGroupDiscoveryList");
    }

    // `/apis` answers `APIGroupList` as protobuf when that is negotiated.
    #[tokio::test]
    async fn apis_group_list_negotiates_protobuf() {
        let resp = get_with(
            "/apis",
            PROTOBUF,
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({
                    "kind": "APIGroupList", "apiVersion": "v1",
                    "groups": [{"name": "apps", "versions": [{"groupVersion": "apps/v1", "version": "v1"}],
                                "preferredVersion": {"groupVersion": "apps/v1", "version": "v1"}}]
                }))
            }),
        )
        .await;
        assert_eq!(resp.headers()["content-type"], PROTOBUF);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..4], b"k8s\0");
    }
}
