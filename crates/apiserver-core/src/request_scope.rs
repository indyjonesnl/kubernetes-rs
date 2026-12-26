//! The `RequestInfo` of the request being served, reachable from the
//! authorizers (`request.WithRequestInfo` / `RequestInfoFrom`,
//! `pkg/endpoints/request/requestinfo.go`).
//!
//! Upstream builds `authorizer.Attributes` once, from the request's
//! `RequestInfo` (`GetAuthorizerAttributes`,
//! `pkg/endpoints/filters/authorization.go:101-153`: `attribs.APIVersion =
//! requestInfo.APIVersion`). Here each handler builds its own
//! `RequestAttributes`, so the version is filled in where the attributes are
//! consumed instead of at ~200 call sites.

use crate::audit::{new_request_info, request_info, Attributes};

/// `request.RequestInfo`. The api-server binary compiles its own copy of
/// `crate::audit`, so code compiled into both must name the type through
/// here (the lib's), which is what the task-local holds.
pub type RequestInfo = Attributes;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::RequestAttributes;
use kubernetes_rs_common::storage_value::request_info as storage_value;

tokio::task_local! {
    static REQUEST_INFO: Attributes;
}

/// Serve `fut` with `info` as the current request's `RequestInfo`.
pub async fn with_request_info<F: std::future::Future>(info: Attributes, fut: F) -> F::Output {
    // `value.getRequestInfoFromContext` reads the same `RequestInfo`.
    let storage_value = storage_value::RequestInfo {
        api_group: info.api_group.clone(),
        api_version: info.api_version.clone(),
        resource: info.resource.clone(),
        subresource: info.subresource.clone(),
        verb: info.verb.clone(),
        namespace: info.namespace.clone(),
        name: info.name.clone(),
    };
    storage_value::with_request_info(storage_value, REQUEST_INFO.scope(info, fut)).await
}

/// `request.RequestInfoFrom(ctx)`: the current request's `RequestInfo`, if
/// [`request_info_middleware`] ran for it.
pub fn current_request_info() -> Option<Attributes> {
    REQUEST_INFO.try_with(|info| info.clone()).ok()
}

/// `GetAuthorizerAttributes` (authorization.go:101-153) for the request's
/// `RequestInfo`. The selectors are parsed as `AuthorizeWithSelectors` does
/// (GA and locked on since 1.34, kube_features.go:353).
pub fn get_authorizer_attributes(user: UserInfo, info: &RequestInfo) -> RequestAttributes {
    let mut attrs = if info.is_resource_request {
        RequestAttributes::new(user, info.verb.clone(), info.resource.clone())
    } else {
        RequestAttributes::new_non_resource(user, info.verb.clone(), info.path.clone())
    };
    attrs.api_group = info.api_group.clone();
    attrs.api_version = info.api_version.clone();
    attrs.namespace = Some(info.namespace.clone()).filter(|s| !s.is_empty());
    attrs.name = Some(info.name.clone()).filter(|s| !s.is_empty());
    attrs.subresource = Some(info.subresource.clone()).filter(|s| !s.is_empty());
    attrs.set_selectors(&info.field_selector, &info.label_selector);
    attrs
}

/// Axum layer: install `NewRequestInfo` of each request (`WithRequestInfo`,
/// filters/requestinfo.go).
pub async fn request_info_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let (info, failed) = new_request_info(req.method(), req.uri().path(), req.uri().query());
    if failed {
        return request_info_error(req.uri());
    }
    // Constrained impersonation authorizes the request being made before
    // the authorization filter does; the impersonation filter fills in the user.
    if kubernetes_rs_middleware::impersonation::requested(req.headers()) {
        let attributes =
            get_authorizer_attributes(kubernetes_rs_common::auth::UserInfo::anonymous(), &info);
        req.extensions_mut()
            .insert(kubernetes_rs_middleware::impersonation::RequestedAttributes(attributes));
    }
    let (group, resource) = (info.api_group.clone(), info.resource.clone());
    kubernetes_rs_storage::etcd_overrides::with_request_resource(
        &group,
        &resource,
        with_request_info(info, next.run(req)),
    )
    .await
}

/// `responsewriters.InternalError` (handlers/responsewriters/errors.go:83) of
/// "failed to create RequestInfo": an `http.Error` 500, not a `Status`.
fn request_info_error(uri: &axum::http::Uri) -> axum::response::Response {
    use axum::response::IntoResponse;
    let target = uri
        .path_and_query()
        .map_or_else(|| uri.path(), |p| p.as_str());
    let err = format!(
        "failed to create RequestInfo: unable to determine kind and namespace from url, {target}"
    );
    // `utilruntime.HandleError(err)` (errors.go:86).
    tracing::error!(error = %err, "Unhandled Error");
    let body = format!("Internal Server Error: {target:?}: {err}")
        // `sanitizer` (errors.go:33).
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    (
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/plain; charset=utf-8",
            ),
            (axum::http::header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        format!("{body}\n"),
    )
        .into_response()
}

/// `RequestScope.Kind` per `(group, version, resource, subresource)`: the
/// `fqKindToRegister` of every resource and subresource the installer registers
/// (`installer.go:1127`), here the same list discovery serves.
type ScopeKinds =
    std::collections::HashMap<(String, String, String, String), (String, String, String)>;

static SCOPE_KINDS: std::sync::LazyLock<ScopeKinds> = std::sync::LazyLock::new(|| {
    kubernetes_rs_discovery::registered_kinds()
        .into_iter()
        .map(|k| {
            (
                (k.group, k.version, k.resource, k.subresource),
                (k.kind_group, k.kind_version, k.kind),
            )
        })
        .collect()
});

/// The `gvk` default the request's handler passes to `Serializer.Decode`, if it
/// is a built-in resource request.
///
/// - DELETE and DELETE-collection decode `DeleteOptions` with
///   `scope.MetaGroupVersion.WithKind("DeleteOptions")` (`handlers/delete.go:103`
///   and `:280`; `MetaGroupVersion` is `metav1.SchemeGroupVersion`,
///   `meta.k8s.io/v1`, `installer.go:683`).
/// - POST (`create.go:116`) and PUT (`update.go:104`) use `scope.Kind`.
/// - PATCH takes no default: its body is a patch document, not a decoded
///   object (`patch.go`).
pub fn request_scope_gvk(
    method: &axum::http::Method,
    info: &Attributes,
) -> Option<kubernetes_rs_protobuf::DefaultGvk> {
    use axum::http::Method;
    if !info.is_resource_request {
        return None;
    }
    if *method == Method::DELETE {
        return Some(kubernetes_rs_protobuf::DefaultGvk {
            group: "meta.k8s.io".to_string(),
            version: "v1".to_string(),
            kind: "DeleteOptions".to_string(),
        });
    }
    if !matches!(*method, Method::POST | Method::PUT) {
        return None;
    }
    let key = (
        info.api_group.clone(),
        info.api_version.clone(),
        info.resource.clone(),
        info.subresource.clone(),
    );
    SCOPE_KINDS.get(&key).map(
        |(group, version, kind)| kubernetes_rs_protobuf::DefaultGvk {
            group: group.clone(),
            version: version.clone(),
            kind: kind.clone(),
        },
    )
}

/// Axum layer: hand the request scope's kind to
/// [`kubernetes_rs_middleware::normalize_content_type_middleware`], which
/// decodes the protobuf body with it as `Serializer.Decode`'s default `gvk`
/// (`handlers/create.go:127`, `update.go:115`, `delete.go:103`). Mount it directly
/// outside that middleware.
pub async fn request_scope_gvk_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;
    if matches!(*req.method(), Method::POST | Method::PUT | Method::DELETE) {
        let info = request_info(req.method(), req.uri().path(), req.uri().query());
        if let Some(gvk) = request_scope_gvk(req.method(), &info) {
            req.extensions_mut()
                .insert(kubernetes_rs_middleware::RequestScopeGvk(gvk));
        }
    }
    next.run(req).await
}

/// `--runtime-config` gate for a request. The group, version and resource come
/// from `NewRequestInfo` ([`request_info`]), as upstream's handlers are
/// installed per `APIGroupVersion` resource: `/api/v1/proxy/nodes/n1` is
/// resource `nodes`, `/api/v1/namespaces/example` is `namespaces`,
/// `/api/v1/namespaces/example/pods` is `pods`. A per-version discovery path
/// (`/api/v1`, `/apis/<g>/<v>`; non-resource for `RequestInfo`) is gated on its
/// version. Anything else, and versions the config does not track (CRDs,
/// aggregated APIs), is served.
pub fn runtime_config_serves_request(
    method: &axum::http::Method,
    path: &str,
    query: Option<&str>,
) -> bool {
    use kubernetes_rs_discovery::{
        resource_list_path_gv, runtime_config_serves_resource, runtime_config_serves_version,
    };
    if let Some((group, version)) = resource_list_path_gv(path) {
        return runtime_config_serves_version(group, version);
    }
    let info = request_info(method, path, query);
    if !info.is_resource_request {
        return true;
    }
    // `ResourceEnabled`: the resource's own setting beats its version's.
    if info.resource.is_empty() {
        runtime_config_serves_version(&info.api_group, &info.api_version)
    } else {
        runtime_config_serves_resource(&info.api_group, &info.api_version, &info.resource)
    }
}

/// [`runtime_config_serves_request`] for a document path (OpenAPI `paths`, which
/// are `GET` URL templates like `/api/v1/namespaces/{name}/finalize`).
pub fn runtime_config_serves_path(path: &str) -> bool {
    runtime_config_serves_request(&axum::http::Method::GET, path, None)
}

/// The query parameters that decide what a request is authorized as: `watch`
/// (list vs watch), `fieldSelector` (the name, and the selectors) and
/// `labelSelector` (requestinfo.go:225-275).
const AUTHZ_QUERY_KEYS: [&str; 3] = ["watch", "fieldSelector", "labelSelector"];

/// `query` with a repeated authorization parameter reduced to its first
/// occurrence, or `None` when nothing repeats. Upstream reads the first value
/// of a key everywhere (`DecodeParameters` / `req.URL.Query()[k][0]`), so
/// `RequestInfo` and the handler agree on which one counts. The handlers here
/// decode into a `HashMap`, where the last value wins; left alone, a request
/// authorized for `fieldSelector=metadata.name=a` could be served the
/// `=b` that follows it. Keys are compared decoded, as the handlers decode
/// them (`wat%63h` is `watch`); every other parameter (a repeatable one like
/// `command`, `dryRun`) is left byte for byte.
pub fn first_value_for_authz_keys(query: &str) -> Option<String> {
    let mut seen: Vec<String> = Vec::new();
    let mut kept: Vec<&str> = Vec::new();
    let mut dropped = false;
    for segment in query.split('&') {
        let key = url::form_urlencoded::parse(segment.as_bytes())
            .next()
            .map(|(k, _)| k.into_owned())
            .unwrap_or_default();
        if AUTHZ_QUERY_KEYS.contains(&key.as_str()) {
            if seen.contains(&key) {
                dropped = true;
                continue;
            }
            seen.push(key);
        }
        kept.push(segment);
    }
    dropped.then(|| kept.join("&"))
}

/// Axum layer: [`first_value_for_authz_keys`] on every request's query,
/// outside [`request_info_middleware`] so the filter and the handler read the
/// same one.
pub async fn first_value_query_middleware(
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if let Some(query) = req.uri().query().and_then(first_value_for_authz_keys) {
        let mut parts = req.uri().clone().into_parts();
        let path_and_query = format!("{}?{}", req.uri().path(), query);
        if let Ok(pq) = path_and_query.parse() {
            parts.path_and_query = Some(pq);
            if let Ok(uri) = axum::http::Uri::from_parts(parts) {
                *req.uri_mut() = uri;
            }
        }
    }
    next.run(req).await
}

/// `Attributes.GetAPIVersion` for `attr`: the version the caller set, else the
/// current request's `RequestInfo.APIVersion` when `attr` is about that
/// request's own resource. A check on another resource (an escalation or
/// signer check inside the request) must not inherit the request's version.
pub fn api_version_for(attr: &RequestAttributes) -> String {
    if !attr.api_version.is_empty() {
        return attr.api_version.clone();
    }
    REQUEST_INFO
        .try_with(|info| {
            (info.is_resource_request
                && info.resource == attr.resource
                && info.api_group == attr.api_group)
                .then(|| info.api_version.clone())
        })
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// `attr` with the current request's selectors, parsed as
/// `GetAuthorizerAttributes` does (filters/authorization.go:126-150,
/// `AuthorizeWithSelectors`, GA and locked on since 1.34). As with
/// [`api_version_for`], only when `attr` is about the request's own
/// resource and verb, and the caller has not set selectors itself.
pub fn with_request_selectors(attr: &RequestAttributes) -> std::borrow::Cow<'_, RequestAttributes> {
    use std::borrow::Cow;
    if !attr.field_selector_requirements.is_empty()
        || attr.field_selector_parsing_err.is_some()
        || !attr.label_selector_requirements.is_empty()
        || attr.label_selector_parsing_err.is_some()
    {
        return Cow::Borrowed(attr);
    }
    let selectors = REQUEST_INFO
        .try_with(|info| {
            (info.is_resource_request
                && info.resource == attr.resource
                && info.api_group == attr.api_group
                && info.verb == attr.verb
                && (!info.field_selector.is_empty() || !info.label_selector.is_empty()))
            .then(|| (info.field_selector.clone(), info.label_selector.clone()))
        })
        .ok()
        .flatten();
    match selectors {
        Some((field, label)) => {
            let mut a = attr.clone();
            a.set_selectors(&field, &label);
            Cow::Owned(a)
        }
        None => Cow::Borrowed(attr),
    }
}

/// `attr` with `RequestInfo.Name` when the request's own list/watch names its
/// object through an exact `metadata.name` field selector
/// (requestinfo.go:247-253), which `GetAuthorizerAttributes` hands to the
/// authorizer as `Attributes.GetName()` (authorization.go:111-119).
///
/// Every list/watch handler builds its attributes without a name; this fills
/// it in once, where [`api_version_for`] and [`with_request_selectors`] fill
/// the version and selectors, instead of at ~100 call sites. Only for `attr`
/// about the request's own resource, verb and scope, so a check on another
/// object made inside the request is left alone. Dropped together with the
/// per-handler checks (#3515).
pub fn with_request_name(attr: &RequestAttributes) -> std::borrow::Cow<'_, RequestAttributes> {
    use std::borrow::Cow;
    if attr.name.as_deref().is_some_and(|n| !n.is_empty())
        || !matches!(attr.verb.as_str(), "list" | "watch")
    {
        return Cow::Borrowed(attr);
    }
    let name = REQUEST_INFO
        .try_with(|info| {
            (info.is_resource_request
                && !info.name.is_empty()
                && info.verb == attr.verb
                && info.resource == attr.resource
                && info.api_group == attr.api_group
                && info.subresource == attr.subresource.clone().unwrap_or_default()
                && info.namespace == attr.namespace.clone().unwrap_or_default())
            .then(|| info.name.clone())
        })
        .ok()
        .flatten();
    match name {
        Some(name) => {
            let mut a = attr.clone();
            a.name = Some(name);
            Cow::Owned(a)
        }
        None => Cow::Borrowed(attr),
    }
}

/// The verb of a list handler's own check: `watch` when `RequestInfo` derived
/// it (`?watch=true`, requestinfo.go:241-245) for a handler that serves the
/// request as a list, `list` otherwise.
pub fn list_or_watch_verb() -> &'static str {
    let watch = REQUEST_INFO
        .try_with(|info| info.is_resource_request && info.verb == "watch")
        .unwrap_or(false);
    if watch {
        "watch"
    } else {
        "list"
    }
}

/// The authorizer the handlers (and the `WithAuthorization` filter) use: the
/// configured one, with [`with_request_name`] applied to every check.
pub struct RequestInfoAuthorizer {
    inner: std::sync::Arc<dyn kubernetes_rs_common::authz::Authorizer>,
}

impl RequestInfoAuthorizer {
    pub fn new(inner: std::sync::Arc<dyn kubernetes_rs_common::authz::Authorizer>) -> Self {
        Self { inner }
    }
}

#[async_trait::async_trait]
impl kubernetes_rs_common::authz::Authorizer for RequestInfoAuthorizer {
    async fn authorize(
        &self,
        attrs: &RequestAttributes,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_common::authz::Decision> {
        self.inner.authorize(&with_request_name(attrs)).await
    }
    async fn authorize_opinion(
        &self,
        attrs: &RequestAttributes,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_common::authz::Opinion> {
        self.inner
            .authorize_opinion(&with_request_name(attrs))
            .await
    }
    async fn authorize_outcome(
        &self,
        attrs: &RequestAttributes,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_common::authz::AuthorizationOutcome> {
        self.inner
            .authorize_outcome(&with_request_name(attrs))
            .await
    }
    async fn get_user_rules_outcome(
        &self,
        user: &kubernetes_rs_common::auth::UserInfo,
        namespace: &str,
    ) -> kubernetes_rs_common::Result<kubernetes_rs_common::authz::UserRulesOutcome> {
        self.inner.get_user_rules_outcome(user, namespace).await
    }
}

#[cfg(test)]
mod runtime_config_gate_tests {
    use super::*;
    use axum::http::Method;
    use kubernetes_rs_discovery::{resource_config::ResourceConfig, set_runtime_config};

    fn gv(g: &str, v: &str) -> (String, String) {
        (g.to_string(), v.to_string())
    }

    /// The runtime config is process-global; one test installs and clears it.
    #[test]
    #[serial_test::serial]
    fn gate_uses_request_info_resource() {
        let mut c = ResourceConfig::new();
        c.enable_versions(&[gv("", "v1"), gv("apps", "v1"), gv("batch", "v1")]);
        c.disable_versions(&[gv("batch", "v1")]);
        c.disable_resources(&[
            ("".into(), "v1".into(), "nodes".into()),
            ("".into(), "v1".into(), "namespaces".into()),
            ("apps".into(), "v1".into(), "daemonsets".into()),
        ]);
        set_runtime_config(Some(c));
        let served = |m: Method, p: &str| runtime_config_serves_request(&m, p, None);
        // proxy forms (requestinfo.go specialVerbs, NoSubresources)
        assert!(!served(Method::GET, "/api/v1/proxy/nodes/n1"));
        assert!(!served(Method::GET, "/api/v1/proxy/nodes/n1/stats"));
        assert!(served(Method::GET, "/api/v1/proxy/namespaces/ns/pods/p1"));
        assert!(!served(Method::GET, "/api/v1/proxy/namespaces/ns/nodes/n1"));
        // namespaces as a resource, and its subresources
        assert!(!served(Method::GET, "/api/v1/namespaces"));
        assert!(!served(Method::GET, "/api/v1/namespaces/example"));
        assert!(!served(Method::PUT, "/api/v1/namespaces/example/finalize"));
        assert!(!served(Method::PUT, "/api/v1/namespaces/example/status"));
        assert!(!served(Method::GET, "/api/v1/watch/namespaces/example"));
        // `namespaces/<ns>/pods` is governed by `pods`, not `namespaces`
        assert!(served(Method::GET, "/api/v1/namespaces/example/pods"));
        assert!(served(Method::GET, "/api/v1/namespaces/example/pods/p/log"));
        // a namespace literally named like a disabled resource is not that resource
        assert!(served(Method::GET, "/api/v1/namespaces/nodes/pods"));
        assert!(!served(Method::GET, "/api/v1/nodes"));
        // watch prefix, subresources, versions
        assert!(!served(Method::GET, "/apis/apps/v1/watch/daemonsets"));
        assert!(!served(
            Method::GET,
            "/apis/apps/v1/namespaces/a/daemonsets/x/status"
        ));
        assert!(served(Method::GET, "/apis/apps/v1/deployments"));
        assert!(!served(Method::GET, "/apis/batch/v1"));
        assert!(!served(Method::GET, "/apis/batch/v1/jobs"));
        assert!(served(Method::GET, "/apis/example.com/v1/things"));
        assert!(served(Method::GET, "/healthz"));
        // OpenAPI path templates
        assert!(!runtime_config_serves_path("/api/v1/namespaces/{name}"));
        assert!(!runtime_config_serves_path(
            "/api/v1/namespaces/{name}/finalize"
        ));
        assert!(runtime_config_serves_path(
            "/api/v1/namespaces/{namespace}/pods"
        ));
        set_runtime_config(None);
    }
}
