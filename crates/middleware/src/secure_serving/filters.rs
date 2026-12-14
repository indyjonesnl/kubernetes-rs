//! The handler chain of the controller-manager / scheduler secure server.
//!
//! Upstream sources (release-1.35):
//! * `staging/src/k8s.io/controller-manager/app/serve.go:34-54`
//!   (`BuildHandlerChain`) and `cmd/kube-scheduler/app/server.go:340-352`
//!   (`buildHandlerChain`): panic recovery, HTTP logging, cache control,
//!   request info, authentication, authorization, innermost the mux.
//! * `staging/src/k8s.io/apiserver/pkg/endpoints/filters/authentication.go:61-141`
//!   (`WithAuthentication`, `Unauthorized`), `authorization.go:55-100`
//!   (`WithAuthorization`), `cachecontrol.go:25-35`
//! * `staging/src/k8s.io/apiserver/pkg/server/filters/wrap.go:30-75`
//!   (`WithPanicRecovery`)
//! * `staging/src/k8s.io/apiserver/pkg/endpoints/handlers/responsewriters/errors.go:36-91`
//!   (`Forbidden`, `ForbiddenStatusError`, `forbiddenMessage`, `InternalError`)
//! * `staging/src/k8s.io/apimachinery/pkg/api/errors/errors.go:209-229` (`NewForbidden`)
//!
//! `RequestInfoFactory{}` has no API prefixes, so `NewRequestInfo`
//! (`apiserver/pkg/endpoints/request/requestinfo.go:130-146`) classifies EVERY
//! request as a non-resource request with `Path = URL.Path` and
//! `Verb = lower(Method)`; that is all [`authorizer_attributes`] needs.
//!
//! The 401 and 403 bodies are written by `ErrorNegotiated`
//! ([`crate::negotiated_error`]): json / yaml / protobuf per the request's
//! `Accept` header (#3532).
//!
//! `UnauthenticatedHTTP2DOSMitigation` (`authentication.go:115-142`, feature
//! gate of the same name, Beta, default true since 1.29, read per request):
//! the success path ends the HTTP/2 connection only for anonymous users; the
//! auth-failure path ends it for every HTTP/2 request. The connection is ended
//! with a GOAWAY ([`CloseConnection`], see [`super::serve`]).

use super::authn::{
    clear_authentication_headers, AuthRequest, RequestAuthenticator, ALL_UNAUTHENTICATED,
    ANONYMOUS_USER,
};
use super::serve::CloseConnection;
use crate::negotiated_error::{error_negotiated, respond_with_error};
use crate::PeerCertificates;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, Method, StatusCode, Version};
use axum::middleware::{from_fn, Next};
use axum::response::Response;
use axum::Router;
use futures::FutureExt;
use kubernetes_rs_common::auth::UserInfo;
use kubernetes_rs_common::authz::{Authorizer, Decision, RequestAttributes};
use kubernetes_rs_common::error::Error;
use kubernetes_rs_common::types::Status;
use std::collections::HashMap;
use std::sync::Arc;

/// The authenticated user of a request (`genericapirequest.WithUser`).
#[derive(Clone, Debug)]
pub struct AuthenticatedUser(pub UserInfo);

/// `sanitizer` (errors.go:33).
fn sanitize(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `forbiddenMessage` (errors.go:60-80).
pub fn forbidden_message(attrs: &RequestAttributes) -> String {
    let username = &attrs.user.username;
    if attrs.is_non_resource_request {
        return format!(
            "User {:?} cannot {} path {:?}",
            username,
            attrs.verb,
            attrs.path.as_deref().unwrap_or("")
        );
    }
    let mut resource = attrs.resource.clone();
    if let Some(sub) = attrs.subresource.as_deref().filter(|s| !s.is_empty()) {
        resource = format!("{resource}/{sub}");
    }
    if let Some(ns) = attrs.namespace.as_deref().filter(|s| !s.is_empty()) {
        return format!(
            "User {:?} cannot {} resource {:?} in API group {:?} in the namespace {:?}",
            username, attrs.verb, resource, attrs.api_group, ns
        );
    }
    format!(
        "User {:?} cannot {} resource {:?} in API group {:?} at the cluster scope",
        username, attrs.verb, resource, attrs.api_group
    )
}

/// `NewForbidden(gr, name, err)` as `ForbiddenStatusError` builds it
/// (errors.go:45-58): the `metav1.Status` JSON.
pub fn forbidden_status(attrs: &RequestAttributes, reason: &str) -> serde_json::Value {
    let msg = sanitize(&forbidden_message(attrs));
    let err = if reason.is_empty() {
        msg
    } else {
        format!("{msg}: {reason}")
    };
    let group = &attrs.api_group;
    let resource = &attrs.resource;
    let name = attrs.name.as_deref().unwrap_or("");
    // NewForbidden (errors.go:209-229)
    let message = if group.is_empty() && resource.is_empty() {
        format!("forbidden: {err}")
    } else {
        let gr = if group.is_empty() {
            resource.clone()
        } else {
            format!("{resource}.{group}")
        };
        if name.is_empty() {
            format!("{gr} is forbidden: {err}")
        } else {
            format!("{gr} {name:?} is forbidden: {err}")
        }
    };
    let mut details = serde_json::Map::new();
    if !name.is_empty() {
        details.insert("name".into(), name.into());
    }
    if !group.is_empty() {
        details.insert("group".into(), group.as_str().into());
    }
    if !resource.is_empty() {
        details.insert("kind".into(), resource.as_str().into());
    }
    serde_json::json!({
        "kind": "Status", "apiVersion": "v1", "metadata": {},
        "status": "Failure",
        "message": message,
        "reason": "Forbidden",
        "details": details,
        "code": 403
    })
}

/// The failed-authentication audit decorator
/// (`WithFailedAuthenticationAudit`, filters/authn_audit.go:33; wired at
/// `server/config.go:1046-1047` around `Unauthorized`). The audit pipeline lives
/// in the api-server crate, which installs it here at startup; with none
/// installed the 401 is returned undecorated (authn_audit.go:34-36).
pub type FailedAuthenticationAuditFn = for<'a> fn(
    &'a axum::http::Method,
    &'a axum::http::Uri,
    &'a axum::http::HeaderMap,
    bool,
    Option<&'a kubernetes_rs_common::types::Status>,
    axum::response::Response,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = axum::response::Response> + Send + 'a>,
>;

static FAILED_AUTHN_AUDIT: std::sync::OnceLock<FailedAuthenticationAuditFn> =
    std::sync::OnceLock::new();

pub fn install_failed_authentication_audit(f: FailedAuthenticationAuditFn) {
    let _ = FAILED_AUTHN_AUDIT.set(f);
}

/// Run the installed failed-authentication audit over the 401 `failed`.
pub async fn audit_failed_authentication(
    method: &axum::http::Method,
    uri: &axum::http::Uri,
    headers: &axum::http::HeaderMap,
    has_peer_certs: bool,
    status: Option<&kubernetes_rs_common::types::Status>,
    failed: axum::response::Response,
) -> axum::response::Response {
    match FAILED_AUTHN_AUDIT.get() {
        Some(f) => f(method, uri, headers, has_peer_certs, status, failed).await,
        None => failed,
    }
}

/// `apierrors.NewUnauthorized("Unauthorized")` rendered by `ErrorToAPIStatus`.
pub fn unauthorized_status() -> serde_json::Value {
    serde_json::json!({
        "kind": "Status", "apiVersion": "v1", "metadata": {},
        "status": "Failure", "message": "Unauthorized",
        "reason": "Unauthorized", "code": 401
    })
}

/// `GetAuthorizerAttributes` (authorization.go:101-153) for a request whose
/// `RequestInfo` came from an empty `RequestInfoFactory`.
pub fn authorizer_attributes(
    user: Option<&UserInfo>,
    method: &Method,
    path: &str,
) -> RequestAttributes {
    let user = user.cloned().unwrap_or(UserInfo {
        username: String::new(),
        uid: String::new(),
        groups: vec![],
        extra: HashMap::new(),
    });
    RequestAttributes::new_non_resource(user, method.as_str().to_lowercase(), path)
}

/// Name of the gate behind the mitigation (kube_features.go:275,
/// `UnauthenticatedHTTP2DOSMitigation`: Beta, default true from 1.29).
const HTTP2_DOS_MITIGATION_GATE: &str = "UnauthenticatedHTTP2DOSMitigation";

/// `utilfeature.DefaultFeatureGate.Enabled(UnauthenticatedHTTP2DOSMitigation)`,
/// read per request like upstream (authentication.go:118, :135).
fn http2_dos_mitigation_enabled() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled(HTTP2_DOS_MITIGATION_GATE).unwrap_or(true)
}

/// `w.Header().Set("Connection", "close")` on an `HTTP/2` response: the client
/// is limited to this request and the connection is torn down after it
/// (authentication.go:118-121 and :135-138, after
/// https://github.com/golang/net/commit/97aa3a539ec716117a9d15a4659a911f50d13c3c).
///
/// Go's http2 server turns that header into a GOAWAY and hides it from the
/// client; hyper strips the header and keeps the connection, so the intent is
/// carried as the [`CloseConnection`] response extension instead, which the
/// serving layer ([`super::serve`]) turns into `graceful_shutdown`.
fn insert_connection_close(resp: &mut Response) {
    if http2_dos_mitigation_enabled() {
        resp.extensions_mut().insert(CloseConnection);
    }
}

/// `GoawayDecider` (`filters/goaway.go`): decides whether the server sends a
/// GOAWAY for a request.
pub trait GoawayDecider: Send + Sync {
    fn goaway(&self, req: &Request) -> bool;
}

/// `probabilisticGoawayDecider` (`goaway.go`): `p.next() < p.chance`, with
/// `next` a uniform float in `[0, 1)`.
pub struct ProbabilisticGoawayDecider {
    chance: f64,
    next: Box<dyn Fn() -> f64 + Send + Sync>,
}

impl ProbabilisticGoawayDecider {
    pub fn new(chance: f64) -> Self {
        Self::with_source(chance, rand::random::<f64>)
    }

    pub fn with_source(chance: f64, next: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        Self {
            chance,
            next: Box::new(next),
        }
    }
}

impl GoawayDecider for ProbabilisticGoawayDecider {
    fn goaway(&self, _req: &Request) -> bool {
        (self.next)() < self.chance
    }
}

/// `goaway.ServeHTTP` (`goaway.go`): for an `HTTP/2.0` request the decider
/// approves, send a GOAWAY and tear the connection down when idle
/// (`w.Header().Set("Connection", "close")`), carried here as the
/// [`CloseConnection`] extension (see [`insert_connection_close`]). Unlike the
/// DoS mitigation this is not feature gated.
pub async fn goaway_middleware(
    decider: Arc<dyn GoawayDecider>,
    req: Request,
    next: Next,
) -> Response {
    let close = req.version() == Version::HTTP_2 && decider.goaway(&req);
    let mut resp = next.run(req).await;
    if close {
        resp.extensions_mut().insert(CloseConnection);
    }
    resp
}

/// `WithProbabilisticGoaway(handler, chance)` (`goaway.go`), mounted by
/// `DefaultBuildHandlerChain` (`server/config.go:1075`) when
/// `c.GoawayChance > 0` and HTTP/2 is enabled.
pub fn with_probabilistic_goaway(app: Router, chance: f64) -> Router {
    with_goaway_decider(app, Arc::new(ProbabilisticGoawayDecider::new(chance)))
}

/// [`with_probabilistic_goaway`] with an explicit decider.
pub fn with_goaway_decider(app: Router, decider: Arc<dyn GoawayDecider>) -> Router {
    app.layer(from_fn(move |req: Request, next: Next| {
        goaway_middleware(decider.clone(), req, next)
    }))
}

/// `isAnonymousUser` (authentication.go:131-141).
pub fn is_anonymous_user(u: &UserInfo) -> bool {
    u.username == ANONYMOUS_USER || u.groups.iter().any(|g| g == ALL_UNAUTHENTICATED)
}

/// The `metav1.Status` a `*_status` helper built, as the typed object
/// `ErrorNegotiated` serializes.
fn to_status(body: serde_json::Value) -> Status {
    serde_json::from_value(body).expect("a Status built by this module deserializes")
}

/// `http.Error`.
pub fn http_error(code: StatusCode, msg: &str) -> Response {
    Response::builder()
        .status(code)
        .header("content-type", "text/plain; charset=utf-8")
        .header("x-content-type-options", "nosniff")
        .body(Body::from(format!("{msg}\n")))
        .unwrap()
}

/// `responsewriters.InternalError` (errors.go:83-87).
pub fn internal_error_response(request_uri: &str, err: &str) -> Response {
    tracing::error!("{err}");
    http_error(
        StatusCode::INTERNAL_SERVER_ERROR,
        &sanitize(&format!("Internal Server Error: {request_uri:?}: {err}")),
    )
}

/// `WithAuthentication` + `Unauthorized`: the middleware itself.
pub async fn authentication_middleware(
    authn: Arc<dyn RequestAuthenticator>,
    req: Request,
    next: Next,
) -> Response {
    let (mut parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().map(str::to_owned);
    let request_headers = parts.headers.clone();
    let peer_certs: Vec<Vec<u8>> = parts
        .extensions
        .get::<PeerCertificates>()
        .map(|p| p.0.as_ref().clone())
        .unwrap_or_default();
    let authn_start = std::time::Instant::now();
    let result = authn
        .authenticate_request(&mut AuthRequest {
            headers: &mut parts.headers,
            path: &path,
            peer_certs: &peer_certs,
        })
        .await;
    // `recordAuthenticationMetrics` (authentication.go:56-72).
    crate::authentication_metrics::record_authentication_metrics(
        result.as_ref().ok().and_then(|r| r.as_ref()).map(|r| {
            crate::authentication_metrics::AuthResponse {
                username: &r.user.username,
                audiences: &[],
            }
        }),
        matches!(result, Ok(Some(_))),
        result.is_err(),
        &[],
        authn_start.elapsed(),
    );
    let resp = match result {
        Ok(Some(r)) => r,
        other => {
            if let Err(e) = other {
                tracing::error!("Unable to authenticate the request: {e}");
            }
            // `Unauthorized` (authentication.go:127-140):
            // `ErrorNegotiated(NewUnauthorized("Unauthorized"), ...)`.
            let mut response = error_negotiated(
                &to_status(unauthorized_status()),
                &request_headers,
                query.as_deref(),
            );
            // `UnauthenticatedHTTP2DOSMitigation` (authentication.go:133-142):
            // every HTTP/2 request rejected here gets `Connection: close`.
            if parts.version == Version::HTTP_2 {
                insert_connection_close(&mut response);
            }
            return response;
        }
    };
    // authorization header is not required anymore in case of a successful authentication.
    parts.headers.remove("authorization");
    // delete standard front proxy headers
    clear_authentication_headers(
        &mut parts.headers,
        &["X-Remote-User".to_string()],
        &["X-Remote-Uid".to_string()],
        &["X-Remote-Group".to_string()],
        &["X-Remote-Extra-".to_string()],
    );
    let is_http2 = parts.version == Version::HTTP_2;
    let anonymous = is_anonymous_user(&resp.user);
    parts.extensions.insert(AuthenticatedUser(resp.user));
    let mut response = next.run(Request::from_parts(parts, body)).await;
    // `UnauthenticatedHTTP2DOSMitigation` (authentication.go:115-122):
    // anonymous users on HTTP/2 are limited to this request.
    if is_http2 && anonymous {
        insert_connection_close(&mut response);
    }
    response
}

/// `WithAuthorization`: the middleware itself.
pub async fn authorization_middleware(
    authz: Arc<dyn Authorizer>,
    req: Request,
    next: Next,
) -> Response {
    let user = req.extensions().get::<AuthenticatedUser>().cloned();
    let headers: HeaderMap = req.headers().clone();
    let query = req.uri().query().map(str::to_owned);
    let attributes =
        authorizer_attributes(user.as_ref().map(|u| &u.0), req.method(), req.uri().path());
    match authz.authorize(&attributes).await {
        // an authorizer like RBAC could encounter evaluation errors and still allow the request,
        // so the decision is checked before the error.
        Ok(Decision::Allow) => next.run(req).await,
        Ok(Decision::Deny(reason)) => {
            tracing::debug!("Forbidden: URI {} reason {reason}", req.uri());
            // `Forbidden` (errors.go:36-38) -> `RespondWithError`.
            respond_with_error(
                &to_status(forbidden_status(&attributes, &reason)),
                &headers,
                query.as_deref(),
            )
        }
        Err(e) => {
            let uri = req
                .uri()
                .path_and_query()
                .map(|p| p.as_str().to_string())
                .unwrap_or_else(|| req.uri().to_string());
            let msg = match e {
                Error::Authorization(m) => m,
                other => other.to_string(),
            };
            internal_error_response(&uri, &msg)
        }
    }
}

/// `WithCacheControl` (cachecontrol.go:25-35).
async fn cache_control_middleware(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    if !resp.headers().contains_key("cache-control") {
        resp.headers_mut().insert(
            "cache-control",
            axum::http::HeaderValue::from_static("no-cache, private"),
        );
    }
    resp
}

/// `WithPanicRecovery` (wrap.go:30-60).
async fn panic_recovery_middleware(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    match std::panic::AssertUnwindSafe(next.run(req))
        .catch_unwind()
        .await
    {
        Ok(r) => r,
        Err(_) => {
            tracing::error!("apiserver panic'd method={method} URI={uri}");
            http_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "This request caused apiserver to panic. Look in the logs for details.",
            )
        }
    }
}

/// `BuildHandlerChain` / `buildHandlerChain`: wraps `handler` so every request
/// is authenticated, then authorized, before it is served. A `None` authenticator
/// or authorizer disables that filter (as upstream's `nil` does).
pub fn build_handler_chain(
    handler: Router,
    authz: Option<Arc<dyn Authorizer>>,
    authn: Option<Arc<dyn RequestAuthenticator>>,
) -> Router {
    build_handler_chain_with_timeout(handler, authz, authn, None)
}

/// [`build_handler_chain`] with `WithRequestDeadline` and
/// `WithTimeoutForNonLongRunningRequests` (`DefaultBuildHandlerChain`,
/// config.go:1065-1071) between cache-control and authentication, when `timeout`
/// is given.
pub fn build_handler_chain_with_timeout(
    handler: Router,
    authz: Option<Arc<dyn Authorizer>>,
    authn: Option<Arc<dyn RequestAuthenticator>>,
    timeout: Option<Arc<crate::request_timeout::RequestTimeoutConfig>>,
) -> Router {
    let mut handler = handler;
    if let Some(authz) = authz {
        handler = handler.layer(from_fn(move |req, next| {
            authorization_middleware(authz.clone(), req, next)
        }));
    } else {
        tracing::warn!("Authorization is disabled");
    }
    if let Some(authn) = authn {
        handler = handler.layer(from_fn(move |req, next| {
            authentication_middleware(authn.clone(), req, next)
        }));
    } else {
        tracing::warn!("Authentication is disabled");
    }
    // WithRequestInfo is implicit: see the module docs.
    if let Some(cfg) = timeout {
        handler = handler.layer(from_fn(move |req, next| {
            crate::request_timeout::request_timeout_middleware(cfg.clone(), req, next)
        }));
    }
    handler = handler.layer(from_fn(cache_control_middleware));
    // WithHTTPLogging (wrap.go:62-64): between cache control and panic
    // recovery, like the upstream chain. Log only via `tracing::trace!`.
    handler = handler.layer(from_fn(super::http_logging::http_logging_middleware));
    handler.layer(from_fn(panic_recovery_middleware))
}
