//! `NegotiateOutputMediaType` / `NegotiateOutputMediaTypeStream`
//! (apiserver `endpoints/handlers/negotiation/negotiate.go:51-71`): every
//! resource handler negotiates before it does anything, so an unacceptable
//! `Accept` is a 406 and the request has no effect.

use axum::{
    extract::Request,
    http::{header::ACCEPT, HeaderMap, Method, Uri},
    middleware::Next,
    response::{IntoResponse, Response},
};

/// The storages with no `ConvertToTable`, so `scope.TableConvertor` is nil
/// (installer.go:482): the review resources (`pkg/registry/{authentication,
/// authorization}`), the pod `BindingREST`, `EphemeralContainersREST`,
/// `ResizeREST` and `EvictionREST`, `TokenREST`, the namespace
/// `FinalizeREST`, the CSR `ApprovalREST` and the DeviceTaintRule and
/// ResourceClaim `StatusREST`.
fn has_table_convertor(group: &str, resource: &str, subresource: &str) -> bool {
    !(matches!(group, "authentication.k8s.io" | "authorization.k8s.io")
        || resource == "bindings"
        || matches!(
            (resource, subresource),
            (
                "pods",
                "binding" | "ephemeralcontainers" | "resize" | "eviction"
            ) | ("serviceaccounts", "token")
                | ("namespaces", "finalize")
                | ("certificatesigningrequests", "approval")
                | ("devicetaintrules" | "resourceclaims", "status")
        ))
}

/// The 406 for a resource request whose `Accept` the endpoint cannot serve.
/// A custom resource endpoint has no protobuf serializer and always has a
/// `TableConvertor` (`customresource_handler.go`,
/// `TableConvertor: storages[v.Name].CustomResource`). Connect subresources stream their
/// own content types and do not negotiate.
pub fn refusal(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    custom_resource: bool,
) -> Option<Response> {
    let info = crate::audit::request_info(method, uri.path(), uri.query());
    if !info.is_resource_request
        || info.verb == "proxy"
        || matches!(
            info.subresource.as_str(),
            "log" | "exec" | "attach" | "portforward" | "proxy"
        )
    {
        return None;
    }
    // `req.Header.Get`: the first value.
    let accept = headers.get(ACCEPT)?.to_str().ok()?;
    let table =
        custom_resource || has_table_convertor(&info.api_group, &info.resource, &info.subresource);
    kubernetes_rs_middleware::accept::not_acceptable(
        accept,
        info.verb == "watch",
        !custom_resource,
        table,
    )
    .map(|m| kubernetes_rs_common::Error::NotAcceptable(m).into_response())
}

/// Route layer for the built-in resources.
pub async fn builtin_resources(req: Request, next: Next) -> Response {
    match refusal(req.method(), req.uri(), req.headers(), false) {
        Some(refused) => refused,
        None => {
            let info =
                crate::audit::request_info(req.method(), req.uri().path(), req.uri().query());
            let table = has_table_convertor(&info.api_group, &info.resource, &info.subresource);
            let mut response = next.run(req).await;
            if !table {
                response
                    .extensions_mut()
                    .insert(kubernetes_rs_middleware::NoTableConvertor);
            }
            response
        }
    }
}
