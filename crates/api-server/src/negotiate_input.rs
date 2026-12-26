//! `NegotiateInputSerializer` (apiserver
//! `endpoints/handlers/negotiation/negotiate.go:76-98`) for CBOR: without
//! `CBORServingAndStorage` there is no serializer for it, so a create, update,
//! delete or patch that sends it is a 415. Other media types are normalised by
//! `normalize_content_type_middleware`.

use axum::{
    body::HttpBody,
    extract::Request,
    http::header::CONTENT_TYPE,
    middleware::Next,
    response::{IntoResponse, Response},
};
use kubernetes_rs_middleware::cbor;

/// Media types of the built-in resources' serializers
/// (apimachinery `serializer/codec_factory.go`).
const BUILTIN: &str = "application/json, application/yaml, application/vnd.kubernetes.protobuf";
/// `unstructuredNegotiatedSerializer` (apiextensions-apiserver
/// `customresource_handler.go`).
const CUSTOM: &str = "application/json, application/yaml";
/// `supportedTypes` of the patch routes (endpoints/installer.go:895-900); a
/// custom resource has no strategic merge patch (`customresource_handler.go`).
const BUILTIN_PATCH: &str = "application/json-patch+json, application/merge-patch+json, application/strategic-merge-patch+json, application/apply-patch+yaml";
const CUSTOM_PATCH: &str =
    "application/json-patch+json, application/merge-patch+json, application/apply-patch+yaml";

/// The 415 for a resource request whose CBOR body the endpoint cannot decode.
/// Connect subresources pass the body on as it is, and `DELETE` decodes its
/// options only `if len(body) > 0` (handlers/delete.go:95, :272).
pub fn refusal(req: &Request, custom_resource: bool) -> Option<Response> {
    let content_type = req.headers().get(CONTENT_TYPE)?.to_str().ok()?;
    if !cbor::is_cbor_content_type(content_type) || cbor::serving_enabled() {
        return None;
    }
    let info = crate::audit::request_info(req.method(), req.uri().path(), req.uri().query());
    if !info.is_resource_request
        || matches!(
            info.subresource.as_str(),
            "exec" | "attach" | "portforward" | "proxy"
        )
    {
        return None;
    }
    let supported = match info.verb.as_str() {
        "create" | "update" => {
            if custom_resource {
                CUSTOM
            } else {
                BUILTIN
            }
        }
        // `delete_options_middleware` has read a DELETE body whole by now, so
        // its size is exact however it was framed.
        "delete" | "deletecollection" if req.body().size_hint().exact() != Some(0) => {
            if custom_resource {
                CUSTOM
            } else {
                BUILTIN
            }
        }
        "patch" => {
            if custom_resource {
                CUSTOM_PATCH
            } else {
                BUILTIN_PATCH
            }
        }
        _ => return None,
    };
    // negotiation.NewUnsupportedMediaTypeError (negotiation/errors.go:84-90).
    Some(
        kubernetes_rs_common::Error::UnsupportedMediaType(format!(
            "the body of the request was in an unknown format - accepted media types include: {supported}"
        ))
        .into_response(),
    )
}

/// Route layer for the built-in resources.
pub async fn builtin_resources(req: Request, next: Next) -> Response {
    match refusal(&req, false) {
        Some(refused) => refused,
        None => next.run(req).await,
    }
}
