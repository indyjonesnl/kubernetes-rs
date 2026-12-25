//! `ErrorNegotiated` (#3517): serialize an error `Status` per the request's
//! `Accept` header.
//!
//! Ported from
//! - `staging/src/k8s.io/apiserver/pkg/endpoints/handlers/responsewriters/writers.go`
//!   (`ErrorNegotiated` :381-397, `WriteObjectNegotiated` :323-361,
//!   `WriteRawJSON` :400-409),
//! - `.../handlers/negotiation/negotiate.go` (`NegotiateOutputMediaType`
//!   :51-63, `isPrettyPrint` :102-118; the negotiation itself is
//!   [`crate::accept`]),
//! - `staging/src/k8s.io/apimachinery/pkg/runtime/serializer/codec_factory.go`
//!   (`newSerializersForScheme`: json, yaml, protobuf, in that order; the
//!   JSON serializer has a pretty variant, `NewCodecFactory` sets
//!   `Pretty: true`) and `.../serializer/json/json.go` (`doEncode`).
//!
//! The negotiated serializer is `legacyscheme.Codecs`; the supported media
//! types are therefore `application/json`, `application/yaml`,
//! `application/vnd.kubernetes.protobuf` and, with the alpha
//! `CBORServingAndStorage` gate, `application/cbor`.
//!
//! Not ported: response compression (`negotiateContentEncoding`) only kicks in
//! above a 128KiB body, which a `Status` never reaches.

use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use kubernetes_rs_common::types::Status;

use crate::accept::{negotiate_unrestricted, Wire};

const JSON: &str = "application/json";
const YAML: &str = "application/yaml";
const PROTOBUF: &str = "application/vnd.kubernetes.protobuf";
const CBOR: &str = "application/cbor";

/// `isPrettyPrint` (negotiate.go:102-118).
pub(crate) fn is_pretty_print(headers: &HeaderMap, raw_query: Option<&str>) -> bool {
    if let Some(q) = raw_query.filter(|q| q.contains("pretty")) {
        let pp = url::form_urlencoded::parse(q.as_bytes())
            .find(|(k, _)| k == "pretty")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();
        if !pp.is_empty() {
            // `strconv.ParseBool`.
            return matches!(pp.as_str(), "1" | "t" | "T" | "TRUE" | "true" | "True");
        }
    }
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    ua.starts_with("curl") || ua.starts_with("Wget") || ua.starts_with("Mozilla/5.0")
}

/// `encoding/json` escapes `<`, `>`, `&`, U+2028 and U+2029 in strings.
fn go_html_escape(json: String) -> String {
    json.replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

fn response(status: StatusCode, media_type: &'static str, body: Vec<u8>) -> Response {
    let mut r = (status, body).into_response();
    r.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(media_type));
    r
}

/// `WriteRawJSON` (writers.go:400-409).
pub fn write_raw_json(status: StatusCode, object: &Status) -> Response {
    match serde_json::to_string_pretty(object) {
        Ok(s) => response(status, JSON, go_html_escape(s).into_bytes()),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// `ErrorNegotiated` (writers.go:381-397) with
/// `metav1.Unversioned` as the group version and
/// `negotiation.DefaultEndpointRestrictions`.
pub fn error_negotiated(status: &Status, headers: &HeaderMap, raw_query: Option<&str>) -> Response {
    let code = status.code.unwrap_or(0);
    let status_code = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let retry_after = status
        .details
        .as_ref()
        .and_then(|d| d.retry_after_seconds)
        .filter(|s| *s > 0);

    let mut response = if status_code == StatusCode::NO_CONTENT {
        status_code.into_response()
    } else {
        write_object_negotiated(status, status_code, headers, raw_query)
    };
    if let Some(delay) = retry_after {
        if let Ok(v) = HeaderValue::from_str(&delay.to_string()) {
            response.headers_mut().insert(header::RETRY_AFTER, v);
        }
    }
    response
}

/// `WriteObjectNegotiated` (writers.go:323-361) for an error `Status`.
fn write_object_negotiated(
    status: &Status,
    status_code: StatusCode,
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Response {
    let Ok(object) = serde_json::to_value(status) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(negotiated) = negotiate_unrestricted(accept) else {
        // The original (non-successful) error must not be hidden behind a
        // negotiation problem (writers.go:335-340).
        return write_raw_json(status_code, status);
    };
    let mut audit_response = None;
    if let Ok(v) = serde_json::to_value(status) {
        audit_response = Some(kubernetes_rs_common::audit::AuditResponseObject(v));
    }
    let mut resp = match negotiated.wire {
        Wire::Json => {
            // Only the JSON serializer has a `PrettySerializer`.
            let pretty = negotiated.pretty || is_pretty_print(headers, raw_query);
            if pretty {
                // `json.MarshalIndent(obj, "", "  ")`: no trailing newline.
                write_raw_json(status_code, status)
            } else {
                // `json.NewEncoder(w).Encode(obj)`: trailing newline.
                let mut s = go_html_escape(serde_json::to_string(status).unwrap_or_default());
                s.push('\n');
                response(status_code, JSON, s.into_bytes())
            }
        }
        Wire::Yaml => match serde_yaml::to_string(&object) {
            Ok(s) => response(status_code, YAML, s.into_bytes()),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Wire::Cbor => match crate::cbor::encode_json_to_cbor(&object) {
            Ok(bytes) => response(status_code, CBOR, bytes),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        },
        Wire::Protobuf => {
            let json = serde_json::to_string(status).unwrap_or_default();
            // Native protobuf or nothing: JSON-in-`raw` under a protobuf
            // Content-Type fails client-go with `proto: illegal wireType`
            // (protobuf.go:200-236 `doEncode`). Without a registered schema
            // the Status goes out as JSON with a JSON Content-Type.
            match crate::response::encode_native(json.as_bytes(), &status.api_version, &status.kind)
            {
                Some(bytes) => response(status_code, PROTOBUF, bytes),
                None => {
                    let mut s = go_html_escape(json);
                    s.push('\n');
                    response(status_code, JSON, s.into_bytes())
                }
            }
        }
    };
    if let Some(a) = audit_response {
        resp.extensions_mut().insert(a);
    }
    resp
}

/// `RespondWithError` (errors.go:40-43): `X-Content-Type-Options: nosniff`,
/// then `ErrorNegotiated`.
pub fn respond_with_error(
    status: &Status,
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Response {
    let mut r = error_negotiated(status, headers, raw_query);
    r.headers_mut().insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    r
}

/// The response-layer counterpart of upstream calling `ErrorNegotiated` at
/// every error site (`scope.err` -> `responsewriters.ErrorNegotiated`,
/// `endpoints/handlers/rest.go`; `responsewriters.ErrorNegotiated` itself
/// :381-397). `Error::into_response` has no request, so it tags its JSON body
/// with [`ErrorStatus`]; this middleware re-encodes such a body per the
/// request's `Accept` (json / pretty / yaml / protobuf). Other headers and
/// extensions (audit object, `Allow`, ...) are kept; `Retry-After` is
/// re-derived from `details.retryAfterSeconds` as upstream does.
pub async fn negotiate_error_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let headers = req.headers().clone();
    let query = req.uri().query().map(str::to_owned);
    let mut resp = next.run(req).await;
    let Some(kubernetes_rs_common::error::ErrorStatus(status)) =
        resp.extensions_mut()
            .remove::<kubernetes_rs_common::error::ErrorStatus>()
    else {
        return resp;
    };
    let (old, _) = resp.into_parts();
    let mut new = error_negotiated(&status, &headers, query.as_deref());
    for (name, value) in old.headers.iter() {
        if name == header::CONTENT_TYPE
            || name == header::CONTENT_LENGTH
            || name == header::RETRY_AFTER
        {
            continue;
        }
        new.headers_mut().insert(name.clone(), value.clone());
    }
    new.extensions_mut().extend(old.extensions);
    new
}
