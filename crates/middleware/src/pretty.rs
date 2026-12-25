//! Human-readable JSON for API objects: `NegotiateOutputMediaType` swaps in
//! `info.PrettySerializer` for `;pretty=1`, `?pretty=true` and human user
//! agents (endpoints/handlers/negotiation/negotiate.go:59-61, `isPrettyPrint`
//! :102-120). That serializer is `json.MarshalIndent(obj, "", "  ")`
//! (apimachinery/pkg/runtime/serializer/json/json.go:240-246).
//!
//! Our handlers serialize without seeing the request, so this filter re-indents
//! the finished body. Error bodies are already handled by
//! [`crate::negotiated_error`]; watch streams are never pretty upstream
//! (`NegotiateOutputMediaTypeStream`), and proxied bodies are the backend's.

use axum::body::{Body, HttpBody};
use axum::extract::Request;
use axum::http::header;
use axum::middleware::Next;
use axum::response::Response;

use crate::accept::{negotiate_serving, negotiate_unrestricted, Wire};
use crate::negotiated_error::is_pretty_print;

/// Marks a response a proxy relays from a backend, which upstream never runs
/// through a serializer.
#[derive(Clone, Copy, Debug)]
pub struct ProxiedResponse;

pub async fn pretty_response_middleware(req: Request, next: Next) -> Response {
    let pretty = wants_pretty_json(&req);
    let resp = next.run(req).await;
    if !pretty || !is_complete_json_object(&resp) {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        parts.status = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
        return Response::from_parts(parts, Body::empty());
    };
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(indent(&bytes)))
}

/// `(mediaType.Pretty || isPrettyPrint(req)) && info.PrettySerializer != nil`:
/// a client that negotiated YAML or protobuf gets no pretty JSON, even where
/// we answer it with JSON.
fn wants_pretty_json(req: &Request) -> bool {
    let accept = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let human = || is_pretty_print(req.headers(), req.uri().query());
    // `mediaType` is the clause accepted under the endpoint's restrictions.
    if is_resource_path(req.uri().path()) {
        // Only a resource endpoint has a table convertor, so `as=Table` is
        // accepted here (`AllowsMediaTypeTransform`, rest.go). The answer
        // being made pretty is JSON, so a protobuf clause was not the accepted
        // one: custom resources have no protobuf serializer.
        negotiate_serving(accept, |wire| wire != Wire::Protobuf)
            .is_some_and(|n| n.wire == Wire::Json && (n.pretty || human()))
    } else {
        match negotiate_unrestricted(accept) {
            // Only the JSON serializer has a `PrettySerializer`.
            Some(n) => n.wire == Wire::Json && (n.pretty || human()),
            // Only clauses these restrictions refuse (discovery transforms).
            None => human(),
        }
    }
}

/// `RequestInfo.IsResourceRequest` (requestinfo.go): a path below
/// `/api/{version}` or `/apis/{group}/{version}`.
fn is_resource_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    matches!(parts.as_slice(), ["api", _, _, ..] | ["apis", _, _, _, ..])
}

/// A successful, fully buffered JSON body that one of our serializers wrote.
fn is_complete_json_object(resp: &Response) -> bool {
    resp.status().is_success()
        && resp.extensions().get::<ProxiedResponse>().is_none()
        && !resp.headers().contains_key(header::CONTENT_ENCODING)
        && resp.body().size_hint().exact().is_some_and(|n| n > 0)
        && resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|ct| ct.split(';').next())
            .is_some_and(|ct| ct.trim() == "application/json")
}

/// `json.Indent` with a two-space indent and no trailing newline. Only the
/// whitespace between tokens changes, so member order and number and string
/// spelling survive.
fn indent(json: &[u8]) -> Vec<u8> {
    fn newline(out: &mut Vec<u8>, depth: usize) {
        out.push(b'\n');
        out.resize(out.len() + 2 * depth, b' ');
    }

    let mut out = Vec::with_capacity(json.len() * 2);
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    // An opened `{` or `[` breaks the line only once it has a member, so that
    // empty ones stay `{}` and `[]`.
    let mut opened = false;
    for &b in json {
        if in_string {
            out.push(b);
            match b {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        if b.is_ascii_whitespace() {
            continue;
        }
        if opened {
            opened = false;
            if !matches!(b, b'}' | b']') {
                depth += 1;
                newline(&mut out, depth);
            }
        } else if matches!(b, b'}' | b']') {
            depth = depth.saturating_sub(1);
            newline(&mut out, depth);
        }
        out.push(b);
        match b {
            b'{' | b'[' => opened = true,
            b',' => newline(&mut out, depth),
            b':' => out.push(b' '),
            b'"' => in_string = true,
            _ => {}
        }
    }
    out
}
