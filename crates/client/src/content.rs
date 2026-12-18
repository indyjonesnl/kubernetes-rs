//! Content negotiation: `rest.Config.AcceptContentTypes` / `ContentType`.
//!
//! Ported from client-go (release-1.35):
//! - `rest/config.go:302-309` the two settings, applied to every request by
//!   `rest/client.go:262-272` `GetClientContentConfig` (an unset `ContentType`
//!   is `application/json`);
//! - `rest/request.go:204-211` `setAcceptHeader`: `Accept` is
//!   `AcceptContentTypes` when set, else `ContentType + ", */*"`;
//! - `rest/request.go:501-540` `Body`: a typed object is encoded with the
//!   `Negotiator.Encoder(ContentType)` and `Content-Type` is set to it;
//! - `rest/request.go:1209-1226` `transformResponse`: the DECODER is chosen from
//!   the RESPONSE `Content-Type` (the configured `ContentType` only when the
//!   response has none), so a server that answers JSON to a protobuf `Accept`
//!   is decoded as JSON;
//! - `rest/request.go:830-850` `newStreamWatcher` and
//!   `rest/watch/decoder.go`: a protobuf watch is a stream of 4-byte big-endian
//!   length-delimited `metav1.WatchEvent` messages
//!   (`protobuf.LengthDelimitedFramer`, `framer.NewLengthDelimitedFrameReader`),
//!   decoded without the `k8s\0` prefix (`RawSerializer`), whose
//!   `object.raw` is a full `k8s\0` envelope.
//!
//! Where client-go has a typed clientset (`scheme.Codecs`, protobuf for every
//! built-in type) this client works on `serde_json::Value`s, i.e. it is the
//! dynamic/unstructured side of client-go. The wire format is the same: a kind
//! the protobuf registry knows is encoded natively; any other body (a custom
//! resource, which client-go only ever sends through the JSON-only dynamic
//! client, `dynamic.ConfigFor`) is sent as JSON with `Content-Type:
//! application/json`. The negotiator knows JSON, YAML and protobuf, as
//! `scheme.Codecs` does; any other configured or received media type is an
//! error (`runtime.NegotiateError`), never silently read or written as JSON.

use anyhow::{anyhow, bail, Context, Result};
use kubernetes_rs_protobuf::envelope::{
    decode_unknown, encode_unknown, Unknown, CONTENT_TYPE_PROTOBUF,
};
use serde_json::Value;

use crate::http::{content_type_internal_error, parse_media_type, INVALID_MEDIA_PARAMETER};

/// `runtime.ContentTypeJSON`.
pub const CONTENT_TYPE_JSON: &str = "application/json";

/// `runtime.ContentTypeYAML`.
pub const CONTENT_TYPE_YAML: &str = "application/yaml";

pub use kubernetes_rs_protobuf::envelope::CONTENT_TYPE_PROTOBUF as PROTOBUF;

/// `ClientContentConfig` (rest/client.go:60-70) without the group version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContentConfig {
    /// `AcceptContentTypes`: the `Accept` header, when non-empty.
    pub accept_content_types: String,
    /// `ContentType`: the wire format of request bodies; empty is JSON.
    pub content_type: String,
}

impl ContentConfig {
    pub fn new(accept_content_types: impl Into<String>, content_type: impl Into<String>) -> Self {
        Self {
            accept_content_types: accept_content_types.into(),
            content_type: content_type.into(),
        }
    }

    /// `GetClientContentConfig` (client.go:265-268): an unset content type is JSON.
    pub fn effective_content_type(&self) -> &str {
        if self.content_type.is_empty() {
            CONTENT_TYPE_JSON
        } else {
            &self.content_type
        }
    }

    /// `setAcceptHeader` (request.go:204-211). Always set: with nothing
    /// configured the effective content type is JSON, so `application/json, */*`.
    pub fn accept_header(&self) -> String {
        if !self.accept_content_types.is_empty() {
            self.accept_content_types.clone()
        } else {
            format!("{}, */*", self.effective_content_type())
        }
    }

    /// Whether request bodies are protobuf-encoded.
    pub fn is_protobuf(&self) -> bool {
        self.effective_content_type() == CONTENT_TYPE_PROTOBUF
    }

    /// `Request.Body(runtime.Object)` (request.go:525-537): the encoded body and
    /// its `Content-Type`, from `Negotiator.Encoder(ContentType)`: JSON, YAML or
    /// protobuf; any other configured type is a `NegotiateError`. The configured
    /// string is matched as it is: `Body` hands it to `Encoder` unparsed, and
    /// `SerializerInfoForMediaType` (apimachinery runtime/codec.go) compares for
    /// equality, so parameters or another case match nothing. Protobuf falls
    /// back to JSON only for a body whose kind the registry cannot encode (see
    /// the module docs).
    pub fn encode_body(&self, body: &Value) -> Result<(Vec<u8>, String)> {
        let content_type = self.effective_content_type();
        match content_type {
            CONTENT_TYPE_JSON => Ok((serde_json::to_vec(body)?, content_type.to_string())),
            CONTENT_TYPE_YAML => Ok((
                serde_yaml::to_string(body)
                    .context("encoding the request body as YAML")?
                    .into_bytes(),
                content_type.to_string(),
            )),
            CONTENT_TYPE_PROTOBUF => match encode_protobuf(body) {
                Some(bytes) => Ok((bytes, content_type.to_string())),
                None => Ok((serde_json::to_vec(body)?, CONTENT_TYPE_JSON.to_string())),
            },
            _ => bail!("no serializers registered for {content_type}"),
        }
    }
}

/// The response's `Content-Type` (`resp.Header.Get`). A value that is not UTF-8
/// stays a value that fails to parse, rather than reading as absent.
pub(crate) fn response_content_type(response: &reqwest::Response) -> Option<String> {
    response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
}

/// The media type of a response, or of the configured content type when the
/// response has none, parsed as `transformResponse` does it
/// (request.go:1211-1219): a `mime.ParseMediaType` error is an internal error.
fn response_media_type(
    response_content_type: Option<&str>,
    configured: &ContentConfig,
) -> Result<String> {
    let ct = match response_content_type {
        Some(ct) if !ct.is_empty() => ct,
        _ => configured.effective_content_type(),
    };
    parse_media_type(ct).map_err(content_type_internal_error)
}

/// The error `Result.Error` carries for a response whose `Content-Type` does not
/// parse, for callers that do not decode the body.
pub(crate) fn check_content_type(
    response_content_type: Option<&str>,
    configured: &ContentConfig,
) -> Result<()> {
    response_media_type(response_content_type, configured).map(drop)
}

/// The stream decoder of a watch response (`newStreamWatcher`,
/// request.go:831-840, and `clientNegotiator.StreamDecoder`,
/// runtime/negotiate.go): `true` for protobuf frames, `false` for JSON.
///
/// A `ParseMediaType` error is only logged there. Go still returns the media
/// type when just a parameter is invalid, and `""` otherwise, which negotiates
/// the first serializer (JSON). Any other media type has no stream serializer
/// (YAML has none either) and is a `NegotiateError`.
pub(crate) fn watch_is_protobuf(response_content_type: Option<&str>) -> Result<bool> {
    let ct = response_content_type.unwrap_or_default();
    let media_type = match parse_media_type(ct) {
        Ok(m) => m,
        Err(INVALID_MEDIA_PARAMETER) => {
            let base = ct.split(';').next().unwrap_or_default();
            base.trim().to_lowercase()
        }
        Err(e) => {
            if !ct.is_empty() {
                tracing::debug!(
                    content_type = ct,
                    error = e,
                    "Unexpected content type from the server"
                );
            }
            String::new()
        }
    };
    match media_type.as_str() {
        "" | CONTENT_TYPE_JSON => Ok(false),
        CONTENT_TYPE_PROTOBUF => Ok(true),
        other => bail!("no stream serializers registered for {other}"),
    }
}

/// The API groups the built-in kinds of the protobuf registry belong to
/// (`k8s.io/api` and the apiextensions / apiregistration / metav1 types). Only
/// these may use the bare-kind schema lookup: a custom resource may be in ANY
/// group (apiextensions validation only demands a DNS subdomain with two
/// labels, so `example.k8s.io` is valid), so inferring "built-in" from the
/// group's shape would encode a CRD kind named like a built-in kind (`Pod`) with
/// the built-in schema and silently drop its fields.
const BUILTIN_GROUPS: &[&str] = &[
    "",
    "admissionregistration.k8s.io",
    "apidiscovery.k8s.io",
    "apiextensions.k8s.io",
    "apiregistration.k8s.io",
    "apps",
    "authentication.k8s.io",
    "authorization.k8s.io",
    "autoscaling",
    "batch",
    "certificates.k8s.io",
    "coordination.k8s.io",
    "discovery.k8s.io",
    "events.k8s.io",
    "extensions",
    "flowcontrol.apiserver.k8s.io",
    "imagepolicy.k8s.io",
    "internal.apiserver.k8s.io",
    "meta.k8s.io",
    "networking.k8s.io",
    "node.k8s.io",
    "policy",
    "rbac.authorization.k8s.io",
    "resource.k8s.io",
    "scheduling.k8s.io",
    "storage.k8s.io",
    "storagemigration.k8s.io",
];

fn is_builtin_group(api_version: &str) -> bool {
    let group = api_version.split_once('/').map_or("", |(g, _)| g);
    BUILTIN_GROUPS.contains(&group)
}

/// `Serializer.Encode`: `k8s\0` + `runtime.Unknown{TypeMeta, Raw: <native proto>}`
/// (protobuf.go:200-236); `None` for a body with no `apiVersion`/`kind` or a
/// kind with no registered schema.
fn encode_protobuf(body: &Value) -> Option<Vec<u8>> {
    let api_version = body.get("apiVersion")?.as_str()?;
    let kind = body.get("kind")?.as_str()?;
    if api_version.is_empty() || kind.is_empty() {
        return None;
    }
    let registry = &*kubernetes_rs_protobuf::PROTO_REGISTRY;
    let qualified = format!("{api_version}.{kind}");
    let raw = registry.encode_message(&qualified, body).or_else(|| {
        is_builtin_group(api_version)
            .then(|| registry.encode_message(kind, body))
            .flatten()
    })?;
    Some(encode_unknown(&Unknown {
        api_version: api_version.as_bytes().to_vec(),
        kind: kind.as_bytes().to_vec(),
        raw: Some(raw),
        ..Default::default()
    }))
}

/// Decode a unary response body to JSON bytes by the RESPONSE `Content-Type`
/// (`transformResponse`, request.go:1209-1226): an empty one falls back to the
/// configured content type. A protobuf body is decoded with the registry
/// (`Serializer.Decode`), YAML is converted, JSON is passed through; any other
/// media type has no decoder (`Result.Into`: "serializer for <type> doesn't exist").
pub fn decode_to_json(
    response_content_type: Option<&str>,
    configured: &ContentConfig,
    body: &[u8],
) -> Result<Vec<u8>> {
    let media_type = response_media_type(response_content_type, configured)?;
    match media_type.as_str() {
        CONTENT_TYPE_JSON => Ok(body.to_vec()),
        CONTENT_TYPE_YAML => {
            let value: Value =
                serde_yaml::from_slice(body).context("decoding the YAML response")?;
            Ok(serde_json::to_vec(&value)?)
        }
        CONTENT_TYPE_PROTOBUF => decode_protobuf_object(body),
        _ => {
            let ct = response_content_type
                .filter(|ct| !ct.is_empty())
                .unwrap_or_else(|| configured.effective_content_type());
            bail!("serializer for {ct} doesn't exist")
        }
    }
}

/// One `k8s\0` envelope to JSON. This repo's api-server wraps JSON in the
/// envelope (`contentType: application/json`) for kinds it has no native
/// encoder for (`middleware::response::wrap_json_in_protobuf_envelope`); that
/// is accepted too, as the envelope itself says what `raw` is.
pub fn decode_protobuf_object(body: &[u8]) -> Result<Vec<u8>> {
    if let Ok(unknown) = decode_unknown(body) {
        if unknown.content_type == CONTENT_TYPE_JSON.as_bytes() {
            return unknown
                .raw
                .ok_or_else(|| anyhow!("protobuf envelope carries no raw object"));
        }
    }
    kubernetes_rs_protobuf::PROTO_REGISTRY
        .try_decode_k8s_resource(body)
        .map_err(|e| anyhow!("{}", e.message()))
}

/// `restclientwatch.Decoder.Decode` for one protobuf watch frame
/// (`RawSerializer` into `metav1.WatchEvent`): `(type, object as JSON)`.
pub fn decode_watch_frame(frame: &[u8]) -> Result<(String, Value)> {
    let (mut event_type, mut raw) = (None, None);
    let mut rest = frame;
    while !rest.is_empty() {
        let (tag, n) = read_varint(rest)?;
        rest = &rest[n..];
        let (field, wire) = (tag >> 3, tag & 7);
        match wire {
            2 => {
                let (len, n) = read_varint(rest)?;
                rest = &rest[n..];
                let len = usize::try_from(len).map_err(|_| anyhow!("bad length"))?;
                if rest.len() < len {
                    bail!("unexpected EOF in watch event");
                }
                let (data, tail) = rest.split_at(len);
                rest = tail;
                match field {
                    1 => event_type = Some(String::from_utf8_lossy(data).into_owned()),
                    // `RawExtension`: `raw` is field 1.
                    2 => raw = Some(raw_extension(data)?),
                    _ => {}
                }
            }
            0 => rest = &rest[read_varint(rest)?.1..],
            1 => rest = rest.get(8..).context("unexpected EOF")?,
            5 => rest = rest.get(4..).context("unexpected EOF")?,
            _ => bail!("unsupported wire type {wire} in watch event"),
        }
    }
    let event_type = event_type.unwrap_or_default();
    match event_type.as_str() {
        "ADDED" | "MODIFIED" | "DELETED" | "ERROR" | "BOOKMARK" => {}
        _ => bail!("got invalid watch event type: {event_type}"),
    }
    let raw = raw.unwrap_or_default();
    let json =
        decode_protobuf_object(&raw).map_err(|e| anyhow!("unable to decode watch event: {e}"))?;
    Ok((event_type, serde_json::from_slice(&json)?))
}

fn raw_extension(mut data: &[u8]) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    while !data.is_empty() {
        let (tag, n) = read_varint(data)?;
        data = &data[n..];
        if tag & 7 != 2 {
            bail!("unexpected wire type in RawExtension");
        }
        let (len, n) = read_varint(data)?;
        data = &data[n..];
        let len = usize::try_from(len).map_err(|_| anyhow!("bad length"))?;
        if data.len() < len {
            bail!("unexpected EOF in RawExtension");
        }
        if tag >> 3 == 1 {
            raw = data[..len].to_vec();
        }
        data = &data[len..];
    }
    Ok(raw)
}

fn read_varint(data: &[u8]) -> Result<(u64, usize)> {
    let mut v = 0u64;
    for (i, b) in data.iter().take(10).enumerate() {
        v |= u64::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            return Ok((v, i + 1));
        }
    }
    bail!("unexpected EOF reading varint")
}

/// Split the next length-delimited frame (4-byte big-endian length) off `buf`
/// (`framer.lengthDelimitedFrameReader`); `None` until a whole frame is there.
pub fn next_frame(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() < 4 + len {
        return None;
    }
    let frame = buf[4..4 + len].to_vec();
    buf.drain(..4 + len);
    Some(frame)
}
