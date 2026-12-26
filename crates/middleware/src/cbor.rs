//! CBOR codec for the Kubernetes `application/cbor` content type.
//!
//! Mirrors upstream Kubernetes' CBOR serializer in
//! `staging/src/k8s.io/apimachinery/pkg/runtime/serializer/cbor/`. The wire
//! format is plain CBOR (RFC 8949) — there is no envelope analogous to the
//! `k8s\0` prefix used by `application/vnd.kubernetes.protobuf`.
//!
//! Upstream supports two CBOR media types:
//!
//! - `application/cbor` — full object encoding for create/update/get/list.
//! - `application/apply-patch+cbor` — CBOR-encoded server-side apply patch;
//!   the constant is exported as
//!   [`kubernetes_rs_validation::metav1::APPLY_CBOR_PATCH_TYPE`].
//!
//! Our strategy is "decode CBOR → JSON value, re-encode as JSON" on the
//! request side, and "encode JSON value → CBOR" on the response side. This
//! keeps the handlers JSON-only (Axum's `Json` extractor and `axum::Json`
//! responder remain the canonical interface) while still honoring the wire
//! contract a CBOR-speaking client expects. The round-trip is lossless for
//! every Kubernetes resource because Kubernetes models its types as JSON
//! values to begin with — there is no CBOR-only datum (e.g. raw bytes
//! outside of base64 strings) that loses fidelity here.

use base64::Engine;
use ciborium::value::Value as CborValue;
use serde_json::Value as JsonValue;

/// MIME type for the standard CBOR codec.
///
/// Upstream constant: `runtime.ContentTypeCBOR` in
/// `staging/src/k8s.io/apimachinery/pkg/runtime/types.go`.
pub const CBOR_CONTENT_TYPE: &str = "application/cbor";

/// The media type of a CBOR watch stream (`runtime.ContentTypeCBORSequence`).
pub const CBOR_SEQUENCE_CONTENT_TYPE: &str = "application/cbor-seq";

/// MIME type for CBOR-encoded server-side apply patches.
///
/// Mirrors `APPLY_CBOR_PATCH_TYPE` exported from
/// `kubernetes_rs_validation::metav1`. Kept here as a sibling
/// constant so the codec module can be used standalone in tests.
pub const APPLY_PATCH_CBOR_CONTENT_TYPE: &str = "application/apply-patch+cbor";

/// Errors produced by the CBOR codec helpers.
///
/// Variants are kept narrow on purpose: the middleware classifies any error
/// from this module as `HTTP 400 Bad Request` for request bodies and as
/// `HTTP 500 Internal Server Error` for response encoding (the JSON value
/// came from a handler, so a serialization failure is a server bug).
#[derive(Debug, thiserror::Error)]
pub enum CborError {
    /// The byte slice was not a syntactically valid CBOR item.
    #[error("malformed CBOR: {0}")]
    Decode(String),
    /// The decoded CBOR value cannot be expressed as a JSON value
    /// (e.g. it contains a non-string map key, a CBOR tag, or a value
    /// that is structurally unrepresentable). Upstream's CBOR serializer
    /// reports the same class of failure as a "transcode" error.
    #[error("cannot transcode CBOR to JSON: {0}")]
    Transcode(String),
    /// Encoding a JSON value into CBOR failed. In practice this only
    /// happens if the JSON value contains a non-finite float, which JSON
    /// itself disallows — the variant exists so callers can distinguish
    /// "encoder bug" from "decoder bug" in error logs.
    #[error("failed to encode CBOR: {0}")]
    Encode(String),
}

/// Decode a CBOR-encoded request body into a `serde_json::Value`.
///
/// A port of upstream's decode mode (`serializer/cbor/internal/modes/decode.go`,
/// `DecOptions`) and of the fxamacker rules it selects (`valid.go`,
/// `decode.go`).
pub fn decode_cbor_to_json(bytes: &[u8]) -> Result<JsonValue, CborError> {
    let mut decoder = Decoder {
        data: bytes,
        pos: 0,
    };
    let item = decoder.item(0, None)?;
    // `Unmarshal` takes exactly one data item (`ExtraneousDataError`).
    if decoder.pos != bytes.len() {
        return Err(malformed(format!(
            "{} bytes of extraneous data starting at index {}",
            bytes.len() - decoder.pos,
            decoder.pos
        )));
    }
    let fields = byte_fields(&item.type_meta("apiVersion"), &item.type_meta("kind"));
    Ok(item.into_json(&fields))
}

/// Convenience wrapper: decode CBOR and immediately re-emit as canonical
/// JSON bytes. The middleware hands the resulting bytes to the same
/// handler pipeline used for `application/json` requests.
pub fn decode_cbor_to_json_bytes(bytes: &[u8]) -> Result<Vec<u8>, CborError> {
    let value = decode_cbor_to_json(bytes)?;
    serde_json::to_vec(&value).map_err(|e| CborError::Transcode(format!("{}", e)))
}

/// The head of tag 55799, "self-described CBOR" (RFC 8949 section 3.4.6).
/// Upstream's serializer encloses everything it writes in it
/// (`cbor.go`, `selfDescribedCBOR`), and recognizes CBOR by it.
pub const SELF_DESCRIBED_CBOR: [u8; 3] = [0xd9, 0xd9, 0xf7];

/// Encode a `serde_json::Value` as upstream's CBOR serializer encodes the
/// object it is the JSON form of (`serializer.encode`, `cbor.go`, with
/// `EncOptions` in `internal/modes/encode.go`): self-described, strings and
/// map keys as byte strings, keys in bytewise order, numbers in their shortest
/// form, and a Go `[]byte` field raw under tag 22.
pub fn encode_json_to_cbor(value: &JsonValue) -> Result<Vec<u8>, CborError> {
    write_self_described(&object_to_cbor(value))
}

/// One item of an `application/cbor-seq` watch stream: a `metav1.WatchEvent`
/// whose `object` is itself a self-described encoding, passed through as
/// `RawExtension.MarshalCBOR` does (`watchEncoder.doEncode`,
/// apiserver `endpoints/handlers/response.go`). RFC 8742 items are
/// self-delimiting, so there is no frame around it (`cbor/framer.go`).
pub fn encode_watch_event(event_type: &str, object: &JsonValue) -> Result<Vec<u8>, CborError> {
    let bytes = |s: &str| CborValue::Bytes(s.as_bytes().to_vec());
    write_self_described(&CborValue::Map(vec![
        (bytes("type"), bytes(event_type)),
        (
            bytes("object"),
            CborValue::Tag(55799, Box::new(object_to_cbor(object))),
        ),
    ]))
}

/// The length of the first whole data item of an `application/cbor-seq`
/// stream, `None` while it is incomplete (`frameReader.Read`, `cbor/framer.go`).
pub fn first_item_len(bytes: &[u8]) -> Option<usize> {
    let mut rest = bytes;
    ciborium::de::from_reader::<CborValue, _>(&mut rest).ok()?;
    Some(bytes.len() - rest.len())
}

fn write_self_described(value: &CborValue) -> Result<Vec<u8>, CborError> {
    let mut buf = SELF_DESCRIBED_CBOR.to_vec();
    ciborium::ser::into_writer(value, &mut buf).map_err(|e| CborError::Encode(format!("{}", e)))?;
    Ok(buf)
}

fn object_to_cbor(value: &JsonValue) -> CborValue {
    let type_meta = |key: &str| value[key].as_str().unwrap_or_default();
    json_to_cbor(
        value,
        &byte_fields(type_meta("apiVersion"), type_meta("kind")),
    )
}

/// A path to a `[]byte` field; `*` is every array element or map value.
type FieldPath = Vec<&'static str>;

/// The fields of the served API types whose Go type is `[]byte` (the
/// `types.go` of `k8s.io/api`, `apiextensions-apiserver` and
/// `kube-aggregator`). JSON holds them as base64 text; CBOR tells them apart.
/// Every other group, custom resources included, is unstructured upstream and
/// has none. The `[]byte` inside `RawExtension` and `FieldsV1` is not listed:
/// those marshal as the object they hold.
fn byte_fields(api_version: &str, kind: &str) -> Vec<FieldPath> {
    let group = api_version.rsplit_once('/').map_or("", |(group, _)| group);
    let (item_kind, is_list) = match kind.strip_suffix("List") {
        Some(item_kind) => (item_kind, true),
        None => (kind, false),
    };
    let paths: &[&[&'static str]] = match (group, item_kind) {
        ("", "Secret") => &[&["data", "*"]],
        ("", "ConfigMap") => &[&["binaryData", "*"]],
        ("", "RangeAllocation") => &[&["data"]],
        (
            "admissionregistration.k8s.io",
            "ValidatingWebhookConfiguration" | "MutatingWebhookConfiguration",
        ) => &[&["webhooks", "*", "clientConfig", "caBundle"]],
        ("apiextensions.k8s.io", "CustomResourceDefinition") => {
            &[&["spec", "conversion", "webhook", "clientConfig", "caBundle"]]
        }
        ("apiregistration.k8s.io", "APIService") => &[&["spec", "caBundle"]],
        ("certificates.k8s.io", "CertificateSigningRequest") => {
            &[&["spec", "request"], &["status", "certificate"]]
        }
        ("certificates.k8s.io", "PodCertificateRequest") => {
            &[&["spec", "pkixPublicKey"], &["spec", "proofOfPossession"]]
        }
        _ => &[],
    };
    paths
        .iter()
        .map(|path| {
            let items: &[&str] = if is_list { &["items", "*"] } else { &[] };
            items.iter().chain(path.iter()).copied().collect()
        })
        .collect()
}

/// The paths that continue below `key`.
fn below(fields: &[FieldPath], key: &str) -> Vec<FieldPath> {
    fields
        .iter()
        .filter(|path| path.first().is_some_and(|s| *s == "*" || *s == key))
        .map(|path| path[1..].to_vec())
        .collect()
}

/// Convert a JSON value into a CBOR value; `fields` are the `[]byte` paths
/// below it. An integer above `int64` is a float, as the JSON decoder behind
/// an unstructured object makes it.
fn json_to_cbor(value: &JsonValue, fields: &[FieldPath]) -> CborValue {
    let is_bytes = fields.iter().any(Vec::is_empty);
    match value {
        JsonValue::Null => CborValue::Null,
        JsonValue::Bool(b) => CborValue::Bool(*b),
        JsonValue::Number(n) => match n.as_i64() {
            Some(i) => CborValue::Integer(i.into()),
            None => n.as_f64().map_or(CborValue::Null, CborValue::Float),
        },
        JsonValue::String(s) => match is_bytes
            .then(|| base64::engine::general_purpose::STANDARD.decode(s).ok())
            .flatten()
        {
            // `ByteSliceLaterFormat: cbor.ByteSliceLaterFormatBase64`.
            Some(raw) => CborValue::Tag(22, Box::new(CborValue::Bytes(raw))),
            None => CborValue::Bytes(s.clone().into_bytes()),
        },
        JsonValue::Array(items) => {
            let fields = below(fields, "*");
            CborValue::Array(items.iter().map(|v| json_to_cbor(v, &fields)).collect())
        }
        JsonValue::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            // `Sort: cbor.SortBytewiseLexical` over the encoded keys, whose
            // head orders them by length first.
            entries.sort_by_key(|(k, _)| (k.len(), k.as_bytes()));
            CborValue::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            CborValue::Bytes(k.clone().into_bytes()),
                            json_to_cbor(v, &below(fields, k)),
                        )
                    })
                    .collect(),
            )
        }
    }
}

/// `MaxNestedLevels`, `MaxArrayElements` and `MaxMapPairs` of `DecOptions`.
const MAX_NESTED_LEVELS: usize = 64;
const MAX_ELEMENTS: u64 = 1024;

fn malformed(message: impl Into<String>) -> CborError {
    CborError::Decode(message.into())
}

/// A decoded item, before the destination's type says what a byte string is.
enum Item {
    Value(JsonValue),
    /// A byte string and the "expected later encoding" tag enclosing it.
    Bytes(Vec<u8>, Option<u64>),
    Array(Vec<Item>),
    Map(Vec<(String, Item)>),
}

impl Item {
    fn type_meta(&self, key: &str) -> String {
        let Item::Map(entries) = self else {
            return String::new();
        };
        match entries.iter().find(|(k, _)| k == key) {
            Some((_, Item::Bytes(b, _))) => String::from_utf8_lossy(b).into_owned(),
            Some((_, Item::Value(JsonValue::String(s)))) => s.clone(),
            _ => String::new(),
        }
    }

    fn into_json(self, fields: &[FieldPath]) -> JsonValue {
        match self {
            Item::Value(value) => value,
            // A tagged byte string read into a `[]byte` is its bytes, which
            // JSON holds as base64 whatever the tag asked for.
            Item::Bytes(b, Some(_)) if fields.iter().any(Vec::is_empty) => {
                JsonValue::String(base64::engine::general_purpose::STANDARD.encode(b))
            }
            Item::Bytes(b, later) => JsonValue::String(text_of(&b, later)),
            Item::Array(items) => {
                let fields = below(fields, "*");
                items.into_iter().map(|i| i.into_json(&fields)).collect()
            }
            Item::Map(entries) => JsonValue::Object(
                entries
                    .into_iter()
                    .map(|(k, v)| {
                        let fields = below(fields, &k);
                        (k, v.into_json(&fields))
                    })
                    .collect(),
            ),
        }
    }
}

/// A byte string read as a string (`ByteStringToString:
/// ByteStringToStringAllowedWithExpectedLaterEncoding`): it is how upstream
/// encodes every Go string; tags 21-23 ask for a text encoding (RFC 8949
/// section 3.4.5.2).
fn text_of(b: &[u8], later: Option<u64>) -> String {
    match later {
        Some(21) => base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b),
        Some(22) => base64::engine::general_purpose::STANDARD.encode(b),
        Some(23) => b.iter().map(|byte| format!("{byte:02x}")).collect(),
        _ => String::from_utf8_lossy(b).into_owned(),
    }
}

/// One data item head: major type, additional information and argument
/// (`None` for an indefinite length).
struct Head {
    major: u8,
    info: u8,
    argument: Option<u64>,
}

struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    fn take(&mut self, n: u64) -> Result<&'a [u8], CborError> {
        let rest = &self.data[self.pos..];
        let n = usize::try_from(n)
            .ok()
            .filter(|n| *n <= rest.len())
            .ok_or_else(|| malformed("unexpected EOF"))?;
        self.pos += n;
        Ok(&rest[..n])
    }

    fn head(&mut self) -> Result<Head, CborError> {
        let initial = self.take(1)?[0];
        let (major, info) = (initial >> 5, initial & 0x1f);
        let argument = match info {
            0..=23 => Some(u64::from(info)),
            24..=27 => Some(
                self.take(1 << (info - 24))?
                    .iter()
                    .fold(0, |n, b| (n << 8) | u64::from(*b)),
            ),
            31 if matches!(major, 2..=5) => None,
            31 if major == 7 => return Err(malformed("unexpected \"break\" code")),
            _ => return Err(malformed(format!("invalid additional information {info}"))),
        };
        Ok(Head {
            major,
            info,
            argument,
        })
    }

    /// Consumes a "break" stop code if one is next.
    fn at_break(&mut self) -> bool {
        let found = self.data.get(self.pos) == Some(&0xff);
        self.pos += usize::from(found);
        found
    }

    /// Whether there is another element of a container of `length`.
    fn more(&mut self, length: Option<u64>, seen: u64) -> Result<bool, CborError> {
        let more = match length {
            Some(length) => seen < length,
            None => !self.at_break(),
        };
        if more && seen >= MAX_ELEMENTS {
            return Err(malformed(format!(
                "exceeded max number of elements {MAX_ELEMENTS}"
            )));
        }
        Ok(more)
    }

    fn string(&mut self, head: &Head) -> Result<Vec<u8>, CborError> {
        let text = head.major == 3;
        let chunk = |decoder: &mut Self, length| {
            let chunk = decoder.take(length)?;
            // `UTF8: cbor.UTF8RejectInvalid`.
            if text && std::str::from_utf8(chunk).is_err() {
                return Err(malformed("invalid UTF-8 string"));
            }
            Ok(chunk)
        };
        if let Some(length) = head.argument {
            return Ok(chunk(self, length)?.to_vec());
        }
        let mut out = Vec::new();
        while !self.at_break() {
            let next = self.head()?;
            match next.argument {
                Some(length) if next.major == head.major => {
                    out.extend_from_slice(chunk(self, length)?)
                }
                _ => return Err(malformed("wrong element type for indefinite-length string")),
            }
        }
        Ok(out)
    }

    fn item(&mut self, mut depth: usize, mut later: Option<u64>) -> Result<Item, CborError> {
        let mut head = self.head()?;
        let mut tag = None;
        while head.major == 6 {
            let number = head.argument.unwrap_or_default();
            // `BignumTag: cbor.BignumTagForbidden`.
            if matches!(number, 2 | 3) {
                return Err(malformed(
                    "data item of cbor type tag is not accepted: bignum",
                ));
            }
            // A chain of tags nests; its first one costs nothing (`valid.go`).
            if tag.is_some() {
                depth += 1;
                if depth > MAX_NESTED_LEVELS {
                    return Err(malformed("exceeded max nested level 64"));
                }
            }
            let content = *self
                .data
                .get(self.pos)
                .ok_or_else(|| malformed("unexpected EOF"))?;
            // `validBuiltinTag` (`common.go`).
            let allowed = match number {
                0 => content >> 5 == 3,
                1 => content >> 5 <= 1 || (0xf9..=0xfb).contains(&content),
                _ => true,
            };
            if !allowed {
                return Err(malformed(format!(
                    "inadmissible content type for tag number {number}"
                )));
            }
            if matches!(number, 21..=23) {
                later = Some(number);
            }
            tag = Some(number);
            head = self.head()?;
        }
        let item = match head.major {
            // `IntDec: cbor.IntDecConvertSignedOrFail`.
            0 | 1 => {
                let n = head
                    .argument
                    .and_then(|n| i64::try_from(n).ok())
                    .ok_or_else(|| malformed("integer overflows Go's int64"))?;
                Item::Value(if head.major == 0 { n } else { -1 - n }.into())
            }
            2 => Item::Bytes(self.string(&head)?, later),
            3 => Item::Value(String::from_utf8_lossy(&self.string(&head)?).into()),
            4 | 5 => {
                depth += 1;
                if depth > MAX_NESTED_LEVELS {
                    return Err(malformed("exceeded max nested level 64"));
                }
                if head.major == 4 {
                    let mut items = Vec::new();
                    while self.more(head.argument, items.len() as u64)? {
                        items.push(self.item(depth, later)?);
                    }
                    Item::Array(items)
                } else {
                    Item::Map(self.entries(head.argument, depth, later)?)
                }
            }
            _ => Item::Value(simple(&head)?),
        };
        // `TimeTag: cbor.DecTagOptional`, `TimeTagToAny: TimeTagToRFC3339Nano`.
        match (tag, item) {
            (Some(number @ (0 | 1)), item) => time_of(number, item).map(Item::Value),
            (_, item) => Ok(item),
        }
    }

    fn entries(
        &mut self,
        length: Option<u64>,
        depth: usize,
        later: Option<u64>,
    ) -> Result<Vec<(String, Item)>, CborError> {
        let mut entries = Vec::new();
        let mut seen = std::collections::HashSet::new();
        while self.more(length, entries.len() as u64)? {
            let key = match self.item(depth, later)? {
                Item::Bytes(b, later) => text_of(&b, later),
                Item::Value(JsonValue::String(s)) => s,
                // A null leaves the Go string empty.
                Item::Value(JsonValue::Null) => String::new(),
                _ => {
                    return Err(CborError::Transcode(
                        "JSON object keys must be strings".to_string(),
                    ))
                }
            };
            // `DupMapKey: cbor.DupMapKeyEnforcedAPF`.
            if !seen.insert(key.clone()) {
                return Err(malformed(format!("found duplicate map key {key:?}")));
            }
            entries.push((key, self.item(depth, later)?));
        }
        Ok(entries)
    }
}

/// Major type 7: only `false`, `true`, `null` (`SimpleValues`) and finite
/// floats (`NaN`, `Inf`) are accepted.
fn simple(head: &Head) -> Result<JsonValue, CborError> {
    let argument = head.argument.unwrap_or_default();
    let float = match head.info {
        20 | 21 => return Ok(JsonValue::Bool(head.info == 21)),
        22 => return Ok(JsonValue::Null),
        25 => half_to_f64(argument as u16),
        26 => f64::from(f32::from_bits(argument as u32)),
        27 => f64::from_bits(argument),
        _ => {
            return Err(malformed(format!(
                "simple value {argument} is not recognized"
            )))
        }
    };
    serde_json::Number::from_f64(float)
        .map(JsonValue::Number)
        .ok_or_else(|| malformed("floating-point NaN or infinity is not accepted"))
}

/// IEEE 754 binary16.
fn half_to_f64(half: u16) -> f64 {
    let exponent = i32::from((half >> 10) & 0x1f);
    let mantissa = f64::from(half & 0x3ff);
    let magnitude = match exponent {
        0 => mantissa * 2f64.powi(-24),
        31 if mantissa == 0.0 => f64::INFINITY,
        31 => f64::NAN,
        _ => (mantissa + 1024.0) * 2f64.powi(exponent - 25),
    };
    if half & 0x8000 == 0 {
        magnitude
    } else {
        -magnitude
    }
}

/// `parseToTime`, then `time.Time.MarshalText`: RFC 3339 with the fraction's
/// trailing zeros dropped. An epoch time is in UTC.
fn time_of(tag: u64, item: Item) -> Result<JsonValue, CborError> {
    use chrono::{DateTime, Datelike, FixedOffset, SecondsFormat, Timelike};
    let invalid = || malformed("cannot decode a time from the tag content");
    let time: DateTime<FixedOffset> = match item {
        Item::Value(JsonValue::String(s)) if tag == 0 => {
            DateTime::parse_from_rfc3339(&s).map_err(|_| invalid())?
        }
        Item::Value(JsonValue::Number(n)) if tag == 1 => {
            let (seconds, nanos) = match n.as_i64() {
                Some(seconds) => (seconds, 0),
                None => {
                    let float = n.as_f64().ok_or_else(invalid)?;
                    (float.trunc() as i64, (float.fract() * 1e9) as i64)
                }
            };
            DateTime::from_timestamp(seconds, 0)
                .and_then(|t| t.checked_add_signed(chrono::Duration::nanoseconds(nanos)))
                .ok_or_else(invalid)?
                .fixed_offset()
        }
        _ => return Err(invalid()),
    };
    if !(0..=9999).contains(&time.year()) {
        return Err(invalid());
    }
    let mut text = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    if time.nanosecond() != 0 {
        let fraction = format!("{:09}", time.nanosecond());
        text.push('.');
        text.push_str(fraction.trim_end_matches('0'));
    }
    let zoned = time.to_rfc3339_opts(SecondsFormat::Secs, true);
    // The offset is what follows the 19 characters of date and time.
    text.push_str(&zoned[19..]);
    Ok(JsonValue::String(text))
}

/// Whether the CBOR serializer is in `SupportedMediaTypes()`
/// (`CBORServingAndStorage`, apiserver/pkg/server/config.go).
pub fn serving_enabled() -> bool {
    kubernetes_rs_common::feature_gates::gate_enabled("CBORServingAndStorage").unwrap_or(false)
}

/// Return `true` if `content_type` denotes any CBOR media type the
/// apiserver understands. Used by middleware to gate the CBOR codec.
pub fn is_cbor_content_type(content_type: &str) -> bool {
    let base = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    base == CBOR_CONTENT_TYPE || base == APPLY_PATCH_CBOR_CONTENT_TYPE
}
