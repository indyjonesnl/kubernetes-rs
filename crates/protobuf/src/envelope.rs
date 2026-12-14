//! The Kubernetes protobuf wire envelope: `k8s\0` + `runtime.Unknown`.
//!
//! Ports, from `staging/src/k8s.io/apimachinery/pkg/runtime` (release-1.35):
//! - `serializer/protobuf/protobuf.go`: `Serializer.Decode` prefix checks
//!   (:115-126) and the `*runtime.Unknown` branch (:133-140), `doEncode`'s
//!   `*runtime.Unknown` case (:206-214);
//! - `generated.pb.go`: `Unknown.Unmarshal` / `TypeMeta.Unmarshal` (:452, :338),
//!   `Unknown.MarshalToSizedBuffer` / `TypeMeta.MarshalToSizedBuffer`
//!   (:115, :82).
//!
//! The unmarshal loop is the crate's shared generated-`Unmarshal` walker
//! ([`walk_known_fields`]: wire-type checks for known fields, field number
//! zero, end-group, `skipGenerated` for unknown fields), not a second parser.
//!
//! Go strings are byte strings (`string(dAtA[i:j])` does no UTF-8 check), so the
//! string fields of [`Unknown`] are `Vec<u8>`; use the `*_lossy` accessors for
//! display.

use super::{walk_known_fields, DecodeError, Wire, WIRE_LENGTH_DELIMITED};

/// `application/vnd.kubernetes.protobuf` (`runtime.ContentTypeProtobuf`).
pub const CONTENT_TYPE_PROTOBUF: &str = "application/vnd.kubernetes.protobuf";

/// `protoEncodingPrefix` (protobuf.go:43): the magic number `k8s\0`.
pub const PROTO_ENCODING_PREFIX: [u8; 4] = [0x6b, 0x38, 0x73, 0x00];

/// `runtime.Unknown` (`TypeMeta` flattened).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unknown {
    pub api_version: Vec<u8>,
    pub kind: Vec<u8>,
    /// `Raw`: `None` is Go's nil slice (field omitted when encoding),
    /// `Some(vec![])` the empty non-nil slice (encoded as a zero-length
    /// field); decoding a present empty field yields `Some(vec![])`
    /// (`if m.Raw == nil { m.Raw = []byte{} }`).
    pub raw: Option<Vec<u8>>,
    pub content_encoding: Vec<u8>,
    pub content_type: Vec<u8>,
}

impl Unknown {
    pub fn api_version_lossy(&self) -> String {
        String::from_utf8_lossy(&self.api_version).into_owned()
    }
    pub fn kind_lossy(&self) -> String {
        String::from_utf8_lossy(&self.kind).into_owned()
    }
    pub fn content_type_lossy(&self) -> String {
        String::from_utf8_lossy(&self.content_type).into_owned()
    }
}

/// `Serializer.Decode(data, nil, &runtime.Unknown{})`: the prefix checks, then
/// `Unknown.Unmarshal`. As in upstream, `ContentType` is set to
/// `application/vnd.kubernetes.protobuf` when `Raw` itself carries the prefix
/// (`RecognizesData`, protobuf.go:134-136).
pub fn decode_unknown(original: &[u8]) -> Result<Unknown, DecodeError> {
    let prefix_len = PROTO_ENCODING_PREFIX.len();
    if original.is_empty() {
        return Err(DecodeError("empty data".to_string()));
    }
    if original.len() < prefix_len || original[..prefix_len] != PROTO_ENCODING_PREFIX {
        // Go formats the `[]byte` with `%v`: `[107 56 115 0]`.
        return Err(DecodeError(format!(
            "provided data does not appear to be a protobuf message, expected prefix [{} {} {} {}]",
            PROTO_ENCODING_PREFIX[0],
            PROTO_ENCODING_PREFIX[1],
            PROTO_ENCODING_PREFIX[2],
            PROTO_ENCODING_PREFIX[3]
        )));
    }
    if original.len() == prefix_len {
        return Err(DecodeError("empty body".to_string()));
    }
    let mut unk = unmarshal_unknown(&original[prefix_len..])?;
    if unk
        .raw
        .as_deref()
        .is_some_and(|r| r.starts_with(&PROTO_ENCODING_PREFIX))
    {
        unk.content_type = CONTENT_TYPE_PROTOBUF.as_bytes().to_vec();
    }
    Ok(unk)
}

/// `Unknown.Unmarshal` (generated.pb.go:452).
fn unmarshal_unknown(data: &[u8]) -> Result<Unknown, DecodeError> {
    let mut unk = Unknown::default();
    // The first error of a nested `TypeMeta.Unmarshal` is returned
    // immediately upstream; later fields are not looked at.
    let mut nested: Option<DecodeError> = None;
    let walked = walk_known_fields(
        "Unknown",
        data,
        &[
            (1, WIRE_LENGTH_DELIMITED, "TypeMeta"),
            (2, WIRE_LENGTH_DELIMITED, "Raw"),
            (3, WIRE_LENGTH_DELIMITED, "ContentEncoding"),
            (4, WIRE_LENGTH_DELIMITED, "ContentType"),
        ],
        |field, v| {
            let Wire::Bytes(b) = v else { return };
            if nested.is_some() {
                return;
            }
            match field {
                // Repeated occurrences merge into the same `TypeMeta`.
                1 => {
                    if let Err(e) = unmarshal_type_meta(b, &mut unk) {
                        nested = Some(e);
                    }
                }
                2 => unk.raw = Some(b.to_vec()),
                3 => unk.content_encoding = b.to_vec(),
                4 => unk.content_type = b.to_vec(),
                _ => {}
            }
        },
    );
    match nested {
        Some(e) => Err(e),
        None => walked.map(|()| unk),
    }
}

/// `TypeMeta.Unmarshal` (generated.pb.go:338).
fn unmarshal_type_meta(data: &[u8], unk: &mut Unknown) -> Result<(), DecodeError> {
    walk_known_fields(
        "TypeMeta",
        data,
        &[
            (1, WIRE_LENGTH_DELIMITED, "APIVersion"),
            (2, WIRE_LENGTH_DELIMITED, "Kind"),
        ],
        |field, v| {
            let Wire::Bytes(b) = v else { return };
            match field {
                1 => unk.api_version = b.to_vec(),
                2 => unk.kind = b.to_vec(),
                _ => {}
            }
        },
    )
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v & 0x7f) as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_field(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
    out.push(tag);
    put_varint(out, body.len() as u64);
    out.extend_from_slice(body);
}

/// `Serializer.Encode(&runtime.Unknown{..})`: the prefix followed by
/// `Unknown.MarshalTo` (generated.pb.go:115-145). `TypeMeta` (with both
/// strings), `ContentEncoding` and `ContentType` are always written, empty or
/// not; `Raw` only when non-nil.
pub fn encode_unknown(u: &Unknown) -> Vec<u8> {
    let mut type_meta = Vec::new();
    put_field(&mut type_meta, 0x0a, &u.api_version);
    put_field(&mut type_meta, 0x12, &u.kind);
    let mut out = PROTO_ENCODING_PREFIX.to_vec();
    put_field(&mut out, 0x0a, &type_meta);
    if let Some(raw) = &u.raw {
        put_field(&mut out, 0x12, raw);
    }
    put_field(&mut out, 0x1a, &u.content_encoding);
    put_field(&mut out, 0x22, &u.content_type);
    out
}
