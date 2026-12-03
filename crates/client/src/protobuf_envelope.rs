//! The Kubernetes protobuf wire envelope (`k8s\0` + `runtime.Unknown`).
//!
//! Port of the decode half of `Serializer.Decode`
//! (`staging/src/k8s.io/apimachinery/pkg/runtime/serializer/protobuf/protobuf.go:112-145`)
//! and of `runtime.Unknown` unmarshalling
//! (`apimachinery/pkg/runtime/generated.proto: message Unknown`):
//!
//! ```text
//! message TypeMeta { optional string apiVersion = 1; optional string kind = 2; }
//! message Unknown  { optional TypeMeta typeMeta = 1; optional bytes raw = 2;
//!                    optional string contentEncoding = 3; optional string contentType = 4; }
//! ```
//!
//! Slice 1 of client-go protobuf support: it separates the envelope and
//! returns the raw typed message. Per-kind message decoding (and sending
//! `Accept: application/vnd.kubernetes.protobuf`) is not part of this slice.

use anyhow::{anyhow, bail, Result};

/// `application/vnd.kubernetes.protobuf` (`runtime.ContentTypeProtobuf`).
pub const CONTENT_TYPE_PROTOBUF: &str = "application/vnd.kubernetes.protobuf";

/// `protoEncodingPrefix` (protobuf.go:47-50): the magic number `k8s\0`.
pub const PROTO_ENCODING_PREFIX: [u8; 4] = [0x6b, 0x38, 0x73, 0x00];

/// `runtime.Unknown`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Unknown {
    pub api_version: String,
    pub kind: String,
    pub raw: Vec<u8>,
    pub content_encoding: String,
    pub content_type: String,
}

fn varint(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let b = *buf
            .get(*pos)
            .ok_or_else(|| anyhow!("proto: unexpected EOF"))?;
        *pos += 1;
        if shift >= 64 {
            bail!("proto: integer overflow");
        }
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
        shift += 7;
    }
}

fn len_delimited<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
    let len = usize::try_from(varint(buf, pos)?).map_err(|_| anyhow!("proto: negative length"))?;
    let end = pos
        .checked_add(len)
        .filter(|e| *e <= buf.len())
        .ok_or_else(|| anyhow!("proto: unexpected EOF"))?;
    let s = &buf[*pos..end];
    *pos = end;
    Ok(s)
}

/// Walk the fields of a message, calling `f(field_number, payload)` for
/// length-delimited fields and skipping the other wire types.
fn for_each_field<'a>(buf: &'a [u8], mut f: impl FnMut(u64, &'a [u8]) -> Result<()>) -> Result<()> {
    let mut pos = 0;
    while pos < buf.len() {
        let key = varint(buf, &mut pos)?;
        let (field, wire) = (key >> 3, key & 7);
        match wire {
            0 => {
                varint(buf, &mut pos)?;
            }
            1 => {
                pos = pos
                    .checked_add(8)
                    .filter(|p| *p <= buf.len())
                    .ok_or_else(|| anyhow!("proto: unexpected EOF"))?
            }
            2 => f(field, len_delimited(buf, &mut pos)?)?,
            5 => {
                pos = pos
                    .checked_add(4)
                    .filter(|p| *p <= buf.len())
                    .ok_or_else(|| anyhow!("proto: unexpected EOF"))?
            }
            w => bail!("proto: illegal wireType {w}"),
        }
    }
    Ok(())
}

fn utf8(b: &[u8]) -> Result<String> {
    Ok(std::str::from_utf8(b)?.to_string())
}

/// `Serializer.Decode` into a `*runtime.Unknown`: checks the magic prefix and
/// unmarshals the envelope. Error strings are upstream's.
pub fn decode_unknown(original: &[u8]) -> Result<Unknown> {
    let prefix_len = PROTO_ENCODING_PREFIX.len();
    if original.is_empty() {
        bail!("empty data");
    }
    if original.len() < prefix_len || original[..prefix_len] != PROTO_ENCODING_PREFIX {
        bail!(
            "provided data does not appear to be a protobuf message, expected prefix {:?}",
            PROTO_ENCODING_PREFIX
        );
    }
    if original.len() == prefix_len {
        bail!("empty body");
    }
    let mut unk = Unknown::default();
    for_each_field(&original[prefix_len..], |field, payload| {
        match field {
            1 => for_each_field(payload, |f, p| {
                match f {
                    1 => unk.api_version = utf8(p)?,
                    2 => unk.kind = utf8(p)?,
                    _ => {}
                }
                Ok(())
            })?,
            2 => unk.raw = payload.to_vec(),
            3 => unk.content_encoding = utf8(payload)?,
            4 => unk.content_type = utf8(payload)?,
            _ => {}
        }
        Ok(())
    })?;
    Ok(unk)
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_bytes(out: &mut Vec<u8>, field: u64, b: &[u8]) {
    put_varint(out, field << 3 | 2);
    put_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// The encode half (`Serializer.doEncode`): prefix + `runtime.Unknown`.
pub fn encode_unknown(u: &Unknown) -> Vec<u8> {
    let mut tm = Vec::new();
    if !u.api_version.is_empty() {
        put_bytes(&mut tm, 1, u.api_version.as_bytes());
    }
    if !u.kind.is_empty() {
        put_bytes(&mut tm, 2, u.kind.as_bytes());
    }
    let mut out = PROTO_ENCODING_PREFIX.to_vec();
    put_bytes(&mut out, 1, &tm);
    put_bytes(&mut out, 2, &u.raw);
    if !u.content_encoding.is_empty() {
        put_bytes(&mut out, 3, u.content_encoding.as_bytes());
    }
    if !u.content_type.is_empty() {
        put_bytes(&mut out, 4, u.content_type.as_bytes());
    }
    out
}
