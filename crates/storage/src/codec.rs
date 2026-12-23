//! Storage media type and the `k8s\0` protobuf storage codec (first slice of
//! the protobuf storage encoding).
//!
//! Upstream:
//! * `staging/src/k8s.io/apiserver/pkg/server/options/etcd.go`
//!   `DefaultStorageMediaType = "application/vnd.kubernetes.protobuf"` and the
//!   `--storage-media-type` flag; `storagebackend.Config.Codec` is built from
//!   it in `pkg/server/storage/storage_factory.go` (`NewStorageCodec`).
//! * The envelope is `runtime.Unknown` behind the `k8s\0` magic
//!   (`apimachinery/pkg/runtime/serializer/protobuf/protobuf.go`
//!   `Serializer.doEncode` / `Decode`); `Unknown.contentType` and
//!   `contentEncoding` stay empty.
//! * Reads accept any stored encoding: the codec is a `recognizer` decoder
//!   (`runtime/serializer/recognizer/recognizer.go`) that sniffs the `k8s\0`
//!   magic and otherwise falls back to JSON, so a store written under one
//!   media type stays readable after switching.
//! * Kinds without a native protobuf schema (custom resources, which upstream
//!   decodes as `unstructured` through the JSON serializer) are stored as JSON.
//!
//! Storage-version conversion (`NewStorageCodec`'s `encodeVersioner`) is the
//! caller's contract: this codec stores the object under the `apiVersion` it
//! carries, and the backend integration (#4972) must hand it the object at the
//! storage version. This repo has no internal/versioned split to convert
//! between: objects are held at the one served version per group.
//!
//! The api-server's `--storage-media-type` defaults to protobuf, as upstream
//! (`DefaultStorageMediaType`); the library default ([`StorageMediaType::Json`])
//! applies to embedders that never call [`set_storage_media_type`].

use kubernetes_rs_common::protobuf::{Unknown, UnknownTypeMeta};
use prost::Message;

/// `application/json`.
pub const MEDIA_TYPE_JSON: &str = "application/json";
/// `runtime.ContentTypeYAML`.
pub const MEDIA_TYPE_YAML: &str = "application/yaml";
/// `runtime.ContentTypeProtobuf`.
pub const MEDIA_TYPE_PROTOBUF: &str = "application/vnd.kubernetes.protobuf";
/// `protobuf.go` `protoEncodingPrefix`.
pub const PROTO_MAGIC: &[u8; 4] = b"k8s\0";

/// `--storage-media-type`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageMediaType {
    #[default]
    Json,
    Yaml,
    Protobuf,
}

impl StorageMediaType {
    /// Parse a `--storage-media-type` value (`options/etcd.go`
    /// `storageMediaTypes` = json, yaml, protobuf; `EtcdOptions.Validate`).
    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            MEDIA_TYPE_JSON => Ok(Self::Json),
            MEDIA_TYPE_YAML => Ok(Self::Yaml),
            MEDIA_TYPE_PROTOBUF => Ok(Self::Protobuf),
            other => Err(format!(
                "unsupported storage media type {other:?}: use {MEDIA_TYPE_JSON}, {MEDIA_TYPE_YAML} or {MEDIA_TYPE_PROTOBUF}"
            )),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Json => MEDIA_TYPE_JSON,
            Self::Yaml => MEDIA_TYPE_YAML,
            Self::Protobuf => MEDIA_TYPE_PROTOBUF,
        }
    }
}

/// Encode a JSON-encoded object for storage under `media_type`.
///
/// `Json` is the identity. `Yaml` is the JSON object re-encoded as YAML (the
/// yaml serializer, `serializer/json/json.go` `Serializer.doEncode` with
/// `yaml: true`). `Protobuf` produces `k8s\0` + `Unknown{typeMeta,
/// raw}` with `raw` the native protobuf message, and falls back to the JSON
/// bytes when the object has no `apiVersion`/`kind` or its kind has no
/// registered schema (see module docs).
pub fn encode_for_storage(media_type: StorageMediaType, json: &[u8]) -> Vec<u8> {
    match media_type {
        StorageMediaType::Json => return json.to_vec(),
        StorageMediaType::Yaml => {
            return serde_json::from_slice::<serde_json::Value>(json)
                .ok()
                .and_then(|v| serde_yaml::to_string(&v).ok())
                .map(String::into_bytes)
                .unwrap_or_else(|| json.to_vec());
        }
        StorageMediaType::Protobuf => {}
    }
    encode_protobuf(json).unwrap_or_else(|| json.to_vec())
}

fn encode_protobuf(json: &[u8]) -> Option<Vec<u8>> {
    let value: serde_json::Value = serde_json::from_slice(json).ok()?;
    let api_version = value.get("apiVersion")?.as_str()?.to_string();
    let kind = value.get("kind")?.as_str()?.to_string();
    // Group-qualified key first, then the bare kind (same lookup as the
    // decoder, `ProtoRegistry::decode_k8s_resource`).
    let registry = &*kubernetes_rs_protobuf::PROTO_REGISTRY;
    let raw = registry
        .encode_message(&format!("{api_version}.{kind}"), &value)
        .or_else(|| registry.encode_message(&kind, &value))?;
    let unknown = Unknown {
        type_meta: Some(UnknownTypeMeta { api_version, kind }),
        raw,
        content_encoding: String::new(),
        content_type: String::new(),
    };
    let mut out = Vec::with_capacity(PROTO_MAGIC.len() + unknown.encoded_len());
    out.extend_from_slice(PROTO_MAGIC);
    unknown.encode(&mut out).ok()?;
    // Deliberate deviation from upstream, whose generated marshalers are
    // lossless by construction: kubernetes-rs's registry schemas are
    // hand-written, so a field a schema lacks would be silently dropped from
    // a stored object. Keep the protobuf form only when decoding it gives
    // back everything the object carried; otherwise store JSON (always
    // readable, see `decode_from_storage`).
    let back: serde_json::Value =
        serde_json::from_slice(&kubernetes_rs_protobuf::PROTO_REGISTRY.decode_k8s_resource(&out)?)
            .ok()?;
    if !carried(&value, &back) {
        return None;
    }
    Some(out)
}

/// True when everything `original` carried is present, equal, in `decoded`.
///
/// A key missing from `decoded` is only acceptable when its original value is
/// `null` (an absent key and `null` are the same JSON). Any other value, zero
/// values included (`false`, `0`, `""`, `[]`, `{}`), may belong to a field the
/// hand-written schema lacks, and omitting it would silently lose it, so the
/// caller falls back to JSON. Schema-known zero values survive because the
/// encoder writes every present key to the wire.
fn carried(original: &serde_json::Value, decoded: &serde_json::Value) -> bool {
    use serde_json::Value::*;
    match (original, decoded) {
        (Null, _) => true,
        (Object(o), Object(d)) => o
            .iter()
            .all(|(k, v)| d.get(k).map_or(v.is_null(), |dv| carried(v, dv))),
        (Array(a), Array(d)) => a.len() == d.len() && a.iter().zip(d).all(|(x, y)| carried(x, y)),
        (Number(a), Number(b)) => numbers_equal(a, b),
        (a, b) => a == b,
    }
}

/// Exact JSON number equality: integers compare as integers (an `f64`
/// comparison conflates integers above 2^53), anything else as `f64`.
fn numbers_equal(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    if a.is_f64() || b.is_f64() {
        return a.as_f64() == b.as_f64();
    }
    a.as_i64() == b.as_i64() && a.as_u64() == b.as_u64()
}

/// Decode a stored value to JSON bytes, whatever its encoding: a `k8s\0`
/// envelope is decoded through the protobuf registry, anything else is taken
/// to be JSON already. `None` when a `k8s\0` value cannot be decoded.
pub fn decode_from_storage(stored: &[u8]) -> Option<Vec<u8>> {
    if stored.starts_with(PROTO_MAGIC) {
        kubernetes_rs_protobuf::PROTO_REGISTRY.decode_k8s_resource(stored)
    } else if stored.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{') {
        Some(stored.to_vec())
    } else {
        // Universal deserializer fallback (`storage_codec.go` `decoders`): the
        // yaml serializer accepts what the JSON recognizer does not claim.
        serde_json::to_vec(&serde_yaml::from_slice::<serde_json::Value>(stored).ok()?).ok()
    }
}

static STORAGE_MEDIA_TYPE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Install the `--storage-media-type` the backends write with
/// (`storagebackend.Config.Codec`, built once at start-up in upstream's
/// `storage_factory.go`). Unset means [`StorageMediaType::Json`]. Reads never
/// consult it: they sniff the stored bytes ([`decode_from_storage`]).
pub fn set_storage_media_type(media_type: StorageMediaType) {
    STORAGE_MEDIA_TYPE.store(
        match media_type {
            StorageMediaType::Json => 0,
            StorageMediaType::Protobuf => 1,
            StorageMediaType::Yaml => 2,
        },
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// The installed write media type.
pub fn storage_media_type() -> StorageMediaType {
    match STORAGE_MEDIA_TYPE.load(std::sync::atomic::Ordering::Relaxed) {
        1 => StorageMediaType::Protobuf,
        2 => StorageMediaType::Yaml,
        _ => StorageMediaType::Json,
    }
}

/// The bytes a backend persists for a JSON-encoded object.
pub fn encode_value(json: &str) -> Vec<u8> {
    encode_for_storage(storage_media_type(), json.as_bytes())
}

/// Start of the message of every error [`decode_value`] returns.
pub const DECODE_ERROR_PREFIX: &str = "storage decode error";

/// Whether `e` is a stored-value decode failure from [`decode_value`]. Such an
/// error is terminal for a watch: upstream's `prepareObjs` returns it and
/// `serialProcessEvents` `sendError`s it and stops (`etcd3/watcher.go`).
pub fn is_decode_error(e: &crate::Error) -> bool {
    matches!(e, crate::Error::Storage(m) if m.starts_with(DECODE_ERROR_PREFIX))
}

/// The JSON text of a persisted value, whichever media type wrote it.
///
/// Fails on a string, number, boolean or list: the YAML fallback of
/// [`decode_from_storage`] reads `not json` as a string, which upstream's
/// decode into an object rejects (etcd3/store.go `getState`, etcd3/watcher.go
/// `prepareObjs`). `null` (also an empty value) passes through: upstream
/// accepts it for a typed object and rejects it for an unstructured one.
pub fn decode_value(stored: &[u8]) -> crate::Result<String> {
    let json = decode_from_storage(stored).ok_or_else(|| {
        crate::Error::Storage(format!(
            "{DECODE_ERROR_PREFIX}: failed to decode stored value"
        ))
    })?;
    let first = json.iter().find(|b| !b.is_ascii_whitespace());
    if !matches!(first, Some(b'{' | b'n')) {
        return Err(crate::Error::Storage(format!(
            "{DECODE_ERROR_PREFIX}: stored value is not an object"
        )));
    }
    String::from_utf8(json).map_err(|e| {
        crate::Error::Storage(format!(
            "{DECODE_ERROR_PREFIX}: invalid UTF-8 in value: {e}"
        ))
    })
}
