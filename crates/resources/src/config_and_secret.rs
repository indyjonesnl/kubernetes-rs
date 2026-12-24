use kubernetes_rs_types::types::{ObjectMeta, TypeMeta};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;

/// A Go `[]byte` map value: nil and empty are different values
/// (`Secret.Data`, `ConfigMap.BinaryData`; staging/src/k8s.io/api/core/v1/types.go).
/// `encoding/json` decodes `null` to nil (decode.go `literalStore`) and encodes
/// nil as `null` (encode.go `encodeByteSlice`). Reading it as bytes, nil is empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ByteSlice(Option<Vec<u8>>);

impl ByteSlice {
    pub const fn nil() -> Self {
        Self(None)
    }

    pub fn is_nil(&self) -> bool {
        self.0.is_none()
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.0.unwrap_or_default()
    }
}

impl std::ops::Deref for ByteSlice {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0.as_deref().unwrap_or_default()
    }
}

impl AsRef<[u8]> for ByteSlice {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl From<Vec<u8>> for ByteSlice {
    fn from(v: Vec<u8>) -> Self {
        Self(Some(v))
    }
}

impl<const N: usize> From<&[u8; N]> for ByteSlice {
    fn from(v: &[u8; N]) -> Self {
        Self(Some(v.to_vec()))
    }
}

/// Equality with plain bytes, which are never nil.
impl<const N: usize> PartialEq<&[u8; N]> for ByteSlice {
    fn eq(&self, other: &&[u8; N]) -> bool {
        !self.is_nil() && self[..] == other[..]
    }
}

impl PartialEq<Vec<u8>> for ByteSlice {
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.0.as_ref() == Some(other)
    }
}

impl Serialize for ByteSlice {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            None => serializer.serialize_none(),
            Some(v) => serializer.serialize_str(&base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                v,
            )),
        }
    }
}

/// ConfigMap holds configuration data for pods to consume
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ConfigMap {
    #[serde(flatten)]
    pub type_meta: TypeMeta,

    #[serde(default)]
    pub metadata: ObjectMeta,

    /// Data contains the configuration data
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<HashMap<String, String>>,

    /// BinaryData contains binary data (base64-encoded in JSON)
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_configmap_binary_data"
    )]
    pub binary_data: Option<HashMap<String, ByteSlice>>,

    /// Immutable, if set, ensures that data stored in the ConfigMap cannot be updated
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immutable: Option<bool>,
}

impl ConfigMap {
    pub fn new(name: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            type_meta: TypeMeta {
                kind: "ConfigMap".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace(namespace),
            data: None,
            binary_data: None,
            immutable: Some(false),
        }
    }

    pub fn with_data(mut self, data: HashMap<String, String>) -> Self {
        self.data = Some(data);
        self
    }

    pub fn with_immutable(mut self, immutable: bool) -> Self {
        self.immutable = Some(immutable);
        self
    }
}

/// Decode one Go `[]byte` map value the way `encoding/json` does
/// (`StdEncoding.Decode`): a value that is not valid base64 fails the whole
/// decode with `illegal base64 data at input byte N`. It used to be stored as
/// the raw text, which re-serialised as different base64 (silent corruption).
/// Upstream: `staging/src/k8s.io/api/core/v1/types.go` `Secret.Data`,
/// `ConfigMap.BinaryData` (both `map[string][]byte`).
fn decode_go_bytes<E: serde::de::Error>(v: &str) -> Result<Vec<u8>, E> {
    kubernetes_rs_types::serde_helpers::go_base64::decode(v).map_err(E::custom)
}

/// A `map[string][]byte` decoded the way Go's `encoding/json` does: object
/// members are visited in input order, so the first invalid base64 value in the
/// document is the error reported (`decode.go` `literalStore` -> `saveError`
/// keeps the first error). A JSON `null` value decodes to a nil slice, and a
/// duplicate key keeps the last value.
struct GoByteMap(HashMap<String, ByteSlice>);

impl<'de> serde::Deserialize<'de> for GoByteMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = GoByteMap;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a map of base64 strings")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut m: A,
            ) -> Result<GoByteMap, A::Error> {
                let mut out = HashMap::new();
                while let Some((k, v)) = m.next_entry::<String, Option<String>>()? {
                    let bytes = match v {
                        Some(v) => ByteSlice::from(decode_go_bytes(&v)?),
                        None => ByteSlice::nil(),
                    };
                    out.insert(k, bytes);
                }
                Ok(GoByteMap(out))
            }
        }
        deserializer.deserialize_map(V)
    }
}

/// Custom deserializer for ConfigMap binaryData field that handles base64-encoded strings
fn deserialize_configmap_binary_data<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, ByteSlice>>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt: Option<GoByteMap> = Option::deserialize(deserializer)?;
    Ok(opt.map(|m| m.0))
}

/// Custom deserializer for Secret data field that handles base64-encoded strings
fn deserialize_secret_data<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, ByteSlice>>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt: Option<GoByteMap> = Option::deserialize(deserializer)?;
    Ok(opt.map(|m| m.0))
}

/// Secret holds sensitive data such as passwords, tokens, or keys
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Secret {
    #[serde(flatten)]
    pub type_meta: TypeMeta,

    #[serde(default)]
    pub metadata: ObjectMeta,

    /// Type of secret (Opaque, kubernetes.io/service-account-token, etc.)
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub secret_type: Option<String>,

    /// Data contains the secret data (base64 encoded)
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_secret_data"
    )]
    pub data: Option<HashMap<String, ByteSlice>>,

    /// StringData allows specifying non-binary secret data in string form
    #[serde(skip_serializing_if = "Option::is_none", alias = "stringData")]
    pub string_data: Option<HashMap<String, String>>,

    /// Immutable, if set, ensures that data stored in the Secret cannot be updated
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immutable: Option<bool>,
}

impl Secret {
    pub fn new(name: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            type_meta: TypeMeta {
                kind: "Secret".to_string(),
                api_version: "v1".to_string(),
            },
            metadata: ObjectMeta::new(name).with_namespace(namespace),
            secret_type: Some("Opaque".to_string()),
            data: None,
            string_data: None,
            immutable: Some(false),
        }
    }

    pub fn with_type(mut self, secret_type: impl Into<String>) -> Self {
        self.secret_type = Some(secret_type.into());
        self
    }

    pub fn with_data(mut self, data: HashMap<String, ByteSlice>) -> Self {
        self.data = Some(data);
        self
    }

    pub fn with_immutable(mut self, immutable: bool) -> Self {
        self.immutable = Some(immutable);
        self
    }

    /// Normalize the Secret by converting stringData to data (base64 encoded)
    /// This matches Kubernetes behavior where stringData is a write-only convenience field
    pub fn normalize(&mut self) {
        if let Some(string_data) = self.string_data.take() {
            let mut data = self.data.take().unwrap_or_default();

            // stringData overwrites the data key
            for (key, value) in string_data {
                data.insert(key, value.into_bytes().into());
            }

            self.data = Some(data);
        }
    }
}
