//! Metadata-only client: `PartialObjectMetadata` Get/List.
//!
//! Port of client-go `metadata/metadata.go` (`client.Get` :181, `client.List`
//! :220, `isLikelyObjectMetadata` :329). The first slice of the
//! dynamic/metadata clients in #4962; Watch/Patch/Delete and the dynamic
//! client are follow-ups.
//!
//! Deviation: client-go also offers
//! `application/vnd.kubernetes.protobuf;as=PartialObjectMetadata...` in the
//! `Accept` header; this client cannot decode protobuf yet (#4962), so only
//! the JSON alternatives are sent.

use crate::http::{ApiClient, GetError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// `Accept` for a single object (metadata.go:186, JSON alternatives only).
pub const ACCEPT_PARTIAL_OBJECT_METADATA: &str =
    "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1,application/json";

/// `Accept` for a list (metadata.go:222, JSON alternatives only).
pub const ACCEPT_PARTIAL_OBJECT_METADATA_LIST: &str =
    "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json";

/// Unix seconds of Go's zero `time.Time` (0001-01-01T00:00:00Z).
const GO_ZERO_TIME_UNIX: i64 = -62_135_596_800;

const META_GROUP_VERSION: &str = "meta.k8s.io/v1";

/// `null` decodes to the zero value, as `encoding/json` does for any field.
fn null_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(d)?.unwrap_or_default())
}

/// metav1.Time. Decoding follows `Time.UnmarshalJSON` (time.go:100): an
/// RFC3339 string. Encoding follows `Time.MarshalJSON` (time.go:162): the
/// zero instant is `null`, anything else is UTC RFC3339 without fractions.
#[derive(Debug, Clone)]
struct MetaTime(chrono::DateTime<chrono::Utc>);

impl MetaTime {
    /// `Time.IsZero`: the Go zero instant 0001-01-01T00:00:00Z.
    fn is_zero(&self) -> bool {
        self.0.timestamp() == GO_ZERO_TIME_UNIX && self.0.timestamp_subsec_nanos() == 0
    }
}

impl<'de> Deserialize<'de> for MetaTime {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        chrono::DateTime::parse_from_rfc3339(&s)
            .map(|t| MetaTime(t.with_timezone(&chrono::Utc)))
            .map_err(serde::de::Error::custom)
    }
}

impl Serialize for MetaTime {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.is_zero() {
            s.serialize_none()
        } else {
            s.serialize_str(&self.0.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        }
    }
}

/// `omitzero` on the non-pointer `CreationTimestamp` (types.go:188).
fn time_is_unset_or_zero(t: &Option<MetaTime>) -> bool {
    t.as_ref().is_none_or(MetaTime::is_zero)
}

/// metav1.OwnerReference (types.go:295-320): `apiVersion`, `kind`, `name`
/// and `uid` have no `omitempty`; the two pointers omit only when nil.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OwnerReference {
    #[serde(default, deserialize_with = "null_default")]
    api_version: String,
    #[serde(default, deserialize_with = "null_default")]
    kind: String,
    #[serde(default, deserialize_with = "null_default")]
    name: String,
    #[serde(default, deserialize_with = "null_default")]
    uid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    controller: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    block_owner_deletion: Option<bool>,
}

/// metav1.ManagedFieldsEntry (types.go:1340); every field is `omitempty`,
/// `time` and `fieldsV1` are pointers (nil-only omission). `fieldsV1` is a
/// raw JSON value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManagedFieldsEntry {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    manager: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    operation: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    api_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time: Option<MetaTime>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    fields_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fields_v1: Option<Value>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    subresource: String,
}

/// metav1.ObjectMeta (types.go:119-275), typed on the fields client-go's
/// `json.Unmarshal` would type-check and serialized with the Go `omitempty`
/// rules: empty strings, `0`, empty maps and empty slices are omitted;
/// pointers (`deletionTimestamp`, `deletionGracePeriodSeconds`) only when
/// nil; `creationTimestamp` is `omitzero`. Wrongly-typed values are decode
/// errors, `null` is the zero value, unknown fields are dropped.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectMeta {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    generate_name: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    namespace: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    self_link: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    uid: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    resource_version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "is_zero_i64"
    )]
    generation: i64,
    #[serde(default, skip_serializing_if = "time_is_unset_or_zero")]
    creation_timestamp: Option<MetaTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deletion_timestamp: Option<MetaTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deletion_grace_period_seconds: Option<i64>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    labels: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    annotations: BTreeMap<String, String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    owner_references: Vec<OwnerReference>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    finalizers: Vec<String>,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    managed_fields: Vec<ManagedFieldsEntry>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

/// metav1.PartialObjectMetadata: `TypeMeta` inline (`omitempty` strings)
/// plus `metadata` (a struct, always emitted).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartialObjectMetadata {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    api_version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    kind: String,
    #[serde(default, deserialize_with = "null_default")]
    metadata: ObjectMeta,
}

/// metav1.ListMeta (types.go:55-95).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMeta {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    self_link: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    resource_version: String,
    #[serde(
        rename = "continue",
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    continue_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    remaining_item_count: Option<i64>,
}

/// metav1.PartialObjectMetadataList. `items` has no `omitempty` (types.go:1571):
/// the nil slice (missing/null) serializes as `null`, `[]` as `[]`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartialObjectMetadataList {
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    api_version: String,
    #[serde(
        default,
        deserialize_with = "null_default",
        skip_serializing_if = "String::is_empty"
    )]
    kind: String,
    #[serde(default, deserialize_with = "null_default")]
    metadata: ListMeta,
    #[serde(default)]
    items: Option<Vec<PartialObjectMetadata>>,
}

/// `isLikelyObjectMetadata` (metadata.go:329): uid, creationTimestamp, name
/// or generateName present.
pub fn is_likely_object_metadata(obj: &Value) -> bool {
    match serde_json::from_value::<PartialObjectMetadata>(obj.clone()) {
        Ok(p) => is_likely(&p),
        Err(_) => false,
    }
}

fn is_likely(p: &PartialObjectMetadata) -> bool {
    let m = &p.metadata;
    // `!CreationTimestamp.IsZero()`: metav1.Time.IsZero (time.go:61).
    !m.uid.is_empty()
        || !time_is_unset_or_zero(&m.creation_timestamp)
        || !m.name.is_empty()
        || !m.generate_name.is_empty()
}

/// What the Go scheme decode (`result.Get()`) does with the body's
/// apiVersion/kind. The client's `NegotiatedSerializer` is
/// `metainternalversionscheme.Codecs.WithoutConversion()` (metadata.go:68),
/// so a GVK registered in that scheme decodes to its Go type (Native when it
/// is the expected one, else "unexpected object"), and an unregistered GVK is
/// a `NotRegisteredError` that takes the JSON fallback. A missing kind is a
/// decode error `result.Get()` returns as-is.
enum Decoded {
    Native,
    NotRegistered,
    Unexpected(String),
}

/// Kinds registered in `meta.k8s.io/v1` of that scheme:
/// internalversion/register.go:46-67 (Table, TableOptions via `AddMetaToScheme`
/// v1 :89-95, `metav1.AddToGroupVersion` v1/register.go:66-86 for WatchEvent
/// and `optionsTypes` :56-63, plus the unversioned options types :75-80).
const REGISTERED_META_V1: &[&str] = &[
    "Table",
    "TableOptions",
    "PartialObjectMetadata",
    "PartialObjectMetadataList",
    "WatchEvent",
    "ListOptions",
    "GetOptions",
    "DeleteOptions",
    "CreateOptions",
    "UpdateOptions",
    "PatchOptions",
];

/// `meta.k8s.io/v1beta1` (v1beta1/register.go:38-47, called from
/// internalversion/register.go:62).
const REGISTERED_META_V1BETA1: &[&str] = &[
    "Table",
    "TableOptions",
    "PartialObjectMetadata",
    "PartialObjectMetadataList",
];

/// `meta.k8s.io/__internal` (internalversion/register.go:46-67): the options
/// types, Table/TableOptions, the v1beta1 partial-metadata types, and the
/// `InternalEvent` registered as `WatchEvent` (v1/register.go:67-71).
const REGISTERED_META_INTERNAL: &[&str] = &[
    "ListOptions",
    "GetOptions",
    "DeleteOptions",
    "CreateOptions",
    "UpdateOptions",
    "Table",
    "TableOptions",
    "PartialObjectMetadata",
    "PartialObjectMetadataList",
    "WatchEvent",
];

/// Unversioned types, registered under `v1` with an empty group
/// (v1/register.go:40, :75-81).
const REGISTERED_UNVERSIONED: &[&str] = &[
    "Status",
    "APIVersions",
    "APIGroupList",
    "APIGroup",
    "APIResourceList",
];

fn classify(body: &Value, expected_kind: &str) -> Result<Decoded, GetError> {
    let s = |k: &str| body.get(k).and_then(Value::as_str).unwrap_or("");
    let (api_version, kind) = (s("apiVersion"), s("kind"));
    if kind.is_empty() {
        return Err(GetError::Other(anyhow::anyhow!(
            "Object 'Kind' is missing in '{body}'"
        )));
    }
    // serializer/json/json.go:194-200: missing kind, then missing version, are
    // rejected before any decode. The version is the part after the last '/'
    // (schema.ParseGroupVersion).
    let version = api_version.rsplit('/').next().unwrap_or("");
    if version.is_empty() {
        return Err(GetError::Other(anyhow::anyhow!(
            "Object 'apiVersion' is missing in '{body}'"
        )));
    }
    let registered = match api_version {
        META_GROUP_VERSION => REGISTERED_META_V1.contains(&kind),
        "meta.k8s.io/v1beta1" => REGISTERED_META_V1BETA1.contains(&kind),
        "meta.k8s.io/__internal" => REGISTERED_META_INTERNAL.contains(&kind),
        "v1" => REGISTERED_UNVERSIONED.contains(&kind),
        _ => false,
    };
    if !registered {
        return Ok(Decoded::NotRegistered);
    }
    if api_version == META_GROUP_VERSION && kind == expected_kind {
        Ok(Decoded::Native)
    } else {
        Ok(Decoded::Unexpected(kind.to_string()))
    }
}

fn to_value<T: Serialize>(v: &T) -> Result<Value, GetError> {
    serde_json::to_value(v).map_err(|e| GetError::Other(e.into()))
}

/// `client.Get` (metadata.go:181-217): the object at `path` as
/// `PartialObjectMetadata`.
///
/// A native `meta.k8s.io/v1 PartialObjectMetadata` body is returned as-is
/// (`TypeMeta` kept, no `isLikelyObjectMetadata` check, :212-216). Any other
/// body is the fallback (:193-208): decoded as `PartialObjectMetadata`,
/// checked with `isLikelyObjectMetadata`, `TypeMeta` cleared.
///
/// Deviation: the unexpected-object error carries the kind name instead of
/// Go's `%T` type name.
pub async fn get(client: &ApiClient, path: &str) -> Result<Value, GetError> {
    let body: Value = client
        .get_with_accept(path, ACCEPT_PARTIAL_OBJECT_METADATA)
        .await?;
    match classify(&body, "PartialObjectMetadata")? {
        Decoded::Native => {
            let partial: PartialObjectMetadata = serde_json::from_value(body).map_err(|e| {
                GetError::Other(anyhow::anyhow!(
                    "unable to decode returned object as PartialObjectMetadata: {e}"
                ))
            })?;
            to_value(&partial)
        }
        Decoded::Unexpected(kind) => Err(GetError::Other(anyhow::anyhow!(
            "unexpected object, expected PartialObjectMetadata but got {kind}"
        ))),
        Decoded::NotRegistered => {
            let mut partial: PartialObjectMetadata = serde_json::from_value(body).map_err(|e| {
                GetError::Other(anyhow::anyhow!(
                    "unable to decode returned object as PartialObjectMetadata: {e}"
                ))
            })?;
            if !is_likely(&partial) {
                return Err(GetError::Other(anyhow::anyhow!(
                    "object does not appear to match the ObjectMeta schema: {partial:?}"
                )));
            }
            partial.api_version.clear();
            partial.kind.clear();
            to_value(&partial)
        }
    }
}

/// `client.List` (metadata.go:220-249): the collection at `path` as
/// `PartialObjectMetadataList`.
///
/// A native `meta.k8s.io/v1 PartialObjectMetadataList` is returned as-is.
/// Otherwise (:229-241) the body is decoded as the list type and only the
/// list's own `TypeMeta` is cleared; items keep their `apiVersion`/`kind`.
/// The "expected PartialObjectMetadata" wording of the unexpected-object
/// error is upstream's (:247).
pub async fn list(client: &ApiClient, path: &str) -> Result<Value, GetError> {
    let body: Value = client
        .get_with_accept(path, ACCEPT_PARTIAL_OBJECT_METADATA_LIST)
        .await?;
    let decode = |body: Value| {
        serde_json::from_value::<PartialObjectMetadataList>(body).map_err(|e| {
            GetError::Other(anyhow::anyhow!(
                "unable to decode returned object as PartialObjectMetadataList: {e}"
            ))
        })
    };
    match classify(&body, "PartialObjectMetadataList")? {
        Decoded::Native => to_value(&decode(body)?),
        Decoded::Unexpected(kind) => Err(GetError::Other(anyhow::anyhow!(
            "unexpected object, expected PartialObjectMetadata but got {kind}"
        ))),
        Decoded::NotRegistered => {
            let mut partial = decode(body)?;
            partial.api_version.clear();
            partial.kind.clear();
            to_value(&partial)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn likely_object_metadata_matches_upstream_predicate() {
        assert!(is_likely_object_metadata(
            &json!({"metadata": {"name": "a"}})
        ));
        assert!(is_likely_object_metadata(
            &json!({"metadata": {"uid": "u"}})
        ));
        assert!(is_likely_object_metadata(
            &json!({"metadata": {"generateName": "g-"}})
        ));
        assert!(is_likely_object_metadata(
            &json!({"metadata": {"creationTimestamp": "2026-01-01T00:00:00Z"}})
        ));
        assert!(!is_likely_object_metadata(&json!({"metadata": {}})));
        assert!(!is_likely_object_metadata(&json!({"spec": {}})));
    }
}
