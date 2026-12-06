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

/// metav1.OwnerReference (typed fields only; the rest is kept verbatim).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OwnerReference {
    #[serde(skip_serializing_if = "Option::is_none")]
    api_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    controller: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_owner_deletion: Option<bool>,
}

/// metav1.ManagedFieldsEntry (types.go:1340); `fieldsV1` is a raw JSON value.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManagedFieldsEntry {
    #[serde(skip_serializing_if = "Option::is_none")]
    manager: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_version: Option<String>,
    #[serde(
        default,
        deserialize_with = "meta_time",
        skip_serializing_if = "Option::is_none"
    )]
    time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fields_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fields_v1: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    subresource: Option<String>,
}

/// `metav1.Time.UnmarshalJSON` (time.go:100): `null` is the zero time, else
/// a JSON string that must parse as RFC3339.
fn meta_time<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let v: Option<String> = Option::deserialize(d)?;
    if let Some(s) = &v {
        chrono::DateTime::parse_from_rfc3339(s).map_err(serde::de::Error::custom)?;
    }
    Ok(v)
}

/// metav1.ObjectMeta, typed on the fields client-go's `json.Unmarshal` would
/// type-check; wrongly-typed values are decode errors, `null` is the zero
/// value. Unknown fields are dropped, as `json.Unmarshal` into the concrete
/// struct does.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generate_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation: Option<i64>,
    #[serde(
        default,
        deserialize_with = "meta_time",
        skip_serializing_if = "Option::is_none"
    )]
    creation_timestamp: Option<String>,
    #[serde(
        default,
        deserialize_with = "meta_time",
        skip_serializing_if = "Option::is_none"
    )]
    deletion_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deletion_grace_period_seconds: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    labels: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    annotations: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_references: Option<Vec<OwnerReference>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    finalizers: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    self_link: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    managed_fields: Option<Vec<ManagedFieldsEntry>>,
}

/// metav1.PartialObjectMetadata: `TypeMeta` inline plus `metadata`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartialObjectMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    api_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default)]
    metadata: ObjectMeta,
}

/// metav1.ListMeta.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    self_link: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_version: Option<String>,
    #[serde(rename = "continue", skip_serializing_if = "Option::is_none")]
    continue_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remaining_item_count: Option<i64>,
}

/// metav1.PartialObjectMetadataList. `items: null` / missing is the nil slice.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PartialObjectMetadataList {
    #[serde(skip_serializing_if = "Option::is_none")]
    api_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default)]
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
    let non_empty = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.is_empty());
    let m = &p.metadata;
    // `!CreationTimestamp.IsZero()`: metav1.Time.IsZero (time.go:61) is true for
    // null and for the Go zero instant 0001-01-01T00:00:00Z.
    let non_zero_time = m.creation_timestamp.as_deref().is_some_and(|t| {
        chrono::DateTime::parse_from_rfc3339(t)
            .is_ok_and(|t| !(t.timestamp() == GO_ZERO_TIME_UNIX && t.timestamp_subsec_nanos() == 0))
    });
    non_empty(&m.uid) || non_zero_time || non_empty(&m.name) || non_empty(&m.generate_name)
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
            partial.api_version = None;
            partial.kind = None;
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
            partial.api_version = None;
            partial.kind = None;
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
