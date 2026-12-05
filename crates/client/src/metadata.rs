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
use serde_json::Value;

/// `Accept` for a single object (metadata.go:186, JSON alternatives only).
pub const ACCEPT_PARTIAL_OBJECT_METADATA: &str =
    "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1,application/json";

/// `Accept` for a list (metadata.go:222, JSON alternatives only).
pub const ACCEPT_PARTIAL_OBJECT_METADATA_LIST: &str =
    "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json";

/// `isLikelyObjectMetadata` (metadata.go:329): uid, creationTimestamp, name
/// or generateName present.
pub fn is_likely_object_metadata(obj: &Value) -> bool {
    let m = obj.get("metadata");
    let non_empty = |k: &str| {
        m.and_then(|m| m.get(k))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
    };
    non_empty("uid")
        || non_empty("creationTimestamp")
        || non_empty("name")
        || non_empty("generateName")
}

/// `client.Get`: the object at `path` as `PartialObjectMetadata`. The server
/// may ignore the `as=` hint and return the full object (client-go falls back
/// to decoding just the metadata), so the result is reduced to
/// `{metadata}` and rejected when it does not look like object metadata.
pub async fn get(client: &ApiClient, path: &str) -> Result<Value, GetError> {
    let obj: Value = client
        .get_with_accept(path, ACCEPT_PARTIAL_OBJECT_METADATA)
        .await?;
    if !is_likely_object_metadata(&obj) {
        return Err(GetError::Other(anyhow::anyhow!(
            "object does not appear to match the ObjectMeta schema: {obj}"
        )));
    }
    Ok(partial_object_metadata(&obj))
}

/// `client.List`: the collection at `path` as `PartialObjectMetadataList`
/// (each item reduced to its metadata, `TypeMeta` cleared as at :243).
pub async fn list(client: &ApiClient, path: &str) -> Result<Value, GetError> {
    let list: Value = client
        .get_with_accept(path, ACCEPT_PARTIAL_OBJECT_METADATA_LIST)
        .await?;
    let items: Vec<Value> = list
        .get("items")
        .and_then(Value::as_array)
        .map(|a| a.iter().map(partial_object_metadata).collect())
        .unwrap_or_default();
    let mut out = serde_json::json!({ "items": items });
    if let Some(m) = list.get("metadata") {
        out["metadata"] = m.clone();
    }
    Ok(out)
}

fn partial_object_metadata(obj: &Value) -> Value {
    serde_json::json!({ "metadata": obj.get("metadata").cloned().unwrap_or(Value::Null) })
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

    #[test]
    fn reduces_to_metadata_only() {
        let full = json!({"kind": "Pod", "metadata": {"name": "p"}, "spec": {"x": 1}});
        assert_eq!(
            partial_object_metadata(&full),
            json!({"metadata": {"name": "p"}})
        );
    }
}
