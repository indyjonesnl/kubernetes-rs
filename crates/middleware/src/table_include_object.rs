//! `TableOptions.includeObject`: which part of each row's object a Table carries.
//!
//! Port of the row loop in `asTable`
//! (`staging/src/k8s.io/apiserver/pkg/endpoints/handlers/response.go:372-410`),
//! the single place upstream applies the policy to every Table it returns, and of
//! `storage.HasInitialEventsEndBookmarkAnnotation`
//! (`apiserver/pkg/storage/util.go:108-115`). The policy values are
//! `metav1.IncludeObjectPolicy` (`apimachinery/pkg/apis/meta/v1/types.go:1521-1530`).
//!
//! | `includeObject` | row object |
//! |---|---|
//! | unset or `Metadata` | `PartialObjectMetadata` (the object's `metadata` only) |
//! | `Object` | the full object |
//! | `None` | omitted |
//! | anything else | 400 BadRequest `unrecognized includeObject value: "x"` |
//!
//! A row whose object is the end-of-initial-events bookmark
//! (`k8s.io/initial-events-end: "true"`) is always reduced to metadata, whatever
//! the policy. kubectl asks for `Object` only when it sorts
//! (`kubectl/pkg/cmd/get/get.go:437`), as ours does (`commands/get.rs`).
//!
//! Deviation: upstream also converts an `Object` row to the request's version
//! (`scope.Convertor.ConvertToVersion`). Our objects are produced at the served
//! version already, so they are returned as they are.
//!
//! Not part of this port: `noHeaders`. Upstream does not read it from the query
//! (`metainternalversion.TableOptions.NoHeaders` is `json:"-"`); `watchEmbeddedEncoder`
//! sets it so that only the first Table event of a watch carries column
//! definitions (`response.go:91-92`). That belongs to the Table watch conversion.

use serde_json::{json, Value};

/// `metav1.InitialEventsAnnotationKey`.
const INITIAL_EVENTS_ANNOTATION_KEY: &str = "k8s.io/initial-events-end";

/// `metav1.IncludeObjectPolicy`, with the unset value folded into
/// [`IncludeObject::Metadata`] as `asTable` does ("rely on defaulting for the
/// value here?").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeObject {
    Metadata,
    Object,
    None,
}

/// The `includeObject` of the request query. `Err` is the 400 message for a value
/// upstream rejects.
pub fn parse_include_object(query: Option<&str>) -> Result<IncludeObject, String> {
    // `url.Values.Get`: the first value.
    let value = url::form_urlencoded::parse(query.unwrap_or("").as_bytes())
        .find(|(k, _)| k == "includeObject")
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default();
    match value.as_str() {
        "" | "Metadata" => Ok(IncludeObject::Metadata),
        "Object" => Ok(IncludeObject::Object),
        "None" => Ok(IncludeObject::None),
        other => Err(format!("unrecognized includeObject value: {other:?}")),
    }
}

fn has_initial_events_end_annotation(object: &Value) -> bool {
    object
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(INITIAL_EVENTS_ANNOTATION_KEY))
        .and_then(Value::as_str)
        == Some("true")
}

/// `meta.AsPartialObjectMetadata` + `SetGroupVersionKind(meta.k8s.io/v1, PartialObjectMetadata)`.
fn as_partial_object_metadata(object: &Value) -> Value {
    json!({
        "kind": "PartialObjectMetadata",
        "apiVersion": "meta.k8s.io/v1",
        "metadata": object.get("metadata").cloned().unwrap_or_else(|| json!({})),
    })
}

/// Apply `policy` to every row of a `Table`. As upstream, an unrecognized value is
/// an error only once there is a row to apply it to (the `default:` case sits
/// inside the row loop), so an empty Table is returned as it is.
pub fn apply_include_object(
    table: &mut Value,
    policy: &Result<IncludeObject, String>,
) -> Result<(), String> {
    let Some(rows) = table.get_mut("rows").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for row in rows {
        let Some(row) = row.as_object_mut() else {
            continue;
        };
        let Some(object) = row.get("object") else {
            continue;
        };
        let end_of_initial_events = has_initial_events_end_annotation(object);
        match policy {
            Ok(IncludeObject::Object) if !end_of_initial_events => {}
            Ok(IncludeObject::None) if !end_of_initial_events => {
                row.remove("object");
            }
            // `IncludeMetadata`, unset, or the end-of-initial-events bookmark.
            Ok(_) => {
                let partial = as_partial_object_metadata(object);
                row.insert("object".to_string(), partial);
            }
            Err(msg) => return Err(msg.clone()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(object: Value) -> Value {
        json!({"kind": "Table", "rows": [{"cells": ["x"], "object": object}]})
    }

    fn bookmark() -> Value {
        json!({"kind": "ConfigMap", "data": {"a": "b"},
            "metadata": {"name": "b", "annotations": {"k8s.io/initial-events-end": "true"}}})
    }

    /// `hasInitialEventsEndAnnotation` selects the metadata branch whatever the policy.
    #[test]
    fn the_end_of_initial_events_bookmark_is_always_metadata_only() {
        for policy in [
            IncludeObject::Object,
            IncludeObject::None,
            IncludeObject::Metadata,
        ] {
            let mut t = table(bookmark());
            apply_include_object(&mut t, &Ok(policy)).unwrap();
            assert_eq!(t["rows"][0]["object"]["kind"], "PartialObjectMetadata");
            assert!(t["rows"][0]["object"].get("data").is_none());
        }
    }

    /// `objAnnotations[...] == "true"`: any other value is an ordinary object.
    #[test]
    fn only_the_value_true_marks_the_bookmark() {
        let mut o = bookmark();
        o["metadata"]["annotations"]["k8s.io/initial-events-end"] = json!("false");
        let mut t = table(o);
        apply_include_object(&mut t, &Ok(IncludeObject::Object)).unwrap();
        assert_eq!(t["rows"][0]["object"]["kind"], "ConfigMap");
    }

    #[test]
    fn query_values() {
        assert_eq!(parse_include_object(None), Ok(IncludeObject::Metadata));
        assert_eq!(
            parse_include_object(Some("a=b")),
            Ok(IncludeObject::Metadata)
        );
        assert_eq!(
            parse_include_object(Some("includeObject=")),
            Ok(IncludeObject::Metadata)
        );
        assert_eq!(
            parse_include_object(Some("includeObject=Object")),
            Ok(IncludeObject::Object)
        );
        assert_eq!(
            parse_include_object(Some("includeObject=None")),
            Ok(IncludeObject::None)
        );
        // the first value wins, as `url.Values.Get`
        assert_eq!(
            parse_include_object(Some("includeObject=None&includeObject=Object")),
            Ok(IncludeObject::None)
        );
        // the names are case sensitive
        assert!(parse_include_object(Some("includeObject=object")).is_err());
        assert_eq!(
            parse_include_object(Some("includeObject=x")).unwrap_err(),
            "unrecognized includeObject value: \"x\""
        );
    }
}
