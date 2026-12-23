//! The Table half of the `as=` response transformation: `TableOptions`, the row
//! loop of `asTable` and the Table conversion of watch events.
//!
//! Port of `staging/src/k8s.io/apiserver/pkg/endpoints/handlers/response.go`
//! (`optionsForTransform`, `asTable` :372-410, `watchEmbeddedEncoder.doEncode`),
//! of `metav1beta1/validation.ValidateTableOptions` and of
//! `storage.HasInitialEventsEndBookmarkAnnotation`
//! (`apiserver/pkg/storage/util.go:108-115`). The policy values are
//! `metav1.IncludeObjectPolicy` (`apimachinery/pkg/apis/meta/v1/types.go`).
//!
//! | `includeObject` | row object |
//! |---|---|
//! | unset or `Metadata` | `PartialObjectMetadata` (the object's `metadata` only) |
//! | `Object` | the full object |
//! | `None` | omitted |
//! | anything else | 400 BadRequest, before any conversion |
//!
//! A row whose object is the end-of-initial-events bookmark
//! (`k8s.io/initial-events-end: "true"`) is reduced to metadata under `None`
//! too; `Object` is matched first and keeps it whole. kubectl asks for
//! `Object` only when it sorts (`kubectl/pkg/cmd/get/get.go`), as ours does
//! (`commands/get.rs`).
//!
//! `noHeaders` is not a query option (`TableOptions.NoHeaders` is `json:"-"`):
//! only the watch encoder sets it, so that the first Table event of a watch is
//! the only one with column definitions.
//!
//! Upstream also converts an `Object` row to the request's version
//! (`scope.Convertor.ConvertToVersion`); our objects are already produced at
//! the served version.

use std::sync::Arc;

use serde_json::{json, Value};

/// `metav1.InitialEventsAnnotationKey`.
const INITIAL_EVENTS_ANNOTATION_KEY: &str = "k8s.io/initial-events-end";

/// `meta.Accessor`'s `errNotObject`, wrapped as `asTable` wraps it.
const NOT_AN_OBJECT: &str = "unable to determine if the obj has the required annotation, err: \
     object does not implement the Object interfaces";

/// `metav1.IncludeObjectPolicy`, with the unset value folded into
/// [`IncludeObject::Metadata`] as `asTable` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeObject {
    Metadata,
    Object,
    None,
}

/// `scope.TableConvertor` for a watch whose columns the middleware's printers
/// do not know (custom resources). The handler attaches it to the watch
/// response; the arguments are the event object and `TableOptions.NoHeaders`.
#[derive(Clone)]
pub struct WatchTableConvertor(pub Arc<ConvertToTable>);

/// `TableConvertor.ConvertToTable` of one watch event object, with
/// `TableOptions.NoHeaders`.
pub type ConvertToTable = dyn Fn(&Value, bool) -> Value + Send + Sync;

/// `optionsForTransform` for a Table target: decode `includeObject` and run
/// `ValidateTableOptions`. `Err` is the 400 message.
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
        other => Err(format!(
            "Unable to convert to Table as requested: includeObject: Invalid value: {other:?}: \
             must be 'Metadata', 'Object', 'None', or empty"
        )),
    }
}

fn has_initial_events_end_annotation(object: &Value) -> bool {
    object
        .pointer("/metadata/annotations")
        .and_then(|a| a.get(INITIAL_EVENTS_ANNOTATION_KEY))
        .and_then(Value::as_str)
        == Some("true")
}

/// `meta.AsPartialObjectMetadata` +
/// `SetGroupVersionKind(groupVersion.WithKind("PartialObjectMetadata"))`.
fn as_partial_object_metadata(object: &Value, group_version: &str) -> Value {
    json!({
        "kind": "PartialObjectMetadata",
        "apiVersion": group_version,
        "metadata": object.get("metadata").cloned().unwrap_or_else(|| json!({})),
    })
}

/// The row loop of `asTable`. `group_version` is the negotiated
/// `meta.k8s.io` version, stamped on the Table and on partial row objects.
/// `Err` is the InternalError message for a row without an object.
pub fn as_table(
    table: &mut Value,
    group_version: &str,
    policy: IncludeObject,
) -> Result<(), String> {
    let Some(table) = table.as_object_mut() else {
        return Ok(());
    };
    table.insert("apiVersion".to_string(), json!(group_version));
    let Some(rows) = table.get_mut("rows").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for row in rows {
        let Some(row) = row.as_object_mut() else {
            return Err(NOT_AN_OBJECT.to_string());
        };
        let Some(object) = row.get("object").filter(|o| o.is_object()) else {
            return Err(NOT_AN_OBJECT.to_string());
        };
        let end_of_initial_events = has_initial_events_end_annotation(object);
        match policy {
            IncludeObject::Object => {}
            IncludeObject::None if !end_of_initial_events => {
                row.remove("object");
            }
            IncludeObject::Metadata | IncludeObject::None => {
                let partial = as_partial_object_metadata(object, group_version);
                row.insert("object".to_string(), partial);
            }
        }
    }
    Ok(())
}

/// `watchEmbeddedEncoder.doEncode` for a Table target: every event object
/// becomes a Table of its own, only the first one with column definitions, and
/// an object that fails to convert is sent as it is (`result = obj`).
pub fn watch_table_transform(
    group_version: &'static str,
    policy: IncludeObject,
    convertor: Option<WatchTableConvertor>,
) -> impl FnMut(Value) -> Value + Send + 'static {
    let mut no_headers = false;
    move |object| {
        let mut table = match &convertor {
            Some(c) => (c.0)(&object, no_headers),
            None => crate::convert_to_table(object.clone()),
        };
        if no_headers {
            // A nil slice without `omitempty`.
            table["columnDefinitions"] = Value::Null;
        }
        no_headers = true;
        match as_table(&mut table, group_version, policy) {
            Ok(()) => table,
            Err(err) => {
                tracing::error!("failed to transform object: {err}");
                object
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1: &str = "meta.k8s.io/v1";

    fn table(object: Value) -> Value {
        json!({"kind": "Table", "rows": [{"cells": ["x"], "object": object}]})
    }

    fn bookmark() -> Value {
        json!({"kind": "ConfigMap", "data": {"a": "b"},
            "metadata": {"name": "b", "annotations": {"k8s.io/initial-events-end": "true"}}})
    }

    /// The `switch` of `asTable`: `IncludeObject` is matched before
    /// `hasInitialEventsEndAnnotation`, `IncludeNone` after it.
    #[test]
    fn the_end_of_initial_events_bookmark_follows_the_switch_order() {
        for (policy, kind) in [
            (IncludeObject::Object, "ConfigMap"),
            (IncludeObject::None, "PartialObjectMetadata"),
            (IncludeObject::Metadata, "PartialObjectMetadata"),
        ] {
            let mut t = table(bookmark());
            as_table(&mut t, V1, policy).unwrap();
            assert_eq!(t["rows"][0]["object"]["kind"], kind, "{policy:?}");
        }
    }

    /// `objAnnotations[...] == "true"`: any other value is an ordinary object.
    #[test]
    fn only_the_value_true_marks_the_bookmark() {
        let mut o = bookmark();
        o["metadata"]["annotations"]["k8s.io/initial-events-end"] = json!("false");
        let mut t = table(o);
        as_table(&mut t, V1, IncludeObject::None).unwrap();
        assert!(t["rows"][0].get("object").is_none());
    }

    /// `meta.Accessor` fails on a row without an object, whatever the policy.
    #[test]
    fn a_row_without_an_object_is_an_internal_error() {
        for row in [
            json!({"cells": ["x"]}),
            json!({"cells": ["x"], "object": null}),
        ] {
            for policy in [
                IncludeObject::Object,
                IncludeObject::None,
                IncludeObject::Metadata,
            ] {
                let mut t = json!({"kind": "Table", "rows": [row.clone()]});
                let err = as_table(&mut t, V1, policy).unwrap_err();
                assert!(
                    err.starts_with(
                        "unable to determine if the obj has the required annotation, err: "
                    ),
                    "{err}"
                );
            }
        }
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
            parse_include_object(Some("includeObject=None&includeObject=Object")),
            Ok(IncludeObject::None)
        );
        assert!(parse_include_object(Some("includeObject=object")).is_err());
    }
}
