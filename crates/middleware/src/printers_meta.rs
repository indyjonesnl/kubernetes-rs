//! Namespace, Scale and Status table printers, ported from
//! `pkg/printers/internalversion/printers.go`: `printNamespace` (:1888),
//! `printScale` (:3141) and `printStatus` (:2749) with their column
//! definitions (`namespaceColumnDefinitions`, `scaleColumnDefinitions`,
//! `statusColumnDefinitions`).

use crate::table::{ColumnDefinition, OBJECT_META_CREATION_TIMESTAMP_DOC, OBJECT_META_NAME_DOC};
use serde_json::Value;

fn col(name: &str, ty: &str, format: &str, desc: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        column_type: ty.into(),
        format: format.into(),
        description: desc.into(),
        priority: 0,
    }
}

fn text(v: &Value, ptr: &str) -> String {
    v.pointer(ptr)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

pub fn namespace_columns() -> Vec<ColumnDefinition> {
    vec![
        col("Name", "string", "name", OBJECT_META_NAME_DOC),
        col("Status", "string", "", "The status of the namespace"),
        col("Age", "string", "", OBJECT_META_CREATION_TIMESTAMP_DOC),
    ]
}

pub fn namespace_cells(obj: &Value, name: &str, age: &str) -> Vec<Value> {
    vec![
        Value::String(name.into()),
        Value::String(text(obj, "/status/phase")),
        Value::String(age.into()),
    ]
}

/// Unlike the other kinds the Scale `Name` column carries no `format: name`.
pub fn scale_columns() -> Vec<ColumnDefinition> {
    vec![
        col("Name", "string", "", OBJECT_META_NAME_DOC),
        col(
            "Desired",
            "integer",
            "",
            "replicas is the desired number of instances for the scaled object.",
        ),
        col(
            "Available",
            "integer",
            "",
            "replicas is the actual number of observed instances of the scaled object.",
        ),
        col("Age", "string", "", OBJECT_META_CREATION_TIMESTAMP_DOC),
    ]
}

pub fn scale_cells(obj: &Value, name: &str, age: &str) -> Vec<Value> {
    let int = |p: &str| obj.pointer(p).and_then(Value::as_i64).unwrap_or(0);
    vec![
        Value::String(name.into()),
        Value::Number(int("/spec/replicas").into()),
        Value::Number(int("/status/replicas").into()),
        Value::String(age.into()),
    ]
}

/// `statusColumnDefinitions`: no `Name` column. The `Message` description is
/// empty upstream (it looks up the non-existent swagger key `"Message"`).
pub fn status_columns() -> Vec<ColumnDefinition> {
    vec![
        col(
            "Status",
            "string",
            "",
            "Status of the operation. One of: \"Success\" or \"Failure\". More info: https://git.k8s.io/community/contributors/devel/sig-architecture/api-conventions.md#spec-and-status",
        ),
        col(
            "Reason",
            "string",
            "",
            "A machine-readable description of why this operation is in the \"Failure\" status. If this value is empty there is no information available. A Reason clarifies an HTTP status code but does not override it.",
        ),
        col("Message", "string", "", ""),
    ]
}

pub fn status_cells(obj: &Value) -> Vec<Value> {
    vec![
        Value::String(text(obj, "/status")),
        Value::String(text(obj, "/reason")),
        Value::String(text(obj, "/message")),
    ]
}
