//! Go `json.Marshal` of an internal-API struct, which has no json tags: keys
//! are the Go field names in declaration order and a nil pointer or slice is
//! `null`. `field.Error.ErrorBody` renders a struct bad value this way
//! (staging/src/k8s.io/apimachinery/pkg/util/validation/field/errors.go:92-97).
//! `serde_json::Value` would sort the keys, so the object text is built by hand.

use crate::field::BadValue;

/// `fields` hold already-marshalled JSON values.
pub(crate) fn go_struct(fields: &[(&str, String)]) -> String {
    let body: Vec<String> = fields.iter().map(|(k, v)| format!("\"{k}\":{v}")).collect();
    format!("{{{}}}", body.join(","))
}

pub(crate) fn go_json(v: &serde_json::Value) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "null".to_string())
}

pub(crate) fn go_str(s: &str) -> String {
    go_json(&serde_json::json!(s))
}

/// A `*string`.
pub(crate) fn go_opt_str(s: Option<&str>) -> String {
    s.map_or("null".to_string(), go_str)
}

/// A `*bool`.
pub(crate) fn go_opt_bool(b: Option<bool>) -> String {
    b.map_or("null".to_string(), |b| b.to_string())
}

/// A `*int64`.
pub(crate) fn go_opt_i64(n: Option<i64>) -> String {
    n.map_or("null".to_string(), |n| n.to_string())
}

/// A `[]string` (nil is `null`).
pub(crate) fn go_str_slice(v: Option<&[String]>) -> String {
    v.map_or("null".to_string(), |v| go_json(&serde_json::json!(v)))
}

pub(crate) fn marshaled(s: String) -> BadValue {
    BadValue::Marshaled(s)
}
