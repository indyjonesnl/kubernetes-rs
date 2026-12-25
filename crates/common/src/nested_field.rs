//! `unstructured` nested field access
//! (staging/src/k8s.io/apimachinery/pkg/apis/meta/v1/unstructured/helpers.go),
//! as `ScaleREST` uses it (apiextensions-apiserver
//! pkg/registry/customresource/etcd.go).

/// `unstructured.NestedFieldNoCopy` (staging/src/k8s.io/apimachinery/pkg/
/// apis/meta/v1/unstructured/helpers.go:50-69): `Ok(None)` when a segment is
/// absent or a value on the way is null, an error when a value on the way is
/// not an object.
fn nested_field<'a>(
    value: &'a serde_json::Value,
    path: &[&str],
) -> std::result::Result<Option<&'a serde_json::Value>, String> {
    let mut cur = value;
    for (i, field) in path.iter().enumerate() {
        match cur {
            serde_json::Value::Null => return Ok(None),
            serde_json::Value::Object(m) => match m.get(*field) {
                Some(next) => cur = next,
                None => return Ok(None),
            },
            other => {
                return Err(format!(
                    "{}accessor error: {} is of the type {}, expected map[string]interface{{}}",
                    json_path_prefix(&path[..=i]),
                    go_value(other),
                    go_type(other),
                ))
            }
        }
    }
    Ok(Some(cur))
}

/// `jsonPath` (helpers.go) and the space before "accessor error".
fn json_path_prefix(path: &[&str]) -> String {
    format!(".{} ", path.join("."))
}

/// `%v`, which prints a string bare.
fn go_value(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "<nil>".to_string(),
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn go_type(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "<nil>",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => "int64",
        serde_json::Value::Number(_) => "float64",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "[]interface {}",
        serde_json::Value::Object(_) => "map[string]interface {}",
    }
}

/// `splitReplicasPath` (etcd.go:258-260): split per period, ignoring the
/// leading period.
pub fn split_replicas_path(path: &str) -> Vec<&str> {
    path.strip_prefix('.').unwrap_or(path).split('.').collect()
}

/// `unstructured.NestedInt64`: an integer, or an error for any other type
/// (a null included).
pub fn nested_i64(
    value: &serde_json::Value,
    path: &[&str],
) -> std::result::Result<Option<i64>, String> {
    match nested_field(value, path)? {
        None => Ok(None),
        Some(v) => match v.as_i64() {
            Some(n) => Ok(Some(n)),
            None => Err(format!(
                "{}accessor error: {} is of the type {}, expected int64",
                json_path_prefix(path),
                go_value(v),
                go_type(v)
            )),
        },
    }
}

/// `unstructured.NestedString`.
pub fn nested_string(
    value: &serde_json::Value,
    path: &[&str],
) -> std::result::Result<Option<String>, String> {
    match nested_field(value, path)? {
        None => Ok(None),
        Some(serde_json::Value::String(s)) => Ok(Some(s.clone())),
        Some(v) => Err(format!(
            "{}accessor error: {} is of the type {}, expected string",
            json_path_prefix(path),
            go_value(v),
            go_type(v)
        )),
    }
}

/// `unstructured.SetNestedField`: creates the missing objects on the way,
/// and refuses to descend into one that is not.
pub fn set_nested_field(
    value: &mut serde_json::Value,
    new: serde_json::Value,
    path: &[&str],
) -> std::result::Result<(), String> {
    let mut cur = value;
    for (i, field) in path.iter().enumerate() {
        let serde_json::Value::Object(m) = cur else {
            return Err(format!(
                "value cannot be set because .{} is not a map[string]interface{{}}",
                path[..i].join(".")
            ));
        };
        if i == path.len() - 1 {
            m.insert((*field).to_string(), new);
            return Ok(());
        }
        cur = m
            .entry((*field).to_string())
            .or_insert_with(|| serde_json::json!({}));
    }
    Ok(())
}
