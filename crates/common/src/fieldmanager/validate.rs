//! `TypedValue.Validate`: the check `typeConverter.ObjectToTyped` runs on an
//! applied configuration before it is merged.
//!
//! Port of `sigs.k8s.io/structured-merge-diff/v6/typed/validate.go`
//! (`validatingObjectWalker`: `doScalar` / `validateScalar` :78-116,
//! `visitListItems` :118-155, `visitMapItems` :165-187) and of the message
//! rendering in `typed/helpers.go` (`ValidationErrors.Error` :48-57,
//! `listValue` / `mapValue` :160-185). Duplicates are not allowed in an
//! applied configuration (`ObjectToTyped(patchObj)` passes no
//! `AllowDuplicates`, structuredmerge.go:134).
//!

use serde_json::Value;

use super::apply::path_string;
use super::schema::{ListKind, ScalarKind, Type};

/// The errors of `value` against `ty`, rendered as
/// `ValidationErrors.Error()`; `None` when it is valid.
pub fn validate(value: &Value, ty: &Type) -> Option<String> {
    let mut errs = Vec::new();
    let mut path = String::new();
    walk(value, ty, &mut path, true, &mut errs);
    match errs.len() {
        0 => None,
        1 => errs.pop(),
        _ => {
            let mut out = String::from("errors:");
            for e in &errs {
                out.push_str("\n  ");
                out.push_str(e);
            }
            Some(out)
        }
    }
}

fn err(errs: &mut Vec<String>, path: &str, msg: String) {
    errs.push(if path.is_empty() {
        msg
    } else {
        format!("{path}: {msg}")
    });
}

/// Go's `%v` of the `value.Value` the walker holds (a pointer to a struct
/// wrapping the unstructured value): `&{...}`.
fn go_v(v: &Value) -> String {
    format!("&{{{}}}", go_plain(v))
}

fn go_plain(v: &Value) -> String {
    match v {
        Value::Null => "<nil>".into(),
        Value::String(s) => s.clone(),
        Value::Array(a) => format!("[{}]", a.iter().map(go_plain).collect::<Vec<_>>().join(" ")),
        Value::Object(m) => format!(
            "map[{}]",
            m.iter()
                .map(|(k, v)| format!("{k}:{}", go_plain(v)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        other => other.to_string(),
    }
}

/// Go's `%#v` of the same.
fn go_sharp_v(v: &Value) -> String {
    let inner = match v {
        Value::Null => "interface {}(nil)".to_string(),
        Value::String(s) => format!("{s:?}"),
        Value::Array(_) => "[]interface {}".to_string() + &go_plain(v),
        Value::Object(_) => "map[string]interface {}".to_string() + &go_plain(v),
        other => other.to_string(),
    };
    format!("&value.valueUnstructured{{Value:{inner}}}")
}

/// Go's `%T` of the unstructured value.
fn go_type(v: &Value) -> &'static str {
    match v {
        Value::Null => "<nil>",
        Value::Bool(_) => "bool",
        Value::Number(n) if n.is_f64() => "float64",
        Value::Number(_) => "int64",
        Value::String(_) => "string",
        Value::Array(_) => "[]interface {}",
        Value::Object(_) => "map[string]interface {}",
    }
}

/// `validatingObjectWalker` over one node. `root` is the object itself: its
/// `apiVersion`, `kind` and `metadata` are the object's, declared or not.
fn walk(v: &Value, ty: &Type, path: &mut String, root: bool, errs: &mut Vec<String>) {
    match ty {
        Type::Scalar(kind) => scalar(*kind, v, path, errs),
        Type::Deduced | Type::Legacy => {}
        Type::Struct(s) => {
            if v.is_null() {
                return;
            }
            let Some(m) = v.as_object() else {
                return err(errs, path, format!("expected map, got {}", go_v(v)));
            };
            for (k, child) in m {
                let before = path.len();
                path.push('.');
                path.push_str(k);
                match s.fields.get(k) {
                    Some(t) => walk(child, t, path, false, errs),
                    None if root && matches!(k.as_str(), "apiVersion" | "kind" | "metadata") => {}
                    // `visitMapItems` (validate.go:170-181): the element type, if
                    // the map has one; else "field not declared in schema".
                    None if s.additional.is_some() => {
                        walk(child, s.additional.as_deref().unwrap(), path, false, errs)
                    }
                    None if s.closed => err(errs, path, "field not declared in schema".into()),
                    None => {}
                }
                path.truncate(before);
            }
        }
        Type::Map { elem, .. } => {
            if v.is_null() {
                return;
            }
            let Some(m) = v.as_object() else {
                return err(errs, path, format!("expected map, got {}", go_v(v)));
            };
            for (k, child) in m {
                let before = path.len();
                path.push('.');
                path.push_str(k);
                walk(child, elem, path, false, errs);
                path.truncate(before);
            }
        }
        Type::List { elem, kind } => {
            if v.is_null() {
                return;
            }
            let Some(items) = v.as_array() else {
                return err(errs, path, format!("expected list, got {}", go_v(v)));
            };
            // `observedKeys.Has(pe)` (validate.go:144-146): path elements compare
            // by `PathElement.Equals`, i.e. their values by `value.Equals`.
            let mut seen: super::fieldset::IdentityMap<()> = super::fieldset::IdentityMap::new();
            for (i, item) in items.iter().enumerate() {
                let element = match kind {
                    ListKind::Atomic => Ok((format!("i:{i}"), Value::Null)),
                    ListKind::Map(keys) => keyed_element(keys, item),
                    ListKind::Set => set_element(item),
                };
                let (element, identity) = match element {
                    Ok(e) => e,
                    // validate.go:131-138: report, and "bail on this element":
                    // the walk of this list ends, the errors so far stay.
                    Err(m) => {
                        err(errs, path, format!("element {i}: {m}"));
                        return;
                    }
                };
                let rendered = path_string(std::slice::from_ref(&element));
                if !matches!(kind, ListKind::Atomic) {
                    if seen.contains(&identity) {
                        err(errs, path, format!("duplicate entries for key {rendered}"));
                    }
                    seen.insert(identity, ());
                }
                let before = path.len();
                path.push_str(&rendered);
                walk(item, elem, path, false, errs);
                path.truncate(before);
            }
        }
    }
}

/// `keyedAssociativeListItemToPathElement` (typed/helpers.go:200-233).
fn keyed_element(
    keys: &[(String, Option<Value>)],
    item: &Value,
) -> Result<(String, Value), String> {
    if item.is_null() {
        return Err("associative list with keys may not have a null element".into());
    }
    let Some(obj) = item.as_object() else {
        return Err("associative list with keys may not have non-map elements".into());
    };
    let mut sorted = serde_json::Map::new();
    for (key, default) in keys {
        // A key the item omits takes the schema default; with none, it is
        // left out ("a different entry in the associative list").
        if let Some(v) = obj.get(key).or(default.as_ref()) {
            sorted.insert(key.clone(), v.clone());
        }
    }
    if !keys.is_empty() && sorted.is_empty() {
        let quoted: Vec<String> = keys.iter().map(|(k, _)| format!("{k:?}")).collect();
        return Err(format!(
            "associative list with keys has an element that omits all key fields [{}] (and doesn't have default values for any key fields)",
            quoted.join(" ")
        ));
    }
    let identity = Value::Object(sorted);
    Ok((
        format!("k:{}", super::fieldset::canonical(&identity)),
        identity,
    ))
}

/// `setItemToPathElement` (typed/helpers.go:235-253).
fn set_element(item: &Value) -> Result<(String, Value), String> {
    match item {
        Value::Object(_) => {
            Err("associative list without keys has an element that's a map type".into())
        }
        Value::Array(_) => Err("not supported: associative list with lists as elements".into()),
        Value::Null => {
            Err("associative list without keys has an element that's an explicit null".into())
        }
        other => Ok((super::fieldset::set_element_key(other), other.clone())),
    }
}

/// `validateScalar` (validate.go:78-116).
fn scalar(kind: ScalarKind, v: &Value, path: &str, errs: &mut Vec<String>) {
    if v.is_null() {
        return;
    }
    match kind {
        ScalarKind::Numeric if !v.is_number() => err(
            errs,
            path,
            format!("expected numeric (int or float), got {}", go_type(v)),
        ),
        ScalarKind::String if !v.is_string() => err(
            errs,
            path,
            format!("expected string, got {}", go_sharp_v(v)),
        ),
        ScalarKind::Boolean if !v.is_boolean() => {
            err(errs, path, format!("expected boolean, got {}", go_v(v)))
        }
        ScalarKind::Untyped if v.is_array() || v.is_object() => {
            err(errs, path, format!("expected any scalar, got {}", go_v(v)))
        }
        _ => {}
    }
}
