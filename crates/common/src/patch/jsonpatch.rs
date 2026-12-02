//! RFC 6902 JSON Patch, ported from `gopkg.in/evanphx/json-patch.v4` (the
//! library the apiserver's `jsonPatcher.applyJSPatch` calls,
//! apiserver/pkg/endpoints/handlers/patch.go:403-416): `DecodePatch`,
//! `Patch.Apply` and the `add`/`remove`/`replace`/`move`/`copy`/`test`
//! operations of patch.go, with the library's quirks kept on purpose:
//!
//! * `findObject` (patch.go:315): a path without a `/` (including `""`) names
//!   no container, so `add`/`remove`/`move`/`copy` on `""` fail; only
//!   `replace` and `test` special-case `""`. Missing or `null` intermediate
//!   nodes, and scalar ones, name no container either.
//! * `replace` of a missing *object* key succeeds and creates it (`partialDoc.get`
//!   returns no error for a missing key, patch.go:342-345, :585-596).
//! * `move`/`copy` from a missing object key read a nil node: `move` then
//!   fails in `remove`, `copy` adds `null`.
//! * negative array indices count from the end (`SupportNegativeIndices`).
//! * `add` without `value` (or with `null`) adds `null`.
//!
//! All error text is the library's; the handler turns every `Apply` error
//! into one 422 whatever the text, and a decode error into a 400.

use super::PatchError;
use serde_json::{Map, Value};

fn op_err(msg: String) -> PatchError {
    PatchError::OperationFailed(msg)
}

fn go_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// `rfc6901Decoder`: `~1` to `/`, then `~0` to `~`.
fn decode_key(k: &str) -> String {
    k.replace("~1", "/").replace("~0", "~")
}

fn atoi(key: &str) -> Result<i64, String> {
    key.parse::<i64>()
        .map_err(|_| format!("strconv.Atoi: parsing {key:?}: invalid syntax"))
}

fn invalid_index(idx: i64) -> String {
    format!("Unable to access invalid index: {idx}: invalid index referenced")
}

/// `partialArray.get` / `set`: resolve `key` against an existing element.
fn existing_index(len: usize, key: &str) -> Result<usize, String> {
    let mut idx = atoi(key)?;
    let len_i = len as i64;
    if idx < 0 {
        if idx < -len_i {
            return Err(invalid_index(idx));
        }
        idx += len_i;
    }
    if idx >= len_i {
        return Err(invalid_index(idx));
    }
    Ok(idx as usize)
}

/// `partialArray.add`.
fn add_to_array(a: &mut Vec<Value>, key: &str, val: Value) -> Result<(), String> {
    if key == "-" {
        a.push(val);
        return Ok(());
    }
    let mut idx =
        atoi(key).map_err(|e| format!("value was not a proper array index: '{key}': {e}"))?;
    let sz = a.len() as i64 + 1;
    if idx >= sz {
        return Err(invalid_index(idx));
    }
    if idx < 0 {
        if idx < -sz {
            return Err(invalid_index(idx));
        }
        idx += sz;
    }
    a.insert(idx as usize, val);
    Ok(())
}

/// `partialArray.remove`.
fn remove_from_array(a: &mut Vec<Value>, key: &str) -> Result<(), String> {
    let mut idx = atoi(key)?;
    let len = a.len() as i64;
    if idx >= len {
        return Err(invalid_index(idx));
    }
    if idx < 0 {
        if idx < -len {
            return Err(invalid_index(idx));
        }
        idx += len;
    }
    a.remove(idx as usize);
    Ok(())
}

/// `container.add`.
fn c_add(c: &mut Value, key: String, val: Value) -> Result<(), String> {
    match c {
        Value::Object(m) => {
            m.insert(key, val);
            Ok(())
        }
        Value::Array(a) => add_to_array(a, &key, val),
        _ => unreachable!("find_object returns objects and arrays"),
    }
}

/// `container.remove`.
fn c_remove(c: &mut Value, key: &str) -> Result<(), String> {
    match c {
        Value::Object(m) => m
            .remove(key)
            .map(|_| ())
            .ok_or_else(|| format!("Unable to remove nonexistent key: {key}: missing value")),
        Value::Array(a) => remove_from_array(a, key),
        _ => unreachable!(),
    }
}

/// `container.get`: a missing object key is a nil node and no error; an
/// array index out of range is an error. A nil and a `null` node read alike.
fn c_get(c: &Value, key: &str) -> Result<Value, String> {
    match c {
        Value::Object(m) => Ok(m.get(key).cloned().unwrap_or(Value::Null)),
        Value::Array(a) => existing_index(a.len(), key).map(|i| a[i].clone()),
        _ => unreachable!(),
    }
}

/// `container.set` (only after a successful `get`).
fn c_set(c: &mut Value, key: String, val: Value) -> Result<(), String> {
    match c {
        Value::Object(m) => {
            m.insert(key, val);
            Ok(())
        }
        Value::Array(a) => {
            let mut idx = atoi(&key)?;
            let len = a.len() as i64;
            if idx < 0 {
                if idx < -len {
                    return Err(invalid_index(idx));
                }
                idx += len;
            }
            a[idx as usize] = val;
            Ok(())
        }
        _ => unreachable!(),
    }
}

/// `findObject` (patch.go:315-352): the container holding `path`'s last
/// segment, and that (decoded) segment.
fn find_object<'a>(root: &'a mut Value, path: &str) -> Option<(&'a mut Value, String)> {
    let split: Vec<&str> = path.split('/').collect();
    if split.len() < 2 {
        return None;
    }
    let (key, parts) = split.split_last().expect("non-empty");
    let mut cur = root;
    for part in &parts[1..] {
        let k = decode_key(part);
        let next = match cur {
            Value::Object(m) => m.get_mut(&k)?,
            Value::Array(a) => {
                let i = existing_index(a.len(), &k).ok()?;
                &mut a[i]
            }
            _ => return None,
        };
        // A null or scalar node cannot be a container.
        if !matches!(next, Value::Object(_) | Value::Array(_)) {
            return None;
        }
        cur = next;
    }
    Some((cur, decode_key(key)))
}

struct Op<'a>(Option<&'a Map<String, Value>>);

impl Op<'_> {
    fn kind(&self) -> String {
        match self.0.and_then(|m| m.get("op")) {
            Some(Value::String(s)) => s.clone(),
            _ => "unknown".to_string(),
        }
    }

    fn string_field(&self, name: &str, missing: &str) -> Result<String, String> {
        match self.0.and_then(|m| m.get(name)) {
            None | Some(Value::Null) => Err(missing.to_string()),
            Some(Value::String(s)) => Ok(s.clone()),
            Some(o) => Err(format!(
                "json: cannot unmarshal {} into Go value of type string",
                go_type_name(o)
            )),
        }
    }

    fn path(&self) -> Result<String, String> {
        self.string_field("path", "operation missing path field: missing value")
    }

    fn from(&self) -> Result<String, String> {
        self.string_field("from", "operation, missing from field: missing value")
    }

    /// `Operation.value()`: `None` without a `value` member; a present
    /// `null` is a lazy node with no raw bytes (`Some(Null)`).
    fn value(&self) -> Option<Value> {
        self.0.and_then(|m| m.get("value")).cloned()
    }
}

/// Structural equality of `lazyNode.equal` for decoded documents. Scalars
/// compare by their JSON text, as the library compares raw bytes.
fn equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|o| equal(v, o)))
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| equal(p, q))
        }
        (Value::Object(_) | Value::Array(_), _) | (_, Value::Object(_) | Value::Array(_)) => false,
        _ => a == b,
    }
}

fn apply_op(doc: &mut Value, op: &Op) -> Result<(), String> {
    match op.kind().as_str() {
        "add" => {
            let path = op
                .path()
                .map_err(|_| "add operation failed to decode path: missing value".to_string())?;
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!(
                    "add operation does not apply: doc is missing path: \"{path}\": missing value"
                ));
            };
            c_add(con, key, op.value().unwrap_or(Value::Null))
                .map_err(|e| format!("error in add for path: '{path}': {e}"))
        }
        "remove" => {
            let path = op
                .path()
                .map_err(|_| "remove operation failed to decode path: missing value".to_string())?;
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!("remove operation does not apply: doc is missing path: \"{path}\": missing value"));
            };
            c_remove(con, &key).map_err(|e| format!("error in remove for path: '{path}': {e}"))
        }
        "replace" => {
            let path = op
                .path()
                .map_err(|e| format!("replace operation failed to decode path: {e}"))?;
            if path.is_empty() {
                let val = op.value().unwrap_or(Value::Null);
                if !matches!(val, Value::Object(_) | Value::Array(_)) {
                    return Err(
                        "replace operation value must be object or array: %!w(<nil>)".to_string(),
                    );
                }
                *doc = val;
                return Ok(());
            }
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!(
                    "replace operation does not apply: doc is missing path: {path}: missing value"
                ));
            };
            c_get(con, &key).map_err(|_| {
                format!(
                    "replace operation does not apply: doc is missing key: {path}: missing value"
                )
            })?;
            c_set(con, key, op.value().unwrap_or(Value::Null))
                .map_err(|e| format!("error in remove for path: '{path}': {e}"))
        }
        "move" => {
            let from = op
                .from()
                .map_err(|e| format!("move operation failed to decode from: {e}"))?;
            let val = {
                let Some((con, key)) = find_object(doc, &from) else {
                    return Err(format!("move operation does not apply: doc is missing from path: {from}: missing value"));
                };
                let val = c_get(con, &key)
                    .map_err(|e| format!("error in move for path: '{key}': {e}"))?;
                c_remove(con, &key).map_err(|e| format!("error in move for path: '{key}': {e}"))?;
                val
            };
            let path = op
                .path()
                .map_err(|e| format!("move operation failed to decode path: {e}"))?;
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!("move operation does not apply: doc is missing destination path: {path}: missing value"));
            };
            c_add(con, key, val).map_err(|e| format!("error in move for path: '{path}': {e}"))
        }
        "test" => {
            let path = op
                .path()
                .map_err(|e| format!("test operation failed to decode path: {e}"))?;
            let want = op.value();
            if path.is_empty() {
                // `self.equal(op.value())` with no value dereferences nil in
                // the library; a failed test is the closest outcome.
                return match want {
                    Some(w) if equal(doc, &w) => Ok(()),
                    _ => Err(format!("testing value {path} failed: test failed")),
                };
            }
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!(
                    "test operation does not apply: is missing path: {path}: missing value"
                ));
            };
            let val =
                c_get(con, &key).map_err(|e| format!("error in test for path: '{path}': {e}"))?;
            let failed = || format!("testing value {path} failed: test failed");
            if val.is_null() {
                // nil node: passes only for a missing value or an explicit null.
                return match want {
                    None | Some(Value::Null) => Ok(()),
                    _ => Err(failed()),
                };
            }
            match want {
                Some(w) if equal(&val, &w) => Ok(()),
                _ => Err(failed()),
            }
        }
        "copy" => {
            let from = op
                .from()
                .map_err(|e| format!("copy operation failed to decode from: {e}"))?;
            let val = {
                let Some((con, key)) = find_object(doc, &from) else {
                    return Err(format!("copy operation does not apply: doc is missing from path: {from}: missing value"));
                };
                c_get(con, &key).map_err(|e| format!("error in copy for from: '{from}': {e}"))?
            };
            let path = op
                .path()
                .map_err(|_| "copy operation failed to decode path: missing value".to_string())?;
            let Some((con, key)) = find_object(doc, &path) else {
                return Err(format!("copy operation does not apply: doc is missing destination path: {path}: missing value"));
            };
            c_add(con, key, val).map_err(|e| format!("error while adding value during copy: {e}"))
        }
        other => Err(format!("Unexpected kind: {other}")),
    }
}

/// `jsonpatch.DecodePatch` then `Patch.Apply`, with the operation-count
/// check of the handler between them (patch.go:403-412).
pub fn apply(original: &Value, patch: &Value, max_ops: usize) -> Result<Value, PatchError> {
    let ops: Vec<Op> = match patch {
        // `null` decodes to a nil Patch: no operations.
        Value::Null => Vec::new(),
        Value::Array(a) => {
            let mut v = Vec::with_capacity(a.len());
            for o in a {
                match o {
                    Value::Object(m) => v.push(Op(Some(m))),
                    Value::Null => v.push(Op(None)),
                    other => {
                        return Err(PatchError::DecodeFailed(format!(
                            "json: cannot unmarshal {} into Go value of type jsonpatch.Operation",
                            go_type_name(other)
                        )))
                    }
                }
            }
            v
        }
        other => {
            return Err(PatchError::DecodeFailed(format!(
                "json: cannot unmarshal {} into Go value of type jsonpatch.Patch",
                go_type_name(other)
            )))
        }
    };
    if ops.len() > max_ops {
        return Err(PatchError::RequestEntityTooLarge(format!(
            "The allowed maximum operations in a JSON patch is {max_ops}, got {}",
            ops.len()
        )));
    }
    if !matches!(original, Value::Object(_) | Value::Array(_)) {
        return Err(op_err(
            "json: cannot unmarshal into Go value of type jsonpatch.partialDoc".to_string(),
        ));
    }
    let mut doc = original.clone();
    for op in &ops {
        apply_op(&mut doc, op).map_err(op_err)?;
    }
    Ok(doc)
}
