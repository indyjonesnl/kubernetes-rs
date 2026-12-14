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
        if !matches!(next, Value::Object(_) | Value::Array(_)) || lazy_raw(next).is_some() {
            return None;
        }
        cur = next;
    }
    Some((cur, decode_key(key)))
}

/// Member name of a lazy scalar node: the document node a value inserted by
/// `add`/`replace`/`copy`/`move` becomes. Upstream's `lazyNode` keeps the raw
/// bytes of such a value, and a later `test` compares them
/// (patch.go:182-190), so the raw text must survive until the patch is done.
const LAZY_KEY: &str = "\u{1}raw";

fn lazy_scalar(raw: &str) -> Value {
    let mut m = Map::new();
    m.insert(LAZY_KEY.to_string(), Value::String(raw.to_string()));
    Value::Object(m)
}

/// The raw text of a lazy scalar node.
fn lazy_raw(v: &Value) -> Option<&str> {
    match v {
        Value::Object(m) if m.len() == 1 => m.get(LAZY_KEY).and_then(Value::as_str),
        _ => None,
    }
}

/// A raw JSON value as a document node: containers are split into their
/// members, scalars keep their text; `null` is a nil node.
fn lazy_from_raw(raw: &str) -> Value {
    let raw = raw.trim();
    match raw.as_bytes().first() {
        Some(b'{') => match rawjson::split_object(raw) {
            Some(members) => Value::Object(
                members
                    .into_iter()
                    .map(|(k, v)| (k, lazy_from_raw(v)))
                    .collect(),
            ),
            None => serde_json::from_str(raw).unwrap_or(Value::Null),
        },
        Some(b'[') => match rawjson::split_array(raw) {
            Some(items) => Value::Array(items.into_iter().map(lazy_from_raw).collect()),
            None => serde_json::from_str(raw).unwrap_or(Value::Null),
        },
        _ if raw == "null" => Value::Null,
        _ => lazy_scalar(raw),
    }
}

/// Decode the lazy scalar nodes back to plain values: the patched document
/// the handler goes on with.
fn finish(v: &mut Value) {
    if let Some(raw) = lazy_raw(v) {
        *v = serde_json::from_str(raw).unwrap_or(Value::Null);
        return;
    }
    match v {
        Value::Object(m) => m.values_mut().for_each(finish),
        Value::Array(a) => a.iter_mut().for_each(finish),
        _ => {}
    }
}

/// One decoded operation, plus the raw JSON text of its `value` member when
/// the request body is available (`Operation.value()` is a `lazyNode` over the
/// raw bytes upstream, and `test` compares those bytes for scalars).
struct Op<'a>(Option<&'a Map<String, Value>>, Option<&'a str>);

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

    /// `value()` as a document node that keeps the raw text of its scalars
    /// (see [`LAZY_KEY`]); the decoded value without a request body.
    fn node_value(&self) -> Option<Value> {
        match (self.1, self.value()) {
            (Some(raw), Some(_)) => Some(lazy_from_raw(raw)),
            (_, v) => v,
        }
    }

    /// `value()` equals the document node `doc`: raw-bytes equality for
    /// scalars when the request body is known, structural otherwise.
    fn value_equals(&self, doc: &Value) -> bool {
        match (self.1, self.value()) {
            (Some(raw), Some(_)) => equal_raw(doc, raw),
            (None, Some(w)) => equal(doc, &w),
            _ => false,
        }
    }
}

/// Structural equality of `lazyNode.equal` for two decoded documents (a
/// value added earlier in the same patch has no raw text of its own here).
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

/// `lazyNode.equal` (json-patch.v4 patch.go:182-190 and the `tryDoc` /
/// `tryAry` recursion): objects and arrays compare structurally, a scalar
/// compares the *compacted raw bytes* of both sides. The document side is the
/// Go-marshaled object the apiserver feeds in (`go_marshal_scalar`); the patch
/// side is the text of the request body, so `"\u0061"` is not `"a"` and `1e0`
/// is not `1`.
fn equal_raw(doc: &Value, raw: &str) -> bool {
    let raw = raw.trim();
    // A node an earlier operation inserted still holds its raw bytes.
    if let Some(have) = lazy_raw(doc) {
        return !matches!(raw.as_bytes().first(), Some(b'{' | b'['))
            && !raw.is_empty()
            && have.trim() == raw;
    }
    match raw.as_bytes().first() {
        Some(b'{') => {
            let (Value::Object(m), Some(members)) = (doc, rawjson::split_object(raw)) else {
                return false;
            };
            m.len() == members.len()
                && members
                    .iter()
                    .all(|(k, v)| m.get(k).is_some_and(|d| equal_raw(d, v)))
        }
        Some(b'[') => {
            let (Value::Array(a), Some(items)) = (doc, rawjson::split_array(raw)) else {
                return false;
            };
            a.len() == items.len() && a.iter().zip(&items).all(|(d, r)| equal_raw(d, r))
        }
        _ => match doc {
            Value::Object(_) | Value::Array(_) => false,
            scalar => rawjson::go_marshal_scalar(scalar) == raw,
        },
    }
}

/// Minimal raw-JSON helpers: splitting a container into the raw text of its
/// members (the library's `lazyNode`s) and Go's `encoding/json` rendering of
/// a scalar.
mod rawjson {
    use serde_json::Value;
    use std::collections::HashMap;

    /// The raw text of each top-level element of a JSON array.
    pub fn split_array_str(raw: &str) -> Option<Vec<&str>> {
        split_array(raw)
    }

    pub fn split_array(raw: &str) -> Option<Vec<&str>> {
        let inner = raw.trim().strip_prefix('[')?.strip_suffix(']')?;
        split_top_level(inner)
    }

    /// The raw member texts of a JSON object (a repeated key keeps the last
    /// value, as the `map[string]*lazyNode` decode does).
    pub fn split_object(raw: &str) -> Option<HashMap<String, &str>> {
        let inner = raw.trim().strip_prefix('{')?.strip_suffix('}')?;
        let mut out = HashMap::new();
        for member in split_top_level(inner)? {
            let colon = key_end(member)?;
            let key: String = serde_json::from_str(member[..colon].trim()).ok()?;
            out.insert(key, member[colon + 1..].trim());
        }
        Some(out)
    }

    /// The byte index of the `:` that follows the leading string key.
    fn key_end(member: &str) -> Option<usize> {
        let b = member.as_bytes();
        let start = member.find('"')?;
        let mut i = start + 1;
        while i < b.len() {
            match b[i] {
                b'\\' => i += 2,
                b'"' => return member[i + 1..].find(':').map(|c| i + 1 + c),
                _ => i += 1,
            }
        }
        None
    }

    /// Split on commas at nesting depth zero, outside strings.
    fn split_top_level(inner: &str) -> Option<Vec<&str>> {
        if inner.trim().is_empty() {
            return Some(Vec::new());
        }
        let b = inner.as_bytes();
        let (mut depth, mut start, mut i) = (0i32, 0usize, 0usize);
        let mut out = Vec::new();
        while i < b.len() {
            match b[i] {
                b'"' => {
                    i += 1;
                    while i < b.len() && b[i] != b'"' {
                        if b[i] == b'\\' {
                            i += 1;
                        }
                        i += 1;
                    }
                }
                b'{' | b'[' => depth += 1,
                b'}' | b']' => depth -= 1,
                b',' if depth == 0 => {
                    out.push(inner[start..i].trim());
                    start = i + 1;
                }
                _ => {}
            }
            i += 1;
        }
        out.push(inner[start..].trim());
        (depth == 0).then_some(out)
    }

    /// `encoding/json` marshal of a scalar: HTML-safe string escaping
    /// (`<`, `>`, `&`, U+2028/9 as `\u00XX`), `strconv` float formatting.
    pub fn go_marshal_scalar(v: &Value) -> String {
        match v {
            Value::Null => "null".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
                (Some(i), _, _) => i.to_string(),
                (_, Some(u), _) => u.to_string(),
                (_, _, Some(f)) => go_float(f),
                _ => n.to_string(),
            },
            Value::String(s) => go_string(s),
            other => other.to_string(),
        }
    }

    fn go_string(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('"');
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{8}' => out.push_str("\\b"),
                '\u{c}' => out.push_str("\\f"),
                c if (c as u32) < 0x20
                    || matches!(c, '<' | '>' | '&' | '\u{2028}' | '\u{2029}') =>
                {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                }
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    /// `floatEncoder`: `'f'` unless the exponent is below -6 or at least 21,
    /// then `'e'` with a single-digit exponent trimmed (`1e-07` -> `1e-7`).
    fn go_float(f: f64) -> String {
        let abs = f.abs();
        if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
            let e = format!("{f:e}");
            let (mant, exp) = e.split_once('e').unwrap_or((&e, "0"));
            let exp: i32 = exp.parse().unwrap_or(0);
            format!("{mant}e{}{}", if exp < 0 { "-" } else { "+" }, exp.abs())
        } else {
            format!("{f}")
        }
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
            c_add(con, key, op.node_value().unwrap_or(Value::Null))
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
                *doc = op.node_value().unwrap_or(val);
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
            c_set(con, key, op.node_value().unwrap_or(Value::Null))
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
                return if op.value_equals(doc) {
                    Ok(())
                } else {
                    Err(format!("testing value {path} failed: test failed"))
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
            if op.value_equals(&val) {
                Ok(())
            } else {
                Err(failed())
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
    apply_with_raw(original, patch, None, max_ops)
}

/// [`apply`] with the request body's raw text, so that `test` compares
/// scalars by their raw bytes as the library does.
pub fn apply_with_raw(
    original: &Value,
    patch: &Value,
    raw_body: Option<&str>,
    max_ops: usize,
) -> Result<Value, PatchError> {
    // The raw text of each operation's `value` member, aligned with `patch`.
    let raw_values: Vec<Option<&str>> = match (patch, raw_body.and_then(rawjson::split_array_str)) {
        (Value::Array(a), Some(items)) if items.len() == a.len() => items
            .into_iter()
            .map(|item| rawjson::split_object(item).and_then(|m| m.get("value").copied()))
            .collect(),
        _ => Vec::new(),
    };
    let raw_at = |i: usize| raw_values.get(i).copied().flatten();
    let ops: Vec<Op> = match patch {
        // `null` decodes to a nil Patch: no operations.
        Value::Null => Vec::new(),
        Value::Array(a) => {
            let mut v = Vec::with_capacity(a.len());
            for (i, o) in a.iter().enumerate() {
                match o {
                    Value::Object(m) => v.push(Op(Some(m), raw_at(i))),
                    Value::Null => v.push(Op(None, None)),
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
    finish(&mut doc);
    Ok(doc)
}
