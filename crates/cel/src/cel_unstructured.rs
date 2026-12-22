//! The behaviour of the values `UnstructuredToVal` builds
//! (`apiserver/pkg/cel/common/valuesunstructured.go`, release-1.35) that a
//! plain [`Value`] does not have: lists of `x-kubernetes-list-type` `set` /
//! `map`, and members that hold an [`ErrorValue`].
//!
//! A [`Value`] carries no type, so [`Shape`] says which schema an expression's
//! value came from. Upstream the receiver of a call decides its semantics
//! (`lhs.Equal(rhs)`): a value with a schema is an `unstructuredList` /
//! `unstructuredMap`, anything else (a literal, a macro result) is a cel-go
//! list or map, whose `Equal` / `Contains` only look for `False` / `True`.
//!
//! One deviation: map-list keys are read by their property names. Upstream
//! looks up the CEL-escaped name in the raw object, so a key that needs
//! escaping is never found and all elements share one key.

use crate::cel::ErrorValue;
use cel::common::ast::operators;
use cel::objects::Key;
use cel::{ExecutionError, Value};
use kubernetes_rs_resources::crd::{
    JSONSchemaProps, JSONSchemaPropsOrArray, JSONSchemaPropsOrBool,
};
use std::collections::HashMap;
use std::sync::Arc;

/// Where a value comes from.
#[derive(Debug, Clone)]
pub(crate) enum Shape<'s> {
    /// Not a value with a schema.
    Plain,
    /// The `UnstructuredToVal` value of this schema.
    Schema(&'s JSONSchemaProps),
    /// A list literal of values of these shapes.
    Items(Vec<Shape<'s>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListType {
    Atomic,
    Set,
    Map,
}

fn type_of(s: &JSONSchemaProps) -> &str {
    s.type_.as_deref().unwrap_or("")
}

fn list_type(s: &JSONSchemaProps) -> Option<ListType> {
    (type_of(s) == "array").then_some(match s.x_kubernetes_list_type.as_deref() {
        Some("set") => ListType::Set,
        Some("map") => ListType::Map,
        _ => ListType::Atomic,
    })
}

fn items(s: &JSONSchemaProps) -> Option<&JSONSchemaProps> {
    match s.items.as_deref() {
        Some(JSONSchemaPropsOrArray::Schema(s)) => Some(s),
        _ => None,
    }
}

fn additional(s: &JSONSchemaProps) -> Option<&JSONSchemaProps> {
    match s.additional_properties.as_deref() {
        Some(JSONSchemaPropsOrBool::Schema(s)) => Some(s),
        _ => None,
    }
}

/// Whether a list anywhere below `s` is a `set` or `map` list.
pub(crate) fn has_list_types(s: &JSONSchemaProps) -> bool {
    matches!(list_type(s), Some(ListType::Set | ListType::Map))
        || items(s).is_some_and(has_list_types)
        || additional(s).is_some_and(has_list_types)
        || s.properties
            .as_ref()
            .is_some_and(|p| p.values().any(has_list_types))
}

impl<'s> Shape<'s> {
    fn of(s: Option<&'s JSONSchemaProps>) -> Self {
        s.map_or(Shape::Plain, Shape::Schema)
    }

    /// The shape of an element.
    pub(crate) fn item(&self) -> Shape<'s> {
        match self {
            Shape::Schema(s) => Shape::of(items(s)),
            Shape::Items(v) => v.first().cloned().unwrap_or(Shape::Plain),
            Shape::Plain => Shape::Plain,
        }
    }

    /// The shape of the member `name`.
    pub(crate) fn member(&self, name: &str) -> Shape<'s> {
        match self {
            Shape::Schema(s) => Shape::of(match &s.properties {
                Some(p) => p.get(name),
                None => additional(s),
            }),
            _ => Shape::Plain,
        }
    }

    /// Whether this is a list with a schema (an `unstructuredList`).
    pub(crate) fn is_schema_list(&self) -> bool {
        matches!(self, Shape::Schema(s) if list_type(s).is_some())
    }

    /// Whether calls over this value differ from calls over a plain one even
    /// when nothing below it is an error.
    pub(crate) fn has_list_types(&self) -> bool {
        match self {
            Shape::Plain => false,
            Shape::Schema(s) => has_list_types(s),
            Shape::Items(v) => v.iter().any(Shape::has_list_types),
        }
    }

    fn list_type(&self) -> Option<ListType> {
        match self {
            Shape::Schema(s) => list_type(s),
            _ => None,
        }
    }
}

type Eq = Result<bool, ExecutionError>;

fn no_overload(function: &str) -> ExecutionError {
    ExecutionError::function_error("unstructured", format!("no such overload: {function}"))
}

/// `a.Equal(b)`, `a` of shape `shape`.
pub(crate) fn equal(a: &Value, b: &Value, shape: &Shape) -> Eq {
    if let Some(err) = ErrorValue::of(a) {
        return Err(err.clone());
    }
    let unstructured_container =
        matches!(shape, Shape::Schema(s) if matches!(type_of(s), "array" | "object"));
    if let Some(err) = ErrorValue::of(b) {
        // `MaybeNoSuchOverloadErr(other)` against a cel-go scalar's `False`
        return if unstructured_container {
            Err(err.clone())
        } else {
            Ok(false)
        };
    }
    match (a, b) {
        (Value::List(a), Value::List(b)) => {
            if a.len() != b.len() {
                return Ok(false);
            }
            match (shape.list_type(), shape) {
                (Some(ListType::Set), _) => Ok(set_equal(a, b, &shape.item())),
                (Some(ListType::Map), Shape::Schema(s)) => map_list_equal(a, b, s, &shape.item()),
                (Some(_), _) => {
                    let item = shape.item();
                    all_equal(a.iter().zip(b.iter()).map(|(x, y)| equal(x, y, &item)))
                }
                (None, Shape::Items(shapes)) => Ok(no_false(
                    a.iter()
                        .zip(b.iter())
                        .zip(shapes)
                        .map(|((x, y), s)| equal(x, y, s)),
                )),
                (None, _) => Ok(no_false(
                    a.iter()
                        .zip(b.iter())
                        .map(|(x, y)| equal(x, y, &Shape::Plain)),
                )),
            }
        }
        (Value::Map(a), Value::Map(b)) => {
            if a.map.len() != b.map.len() {
                return Ok(false);
            }
            let mut members = Vec::with_capacity(a.map.len());
            for (k, x) in a.map.iter() {
                let Some(y) = b.map.get(k) else {
                    return Ok(false);
                };
                let member = match k {
                    Key::String(k) => shape.member(k),
                    _ => Shape::Plain,
                };
                members.push(equal(x, y, &member));
            }
            if unstructured_container {
                all_equal(members.into_iter())
            } else {
                Ok(no_false(members.into_iter()))
            }
        }
        _ if unstructured_container => Err(no_overload("_==_")),
        _ => Ok(a == b),
    }
}

/// `unstructuredList.Equal`: the first member that is not equal decides.
fn all_equal(mut members: impl Iterator<Item = Eq>) -> Eq {
    members.find(|m| !matches!(m, Ok(true))).unwrap_or(Ok(true))
}

/// cel-go `baseList.Equal`: only `False` decides.
fn no_false(mut members: impl Iterator<Item = Eq>) -> bool {
    !members.any(|m| matches!(m, Ok(false)))
}

/// Whether the converted value of a member equals the raw value it came from,
/// which is what `unstructuredSetList` keys its set with: a formatted string
/// becomes a time, duration or bytes, and a whole `number` was an `int64`.
fn is_raw(v: &Value, item: &Shape) -> bool {
    let Shape::Schema(s) = item else {
        return true;
    };
    match (type_of(s), v) {
        ("string", _) => !matches!(
            s.format.as_deref(),
            Some("duration" | "date" | "date-time" | "byte")
        ),
        ("number", Value::Float(f)) => f.fract() != 0.0,
        _ => true,
    }
}

/// `unstructuredSetList.Equal` for lists of one size: every element of `b` is
/// one of `a`'s raw values. Nothing is converted, so nothing errs.
fn set_equal(a: &[Value], b: &[Value], item: &Shape) -> bool {
    b.iter().all(|y| set_has(a, y, item))
}

fn set_has(set: &[Value], v: &Value, item: &Shape) -> bool {
    ErrorValue::of(v).is_none()
        && set
            .iter()
            .any(|x| ErrorValue::of(x).is_none() && is_raw(x, item) && x == v)
}

/// `toMapKey`: the raw key properties of an object element.
fn map_key(v: &Value, schema: &JSONSchemaProps) -> Option<Vec<Option<Value>>> {
    let Value::Map(m) = v else {
        return None;
    };
    Some(
        schema
            .x_kubernetes_list_map_keys
            .iter()
            .flatten()
            .map(|p| m.map.get(&Key::String(Arc::new(p.clone()))).cloned())
            .collect(),
    )
}

/// The position of each key in `list`; the last duplicate wins.
fn key_index(list: &[Value], schema: &JSONSchemaProps) -> Vec<(Vec<Option<Value>>, usize)> {
    let mut index: Vec<(Vec<Option<Value>>, usize)> = Vec::with_capacity(list.len());
    for (i, v) in list.iter().enumerate() {
        if let Some(key) = map_key(v, schema) {
            match index.iter_mut().find(|(k, _)| *k == key) {
                Some(entry) => entry.1 = i,
                None => index.push((key, i)),
            }
        }
    }
    index
}

fn position(
    index: &[(Vec<Option<Value>>, usize)],
    v: &Value,
    s: &JSONSchemaProps,
) -> Option<usize> {
    let key = map_key(v, s)?;
    index.iter().find(|(k, _)| *k == key).map(|(_, i)| *i)
}

/// `unstructuredMapList.Equal` for lists of one size: each element of `b` is
/// matched by key, and the element of `a` must equal it.
fn map_list_equal(a: &[Value], b: &[Value], s: &JSONSchemaProps, item: &Shape) -> Eq {
    let index = key_index(a, s);
    all_equal(b.iter().map(|y| match position(&index, y, s) {
        Some(i) => equal(&a[i], y, item),
        None => Ok(false),
    }))
}

/// `list.Contains(needle)`.
fn contains(list: &[Value], needle: &Value, shape: &Shape) -> Eq {
    let item = shape.item();
    let mut first_err = None;
    for element in list {
        match equal(element, needle, &item) {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(err) => {
                first_err.get_or_insert(err);
            }
        }
    }
    match first_err {
        Some(err) if shape.is_schema_list() => Err(err),
        _ => Ok(false),
    }
}

/// `unstructuredSetList.Add` / `unstructuredMapList.Add`: `a + b` for a `set`
/// or `map` list `a`; `None` for every other list.
pub(crate) fn add(a: &[Value], b: &[Value], shape: &Shape) -> Option<Value> {
    let mut out = a.to_vec();
    match (shape.list_type()?, shape) {
        (ListType::Set, _) => {
            let item = shape.item();
            for y in b {
                if !set_has(&out, y, &item) {
                    out.push(y.clone());
                }
            }
        }
        (ListType::Map, Shape::Schema(s)) => {
            let index = key_index(a, s);
            for y in b {
                match position(&index, y, s) {
                    Some(i) => out[i] = y.clone(),
                    None => out.push(y.clone()),
                }
            }
        }
        _ => return None,
    }
    Some(Value::List(Arc::new(out)))
}

/// cel-go `ext/sets.go` `setsContains`: every element of `sub` is in `list`.
fn sets_contains(list: &[Value], list_shape: &Shape, sub: &[Value]) -> Eq {
    for v in sub {
        if !contains(list, v, list_shape)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A call whose operands hold errors or `set` / `map` lists. `shapes` are those
/// of `vals`; `native` runs the call over the operands given to it.
pub(crate) fn call<E: From<ExecutionError>>(
    f: &str,
    vals: &[Value],
    shapes: &[Shape],
    native: impl Fn(&[Value]) -> Result<Value, E>,
) -> Result<Value, E> {
    let exec = |r: Eq| r.map(Value::Bool).map_err(E::from);
    match (f, vals) {
        (operators::EQUALS, [a, b]) => exec(equal(a, b, &shapes[0])),
        // `evalNe`: `types.Equal(l, r) != types.True`
        (operators::NOT_EQUALS, [a, b]) => {
            Ok(Value::Bool(!matches!(equal(a, b, &shapes[0]), Ok(true))))
        }
        (operators::IN, [needle, Value::List(list)]) => exec(contains(list, needle, &shapes[1])),
        (operators::IN, [Value::String(key), Value::Map(m)]) => {
            match m.map.get(&Key::String(key.clone())) {
                Some(v) => match ErrorValue::of(v) {
                    Some(err) => Err(err.clone().into()),
                    None => Ok(Value::Bool(true)),
                },
                None => Ok(Value::Bool(false)),
            }
        }
        (operators::ADD, [Value::List(a), Value::List(b)]) => match add(a, b, &shapes[0]) {
            Some(v) => Ok(v),
            None => native(vals),
        },
        ("sets.contains", [Value::List(a), Value::List(b)]) => {
            exec(sets_contains(a, &shapes[0], b))
        }
        ("sets.equivalent", [Value::List(a), Value::List(b)]) => {
            exec(match sets_contains(a, &shapes[0], b) {
                Ok(true) => sets_contains(b, &shapes[1], a),
                other => other,
            })
        }
        ("sets.intersects", [Value::List(a), Value::List(b)]) => Ok(Value::Bool(
            a.iter()
                .any(|x| matches!(contains(b, x, &shapes[1]), Ok(true))),
        )),
        ("indexOf" | "lastIndexOf", [Value::List(list), needle]) => {
            let item = shapes[0].item();
            let found = |x: &Value| matches!(equal(x, needle, &item), Ok(true));
            let at = if f == "indexOf" {
                list.iter().position(found)
            } else {
                list.iter().rposition(found)
            };
            Ok(Value::Int(at.map_or(-1, |i| i as i64)))
        }
        ("isSorted" | "sum" | "min" | "max" | "join", [Value::List(list), rest @ ..]) => {
            let Some((at, err)) = list
                .iter()
                .enumerate()
                .find_map(|(i, v)| ErrorValue::of(v).map(|e| (i, e.clone())))
            else {
                return native(vals);
            };
            // These have one overload per element type, picked by looking at
            // the first element.
            if at == 0 {
                let args = if rest.is_empty() {
                    "list"
                } else {
                    "list, string"
                };
                return Err(no_overload(&format!("{f}({args})")).into());
            }
            if f == "join" {
                let message = match &err {
                    ExecutionError::FunctionError { message, .. } => message.clone(),
                    other => other.to_string(),
                };
                return Err(ExecutionError::function_error(
                    "join",
                    format!("join: invalid input: {message}"),
                )
                .into());
            }
            // They iterate: what the elements before the error decide, stands.
            let mut head = vals.to_vec();
            head[0] = Value::List(Arc::new(list[..at].to_vec()));
            let before = native(&head)?;
            if f == "isSorted" && before == Value::Bool(false) {
                return Ok(before);
            }
            Err(err.into())
        }
        _ => native(vals).map_err(|e| {
            vals.iter()
                .find_map(ErrorValue::find)
                .map_or(e, |err| err.clone().into())
        }),
    }
}

/// The schemas of the activation variables, by name.
pub(crate) type Schemas = HashMap<String, Arc<JSONSchemaProps>>;
