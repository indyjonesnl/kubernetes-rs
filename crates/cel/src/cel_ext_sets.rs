//! The CEL `ext.Sets` library: `sets.contains`, `sets.equivalent`,
//! `sets.intersects`.
//!
//! Ported from cel-go `ext/sets.go` (`setsContains`, `setsEquivalent`,
//! `setsIntersects`), enabled by apiserver `pkg/cel/environment/base.go:78-82`
//! (`ext.Sets()`, 1.29+). Elements compare with CEL equality (`Value`'s
//! `PartialEq`, which treats int/uint/double numerics as equal across types,
//! as cel-go's `Equal` does).

use cel::{Context, ExecutionError, Value};

type R = Result<Value, ExecutionError>;

fn list<'a>(name: &str, v: &'a Value) -> Result<&'a [Value], ExecutionError> {
    match v {
        Value::List(l) => Ok(l.as_slice()),
        _ => Err(ExecutionError::function_error(
            name,
            "no such overload".to_string(),
        )),
    }
}

/// `setsContains`: every element of `sub` is in `list` (an empty `sub` is
/// contained, sets.go "contains returns true if ... empty").
fn contains(list: &[Value], sub: &[Value]) -> bool {
    sub.iter().all(|s| list.iter().any(|l| l == s))
}

/// `setsIntersects`: at least one element is in both lists (an empty list
/// intersects nothing).
fn intersects(a: &[Value], b: &[Value]) -> bool {
    a.iter().any(|x| b.iter().any(|y| x == y))
}

/// Register the three functions; the checker declares them in
/// `cel-checker/src/table.rs` `sets()`.
pub fn register(ctx: &mut Context<'_, '_>) {
    crate::cel_struct::add_function(ctx, "sets.contains", |a: Value, b: Value| -> R {
        Ok(Value::Bool(contains(
            list("sets.contains", &a)?,
            list("sets.contains", &b)?,
        )))
    });
    crate::cel_struct::add_function(ctx, "sets.equivalent", |a: Value, b: Value| -> R {
        let (a, b) = (list("sets.equivalent", &a)?, list("sets.equivalent", &b)?);
        Ok(Value::Bool(contains(a, b) && contains(b, a)))
    });
    crate::cel_struct::add_function(ctx, "sets.intersects", |a: Value, b: Value| -> R {
        Ok(Value::Bool(intersects(
            list("sets.intersects", &a)?,
            list("sets.intersects", &b)?,
        )))
    });
}
