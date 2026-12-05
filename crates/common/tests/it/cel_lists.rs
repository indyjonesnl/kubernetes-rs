//! `kubernetes.lists` (cel_lists.rs), evaluated through the public CEL entry
//! points. Ported from the cases in upstream `library/lists_test.go`.
//!
//! These live here, not in `src/cel_lists.rs`: the lib is built with
//! `test = false`, so a `#[cfg(test)]` module in `src` never runs.

use cel::Value;
use kubernetes_rs_common::cel_struct::{compile, execute_raw, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    execute_raw(&expr, &ctx)
}

#[test]
fn sum_int_double_and_empty() {
    assert_eq!(eval("[1, 2, 3, 4].sum()").unwrap(), Value::Int(10));
    assert_eq!(eval("[1.5, 2.5].sum()").unwrap(), Value::Float(4.0));
    // No static list type at runtime: an empty list sums to int zero.
    assert_eq!(eval("[].sum()").unwrap(), Value::Int(0));
}

#[test]
fn sum_overflow_and_bad_types_error() {
    assert!(eval("[18446744073709551615u, 1u].sum()").is_err());
    assert!(eval("[9223372036854775807, 1].sum()").is_err());
    assert!(eval("[duration('9223372036s'), duration('9223372036s')].sum()").is_err());
    assert!(eval("[1, 2.0].sum()").is_err());
    assert!(eval("[true].sum()").is_err());
}

#[test]
fn sum_durations_without_overflow() {
    assert_eq!(
        eval("[duration('1s'), duration('2s')].sum() == duration('3s')").unwrap(),
        Value::Bool(true)
    );
}

#[test]
fn is_sorted() {
    assert_eq!(eval("[1, 2, 3].isSorted()").unwrap(), Value::Bool(true));
    assert_eq!(eval("[2, 1].isSorted()").unwrap(), Value::Bool(false));
    assert_eq!(eval("[1].isSorted()").unwrap(), Value::Bool(true));
    assert_eq!(eval("[].isSorted()").unwrap(), Value::Bool(true));
    assert_eq!(eval("['a', 'b'].isSorted()").unwrap(), Value::Bool(true));
    assert_eq!(
        eval("[true, false].isSorted()").unwrap(),
        Value::Bool(false)
    );
    assert!(eval("[[1], [2]].isSorted()").is_err());
}

#[test]
fn min_and_max() {
    assert_eq!(eval("[3, 1, 2].min()").unwrap(), Value::Int(1));
    assert_eq!(eval("[3, 1, 2].max()").unwrap(), Value::Int(3));
    assert_eq!(eval("[1].min()").unwrap(), Value::Int(1));
    assert_eq!(eval("[3.5, 1.5].max()").unwrap(), Value::Float(3.5));
    assert_eq!(eval("['b', 'a'].min() == 'a'").unwrap(), Value::Bool(true));
    assert_eq!(eval("[true, false].max()").unwrap(), Value::Bool(true));
    assert_eq!(
        eval("[duration('2s'), duration('1s')].min() == duration('1s')").unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        eval("[timestamp('2020-01-02T00:00:00Z'), timestamp('2020-01-01T00:00:00Z')].min() == timestamp('2020-01-01T00:00:00Z')")
            .unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        eval("[b'b', b'a'].min() == b'a'").unwrap(),
        Value::Bool(true)
    );
}

#[test]
fn min_max_empty_errors() {
    let err = eval("[].min()").unwrap_err();
    assert!(err.contains("min called on empty list"), "{err}");
    let err = eval("[].max()").unwrap_err();
    assert!(err.contains("max called on empty list"), "{err}");
}

/// lists.go `cmp` checks `traits.Comparer` on every element, the first
/// included: no panic and no pass-through of a lone non-comparable value.
#[test]
fn min_max_reject_non_comparable_first_element() {
    for op in ["min", "max"] {
        for expr in [
            format!("[{{'a': 1}}].{op}()"),
            format!("[{{'a': 1}}, 2].{op}()"),
            format!("[2, {{'a': 1}}].{op}()"),
        ] {
            assert!(eval(&expr).is_err(), "{expr}");
        }
    }
}

#[test]
fn index_of_and_last_index_of() {
    assert_eq!(eval("[1, 2, 2, 3].indexOf(2)").unwrap(), Value::Int(1));
    assert_eq!(eval("[1, 2, 2, 3].lastIndexOf(2)").unwrap(), Value::Int(2));
    assert_eq!(
        eval("['a', 'b', 'b', 'c'].lastIndexOf('b')").unwrap(),
        Value::Int(2)
    );
    assert_eq!(eval("[1.0].indexOf(1.1)").unwrap(), Value::Int(-1));
    assert_eq!(eval("[].indexOf('string')").unwrap(), Value::Int(-1));
    // Numeric equality across int/double.
    assert_eq!(eval("[1, 2, 2].indexOf(2.0)").unwrap(), Value::Int(1));
}
