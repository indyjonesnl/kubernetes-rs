//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/lists.go`
//! (kubernetes release-1.35): `kubernetes.lists`.
//!
//! Implements the `isSorted`, `sum`, `min`, `max`, `indexOf` and
//! `lastIndexOf` member functions over lists. Upstream declares them as
//! typed overloads (`list(int)`, `list(double)`, ...); this runtime cannot
//! type-check lists statically, so a single `list` overload per function
//! dispatches on the elements' runtime types.
//!
//! Differences from upstream, all benign for the validation paths that use
//! this runtime:
//! - `sum` on an empty list returns int `0` (upstream distinguishes an
//!   empty int list from an empty double list statically; a runtime
//!   overload cannot).
//! - `sum` requires every element to be the same numeric/duration family
//!   and reports a type error otherwise (upstream rejects the mixed list at
//!   type-checking time, so the case never reaches the runtime).
//! - `isSorted`, `min` and `max` accept any list whose elements are
//!   comparable, as the upstream typed overloads do.
//! - `indexOf`/`lastIndexOf` use cel-rust's numeric equality (across
//!   int/uint/double), like cel-go's `Equal`.

use cel::common::types::{
    CelBool, CelDouble, CelDuration, CelInt, CelUInt, Kind, DYN_TYPE, LIST_TYPE,
};
use cel::common::value::{CowVal, Val};
use cel::{Env, ExecutionError, Value};
use std::cmp::Ordering;

/// Registers the `kubernetes.lists` member functions on the evaluation
/// [`Env`]. Called by the evaluation context.
pub fn register(env: &mut Env) {
    env.add_member_overload("isSorted", "list_isSorted", LIST_TYPE, vec![], is_sorted)
        .unwrap_or_else(|e| panic!("cannot declare CEL function isSorted: {e}"));
    env.add_member_overload("sum", "list_sum", LIST_TYPE, vec![], sum)
        .unwrap_or_else(|e| panic!("cannot declare CEL function sum: {e}"));
    env.add_member_overload("min", "list_min", LIST_TYPE, vec![], min)
        .unwrap_or_else(|e| panic!("cannot declare CEL function min: {e}"));
    env.add_member_overload("max", "list_max", LIST_TYPE, vec![], max)
        .unwrap_or_else(|e| panic!("cannot declare CEL function max: {e}"));
    env.add_member_overload(
        "indexOf",
        "list_indexOf",
        LIST_TYPE,
        vec![DYN_TYPE],
        index_of,
    )
    .unwrap_or_else(|e| panic!("cannot declare CEL function indexOf: {e}"));
    env.add_member_overload(
        "lastIndexOf",
        "list_lastIndexOf",
        LIST_TYPE,
        vec![DYN_TYPE],
        last_index_of,
    )
    .unwrap_or_else(|e| panic!("cannot declare CEL function lastIndexOf: {e}"));
}

fn take_args<'b, 'v, const N: usize>(
    args: Vec<CowVal<'b, 'v>>,
) -> Result<[CowVal<'b, 'v>; N], ExecutionError> {
    args.try_into()
        .map_err(|args: Vec<CowVal<'b, 'v>>| ExecutionError::invalid_argument_count(N, args.len()))
}

fn elements<'b, 'v>(list: &'b (dyn Val + 'v)) -> Result<Vec<&'b (dyn Val + 'v)>, ExecutionError> {
    let iterable = list
        .as_iterable()
        .ok_or_else(|| ExecutionError::UnexpectedType {
            got: list.get_type().name().to_owned(),
            want: "iterable".to_owned(),
        })?;
    let mut out = Vec::new();
    let mut it = iterable.iter();
    while let Some(item) = it.next() {
        out.push(item);
    }
    Ok(out)
}

fn family_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Int => "int",
        Kind::UInt => "uint",
        Kind::Double => "double",
        Kind::Duration => "duration",
        _ => "numeric",
    }
}

fn is_sorted<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let [list] = take_args(args)?;
    let items = elements(list.as_ref())?;
    let mut prev: Option<&(dyn Val + 'v)> = None;
    for &item in &items {
        if item.as_comparer().is_none() {
            return Err(ExecutionError::UnexpectedType {
                got: item.get_type().name().to_owned(),
                want: "comparable".to_owned(),
            });
        }
        if let Some(p) = prev {
            // Upstream: `prev.Compare(next) == 1` (i.e. prev > next) -> false.
            if p.as_comparer().unwrap().compare(item)? == Ordering::Greater {
                return Ok(CowVal::owned(CelBool::from(false)));
            }
        }
        prev = Some(item);
    }
    Ok(CowVal::owned(CelBool::from(true)))
}

fn sum<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let [list] = take_args(args)?;
    let items = elements(list.as_ref())?;
    if items.is_empty() {
        return Ok(CowVal::owned(CelInt::from(0)));
    }
    let family = items[0].get_type().kind();
    if !matches!(
        family,
        Kind::Int | Kind::UInt | Kind::Double | Kind::Duration
    ) {
        return Err(ExecutionError::UnexpectedType {
            got: items[0].get_type().name().to_owned(),
            want: "int, uint, double or duration".to_owned(),
        });
    }
    match family {
        Kind::Int => {
            let mut acc: i64 = 0;
            for &item in &items {
                acc = add_int(item, acc)?;
            }
            Ok(CowVal::owned(CelInt::from(acc)))
        }
        Kind::UInt => {
            let mut acc: u64 = 0;
            for &item in &items {
                acc = add_uint(item, acc)?;
            }
            Ok(CowVal::owned(CelUInt::from(acc)))
        }
        Kind::Double => {
            let mut acc: f64 = 0.0;
            for &item in &items {
                acc = add_double(item, acc)?;
            }
            Ok(CowVal::owned(CelDouble::from(acc)))
        }
        Kind::Duration => {
            let mut acc = chrono::Duration::zero();
            for &item in &items {
                acc = add_duration(item, acc)?;
            }
            Ok(CowVal::owned(CelDuration::from(acc)))
        }
        _ => unreachable!(),
    }
}

fn same_family<'v>(item: &(dyn Val + 'v), family: Kind) -> Result<(), ExecutionError> {
    if item.get_type().kind() != family {
        return Err(ExecutionError::UnexpectedType {
            got: item.get_type().name().to_owned(),
            want: family_name(family).to_owned(),
        });
    }
    Ok(())
}

fn add_int<'v>(item: &(dyn Val + 'v), acc: i64) -> Result<i64, ExecutionError> {
    same_family(item, Kind::Int)?;
    let n = *item.downcast_ref::<CelInt>().unwrap().inner();
    acc.checked_add(n)
        .ok_or_else(|| ExecutionError::Overflow("add", Value::Int(acc), Value::Int(n)))
}

fn add_uint<'v>(item: &(dyn Val + 'v), acc: u64) -> Result<u64, ExecutionError> {
    same_family(item, Kind::UInt)?;
    let n = *item.downcast_ref::<CelUInt>().unwrap().inner();
    acc.checked_add(n)
        .ok_or_else(|| ExecutionError::Overflow("add", Value::UInt(acc), Value::UInt(n)))
}

fn add_double<'v>(item: &(dyn Val + 'v), acc: f64) -> Result<f64, ExecutionError> {
    same_family(item, Kind::Double)?;
    let n = *item.downcast_ref::<CelDouble>().unwrap().inner();
    Ok(acc + n)
}

fn add_duration<'v>(
    item: &(dyn Val + 'v),
    acc: chrono::Duration,
) -> Result<chrono::Duration, ExecutionError> {
    same_family(item, Kind::Duration)?;
    let n = *item.downcast_ref::<CelDuration>().unwrap().inner();
    let overflow = || ExecutionError::Overflow("add", Value::Duration(acc), Value::Duration(n));
    let result = acc.checked_add(&n).ok_or_else(overflow)?;
    if result.num_nanoseconds().is_none() {
        return Err(overflow());
    }
    Ok(result)
}

fn min_or_max<'b, 'v>(
    op_name: &'static str,
    op_prefer_cmp_result: Ordering,
    args: Vec<CowVal<'b, 'v>>,
) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let [list] = take_args(args)?;
    let items = elements(list.as_ref())?;
    let Some(&first) = items.first() else {
        return Err(ExecutionError::function_error(
            op_name,
            format!("{op_name} called on empty list"),
        ));
    };
    let mut result: &(dyn Val + 'v) = first;
    for &item in &items[1..] {
        if item.as_comparer().is_none() {
            return Err(ExecutionError::UnexpectedType {
                got: item.get_type().name().to_owned(),
                want: "comparable".to_owned(),
            });
        }
        let cmp = result.as_comparer().unwrap().compare(item)?;
        // `op_prefer_cmp_result` is the comparison that makes `item` win:
        // min prefers result > item, max prefers result < item.
        if cmp == op_prefer_cmp_result {
            result = item;
        }
    }
    Ok(CowVal::Owned(result.clone_as_boxed()))
}

fn min<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    min_or_max("min", Ordering::Greater, args)
}

fn max<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    min_or_max("max", Ordering::Less, args)
}

fn index_of<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let [list, item] = take_args(args)?;
    let items = elements(list.as_ref())?;
    for (i, element) in items.iter().enumerate() {
        if element.equals(item.as_ref()) {
            return Ok(CowVal::owned(CelInt::from(i as i64)));
        }
    }
    Ok(CowVal::owned(CelInt::from(-1)))
}

fn last_index_of<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let [list, item] = take_args(args)?;
    let items = elements(list.as_ref())?;
    for i in (0..items.len()).rev() {
        if items[i].equals(item.as_ref()) {
            return Ok(CowVal::owned(CelInt::from(i as i64)));
        }
    }
    Ok(CowVal::owned(CelInt::from(-1)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cel_struct::{compile, execute_raw, new_context_for};
    use cel::common::types::CelList;

    fn boxed<T: Val + 'static>(v: T) -> Box<dyn Val + 'static> {
        Box::new(v)
    }

    fn eval_value(source: &str) -> Result<Value, String> {
        let expr = compile(source).unwrap();
        let ctx = new_context_for(&expr);
        execute_raw(&expr, &ctx)
    }

    fn call_unary(
        op: &str,
        list: Vec<Box<dyn Val + 'static>>,
    ) -> Result<CowVal<'static, 'static>, ExecutionError> {
        let args = vec![CowVal::from(boxed(CelList::from(list)))];
        match op {
            "isSorted" => is_sorted(args),
            "sum" => sum(args),
            "min" => min(args),
            "max" => max(args),
            _ => panic!("unknown unary op {op}"),
        }
    }

    fn call(
        op: &str,
        list: Vec<Box<dyn Val + 'static>>,
        args: Vec<Box<dyn Val + 'static>>,
    ) -> Result<CowVal<'static, 'static>, ExecutionError> {
        let mut call_args = vec![CowVal::from(boxed(CelList::from(list)))];
        for arg in args {
            call_args.push(CowVal::from(arg));
        }
        match op {
            "indexOf" => index_of(call_args),
            "lastIndexOf" => last_index_of(call_args),
            _ => panic!("unknown binary op {op}"),
        }
    }

    fn ints(items: Vec<i64>) -> Vec<Box<dyn Val + 'static>> {
        items.into_iter().map(|i| boxed(CelInt::from(i))).collect()
    }

    #[test]
    fn sum_over_int_list() {
        let out = eval_value("[1, 2, 3, 4].sum()").unwrap();
        assert_eq!(out, Value::Int(10));
    }

    #[test]
    fn sum_over_double_list() {
        let out = eval_value("[1.5, 2.5].sum()").unwrap();
        assert_eq!(out, Value::Float(4.0));
    }

    #[test]
    fn sum_empty_returns_int_zero() {
        let out = call_unary("sum", vec![]).unwrap();
        assert_eq!(out.downcast_ref::<CelInt>().unwrap().inner(), &0);
    }

    #[test]
    fn sum_uint_overflow_errors() {
        let out = call_unary(
            "sum",
            vec![boxed(CelUInt::from(u64::MAX)), boxed(CelUInt::from(1))],
        );
        assert!(matches!(out, Err(ExecutionError::Overflow("add", _, _))));
    }

    #[test]
    fn sum_int_overflow_errors() {
        let out = call_unary(
            "sum",
            vec![boxed(CelInt::from(i64::MAX)), boxed(CelInt::from(1))],
        );
        assert!(matches!(out, Err(ExecutionError::Overflow("add", _, _))));
    }

    #[test]
    fn sum_mixed_families_error() {
        let out = call_unary(
            "sum",
            vec![boxed(CelInt::from(1)), boxed(CelDouble::from(2.0))],
        );
        assert!(matches!(out, Err(ExecutionError::UnexpectedType { .. })));
    }

    #[test]
    fn sum_duration_overflow_errors() {
        let out = call_unary(
            "sum",
            vec![
                boxed(CelDuration::from(
                    chrono::Duration::try_seconds(i64::MAX / 1_000_000_000).unwrap(),
                )),
                boxed(CelDuration::from(
                    chrono::Duration::try_seconds(i64::MAX / 1_000_000_000).unwrap(),
                )),
            ],
        );
        assert!(matches!(out, Err(ExecutionError::Overflow("add", _, _))));
    }

    #[test]
    fn sum_unsummable_rejected() {
        let out = call_unary("sum", vec![boxed(CelBool::from(true))]);
        assert!(matches!(out, Err(ExecutionError::UnexpectedType { .. })));
    }

    #[test]
    fn is_sorted_true_false_single_empty() {
        assert_eq!(
            eval_value("[1, 2, 3].isSorted()").unwrap(),
            Value::Bool(true)
        );
        assert_eq!(eval_value("[2, 1].isSorted()").unwrap(), Value::Bool(false));
        assert_eq!(eval_value("[1].isSorted()").unwrap(), Value::Bool(true));
        assert_eq!(eval_value("[].isSorted()").unwrap(), Value::Bool(true));
    }

    #[test]
    fn is_sorted_uncomparable_errors() {
        let out = call_unary(
            "isSorted",
            vec![
                boxed(CelList::from(vec![boxed(CelInt::from(1))])),
                boxed(CelList::from(vec![boxed(CelInt::from(2))])),
            ],
        );
        assert!(matches!(out, Err(ExecutionError::UnexpectedType { .. })));
    }

    #[test]
    fn min_and_max() {
        assert_eq!(eval_value("[3, 1, 2].min()").unwrap(), Value::Int(1));
        assert_eq!(eval_value("[3, 1, 2].max()").unwrap(), Value::Int(3));
        assert_eq!(eval_value("[1].min()").unwrap(), Value::Int(1));
        assert_eq!(eval_value("[3.5, 1.5].max()").unwrap(), Value::Float(3.5));
    }

    #[test]
    fn min_empty_errors() {
        let err = eval_value("[].min()").unwrap_err();
        assert!(err.contains("min called on empty list"), "{err}");
        let err = eval_value("[].max()").unwrap_err();
        assert!(err.contains("max called on empty list"), "{err}");
    }

    #[test]
    fn index_of_finds_first_and_last() {
        assert_eq!(
            eval_value("[1, 2, 2, 3].indexOf(2)").unwrap(),
            Value::Int(1)
        );
        assert_eq!(
            eval_value("['a', 'b', 'b', 'c'].lastIndexOf('b')").unwrap(),
            Value::Int(2)
        );
        assert_eq!(eval_value("[1.0].indexOf(1.1)").unwrap(), Value::Int(-1));
        assert_eq!(eval_value("[].indexOf('string')").unwrap(), Value::Int(-1));
    }

    #[test]
    fn index_of_repeated_numeric_elements_use_numeric_equality() {
        let out = call(
            "indexOf",
            ints(vec![1, 2, 2, 3]),
            vec![boxed(CelInt::from(2))],
        )
        .unwrap();
        assert_eq!(out.downcast_ref::<CelInt>().unwrap().inner(), &1);
        // 2 == 2.0 across int/double numeric equality.
        let out = call(
            "indexOf",
            ints(vec![1, 2, 2]),
            vec![boxed(CelDouble::from(2.0))],
        )
        .unwrap();
        assert_eq!(out.downcast_ref::<CelInt>().unwrap().inner(), &1);
    }
}
