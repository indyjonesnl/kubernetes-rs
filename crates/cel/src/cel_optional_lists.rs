//! The list functions of cel-go's `OptionalTypes()` library, version 2
//! (`cel/library.go` `optionalLib`): `list.first()`, `list.last()`,
//! `optional.unwrap(list)` and `list.unwrapOpt()`. The `cel` crate's optional
//! library has none of them.

use cel::common::types::{CelInt, CelList, CelOptional, LIST_TYPE};
use cel::common::value::{CowVal, Val};
use cel::{Env, ExecutionError};

pub fn register(env: &mut Env) {
    env.add_member_overload("first", "list_first", LIST_TYPE, vec![], first)
        .unwrap_or_else(|e| panic!("cannot declare CEL function first: {e}"));
    env.add_member_overload("last", "list_last", LIST_TYPE, vec![], last)
        .unwrap_or_else(|e| panic!("cannot declare CEL function last: {e}"));
    env.add_member_overload("unwrapOpt", "optional_unwrapOpt", LIST_TYPE, vec![], unwrap)
        .unwrap_or_else(|e| panic!("cannot declare CEL function unwrapOpt: {e}"));
    env.add_overload(
        "optional.unwrap",
        "optional_unwrap",
        vec![LIST_TYPE],
        unwrap,
    )
    .unwrap_or_else(|e| panic!("cannot declare CEL function optional.unwrap: {e}"));
}

fn items<'b, 'v>(list: &'b (dyn Val + 'v)) -> Result<Vec<&'b (dyn Val + 'v)>, ExecutionError> {
    let iterable = list
        .as_iterable()
        .ok_or_else(|| ExecutionError::UnexpectedType {
            got: list.get_type().name().to_owned(),
            want: "list".to_owned(),
        })?;
    let mut out = Vec::new();
    let mut it = iterable.iter();
    while let Some(item) = it.next() {
        out.push(item);
    }
    Ok(out)
}

/// `optional.of` of the element at the index `at` gives for the list's size,
/// `optional.none()` of an empty list. The list is indexed, not traversed.
fn element<'b, 'v>(
    args: &[CowVal<'b, 'v>],
    at: fn(i64) -> i64,
) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let list = args[0].as_ref();
    let not_a_list = || ExecutionError::UnexpectedType {
        got: list.get_type().name().to_owned(),
        want: "list".to_owned(),
    };
    let size = *list.as_sizer().ok_or_else(not_a_list)?.size().inner();
    Ok(CowVal::owned(if size == 0 {
        CelOptional::none()
    } else {
        let item = list
            .as_indexer()
            .ok_or_else(not_a_list)?
            .get(&CelInt::from(at(size)))?;
        CelOptional::of(item.into_owned())
    }))
}

fn first<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    element(&args, |_| 0)
}

fn last<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    element(&args, |size| size - 1)
}

/// `optUnwrap`: the values of the optionals that hold one.
fn unwrap<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let mut out: Vec<Box<dyn Val + 'v>> = Vec::new();
    for item in items(args[0].as_ref())? {
        let optional = item.downcast_ref::<CelOptional>().ok_or_else(|| {
            ExecutionError::function_error("optional.unwrap", "value is not optional")
        })?;
        if let Some(value) = optional.option() {
            out.push(value.clone_as_boxed());
        }
    }
    Ok(CowVal::owned(CelList::from(out)))
}
