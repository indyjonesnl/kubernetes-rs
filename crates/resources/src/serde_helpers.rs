//! Moved to [`kubernetes_rs_types::serde_helpers`] (#2953); re-exported for existing paths.

pub use kubernetes_rs_types::serde_helpers::{empty_as_none, empty_string_as_none};

/// Serialize an `Option` that is a plain struct upstream. Go writes it whatever
/// its value (`omitempty` does nothing on a struct), so `None` is written as
/// the zero value, with the fields that have no `omitempty`.
pub(crate) fn serialize_value_struct<T, S>(
    value: &Option<T>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    T: serde::Serialize + Default,
    S: serde::Serializer,
{
    match value {
        Some(value) => serde::Serialize::serialize(value, serializer),
        None => serde::Serialize::serialize(&T::default(), serializer),
    }
}

/// As [`serialize_value_struct`], for an `int32` without `omitempty`.
pub(crate) fn serialize_zero<S: serde::Serializer>(
    value: &Option<i32>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_i32(value.unwrap_or(0))
}
