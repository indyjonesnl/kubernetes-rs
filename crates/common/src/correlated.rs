//! `common.CorrelatedObject`
//! (`staging/src/k8s.io/apiserver/pkg/cel/common/equality.go`): a new value
//! paired with the old value it corresponds to, used by CRD validation
//! ratcheting. Shared by the schema validator
//! (`openapi_validate`, upstream `ratcheting.go`) and the CEL validator
//! (`schema/cel/validation.go`), as upstream shares one type.
//!
//! The Go type caches `DeepEqual` results in a tree of children; the results
//! are a pure function of (value, old value, schema), so the cache is left
//! out here.

use crate::resources::crd::{JSONSchemaProps, JSONSchemaPropsOrArray, JSONSchemaPropsOrBool};
use serde_json::Value;
use std::cell::Cell;
use std::time::{Duration, Instant};

thread_local! {
    /// Time this thread has spent correlating and comparing values.
    static TIME_SPENT: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

/// Adds the time it lives to [`TIME_SPENT`]: the `defer` of `CachedDeepEqual`,
/// `Key` and `Index` (equality.go:146-152), which likewise count nested calls
/// at each level.
struct Timed(Instant);

impl Timed {
    fn start() -> Self {
        Self(Instant::now())
    }
}

impl Drop for Timed {
    fn drop(&mut self) {
        TIME_SPENT.with(|spent| spent.set(spent.get() + self.0.elapsed()));
    }
}

/// Runs `f` and returns how long it spent in [`Corr`]: the
/// `*correlatedObject.Duration` of one validation. Per thread, so `f` has to
/// be synchronous, as validation is.
pub fn measure<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let before = TIME_SPENT.with(Cell::get);
    let result = f();
    (result, TIME_SPENT.with(Cell::get) - before)
}

/// A correlated (new, old) pair and the schema that decides how children
/// correlate. The Go nil `*CorrelatedObject` is `None` at every call site.
#[derive(Clone, Copy)]
pub struct Corr<'a> {
    pub schema: &'a JSONSchemaProps,
    pub new: &'a Value,
    pub old: &'a Value,
}

/// `makeMapList(...).Get(item)`: the old element of a `list-type=map` list
/// with the same keys as `new_item`; any other list type never correlates.
pub fn find_old_item<'a>(
    list_schema: &JSONSchemaProps,
    old_list: Option<&'a Value>,
    new_item: &Value,
) -> Option<&'a Value> {
    if list_schema.x_kubernetes_list_type.as_deref() != Some("map") {
        return None;
    }
    let keys = list_schema.x_kubernetes_list_map_keys.as_ref()?;
    if keys.is_empty() {
        return None;
    }
    let new_obj = new_item.as_object()?;
    let ck = |o: &serde_json::Map<String, Value>| -> Option<Vec<Value>> {
        keys.iter().map(|k| o.get(k).cloned()).collect()
    };
    let want = ck(new_obj)?;
    old_list?
        .as_array()?
        .iter()
        .find(|o| o.as_object().and_then(ck).as_ref() == Some(&want))
}

impl<'a> Corr<'a> {
    /// `CorrelatedObject.Key`.
    pub fn key(&self, field: &str) -> Option<Corr<'a>> {
        let _timed = Timed::start();
        let o = self.old.as_object()?.get(field)?;
        let n = self.new.as_object()?.get(field)?;
        let schema: &'a JSONSchemaProps =
            match self.schema.properties.as_ref().and_then(|p| p.get(field)) {
                Some(s) => s,
                None => match self.schema.additional_properties.as_deref() {
                    Some(JSONSchemaPropsOrBool::Schema(s)) => s,
                    _ => return None,
                },
            };
        Some(Corr {
            schema,
            new: n,
            old: o,
        })
    }

    /// `CorrelatedObject.Index`.
    pub fn index(&self, i: usize) -> Option<Corr<'a>> {
        let _timed = Timed::start();
        let item = self.new.as_array()?.get(i)?;
        let old = find_old_item(self.schema, Some(self.old), item)?;
        if old.is_null() {
            return None;
        }
        let schema: &'a JSONSchemaProps = match self.schema.items.as_deref()? {
            JSONSchemaPropsOrArray::Schema(s) => s,
            _ => return None,
        };
        Some(Corr {
            schema,
            new: item,
            old,
        })
    }

    /// `CorrelatedObject.CachedDeepEqual` (without the cache).
    pub fn deep_equal(&self) -> bool {
        let _timed = Timed::start();
        match (self.new, self.old) {
            (Value::Null, Value::Null) => true,
            (Value::Null, _) | (_, Value::Null) => false,
            (Value::Array(n), Value::Array(o)) => {
                if n.len() != o.len() {
                    return false;
                }
                let is_map_list = self.schema.x_kubernetes_list_type.as_deref() == Some("map");
                for i in 0..n.len() {
                    match self.index(i) {
                        None if !is_map_list => return n == o,
                        None => return false,
                        Some(c) if !c.deep_equal() => return false,
                        Some(_) => {}
                    }
                }
                true
            }
            (Value::Object(n), Value::Object(o)) => {
                if n.len() != o.len() {
                    return false;
                }
                n.keys()
                    .all(|k| self.key(k).is_some_and(|c| c.deep_equal()))
            }
            (Value::Array(_), _)
            | (_, Value::Array(_))
            | (Value::Object(_), _)
            | (_, Value::Object(_)) => false,
            (n, o) => n == o,
        }
    }
}
