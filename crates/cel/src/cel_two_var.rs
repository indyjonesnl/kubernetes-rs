//! Evaluation of the two-variable comprehensions (`ext.TwoVarComprehensions`,
//! `cel-go/ext/comprehensions.go`), which the apiserver's base environment has
//! (`pkg/cel/environment/base.go`).
//!
//! The `cel` crate's interpreter has no `iter_var2`, so a parsed two-variable
//! comprehension is lowered onto a one-variable one: it ranges over `@pairs` of
//! the operand (`[index, value]` of a list, `[key, value]` of a map, as
//! `evalFold` binds them), and each use of a variable reads its half of the
//! pair. The loop condition, step and result keep their shape, so errors are
//! absorbed by `||` / `&&` as before. [`crate::cel_cost`] charges the lowered
//! form as cel-go charges the two variables.

use cel::common::ast::{operators, CallExpr, EntryExpr, Expr, IdedExpr, LiteralValue};
use cel::common::types::{CelInt, CelList, Kind, DYN_TYPE};
use cel::common::value::{CowVal, Val};
use cel::objects::{Key, Map, Opaque};
use cel::{Env, ExecutionError, Value};
use kubernetes_rs_cel_checker::parser::MAP_INSERT;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The range of a lowered comprehension.
pub(crate) const PAIRS_FN: &str = "@pairs";
/// The one variable of a lowered comprehension, suffixed to be unique.
pub(crate) const PAIR_VAR_PREFIX: &str = "@pair";

/// The accumulator of `transformMap` / `transformMapEntry`, and its conversion
/// to the map the comprehension yields.
pub(crate) const MUTABLE_MAP_FN: &str = "@mutableMap";
pub(crate) const FREEZE_FN: &str = "@freeze";

/// `traits.MutableMapper` (`common/types/map.go` `NewMutableMap`), which the
/// fold inserts into in place.
#[derive(Debug, Default)]
struct MutableMap(Mutex<HashMap<Key, Value>>);

impl MutableMap {
    fn entries(&self) -> MutexGuard<'_, HashMap<Key, Value>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl PartialEq for MutableMap {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for MutableMap {}

impl Opaque for MutableMap {
    fn runtime_type_name(&self) -> &str {
        "kubernetes.MutableMap"
    }
}

fn mutable_map<'b, 'v>(_: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let map = Value::Opaque(Arc::new(MutableMap::default()));
    Ok(CowVal::Owned(Box::<dyn Val>::try_from(map)?))
}

/// `MutableMapper.ToImmutableMap`; anything else (an error that was folded
/// into the accumulator) is left as it is.
fn freeze<'b, 'v>(mut args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let arg = args
        .pop()
        .ok_or_else(|| ExecutionError::no_such_overload(FREEZE_FN, Vec::new()))?;
    let Ok(Value::Opaque(opaque)) = Value::try_from(arg.as_ref()) else {
        return Ok(arg);
    };
    let Some(mutable) = opaque.downcast_ref::<MutableMap>() else {
        return Ok(arg);
    };
    let map = std::mem::take(&mut *mutable.entries());
    let map = Value::Map(Map { map: Arc::new(map) });
    Ok(CowVal::Owned(Box::<dyn Val>::try_from(map)?))
}

/// Declare `@pairs`, the accumulator functions and `cel.@mapInsert` (`ext/comprehensions.go` `mapInsert`:
/// one entry, or every entry of a map).
pub(crate) fn register(env: &mut Env) {
    let declare = |e: Result<(), cel::DeclarationError>| {
        e.unwrap_or_else(|e| panic!("cannot declare a two-variable comprehension function: {e}"))
    };
    declare(env.add_overload(PAIRS_FN, "two_var_pairs", vec![DYN_TYPE], pairs));
    declare(env.add_overload(MUTABLE_MAP_FN, "two_var_mutable_map", vec![], mutable_map));
    declare(env.add_overload(FREEZE_FN, "two_var_freeze", vec![DYN_TYPE], freeze));
    declare(env.add_overload(
        MAP_INSERT,
        "cel_map_insert_map_key_value",
        vec![DYN_TYPE, DYN_TYPE, DYN_TYPE],
        map_insert,
    ));
    declare(env.add_overload(
        MAP_INSERT,
        "cel_map_insert_map_map",
        vec![DYN_TYPE, DYN_TYPE],
        map_insert,
    ));
}

/// The `[index, value]` pairs of a list, the `[key, value]` pairs of a map.
fn pairs<'b, 'v>(mut args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    // A struct ranges over its fields, as in a one-variable comprehension.
    args.truncate(1);
    let range = crate::cel_struct::object_iterable(args)?;
    let no_overload = || ExecutionError::no_such_overload(PAIRS_FN, Vec::new());
    let iterable = range.as_iterable().ok_or_else(no_overload)?;
    let is_map = range.get_type().kind() == Kind::Map;
    let mut items = iterable.iter();
    let mut out: Vec<Box<dyn Val + 'v>> = Vec::new();
    while let Some(item) = items.next() {
        let pair: Vec<Box<dyn Val + 'v>> = if is_map {
            let value = range.as_indexer().ok_or_else(no_overload)?.get(item)?;
            vec![item.clone_as_boxed(), value.into_owned()]
        } else {
            let index = i64::try_from(out.len()).map_err(|_| no_overload())?;
            vec![Box::new(CelInt::from(index)), item.clone_as_boxed()]
        };
        out.push(Box::new(CelList::from(pair)));
    }
    Ok(CowVal::Owned(Box::new(CelList::from(out))))
}

/// `types.InsertMapKeyValue`: a key already there is an error.
fn map_insert<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let fail = |message: String| ExecutionError::function_error(MAP_INSERT, message);
    let mut args = args.iter().map(|a| Value::try_from(a.as_ref()));
    let mut next = || args.next().transpose();
    let Some(Value::Opaque(target)) = next()? else {
        return Err(ExecutionError::no_such_overload(MAP_INSERT, Vec::new()));
    };
    let entries: Vec<(Key, Value)> = match (next()?, next()?) {
        (Some(Value::Map(update)), None) => update
            .map
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        (Some(key), Some(value)) => {
            let key = match key {
                Value::String(k) => Key::String(k),
                Value::Int(k) => Key::Int(k),
                Value::UInt(k) => Key::Uint(k),
                Value::Bool(k) => Key::Bool(k),
                _ => return Err(fail("unsupported key type".to_string())),
            };
            vec![(key, value)]
        }
        _ => return Err(ExecutionError::no_such_overload(MAP_INSERT, Vec::new())),
    };
    let mutable = target
        .downcast_ref::<MutableMap>()
        .ok_or_else(|| ExecutionError::no_such_overload(MAP_INSERT, Vec::new()))?;
    let mut map = mutable.entries();
    for (key, value) in entries {
        if has_key(&map, &key) {
            return Err(fail(format!("insert failed: key {key} already exists")));
        }
        map.insert(key, value);
    }
    drop(map);
    let target = Value::Opaque(target.clone());
    Ok(CowVal::Owned(Box::<dyn Val>::try_from(target)?))
}

/// `Mapper.Find` (`common/types/map.go`): an int key and a uint key of the same
/// number are the same key.
fn has_key(map: &HashMap<Key, Value>, key: &Key) -> bool {
    let other = match key {
        Key::Int(i) => u64::try_from(*i).ok().map(Key::Uint),
        Key::Uint(u) => i64::try_from(*u).ok().map(Key::Int),
        _ => None,
    };
    map.contains_key(key) || other.is_some_and(|k| map.contains_key(&k))
}

/// Lower every two-variable comprehension of `expr`, innermost first.
pub(crate) fn lower(expr: &mut IdedExpr) {
    let mut last_id = max_id(expr);
    lower_node(expr, &mut last_id);
}

fn lower_node(e: &mut IdedExpr, last_id: &mut u64) {
    for child in children(e) {
        lower_node(child, last_id);
    }
    let id = e.id;
    let Expr::Comprehension(c) = &mut e.expr else {
        return;
    };
    let Some(second) = c.iter_var2.take() else {
        return;
    };
    let pair = format!("{PAIR_VAR_PREFIX}{id}");
    let first = std::mem::replace(&mut c.iter_var, pair.clone());
    let range = std::mem::take(&mut c.iter_range);
    c.iter_range = IdedExpr {
        id: fresh(last_id),
        expr: Expr::Call(CallExpr {
            func_name: PAIRS_FN.to_string(),
            target: None,
            args: vec![range],
        }),
    };
    let vars = [(first.as_str(), 0), (second.as_str(), 1)];
    substitute(&mut c.loop_cond, &vars, &pair, last_id);
    substitute(&mut c.loop_step, &vars, &pair, last_id);
    if matches!(&c.accu_init.expr, Expr::Map(m) if m.entries.is_empty()) {
        // `transformMap` and `transformMapEntry`: a mutable accumulator.
        c.accu_init.expr = Expr::Call(CallExpr {
            func_name: MUTABLE_MAP_FN.to_string(),
            target: None,
            args: Vec::new(),
        });
        let result = std::mem::take(&mut c.result);
        c.result = IdedExpr {
            id: fresh(last_id),
            expr: Expr::Call(CallExpr {
                func_name: FREEZE_FN.to_string(),
                target: None,
                args: vec![result],
            }),
        };
    }
}

/// Replace each free use of `vars` in `e` by its element of `pair`.
fn substitute(e: &mut IdedExpr, vars: &[(&str, i64)], pair: &str, last_id: &mut u64) {
    match &mut e.expr {
        Expr::Ident(name) => {
            let Some(&(_, index)) = vars.iter().find(|(v, _)| v == name) else {
                return;
            };
            let operand = IdedExpr {
                id: fresh(last_id),
                expr: Expr::Ident(pair.to_string()),
            };
            let index = IdedExpr {
                id: fresh(last_id),
                expr: Expr::Literal(LiteralValue::Int(CelInt::from(index))),
            };
            e.expr = Expr::Call(CallExpr {
                func_name: operators::INDEX.to_string(),
                target: None,
                args: vec![operand, index],
            });
        }
        // An inner comprehension shadows the names it declares.
        Expr::Comprehension(c) => {
            substitute(&mut c.iter_range, vars, pair, last_id);
            substitute(&mut c.accu_init, vars, pair, last_id);
            let mut inner = vars.to_vec();
            inner.retain(|(v, _)| *v != c.accu_var);
            substitute(&mut c.result, &inner, pair, last_id);
            inner.retain(|(v, _)| *v != c.iter_var);
            substitute(&mut c.loop_cond, &inner, pair, last_id);
            substitute(&mut c.loop_step, &inner, pair, last_id);
        }
        _ => {
            for child in children(e) {
                substitute(child, vars, pair, last_id);
            }
        }
    }
}

fn fresh(last_id: &mut u64) -> u64 {
    *last_id += 1;
    *last_id
}

fn max_id(e: &mut IdedExpr) -> u64 {
    let id = e.id;
    children(e).into_iter().map(max_id).fold(id, u64::max)
}

fn children(e: &mut IdedExpr) -> Vec<&mut IdedExpr> {
    fn entries(es: &mut [cel::common::ast::IdedEntryExpr]) -> Vec<&mut IdedExpr> {
        es.iter_mut()
            .flat_map(|e| match &mut e.expr {
                EntryExpr::StructField(f) => vec![&mut f.value],
                EntryExpr::MapEntry(m) => vec![&mut m.key, &mut m.value],
            })
            .collect()
    }
    match &mut e.expr {
        Expr::Unspecified | Expr::Ident(_) | Expr::Literal(_) => Vec::new(),
        Expr::Call(c) => c
            .target
            .as_deref_mut()
            .into_iter()
            .chain(&mut c.args)
            .collect(),
        Expr::Comprehension(c) => vec![
            &mut c.iter_range,
            &mut c.accu_init,
            &mut c.loop_cond,
            &mut c.loop_step,
            &mut c.result,
        ],
        Expr::List(l) => l.elements.iter_mut().collect(),
        Expr::Map(m) => entries(&mut m.entries),
        Expr::Select(s) => vec![&mut s.operand],
        Expr::Struct(s) => entries(&mut s.entries),
    }
}
