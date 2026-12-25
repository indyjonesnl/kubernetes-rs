//! The parser the checker runs on: the `cel` parser with the macros of the
//! libraries the Kubernetes environment enables, as cel-go expands them while
//! parsing (`parser/macro.go`, and the `cel.Macros(..)` options of the
//! libraries).
//!
//! * the standard macros (`has`, `all`, `exists`, `exists_one`, `map`,
//!   `filter`: `parser/macro.go`);
//! * `optMap` and `optFlatMap` of `cel.OptionalTypes()` (`cel/library.go`);
//! * `sortBy`, from `ext.Lists(ext.ListsVersion(3))` (`ext/lists.go`
//!   `sortByMacro`, introduced at 1.34, `environment/base.go`);
//! * the two-variable comprehensions of `ext.TwoVarComprehensions()`
//!   (`ext/comprehensions.go`: `all`, `exists`, `existsOne` / `exists_one`
//!   with two variables, `transformList`, `transformMap`, `transformMapEntry`,
//!   introduced at 1.32).
//!
//! All of them are written here with the public [`Macro`] API: the errors of
//! the `cel` crate's (0.15) own expanders are not cel-go's, and they cannot be
//! replaced one by one in an environment that has them.
//!
//! A macro of a library the environment does not enable is not expanded, so
//! the call is checked as the plain member call it then is
//! (`undeclared reference to 'exists'`), like cel-go.

use crate::environment::{EnvSet, EnvType};
use cel::common::ast::{
    operators, CallExpr, ComprehensionExpr, EntryExpr, Expr, IdedEntryExpr, IdedExpr, ListExpr,
    LiteralValue, MapExpr, SourceInfo,
};
use cel::parser::{Macro, MacroExprHelper, ParseError, ParseErrors, Parser};
use cel::Env;
use std::sync::{Arc, OnceLock};

/// The accumulator the `cel` crate's own comprehensions use
/// (`parser/macros.rs`); `__result__` is cel-go's `parser.AccumulatorName`.
const ACCU: &str = "@result";

/// The variable `optMap` and `optFlatMap` bind a target that isn't an
/// identifier to.
const OPT_TARGET: &str = "@target";

/// `sortByMacro`'s `@__sortBy_input__` and its `@sortByAssociatedKeys`
/// overload (`ext/lists.go`).
const SORT_BY_INPUT: &str = "@__sortBy_input__";
const SORT_BY_KEYS: &str = "@sortByAssociatedKeys";

/// `cel.@mapInsert` (`ext/comprehensions.go` `mapInsert`).
pub const MAP_INSERT: &str = "cel.@mapInsert";

type Target = Option<IdedExpr>;
type Args = Vec<IdedExpr>;
type Expansion = Result<Option<IdedExpr>, ParseError>;

impl EnvSet {
    /// A parser expanding the macros the environment of `env_type` has.
    pub fn parser(&self, env_type: EnvType) -> Parser {
        parser(
            self.sort_by_macro(env_type),
            self.two_var_comprehensions(env_type),
        )
    }
}

/// Parse `source` into the tree cel-go hands its checker and cost estimator.
pub fn parse_for_check(
    parser: Parser,
    source: &str,
) -> Result<(IdedExpr, SourceInfo), ParseErrors> {
    let (mut expr, mut info) = parser.parse_with_source_info(source)?;
    let mut next_id = max_id(&mut expr) + 1;
    copy_opt_targets(&mut expr, &mut info, &mut next_id);
    Ok((expr, info))
}

/// The nodes directly under `e`, in source order.
fn for_each_child(e: &mut IdedExpr, f: &mut dyn FnMut(&mut IdedExpr)) {
    match &mut e.expr {
        Expr::Unspecified | Expr::Ident(_) | Expr::Literal(_) => {}
        Expr::Call(c) => {
            if let Some(target) = &mut c.target {
                f(target);
            }
            c.args.iter_mut().for_each(f);
        }
        Expr::Select(s) => f(&mut s.operand),
        Expr::List(l) => l.elements.iter_mut().for_each(f),
        Expr::Map(MapExpr { entries }) => entries.iter_mut().for_each(|e| entry(&mut e.expr, f)),
        Expr::Struct(s) => s.entries.iter_mut().for_each(|e| entry(&mut e.expr, f)),
        Expr::Comprehension(c) => {
            f(&mut c.iter_range);
            f(&mut c.accu_init);
            f(&mut c.loop_cond);
            f(&mut c.loop_step);
            f(&mut c.result);
        }
    }
}

fn entry(e: &mut EntryExpr, f: &mut dyn FnMut(&mut IdedExpr)) {
    match e {
        EntryExpr::StructField(field) => f(&mut field.value),
        EntryExpr::MapEntry(m) => {
            f(&mut m.key);
            f(&mut m.value);
        }
    }
}

fn max_id(e: &mut IdedExpr) -> u64 {
    let mut max = e.id;
    if let Expr::Map(MapExpr { entries }) = &e.expr {
        max = entries.iter().fold(max, |max, e| max.max(e.id));
    }
    if let Expr::Struct(s) = &e.expr {
        max = s.entries.iter().fold(max, |max, e| max.max(e.id));
    }
    for_each_child(e, &mut |child| max = max.max(max_id(child)));
    max
}

/// `exprHelper.Copy` (`parser/helper.go`): new ids, allocated in cel-go's
/// order. Expressions keep their positions, but the entries of maps and
/// structs take the macro's (`nextMacroID`).
struct Copier<'a> {
    info: &'a mut SourceInfo,
    next_id: &'a mut u64,
    macro_at: Option<(u32, u32)>,
}

impl Copier<'_> {
    fn new_id(&mut self, at: Option<(u32, u32)>) -> u64 {
        let id = *self.next_id;
        *self.next_id += 1;
        if let Some((start, stop)) = at {
            self.info.add_offset(id, start, stop);
        }
        id
    }

    fn renumber(&mut self, e: &mut IdedExpr) {
        e.id = self.new_id(self.info.offset_for(e.id));
        match &mut e.expr {
            // The arguments are copied before the receiver.
            Expr::Call(c) => {
                c.args.iter_mut().for_each(|a| self.renumber(a));
                if let Some(target) = &mut c.target {
                    self.renumber(target);
                }
            }
            Expr::Map(MapExpr { entries }) => entries.iter_mut().for_each(|e| self.entry(e)),
            Expr::Struct(s) => s.entries.iter_mut().for_each(|e| self.entry(e)),
            _ => for_each_child(e, &mut |child| self.renumber(child)),
        }
    }

    fn entry(&mut self, e: &mut IdedEntryExpr) {
        e.id = self.new_id(self.macro_at);
        entry(&mut e.expr, &mut |child| self.renumber(child));
    }
}

/// `optMap` and `optFlatMap` put a target that is not an identifier into
/// `hasValue()` and a copy of it into `value()` (`meh.Copy(target)`,
/// `cel/library.go`). The macro API of the `cel` crate cannot copy, so
/// [`opt_map`] binds such a target once and this undoes the binding.
fn copy_opt_targets(e: &mut IdedExpr, info: &mut SourceInfo, next_id: &mut u64) {
    for_each_child(e, &mut |child| copy_opt_targets(child, info, next_id));
    // The binding sits at the macro's position.
    let macro_at = info.offset_for(e.id);
    match std::mem::take(&mut e.expr) {
        Expr::Comprehension(c) if c.accu_var == OPT_TARGET => {
            let ComprehensionExpr {
                accu_init: target,
                mut result,
                ..
            } = *c;
            let mut copy = target.clone();
            Copier {
                info,
                next_id,
                macro_at,
            }
            .renumber(&mut copy);
            // `hasValue()` comes first.
            substitute(&mut result, &mut vec![copy, target]);
            *e = result;
        }
        other => e.expr = other,
    }
}

/// Replaces each use of [`OPT_TARGET`] with the next of `targets`, last first.
fn substitute(e: &mut IdedExpr, targets: &mut Vec<IdedExpr>) {
    if matches!(&e.expr, Expr::Ident(name) if name == OPT_TARGET) {
        if let Some(target) = targets.pop() {
            *e = target;
        }
        return;
    }
    for_each_child(e, &mut |child| substitute(child, targets));
}

/// A parser with `sortBy` (`lists`) and the two-variable comprehension
/// macros (`two_var`), optional syntax enabled as the K8s environment has it.
pub fn parser(lists: bool, two_var: bool) -> Parser {
    static ENVS: [OnceLock<Arc<Env>>; 4] = [
        OnceLock::new(),
        OnceLock::new(),
        OnceLock::new(),
        OnceLock::new(),
    ];
    let env = ENVS[usize::from(lists) * 2 + usize::from(two_var)].get_or_init(|| {
        // Only the parser is used, so no declarations, and none of the
        // crate's macros.
        let mut env = Env::default();
        for m in macros(lists, two_var) {
            env.add_macro(m).expect("distinct macros");
        }
        Arc::new(env)
    });
    env.parser().enable_optional_syntax(true)
}

/// The macros of [`parser`], for an environment that also compiles programs.
pub fn macros(lists: bool, two_var: bool) -> Vec<Macro> {
    let mut macros = standard_macros();
    if lists {
        macros.push(Macro::receiver("sortBy", 2, sort_by));
    }
    if two_var {
        macros.extend(two_var_macros());
    }
    macros
}

/// `StandardMacros` (`parser/macro.go`) and the two of `OptionalTypes()`.
fn standard_macros() -> Vec<Macro> {
    vec![
        Macro::global(operators::HAS, 1, has),
        Macro::receiver(operators::ALL, 2, quantifier(Quantifier::All)),
        Macro::receiver(operators::EXISTS, 2, quantifier(Quantifier::Exists)),
        Macro::receiver(operators::EXISTS_ONE, 2, quantifier(Quantifier::ExistsOne)),
        Macro::receiver(operators::MAP, 2, map),
        Macro::receiver(operators::MAP, 3, map),
        Macro::receiver(operators::FILTER, 2, filter),
        Macro::receiver("optMap", 2, opt_map("optMap", true)),
        Macro::receiver("optFlatMap", 2, opt_map("optFlatMap", false)),
    ]
}

fn two_var_macros() -> Vec<Macro> {
    let mut macros = vec![
        Macro::receiver("all", 3, quantifier(Quantifier::All)),
        Macro::receiver("exists", 3, quantifier(Quantifier::Exists)),
        Macro::receiver("existsOne", 3, quantifier(Quantifier::ExistsOne)),
        Macro::receiver("exists_one", 3, quantifier(Quantifier::ExistsOne)),
    ];
    for n in [3, 4] {
        macros.push(Macro::receiver("transformList", n, transform(Kind::List)));
        macros.push(Macro::receiver("transformMap", n, transform(Kind::Map)));
        macros.push(Macro::receiver(
            "transformMapEntry",
            n,
            transform(Kind::MapEntry),
        ));
    }
    macros
}

fn call(h: &mut MacroExprHelper<'_>, f: &str, args: Vec<IdedExpr>) -> IdedExpr {
    h.next_expr(Expr::Call(CallExpr {
        func_name: f.to_string(),
        target: None,
        args,
    }))
}

fn accu(h: &mut MacroExprHelper<'_>) -> IdedExpr {
    h.next_expr(Expr::Ident(ACCU.to_string()))
}

fn literal(h: &mut MacroExprHelper<'_>, l: LiteralValue) -> IdedExpr {
    h.next_expr(Expr::Literal(l))
}

/// `MakeHas`.
fn has(h: &mut MacroExprHelper<'_>, _: &mut Target, args: &mut Args) -> Expansion {
    let arg = args.pop().expect("one argument");
    match arg.expr {
        Expr::Select(mut select) => {
            select.test = true;
            Ok(Some(h.next_expr(Expr::Select(select))))
        }
        _ => Err(h.new_error(arg.id, "invalid argument to has() macro")),
    }
}

fn is_accu(v: &str) -> bool {
    // `AccuIdentName()` and `parser.AccumulatorName`.
    v == ACCU || v == "__result__"
}

/// The iteration variable of a one-variable macro (`extractIdent` and the
/// accumulator check of `MakeMap`, `MakeFilter` and `makeQuantifier`).
/// cel-go words `not_ident` differently per macro.
fn iter_var(h: &MacroExprHelper<'_>, e: &IdedExpr, not_ident: &str) -> Result<String, ParseError> {
    match &e.expr {
        Expr::Ident(v) if is_accu(v) => {
            Err(h.new_error(e.id, "iteration variable overwrites accumulator variable"))
        }
        Expr::Ident(v) => Ok(v.clone()),
        _ => Err(h.new_error(e.id, not_ident)),
    }
}

/// `accu + [body]`, kept as it is where `filter` is false.
fn append(h: &mut MacroExprHelper<'_>, body: IdedExpr, filter: Option<IdedExpr>) -> IdedExpr {
    let a = accu(h);
    let one = h.next_expr(Expr::List(ListExpr::new(vec![body])));
    let step = call(h, operators::ADD, vec![a, one]);
    keep_if(h, filter, step)
}

fn keep_if(h: &mut MacroExprHelper<'_>, filter: Option<IdedExpr>, step: IdedExpr) -> IdedExpr {
    match filter {
        Some(f) => {
            let a = accu(h);
            call(h, operators::CONDITIONAL, vec![f, step, a])
        }
        None => step,
    }
}

/// The list comprehension of `map`, `filter` and `sortBy`'s keys.
fn list_comprehension(
    h: &mut MacroExprHelper<'_>,
    range: IdedExpr,
    v: String,
    body: IdedExpr,
    filter: Option<IdedExpr>,
) -> IdedExpr {
    let init = h.next_expr(Expr::List(ListExpr::new(Vec::new())));
    let step = append(h, body, filter);
    let cond = literal(h, LiteralValue::Boolean(true.into()));
    let result = accu(h);
    comprehension(h, range, v, None, init, cond, step, result)
}

/// `MakeMap`.
fn map(h: &mut MacroExprHelper<'_>, target: &mut Target, args: &mut Args) -> Expansion {
    let v = iter_var(h, &args[0], "argument is not an identifier")?;
    let body = args.pop().expect("transform");
    let filter = (args.len() == 2).then(|| args.pop().expect("filter"));
    let range = target.take().expect("receiver macro");
    Ok(Some(list_comprehension(h, range, v, body, filter)))
}

/// `MakeFilter`.
fn filter(h: &mut MacroExprHelper<'_>, target: &mut Target, args: &mut Args) -> Expansion {
    let v = iter_var(h, &args[0], "argument is not an identifier")?;
    let pred = args.pop().expect("predicate");
    let element = args.pop().expect("variable");
    let range = target.take().expect("receiver macro");
    Ok(Some(list_comprehension(h, range, v, element, Some(pred))))
}

/// `sortByMacro` (`ext/lists.go`): `cel.bind(@__sortBy_input__, list,
/// @__sortBy_input__.@sortByAssociatedKeys(@__sortBy_input__.map(e, key)))`.
/// The keys are `MakeMap`'s, errors included.
fn sort_by(h: &mut MacroExprHelper<'_>, target: &mut Target, args: &mut Args) -> Expansion {
    let list = target.take().expect("receiver macro");
    if matches!(list.expr, Expr::Literal(_) | Expr::Map(_) | Expr::Struct(_)) {
        return Err(h.new_error(
            list.id,
            "sortBy can only be applied to a list, identifier, comprehension, call or select expression",
        ));
    }
    let mut keys_range = Some(ident(h, SORT_BY_INPUT));
    let keys = map(h, &mut keys_range, args)?.expect("map expands");
    let receiver = ident(h, SORT_BY_INPUT);
    let sorted = member_call(h, receiver, SORT_BY_KEYS, vec![keys]);
    Ok(Some(bind(h, SORT_BY_INPUT, list, sorted)))
}

/// `optMap`, `optFlatMap` (`cel/library.go`):
/// `t.hasValue() ? optional.of(<e with v = t.value()>) : optional.none()`,
/// without the `optional.of` for `optFlatMap`.
fn opt_map(
    name: &'static str,
    wrap: bool,
) -> impl Fn(&mut MacroExprHelper<'_>, &mut Target, &mut Args) -> Expansion {
    move |h, target, args| {
        let var = match &args[0].expr {
            Expr::Ident(v) => v.clone(),
            _ => {
                return Err(h.new_error(
                    args[0].id,
                    format!("{name}() variable name must be a simple identifier"),
                ))
            }
        };
        let mapping = args.pop().expect("mapping");
        let target = target.take().expect("receiver macro");
        // A target that isn't an identifier is bound once, as the `cel`
        // crate does; [`parse_for_check`] copies it as cel-go does.
        let (input, bound) = match &target.expr {
            Expr::Ident(n) => (n.clone(), None),
            _ => (OPT_TARGET.to_string(), Some(target)),
        };
        let receiver = ident(h, &input);
        let has_value = member_call(h, receiver, "hasValue", vec![]);
        let receiver = ident(h, &input);
        let value = member_call(h, receiver, "value", vec![]);
        let mapped = bind(h, &var, value, mapping);
        let some = if wrap {
            let optional = ident(h, "optional");
            member_call(h, optional, "of", vec![mapped])
        } else {
            mapped
        };
        let optional = ident(h, "optional");
        let none = member_call(h, optional, "none", vec![]);
        let result = call(h, operators::CONDITIONAL, vec![has_value, some, none]);
        Ok(Some(match bound {
            Some(target) => bind(h, OPT_TARGET, target, result),
            None => result,
        }))
    }
}

fn ident(h: &mut MacroExprHelper<'_>, name: &str) -> IdedExpr {
    h.next_expr(Expr::Ident(name.to_string()))
}

/// `<target>.<f>(<args>)`.
fn member_call(
    h: &mut MacroExprHelper<'_>,
    target: IdedExpr,
    f: &str,
    args: Vec<IdedExpr>,
) -> IdedExpr {
    h.next_expr(Expr::Call(CallExpr {
        func_name: f.to_string(),
        target: Some(Box::new(target)),
        args,
    }))
}

/// `var` bound to `init` in `result`: a comprehension over no elements, whose
/// accumulator is `var`.
fn bind(h: &mut MacroExprHelper<'_>, var: &str, init: IdedExpr, result: IdedExpr) -> IdedExpr {
    let iter_range = h.next_expr(Expr::List(ListExpr::new(Vec::new())));
    let loop_cond = literal(h, LiteralValue::Boolean(false.into()));
    let loop_step = ident(h, var);
    h.next_expr(Expr::Comprehension(Box::new(ComprehensionExpr {
        iter_range,
        iter_var: "#unused".to_string(),
        iter_var2: None,
        accu_var: var.to_string(),
        accu_init: init,
        loop_cond,
        loop_step,
        result,
    })))
}

/// `extractIterVars` (`comprehensions.go`).
fn iter_vars(
    h: &mut MacroExprHelper<'_>,
    a0: &IdedExpr,
    a1: &IdedExpr,
) -> Result<(String, String), ParseError> {
    let one = |h: &MacroExprHelper<'_>, e: &IdedExpr| match &e.expr {
        Expr::Ident(n) => Ok(n.clone()),
        _ => Err(h.new_error(e.id, "argument must be a simple name")),
    };
    let v1 = one(h, a0)?;
    let v2 = one(h, a1)?;
    if v1 == v2 {
        return Err(h.new_error(a1.id, format!("duplicate variable name: {v1}")));
    }
    if is_accu(&v1) {
        return Err(h.new_error(a0.id, "iteration variable overwrites accumulator variable"));
    }
    if is_accu(&v2) {
        return Err(h.new_error(a1.id, "iteration variable overwrites accumulator variable"));
    }
    Ok((v1, v2))
}

#[derive(Clone, Copy)]
enum Quantifier {
    All,
    Exists,
    ExistsOne,
}

/// `makeQuantifier` (`parser/macro.go`) with one variable, `quantifierAll`,
/// `quantifierExists`, `quantifierExistsOne` (`comprehensions.go`) with two.
fn quantifier(
    q: Quantifier,
) -> impl Fn(&mut MacroExprHelper<'_>, &mut Target, &mut Args) -> Expansion {
    move |h, target, args| {
        let (v1, v2) = if args.len() == 3 {
            let (v1, v2) = iter_vars(h, &args[0], &args[1])?;
            (v1, Some(v2))
        } else {
            (
                iter_var(h, &args[0], "argument must be a simple name")?,
                None,
            )
        };
        let pred = args.pop().expect("predicate");
        let (init, cond, step, result) = match q {
            Quantifier::All => {
                let init = literal(h, LiteralValue::Boolean(true.into()));
                let a = accu(h);
                let cond = call(h, operators::NOT_STRICTLY_FALSE, vec![a]);
                let a = accu(h);
                let step = call(h, operators::LOGICAL_AND, vec![a, pred]);
                (init, cond, step, accu(h))
            }
            Quantifier::Exists => {
                let init = literal(h, LiteralValue::Boolean(false.into()));
                let a = accu(h);
                let not = call(h, operators::LOGICAL_NOT, vec![a]);
                let cond = call(h, operators::NOT_STRICTLY_FALSE, vec![not]);
                let a = accu(h);
                let step = call(h, operators::LOGICAL_OR, vec![a, pred]);
                (init, cond, step, accu(h))
            }
            Quantifier::ExistsOne => {
                let init = literal(h, LiteralValue::Int(0.into()));
                let cond = literal(h, LiteralValue::Boolean(true.into()));
                let a = accu(h);
                let one = literal(h, LiteralValue::Int(1.into()));
                let plus = call(h, operators::ADD, vec![a, one]);
                let a = accu(h);
                let step = call(h, operators::CONDITIONAL, vec![pred, plus, a]);
                let a = accu(h);
                let one = literal(h, LiteralValue::Int(1.into()));
                let result = call(h, operators::EQUALS, vec![a, one]);
                (init, cond, step, result)
            }
        };
        Ok(Some(comprehension(
            h,
            target.take().expect("receiver macro"),
            v1,
            v2,
            init,
            cond,
            step,
            result,
        )))
    }
}

#[derive(Clone, Copy)]
enum Kind {
    List,
    Map,
    MapEntry,
}

/// `transformList`, `transformMap`, `transformMapEntry`.
fn transform(k: Kind) -> impl Fn(&mut MacroExprHelper<'_>, &mut Target, &mut Args) -> Expansion {
    move |h, target, args| {
        let (v1, _v2) = iter_vars(h, &args[0], &args[1])?;
        let v2 = match &args[1].expr {
            Expr::Ident(n) => n.clone(),
            _ => unreachable!("checked by iter_vars"),
        };
        let body = args.pop().expect("transform");
        let filter = (args.len() == 3).then(|| args.pop().expect("filter"));
        let (init, step) = match k {
            Kind::List => {
                let init = h.next_expr(Expr::List(ListExpr::new(Vec::new())));
                (init, append(h, body, filter))
            }
            Kind::Map => {
                let init = h.next_expr(Expr::Map(MapExpr { entries: vec![] }));
                let a = accu(h);
                let key = ident(h, &v1);
                let step = call(h, MAP_INSERT, vec![a, key, body]);
                (init, keep_if(h, filter, step))
            }
            Kind::MapEntry => {
                let init = h.next_expr(Expr::Map(MapExpr { entries: vec![] }));
                let a = accu(h);
                let step = call(h, MAP_INSERT, vec![a, body]);
                (init, keep_if(h, filter, step))
            }
        };
        let cond = literal(h, LiteralValue::Boolean(true.into()));
        let result = accu(h);
        Ok(Some(comprehension(
            h,
            target.take().expect("receiver macro"),
            v1,
            Some(v2),
            init,
            cond,
            step,
            result,
        )))
    }
}

/// `NewComprehension`, and `NewComprehensionTwoVar` with `v2`.
#[allow(clippy::too_many_arguments)]
fn comprehension(
    h: &mut MacroExprHelper<'_>,
    range: IdedExpr,
    v1: String,
    v2: Option<String>,
    init: IdedExpr,
    cond: IdedExpr,
    step: IdedExpr,
    result: IdedExpr,
) -> IdedExpr {
    h.next_expr(Expr::Comprehension(Box::new(ComprehensionExpr {
        iter_range: range,
        iter_var: v1,
        iter_var2: v2,
        accu_var: ACCU.to_string(),
        accu_init: init,
        loop_cond: cond,
        loop_step: step,
        result,
    })))
}
