//! CEL runtime cost tracking (#3323): the budgets and constants of
//! `staging/src/k8s.io/apiserver/pkg/apis/cel/config.go`, the per-node cost
//! model of cel-go `interpreter/runtimecost.go`, the per-function costs of
//! `staging/src/k8s.io/apiserver/pkg/cel/library/cost.go`
//! (`CostEstimator.CallCost`), and the budget accounting of
//! `staging/src/k8s.io/apiserver/pkg/admission/plugin/cel/activation.go`
//! (`evaluationActivation.Evaluate`).
//!
//! The `cel` crate (0.13 and 0.15) has no cost-tracking or evaluation-observer hook
//! (`Program::execute` is `Value::resolve` with no callbacks), so cel-go's
//! `ObservableInterpretable` cannot be ported as an observer. The same costs are
//! produced by [`eval_with_cost`], which walks the expression itself and lets the
//! crate evaluate only what is left of each node once its operands are
//! evaluated (operands are bound to hidden variables), mirroring the evaluation
//! order of `objects.rs` `Value::resolve_val` (short-circuit `&&`/`||`/`?:`,
//! comprehension loop).
//!
//! Known gaps against cel-go: the walk follows the `cel` crate's own
//! macro expansion and evaluation order (loop condition before the iteration
//! variable is bound, no two-variable comprehensions); the Kubernetes extension
//! library types (quantity, IP, CIDR, URL, semver, format, authorizer) are not
//! values in this runtime, so only their name-keyed costs are ported.

use crate::cel::ErrorValue;
use crate::cel_string_format::STRING_FORMAT_FN;
use crate::cel_struct::STRING_ARG_FN;
use crate::cel_struct::{
    list_index_error, opt_select, presence_value, OBJECT_ITERABLE_FN, OPT_SELECT_FN,
    PRESENCE_OPERAND_FN,
};
use crate::cel_two_var::{FREEZE_FN, MUTABLE_MAP_FN, PAIRS_FN, PAIR_VAR_PREFIX};
use crate::cel_unstructured::{self, Schemas, Shape};
use cel::common::ast::{
    operators, CallExpr, ComprehensionExpr, EntryExpr, Expr, IdedEntryExpr, IdedExpr, ListExpr,
    LiteralValue, MapEntryExpr, MapExpr, SelectExpr, StructExpr, StructFieldExpr,
};
use cel::objects::{Key, OptionalValue};
use cel::{Context, ExecutionError, Value};
use std::collections::HashMap;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

/// `PerCallLimit`: the cost limit per CEL evaluation (`config.go:21`).
pub const PER_CALL_LIMIT: u64 = 1_000_000;
/// `RuntimeCELCostBudget`: per ValidatingAdmissionPolicyBinding or custom
/// resource (`config.go:25`).
pub const RUNTIME_CEL_COST_BUDGET: i64 = 10_000_000;
/// `RuntimeCELCostBudgetMatchConditions`: per object with matchConditions
/// (`config.go:31`).
pub const RUNTIME_CEL_COST_BUDGET_MATCH_CONDITIONS: i64 = 2_500_000;
/// `CheckFrequency` (`config.go:36`).
pub const CHECK_FREQUENCY: u64 = 100;
/// `MaxRequestSizeBytes` (`config.go:41`).
pub const MAX_REQUEST_SIZE_BYTES: i64 = 3 * 1024 * 1024;
/// `MaxEvaluatedMessageExpressionSizeBytes` (`config.go:44`).
pub const MAX_EVALUATED_MESSAGE_EXPRESSION_SIZE_BYTES: i64 = 5 * 1024;

/// `common.StringTraversalCostFactor` (cel-go `common/cost.go`).
pub const STRING_TRAVERSAL_COST_FACTOR: f64 = 0.1;
/// `common.RegexStringLengthCostFactor`.
pub const REGEX_STRING_LENGTH_COST_FACTOR: f64 = 0.25;
/// `common.ListCreateBaseCost`.
pub const LIST_CREATE_BASE_COST: u64 = 10;
/// `common.MapCreateBaseCost`.
pub const MAP_CREATE_BASE_COST: u64 = 30;
/// `common.StructCreateBaseCost`.
pub const STRUCT_CREATE_BASE_COST: u64 = 40;
/// `common.SelectAndIdentCost`.
pub const SELECT_AND_IDENT_COST: u64 = 1;

/// The message of cel-go's `EvalCancelledError{Cause: CostLimitExceeded}`
/// (`runtimecost.go` `Observe`).
pub const COST_LIMIT_EXCEEDED_MESSAGE: &str = "operation cancelled: actual cost limit exceeded";

/// `activation.go:150`: the detail of the out-of-budget `cel.Error`.
pub const OUT_OF_BUDGET_DETAIL: &str =
    "validation failed due to running out of cost budget, no further validation rules will be run";

/// Why a costed evaluation stopped.
#[derive(Debug)]
pub enum CostEvalError {
    /// An ordinary CEL evaluation error.
    Exec(ExecutionError),
    /// `EvalCancelledError{Cause: CostLimitExceeded}`.
    LimitExceeded,
}

impl fmt::Display for CostEvalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CostEvalError::Exec(e) => write!(f, "{e}"),
            CostEvalError::LimitExceeded => f.write_str(COST_LIMIT_EXCEEDED_MESSAGE),
        }
    }
}

impl From<ExecutionError> for CostEvalError {
    fn from(e: ExecutionError) -> Self {
        CostEvalError::Exec(e)
    }
}

/// Options of the `CostTracker` (`CostTrackerLimit`, `PresenceTestHasCost`).
#[derive(Debug, Clone, Copy)]
pub struct CostOptions {
    /// `CostTracker.Limit`.
    pub limit: Option<u64>,
    /// `presenceTestHasCost`; the apiserver environment sets false
    /// (`environment/base.go:87`).
    pub presence_test_has_cost: bool,
}

impl Default for CostOptions {
    /// `environment/base.go:83-87`: `cel.CostLimit(PerCallLimit)` and
    /// `PresenceTestHasCost(false)`.
    fn default() -> Self {
        CostOptions {
            limit: Some(PER_CALL_LIMIT),
            presence_test_has_cost: false,
        }
    }
}

type R = Result<Value, CostEvalError>;

/// Evaluate `expr` and return the result with the actual cost
/// (`EvalDetails.ActualCost()`), stopping with [`CostEvalError::LimitExceeded`]
/// as soon as the cost passes the limit.
pub fn eval_with_cost(
    expr: &IdedExpr,
    ctx: &Context,
    opts: CostOptions,
) -> (Result<Value, CostEvalError>, u64) {
    eval_with_cost_lazy(expr, ctx, opts, None)
}

/// [`eval_with_cost`] with the `variables` of the activation resolved lazily
/// through `lazy` (see [`LazyVariables`]).
pub fn eval_with_cost_lazy(
    expr: &IdedExpr,
    ctx: &Context,
    opts: CostOptions,
    lazy: Option<&LazyVariables>,
) -> (Result<Value, CostEvalError>, u64) {
    let visible = lazy.map_or(0, |l| l.defs.len());
    eval_visible(expr, ctx, opts, lazy, visible)
}

fn eval_visible(
    expr: &IdedExpr,
    ctx: &Context,
    opts: CostOptions,
    lazy: Option<&LazyVariables>,
    visible: usize,
) -> (Result<Value, CostEvalError>, u64) {
    run(
        expr,
        ctx,
        Tracker {
            cost: 0,
            opts,
            lazy,
            visible,
            schemas: None,
            scope: Vec::new(),
            branches: HashMap::new(),
        },
    )
}

/// [`eval_with_cost`] where the variables in `schemas` hold the
/// `UnstructuredToVal` values of those schemas.
pub(crate) fn eval_with_schemas(
    expr: &IdedExpr,
    ctx: &Context,
    opts: CostOptions,
    schemas: &Schemas,
) -> (Result<Value, CostEvalError>, u64) {
    run(
        expr,
        ctx,
        Tracker {
            cost: 0,
            opts,
            lazy: None,
            visible: 0,
            schemas: Some(schemas),
            scope: Vec::new(),
            branches: HashMap::new(),
        },
    )
}

fn run(
    expr: &IdedExpr,
    ctx: &Context,
    mut tracker: Tracker,
) -> (Result<Value, CostEvalError>, u64) {
    // The `cel` interpreter panics on a few inputs (`Expr::Struct`); never
    // propagate that out of an admission request.
    let r = catch_unwind(AssertUnwindSafe(|| tracker.walk(expr, ctx))).unwrap_or_else(|_| {
        Err(CostEvalError::Exec(ExecutionError::function_error(
            "cel",
            "CEL evaluation failed unexpectedly",
        )))
    });
    (r, tracker.cost)
}

/// `CostTracker`: `cost` is `CostTracker.cost`, `opts` its `Limit` and
/// `presenceTestHasCost`.
struct Tracker<'a> {
    cost: u64,
    opts: CostOptions,
    /// The lazily composited `variables` of the activation, if any.
    lazy: Option<&'a LazyVariables>,
    /// How many of `lazy`'s variables this expression can see: a variable
    /// is compiled against the ones declared before it
    /// (`CompileAndStoreVariable` adds each field to `MapType` after
    /// compiling it), an ordinary expression against all of them.
    visible: usize,
    /// The schemas of the activation variables.
    schemas: Option<&'a Schemas>,
    /// The comprehension variables in scope.
    scope: Vec<ScopeVar<'a>>,
    /// Which branch each `?:` node took last, by expression id.
    branches: HashMap<u64, bool>,
}

/// A comprehension variable in scope.
struct ScopeVar<'a> {
    name: String,
    shape: Shape<'a>,
    /// What the first read of a `bind` variable is charged.
    unread: Option<u64>,
}

/// The lazily evaluated, memoized `variables` map of an activation.
///
/// Ported from `staging/src/k8s.io/apiserver/pkg/admission/plugin/cel/
/// composition.go` (`compositionContext.Variables`, `variableAccessor.Callback`)
/// over `staging/src/k8s.io/apiserver/pkg/cel/lazy/lazy.go` (`MapValue`):
///
/// * a variable is evaluated the first time an expression reads it
///   (`MapValue.resolveField`) and the result, error included, is kept for
///   the rest of the activation (`values`);
/// * its actual cost is reported to the composition context (`reportCost`)
///   and charged to the budget by the caller (`GetAndResetCost`, see
///   [`LazyVariables::get_and_reset_cost`] and [`charge_budget`]);
/// * a failure is the value `composited variable %q fails to evaluate: %v` /
///   `... fails to compile: %v`, an error only for the expression that reads it.
///
/// One `LazyVariables` is one activation (`CreateActivation`): the
/// validations of a policy share one, the `messageExpression`s and the
/// `auditAnnotations` (separate `ForInput` calls) each get their own.
///
/// The `cel` crate resolves identifiers to a `Value`, which cannot be lazy,
/// so [`Tracker::walk`] intercepts `variables.<name>` / `variables["<name>"]`
/// and evaluates `<name>` first.
pub struct LazyVariables {
    /// `(name, expression)` in declaration order.
    defs: Vec<(String, String)>,
    /// The activation's other variables (`object`, `request`, ...).
    base: std::collections::HashMap<String, Value>,
    state: std::sync::Mutex<LazyState>,
}

#[derive(Default)]
struct LazyState {
    values: std::collections::HashMap<String, Result<Value, String>>,
    accumulated_cost: i64,
}

impl LazyVariables {
    /// `defs` are `spec.variables` as `(name, expression)`; `base` the
    /// activation's variables other than `variables`.
    pub fn new(
        defs: Vec<(String, String)>,
        base: std::collections::HashMap<String, Value>,
    ) -> Self {
        LazyVariables {
            defs,
            base,
            state: std::sync::Mutex::new(LazyState::default()),
        }
    }

    /// `compositionContext.GetAndResetCost`.
    pub fn get_and_reset_cost(&self) -> i64 {
        let mut st = self.state.lock().unwrap();
        std::mem::take(&mut st.accumulated_cost)
    }

    /// How many variables have been evaluated so far.
    pub fn evaluated_count(&self) -> usize {
        self.state.lock().unwrap().values.len()
    }

    /// `MapValue.resolveField` for `name`, among the first `visible`
    /// variables: evaluate it once and report its cost.
    fn ensure(&self, name: &str, visible: usize, opts: CostOptions) {
        let Some(idx) = self.defs[..visible].iter().position(|(n, _)| n == name) else {
            return;
        };
        if self.state.lock().unwrap().values.contains_key(name) {
            return;
        }
        let (_, expression) = &self.defs[idx];
        // `variableAccessor.Callback`
        let (result, cost) = match crate::cel_struct::compile(expression) {
            Err(e) => (
                Err(format!(
                    "composited variable {name:?} fails to compile: {e}"
                )),
                0,
            ),
            Ok(prog) => {
                let mut ctx = crate::cel_struct::new_context_for(&prog);
                for (k, v) in &self.base {
                    let _ = ctx.add_variable(k.clone(), v.clone());
                }
                let (r, cost) = eval_visible(prog.expression(), &ctx, opts, Some(self), idx);
                (
                    r.map_err(|e| format!("composited variable {name:?} fails to evaluate: {e}")),
                    cost,
                )
            }
        };
        let mut st = self.state.lock().unwrap();
        // `reportCost`; `cost > MaxInt64` is clamped
        st.accumulated_cost = st
            .accumulated_cost
            .saturating_add(i64::try_from(cost).unwrap_or(i64::MAX));
        st.values.insert(name.to_string(), result);
    }

    fn lookup(&self, name: &str) -> Option<Result<Value, String>> {
        self.state.lock().unwrap().values.get(name).cloned()
    }

    /// The map of the evaluated variables a scope binds `variables` to.
    fn bound_map(&self) -> Value {
        let st = self.state.lock().unwrap();
        let map = st
            .values
            .iter()
            .filter_map(|(k, v)| Some((Key::from(k.as_str()), v.as_ref().ok()?.clone())))
            .collect();
        Value::Map(cel::objects::Map {
            map: std::sync::Arc::new(map),
        })
    }
}

/// Hidden identifier a [`LazyVariables`] map is bound to for one access.
const LAZY_VARIABLES_IDENT: &str = "@variables";

/// `variables` or `dyn(variables)`.
pub(crate) fn is_variables_operand(e: &IdedExpr) -> bool {
    match &e.expr {
        Expr::Ident(n) => n == "variables",
        Expr::Call(c) => {
            c.func_name == "dyn"
                && c.target.is_none()
                && matches!(c.args.as_slice(), [a] if is_variables_operand(a))
        }
        _ => false,
    }
}

/// The name read by `variables.<name>` / `variables["<name>"]` (also the
/// presence test), when `e` is one.
fn lazy_access(e: &IdedExpr) -> Option<String> {
    let is_vars = |x: &IdedExpr| matches!(&x.expr, Expr::Ident(n) if n == "variables");
    match &e.expr {
        Expr::Select(s) if is_vars(&s.operand) => Some(s.field.clone()),
        Expr::Call(c) if is_qualifier(c) && is_vars(&c.args[0]) => match &c.args[1].expr {
            Expr::Literal(LiteralValue::String(k)) => Some(k.to_string()),
            _ => None,
        },
        _ => None,
    }
}

/// `e` with the `variables` operand renamed to the hidden identifier.
fn rename_variables_operand(e: &IdedExpr) -> IdedExpr {
    let mut out = e.clone();
    match &mut out.expr {
        Expr::Select(s) => *s.operand = ident(LAZY_VARIABLES_IDENT.to_string()),
        Expr::Call(c) => c.args[0] = ident(LAZY_VARIABLES_IDENT.to_string()),
        _ => {}
    }
    out
}

fn ident(name: String) -> IdedExpr {
    IdedExpr {
        id: 0,
        expr: Expr::Ident(name),
    }
}

fn alias(i: usize) -> IdedExpr {
    ident(format!("@cost{i}"))
}

fn resolve(ctx: &Context, e: &IdedExpr) -> R {
    Value::resolve(e, ctx).map_err(CostEvalError::Exec)
}

/// Evaluate `e` with its operands replaced by hidden variables bound to the
/// already-evaluated operand values.
fn resolve_aliased(ctx: &Context, vals: &[Value], e: &IdedExpr) -> R {
    let mut inner = ctx.new_inner_scope();
    for (i, v) in vals.iter().enumerate() {
        inner.add_variable_from_value(format!("@cost{i}"), v.clone());
    }
    resolve(&inner, e)
}

/// The call `c` of node `e` over its evaluated operands.
fn resolve_call(ctx: &Context, e: &IdedExpr, c: &CallExpr, vals: &[Value]) -> R {
    let mut call = c.clone();
    let mut i = 0;
    if call.target.is_some() {
        call.target = Some(Box::new(alias(0)));
        i = 1;
    }
    for (n, a) in call.args.iter_mut().enumerate() {
        *a = alias(i + n);
    }
    let mut out = e.clone();
    out.expr = Expr::Call(call);
    resolve_aliased(ctx, vals, &out)
}

fn expect_bool(v: R) -> Result<bool, CostEvalError> {
    match v? {
        Value::Bool(b) => Ok(b),
        _ => Err(CostEvalError::Exec(ExecutionError::no_such_overload(
            "cost",
            Vec::new(),
        ))),
    }
}

/// `toQualifiedName` (cel-go `interpreter/planner.go`): the name an identifier,
/// or field selections (not presence tests) on one, spell.
fn qualified_name(e: &IdedExpr) -> Option<String> {
    match &e.expr {
        Expr::Ident(n) => Some(n.clone()),
        Expr::Select(s) if !s.test => Some(format!("{}.{}", qualified_name(&s.operand)?, s.field)),
        _ => None,
    }
}

/// The global function a member call `target.function(..)` calls when the
/// target and the function name together name a declared function
/// (`planner.resolveFunction`, cel-go `interpreter/planner.go`).
///
/// The declared names are those of the environment's libraries
/// (`cel_versions::base_opts`). `jsonpatch.escapeKey` is not one of them:
/// `cel_struct::compile` already rewrites it to a global call.
fn qualified_function(target: &IdedExpr, function: &str) -> Option<String> {
    let name = format!("{}.{function}", qualified_name(target)?);
    let declared = crate::cel_versions::base_opts()
        .iter()
        .any(|o| o.functions.contains(&name.as_str()));
    declared.then_some(name)
}

fn is_index(c: &CallExpr) -> bool {
    (c.func_name == operators::INDEX || c.func_name == operators::OPT_INDEX)
        && c.args.len() == 2
        && c.target.is_none()
}

/// [`is_index`] or the `.?f` select: what the planner appends to an attribute.
fn is_qualifier(c: &CallExpr) -> bool {
    is_index(c) || (c.func_name == OPT_SELECT_FN && c.args.len() == 2 && c.target.is_none())
}

/// A ternary, which the planner makes an attribute (`planCallConditional`).
fn is_conditional(e: &IdedExpr) -> bool {
    matches!(&e.expr, Expr::Call(c)
        if c.func_name == operators::CONDITIONAL && c.args.len() == 3 && c.target.is_none())
}

fn is_optional(v: &Value) -> bool {
    <&OptionalValue>::try_from(v).is_ok()
}

fn is_none(v: &Value) -> bool {
    <&OptionalValue>::try_from(v).is_ok_and(|o| o.value().is_none())
}

/// A qualification that found its member.
fn is_present(result: &R) -> bool {
    matches!(result, Ok(v) if !is_none(v))
}

/// Whether the value of an optional has the member `field`.
fn has_member(operand: &Value, field: &str) -> bool {
    match <&OptionalValue>::try_from(operand)
        .ok()
        .and_then(|o| o.value())
    {
        Some(Value::Map(m)) => m
            .map
            .contains_key(&Key::String(Arc::new(field.to_string()))),
        Some(Value::Struct(s)) => s.field_value(field).is_some(),
        _ => false,
    }
}

/// An expression the cel-go planner turns into an attribute with qualifiers
/// (identifier, select, index, ternary) as opposed to a value computed by a call.
fn is_attr_like(e: &IdedExpr) -> bool {
    match &e.expr {
        Expr::Ident(_) | Expr::Select(_) => true,
        Expr::Call(c) => is_qualifier(c) || is_conditional(e),
        _ => false,
    }
}

/// The type identifiers every CEL environment declares
/// (`checker/standard.go` `StandardTypes`: the `typeParamIdent`s).
fn is_type_identifier(n: &str) -> bool {
    matches!(
        n,
        "int"
            | "uint"
            | "double"
            | "bool"
            | "string"
            | "bytes"
            | "list"
            | "map"
            | "null_type"
            | "type"
    )
}

/// `overloads.IsTypeConversionFunction`.
fn is_type_conversion(f: &str) -> bool {
    matches!(
        f,
        "bool"
            | "bytes"
            | "double"
            | "duration"
            | "dyn"
            | "int"
            | "string"
            | "timestamp"
            | "type"
            | "uint"
    )
}

/// An `InterpretableConst` after the planner's `decOptimize`
/// (`interpreter/decorators.go:107-124`): a literal, a list or map whose
/// elements are all constants (`maybeBuildListLiteral`, `maybeBuildMapLiteral`)
/// and a type conversion of a constant (`maybeOptimizeConstUnary`). A struct
/// (`Object{}`) is never folded.
fn is_const(e: &IdedExpr) -> bool {
    match &e.expr {
        Expr::Call(c) if crate::cel_conversions::is_guard(&c.func_name) => is_const(&c.args[0]),
        Expr::Literal(_) => true,
        Expr::List(l) => l.elements.iter().all(is_const),
        Expr::Map(m) => m.entries.iter().all(|en| match &en.expr {
            EntryExpr::MapEntry(me) => is_const(&me.key) && is_const(&me.value),
            EntryExpr::StructField(_) => false,
        }),
        // the `string()` argument guard of `cel_struct`
        Expr::Call(c) if c.func_name == STRING_ARG_FN && c.args.len() == 1 => is_const(&c.args[0]),
        Expr::Call(c) => {
            c.target.is_none()
                && c.args.len() == 1
                && is_type_conversion(&c.func_name)
                && is_const(&c.args[0])
        }
        _ => false,
    }
}

/// `maybeOptimizeSetMembership` (`decorators.go:222-291`): `x in <constant
/// list of primitives>` becomes an `evalSetMembership`, which is not an
/// `InterpretableCall`, so `Observe` charges it nothing.
fn is_set_membership(list: &IdedExpr) -> bool {
    let Expr::List(l) = &list.expr else {
        return false;
    };
    is_const(list)
        && l.elements.iter().all(|el| {
            matches!(
                &el.expr,
                Expr::Literal(
                    LiteralValue::Boolean(_)
                        | LiteralValue::Int(_)
                        | LiteralValue::UInt(_)
                        | LiteralValue::Double(_)
                        | LiteralValue::String(_)
                )
            )
        })
}

fn key_value(k: &Key) -> Value {
    match k {
        Key::Int(i) => Value::Int(*i),
        Key::Uint(u) => Value::UInt(*u),
        Key::Bool(b) => Value::Bool(*b),
        Key::String(s) => Value::String(s.clone()),
    }
}

impl<'a> Tracker<'a> {
    /// The cost increment of `Observe` followed by its limit check
    /// (`runtimecost.go` `if tracker.Limit != nil && tracker.cost > *tracker.Limit`).
    fn add(&mut self, n: u64) -> Result<(), CostEvalError> {
        self.cost = self.cost.saturating_add(n);
        match self.opts.limit {
            Some(limit) if self.cost > limit => Err(CostEvalError::LimitExceeded),
            _ => Ok(()),
        }
    }

    /// Evaluate `e`, accumulating what cel-go's `Observe` would have for every
    /// node the evaluation reaches. A node whose value is an [`ErrorValue`]
    /// (data that does not match its schema) evaluates to that error.
    fn walk(&mut self, e: &IdedExpr, ctx: &Context) -> R {
        let v = self.walk_activation(e, ctx)?;
        match ErrorValue::of(&v) {
            Some(err) => Err(CostEvalError::Exec(err.clone())),
            None => Ok(v),
        }
    }

    fn walk_activation(&mut self, e: &IdedExpr, ctx: &Context) -> R {
        if let Some(lazy) = self.lazy {
            if let Some(name) = lazy_access(e) {
                // `MapValue.Find`: evaluate the field on first access; an
                // unknown name is `no such key` from the lookup.
                lazy.ensure(&name, self.visible, self.opts);
                let mut scope = ctx.new_inner_scope();
                scope.add_variable_from_value(LAZY_VARIABLES_IDENT, lazy.bound_map());
                if let Some(Err(msg)) = lazy.lookup(&name) {
                    // The attribute and its qualifier are observed; the
                    // qualifier yields the error value.
                    self.add(SELECT_AND_IDENT_COST)?;
                    self.add(SELECT_AND_IDENT_COST)?;
                    return Err(CostEvalError::Exec(ExecutionError::function_error(
                        "variables",
                        msg,
                    )));
                }
                return self.walk_node(&rename_variables_operand(e), &scope);
            }
            if matches!(&e.expr, Expr::Ident(n) if n == "variables") {
                // The whole map (`Iterator.Next` evaluates every field).
                for (name, _) in &lazy.defs[..self.visible] {
                    lazy.ensure(name, self.visible, self.opts);
                }
                let mut scope = ctx.new_inner_scope();
                scope.add_variable_from_value("variables", lazy.bound_map());
                self.add(SELECT_AND_IDENT_COST)?;
                for (name, _) in &lazy.defs[..self.visible] {
                    if let Some(Err(msg)) = lazy.lookup(name) {
                        return Err(CostEvalError::Exec(ExecutionError::function_error(
                            "variables",
                            msg,
                        )));
                    }
                }
                return resolve(&scope, e);
            }
        }
        self.walk_node(e, ctx)
    }

    fn walk_node(&mut self, e: &IdedExpr, ctx: &Context) -> R {
        if is_const(e) {
            // `InterpretableConst`: zero cost.
            return resolve(ctx, e);
        }
        match &e.expr {
            // `InterpretableAttribute`: `SelectAndIdentCost` per attribute.
            // A standard type identifier (`int`, `string`, ...) is rewritten by
            // the checker to a type constant, so it costs nothing
            // (`checker/env.go` `typeIdent`s; `decorators.go` `decOptimize`).
            Expr::Ident(n) if is_type_identifier(n) => resolve(ctx, e),
            Expr::Ident(n) => {
                if let Some(var) = self.scope.iter_mut().rfind(|v| &v.name == n) {
                    let first_read = var.unread.take().unwrap_or(0);
                    self.add(first_read)?;
                }
                self.add(SELECT_AND_IDENT_COST)?;
                resolve(ctx, e)
            }
            Expr::Select(s) => self.walk_select(e, s, ctx),
            Expr::Call(c) => self.walk_call(e, c, ctx),
            Expr::List(l) => self.walk_list(e, l, ctx),
            Expr::Map(m) => self.walk_map(e, m, ctx),
            Expr::Comprehension(c) => self.walk_comprehension(c, ctx),
            Expr::Struct(st) => self.walk_struct(e, st, ctx),
            Expr::Literal(_) | Expr::Unspecified => resolve(ctx, e),
        }
    }

    /// `evalWatchAttr` / `evalWatchAttrQual` (`interpreter/decorators.go`)
    /// observe the node whether or not it resolved, so a relative attribute or
    /// computed qualifier that failed is still charged.
    fn observe_failed_attribute(&mut self, err: &CostEvalError) -> Result<(), CostEvalError> {
        match err {
            CostEvalError::LimitExceeded => Ok(()),
            _ => self.add(SELECT_AND_IDENT_COST),
        }
    }

    /// One qualifier of an attribute (`Qualifier`: `tracker.cost++`). In an
    /// optional chain it is observed only when the member is present
    /// (`interpreter/interpretable.go` `QualifyIfPresent`). The
    /// attribute itself is charged once, by its root (`evalWatchAttr`: the
    /// identifier arm of [`Self::walk`], or +1 for an attribute rooted in a call).
    /// A presence test charges `-SelectAndIdentCost` on the attribute unless
    /// `presenceTestHasCost` (`!tracker.presenceTestHasCost` -> `cost -= 1`).
    fn walk_select(&mut self, e: &IdedExpr, s: &SelectExpr, ctx: &Context) -> R {
        // the guard of `has()` is applied below, at no cost
        let tested = match &s.operand.expr {
            Expr::Call(c) if c.func_name == PRESENCE_OPERAND_FN => &c.args[0],
            _ => &*s.operand,
        };
        let operand = match self.walk(tested, ctx) {
            Ok(v) => v,
            Err(err) => {
                if !is_attr_like(tested) {
                    self.observe_failed_attribute(&err)?;
                }
                // the test-only node is observed (and discounted) even when
                // its operand failed
                if s.test && !self.opts.presence_test_has_cost {
                    self.cost = self.cost.saturating_sub(SELECT_AND_IDENT_COST);
                }
                return Err(err);
            }
        };
        if !is_attr_like(tested) {
            // a relative attribute over a computed operand is itself observed
            self.add(SELECT_AND_IDENT_COST)?;
        }
        let mut out = e.clone();
        if let Expr::Select(sel) = &mut out.expr {
            *sel.operand = alias(0);
        }
        // `applyQualifiers` (interpreter/attributes.go): once the chain is
        // optional, every later qualifier is applied through
        // `QualifyIfPresent`, the test-only one of `has()` included.
        let optional = is_optional(&operand);
        let result = if s.test {
            presence_value(operand.clone())
                .map_err(CostEvalError::Exec)
                .and_then(|v| resolve_aliased(ctx, &[v], &out))
        } else if optional {
            // optional at run time only, e.g. a bound variable
            opt_select(operand.clone(), Value::String(Arc::new(s.field.clone())))
                .map_err(CostEvalError::Exec)
        } else {
            resolve_aliased(ctx, std::slice::from_ref(&operand), &out)
        };
        let observed = !optional
            || if s.test {
                has_member(&operand, &s.field)
            } else {
                is_present(&result)
            };
        if !s.test || self.opts.presence_test_has_cost {
            if observed {
                self.add(SELECT_AND_IDENT_COST)?;
            }
        } else if !observed {
            // the test-only discount applies to an unobserved qualifier too
            self.cost = self.cost.saturating_sub(SELECT_AND_IDENT_COST);
        }
        // `has()` of a member that holds an error is that error
        // (`unstructuredMap.Find` returns it as the found value).
        if s.test {
            if let Value::Map(m) = &operand {
                let key = Key::String(Arc::new(s.field.clone()));
                if let Some(err) = m.map.get(&key).and_then(ErrorValue::of) {
                    return Err(CostEvalError::Exec(err.clone()));
                }
            }
        }
        result
    }

    fn walk_call(&mut self, e: &IdedExpr, c: &CallExpr, ctx: &Context) -> R {
        let f = c.func_name.as_str();
        // `evalConditional`: no direct cost, only the condition and the branch.
        if c.args.len() == 3 && f == operators::CONDITIONAL {
            let cond = expect_bool(self.walk(&c.args[0], ctx))?;
            self.branches.insert(e.id, cond);
            let branch = &c.args[if cond { 1 } else { 2 }];
            let before = self.cost;
            let out = self.walk(branch, ctx)?;
            // `planCallConditional` (interpreter/planner.go:429-453) takes a
            // branch that is an `InterpretableAttribute` as its raw
            // `Attribute` (`truthyAttr.Attr()`), so `conditionalAttribute.Resolve`
            // resolves it without the `evalWatchAttr` observation: the branch's
            // own `SelectAndIdentCost` is not charged (its qualifiers still are,
            // through their own observers). A presence test is left alone.
            let presence_test = matches!(&branch.expr, Expr::Select(s) if s.test);
            if is_attr_like(branch)
                && !is_conditional(branch)
                && !presence_test
                && !matches!(&branch.expr, Expr::Ident(n) if is_type_identifier(n))
                && !is_const(branch)
                && self.cost > before
            {
                self.cost -= SELECT_AND_IDENT_COST;
            }
            return Ok(out);
        }
        if c.args.len() == 2 && (f == operators::LOGICAL_OR || f == operators::LOGICAL_AND) {
            return self.walk_logical(f == operators::LOGICAL_OR, c, ctx);
        }
        // A lowered two-variable comprehension ([`crate::cel_two_var`]): cel-go
        // ranges over the operand itself, and each variable costs what an
        // identifier costs.
        if f == PAIRS_FN && c.args.len() == 1 {
            self.walk(&c.args[0], ctx)?;
            return resolve(ctx, e);
        }
        // The `{}` a `transformMap` accumulator starts as, mutable: a constant
        // (`InterpretableConst`), which costs nothing.
        if f == MUTABLE_MAP_FN && c.args.is_empty() {
            return resolve(ctx, e);
        }
        // Its result is the accumulator, which costs what reading it does.
        if f == FREEZE_FN && c.args.len() == 1 {
            let accu = self.walk(&c.args[0], ctx)?;
            return resolve_call(ctx, e, c, &[accu]);
        }
        if is_qualifier(c) {
            if matches!(&c.args[0].expr, Expr::Ident(n) if n.starts_with(PAIR_VAR_PREFIX)) {
                self.add(SELECT_AND_IDENT_COST)?;
                return resolve(ctx, e);
            }
            return self.walk_index(e, c, ctx);
        }

        // A call on a qualified name (`sets.contains(..)`, `lists.range(..)`,
        // `format.dns1123Label()`) is a call of the global function
        // `<namespace>.<name>` (cel-go `resolveFunction`): the namespace is not
        // an operand, and the cost is that of the dotted function.
        if let Some(name) = c.target.as_deref().and_then(|t| qualified_function(t, f)) {
            let mut global = c.clone();
            global.target = None;
            global.func_name = name;
            let mut out = e.clone();
            out.expr = Expr::Call(global);
            return self.walk_call(
                &out,
                match &out.expr {
                    Expr::Call(g) => g,
                    _ => unreachable!(),
                },
                ctx,
            );
        }
        // `evalOptionalOr` / `evalOptionalOrValue` (interpreter/interpretable.go)
        // are not `InterpretableCall`s: no cost, and the alternative is only
        // evaluated for an absent value.
        if let (Some(target), [alternative], "or" | "orValue") =
            (c.target.as_deref(), c.args.as_slice(), f)
        {
            let lhs = self.walk(target, ctx)?;
            let Ok(opt) = <&OptionalValue>::try_from(&lhs) else {
                return Err(ExecutionError::no_such_overload(f, Vec::new()).into());
            };
            return match opt.value() {
                Some(v) if f == "orValue" => Ok(v.clone()),
                Some(_) => Ok(lhs),
                None => self.walk(alternative, ctx),
            };
        }
        let mut operands: Vec<&IdedExpr> = Vec::new();
        if let Some(t) = &c.target {
            operands.push(t);
        }
        operands.extend(c.args.iter());
        // Every operand is evaluated before an error is returned
        // (`evalBinary.Eval`, `evalVarArgs.Eval`).
        let mut vals = Vec::with_capacity(operands.len());
        let mut first_err = None;
        let not_strictly_false = f == operators::NOT_STRICTLY_FALSE;
        for op in &operands {
            match self.walk(op, ctx) {
                Ok(v) => vals.push(v),
                Err(CostEvalError::LimitExceeded) => return Err(CostEvalError::LimitExceeded),
                Err(err) => {
                    first_err.get_or_insert(err);
                    vals.push(Value::Null);
                }
            }
        }
        let charged = !f.starts_with("__")
            && !(f == operators::IN && c.args.len() == 2 && is_set_membership(&c.args[1]));
        let result = match first_err {
            // `evalNotStrictlyFalse`: an error is not false.
            Some(_) if not_strictly_false => Ok(Value::Bool(true)),
            Some(err) => Err(err),
            None => {
                let shapes: Vec<Shape> = operands.iter().map(|op| self.shape(op)).collect();
                if shapes.iter().any(Shape::has_list_types)
                    || vals.iter().any(|v| ErrorValue::find(v).is_some())
                {
                    cel_unstructured::call(f, &vals, &shapes, |v| resolve_call(ctx, e, c, v))
                } else {
                    resolve_call(ctx, e, c, &vals)
                }
            }
        };
        if charged {
            self.add(call_cost(f, &vals, result.as_ref().ok()))?;
        }
        result
    }

    /// `evalOr` / `evalAnd` (no direct cost) with the short-circuit and error
    /// absorption of `objects.rs` `Value::resolve_val`.
    fn walk_logical(&mut self, or: bool, c: &CallExpr, ctx: &Context) -> R {
        let left = self.walk(&c.args[0], ctx);
        if let Err(CostEvalError::LimitExceeded) = left {
            return left;
        }
        let left = expect_bool(left);
        if let Ok(b) = left {
            if b == or {
                return Ok(Value::Bool(or));
            }
        }
        let right = match self.walk(&c.args[1], ctx)? {
            Value::Bool(b) => Some(b),
            _ => None,
        };
        match (&left, right) {
            (Ok(_), Some(r)) => Ok(Value::Bool(r)),
            (Err(_), Some(r)) if r == or => Ok(Value::Bool(or)),
            _ => Err(left
                .err()
                .unwrap_or(CostEvalError::Exec(ExecutionError::no_such_overload(
                    "cost",
                    Vec::new(),
                )))),
        }
    }

    /// `a[k]`, `a[?k]` and `a.?f` are qualifiers of the attribute `a`
    /// (`planCallIndex`, interpreter/planner.go) (`ConstantQualifier` for a
    /// constant key: `cost++`; `evalWatchAttrQual` for an attribute key: the
    /// key's own attribute observation is the qualifier observation). An
    /// absent optional ends the attribute before the key is resolved.
    fn walk_index(&mut self, e: &IdedExpr, c: &CallExpr, ctx: &Context) -> R {
        if let Some(lazy) = self.lazy {
            if is_variables_operand(&c.args[0]) {
                return self.walk_lazy_index(lazy, e, c, ctx);
            }
        }
        let computed_base = !is_attr_like(&c.args[0]);
        let base = match self.walk(&c.args[0], ctx) {
            Ok(base) => base,
            Err(err) => {
                if computed_base {
                    self.observe_failed_attribute(&err)?;
                }
                return Err(err);
            }
        };
        if computed_base {
            self.add(SELECT_AND_IDENT_COST)?;
        }
        if is_none(&base) {
            return Ok(base);
        }
        let optional = c.func_name != operators::INDEX || is_optional(&base);
        // a ternary key is observed as a qualifier, not as its own attribute
        let computed_key =
            is_const(&c.args[1]) || !is_attr_like(&c.args[1]) || is_conditional(&c.args[1]);
        let before = self.cost;
        let key = match self.walk(&c.args[1], ctx) {
            Ok(key) => key,
            Err(err) => {
                if computed_key && !optional {
                    self.observe_failed_attribute(&err)?;
                }
                return Err(err);
            }
        };
        let mut call = c.clone();
        call.args = vec![alias(0), alias(1)];
        let mut out = e.clone();
        out.expr = Expr::Call(call);
        // the `cel` crate swallows the error of a list's optional index
        let key_error = (optional && c.func_name != OPT_SELECT_FN)
            .then(|| list_index_error(&base, &key))
            .flatten();
        let result = match key_error {
            Some(err) => Err(CostEvalError::Exec(err)),
            None => resolve_aliased(ctx, &[base, key], &out),
        };
        let observed = !optional || is_present(&result);
        if computed_key {
            if observed {
                self.add(SELECT_AND_IDENT_COST)?;
            }
        } else if !observed && self.cost > before {
            // the attribute key was walked above, but never qualified
            self.cost -= SELECT_AND_IDENT_COST;
        }
        result
    }

    /// `MapValue.Get` / `Find` (`cel/lazy/lazy.go`) for a computed key,
    /// reachable through `dyn(variables)`: only the variable it names is
    /// evaluated.
    fn walk_lazy_index(
        &mut self,
        lazy: &LazyVariables,
        e: &IdedExpr,
        c: &CallExpr,
        ctx: &Context,
    ) -> R {
        let computed_key = is_const(&c.args[1]) || !is_attr_like(&c.args[1]);
        let key = self.walk(&c.args[1], ctx);
        if computed_key {
            match &key {
                Ok(_) => self.add(SELECT_AND_IDENT_COST)?,
                Err(err) => self.observe_failed_attribute(err)?,
            }
        }
        let key = key?;
        if let Value::String(name) = &key {
            lazy.ensure(name, self.visible, self.opts);
            if let Some(Err(msg)) = lazy.lookup(name) {
                return Err(CostEvalError::Exec(ExecutionError::function_error(
                    "variables",
                    msg,
                )));
            }
        }
        // The base over the variables evaluated so far.
        let mut scope = ctx.new_inner_scope();
        scope.add_variable_from_value("variables", lazy.bound_map());
        let outer = self.lazy.take();
        let base = self.walk(&c.args[0], &scope);
        self.lazy = outer;
        let base = base?;
        if !is_attr_like(&c.args[0]) {
            self.add(SELECT_AND_IDENT_COST)?;
        }
        let mut call = c.clone();
        call.args = vec![alias(0), alias(1)];
        let mut out = e.clone();
        out.expr = Expr::Call(call);
        resolve_aliased(ctx, &[base, key], &out)
    }

    /// An element of a constructor. `evalList` / `evalMap` / `evalObj` stop at
    /// the first element that errs, and the constructor node is still
    /// observed, so it costs `base`.
    fn walk_element(&mut self, e: &IdedExpr, ctx: &Context, base: u64) -> R {
        match self.walk(e, ctx) {
            Err(CostEvalError::Exec(err)) => {
                self.add(base)?;
                Err(CostEvalError::Exec(err))
            }
            other => other,
        }
    }

    /// `InterpretableConstructor`: `ListCreateBaseCost`.
    fn walk_list(&mut self, e: &IdedExpr, l: &ListExpr, ctx: &Context) -> R {
        let mut vals = Vec::with_capacity(l.elements.len());
        for el in &l.elements {
            vals.push(self.walk_element(el, ctx, LIST_CREATE_BASE_COST)?);
        }
        self.add(LIST_CREATE_BASE_COST)?;
        let mut list = l.clone();
        list.elements = (0..vals.len()).map(alias).collect();
        let mut out = e.clone();
        out.expr = Expr::List(list);
        resolve_aliased(ctx, &vals, &out)
    }

    /// `InterpretableConstructor`: `MapCreateBaseCost`.
    fn walk_map(&mut self, e: &IdedExpr, m: &MapExpr, ctx: &Context) -> R {
        let mut vals = Vec::new();
        let mut entries = Vec::with_capacity(m.entries.len());
        for en in &m.entries {
            let EntryExpr::MapEntry(me) = &en.expr else {
                return resolve(ctx, e);
            };
            let k = vals.len();
            vals.push(self.walk_element(&me.key, ctx, MAP_CREATE_BASE_COST)?);
            vals.push(self.walk_element(&me.value, ctx, MAP_CREATE_BASE_COST)?);
            entries.push(IdedEntryExpr {
                id: en.id,
                expr: EntryExpr::MapEntry(MapEntryExpr {
                    key: alias(k),
                    value: alias(k + 1),
                    optional: me.optional,
                }),
            });
        }
        self.add(MAP_CREATE_BASE_COST)?;
        let mut out = e.clone();
        out.expr = Expr::Map(MapExpr { entries });
        resolve_aliased(ctx, &vals, &out)
    }

    /// `InterpretableConstructor`: `StructCreateBaseCost` (`Object{}` /
    /// `JSONPatch{}`). The field values are walked here so the stock
    /// interpreter does not evaluate them unobserved.
    fn walk_struct(&mut self, e: &IdedExpr, s: &StructExpr, ctx: &Context) -> R {
        let mut vals = Vec::new();
        let mut entries = Vec::with_capacity(s.entries.len());
        for en in &s.entries {
            let EntryExpr::StructField(f) = &en.expr else {
                return resolve(ctx, e);
            };
            let k = vals.len();
            vals.push(self.walk_element(&f.value, ctx, STRUCT_CREATE_BASE_COST)?);
            entries.push(IdedEntryExpr {
                id: en.id,
                expr: EntryExpr::StructField(StructFieldExpr {
                    field: f.field.clone(),
                    value: alias(k),
                    optional: f.optional,
                }),
            });
        }
        self.add(STRUCT_CREATE_BASE_COST)?;
        let mut out = e.clone();
        out.expr = Expr::Struct(StructExpr {
            type_name: s.type_name.clone(),
            entries,
        });
        resolve_aliased(ctx, &vals, &out)
    }

    /// `evalFold`: no direct cost; the range, the initial value and every node
    /// of every iteration are observed. The loop is that of `objects.rs`
    /// `Expr::Comprehension` (condition first, then bind, then step).
    fn walk_comprehension(&mut self, c: &ComprehensionExpr, ctx: &Context) -> R {
        if is_bind(c) {
            return self.walk_bind(c, ctx);
        }
        let accu_init = self.walk(&c.accu_init, ctx)?;
        let range = self.walk(&c.iter_range, ctx)?;
        let items: Vec<Value> = match &range {
            Value::List(l) => l.iter().cloned().collect(),
            Value::Map(m) => m.map.keys().map(key_value).collect(),
            _ => {
                return Err(CostEvalError::Exec(ExecutionError::no_such_overload(
                    "cost",
                    Vec::new(),
                )))
            }
        };
        let item_shape = self.shape(&c.iter_range).item();
        let depth = self.scope.len();
        self.scope.push(ScopeVar {
            name: c.iter_var.clone(),
            shape: item_shape,
            unread: None,
        });
        let out = self.fold(c, ctx, accu_init, items);
        self.scope.truncate(depth);
        out
    }

    /// `cel.bind` (the `optMap` / `optFlatMap` expansion). cel-go evaluates
    /// the bound expression when it is first read (`folder.ResolveName`,
    /// `interpreter/interpretable.go`), so an unread one costs nothing. It is
    /// evaluated here up front, outside the limit, and its cost held back until
    /// that read: the only expressions bound are `value()` of an optional that
    /// has one, which cannot fail.
    fn walk_bind(&mut self, c: &ComprehensionExpr, ctx: &Context) -> R {
        let before = self.cost;
        // Held cost cannot exceed the limit: the read charges it.
        let limit = self.opts.limit.take();
        let value = self.walk(&c.accu_init, ctx);
        self.opts.limit = limit;
        let value = value?;
        let held = self.cost - before;
        self.cost = before;
        let mut inner = ctx.new_inner_scope();
        inner.add_variable_from_value(c.accu_var.clone(), value);
        let depth = self.scope.len();
        self.scope.push(ScopeVar {
            name: c.accu_var.clone(),
            shape: Shape::Plain,
            unread: Some(held),
        });
        let out = self.walk(&c.result, &inner);
        self.scope.truncate(depth);
        out
    }

    fn fold(
        &mut self,
        c: &ComprehensionExpr,
        ctx: &Context,
        accu_init: Value,
        items: Vec<Value>,
    ) -> R {
        let mut inner = ctx.new_inner_scope();
        inner.add_variable_from_value(c.accu_var.clone(), accu_init);
        for item in items {
            if !expect_bool(self.walk(&c.loop_cond, &inner))? {
                break;
            }
            inner.add_variable_from_value(c.iter_var.clone(), item);
            // cel-go folds an error into the accumulator, where `||` / `&&`
            // of a later iteration may absorb it.
            let accu = match self.walk(&c.loop_step, &inner) {
                Ok(v) => v,
                Err(CostEvalError::Exec(err)) => ErrorValue::into_value(err),
                Err(err) => return Err(err),
            };
            inner.add_variable_from_value(c.accu_var.clone(), accu);
        }
        self.walk(&c.result, &inner)
    }

    /// Which schema the value of `e` came from, if any.
    fn shape(&self, e: &IdedExpr) -> Shape<'a> {
        match &e.expr {
            Expr::Ident(n) => match self.scope.iter().rfind(|v| &v.name == n) {
                Some(var) => var.shape.clone(),
                None => self
                    .schemas
                    .and_then(|s| s.get(n.as_str()))
                    .map_or(Shape::Plain, |s| Shape::Schema(s)),
            },
            Expr::Select(s) if !s.test => self.shape(&s.operand).member(&s.field),
            Expr::List(l) => Shape::Items(l.elements.iter().map(|e| self.shape(e)).collect()),
            Expr::Call(c) if is_index(c) => {
                let base = self.shape(&c.args[0]);
                match &c.args[1].expr {
                    Expr::Literal(LiteralValue::String(key)) => base.member(key.inner()),
                    _ => base.item(),
                }
            }
            Expr::Call(c) => match (c.func_name.as_str(), &c.target, c.args.as_slice()) {
                (operators::CONDITIONAL, _, [_, a, b]) => match self.branches.get(&e.id) {
                    Some(true) => self.shape(a),
                    Some(false) => self.shape(b),
                    None => Shape::Plain,
                },
                // `unstructuredList.Add` keeps the list type
                (operators::ADD, _, [a, _]) => {
                    let a = self.shape(a);
                    if a.is_schema_list() {
                        a
                    } else {
                        Shape::Plain
                    }
                }
                ("value" | "orValue", Some(t), _) => self.shape(t),
                // `dyn` and the object-iterable guard of `cel_struct` return
                // their argument
                ("dyn" | OBJECT_ITERABLE_FN, None, [a]) => self.shape(a),
                _ => Shape::Plain,
            },
            _ => Shape::Plain,
        }
    }
}

/// A comprehension that binds a variable and iterates nothing.
fn is_bind(c: &ComprehensionExpr) -> bool {
    // `cel_struct::compile` guards every comprehension range.
    let range = match &c.iter_range.expr {
        Expr::Call(g) if g.func_name == OBJECT_ITERABLE_FN && g.args.len() == 1 => &g.args[0],
        _ => &c.iter_range,
    };
    matches!(&range.expr, Expr::List(l) if l.elements.is_empty())
        && matches!(&c.loop_cond.expr, Expr::Literal(LiteralValue::Boolean(b)) if !*b.inner())
}

/// `actualSize` (cost.go:544): the size of a `traits.Sizer`, else 1.
fn actual_size(v: &Value) -> u64 {
    match v {
        Value::String(s) => s.chars().count() as u64,
        Value::Bytes(b) => b.len() as u64,
        Value::List(l) => l.len() as u64,
        Value::Map(m) => m.map.len() as u64,
        _ => 1,
    }
}

/// `multiplyByCostFactor` (checker/cost.go:236): `ceil(x * factor)`.
fn ceil_factor(x: u64, factor: f64) -> u64 {
    (x as f64 * factor).ceil() as u64
}

/// `traversalCost` (cost.go:616).
fn traversal_cost(v: &Value) -> u64 {
    match v {
        Value::String(s) => (s.len() as f64 * STRING_TRAVERSAL_COST_FACTOR) as u64,
        Value::Bytes(b) => (b.len() as f64 * STRING_TRAVERSAL_COST_FACTOR) as u64,
        Value::List(l) => l.iter().map(traversal_cost).sum(),
        Value::Map(m) => m
            .map
            .iter()
            .map(|(k, v)| traversal_cost(&key_value(k)) + traversal_cost(v))
            .sum(),
        _ => 1,
    }
}

/// `selectorCostEstimate` (cost.go:75-82), `.Max`.
fn selector_cost(selector_length: u64) -> u64 {
    let parse = ceil_factor(selector_length, STRING_TRAVERSAL_COST_FACTOR);
    let requirement_count = ceil_factor(selector_length, 0.5);
    let requirement = ceil_factor(
        requirement_count,
        (LIST_CREATE_BASE_COST + STRUCT_CREATE_BASE_COST) as f64,
    );
    LIST_CREATE_BASE_COST + parse + requirement
}

/// cel-go `ext/lists.go` `trackAllocatingListCall`: `size * factor`, the call
/// dispatch (1) and the list allocation.
fn allocating_list_cost(factor: f64, size: u64) -> u64 {
    ((size as f64 * factor) as u64).saturating_add(1 + LIST_CREATE_BASE_COST)
}

/// `trackListSelfCompare`: a worst case O(n^2) pass, dearer for strings and
/// bytes, as told by the first element.
fn self_compare_cost(list: &[Value]) -> u64 {
    let size = list.len() as u64;
    let mut factor = 2.0;
    if list.first().is_some_and(|e| is_string(e) || is_bytes(e)) {
        factor += STRING_TRAVERSAL_COST_FACTOR;
    }
    allocating_list_cost(factor, size.saturating_mul(size))
}

/// The regex cost shared by `matches`, `find` and `findAll`.
fn regex_cost(text_size: u64, regex_size: u64) -> u64 {
    ceil_factor(1 + text_size, STRING_TRAVERSAL_COST_FACTOR)
        * ceil_factor(regex_size, REGEX_STRING_LENGTH_COST_FACTOR)
}

fn is_string(v: &Value) -> bool {
    matches!(v, Value::String(_))
}

fn is_bytes(v: &Value) -> bool {
    matches!(v, Value::Bytes(_))
}

/// `CostEstimator.CallCost` (`library/cost.go:99-233`); `None` is a nil
/// estimate, which falls through to the standard library costs.
fn library_call_cost(function: &str, args: &[Value], result: Option<&Value>) -> Option<u64> {
    match function {
        // An authorization check allows only two checks per expression.
        "check" => Some(350_000),
        "serviceAccount" | "path" | "group" | "resource" | "subresource" | "namespace" | "name"
        | "allowed" | "reason" | "error" | "errored" => Some(1),
        "fieldSelector" | "labelSelector" if args.len() >= 2 => {
            Some(selector_cost(actual_size(&args[1])))
        }
        "isSorted" | "sum" | "max" | "min" | "indexOf" | "lastIndexOf" => {
            Some(args.first().map(traversal_cost).unwrap_or(0))
        }
        // cel-go `ext/sets.go` `trackSetsCost(costFactor)`:
        // `callCost + uint64(float64(lhsSize*rhsSize)*costFactor)`, factor 1
        // for contains/intersects and 2 for equivalent.
        "sets.contains" | "sets.intersects" | "sets.equivalent" if args.len() >= 2 => {
            let factor = if function == "sets.equivalent" { 2 } else { 1 };
            Some(
                actual_size(&args[0])
                    .saturating_mul(actual_size(&args[1]))
                    .saturating_mul(factor)
                    .saturating_add(1),
            )
        }
        "url" | "lowerAscii" | "upperAscii" | "substring" | "trim" | "jsonpatch.escapeKey"
            if !args.is_empty() =>
        {
            Some(ceil_factor(
                actual_size(&args[0]),
                STRING_TRAVERSAL_COST_FACTOR,
            ))
        }
        "replace" | "split" if !args.is_empty() => Some(ceil_factor(
            actual_size(&args[0]) * 2,
            STRING_TRAVERSAL_COST_FACTOR,
        )),
        "join" if !args.is_empty() => Some(ceil_factor(
            result.map(actual_size).unwrap_or(1) * 2,
            STRING_TRAVERSAL_COST_FACTOR,
        )),
        "find" | "findAll" if args.len() >= 2 => {
            Some(regex_cost(actual_size(&args[0]), actual_size(&args[1])))
        }
        "cidr" | "isIP" | "isCIDR" if !args.is_empty() => Some(ceil_factor(
            actual_size(&args[0]),
            STRING_TRAVERSAL_COST_FACTOR,
        )),
        // overload `cidr_ip`: the IP member of a CIDR object (not a string).
        "ip" if !args.is_empty() => Some(if is_string(&args[0]) {
            ceil_factor(actual_size(&args[0]), STRING_TRAVERSAL_COST_FACTOR)
        } else {
            1
        }),
        "ip.isCanonical" if !args.is_empty() => Some(ceil_factor(
            actual_size(&args[0]) * 2,
            STRING_TRAVERSAL_COST_FACTOR,
        )),
        "masked"
        | "prefixLength"
        | "family"
        | "isUnspecified"
        | "isLoopback"
        | "isLinkLocalMulticast"
        | "isLinkLocalUnicast"
        | "isGlobalUnicast" => Some(1),
        // overload `cidr_contains_ip_string`.
        "containsIP" if args.len() >= 2 => {
            let cidr = actual_size(&args[0]);
            let mut cost = ceil_factor(cidr + cidr, STRING_TRAVERSAL_COST_FACTOR);
            if is_string(&args[1]) {
                cost += ceil_factor(actual_size(&args[1]), STRING_TRAVERSAL_COST_FACTOR);
            }
            Some(cost)
        }
        // overload `cidr_contains_cidr_string`.
        "containsCIDR" if args.len() >= 2 => {
            let cidr = actual_size(&args[0]);
            let mut cost = ceil_factor(cidr + cidr, STRING_TRAVERSAL_COST_FACTOR);
            cost += ceil_factor(cidr, STRING_TRAVERSAL_COST_FACTOR) + 1;
            if is_string(&args[1]) {
                cost += ceil_factor(actual_size(&args[1]), STRING_TRAVERSAL_COST_FACTOR);
            }
            Some(cost)
        }
        "quantity" | "isQuantity" | "semver" | "isSemver" if !args.is_empty() => Some(ceil_factor(
            actual_size(&args[0]),
            STRING_TRAVERSAL_COST_FACTOR,
        )),
        // `validate` (cost.go:211-234): the string traversal times the format's
        // `MaxRegexSize`, as `matches` charges a regex.
        "validate" if args.len() >= 2 => crate::cel_format::max_regex_size(&args[0])
            .map(|max| regex_cost(actual_size(&args[1]), max)),
        // The `ext/lists.go` cost trackers. `trackListOutputSize`: the result
        // list's size.
        "lists.range" => Some(allocating_list_cost(
            1.0,
            result.map(actual_size).unwrap_or(1),
        )),
        "slice" | "reverse" if matches!(args.first(), Some(Value::List(_))) => Some(
            allocating_list_cost(1.0, result.map(actual_size).unwrap_or(1)),
        ),
        // `trackListFlatten`: the input size times the flatten depth.
        "flatten" if matches!(args.first(), Some(Value::List(_))) => {
            let depth = match args.get(1) {
                Some(Value::Int(depth)) => *depth as f64,
                _ => 1.0,
            };
            Some(allocating_list_cost(depth, actual_size(&args[0])))
        }
        // `trackListDistinct` and `trackListSort`.
        "distinct" | "sort" => match args.first() {
            Some(Value::List(list)) => Some(self_compare_cost(list)),
            _ => None,
        },
        // `trackListSortBy`: over the list of sort keys.
        "@sortByAssociatedKeys" => match args.get(1) {
            Some(Value::List(keys)) => Some(self_compare_cost(keys)),
            _ => None,
        },
        "format.named" => Some(1),
        "sign" | "asInteger" | "isInteger" | "asApproximateFloat" | "isGreaterThan"
        | "isLessThan" | "compareTo" | "add" | "sub" | "major" | "minor" | "patch" => Some(1),
        "getScheme" | "getHostname" | "getHost" | "getPort" | "getEscapedPath" | "getQuery" => {
            Some(1)
        }
        // The Kubernetes types (quantity, IP, CIDR, format, URL, semver,
        // authorizer values) compare at unit cost.
        operators::EQUALS if args.len() == 2 && matches!(args[0], Value::Opaque(_)) => Some(1),
        _ => None,
    }
}

/// `CostEstimator.CallCost`, then the standard library switch of
/// `CostTracker.costCall` (`runtimecost.go`), keyed by the overload that the
/// operand types select.
pub fn call_cost(function: &str, args: &[Value], result: Option<&Value>) -> u64 {
    if let Some(cost) = library_call_cost(function, args, result) {
        return cost;
    }
    let size = |i: usize| args.get(i).map(actual_size).unwrap_or(1);
    let both_strings = args.len() >= 2 && is_string(&args[0]) && is_string(&args[1]);
    let both_bytes = args.len() >= 2 && is_bytes(&args[0]) && is_bytes(&args[1]);
    match function {
        // O(n): starts_with_string, ends_with_string, string_to_bytes,
        // bytes_to_string, ext quote/format string.
        "startsWith" | "endsWith" | STRING_FORMAT_FN | "strings.quote" | "quote" | "bytes"
            if args.first().is_some_and(is_string) =>
        {
            ceil_factor(size(0), STRING_TRAVERSAL_COST_FACTOR)
        }
        "string" if args.first().is_some_and(is_bytes) => {
            ceil_factor(size(0), STRING_TRAVERSAL_COST_FACTOR)
        }
        // in_list: O(n); "If a list is composed entirely of constant values
        // this is O(1), but we don't account for that here."
        operators::IN if args.len() == 2 && matches!(args[1], Value::List(_)) => size(1),
        // O(min(m, n)): ordering of strings/bytes, and (in)equality of anything.
        operators::LESS
        | operators::GREATER
        | operators::LESS_EQUALS
        | operators::GREATER_EQUALS
            if both_strings || both_bytes =>
        {
            ceil_factor(size(0).min(size(1)), STRING_TRAVERSAL_COST_FACTOR)
        }
        operators::EQUALS | operators::NOT_EQUALS if args.len() >= 2 => {
            ceil_factor(size(0).min(size(1)), STRING_TRAVERSAL_COST_FACTOR)
        }
        // O(m+n): add_string, add_bytes.
        operators::ADD if both_strings || both_bytes => {
            ceil_factor(size(0) + size(1), STRING_TRAVERSAL_COST_FACTOR)
        }
        // O(nm): matches_string.
        "matches" if args.len() >= 2 && is_string(&args[0]) => regex_cost(size(0), size(1)),
        // O(nm): contains_string.
        "contains" if both_strings => {
            ceil_factor(size(0), STRING_TRAVERSAL_COST_FACTOR)
                * ceil_factor(size(1), STRING_TRAVERSAL_COST_FACTOR)
        }
        // O(1): everything else (`default: cost++`).
        _ => 1,
    }
}

/// The `cel.Error` of `activation.go`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetError {
    pub detail: String,
    /// `Cause == ErrOutOfBudget`.
    pub out_of_budget: bool,
}

fn out_of_budget() -> BudgetError {
    BudgetError {
        detail: OUT_OF_BUDGET_DETAIL.to_string(),
        out_of_budget: true,
    }
}

/// The budget half of `evaluationActivation.Evaluate` (`activation.go:
/// 143-174`): charge the composition (variable) cost, then the actual cost,
/// against `remaining_budget`; the remaining budget, or the out-of-budget
/// error that stops all further evaluation.
pub fn charge_budget(
    composition_cost: Option<i64>,
    rt_cost: u64,
    remaining_budget: i64,
) -> Result<i64, BudgetError> {
    let mut remaining = remaining_budget;
    // budget may be spent due to lazy evaluation of composited variables
    if let Some(composition) = composition_cost {
        if composition > remaining {
            return Err(out_of_budget());
        }
        remaining -= composition;
    }
    // `evalDetails == nil` / `ActualCost() == nil` cannot occur here: every
    // evaluation reports its cost.
    if rt_cost > i64::MAX as u64 || rt_cost as i64 > remaining {
        return Err(out_of_budget());
    }
    Ok(remaining - rt_cost as i64)
}

/// `evaluationActivation.Evaluate` from the evaluation on (`activation.go:
/// 132-189`): [`charge_budget`] for `evaluate`'s cost. Returns the evaluation
/// result (an `Err` is `evaluation.Error`'s detail) and the remaining budget;
/// the `BudgetError` is the error returned instead of an `EvaluationResult`.
pub fn evaluate_with_budget(
    expression: &str,
    evaluate: impl FnOnce() -> (Result<Value, CostEvalError>, u64),
    composition_cost: Option<i64>,
    remaining_budget: i64,
) -> Result<(Result<Value, String>, i64), BudgetError> {
    let (result, rt_cost) = evaluate();
    let remaining = charge_budget(composition_cost, rt_cost, remaining_budget)?;
    match result {
        Err(e) => Ok((
            Err(format!("expression '{expression}' resulted in error: {e}")),
            remaining,
        )),
        Ok(v) => Ok((Ok(v), remaining)),
    }
}
