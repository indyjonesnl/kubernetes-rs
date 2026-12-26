//! CEL (`x-kubernetes-validations`) enforcement for CustomResourceDefinitions
//! and the custom resources they govern.
//!
//! Upstream reference:
//! - `staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel`
//! - `test/e2e/apimachinery/crd_validation_rules.go`
//!
//! Each entry in `spec.versions[].schema.openAPIV3Schema.x-kubernetes-validations`
//! is a `{rule, message, fieldPath?, reason?, optionalOldSelf?}` map. The rule
//! is a CEL expression evaluated with `self` bound to the JSON node the rule
//! is attached to, and (on UPDATE) `oldSelf` bound to the corresponding node
//! from the prior version of the object. A rule that evaluates to `false`
//! rejects the request with the rule's `message`.
//!
//! This module implements three concerns:
//!   1. CRD-time validation: parse + compile every rule when the CRD is
//!      created/updated so syntax errors, references to unknown properties,
//!      and runaway expression cost are rejected before they reach storage.
//!   2. CR-time validation: evaluate every rule against the incoming CR (and
//!      its prior version, for transition rules) on CREATE/UPDATE/PATCH.
//!   3. Cost limits: a coarse heuristic mirroring K8s' default 10M-token
//!      estimated cost budget — sufficient to reject obviously expensive
//!      rules at compile time and runaway evaluations at runtime.

use kubernetes_rs_cel::cel_cost::{
    CostEvalError, CostOptions, MAX_EVALUATED_MESSAGE_EXPRESSION_SIZE_BYTES,
    RUNTIME_CEL_COST_BUDGET,
};
use kubernetes_rs_cel::cel_env::ExpectedOutput;
use kubernetes_rs_cel::cel_struct::CompiledExpression;
use kubernetes_rs_cel::cel_versions::{compile_failure, EnvSet, EnvType};
use kubernetes_rs_cel::{cel_checker_shadow, cel_schema_types};
use kubernetes_rs_cel::{CELContext, CELEvaluator};
use kubernetes_rs_common::resources::{
    CustomResource, CustomResourceDefinition, CustomResourceDefinitionSpec, JSONSchemaProps,
    JSONSchemaPropsOrArray, JSONSchemaPropsOrBool,
};
use kubernetes_rs_common::schema_validation::PathSeg;
use kubernetes_rs_common::{Error, Result};
use kubernetes_rs_validation_base::field::{Error as FieldError, Path};
use std::collections::HashSet;

/// `StaticEstimatedCostLimit` (apiextensions validation.go:56-58): the largest
/// allowed estimated cost of one rule.
const DEFAULT_RULE_COST_LIMIT: u64 = 10_000_000;

/// `StaticEstimatedCRDCostLimit` (validation.go:60-61): the largest allowed
/// total estimated cost of all the rules of a CRD.
const STATIC_ESTIMATED_CRD_COST_LIMIT: u64 = 100_000_000;

/// `supportedValidationReason` (apiextensions validation.go:66-71), in
/// `sets.String.List()` (sorted) order.
const SUPPORTED_VALIDATION_REASON: [&str; 4] = [
    "FieldValueDuplicate",
    "FieldValueForbidden",
    "FieldValueInvalid",
    "FieldValueRequired",
];

/// The detail of every out-of-budget error (`validation.go:381,431`).
pub const OUT_OF_COST_BUDGET: &str =
    "validation failed due to running out of cost budget, no further validation rules will be run";

/// `ruleErrorString` (`validation.go:764-769`).
fn rule_error_string(message: &str, rule: &str) -> String {
    if !message.is_empty() {
        message.trim().to_string()
    } else {
        rule.trim().to_string()
    }
}

/// The per-rule budget accounting of `validateExpressions`
/// (`validation.go:380-434`, `:446-452`): evaluate `rule` under
/// `celconfig.PerCallLimit`, charge its actual cost to `remaining_budget`, and
/// map the outcomes.
///
/// `Err` is the message of an error that stops every further rule (budget
/// exhausted, or the per-call limit exceeded); `Ok(Err)` is an ordinary
/// evaluation error of this rule (`"%v evaluating rule: %v"`), after which
/// evaluation continues.
fn evaluate_rule_with_budget(
    evaluator: &mut CELEvaluator,
    rule: &str,
    message: &str,
    ctx: &CELContext,
    remaining_budget: &mut i64,
) -> std::result::Result<std::result::Result<bool, String>, String> {
    let (result, rt_cost) = evaluator.evaluate_with_cost(rule, ctx, CostOptions::default());
    finish_rule_evaluation(result, rt_cost, rule, message, remaining_budget)
}

/// [`evaluate_rule_with_budget`] over the validator's prebuilt program.
fn evaluate_rule_program(
    program: &ProgramResult,
    rule: &str,
    message: &str,
    ctx: &CELContext,
    remaining_budget: &mut i64,
) -> std::result::Result<std::result::Result<bool, String>, String> {
    let (result, rt_cost) = run_program(program, ctx, CostOptions::default());
    finish_rule_evaluation(result, rt_cost, rule, message, remaining_budget)
}

/// [`failure_detail`] over the validator's prebuilt messageExpression program
/// (`None`: no messageExpression, or it did not compile).
fn failure_detail_program(
    message_program: Option<&ProgramResult>,
    message_expression: &str,
    message: &str,
    ctx: &CELContext,
    remaining_budget: &mut i64,
) -> std::result::Result<String, String> {
    let Some(program) = message_program else {
        return Ok(message.to_string());
    };
    let (result, rt_cost) = run_program(program, ctx, CostOptions::default());
    match finish_message_expression(result, rt_cost, message_expression, remaining_budget) {
        Ok(detail) => Ok(detail),
        Err(MessageExpressionError::Stop(e)) => Err(e),
        Err(MessageExpressionError::Fallback(e)) => {
            tracing::debug!("{e}");
            Ok(message.to_string())
        }
    }
}

/// The outcome of evaluating a program under `opts` (an unbuilt program is
/// the compile error of the evaluator: `compile`, cost 0).
type ProgramResult = std::result::Result<std::sync::Arc<CompiledExpression>, String>;

/// Run `program` without compiling it.
fn run_program(
    program: &ProgramResult,
    ctx: &CELContext,
    opts: CostOptions,
) -> (std::result::Result<cel::Value, CostEvalError>, u64) {
    match program {
        Ok(p) => CELEvaluator::evaluate_program_with_cost(p, ctx, opts),
        Err(e) => (
            Err(CostEvalError::Exec(cel::ExecutionError::function_error(
                "compile",
                e.clone(),
            ))),
            0,
        ),
    }
}

/// The budget accounting of [`evaluate_rule_with_budget`] over an evaluation
/// that already ran.
fn finish_rule_evaluation(
    result: std::result::Result<cel::Value, CostEvalError>,
    rt_cost: u64,
    rule: &str,
    message: &str,
    remaining_budget: &mut i64,
) -> std::result::Result<std::result::Result<bool, String>, String> {
    // `*rtCost > math.MaxInt64 || int64(*rtCost) > remainingBudget`
    if rt_cost > i64::MAX as u64 || rt_cost as i64 > *remaining_budget {
        *remaining_budget = -1;
        return Err(OUT_OF_COST_BUDGET.to_string());
    }
    *remaining_budget -= rt_cost as i64;
    match result {
        Err(CostEvalError::LimitExceeded) => {
            *remaining_budget = -1;
            Err(format!(
                "'{}': no further validation rules will be run due to call cost exceeds limit for rule: {}",
                CostEvalError::LimitExceeded,
                rule_error_string(message, rule)
            ))
        }
        Err(e) => {
            let text = cel_go_error_text(&e);
            let rule = rule_error_string(message, rule);
            // validation.go:439-451
            Ok(Err(if text.starts_with("no such overload") {
                format!("'{text}': call arguments did not match a supported operator, function or macro signature for rule: {rule}")
            } else {
                format!("{text} evaluating rule: {rule}")
            }))
        }
        Ok(cel::Value::Bool(b)) => Ok(Ok(b)),
        Ok(other) => Ok(Err(format!(
            "CEL expression did not return a boolean: {other:?} evaluating rule: {}",
            rule_error_string(message, rule)
        ))),
    }
}

/// The text cel-go gives the runtime errors every CRD author sees in a
/// failed rule (`common/types/err.go`, `int.go`, `uint.go`, `list.go`,
/// `map.go`): `no such key: k`, `division by zero`, `modulus by zero`,
/// `integer overflow`, `unsigned integer overflow`, `index out of bounds: n`.
/// Anything without a cel-go equivalent keeps its own text.
fn cel_go_error_text(e: &CostEvalError) -> String {
    use cel::{ExecutionError as E, Value as V};
    let CostEvalError::Exec(exec) = e else {
        return e.to_string();
    };
    match exec {
        // cel-go's `types.NewErr(...)` carries the bare message.
        E::FunctionError { message, .. } => message.clone(),
        E::NoSuchKey(k) => format!("no such key: {k}"),
        E::DivisionByZero(_) => "division by zero".to_string(),
        E::RemainderByZero(_) => "modulus by zero".to_string(),
        E::Overflow(_, V::UInt(_), _) => "unsigned integer overflow".to_string(),
        E::Overflow(..) => "integer overflow".to_string(),
        E::IndexOutOfBounds(V::Int(n)) => format!("index out of bounds: {n}"),
        E::IndexOutOfBounds(V::UInt(n)) => format!("index out of bounds: {n}"),
        _ => e.to_string(),
    }
}

/// Why `evalMessageExpression` did not produce a message.
#[derive(Debug, PartialEq, Eq)]
pub enum MessageExpressionError {
    /// `cel.ErrorTypeInternal` / `cel.ErrorTypeInvalid`: stops every further
    /// rule (the budget is left at -1).
    Stop(String),
    /// A plain `cel.Error`: logged at V(2), the rule's `message` is used and
    /// evaluation continues with the cost charged.
    Fallback(String),
}

/// `evalMessageExpression` (`validation.go:694-747`): evaluate `expression`
/// under `opts` (`PerCallLimit`), charge its actual cost to
/// `remaining_budget`, and return the trimmed message string.
///
/// Upstream's caller (`validation.go:476-491`) turns `Stop` into an error and
/// returns -1 as the remaining budget, and falls back to the rule's `message`
/// (`ruleMessageOrDefault`) on `Fallback`.
pub fn eval_message_expression(
    evaluator: &mut CELEvaluator,
    expression: &str,
    ctx: &CELContext,
    remaining_budget: &mut i64,
    opts: CostOptions,
) -> std::result::Result<String, MessageExpressionError> {
    let (result, rt_cost) = evaluator.evaluate_with_cost(expression, ctx, opts);
    finish_message_expression(result, rt_cost, expression, remaining_budget)
}

/// [`eval_message_expression`] over an evaluation that already ran.
fn finish_message_expression(
    result: std::result::Result<cel::Value, CostEvalError>,
    rt_cost: u64,
    expression: &str,
    remaining_budget: &mut i64,
) -> std::result::Result<String, MessageExpressionError> {
    // `*rtCost > math.MaxInt64 || int64(*rtCost) > remainingBudget`
    if rt_cost > i64::MAX as u64 || rt_cost as i64 > *remaining_budget {
        *remaining_budget = -1;
        return Err(MessageExpressionError::Stop(
            "messageExpression evaluation failed due to running out of cost budget, no further validation rules will be run"
                .to_string(),
        ));
    }
    let value = match result {
        Err(CostEvalError::LimitExceeded) => {
            *remaining_budget = -1;
            return Err(MessageExpressionError::Stop(format!(
                "no further validation rules will be run due to call cost exceeds limit for messageExpression: {expression:?}"
            )));
        }
        Err(e) => {
            *remaining_budget -= rt_cost as i64;
            return Err(MessageExpressionError::Fallback(format!(
                "messageExpression evaluation failed due to: {e}"
            )));
        }
        Ok(v) => v,
    };
    *remaining_budget -= rt_cost as i64;
    let cel::Value::String(message) = value else {
        return Err(MessageExpressionError::Fallback(
            "messageExpression failed to convert to string".to_string(),
        ));
    };
    // `strings.TrimSpace`; `len` is in bytes; `hasNewlines` matches `[\n]+`.
    let trimmed = message.trim();
    if trimmed.len() as i64 > MAX_EVALUATED_MESSAGE_EXPRESSION_SIZE_BYTES {
        Err(MessageExpressionError::Fallback(format!(
            "messageExpression beyond allowable length of {MAX_EVALUATED_MESSAGE_EXPRESSION_SIZE_BYTES}"
        )))
    } else if trimmed.contains('\n') {
        Err(MessageExpressionError::Fallback(
            "messageExpression should not contain line breaks".to_string(),
        ))
    } else if trimmed.is_empty() {
        Err(MessageExpressionError::Fallback(
            "messageExpression should evaluate to a non-empty string".to_string(),
        ))
    } else {
        Ok(trimmed.to_string())
    }
}

/// The failure detail of `validateExpressions` (`validation.go:469-496`):
/// the evaluated `messageExpression` when it succeeds, else the rule's
/// `message`. `Err` is the message of an error that stops every further rule.
fn failure_detail(
    evaluator: &mut CELEvaluator,
    message_expression: &str,
    message: &str,
    ctx: &CELContext,
    remaining_budget: &mut i64,
) -> std::result::Result<String, String> {
    if message_expression.is_empty() {
        return Ok(message.to_string());
    }
    match eval_message_expression(
        evaluator,
        message_expression,
        ctx,
        remaining_budget,
        CostOptions::default(),
    ) {
        Ok(detail) => Ok(detail),
        Err(MessageExpressionError::Stop(e)) => Err(e),
        Err(MessageExpressionError::Fallback(e)) => {
            tracing::debug!("{e}");
            Ok(message.to_string())
        }
    }
}

/// A single CEL validation rule extracted from `x-kubernetes-validations[]`.
#[derive(Debug, Clone)]
pub struct ValidationRule {
    pub rule: String,
    pub message: String,
    /// `messageExpression`; empty when unset.
    pub message_expression: String,
    /// Path inside the schema this rule was attached to, as a vector of
    /// property names (`["spec", "replicas"]`). Used to locate the JSON node
    /// the rule applies to on the incoming CR.
    pub path: Vec<String>,
    /// `optionalOldSelf` (KEP-4008).
    pub optional_old_self: bool,
    /// The schema node the rule is attached to; `self` is converted with it
    /// (`UnstructuredToVal`). `None` converts schema-blind.
    pub schema: Option<JSONSchemaProps>,
}

/// Extract every `x-kubernetes-validations[]` entry from `schema`, recursing
/// into `properties`, `items`, and `additionalProperties`. The returned rules
/// carry the JSONPath segment at which they live so the evaluator can bind
/// `self` to the right sub-tree.
pub fn collect_rules(schema: &JSONSchemaProps) -> Vec<ValidationRule> {
    let mut out = Vec::new();
    collect_rules_recursive(schema, &mut Vec::new(), &mut out);
    out
}

fn collect_rules_recursive(
    schema: &JSONSchemaProps,
    path: &mut Vec<String>,
    out: &mut Vec<ValidationRule>,
) {
    if let Some(rules) = &schema.x_kubernetes_validations {
        for raw in rules {
            if let Some(obj) = raw.as_object() {
                let rule = obj
                    .get("rule")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if rule.is_empty() {
                    continue;
                }
                let message = obj
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("failed rule")
                    .to_string();
                let message_expression = obj
                    .get("messageExpression")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                out.push(ValidationRule {
                    rule,
                    message,
                    message_expression,
                    path: path.clone(),
                    optional_old_self: obj
                        .get("optionalOldSelf")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false),
                    schema: Some(schema.clone()),
                });
            }
        }
    }

    if let Some(properties) = &schema.properties {
        for (name, child) in properties {
            path.push(name.clone());
            collect_rules_recursive(child, path, out);
            path.pop();
        }
    }
}

/// Whether `schema` or anything the evaluator walks beneath it (`properties`,
/// `additionalProperties`, `items`) carries a rule: upstream's
/// `cel.NewValidator(...) != nil`, i.e. `hasXValidations` (validation.go:896-917).
/// That gate does NOT look at `allOf`: a schema whose only rules sit under
/// `allOf` gets no validator at all (they are evaluated only when another rule
/// elsewhere makes the validator exist; see `CelWalk::validate`).
pub fn schema_has_rules(schema: &JSONSchemaProps) -> bool {
    use kubernetes_rs_common::resources::crd::{JSONSchemaPropsOrArray, JSONSchemaPropsOrBool};
    if schema
        .x_kubernetes_validations
        .as_ref()
        .is_some_and(|r| !r.is_empty())
    {
        return true;
    }
    if schema
        .properties
        .as_ref()
        .is_some_and(|p| p.values().any(schema_has_rules))
    {
        return true;
    }
    if let Some(JSONSchemaPropsOrBool::Schema(s)) = schema.additional_properties.as_deref() {
        if schema_has_rules(s) {
            return true;
        }
    }
    if let Some(JSONSchemaPropsOrArray::Schema(s)) = schema.items.as_deref() {
        if schema_has_rules(s) {
            return true;
        }
    }
    false
}

/// Return the first `self.<ident>` access in `rule`, or `None` if there is
/// no plain `self.X` reference (rules may still legitimately use `self` as
/// a scalar — `self > 0` — and we leave those alone).
pub fn first_self_reference(rule: &str) -> Option<String> {
    let bytes = rule.as_bytes();
    let mut i = 0;
    while i + 4 < bytes.len() {
        if &bytes[i..i + 5] == b"self." {
            // Ensure it's not a longer identifier ending in "self." (e.g. "myself.")
            let prev_ok = i == 0 || !is_ident_byte(bytes[i - 1]);
            if prev_ok {
                let mut j = i + 5;
                let start = j;
                while j < bytes.len() && is_ident_byte(bytes[j]) {
                    j += 1;
                }
                if j > start {
                    if let Ok(name) = std::str::from_utf8(&bytes[start..j]) {
                        return Some(name.to_string());
                    }
                }
            }
        }
        i += 1;
    }
    None
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Return true if `rule` references the `oldSelf` identifier. K8s treats such
/// rules as "transition rules" and skips them on CREATE rather than evaluating
/// against an undefined binding. `UsesOldSelf` (compilation.go:227-232) is read
/// from the parsed expression, so `oldSelf` inside a string literal does not
/// count.
pub fn rule_references_old_self(rule: &str) -> bool {
    // The parser can panic on malformed input.
    std::panic::catch_unwind(|| {
        cel::Program::compile(rule).is_ok_and(|p| p.references().variables().contains(&"oldSelf"))
    })
    .unwrap_or(false)
}

/// `preexistingExpressions` (apiextensions validation.go:153-156): the rules
/// and messageExpressions the stored CRD already carries.
#[derive(Debug, Default, Clone)]
pub struct PreexistingExpressions {
    pub rules: HashSet<String>,
    pub message_expressions: HashSet<String>,
}

impl PreexistingExpressions {
    /// `RuleEnv` (validation.go:158-163): a rule already stored on the CRD
    /// compiles in `StoredExpressions`, any other in `NewExpressions` at the
    /// compatibility version.
    pub fn rule_env(&self, expression: &str) -> EnvType {
        if self.rules.contains(expression) {
            EnvType::StoredExpressions
        } else {
            EnvType::NewExpressions
        }
    }

    /// `MessageExpressionEnv` (validation.go:165-170).
    pub fn message_expression_env(&self, expression: &str) -> EnvType {
        if self.message_expressions.contains(expression) {
            EnvType::StoredExpressions
        } else {
            EnvType::NewExpressions
        }
    }
}

/// `findPreexistingExpressions` (apiextensions validation.go:172-183): every
/// `x-kubernetes-validations[].rule` and non-empty `messageExpression`
/// anywhere in any version's schema (`SchemaHas`, validation.go:1659, walks
/// the whole schema and `findPreexistingExpressionsInSchema` never stops it,
/// :185-195). The deprecated top-level `spec.validation` is v1-only and not
/// modelled.
pub fn find_preexisting_expressions(spec: &CustomResourceDefinitionSpec) -> PreexistingExpressions {
    use std::cell::RefCell;
    let found = RefCell::new(PreexistingExpressions::default());
    for v in &spec.versions {
        if let Some(schema) = v.schema.as_ref().and_then(|s| s.open_apiv3_schema.as_ref()) {
            kubernetes_rs_validation::crd::schema_has(schema, &|s| {
                for raw in s.x_kubernetes_validations.iter().flatten() {
                    if let Some(rule) = raw.get("rule").and_then(|r| r.as_str()) {
                        found.borrow_mut().rules.insert(rule.to_string());
                    }
                    if let Some(me) = raw
                        .get("messageExpression")
                        .and_then(|r| r.as_str())
                        .filter(|m| !m.is_empty())
                    {
                        found
                            .borrow_mut()
                            .message_expressions
                            .insert(me.to_string());
                    }
                }
                false
            });
        }
    }
    found.into_inner()
}

/// `multiplyWithOverflowGuard` (validation.go:1335-1343).
fn multiply_with_overflow_guard(base_cost: u64, cardinality: u64) -> u64 {
    if base_cost == 0 {
        // an empty rule can return 0, so guard for that here
        0
    } else if u64::MAX / base_cost < cardinality {
        u64::MAX
    } else {
        base_cost * cardinality
    }
}

/// `getExpressionCost` (validation.go:1345-1350): the rule's static cost
/// times the cardinality the parent schemas bound, or, if some parent is
/// unbounded, the worst case from the minimum serialized size
/// (`maxCardinality`, compilation.go:357).
fn get_expression_cost(
    max_cost: u64,
    max_cardinality: Option<u64>,
    min_serialized_size: i64,
) -> u64 {
    match max_cardinality {
        Some(c) => multiply_with_overflow_guard(max_cost, c),
        None => multiply_with_overflow_guard(
            max_cost,
            kubernetes_rs_cel::cel_crd_cost::max_cardinality(min_serialized_size),
        ),
    }
}

/// `extractMaxElements` (cel_validation.go:297-326): the factor by which the
/// schema increases the cardinality of its children; `None` is unbounded.
fn extract_max_elements(schema: &JSONSchemaProps) -> Option<u64> {
    let zero_if_negative = |v: i64| v.max(0) as u64;
    match schema.type_.as_deref() {
        Some("object") => {
            if schema.additional_properties.is_some() {
                schema.max_properties.map(zero_if_negative)
            } else {
                Some(1)
            }
        }
        Some("array") => schema.max_items.map(zero_if_negative),
        _ => Some(1),
    }
}

/// `childContext`'s `MaxCardinality` (cel_validation.go:182-211): the parent's
/// cardinality times the factor its own schema adds, unbounded if either is.
fn child_cardinality(parent: &JSONSchemaProps, parent_cardinality: Option<u64>) -> Option<u64> {
    let c = parent_cardinality?;
    let elements = extract_max_elements(parent)?;
    Some(multiply_with_overflow_guard(c, elements))
}

/// `TotalCost` (cel_validation.go:261-293).
#[derive(Default)]
struct TotalCost {
    total: u64,
    /// The top 4 rules contributing at least 1% of the CRD limit.
    most_expensive: Vec<(Path, u64)>,
}

impl TotalCost {
    fn observe(&mut self, path: Path, cost: u64) {
        self.total = self.total.saturating_add(cost);
        if cost < STATIC_ESTIMATED_CRD_COST_LIMIT / 100 {
            return;
        }
        self.most_expensive.push((path, cost));
        self.most_expensive.sort_by_key(|a| std::cmp::Reverse(a.1));
        self.most_expensive.truncate(4);
    }
}

/// `getCostErrorMessage` (validation.go:1352-1366).
fn get_cost_error_message(cost_name: &str, expression_cost: u64, cost_limit: u64) -> String {
    let exceed_factor = expression_cost as f64 / cost_limit as f64;
    let factor = if exceed_factor > 100.0 {
        "more than 100x".to_string()
    } else if exceed_factor < 1.5 {
        format!("{exceed_factor:.6}x")
    } else {
        format!("{exceed_factor:.1}x")
    };
    format!("{cost_name} exceeds budget by factor of {factor} (try simplifying the rule, or adding maxItems, maxProperties, and maxLength where arrays, maps, and strings are declared)")
}

/// The CEL half of `ValidateCustomResourceDefinitionOpenAPISchema` for one
/// version's `openAPIV3Schema` at `fld_path`.
///
/// Costs are the static estimate of the cel-go checker port over the
/// schema's size bounds (`compileRule`, compilation.go:203-300), times the
/// rule's cardinality (`getExpressionCost`, validation.go:1345), accumulated
/// per CRD version against `StaticEstimatedCRDCostLimit`
/// (validation.go:981-992). An expression the checker cannot type is its
/// compile error, never costed by a guess.
///
/// Rules are compiled against `env_set`; those already stored on the CRD
/// (`pre`) in the stored environment.
pub fn validate_crd_schema_rules(
    schema: &JSONSchemaProps,
    fld_path: &Path,
    env_set: &EnvSet,
    pre: &PreexistingExpressions,
    suppress_per_expression_cost: bool,
) -> Vec<FieldError> {
    let mut errs = Vec::new();
    // `RootCELContext`: the root's MaxCardinality is 1 (cel_validation.go:121).
    let mut total = TotalCost::default();
    compile_schema_rules(
        schema,
        true,
        Some(1),
        None,
        &mut total,
        fld_path,
        env_set,
        pre,
        suppress_per_expression_cost,
        &mut errs,
    );
    // validation.go:981-992.
    if total.total > STATIC_ESTIMATED_CRD_COST_LIMIT {
        for (path, _) in &total.most_expensive {
            errs.push(FieldError::forbidden(
                path,
                "contributed to estimated rule cost total exceeding cost limit for entire OpenAPIv3 schema",
            ));
        }
        errs.push(FieldError::forbidden(
            fld_path,
            get_cost_error_message(
                "x-kubernetes-validations estimated rule cost total for entire OpenAPIv3 schema",
                total.total,
                STATIC_ESTIMATED_CRD_COST_LIMIT,
            ),
        ));
    }
    errs
}

/// The recursion of `ValidateCustomResourceDefinitionOpenAPISchema`
/// (validation.go:1031-1322) restricted to the sub-schemas it passes a
/// non-nil `celContext`: `additionalProperties` (:1065), `properties`
/// (:1084), `items` (:1128) and tuple `items[i]` (:1132). `not`, `allOf`,
/// `oneOf`, `anyOf`, `definitions` and `dependencies` recurse with a nil
/// context (:1088-1141), so their rules are not compiled.
///
/// Returns whether a schema error occurred here or deeper: CEL compilation
/// is skipped for the node then (:1264-1268).
#[allow(clippy::too_many_arguments)]
fn compile_schema_rules(
    schema: &JSONSchemaProps,
    is_root: bool,
    max_cardinality: Option<u64>,
    // `uncorrelatableOldSelfValidationPath` (validation.go:1446-1459): the
    // highest ancestor whose old and new values cannot be correlated.
    uncorrelatable: Option<&Path>,
    total: &mut TotalCost,
    fld_path: &Path,
    env_set: &EnvSet,
    pre: &PreexistingExpressions,
    suppress: bool,
    errs: &mut Vec<FieldError>,
) -> bool {
    let mut schema_errors = false;
    // The map's own type does not restrict `additionalProperties`: upstream
    // recurses with the inherited `ssv` (validation.go:1060-1065) and adds
    // `withForbidOldSelfValidations` only for `properties` (:1072-1074).
    if let Some(JSONSchemaPropsOrBool::Schema(child)) = schema.additional_properties.as_deref() {
        schema_errors |= compile_schema_rules(
            child,
            false,
            child_cardinality(schema, max_cardinality),
            uncorrelatable,
            total,
            &fld_path.child("additionalProperties"),
            env_set,
            pre,
            suppress,
            errs,
        );
    }
    if let Some(properties) = &schema.properties {
        // `MapIsCorrelatable` (cel/validation.go:891, validation.go:1072).
        let correlatable = matches!(
            schema.x_kubernetes_map_type.as_deref(),
            None | Some("granular" | "atomic")
        );
        let below = uncorrelatable.or((!correlatable).then_some(fld_path));
        let mut names: Vec<&String> = properties.keys().collect();
        names.sort();
        for name in names {
            schema_errors |= compile_schema_rules(
                &properties[name],
                false,
                child_cardinality(schema, max_cardinality),
                below,
                total,
                &fld_path.child("properties").key(name.clone()),
                env_set,
                pre,
                suppress,
                errs,
            );
        }
    }
    // Only "map" lists correlate for CEL; "set" elements do not, and an unset
    // list type is "atomic" (validation.go:1121-1126).
    let below_items = uncorrelatable
        .or((schema.x_kubernetes_list_type.as_deref() != Some("map")).then_some(fld_path));
    match schema.items.as_deref() {
        Some(JSONSchemaPropsOrArray::Schema(i)) => {
            schema_errors |= compile_schema_rules(
                i,
                false,
                child_cardinality(schema, max_cardinality),
                below_items,
                total,
                &fld_path.child("items"),
                env_set,
                pre,
                suppress,
                errs,
            );
        }
        Some(JSONSchemaPropsOrArray::Schemas(list)) => {
            for (i, item) in list.iter().enumerate() {
                schema_errors |= compile_schema_rules(
                    item,
                    false,
                    child_cardinality(schema, max_cardinality),
                    below_items,
                    total,
                    &fld_path.child("items").index(i),
                    env_set,
                    pre,
                    suppress,
                    errs,
                );
            }
        }
        None => {}
    }

    let Some(validations) = schema
        .x_kubernetes_validations
        .as_ref()
        .filter(|v| !v.is_empty())
    else {
        return schema_errors;
    };
    let rule_path = |i: usize| fld_path.child("x-kubernetes-validations").index(i);
    // validation.go:1229-1262.
    let str_of = |raw: &serde_json::Value, key: &str| -> String {
        raw.get(key)
            .and_then(|m| m.as_str())
            .unwrap_or("")
            .to_string()
    };
    let has_newlines = |s: &str| s.contains(['\n', '\r']);
    for (i, raw) in validations.iter().enumerate() {
        let rule = str_of(raw, "rule");
        let message = str_of(raw, "message");
        let message_expression = str_of(raw, "messageExpression");
        let field_path = str_of(raw, "fieldPath");
        let (trimmed_rule, trimmed_msg) = (rule.trim(), message.trim());
        let message_path = rule_path(i).child("message");
        if trimmed_rule.is_empty() {
            errs.push(FieldError::required(
                &rule_path(i).child("rule"),
                "rule is not specified",
            ));
            schema_errors = true;
        } else if !message.is_empty() && trimmed_msg.is_empty() {
            errs.push(FieldError::invalid(
                &message_path,
                message.clone(),
                "must be non-empty if specified",
            ));
            schema_errors = true;
        } else if has_newlines(trimmed_msg) {
            errs.push(FieldError::invalid(
                &message_path,
                message.clone(),
                "must not contain line breaks",
            ));
            schema_errors = true;
        } else if has_newlines(trimmed_rule) && trimmed_msg.is_empty() {
            errs.push(FieldError::required(
                &message_path,
                "message must be specified if rule contains line breaks",
            ));
            schema_errors = true;
        }
        if !message_expression.is_empty() && message_expression.trim().is_empty() {
            errs.push(FieldError::required(
                &rule_path(i).child("messageExpression"),
                "messageExpression must be non-empty if specified",
            ));
            schema_errors = true;
        }
        if let Some(reason) = raw.get("reason").and_then(|r| r.as_str()) {
            if !SUPPORTED_VALIDATION_REASON.contains(&reason) {
                errs.push(FieldError::not_supported(
                    &rule_path(i).child("reason"),
                    reason,
                    &SUPPORTED_VALIDATION_REASON,
                ));
                schema_errors = true;
            }
        }
        let fp_path = rule_path(i).child("fieldPath");
        if !field_path.is_empty() && field_path.trim().is_empty() {
            errs.push(FieldError::invalid(
                &fp_path,
                field_path.clone(),
                "must be non-empty if specified",
            ));
            schema_errors = true;
        }
        if has_newlines(&field_path) {
            errs.push(FieldError::invalid(
                &fp_path,
                field_path.clone(),
                "must not contain line breaks",
            ));
            schema_errors = true;
        }
        if !field_path.is_empty() && !kubernetes_rs_validation::crd::path_valid(schema, &field_path)
        {
            errs.push(FieldError::invalid(
                &fp_path,
                field_path.clone(),
                "must be a valid path",
            ));
            schema_errors = true;
        }
    }
    if schema_errors {
        return true;
    }

    for (i, raw) in validations.iter().enumerate() {
        let rule = raw.get("rule").and_then(|r| r.as_str()).unwrap_or("");
        if rule.trim().is_empty() {
            // compileRule: an empty result, no error (compilation.go:236-241).
            continue;
        }
        let rule_field = rule_path(i).child("rule");
        // `typeInfo.DeclType` of this node (validation.go:1268-1275): CEL
        // validation needs `self` typed by the schema.
        let Some(decl) = cel_schema_types::schema_decl_type(
            schema,
            is_root || schema.x_kubernetes_embedded_resource == Some(true),
        ) else {
            errs.push(FieldError::internal(
                &fld_path.child("x-kubernetes-validations"),
                "internal error: failed to construct type information for x-kubernetes-validations rules: unable to convert structural schema to CEL declarations",
            ));
            return schema_errors;
        };
        let scope = cel_checker_shadow::SelfScope {
            decl,
            optional_old_self: raw.get("optionalOldSelf").and_then(|v| v.as_bool()) == Some(true),
        };
        let rule_env = pre.rule_env(rule);
        // compileRule (compilation.go:242-246): the syntax and library
        // checks of `cel_versions`, then the schema-typed checker, whose
        // verdict also yields `MaxCost` (:246-251).
        let mut max_cost = 0u64;
        let mut uses_old_self = false;
        let failure = compile_failure(rule, env_set, rule_env)
            .or_else(|| {
                CELEvaluator::new()
                    .type_check(rule)
                    .err()
                    .map(|e| format!("compilation failed: {e}"))
            })
            .or_else(|| {
                match cel_checker_shadow::compile_rule(
                    rule,
                    env_set,
                    rule_env,
                    &scope,
                    ExpectedOutput::Bool,
                ) {
                    cel_checker_shadow::RuleCompilation::Failed(detail) => Some(detail),
                    cel_checker_shadow::RuleCompilation::Compiled {
                        max_cost: c,
                        uses_old_self: u,
                    } => {
                        max_cost = c;
                        uses_old_self = u;
                        None
                    }
                    cel_checker_shadow::RuleCompilation::Unparsable => None,
                }
            });
        // validation.go:1281-1288: `getExpressionCost` is evaluated even for
        // a rule that failed to compile (`MaxCost` 0).
        let cost = get_expression_cost(max_cost, max_cardinality, scope.decl.min_serialized_size);
        if !suppress && cost > DEFAULT_RULE_COST_LIMIT {
            errs.push(FieldError::forbidden(
                &rule_field,
                get_cost_error_message("estimated rule cost", cost, DEFAULT_RULE_COST_LIMIT),
            ));
        }
        total.observe(rule_field.clone(), cost);
        // validation.go:1308-1314. A rule that failed to compile has
        // `UsesOldSelf` false. Upstream reports these after the
        // messageExpression errors; only the list order differs.
        if uses_old_self {
            if let Some(path) = uncorrelatable {
                errs.push(FieldError::invalid(
                    &rule_field,
                    rule,
                    format!("oldSelf cannot be used on the uncorrelatable portion of the schema within {path}"),
                ));
            }
        } else if let Some(v) = raw.get("optionalOldSelf").filter(|v| !v.is_null()) {
            errs.push(FieldError::invalid(
                &rule_path(i).child("optionalOldSelf"),
                v.to_string(),
                "may not be set if oldSelf is not used in rule",
            ));
        }
        if let Some(detail) = failure {
            errs.push(FieldError::invalid(&rule_field, raw.clone(), detail));
            // compileRule returns before the messageExpression (:242-246).
            continue;
        }
        // compileRule's messageExpression (compilation.go:253-287), and
        // validation.go:1295-1307.
        let me = raw
            .get("messageExpression")
            .and_then(|m| m.as_str())
            .unwrap_or("");
        if me.is_empty() {
            continue;
        }
        let me_field = rule_path(i).child("messageExpression");
        let me_env = pre.message_expression_env(me);
        let mut me_cost = 0u64;
        let me_failure = compile_failure(me, env_set, me_env)
            .map(|d| {
                format!(
                    "messageExpression compilation failed: {}",
                    d.strip_prefix("compilation failed: ").unwrap_or(&d)
                )
            })
            .or_else(|| {
                CELEvaluator::new()
                    .type_check(me)
                    .err()
                    .map(|e| format!("messageExpression compilation failed: {e}"))
            })
            .or_else(|| {
                match cel_checker_shadow::compile_rule(
                    me,
                    env_set,
                    me_env,
                    &scope,
                    ExpectedOutput::String,
                ) {
                    cel_checker_shadow::RuleCompilation::Failed(detail) => Some(detail),
                    cel_checker_shadow::RuleCompilation::Compiled { max_cost: c, .. } => {
                        me_cost = c;
                        None
                    }
                    cel_checker_shadow::RuleCompilation::Unparsable => None,
                }
            });
        if let Some(detail) = me_failure {
            errs.push(FieldError::invalid(&me_field, raw.clone(), detail));
            continue;
        }
        // `MessageExpressionMaxCost` is not multiplied by the cardinality
        // (validation.go:1303-1311).
        if !suppress && me_cost > DEFAULT_RULE_COST_LIMIT {
            errs.push(FieldError::forbidden(
                &me_field,
                get_cost_error_message(
                    "estimated messageExpression cost",
                    me_cost,
                    DEFAULT_RULE_COST_LIMIT,
                ),
            ));
        }
        total.observe(me_field, me_cost);
    }
    false
}

/// Locate the JSON sub-tree the rule targets, given its `path` of property
/// names walked from the schema root.
fn node_at_path<'a>(root: &'a serde_json::Value, path: &[String]) -> Option<&'a serde_json::Value> {
    let mut cur = root;
    for seg in path {
        cur = cur.get(seg)?;
    }
    Some(cur)
}

/// Evaluate every collected rule against the incoming CR and (optionally) the
/// prior CR for transition-rule support. Returns the first rule that fails
/// (or errors at runtime) so callers can reject with the matching message.
///
/// `cr` is the candidate object (post-mutation); `old_cr` is the prior version
/// when this is an UPDATE/PATCH, or `None` on CREATE.
pub fn validate_cr_rules(
    rules: &[ValidationRule],
    cr: &CustomResource,
    old_cr: Option<&CustomResource>,
) -> Result<()> {
    if rules.is_empty() {
        return Ok(());
    }

    let cr_json = serde_json::to_value(cr).map_err(|e| Error::Internal(e.to_string()))?;
    let old_json = old_cr
        .map(|c| serde_json::to_value(c).map_err(|e| Error::Internal(e.to_string())))
        .transpose()?;

    let mut evaluator = CELEvaluator::new();
    // `celconfig.RuntimeCELCostBudget` per custom resource (strategy.go:221).
    let mut remaining_budget = RUNTIME_CEL_COST_BUDGET;
    let mut budget_checked_path: Option<&Vec<String>> = None;

    for r in rules {
        // Transition rules (referencing `oldSelf`) only fire on UPDATE.
        // K8s skips them entirely on CREATE rather than evaluating against
        // an undefined `oldSelf` — see upstream
        // `apiextensions-apiserver/.../validation/validation.go`.
        let is_transition = rule_references_old_self(&r.rule);
        // Unless `optionalOldSelf` is set (validation.go:401-418: the rule
        // then runs with `oldSelf` an empty optional).
        if is_transition && old_json.is_none() && !r.optional_old_self {
            continue;
        }

        // `validation.go:380`: a node with rules fails once the budget is spent.
        if budget_checked_path != Some(&r.path) {
            budget_checked_path = Some(&r.path);
            if remaining_budget <= 0 {
                return Err(Error::InvalidResource(OUT_OF_COST_BUDGET.to_string()));
            }
        }

        let self_node = node_at_path(&cr_json, &r.path)
            .cloned()
            .unwrap_or(serde_json::Value::Null);

        // Schema-aware conversion (`UnstructuredToVal`): a value that does
        // not match its schema is bound as an error, raised when read.
        let mut ctx = CELContext::new();
        let old_self = old_json.as_ref().and_then(|old| node_at_path(old, &r.path));
        let bound = match &r.schema {
            Some(sch) => ctx
                .add_json_variable_with_schema("self", &self_node, sch)
                .and_then(|_| {
                    if r.optional_old_self {
                        ctx.add_optional_json_variable_with_schema("oldSelf", old_self, sch)
                    } else if let Some(o) = old_self {
                        ctx.add_json_variable_with_schema("oldSelf", o, sch)
                    } else {
                        Ok(())
                    }
                }),
            None => ctx.add_json_variable("self", &self_node).and_then(|_| {
                if r.optional_old_self {
                    ctx.add_optional_json_variable("oldSelf", old_self)
                } else if let Some(o) = old_self {
                    ctx.add_json_variable("oldSelf", o)
                } else {
                    Ok(())
                }
            }),
        };
        if bound.is_err() {
            return Err(Error::InvalidResource(format!(
                "failed to evaluate x-kubernetes-validations rule {:?}",
                r.rule
            )));
        }

        // Also expose `object`/`oldObject` for tests that author rules against
        // the whole CR rather than the targeted sub-tree.
        ctx.add_json_variable("object", &cr_json)
            .map_err(|e| Error::Internal(e.to_string()))?;
        if let Some(old) = &old_json {
            ctx.add_json_variable("oldObject", old)
                .map_err(|e| Error::Internal(e.to_string()))?;
        }

        match evaluate_rule_with_budget(
            &mut evaluator,
            &r.rule,
            &r.message,
            &ctx,
            &mut remaining_budget,
        ) {
            Err(stop) => return Err(Error::InvalidResource(stop)),
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => {
                let detail = failure_detail(
                    &mut evaluator,
                    &r.message_expression,
                    &r.message,
                    &ctx,
                    &mut remaining_budget,
                )
                .map_err(Error::InvalidResource)?;
                return Err(Error::InvalidResource(detail));
            }
            Ok(Err(e)) => {
                return Err(Error::InvalidResource(format!(
                    "failed to evaluate x-kubernetes-validations rule {:?}: {}",
                    r.rule, e
                )));
            }
        }
    }

    Ok(())
}

/// The CR strategy's `celValidator.Validate` call
/// (`registry/customresource/strategy.go:217-224` create, `:305-312` update):
/// the whole object against the root structural schema with one
/// `RuntimeCELCostBudget`, errors rendered as `field.Error` strings and
/// aggregated. A ratcheted error is a warning on the current request
/// (`schema/cel/validation.go:466-472`, `warning.AddWarning`). Oracle-checked
/// via `conformance/oracle/crdcel`.
pub fn validate_cr_cel_upstream(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
    old_cr: Option<&CustomResource>,
) -> Result<()> {
    let Some(validator) = custom_resource_validator(crd, version) else {
        return Ok(());
    };
    let to_value = |c: &CustomResource| serde_json::to_value(c).unwrap_or(serde_json::Value::Null);
    let obj = to_value(cr);
    let old = old_cr.map(to_value);
    let out = validator.validate(
        "",
        &obj,
        old.as_ref(),
        kubernetes_rs_cel::cel_cost::RUNTIME_CEL_COST_BUDGET,
    );
    for warning in &out.warnings {
        kubernetes_rs_middleware::warning::add_warning_to_current_request("", warning);
    }
    match out.errors.len() {
        0 => Ok(()),
        1 => Err(Error::InvalidResource(out.errors[0].clone())),
        _ => Err(Error::InvalidResource(format!(
            "[{}]",
            out.errors.join(", ")
        ))),
    }
}

/// Convenience: walk every served version's schema and validate CR rules
/// against `cr`. Only the version the CR was POSTed against is consulted.
pub fn validate_cr_against_crd(
    crd: &CustomResourceDefinition,
    version: &str,
    cr: &CustomResource,
    old_cr: Option<&CustomResource>,
) -> Result<()> {
    let Some(crd_version) = crd.spec.versions.iter().find(|v| v.name == version) else {
        return Ok(());
    };
    let Some(schema) = crd_version
        .schema
        .as_ref()
        .and_then(|s| s.open_apiv3_schema.as_ref())
    else {
        return Ok(());
    };
    let rules = collect_rules(schema);
    validate_cr_rules(&rules, cr, old_cr)
}

// ---------------------------------------------------------------------------
// Ratcheting-aware CR rule evaluation (KEP-4008)
// ---------------------------------------------------------------------------
//
// The simple `validate_cr_rules` above is keyed by property-name paths, which
// is fine for rules attached to scalar fields under `spec` but cannot describe
// the per-item evaluations the ratcheting tests demand (a rule attached to
// `list[].field` fails per-list-item, with `list[i]` carrying its own
// structural index). For ratcheting we need the *concrete* path of every
// failure so the caller can correlate against the prior object.

/// A single CEL rule failure surfaced from a CR validation walk.
#[derive(Debug, Clone)]
pub struct CrRuleFailure {
    /// Structural path to the node the rule was evaluated against.
    pub path: Vec<PathSeg>,
    /// Rendered failure message (the rule's `message`).
    pub message: String,
    /// Whether the rule references `oldSelf` (transition rule). Transition
    /// rules are NEVER ratcheted — surfaced here so callers can preserve them.
    pub is_transition: bool,
    /// Positions in `path` that are `additionalProperties` map keys. Upstream
    /// renders these as `map[key]` (field.Path.Key) and properties as `.name`.
    pub map_key_positions: Vec<usize>,
}

/// Walk `schema` and `cr_value` concurrently, evaluating every reachable
/// instance of every `x-kubernetes-validations` rule. Returns the list of
/// failures (each with a structural path) so the caller may filter them with
/// the ratcheting predicate.
///
/// `old_value` is only used to bind `oldSelf` for transition rules; pass
/// `None` on CREATE.
pub fn evaluate_cr_rules_with_paths(
    schema: &JSONSchemaProps,
    cr_value: &serde_json::Value,
    old_value: Option<&serde_json::Value>,
    remaining_budget: &mut i64,
) -> Result<Vec<CrRuleFailure>> {
    let mut evaluator = CELEvaluator::new();
    let mut failures = Vec::new();
    walk_and_eval(
        schema,
        cr_value,
        old_value,
        &mut Vec::new(),
        &mut Vec::new(),
        &mut evaluator,
        remaining_budget,
        &mut failures,
    )?;
    Ok(failures)
}

#[allow(clippy::too_many_arguments)]
fn walk_and_eval(
    schema: &JSONSchemaProps,
    node: &serde_json::Value,
    old_node: Option<&serde_json::Value>,
    path: &mut Vec<PathSeg>,
    map_keys: &mut Vec<usize>,
    evaluator: &mut CELEvaluator,
    remaining_budget: &mut i64,
    failures: &mut Vec<CrRuleFailure>,
) -> Result<()> {
    // Evaluate every rule attached to this schema node against `node`.
    if let Some(rules) = &schema.x_kubernetes_validations {
        // `validation.go:380`: a node with rules fails once the budget is spent.
        if !rules.is_empty() && *remaining_budget <= 0 {
            return Err(Error::InvalidResource(OUT_OF_COST_BUDGET.to_string()));
        }
        for raw in rules {
            let obj = match raw.as_object() {
                Some(o) => o,
                None => continue,
            };
            let rule_str = match obj.get("rule").and_then(|v| v.as_str()) {
                Some(s) if !s.is_empty() => s,
                _ => continue,
            };
            let message = obj
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("failed rule")
                .to_string();

            let message_expression = obj
                .get("messageExpression")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            let is_transition = rule_references_old_self(rule_str);
            // Skip transition rules on CREATE.
            // ...unless `optionalOldSelf` (validation.go:401-418).
            let optional_old_self = obj
                .get("optionalOldSelf")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if is_transition && old_node.is_none() && !optional_old_self {
                continue;
            }

            // Schema-aware conversion (`UnstructuredToVal`): date-time,
            // duration, byte and int-or-string values get their CEL types; a
            // value that does not match its schema is bound as an error,
            // raised when read.
            let mut ctx = CELContext::new();
            let bound = ctx
                .add_json_variable_with_schema("self", node, schema)
                .and_then(|_| {
                    if optional_old_self {
                        ctx.add_optional_json_variable_with_schema("oldSelf", old_node, schema)
                    } else if let Some(o) = old_node {
                        ctx.add_json_variable_with_schema("oldSelf", o, schema)
                    } else {
                        Ok(())
                    }
                });
            if bound.is_err() {
                failures.push(CrRuleFailure {
                    path: path.clone(),
                    message: format!(
                        "failed to evaluate x-kubernetes-validations rule {:?}",
                        rule_str
                    ),
                    is_transition,
                    map_key_positions: map_keys.clone(),
                });
                continue;
            }

            match evaluate_rule_with_budget(evaluator, rule_str, &message, &ctx, remaining_budget) {
                // Budget and per-call errors are not ratcheted: they stop the
                // whole validation (validation_test.go "cost budget errors
                // are not ratcheted").
                Err(stop) => return Err(Error::InvalidResource(stop)),
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => {
                    let message = failure_detail(
                        evaluator,
                        message_expression,
                        &message,
                        &ctx,
                        remaining_budget,
                    )
                    .map_err(Error::InvalidResource)?;
                    failures.push(CrRuleFailure {
                        path: path.clone(),
                        message,
                        is_transition,
                        map_key_positions: map_keys.clone(),
                    })
                }
                Ok(Err(_)) => {
                    // Runtime errors are reported as failures (no ratcheting
                    // for malformed evaluation either). Render the rule body
                    // so the caller's diagnostics stay actionable.
                    failures.push(CrRuleFailure {
                        path: path.clone(),
                        message: format!(
                            "failed to evaluate x-kubernetes-validations rule {:?}",
                            rule_str
                        ),
                        is_transition,
                        map_key_positions: map_keys.clone(),
                    });
                }
            }
        }
    }

    // Recurse into object properties.
    if let Some(map) = node.as_object() {
        if let Some(properties) = &schema.properties {
            for (key, prop_schema) in properties {
                if let Some(child) = map.get(key) {
                    let old_child = old_node
                        .and_then(|o| o.as_object())
                        .and_then(|m| m.get(key));
                    path.push(PathSeg::Key(key.clone()));
                    walk_and_eval(
                        prop_schema,
                        child,
                        old_child,
                        path,
                        map_keys,
                        evaluator,
                        remaining_budget,
                        failures,
                    )?;
                    path.pop();
                }
            }
        }
        if let Some(addl) = &schema.additional_properties {
            use kubernetes_rs_common::resources::crd::JSONSchemaPropsOrBool;
            if let JSONSchemaPropsOrBool::Schema(addl_schema) = addl.as_ref() {
                let declared: std::collections::HashSet<&String> = schema
                    .properties
                    .as_ref()
                    .map(|p| p.keys().collect())
                    .unwrap_or_default();
                for (key, child) in map {
                    if declared.contains(key) {
                        continue;
                    }
                    let old_child = old_node
                        .and_then(|o| o.as_object())
                        .and_then(|m| m.get(key));
                    map_keys.push(path.len());
                    path.push(PathSeg::Key(key.clone()));
                    walk_and_eval(
                        addl_schema,
                        child,
                        old_child,
                        path,
                        map_keys,
                        evaluator,
                        remaining_budget,
                        failures,
                    )?;
                    path.pop();
                    map_keys.pop();
                }
            }
        }
    }

    // Recurse into arrays.
    if let Some(arr) = node.as_array() {
        if let Some(items) = &schema.items {
            use kubernetes_rs_common::resources::crd::JSONSchemaPropsOrArray;
            if let JSONSchemaPropsOrArray::Schema(item_schema) = items.as_ref() {
                for (i, child) in arr.iter().enumerate() {
                    let old_child = correlate_old_item(schema, old_node, child);
                    path.push(PathSeg::Index(i));
                    walk_and_eval(
                        item_schema,
                        child,
                        old_child.as_ref(),
                        path,
                        map_keys,
                        evaluator,
                        remaining_budget,
                        failures,
                    )?;
                    path.pop();
                }
            }
        }
    }

    Ok(())
}

/// For a list-type=map parent schema, look up the old item whose composite
/// key matches `new_item`. Returns `None` for any other shape.
fn correlate_old_item(
    array_schema: &JSONSchemaProps,
    old_node: Option<&serde_json::Value>,
    new_item: &serde_json::Value,
) -> Option<serde_json::Value> {
    if array_schema.x_kubernetes_list_type.as_deref() != Some("map") {
        return None;
    }
    let keys = array_schema.x_kubernetes_list_map_keys.as_ref()?;
    if keys.is_empty() {
        return None;
    }
    let new_obj = new_item.as_object()?;
    let mut new_ck = String::new();
    for k in keys {
        let v = new_obj.get(k)?;
        new_ck.push('\x00');
        match v {
            serde_json::Value::Bool(b) => new_ck.push_str(&format!("b:{b}")),
            serde_json::Value::Number(n) => new_ck.push_str(&format!("n:{n}")),
            serde_json::Value::String(s) => new_ck.push_str(&format!("s:{s}")),
            _ => return None,
        }
    }
    let old_arr = old_node?.as_array()?;
    for o in old_arr {
        let o_obj = match o.as_object() {
            Some(m) => m,
            None => continue,
        };
        let mut ck = String::new();
        let mut ok = true;
        for k in keys {
            match o_obj.get(k) {
                Some(serde_json::Value::Bool(b)) => {
                    ck.push('\x00');
                    ck.push_str(&format!("b:{b}"))
                }
                Some(serde_json::Value::Number(n)) => {
                    ck.push('\x00');
                    ck.push_str(&format!("n:{n}"))
                }
                Some(serde_json::Value::String(s)) => {
                    ck.push('\x00');
                    ck.push_str(&format!("s:{s}"))
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if ok && ck == new_ck {
            return Some(o.clone());
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Whole-tree validation as a field.ErrorList (schema/cel/validation.go)
// ---------------------------------------------------------------------------

/// What `Validator.Validate` returns, plus the warnings that ratcheted errors
/// become (`warning.AddWarning`).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct CelValidation {
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub remaining_budget: i64,
}

use kubernetes_rs_validation_base::field::{BadValue, Path as FieldPath};

use kubernetes_rs_common::correlated::{find_old_item, Corr};

/// `ratchetingOptions`.
#[derive(Clone, Copy, Default)]
struct Ratchet<'a> {
    cur: Option<Corr<'a>>,
    nearest: Option<Corr<'a>>,
}

impl<'a> Ratchet<'a> {
    fn should_ratchet(&self) -> bool {
        match &self.cur {
            Some(c) => c.deep_equal(),
            None => self.nearest.as_ref().is_some_and(|c| c.deep_equal()),
        }
    }
    fn key(&self, field: &str) -> Ratchet<'a> {
        let Some(c) = self.cur else { return *self };
        if self.nearest.is_none() && (field == "apiVersion" || field == "kind") {
            return Ratchet::default();
        }
        Ratchet {
            cur: c.key(field),
            nearest: Some(c),
        }
    }
    fn index(&self, i: usize) -> Ratchet<'a> {
        let Some(c) = self.cur else { return *self };
        Ratchet {
            cur: c.index(i),
            nearest: Some(c),
        }
    }
}

struct CelWalk<'v> {
    /// The validator whose schema is being walked: owns the environment and
    /// the compile results (`Validator.compiledRules`, validation.go:60-62).
    validator: &'v CelValidator,
    errs: Vec<FieldError>,
    warnings: Vec<String>,
}

fn non_null(v: Option<&serde_json::Value>) -> Option<&serde_json::Value> {
    v.filter(|v| !v.is_null())
}

fn bad_value_of(v: &serde_json::Value) -> BadValue {
    match v {
        serde_json::Value::String(s) => BadValue::String(s.clone()),
        serde_json::Value::Bool(b) => BadValue::Bool(*b),
        serde_json::Value::Number(n) if n.is_i64() => BadValue::I64(n.as_i64().unwrap_or(0)),
        other => BadValue::Json(other.clone()),
    }
}

/// The relative `fieldPath` of a rule, normalised (`compilation.go:288-293`):
/// `ValidFieldPath(...).String()` applied with `Path.Child`. An invalid
/// `fieldPath` leaves the rule on the node's own path.
fn rule_field_path(schema: &JSONSchemaProps, base: &FieldPath, field_path: &str) -> FieldPath {
    use kubernetes_rs_validation::crd::valid_field_path;
    use kubernetes_rs_validation::structural::new_structural;
    if field_path.is_empty() {
        return base.clone();
    }
    let Ok(structural) = new_structural(schema) else {
        return base.clone();
    };
    let Ok((segments, _)) = valid_field_path(field_path, Some(&structural), true) else {
        return base.clone();
    };
    let mut p = FieldPath::nil();
    for (name, is_key) in segments {
        p = if is_key { p.key(name) } else { p.child(name) };
    }
    base.child(p.to_string())
}

/// What `compileRule` made of a rule and its `messageExpression`.
struct Compiled {
    /// `CompilationResult.Error`: the rule did not compile.
    rule_error: Option<String>,
    /// The `messageExpression` did not compile (`MessageExpressionError`).
    message_expression_failed: bool,
    /// `CompilationResult.Program`: the executable rule, built once and shared
    /// by every request (`None` when the rule failed to compile).
    rule_program: Option<ProgramResult>,
    /// `CompilationResult.MessageExpression`: the executable messageExpression
    /// (`None` when there is none or it failed to compile).
    message_program: Option<ProgramResult>,
}

/// One rule's compile slot: initialised by the first request that needs it
/// (single flight; later requests wait for that result, other rules do not).
type RuleSlot = std::sync::Arc<std::sync::OnceLock<std::sync::Arc<Compiled>>>;

/// `cel.Validator` (schema/cel/validation.go:55-80): the compile results of a
/// schema's `x-kubernetes-validations`, kept so a request does not recompile
/// them. `NewValidator` compiles every node when it is built
/// (`validation.go:70-100`, `Compile`, `compilation.go:120-150`) and stores
/// `compiledRules` / `compilationErr` in the validator tree; a compile
/// failure is a validation error at `Validate` time, not a construction
/// error.
///
/// Deliberate difference: results are memoised per rule on first use rather
/// than built eagerly for the whole tree. The tree is the same (the memo key
/// is the schema node, the node that supplies the rules, and the rule index),
/// each rule compiles exactly once for the life of the validator, and failures
/// are cached with the rest. The validator owns a copy of the schema, so the
/// node addresses in the key never change.
pub struct CelValidator {
    schema: Box<JSONSchemaProps>,
    /// `environment.MustBaseEnvSet(DefaultCompatibilityVersion())`
    /// (`validation.go:108`): the environment every runtime rule is compiled in.
    env_set: EnvSet,
    compiled: std::sync::Mutex<std::collections::HashMap<(usize, usize, usize), RuleSlot>>,
    /// How many executable programs this validator built (rules and
    /// messageExpressions), the point where a program is compiled.
    compilations: std::sync::atomic::AtomicUsize,
}

impl CelValidator {
    /// `NewValidator`: `None` without rules (`hasXValidations`, validation.go:96-98).
    pub fn new(schema: &JSONSchemaProps) -> Option<Self> {
        schema_has_rules(schema).then(|| Self::from_schema(schema))
    }

    fn from_schema(schema: &JSONSchemaProps) -> Self {
        Self {
            schema: Box::new(schema.clone()),
            env_set: EnvSet::must_base_env_set(
                kubernetes_rs_cel::cel_versions::default_compatibility_version(),
            ),
            compiled: std::sync::Mutex::new(std::collections::HashMap::new()),
            compilations: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Number of executable programs this validator has built.
    pub fn compilation_count(&self) -> usize {
        self.compilations.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The compile result of rule `index` of `rules_from`, applied to the
    /// node `schema`: built by the first use (single flight per rule), then
    /// served from the slot.
    fn compiled(
        &self,
        schema: &JSONSchemaProps,
        rules_from: &JSONSchemaProps,
        index: usize,
        rule: &str,
        message_expression: &str,
        optional_old_self: bool,
    ) -> std::sync::Arc<Compiled> {
        let key = (
            schema as *const JSONSchemaProps as usize,
            rules_from as *const JSONSchemaProps as usize,
            index,
        );
        // Only the slot lookup holds the lock; compiling happens in the slot.
        let slot = self
            .compiled
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_default()
            .clone();
        slot.get_or_init(|| {
            std::sync::Arc::new(self.compile_rule(
                schema,
                rule,
                message_expression,
                optional_old_self,
            ))
        })
        .clone()
    }

    /// `compileRule` and the build of its executable programs.
    fn compile_rule(
        &self,
        schema: &JSONSchemaProps,
        rule: &str,
        message_expression: &str,
        optional_old_self: bool,
    ) -> Compiled {
        let mut c = self.compile_uncached(schema, rule, message_expression, optional_old_self);
        let build = |expr: &str| -> ProgramResult {
            self.compilations
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            CELEvaluator::compile_program(expr)
                .map(std::sync::Arc::new)
                .map_err(|e| e.to_string())
        };
        if c.rule_error.is_none() {
            c.rule_program = Some(build(rule));
            if !message_expression.is_empty() && !c.message_expression_failed {
                c.message_program = Some(build(message_expression));
            }
        }
        c
    }

    /// `compileRule` (compilation.go:203-300) for one rule of the node
    /// `schema`, in the stored environment, with `self` typed by the node's
    /// `DeclType` (`model.SchemaDeclType(s, isResourceRoot)`). The syntax and
    /// library checks of `cel_versions` and the schema-typed checker give the
    /// same `compilation failed: ...` texts as at CRD creation.
    fn compile_uncached(
        &self,
        schema: &JSONSchemaProps,
        rule: &str,
        message_expression: &str,
        optional_old_self: bool,
    ) -> Compiled {
        let none = Compiled {
            rule_error: None,
            message_expression_failed: false,
            rule_program: None,
            message_program: None,
        };
        let is_root = std::ptr::eq(schema, &*self.schema)
            || schema.x_kubernetes_embedded_resource == Some(true);
        let Some(decl) = cel_schema_types::schema_decl_type(schema, is_root) else {
            return none;
        };
        let scope = cel_checker_shadow::SelfScope {
            decl,
            optional_old_self,
        };
        let env = EnvType::StoredExpressions;
        let check = |expr: &str, expected: ExpectedOutput, prefix: &str| -> Option<String> {
            compile_failure(expr, &self.env_set, env)
                .map(|d| {
                    if prefix.is_empty() {
                        d
                    } else {
                        format!(
                            "{prefix}{}",
                            d.strip_prefix("compilation failed: ").unwrap_or(&d)
                        )
                    }
                })
                .or_else(|| {
                    match cel_checker_shadow::compile_rule(
                        expr,
                        &self.env_set,
                        env,
                        &scope,
                        expected,
                    ) {
                        cel_checker_shadow::RuleCompilation::Failed(d) => Some(d),
                        _ => None,
                    }
                })
                .or_else(|| {
                    CELEvaluator::new()
                        .type_check(expr)
                        .err()
                        .map(|e| format!("{prefix}{}", e))
                        .map(|e| {
                            if prefix.is_empty() {
                                format!("compilation failed: {e}")
                            } else {
                                e
                            }
                        })
                })
        };
        let rule_error = check(rule, ExpectedOutput::Bool, "");
        let message_expression_failed = rule_error.is_none()
            && !message_expression.is_empty()
            && check(
                message_expression,
                ExpectedOutput::String,
                "messageExpression compilation failed: ",
            )
            .is_some();
        Compiled {
            rule_error,
            message_expression_failed,
            rule_program: None,
            message_program: None,
        }
    }

    /// `Validator.Validate` with ratcheting when `old` is given: see
    /// [`validate_cel_expressions`].
    pub fn validate(
        &self,
        fld_path: &str,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        budget: i64,
    ) -> CelValidation {
        let schema: &JSONSchemaProps = &self.schema;
        let mut walk = CelWalk {
            validator: self,
            errs: Vec::new(),
            warnings: Vec::new(),
        };
        let old = non_null(old);
        let ro = match old {
            Some(o) => Ratchet {
                cur: Some(Corr {
                    schema,
                    new: obj,
                    old: o,
                }),
                nearest: None,
            },
            None => Ratchet::default(),
        };
        let remaining = walk.validate(schema, &FieldPath::new(fld_path), obj, old, ro, budget);
        let mut out = CelValidation {
            errors: walk.errs.iter().map(|e| e.to_string()).collect(),
            warnings: walk.warnings,
            remaining_budget: remaining,
        };
        out.errors.sort();
        out.warnings.sort();
        out
    }
}

/// The validators of the custom resources served by this process, one per
/// CRD version (`customResourceStrategy.celValidator`, built in
/// `NewStrategy`, registry/customresource/strategy.go:77-78 and reused by
/// every Create/Update, :217-221, :305-309). Upstream rebuilds the strategy
/// when the CRD changes (customresource_handler.go `crdInfo`); the handlers
/// here load the CRD afresh per request, so the entry is keyed by CRD uid and
/// version and holds the CRD's resourceVersion: a different resourceVersion
/// (any update) or a different uid (delete and recreate) replaces it, so a
/// validator is never used for a schema it was not built from. A CRD without
/// a uid or resourceVersion (never stored) is not cached.
/// (CRD uid, version) -> the validator built for it.
type CrValidators =
    std::sync::Mutex<std::collections::HashMap<(String, String), CachedCrValidator>>;

struct CachedCrValidator {
    resource_version: String,
    /// [`crd_storage_fingerprint`] of the CRD it was built from.
    fingerprint: u64,
    validator: std::sync::Arc<CelValidator>,
    /// Insertion sequence.
    seq: u64,
}

/// What `crdInfo` keeps to tell whether a CRD's storage still fits it: its
/// `spec` and `acceptedNames` (customresource_handler.go). Kept as a hash, so
/// the cache holds no copy of the spec.
fn crd_storage_fingerprint(crd: &CustomResourceDefinition) -> u64 {
    use std::hash::{Hash, Hasher};
    fn feed(v: &serde_json::Value, h: &mut impl Hasher) {
        match v {
            serde_json::Value::Object(m) => {
                let mut entries: Vec<_> = m.iter().collect();
                entries.sort_by_key(|(k, _)| *k);
                entries.len().hash(h);
                for (k, v) in entries {
                    k.hash(h);
                    feed(v, h);
                }
            }
            serde_json::Value::Array(a) => {
                a.len().hash(h);
                a.iter().for_each(|v| feed(v, h));
            }
            scalar => scalar.to_string().hash(h),
        }
    }
    let mut h = std::collections::hash_map::DefaultHasher::new();
    feed(&serde_json::to_value(&crd.spec).unwrap_or_default(), &mut h);
    let status = serde_json::to_value(&crd.status).unwrap_or_default();
    feed(&status["acceptedNames"], &mut h);
    h.finish()
}

fn cr_validator_cache() -> &'static CrValidators {
    static CACHE: std::sync::OnceLock<CrValidators> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// Entries kept; past it the oldest entry is evicted.
const CR_VALIDATOR_CACHE_LIMIT: usize = 256;

/// The validator of `version` of `crd`, built once per CRD revision. `None`
/// when the version has no schema or no rules.
pub fn custom_resource_validator(
    crd: &CustomResourceDefinition,
    version: &str,
) -> Option<std::sync::Arc<CelValidator>> {
    let schema = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .and_then(|v| v.schema.as_ref())
        .and_then(|s| s.open_apiv3_schema.as_ref())?;
    if !schema_has_rules(schema) {
        return None;
    }
    let uid = crd.metadata.uid.clone();
    let rv = crd.metadata.resource_version.clone().unwrap_or_default();
    if uid.is_empty() || rv.is_empty() {
        return Some(std::sync::Arc::new(CelValidator::from_schema(schema)));
    }
    let key = (uid, version.to_string());
    let mut cache = cr_validator_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(cached) = cache.get(&key) {
        if cached.resource_version == rv {
            return Some(cached.validator.clone());
        }
    }
    if cache.len() >= CR_VALIDATOR_CACHE_LIMIT && !cache.contains_key(&key) {
        let oldest = cache
            .iter()
            .min_by_key(|(_, cached)| cached.seq)
            .map(|(k, _)| k.clone());
        if let Some(k) = oldest {
            cache.remove(&k);
        }
    }
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let v = std::sync::Arc::new(CelValidator::from_schema(schema));
    cache.insert(
        key,
        CachedCrValidator {
            resource_version: rv,
            fingerprint: crd_storage_fingerprint(crd),
            validator: v.clone(),
            seq,
        },
    );
    Some(v)
}

/// Drops the validators of every version of the CRD with this uid: the part of
/// `crdHandler.removeStorage_locked` (customresource_handler.go) that lets the
/// strategy's `celValidator` go with the CRD's storage.
pub fn drop_custom_resource_validators(uid: &str) {
    cr_validator_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|(cached_uid, _), _| cached_uid != uid);
}

/// Drops the validators built for this uid from another `spec` or
/// `acceptedNames` than `crd` has: the comparison with the cached storage in
/// `createCustomResourceDefinition` and `updateCustomResourceDefinition`.
pub fn drop_outdated_custom_resource_validators(crd: &CustomResourceDefinition) {
    let fingerprint = crd_storage_fingerprint(crd);
    cr_validator_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|(uid, _), cached| *uid != crd.metadata.uid || cached.fingerprint == fingerprint);
}

/// Whether a validator of `version` of the CRD with this uid is cached.
#[doc(hidden)]
pub fn has_cached_custom_resource_validator(uid: &str, version: &str) -> bool {
    cr_validator_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(&(uid.to_string(), version.to_string()))
}

impl<'v> CelWalk<'v> {
    /// `Validator.validate`.
    fn validate<'a>(
        &mut self,
        schema: &'a JSONSchemaProps,
        path: &FieldPath,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        ro: Ratchet<'a>,
        budget: i64,
    ) -> i64 {
        if obj.is_null() {
            return budget;
        }
        let mut budget = self.expressions(schema, schema, path, obj, old, ro, budget);
        if budget < 0 {
            return budget;
        }
        // `AllOfValidators`: errors are not ratcheted (no current correlation).
        for sub in schema.all_of.iter().flatten() {
            let sub_ro = Ratchet {
                cur: None,
                nearest: ro.nearest,
            };
            budget = self.validate_all_of(schema, sub, path, obj, old, sub_ro, budget);
            if budget < 0 {
                return budget;
            }
        }
        match obj {
            serde_json::Value::Array(_) => self.array(schema, path, obj, old, ro, budget),
            serde_json::Value::Object(_) => self.map(schema, path, obj, old, ro, budget),
            _ => budget,
        }
    }

    /// An `allOf` entry's `Validator.validate`: its rules run against the
    /// parent node (`validator(nestedToStructural(&allOf), nodeSchema, ...)`,
    /// validation.go:155-158), so the node's type decides the reported bad
    /// value and the node types `self`. Nested `allOf` entries keep the same
    /// node. Children of the entry itself are walked with the entry as both
    /// schemas (a simplification: upstream pairs each child's validation
    /// schema with the node's child; rules on properties/items declared *inside*
    /// an `allOf` entry see the entry's own typing).
    #[allow(clippy::too_many_arguments)]
    fn validate_all_of<'a>(
        &mut self,
        node: &'a JSONSchemaProps,
        entry: &'a JSONSchemaProps,
        path: &FieldPath,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        ro: Ratchet<'a>,
        budget: i64,
    ) -> i64 {
        if obj.is_null() {
            return budget;
        }
        let mut budget = self.expressions(node, entry, path, obj, old, ro, budget);
        if budget < 0 {
            return budget;
        }
        for sub in entry.all_of.iter().flatten() {
            let sub_ro = Ratchet {
                cur: None,
                nearest: ro.nearest,
            };
            budget = self.validate_all_of(node, sub, path, obj, old, sub_ro, budget);
            if budget < 0 {
                return budget;
            }
        }
        match obj {
            serde_json::Value::Array(_) => self.array(entry, path, obj, old, ro, budget),
            serde_json::Value::Object(_) => self.map(entry, path, obj, old, ro, budget),
            _ => budget,
        }
    }

    /// `validateMap`.
    fn map<'a>(
        &mut self,
        schema: &'a JSONSchemaProps,
        path: &FieldPath,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        ro: Ratchet<'a>,
        mut budget: i64,
    ) -> i64 {
        if budget < 0 {
            return budget;
        }
        let Some(map) = obj.as_object() else {
            return budget;
        };
        let correlatable = matches!(
            schema.x_kubernetes_map_type.as_deref(),
            None | Some("granular") | Some("atomic")
        );
        let old_map = if correlatable {
            old.and_then(|o| o.as_object())
        } else {
            None
        };
        if let Some(JSONSchemaPropsOrBool::Schema(addl)) = schema.additional_properties.as_deref() {
            for (k, v) in map {
                let old_v = non_null(old_map.and_then(|m| m.get(k)));
                budget = self.validate(addl, &path.key(k.clone()), v, old_v, ro.key(k), budget);
                if budget < 0 {
                    return budget;
                }
            }
        }
        if let Some(props) = &schema.properties {
            for (k, v) in map {
                if let Some(sub) = props.get(k) {
                    let old_v = non_null(old_map.and_then(|m| m.get(k)));
                    budget =
                        self.validate(sub, &path.child(k.clone()), v, old_v, ro.key(k), budget);
                    if budget < 0 {
                        return budget;
                    }
                }
            }
        }
        budget
    }

    /// `validateArray`.
    fn array<'a>(
        &mut self,
        schema: &'a JSONSchemaProps,
        path: &FieldPath,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        ro: Ratchet<'a>,
        mut budget: i64,
    ) -> i64 {
        if budget < 0 {
            return budget;
        }
        let Some(arr) = obj.as_array() else {
            return budget;
        };
        if let Some(JSONSchemaPropsOrArray::Schema(item_schema)) = schema.items.as_deref() {
            for (i, item) in arr.iter().enumerate() {
                // `correlatableOldItems.Get` (validation.go:875-878), a plain
                // `MapList` lookup that upstream does not add to the ratcheting
                // duration; `ro.index` below is the timed `Index`.
                let old_item = non_null(find_old_item(schema, old, item));
                budget = self.validate(
                    item_schema,
                    &path.index(i),
                    item,
                    old_item,
                    ro.index(i),
                    budget,
                );
                if budget < 0 {
                    return budget;
                }
            }
        }
        budget
    }

    /// `validateExpressions`.
    ///
    /// `schema` is the node (`nodeSchema`: type, typing of `self`, `fieldPath`
    /// base); `rules_from` is the schema whose `x-kubernetes-validations` run
    /// (`validationSchema`). They are the same node except for `allOf` entries
    /// (`validator(nestedToStructural(&allOf), nodeSchema, ...)`, validation.go:155-158).
    #[allow(clippy::too_many_arguments)]
    fn expressions(
        &mut self,
        schema: &JSONSchemaProps,
        rules_from: &JSONSchemaProps,
        path: &FieldPath,
        obj: &serde_json::Value,
        old: Option<&serde_json::Value>,
        ro: Ratchet<'_>,
        mut budget: i64,
    ) -> i64 {
        let rules = rules_from
            .x_kubernetes_validations
            .as_deref()
            .unwrap_or(&[]);
        if rules.is_empty() {
            return budget;
        }
        let sts_type = schema.type_.clone().unwrap_or_default();
        if budget <= 0 {
            self.errs.push(FieldError::invalid(
                path,
                sts_type.as_str(),
                OUT_OF_COST_BUDGET,
            ));
            return -1;
        }
        for (rule_index, raw) in rules.iter().enumerate() {
            let Some(rule_obj) = raw.as_object() else {
                continue;
            };
            let str_of = |k: &str| rule_obj.get(k).and_then(|v| v.as_str()).unwrap_or("");
            let rule = str_of("rule");
            if rule.is_empty() {
                continue;
            }
            let message = str_of("message");
            let optional_old_self = rule_obj
                .get("optionalOldSelf")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            // `compiled.Error` is reported before the transition-rule skip
            // (validation.go:372-376) and does not stop later rules.
            let mut message_expression = str_of("messageExpression");
            let compiled = self.validator.compiled(
                schema,
                rules_from,
                rule_index,
                rule,
                message_expression,
                optional_old_self,
            );
            if let Some(detail) = &compiled.rule_error {
                self.errs.push(FieldError::invalid(
                    path,
                    sts_type.as_str(),
                    format!("rule compile error: {detail}"),
                ));
                continue;
            }
            // A messageExpression that does not compile leaves
            // `compiled.MessageExpression` nil: the rule's `message` is used
            // and nothing is evaluated or charged (compilation.go:253-287,
            // validation.go:469).
            if compiled.message_expression_failed {
                message_expression = "";
            }
            let uses_old_self = rule_references_old_self(rule);
            if uses_old_self && old.is_none() && !optional_old_self {
                continue;
            }

            let mut ctx = CELContext::new();
            let bound = ctx
                .add_json_variable_with_schema("self", obj, schema)
                .and_then(|_| {
                    if optional_old_self {
                        ctx.add_optional_json_variable_with_schema("oldSelf", old, schema)
                    } else if let Some(o) = old {
                        ctx.add_json_variable_with_schema("oldSelf", o, schema)
                    } else {
                        Ok(())
                    }
                });
            if let Err(e) = bound {
                self.errs.push(FieldError::invalid(
                    path,
                    sts_type.as_str(),
                    format!("{e} evaluating rule: {}", rule_error_string(message, rule)),
                ));
                continue;
            }

            let Some(rule_program) = compiled.rule_program.as_ref() else {
                continue;
            };
            match evaluate_rule_program(rule_program, rule, message, &ctx, &mut budget) {
                Err(stop) => {
                    self.errs
                        .push(FieldError::invalid(path, sts_type.as_str(), stop));
                    return -1;
                }
                Ok(Err(e)) => {
                    self.errs
                        .push(FieldError::invalid(path, sts_type.as_str(), e));
                    continue;
                }
                Ok(Ok(true)) => continue,
                Ok(Ok(false)) => {}
            }

            let current = rule_field_path(schema, path, str_of("fieldPath"));
            let detail = match failure_detail_program(
                compiled.message_program.as_ref(),
                message_expression,
                &rule_message_or_default(message, rule),
                &ctx,
                &mut budget,
            ) {
                Ok(d) => d,
                Err(stop) => {
                    self.add_err(
                        uses_old_self,
                        ro,
                        FieldError::invalid(&current, sts_type.as_str(), stop),
                    );
                    return -1;
                }
            };
            let value = if matches!(sts_type.as_str(), "object" | "array") {
                BadValue::Omit
            } else {
                bad_value_of(obj)
            };
            let e = match str_of("reason") {
                "FieldValueForbidden" => FieldError::forbidden(&current, detail),
                "FieldValueRequired" => FieldError::required(&current, detail),
                "FieldValueDuplicate" => FieldError::duplicate(&current, value),
                _ => FieldError::invalid(&current, value, detail),
            };
            self.add_err(uses_old_self, ro, e);
        }
        budget
    }

    /// `addErr`: a ratcheted non-transition error is only a warning.
    fn add_err(&mut self, uses_old_self: bool, ro: Ratchet<'_>, e: FieldError) {
        if !uses_old_self && ro.should_ratchet() {
            self.warnings.push(e.to_string());
        } else {
            self.errs.push(e);
        }
    }
}

/// `ruleMessageOrDefault` (`validation.go:756-762`).
fn rule_message_or_default(message: &str, rule: &str) -> String {
    if message.is_empty() {
        format!("failed rule: {}", rule_error_string(message, rule))
    } else {
        message.trim().to_string()
    }
}

/// `cel.NewValidator(...).Validate(ctx, fldPath, s, obj, oldObj, budget,
/// WithRatcheting(...))` rendered as `field.Error` strings. `old` being
/// `Some` is `WithRatcheting(NewCorrelatedObject(obj, old, ...))`.
pub fn validate_cel_expressions(
    schema: &JSONSchemaProps,
    fld_path: &str,
    obj: &serde_json::Value,
    old: Option<&serde_json::Value>,
    budget: i64,
) -> CelValidation {
    CelValidator::from_schema(schema).validate(fld_path, obj, old, budget)
}
