// CEL (Common Expression Language) evaluation engine
//
// This module provides CEL expression evaluation for ValidatingAdmissionPolicy

use crate::cel_struct::{self, CompiledExpression};
use crate::cel_unstructured::Schemas;
use anyhow::{anyhow, Result};
use cel::{
    objects::{Key, Map, Opaque, OptionalValue},
    ExecutionError, Value,
};
use kubernetes_rs_common::go_base64;
use kubernetes_rs_common::go_time::{self, Layout};
use kubernetes_rs_resources::crd::{
    JSONSchemaProps, JSONSchemaPropsOrArray, JSONSchemaPropsOrBool,
};
use serde_json;
use std::collections::HashMap;
use std::sync::Arc;

/// How many executable programs were built (`CELEvaluator::compile_program`):
/// what a cached validator must not grow once its programs exist.
static EXECUTABLE_COMPILATIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// The number of executable programs built in this process so far.
pub fn executable_compilations() -> usize {
    EXECUTABLE_COMPILATIONS.load(std::sync::atomic::Ordering::Relaxed)
}

/// CELEvaluator evaluates CEL expressions with given context
pub struct CELEvaluator {
    // Cache compiled programs for performance
    program_cache: HashMap<String, CompiledExpression>,
}

impl CELEvaluator {
    /// Create a new CEL evaluator
    pub fn new() -> Self {
        Self {
            program_cache: HashMap::new(),
        }
    }

    /// Compile (or fetch from the cache) `expression`. `Object{}` /
    /// `JSONPatch{}` initializers are checked and their struct types
    /// collected; see [`cel_struct`].
    fn compiled(&mut self, expression: &str) -> Result<&CompiledExpression> {
        if !self.program_cache.contains_key(expression) {
            let prog = Self::compile_program(expression)?;
            self.program_cache.insert(expression.to_string(), prog);
        }
        Ok(&self.program_cache[expression])
    }

    /// `CompilationResult.Error` of `expression`: `compilation failed:
    /// <issues>` (admission/plugin/cel/compile.go:186), `None` when it
    /// compiles. A program that compiles is cached for its evaluation.
    pub fn compilation_error(&mut self, expression: &str) -> Option<String> {
        self.compiled(expression).err()?;
        cel_struct::compile(expression)
            .err()
            .map(|e| format!("compilation failed: {e}"))
    }

    /// Build the executable program of `expression` (`cel.Program`): the
    /// compile step that [`Self::evaluate_program_with_cost`] then reuses. A
    /// caller that evaluates the same expression for many requests builds it
    /// once and shares it (`CompilationResult.Program`,
    /// apiextensions-apiserver schema/cel/compilation.go:30-45).
    pub fn compile_program(expression: &str) -> Result<CompiledExpression> {
        EXECUTABLE_COMPILATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // `ObserveCompilation` after `env.Compile` (admission/plugin/cel/compile.go).
        let started = std::time::Instant::now();
        let compiled = cel_struct::compile(expression);
        crate::cel_metrics::observe_compilation(started.elapsed());
        compiled.map_err(|e| anyhow!("Failed to compile CEL expression '{}': {}", expression, e))
    }

    /// [`Self::evaluate_with_cost`] over an already built program: no
    /// evaluator state, no compilation.
    pub fn evaluate_program_with_cost(
        program: &CompiledExpression,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let (r, cost) = Self::evaluate_program_with_cost_raw(program, context, opts);
        (r.map(|v| cel_struct::strip_type_markers(&v)), cost)
    }

    fn evaluate_program_with_cost_raw(
        program: &CompiledExpression,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let mut cel_context = cel_struct::new_context_for(program);
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }
        observed_eval(|| {
            crate::cel_cost::eval_with_schemas(
                program.expression(),
                &cel_context,
                opts,
                &context.schemas,
            )
        })
    }

    /// Evaluate a CEL expression with the given context
    ///
    /// # Arguments
    /// * `expression` - The CEL expression to evaluate
    /// * `context` - Variables to make available in the CEL environment
    ///
    /// # Returns
    /// The result of the evaluation as a boolean, or an error
    pub fn evaluate(&mut self, expression: &str, context: &CELContext) -> Result<bool> {
        // Get or compile the program
        let program = self.compiled(expression)?;

        // Create CEL context
        let mut cel_context = cel_struct::new_context_for(program);

        // Add variables to context
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }

        // Execute the program
        let result = observed_eval(|| cel_struct::execute(program, &cel_context))
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))?;

        // Convert result to boolean
        match result {
            Value::Bool(b) => Ok(b),
            _ => Err(anyhow!(
                "CEL expression did not return a boolean: {:?}",
                result
            )),
        }
    }

    /// Evaluate a CEL expression that returns a string (for messages, audit annotations, etc.)
    pub fn evaluate_string(&mut self, expression: &str, context: &CELContext) -> Result<String> {
        // Get or compile the program
        let program = self.compiled(expression)?;

        // Create CEL context
        let mut cel_context = cel_struct::new_context_for(program);

        // Add variables to context
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }

        // Execute the program
        let result = observed_eval(|| cel_struct::execute(program, &cel_context))
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))?;

        // Convert result to string
        match result {
            Value::String(s) => Ok(s.to_string()),
            Value::Int(i) => Ok(i.to_string()),
            Value::UInt(u) => Ok(u.to_string()),
            Value::Float(f) => Ok(f.to_string()),
            Value::Bool(b) => Ok(b.to_string()),
            _ => Ok(format!("{:?}", result)),
        }
    }

    /// Evaluate a CEL expression and return the raw Value (for VAP variables)
    pub fn evaluate_to_value(&mut self, expression: &str, context: &CELContext) -> Result<Value> {
        let program = self.compiled(expression)?;

        let mut cel_context = cel_struct::new_context_for(program);
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }

        observed_eval(|| cel_struct::execute(program, &cel_context))
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))
    }

    /// Like [`Self::evaluate_to_value`] but keeps the struct values (with
    /// their type names), for values that are bound into another evaluation.
    pub fn evaluate_to_value_raw(
        &mut self,
        expression: &str,
        context: &CELContext,
    ) -> Result<Value> {
        let program = self.compiled(expression)?;
        let mut cel_context = cel_struct::new_context_for(program);
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }
        observed_eval(|| cel_struct::execute_raw(program, &cel_context))
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))
    }

    /// Evaluate with the cel-go runtime cost tracker (`cel.CostTracking`),
    /// returning the result and `EvalDetails.ActualCost()` (#3323). See
    /// [`crate::cel_cost`].
    pub fn evaluate_with_cost(
        &mut self,
        expression: &str,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let (r, cost) = self.evaluate_with_cost_raw(expression, context, opts);
        (r.map(|v| cel_struct::strip_type_markers(&v)), cost)
    }

    /// [`Self::evaluate_with_cost`] keeping the struct values (for values
    /// bound into another evaluation, or checked by the caller).
    pub fn evaluate_with_cost_raw(
        &mut self,
        expression: &str,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let program = match self.compiled(expression) {
            Ok(p) => p,
            Err(e) => {
                return (
                    Err(crate::cel_cost::CostEvalError::Exec(
                        cel::ExecutionError::function_error("compile", e.to_string()),
                    )),
                    0,
                )
            }
        };
        Self::evaluate_program_with_cost_raw(program, context, opts)
    }

    /// [`Self::evaluate_with_cost`] with `variables` resolved lazily through
    /// `lazy` (`composition.go`, see [`crate::cel_cost::LazyVariables`]): the
    /// context must not bind `variables` itself. The cost of the variables the
    /// expression read is in `lazy` (`GetAndResetCost`), not in the returned
    /// cost. Struct values are kept, for the caller to check.
    pub fn evaluate_with_cost_lazy_raw(
        &mut self,
        expression: &str,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
        lazy: &crate::cel_cost::LazyVariables,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let program = match self.compiled(expression) {
            Ok(p) => p,
            Err(e) => {
                return (
                    Err(crate::cel_cost::CostEvalError::Exec(
                        cel::ExecutionError::function_error("compile", e.to_string()),
                    )),
                    0,
                )
            }
        };
        let mut cel_context = cel_struct::new_context_for(program);
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }
        let (r, cost) = observed_eval(|| {
            crate::cel_cost::eval_with_cost_lazy(
                program.expression(),
                &cel_context,
                opts,
                Some(lazy),
            )
        });
        (r, cost)
    }

    /// [`Self::evaluate_with_cost_lazy_raw`] with the struct markers stripped.
    pub fn evaluate_with_cost_lazy(
        &mut self,
        expression: &str,
        context: &CELContext,
        opts: crate::cel_cost::CostOptions,
        lazy: &crate::cel_cost::LazyVariables,
    ) -> (
        std::result::Result<Value, crate::cel_cost::CostEvalError>,
        u64,
    ) {
        let (r, cost) = self.evaluate_with_cost_lazy_raw(expression, context, opts, lazy);
        (r.map(|v| cel_struct::strip_type_markers(&v)), cost)
    }

    /// Evaluate a MAP patch expression and run upstream's
    /// `CheckTypeNamesMatchFieldPathNames` on the result; a mismatch is
    /// `unexpected type name ...` (the caller adds `type mismatch: `).
    pub fn evaluate_to_value_checked(
        &mut self,
        expression: &str,
        context: &CELContext,
        mode: cel_struct::TypeCheck,
    ) -> Result<Value> {
        let program = self.compiled(expression)?;
        let mut cel_context = cel_struct::new_context_for(program);
        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }
        observed_eval(|| cel_struct::execute_checked(program, &cel_context, mode)).map_err(|e| {
            if e.starts_with("unexpected type name") {
                anyhow!("type mismatch: {e}")
            } else {
                anyhow!("Failed to execute CEL expression '{}': {}", expression, e)
            }
        })
    }

    /// Type-check a CEL expression without executing it
    pub fn type_check(&mut self, expression: &str) -> Result<()> {
        cel_struct::compile(expression)
            .map_err(|e| anyhow!("Failed to compile CEL expression '{}': {}", expression, e))?;
        Ok(())
    }
}

impl Default for CELEvaluator {
    fn default() -> Self {
        Self::new()
    }
}

/// A CEL error that comes from a declaration this server does not supply,
/// rather than from the expression being malformed.
/// `ObserveEvaluation` around `prog.ContextEval`
/// (admission/plugin/cel/validator.go, cel/common).
fn observed_eval<T>(f: impl FnOnce() -> T) -> T {
    let started = std::time::Instant::now();
    let r = f();
    crate::cel_metrics::observe_evaluation(started.elapsed());
    r
}

fn is_missing_declaration(err: &str) -> bool {
    let err = err.to_lowercase();
    err.contains("no such key")
        || err.contains("not found")
        || err.contains("undeclared")
        || err.contains("undefined")
        || err.contains("no matching overload")
}

/// Why `expression` does not compile, if it does not.
///
/// Upstream compiles against a typed CEL environment
/// (`validateMatchConditionsExpression`, validation.go:1100). kubernetes-rs has
/// no typed environment, so this compiles with the plain `cel` crate and
/// tolerates the errors that come from the missing declarations rather than
/// from the expression itself.
pub fn compile_failure(expression: &str) -> Option<String> {
    compile_failure_in(expression, true)
}

/// As [`compile_failure`], but only parses. The MutatingAdmissionPolicy
/// expressions use `Object{...}` / `JSONPatch{...}` struct initializers, which
/// the `cel` crate parses but panics on when executed ("Support structs!"),
/// so the execute step that catches webhook match-condition errors cannot be
/// applied to them.
pub fn parse_failure(expression: &str) -> Option<String> {
    compile_failure_in(expression, false)
}

fn compile_failure_in(expression: &str, execute: bool) -> Option<String> {
    // The antlr4rust parser panics on some invalid expressions instead of
    // returning `Err`.
    let source = expression.to_string();
    let program = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        crate::cel_struct::compile_program(&source, true)
    })) {
        Ok(Ok(p)) => p,
        Ok(Err(e)) => {
            // The CEL crate type-checks at compile time and rejects references
            // to declarations we do not supply (`object.metadata`), which are
            // valid at admission time.
            return (!is_missing_declaration(&e.to_string()))
                .then(|| format!("compilation failed: {e}"));
        }
        Err(_) => {
            return Some(format!(
                "compilation failed: invalid CEL expression '{expression}'"
            ))
        }
    };

    if !execute {
        return None;
    }

    // The CEL crate's parser accepts some expressions Kubernetes rejects.
    // Executing with an empty context catches the genuinely invalid ones.
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| program.execute_empty())) {
        Ok(Ok(_)) => None,
        Ok(Err(e)) => {
            (!is_missing_declaration(&e.to_string())).then(|| format!("compilation failed: {e}"))
        }
        Err(_) => Some(format!(
            "compilation failed: invalid CEL expression '{expression}'"
        )),
    }
}

/// CELContext holds variables available to CEL expressions
#[derive(Debug, Clone)]
pub struct CELContext {
    pub variables: HashMap<String, Value>,
    /// The schema of each variable bound with one.
    schemas: Schemas,
}

impl CELContext {
    /// Create a new empty CEL context
    pub fn new() -> Self {
        Self {
            variables: HashMap::new(),
            schemas: Schemas::new(),
        }
    }

    /// Create a CEL context for admission control
    ///
    /// Provides standard variables:
    /// - `object`: The object being created/updated/deleted
    /// - `oldObject`: The existing object (for UPDATE operations)
    /// - `request`: The admission request
    /// - `params`: Parameters from the binding
    pub fn for_admission(
        object: &serde_json::Value,
        old_object: Option<&serde_json::Value>,
        params: Option<&serde_json::Value>,
    ) -> Result<Self> {
        let mut context = Self::new();

        // Add object
        context.add_json_variable("object", object)?;

        // Add oldObject if present
        if let Some(old) = old_object {
            context.add_json_variable("oldObject", old)?;
        }

        // Add params if present
        if let Some(p) = params {
            context.add_json_variable("params", p)?;
        }

        // Add request metadata (simplified for now)
        let request = serde_json::json!({
            "operation": "CREATE", // This should be dynamic
            "userInfo": {},
            "namespace": "",
        });
        context.add_json_variable("request", &request)?;

        Ok(context)
    }

    /// Add a variable to the context
    pub fn add_variable(&mut self, name: String, value: Value) {
        self.variables.insert(name, value);
    }

    /// Bind `name` to a CEL optional: `optional.of(value)` when `value` is
    /// `Some`, else `optional.none()`. Port of
    /// `validationActivationWithOldSelf`'s `optionalOldSelfActivation`
    /// (`apiextensions-apiserver/pkg/apiserver/schema/cel/validation.go:776-793`,
    /// `types.OptionalNone` / `types.OptionalOf`).
    pub fn add_optional_json_variable(
        &mut self,
        name: &str,
        value: Option<&serde_json::Value>,
    ) -> Result<()> {
        let opt = match value {
            Some(v) => OptionalValue::of(json_to_cel_value(v)?),
            None => OptionalValue::none(),
        };
        self.variables
            .insert(name.to_string(), Value::Opaque(Arc::new(opt)));
        Ok(())
    }

    /// Like [`Self::add_json_variable`] but converts `value` with its
    /// structural schema ([`json_to_cel_value_with_schema`]). Evaluate such a
    /// context with [`CELEvaluator::evaluate_with_cost`], which raises the
    /// [`ErrorValue`]s of mismatched values.
    pub fn add_json_variable_with_schema(
        &mut self,
        name: &str,
        value: &serde_json::Value,
        schema: &JSONSchemaProps,
    ) -> Result<()> {
        let cel_value = json_to_cel_value_with_schema(value, schema)?;
        self.variables.insert(name.to_string(), cel_value);
        self.schemas
            .insert(name.to_string(), Arc::new(schema.clone()));
        Ok(())
    }

    /// Like [`Self::add_optional_json_variable`] with schema-aware conversion.
    pub fn add_optional_json_variable_with_schema(
        &mut self,
        name: &str,
        value: Option<&serde_json::Value>,
        schema: &JSONSchemaProps,
    ) -> Result<()> {
        let opt = match value {
            Some(v) => OptionalValue::of(json_to_cel_value_with_schema(v, schema)?),
            None => OptionalValue::none(),
        };
        self.variables
            .insert(name.to_string(), Value::Opaque(Arc::new(opt)));
        self.schemas
            .insert(name.to_string(), Arc::new(schema.clone()));
        Ok(())
    }

    /// Add a JSON value as a variable (converts to CEL Value)
    pub fn add_json_variable(&mut self, name: &str, value: &serde_json::Value) -> Result<()> {
        let cel_value = json_to_cel_value(value)?;
        self.variables.insert(name.to_string(), cel_value);
        Ok(())
    }
}

impl Default for CELContext {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a serde_json::Value to a CEL Value
pub fn json_to_cel_value(value: &serde_json::Value) -> Result<Value> {
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(b) => Ok(Value::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Int(i))
            } else if let Some(u) = n.as_u64() {
                Ok(Value::UInt(u))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Float(f))
            } else {
                Err(anyhow!("Invalid number: {}", n))
            }
        }
        serde_json::Value::String(s) => Ok(Value::String(std::sync::Arc::new(s.clone()))),
        serde_json::Value::Array(arr) => {
            let cel_values: Result<Vec<Value>> = arr.iter().map(json_to_cel_value).collect();
            Ok(Value::List(Arc::new(cel_values?)))
        }
        serde_json::Value::Object(obj) => {
            let mut map = HashMap::new();
            for (k, v) in obj {
                let key = Key::String(Arc::new(k.clone()));
                map.insert(key, json_to_cel_value(v)?);
            }
            Ok(Value::Map(Map { map: Arc::new(map) }))
        }
    }
}

/// `strfmt.ParseDuration` (`k8s.io/kube-openapi/pkg/validation/strfmt/duration.go`):
/// Go's `time.ParseDuration` first, else scala-style `<int><unit>` groups
/// (`ns|nano`, `us|µs|micro`, `ms|milli`, `s|sec`, `m|min`, `h|hr|hour`,
/// `d|day`, `w|wk|week`; the last variant of a unit matches as a prefix).
/// Returns nanoseconds.
fn strfmt_parse_duration(cand: &str) -> std::result::Result<i64, String> {
    if let Ok(n) = kubernetes_rs_common::go_duration::parse_go_duration(cand) {
        return Ok(n);
    }
    const UNITS: [(&[&str], i64); 8] = [
        (&["ns", "nano"], 1),
        (&["us", "µs", "micro"], 1_000),
        (&["ms", "milli"], 1_000_000),
        (&["s", "sec"], 1_000_000_000),
        (&["m", "min"], 60_000_000_000),
        (&["h", "hr", "hour"], 3_600_000_000_000),
        (&["d", "day"], 86_400_000_000_000),
        (&["w", "wk", "week"], 604_800_000_000_000),
    ];
    static MATCHER: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = MATCHER.get_or_init(|| regex::Regex::new(r"((\d+)\s*([A-Za-zµ]+))").expect("valid"));
    let mut dur: i64 = 0;
    let mut ok = false;
    for m in re.captures_iter(cand) {
        let factor: i64 = m[2].parse().map_err(|e| format!("{e}"))?;
        let unit = m[3].trim().to_lowercase();
        for (variants, multiplier) in UNITS {
            let last = variants.len() - 1;
            for (i, variant) in variants.iter().enumerate() {
                if (i == last && unit.starts_with(variant)) || variant.to_lowercase() == unit {
                    ok = true;
                    dur = dur.wrapping_add(factor.wrapping_mul(multiplier));
                }
            }
        }
    }
    if ok {
        Ok(dur)
    } else {
        Err(format!("unable to parse {cand} as duration"))
    }
}

/// `strfmt.ParseDateTime` (`.../strfmt/time.go:67-81`): "" is the Unix epoch;
/// otherwise the RFC3339 layouts, then `2006-01-02T15:04:05` (no zone, UTC),
/// whose error is the one returned.
fn strfmt_parse_date_time(
    s: &str,
) -> std::result::Result<chrono::DateTime<chrono::FixedOffset>, String> {
    if s.is_empty() {
        return Ok(chrono::DateTime::UNIX_EPOCH.fixed_offset());
    }
    let parsed =
        go_time::parse(Layout::Rfc3339, s).or_else(|_| go_time::parse(Layout::LocalDateTime, s))?;
    fixed_offset_time(parsed)
}

/// The instant of a [`go_time::Parsed`].
fn fixed_offset_time(
    parsed: go_time::Parsed,
) -> std::result::Result<chrono::DateTime<chrono::FixedOffset>, String> {
    chrono::FixedOffset::east_opt(parsed.offset_secs)
        .and_then(|offset| parsed.local.and_local_timezone(offset).single())
        .ok_or_else(|| "time out of range".to_string())
}

/// cel-go's `types.Err` as a value: what `UnstructuredToVal` returns for data
/// that does not match its schema. It is raised when an expression reads the
/// value ([`crate::cel_cost`]), not when the object is bound.
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorValue(pub ExecutionError);

// `Opaque` equality needs `Eq`; an `ErrorValue` is never compared as a value,
// the walker raises it first.
impl Eq for ErrorValue {}

impl Opaque for ErrorValue {
    fn runtime_type_name(&self) -> &str {
        "kubernetes.ErrorValue"
    }
}

impl ErrorValue {
    /// The error `value` carries, if it is one.
    pub fn of(value: &Value) -> Option<&ExecutionError> {
        match value {
            Value::Opaque(o) => o.downcast_ref::<ErrorValue>().map(|e| &e.0),
            _ => None,
        }
    }

    /// The first error among `value` and, for lists and maps, its members.
    pub fn find(value: &Value) -> Option<&ExecutionError> {
        match value {
            Value::List(l) => l.iter().find_map(Self::find),
            Value::Map(m) => m.map.values().find_map(Self::find),
            _ => Self::of(value),
        }
    }

    pub fn into_value(error: ExecutionError) -> Value {
        Value::Opaque(Arc::new(ErrorValue(error)))
    }
}

/// `types.NewErr(message)`.
fn new_err(message: impl Into<String>) -> Value {
    ErrorValue::into_value(ExecutionError::function_error(
        "unstructured",
        message.into(),
    ))
}

/// Schema-aware conversion of an unstructured value to a CEL value. Port of
/// `UnstructuredToVal`
/// (`staging/src/k8s.io/apiserver/pkg/cel/common/valuesunstructured.go:38-210`):
/// `x-kubernetes-int-or-string` is a string or an int; `string` with format
/// `duration` / `date` / `date-time` / `byte` becomes a CEL duration /
/// timestamp / timestamp / bytes; `number` is a double (whole numbers
/// included); objects and arrays are converted member by member with their
/// property / `additionalProperties` / `items` schema. As upstream, a value
/// that does not match its schema is not a conversion failure: it becomes an
/// [`ErrorValue`] with upstream's message, raised only if it is read. In an
/// object with properties a `null` member is absent (`unstructuredMap.Find`).
///
/// Deliberate differences, each leniency rather than new behaviour:
/// - Members with no schema (unknown keys, schemaless nodes, nodes marked
///   `x-kubernetes-preserve-unknown-fields`) convert schema-blind, where
///   upstream wraps them in an opaque `unknownPreserved` value.
/// - `x-kubernetes-list-type` map/set list equality semantics are not
///   modelled; lists are plain CEL lists.
pub fn json_to_cel_value_with_schema(
    value: &serde_json::Value,
    schema: &JSONSchemaProps,
) -> Result<Value> {
    use serde_json::Value as J;
    if value.is_null() {
        return Ok(if schema.nullable == Some(true) {
            Value::Null
        } else {
            new_err("invalid data, got null for schema with nullable=false")
        });
    }
    if schema.x_kubernetes_int_or_string == Some(true) {
        return match value {
            J::String(s) => Ok(Value::String(Arc::new(s.clone()))),
            J::Number(n) if n.as_i64().is_some() => Ok(Value::Int(n.as_i64().unwrap())),
            _ => Ok(new_err(
                "invalid data, expected XIntOrString value to be either a string or integer",
            )),
        };
    }
    let type_name = |v: &J| match v {
        J::Null => "<nil>",
        J::Bool(_) => "bool",
        J::Number(n) if n.is_f64() => "float64",
        J::Number(_) => "int64",
        J::String(_) => "string",
        J::Array(_) => "[]interface {}",
        J::Object(_) => "map[string]interface {}",
    };
    match schema.type_.as_deref().unwrap_or("") {
        "object" => {
            let Some(obj) = value.as_object() else {
                return Ok(new_err(
                    "invalid data, expected a map for the provided schema with type=object",
                ));
            };
            let addl = match schema.additional_properties.as_deref() {
                Some(JSONSchemaPropsOrBool::Schema(s)) => Some(s),
                _ => None,
            };
            let mut map = HashMap::new();
            for (k, v) in obj {
                if v.is_null() && schema.properties.is_some() {
                    continue;
                }
                let child = schema.properties.as_ref().and_then(|p| p.get(k)).or(
                    if schema.properties.is_none() {
                        addl
                    } else {
                        None
                    },
                );
                let cv = match child {
                    Some(cs) => json_to_cel_value_with_schema(v, cs)?,
                    None => json_to_cel_value(v)?,
                };
                map.insert(Key::String(Arc::new(k.clone())), cv);
            }
            Ok(Value::Map(Map { map: Arc::new(map) }))
        }
        "array" => {
            let Some(arr) = value.as_array() else {
                return Ok(new_err(
                    "invalid data, expected an array for the provided schema with type=array",
                ));
            };
            let items = match schema.items.as_deref() {
                Some(JSONSchemaPropsOrArray::Schema(s)) => s,
                _ => {
                    return Ok(new_err(
                        "invalid array type, expected Items with a non-empty Schema",
                    ))
                }
            };
            let vals: Result<Vec<Value>> = arr
                .iter()
                .map(|v| json_to_cel_value_with_schema(v, items))
                .collect();
            Ok(Value::List(Arc::new(vals?)))
        }
        "string" => {
            let Some(s) = value.as_str() else {
                return Ok(new_err(format!(
                    "invalid data, expected string, got {}",
                    type_name(value)
                )));
            };
            match schema.format.as_deref().unwrap_or("") {
                "duration" => Ok(match strfmt_parse_duration(s) {
                    Ok(nanos) => Value::Duration(chrono::Duration::nanoseconds(nanos)),
                    Err(e) => new_err(format!("Invalid duration {s}: {e}")),
                }),
                "date" => Ok(
                    match go_time::parse(Layout::Date, s).and_then(fixed_offset_time) {
                        Ok(dt) => Value::Timestamp(dt),
                        Err(e) => new_err(format!("Invalid date formatted string {s}: {e}")),
                    },
                ),
                "date-time" => Ok(match strfmt_parse_date_time(s) {
                    Ok(dt) => Value::Timestamp(dt),
                    Err(e) => new_err(format!("Invalid date-time formatted string {s}: {e}")),
                }),
                "byte" => Ok(match go_base64::decode_std(s.as_bytes()) {
                    Ok(b) => Value::Bytes(Arc::new(b)),
                    Err(e) => new_err(format!("Invalid byte formatted string {s}: {e}")),
                }),
                _ => Ok(Value::String(Arc::new(s.to_string()))),
            }
        }
        "number" => match value {
            J::Number(n) => Ok(Value::Float(n.as_f64().unwrap_or(f64::NAN))),
            _ => Ok(new_err(format!(
                "invalid data, expected float, got {}",
                type_name(value)
            ))),
        },
        "integer" => match value {
            J::Number(n) if n.is_i64() => Ok(Value::Int(n.as_i64().unwrap())),
            J::Number(n) if n.is_u64() => Ok(Value::UInt(n.as_u64().unwrap())),
            _ => Ok(new_err(format!(
                "invalid data, expected int, got {}",
                type_name(value)
            ))),
        },
        "boolean" => match value {
            J::Bool(b) => Ok(Value::Bool(*b)),
            _ => Ok(new_err(format!(
                "invalid data, expected bool, got {}",
                type_name(value)
            ))),
        },
        // No type: x-kubernetes-preserve-unknown-fields or an untyped node.
        _ => json_to_cel_value(value),
    }
}
