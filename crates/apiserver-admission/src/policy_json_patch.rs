//! The MutatingAdmissionPolicy `jsonPatch` patcher.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/admission/plugin/policy/
//! mutating/patch/json_patch.go` (`NewJSONPatcher`, `jsonPatcher.Patch`,
//! `evaluatePatchExpression`) and its tests (`json_patch_test.go`
//! `TestJSONPatch`).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
use kubernetes_rs_cel::cel_authz_library;
use kubernetes_rs_cel::cel_cost::{charge_budget, CostEvalError, CostOptions, LazyVariables};
use kubernetes_rs_cel::cel_struct::{self, TypeCheck};
use kubernetes_rs_common::admission::GroupVersionKind;
use kubernetes_rs_common::admission::Operation as AdmissionOperation;
use kubernetes_rs_common::auth::UserInfo;
use serde_json::{json, Value};

use super::policy_json_patch_ops::{apply, ApplyError, Operation};
use super::policy_mutating::{PatchError, PatchRequest, Patcher};

/// `NewJSONPatcher` (json_patch.go:63-66) over a `JSONPatchCondition`
/// (json_patch.go:45-59: expression returning `list(JSONPatch)`).
pub struct JsonPatcher {
    expression: String,
    /// `PatchEvaluator.CompilationErrors()`, found when the patcher is built.
    compile_error: Option<String>,
    /// `spec.variables`, `(name, expression)` in declaration order
    /// (`CompositionEnv.CompiledVariables`, cel/composition.go).
    variables: Vec<(String, String)>,
    evaluator: Mutex<CELEvaluator>,
}

impl JsonPatcher {
    pub fn new_patcher(expression: &str) -> Arc<dyn Patcher> {
        Self::new_patcher_with_variables(expression, &[])
    }

    /// `CompositedCompiler.CompileMutatingEvaluator` (cel/composition.go):
    /// `variables` are the policy's `spec.variables`, `(name, expression)` in
    /// declaration order.
    pub fn new_patcher_with_variables(
        expression: &str,
        variables: &[(String, String)],
    ) -> Arc<dyn Patcher> {
        let compile_error = cel_struct::compile(expression).err();
        Arc::new(Self {
            expression: expression.to_string(),
            compile_error,
            variables: variables.to_vec(),
            evaluator: Mutex::new(CELEvaluator::new()),
        })
    }

    /// `evaluatePatchExpression` (json_patch.go:118-192): evaluate the
    /// expression and turn each `JSONPatch` element into an `Operation`.
    fn evaluate_patch_expression(
        &self,
        r: &PatchRequest<'_>,
        remaining_budget: i64,
    ) -> Result<Vec<Operation>, PatchError> {
        // json_patch.go:121: `ForInput(..., remainingBudget)`; the remaining
        // budget returned is discarded by `Patch` (`patchObj, _, err :=`).
        let (json, _) = evaluate_expression_budgeted(
            &self.evaluator,
            &self.expression,
            &self.variables,
            r,
            TypeCheck::JsonPatchValues,
            remaining_budget,
        )?;
        Self::operations_from(json)
    }

    fn operations_from(json: Value) -> Result<Vec<Operation>, PatchError> {
        let Value::Array(items) = json else {
            return Err(PatchError::Other(
                "type mismatch: JSONPatchType.expression should evaluate to array".into(),
            ));
        };
        items
            .into_iter()
            .map(|item| {
                let Value::Object(m) = item else {
                    return Err(PatchError::Other(
                        "type mismatch: JSONPatchType.expression should evaluate to array of JSONPatch"
                            .into(),
                    ));
                };
                // resultOp["op"/"path"] are always set (the Go zero value is
                // ""); "from" only when non-empty; "value" only when set.
                let s = |k: &str| m.get(k).and_then(Value::as_str).unwrap_or("").to_string();
                let from = s("from");
                Ok(Operation {
                    op: s("op"),
                    path: Some(s("path")),
                    from: (!from.is_empty()).then_some(from),
                    value: m.get("value").cloned(),
                })
            })
            .collect()
    }
}

/// The shared half of `jsonPatcher.evaluatePatchExpression` and
/// `applyConfigPatcher.Patch`: bind `object`/`oldObject`/`params`/
/// `namespaceObject`/`request`, evaluate, and marshal the result to JSON.
///
/// `MutatingEvaluator.ForInput(..., remainingBudget)` (cel/mutation.go:51-70):
/// the composited variables the expression read and the expression itself are
/// charged against `remaining_budget` (`activation.Evaluate`, activation.go:
/// 132-189), so an out-of-budget expression fails with the `ErrOutOfBudget`
/// error before any evaluation error is reported. Returns the value and the
/// remaining budget.
pub fn evaluate_expression_budgeted(
    evaluator: &Mutex<CELEvaluator>,
    expression: &str,
    variables: &[(String, String)],
    r: &PatchRequest<'_>,
    check: TypeCheck,
    remaining_budget: i64,
) -> Result<(Value, i64), PatchError> {
    let activation = Activation::new(variables, r)?;
    let (result, report) = evaluate_expression_costed(evaluator, expression, &activation, check);
    let remaining = charge_budget(Some(report.composition_cost), report.cost, remaining_budget)
        .map_err(|e| PatchError::Other(e.detail))?;
    result.map(|v| (v, remaining))
}

/// What a costed evaluation spent (`EvalDetails.ActualCost()` and the
/// `compositionContext` cost, activation.go:132-189).
#[derive(Debug, Default)]
pub struct CostReport {
    /// The expression's own actual cost.
    pub cost: u64,
    /// `compositionContext.GetAndResetCost()`: the cost of the variables this
    /// expression was the first of the activation to read.
    pub composition_cost: i64,
}

/// `newActivation` and `compositionContext.Variables` (cel/activation.go,
/// cel/composition.go) for one `ForInput`: `object`/`oldObject`/`params`/
/// `namespaceObject`/`request`/`authorizer`, and the lazily evaluated,
/// memoized `variables`.
pub struct Activation {
    context: CELContext,
    variables: LazyVariables,
}

impl Activation {
    pub fn new(variables: &[(String, String)], r: &PatchRequest<'_>) -> Result<Self, PatchError> {
        let mut ctx = CELContext::new();
        let attrs = r.versioned_attributes;
        let request = create_admission_request(r);
        let vars: [(&str, &Value); 5] = [
            (
                "object",
                attrs.versioned_object.as_ref().unwrap_or(&Value::Null),
            ),
            (
                "oldObject",
                attrs.versioned_old_object.as_ref().unwrap_or(&Value::Null),
            ),
            ("params", r.param.unwrap_or(&Value::Null)),
            ("namespaceObject", r.namespace.unwrap_or(&Value::Null)),
            ("request", &request),
        ];
        for (name, v) in vars {
            ctx.add_json_variable(name, v)
                .map_err(|e| PatchError::Other(e.to_string()))?;
        }
        // activation.go:52-55: `authorizer` and `authorizer.requestResource`
        // exist only when `inputs.Authorizer != nil`.
        if let Some(authz) = &r.authorizer {
            let user = r.attributes.user_info.clone().unwrap_or(UserInfo {
                username: String::new(),
                uid: String::new(),
                groups: Vec::new(),
                extra: Default::default(),
            });
            ctx.add_variable(
                cel_authz_library::AUTHORIZER_VAR.to_string(),
                cel_authz_library::new_authorizer_val(&user, authz.clone()),
            );
            ctx.add_variable(
                cel_authz_library::REQUEST_RESOURCE_AUTHORIZER_VAR.to_string(),
                cel_authz_library::new_resource_authorizer_val(
                    &user,
                    authz.clone(),
                    &r.attributes.resource.group,
                    &r.attributes.resource.resource,
                    &r.attributes.subresource,
                    &r.attributes.namespace,
                    &r.attributes.name,
                ),
            );
        }

        let variables = LazyVariables::new(variables.to_vec(), ctx.variables.clone());
        Ok(Self {
            context: ctx,
            variables,
        })
    }
}

/// Evaluate `expression` over `activation`, reporting the runtime cost
/// (cel-go `cel.CostTracking`, #3323). The expression and each variable run
/// under the per-call limit (`environment/base.go:83`).
pub fn evaluate_expression_costed(
    evaluator: &Mutex<CELEvaluator>,
    expression: &str,
    activation: &Activation,
    check: TypeCheck,
) -> (Result<Value, PatchError>, CostReport) {
    let (result, cost) = evaluator.lock().unwrap().evaluate_with_cost_lazy_raw(
        expression,
        &activation.context,
        CostOptions::default(),
        &activation.variables,
    );
    let report = CostReport {
        cost,
        composition_cost: activation.variables.get_and_reset_cost(),
    };
    let value = result
        .map_err(|e| {
            // A failed variable is the error value
            // `composited variable %q fails to ...` itself.
            match e {
                CostEvalError::Exec(cel::ExecutionError::FunctionError { function, message })
                    if function == "variables" =>
                {
                    message
                }
                e => format!("Failed to execute CEL expression '{expression}': {e}"),
            }
        })
        .and_then(|v| {
            cel_struct::finish_checked(v, check).map_err(|e| {
                if e.starts_with("unexpected type name") {
                    format!("type mismatch: {e}")
                } else {
                    format!("Failed to execute CEL expression '{expression}': {e}")
                }
            })
        })
        .and_then(|v| {
            v.json().map_err(|e| {
                format!(
                    "JSONPath valueExpression evaluated to a type that could not marshal to JSON: {e}"
                )
            })
        })
        .map_err(PatchError::Other);
    (value, report)
}

/// `CreateAdmissionRequest` (admission/plugin/cel/condition.go:115-175):
/// `Object`/`OldObject` are left unset, the kind/resource are the matched
/// equivalents and `requestKind`/`requestResource` the request's own.
/// `userInfo` is `authenticationv1.UserInfo` (every field `omitempty`, so a
/// nil user is `{}`), `dryRun` is `attr.IsDryRun()` and `options` is
/// `attr.GetOperationOptions()` (omitted when there are none). The request is
/// converted to unstructured (activation.go), so the `omitempty`
/// `subResource`, `requestSubResource`, `name` and `namespace` are absent while
/// empty.
fn create_admission_request(r: &PatchRequest<'_>) -> Value {
    let attr = r.attributes;
    let k = &r.versioned_attributes.versioned_kind;
    let res = r.matched_resource;
    let mut user_info = serde_json::Map::new();
    if let Some(u) = &attr.user_info {
        if !u.username.is_empty() {
            user_info.insert("username".into(), json!(u.username));
        }
        if !u.uid.is_empty() {
            user_info.insert("uid".into(), json!(u.uid));
        }
        if !u.groups.is_empty() {
            user_info.insert("groups".into(), json!(u.groups));
        }
        if !u.extra.is_empty() {
            user_info.insert("extra".into(), json!(u.extra));
        }
    }
    let mut request = json!({
        "kind": {"group": k.group, "version": k.version, "kind": k.kind},
        "resource": {"group": res.group, "version": res.version, "resource": res.resource},
        "requestKind": {
            "group": attr.kind.group, "version": attr.kind.version, "kind": attr.kind.kind,
        },
        "requestResource": {
            "group": attr.resource.group,
            "version": attr.resource.version,
            "resource": attr.resource.resource,
        },
        "operation": match attr.operation {
            AdmissionOperation::Create => "CREATE",
            AdmissionOperation::Update => "UPDATE",
            AdmissionOperation::Delete => "DELETE",
            AdmissionOperation::Connect => "CONNECT",
        },
        "userInfo": user_info,
        "dryRun": attr.dry_run,
    });
    for (key, value) in [
        ("subResource", &attr.subresource),
        ("requestSubResource", &attr.subresource),
        ("name", &attr.name),
        ("namespace", &attr.namespace),
    ] {
        if !value.is_empty() {
            request[key] = json!(value);
        }
    }
    if let Some(options) = &attr.operation_options {
        request["options"] = options.clone();
    }
    request
}

/// Unknown field paths of `object` when decoded as the typed `kind`; `None`
/// for a kind with no typed model here (the `*unstructured.Unstructured`
/// branch, json_patch.go:102-103, which has nothing to decode strictly).
fn unknown_fields_of(kind: &GroupVersionKind, object: &Value) -> Option<Vec<String>> {
    use kubernetes_rs_apiserver_defaults::validation::find_unknown_fields_via_schema as f;
    use kubernetes_rs_common::resources as r;
    Some(match (kind.group.as_str(), kind.kind.as_str()) {
        ("", "Pod") => f::<r::Pod>(object),
        ("", "ReplicationController") => f::<r::ReplicationController>(object),
        ("", "Service") => f::<r::Service>(object),
        ("", "LimitRange") => f::<r::LimitRange>(object),
        ("", "PersistentVolumeClaim") => f::<r::volume::PersistentVolumeClaim>(object),
        ("apps", "Deployment") => f::<r::Deployment>(object),
        ("apps", "DaemonSet") => f::<r::DaemonSet>(object),
        ("apps", "StatefulSet") => f::<r::StatefulSet>(object),
        ("apps", "ReplicaSet") => f::<r::ReplicaSet>(object),
        ("batch", "Job") => f::<r::Job>(object),
        ("batch", "CronJob") => f::<r::CronJob>(object),
        _ => return None,
    })
}

/// The strict typed decode of the patched object (json_patch.go:87 encodes
/// with `Strict: true`, :111 `jsonSerializer.Decode(patchedJS, ...)` and wraps
/// a failure in `apierrors.NewInternalError`), e.g.
/// `strict decoding error: unknown field "spec.bogus"`.
///
/// Deliberate deviation: upstream's input is the typed object re-encoded, so
/// it never carries a field the type lacks. Ours is the stored JSON, which may
/// carry fields our structs do not model, so only unknown fields the patch
/// itself introduced are reported.
fn strict_decode_check(
    kind: &GroupVersionKind,
    before: &Value,
    patched: &Value,
) -> Result<(), PatchError> {
    let Some(after) = unknown_fields_of(kind, patched) else {
        return Ok(());
    };
    let existing = unknown_fields_of(kind, before).unwrap_or_default();
    let introduced: Vec<String> = after
        .into_iter()
        .filter(|f| !existing.contains(f))
        .map(|f| format!("unknown field \"{f}\""))
        .collect();
    if introduced.is_empty() {
        return Ok(());
    }
    Err(PatchError::Status(kubernetes_rs_common::Error::Internal(
        format!("strict decoding error: {}", introduced.join(", ")),
    )))
}

#[async_trait]
impl Patcher for JsonPatcher {
    /// `jsonPatcher.Patch` (json_patch.go:72-116), over the unstructured
    /// representation (the `*unstructured.Unstructured` branch at :102-103).
    async fn patch(
        &self,
        request: &PatchRequest<'_>,
        runtime_cel_cost_budget: i64,
    ) -> Result<Value, PatchError> {
        if let Some(e) = &self.compile_error {
            // cel_struct checks `Object.<path>{}` type names statically
            // (CheckTypeNamesMatchFieldPathNames), which upstream does at
            // runtime and wraps as "type mismatch: %w" (json_patch.go:170-173).
            return Err(PatchError::Other(
                if e.starts_with("unexpected type name") {
                    format!("type mismatch: {e}")
                } else {
                    e.clone()
                },
            ));
        }
        let ops = self.evaluate_patch_expression(request, runtime_cel_cost_budget)?;
        let object = request
            .versioned_attributes
            .versioned_object
            .clone()
            .unwrap_or(Value::Null);
        match apply(&object, &ops) {
            Ok(patched) => {
                strict_decode_check(
                    &request.versioned_attributes.versioned_kind,
                    &object,
                    &patched,
                )?;
                Ok(patched)
            }
            // If a json patch fails a test operation, the patch must not be
            // applied (json_patch.go:94-97).
            Err(ApplyError::TestFailed) => Ok(object),
            Err(e) => Err(PatchError::Other(format!("JSON Patch: {e}"))),
        }
    }
}
