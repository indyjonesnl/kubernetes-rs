//! CEL compilation for the structured authentication configuration.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/authentication/cel/compile.go`
//! (`NewDefaultCompiler`, `CompileClaimsExpression`, `CompileUserExpression`,
//! `compile`, `buildUserType`, `mustBuildEnvs`), `interface.go` (the
//! `ReturnTypes()` of each expression accessor) and, for the email checks,
//! `pkg/apis/apiserver/validation/validation.go` (`hasSelectExp`,
//! `isIdentOperand`, `isConstField`).
//!
//! Two environments are built from the base environment set, one declaring
//! `claims` (`map<string, any>`) and one declaring `user`
//! (`kubernetes.UserInfo`), and compiled expressions are parsed, type-checked
//! with the cel-go checker port (`kubernetes-rs-cel-checker`) and compared with
//! the accessor's return types. Claim and extra mappings accept any result
//! (`celgo.AnyType`: "strict type checking is done during evaluation");
//! claim validation rules and user validation rules must be `bool`.

use crate::cel_checker_shadow::checker_env_set;
use crate::cel_versions::{EnvSet, EnvType};
use cel::common::ast::{EntryExpr, Expr, IdedExpr, LiteralValue};
use kubernetes_rs_cel_checker as checker;
use kubernetes_rs_cel_checker::decl::{DeclField, DeclType, DeclTypeProvider};
use kubernetes_rs_cel_checker::DType;
use std::collections::BTreeMap;
use std::sync::Arc;

/// `claimsVarName` / `userVarName` (compile.go:30-31).
pub const CLAIMS_VAR: &str = "claims";
pub const USER_VAR: &str = "user";

/// `ExpressionAccessor.ReturnTypes()` (interface.go): `ClaimMappingExpression`
/// and `ExtraMappingExpression` accept `AnyType`; `ClaimValidationCondition`
/// and `UserValidationCondition` require `BoolType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturnType {
    Any,
    Bool,
}

/// `buildUserType` (compile.go:149-171).
fn build_user_type() -> DeclType {
    let field = |name: &str, ty: DeclType| {
        (
            name.to_string(),
            DeclField {
                name: name.to_string(),
                ty,
                required: false,
            },
        )
    };
    let string = || DeclType::simple(DType::Str);
    let fields: BTreeMap<String, DeclField> = [
        field("username", string()),
        field("uid", string()),
        field("groups", DeclType::list(string(), -1)),
        field("extra", DeclType::map(DeclType::list(string(), -1), -1)),
    ]
    .into_iter()
    .collect();
    DeclType::object("kubernetes.UserInfo", fields)
}

/// `claimsType` (compile.go:177): `map<string, any>`.
fn build_claims_type() -> DeclType {
    DeclType::map(DeclType::simple(DType::Any), -1)
}

/// What a successful [`compile`] keeps of the `CompilationResult.AST` that the
/// validation reads: `usesEmailClaim` / `usesEmailVerifiedClaim`
/// (`hasSelectExp(ast.Expr(), "claims", "email" | "email_verified")`). A string
/// literal that merely contains the text does not count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Compiled {
    pub uses_email_claim: bool,
    pub uses_email_verified_claim: bool,
}

/// `compiler.compile` (compile.go:81-146), up to program construction: parse,
/// check in the environment declaring `var_name`, then the return type check.
/// The error is the `Detail` of `apiservercel.Error`
/// (`convertCELErrorToValidationError` passes it on as the field error detail).
pub fn compile(
    set: &EnvSet,
    var_name: &str,
    expression: &str,
    return_type: ReturnType,
) -> Result<Compiled, String> {
    let env_type = EnvType::StoredExpressions;
    let (env_set, ct) = checker_env_set(set, env_type);
    let source = expression.to_string();
    // The antlr4rust parser panics on some invalid expressions.
    let parsed = std::panic::catch_unwind(|| {
        kubernetes_rs_cel_checker::parser::parse_for_check(env_set.parser(ct), &source)
    })
    .map_err(|_| format!("compilation failed: Syntax error in '{expression}'"))?;
    let (parsed, source_info) = match parsed {
        Ok(p) => p,
        Err(e) => return Err(format!("compilation failed: {e}")),
    };
    let decl = if var_name == USER_VAR {
        build_user_type()
    } else {
        build_claims_type()
    };
    let provider = DeclTypeProvider::new(
        std::slice::from_ref(&decl),
        Arc::new(checker::MapProvider::new()),
        true,
    );
    let mut env = env_set.env(ct, checker::Container::default(), Arc::new(provider));
    env.add_ident(checker::VariableDecl::new(var_name, decl.dtype()))
        .map_err(|e| format!("unexpected error loading CEL environment: {e}"))?;
    let locator = checker::SourceLocator::new(&source_info, expression);
    let (ast, errs) = checker::check(&parsed, &mut env, &locator);
    if !errs.errors().is_empty() {
        return Err(format!(
            "compilation failed: {}",
            errs.to_display_string(Some(expression))
        ));
    }
    if return_type == ReturnType::Bool {
        let output = ast.output_type().cloned().unwrap_or(DType::Dyn);
        if output != DType::Bool {
            return Err("must evaluate to bool".to_string());
        }
    }
    Ok(Compiled {
        uses_email_claim: has_select_exp(&parsed, CLAIMS_VAR, "email"),
        uses_email_verified_claim: has_select_exp(&parsed, CLAIMS_VAR, "email_verified"),
    })
}

/// `CompileClaimsExpression` (compile.go:60-63).
pub fn compile_claims_expression(
    set: &EnvSet,
    expression: &str,
    return_type: ReturnType,
) -> Result<Compiled, String> {
    compile(set, CLAIMS_VAR, expression, return_type)
}

/// `CompileUserExpression` (compile.go:65-68).
pub fn compile_user_expression(
    set: &EnvSet,
    expression: &str,
    return_type: ReturnType,
) -> Result<Compiled, String> {
    compile(set, USER_VAR, expression, return_type)
}

/// `isIdentOperand`: the sanity check against an empty operand included.
fn is_ident_operand(e: &IdedExpr, operand: &str) -> bool {
    !operand.is_empty() && matches!(&e.expr, Expr::Ident(n) if n.as_str() == operand)
}

/// `isConstField`.
fn is_const_field(e: &IdedExpr, field: &str) -> bool {
    !field.is_empty()
        && matches!(&e.expr, Expr::Literal(LiteralValue::String(s)) if s.as_ref() as &str == field)
}

/// `hasSelectExp` (validation.go:454-528). `operators.OptSelect` is `_?._`.
pub fn has_select_exp(e: &IdedExpr, operand: &str, field: &str) -> bool {
    match &e.expr {
        Expr::Unspecified | Expr::Literal(_) | Expr::Ident(_) => false,
        Expr::Select(s) => {
            if is_ident_operand(&s.operand, operand) && s.field == field {
                return true;
            }
            has_select_exp(&s.operand, operand, field)
        }
        Expr::Call(c) => {
            if c.target.is_none()
                && c.func_name == "_?._"
                && c.args.len() == 2
                && is_ident_operand(&c.args[0], operand)
                && is_const_field(&c.args[1], field)
            {
                return true;
            }
            if c.args.iter().any(|a| has_select_exp(a, operand, field)) {
                return true;
            }
            c.target
                .as_ref()
                .is_some_and(|t| has_select_exp(t, operand, field))
        }
        Expr::List(l) => l
            .elements
            .iter()
            .any(|el| has_select_exp(el, operand, field)),
        Expr::Map(m) => m
            .entries
            .iter()
            .any(|en| entry_has(&en.expr, operand, field)),
        Expr::Struct(s) => s
            .entries
            .iter()
            .any(|en| entry_has(&en.expr, operand, field)),
        Expr::Comprehension(c) => [
            &c.iter_range,
            &c.accu_init,
            &c.loop_cond,
            &c.loop_step,
            &c.result,
        ]
        .into_iter()
        .any(|p| has_select_exp(p, operand, field)),
    }
}

fn entry_has(en: &EntryExpr, operand: &str, field: &str) -> bool {
    match en {
        EntryExpr::StructField(f) => has_select_exp(&f.value, operand, field),
        EntryExpr::MapEntry(m) => {
            has_select_exp(&m.key, operand, field) || has_select_exp(&m.value, operand, field)
        }
    }
}
