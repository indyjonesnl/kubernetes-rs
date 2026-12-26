//! The typed CEL environment authorization `matchConditions` are compiled
//! against, and the selector-usage detection of its compiler.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/authorization/cel/compile.go`:
//! `mustBuildEnv` / `buildRequestType` / `buildResourceAttributesType` /
//! `buildFieldSelectorType` / `buildLabelSelectorType` /
//! `buildSelectorRequirementType` / `buildNonResourceAttributesType`
//! (:173-268) declare the single variable `request` of object type
//! `kubernetes.SubjectAccessReviewSpec`, and `CompileCELExpression`
//! (:81-171) compiles with it, enforces `ReturnTypes()` (`[bool]`) and walks
//! the AST for `fieldSelector` / `labelSelector` (:128-159).
//!
//! The compile is cel-go's: `kubernetes_rs_cel_checker` type-checks the
//! expression against that environment.

use crate::cel_checker_shadow::checker_env_set;
use crate::cel_policy_types::{DeclType, PolicyCheck};
use crate::cel_versions::{EnvSet, EnvType};
use cel::common::ast::{EntryExpr, Expr, IdedExpr, LiteralValue};
use kubernetes_rs_cel_checker as checker;
use kubernetes_rs_cel_checker::decl::{DeclField, DeclTypeProvider};
use kubernetes_rs_cel_checker::DType;
use kubernetes_rs_common::feature_gates::{self, Feature};
use std::collections::BTreeMap;
use std::sync::Arc;

/// `subjectAccessReviewRequestVarName` (compile.go:36).
const REQUEST: &str = "request";
/// `fieldSelectorVarName` / `labelSelectorVarName` (compile.go:38-39).
const FIELD_SELECTOR: &str = "fieldSelector";
const LABEL_SELECTOR: &str = "labelSelector";
/// `operators.OptSelect`.
const OPT_SELECT: &str = "_?._";

/// What a successful compile records (`CompilationResult.UsesFieldSelector` /
/// `UsesLabelSelector`, compile.go:47-51).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SelectorUsage {
    pub uses_field_selector: bool,
    pub uses_label_selector: bool,
}

/// `CompileCELExpression` (compile.go:81-171) for an expression whose
/// `ReturnTypes()` is `[bool]` (`SubjectAccessReviewMatchCondition`,
/// interface.go): the selector usage, or the `Detail` of the compile error.
pub fn compile_authorization_expression(expression: &str) -> Result<SelectorUsage, String> {
    // `NewDefaultCompiler` (compile.go:70-72).
    let set = EnvSet::must_base_env_set(crate::cel_versions::default_compatibility_version());
    let selectors = feature_gates::enabled(Feature::AuthorizeWithSelectors);
    check_authorization_compile(&set, selectors, expression)
}

/// [`compile_authorization_expression`] against the environment of `set`.
pub fn check_authorization_compile(
    set: &EnvSet,
    authorize_with_selectors: bool,
    expression: &str,
) -> Result<SelectorUsage, String> {
    let Some((root, check)) = check_parsed(set, authorize_with_selectors, expression) else {
        return Err(syntax_error(expression));
    };
    if !check.errors.is_empty() {
        return Err(format!("compilation failed: {}", check.display));
    }
    // compile.go:97-115: `ReturnTypes()` is `[bool]`.
    let output = check.output.unwrap_or(DType::Dyn);
    if output != DType::Bool {
        return Err(format!("must evaluate to bool but got {}", output.name()));
    }
    let mut usage = SelectorUsage::default();
    detect_selector_usage(&root, &mut usage);
    Ok(usage)
}

/// The `Detail` of an expression that does not parse.
fn syntax_error(expression: &str) -> String {
    match std::panic::catch_unwind(|| crate::cel_struct::compile(expression)) {
        Ok(Err(e)) => format!("compilation failed: {e}"),
        _ => format!("compilation failed: invalid CEL expression '{expression}'"),
    }
}

/// compile.go:128-159: a pre-order visit recording `.fieldSelector` /
/// `.labelSelector` selects and `.?fieldSelector` / `.?labelSelector` optional
/// selects (a call to `_?._` whose second argument is a string literal).
fn detect_selector_usage(e: &IdedExpr, usage: &mut SelectorUsage) {
    // "we already know we use both, no need to inspect more".
    if usage.uses_field_selector && usage.uses_label_selector {
        return;
    }
    let mut field_name: Option<&str> = None;
    match &e.expr {
        Expr::Select(s) => field_name = Some(s.field.as_str()),
        Expr::Call(c) if c.func_name == OPT_SELECT && c.args.len() == 2 => {
            if let Expr::Literal(LiteralValue::String(f)) = &c.args[1].expr {
                field_name = Some(f.as_ref());
            }
        }
        _ => {}
    }
    match field_name {
        Some(FIELD_SELECTOR) => usage.uses_field_selector = true,
        Some(LABEL_SELECTOR) => usage.uses_label_selector = true,
        _ => {}
    }
    match &e.expr {
        Expr::Unspecified | Expr::Literal(_) | Expr::Ident(_) => {}
        Expr::Select(s) => detect_selector_usage(&s.operand, usage),
        Expr::Call(c) => {
            if let Some(t) = &c.target {
                detect_selector_usage(t, usage);
            }
            c.args.iter().for_each(|a| detect_selector_usage(a, usage));
        }
        Expr::List(l) => l
            .elements
            .iter()
            .for_each(|a| detect_selector_usage(a, usage)),
        Expr::Map(m) => m.entries.iter().for_each(|en| match &en.expr {
            EntryExpr::StructField(f) => detect_selector_usage(&f.value, usage),
            EntryExpr::MapEntry(me) => {
                detect_selector_usage(&me.key, usage);
                detect_selector_usage(&me.value, usage);
            }
        }),
        Expr::Struct(s) => s.entries.iter().for_each(|en| match &en.expr {
            EntryExpr::StructField(f) => detect_selector_usage(&f.value, usage),
            EntryExpr::MapEntry(me) => {
                detect_selector_usage(&me.key, usage);
                detect_selector_usage(&me.value, usage);
            }
        }),
        Expr::Comprehension(c) => {
            for part in [
                &c.iter_range,
                &c.accu_init,
                &c.loop_cond,
                &c.loop_step,
                &c.result,
            ] {
                detect_selector_usage(part, usage);
            }
        }
    }
}

// --- The typed environment for the cel-go checker port -----------------------

fn decl_field(name: &str, ty: DeclType) -> (String, DeclField) {
    (
        name.to_string(),
        DeclField {
            name: name.to_string(),
            ty,
            required: false,
        },
    )
}

fn decl_object(name: &str, fields: Vec<(String, DeclField)>) -> DeclType {
    DeclType::object(name, fields.into_iter().collect::<BTreeMap<_, _>>())
}

fn decl_string() -> DeclType {
    DeclType::simple(DType::Str)
}

fn decl_string_list() -> DeclType {
    DeclType::list(decl_string(), -1)
}

/// `buildSelectorRequirementType` (compile.go:253-259).
fn build_selector_requirement_type() -> DeclType {
    decl_object(
        "kubernetes.SelectorRequirement",
        vec![
            decl_field("key", decl_string()),
            decl_field("operator", decl_string()),
            decl_field("values", decl_string_list()),
        ],
    )
}

/// `buildFieldSelectorType` (compile.go:239-244).
fn build_field_selector_type() -> DeclType {
    decl_object(
        "kubernetes.FieldSelectorAttributes",
        vec![
            decl_field("rawSelector", decl_string()),
            decl_field(
                "requirements",
                DeclType::list(build_selector_requirement_type(), -1),
            ),
        ],
    )
}

/// `buildLabelSelectorType` (compile.go:246-251).
fn build_label_selector_type() -> DeclType {
    decl_object(
        "kubernetes.LabelSelectorAttributes",
        vec![
            decl_field("rawSelector", decl_string()),
            decl_field(
                "requirements",
                DeclType::list(build_selector_requirement_type(), -1),
            ),
        ],
    )
}

/// `buildResourceAttributesType` (compile.go:222-237): the selector fields
/// exist only with the `AuthorizeWithSelectors` gate.
pub fn build_resource_attributes_type(authorize_with_selectors: bool) -> DeclType {
    let mut fields = vec![
        decl_field("namespace", decl_string()),
        decl_field("verb", decl_string()),
        decl_field("group", decl_string()),
        decl_field("version", decl_string()),
        decl_field("resource", decl_string()),
        decl_field("subresource", decl_string()),
        decl_field("name", decl_string()),
    ];
    if authorize_with_selectors {
        fields.push(decl_field("fieldSelector", build_field_selector_type()));
        fields.push(decl_field("labelSelector", build_label_selector_type()));
    }
    decl_object("kubernetes.ResourceAttributes", fields)
}

/// `buildNonResourceAttributesType` (compile.go:263-268).
pub fn build_non_resource_attributes_type() -> DeclType {
    decl_object(
        "kubernetes.NonResourceAttributes",
        vec![
            decl_field("path", decl_string()),
            decl_field("verb", decl_string()),
        ],
    )
}

/// `buildRequestType` (compile.go:207-218): `kubernetes.SubjectAccessReviewSpec`,
/// the type of the `request` variable.
pub fn build_request_type(authorize_with_selectors: bool) -> DeclType {
    decl_object(
        "kubernetes.SubjectAccessReviewSpec",
        vec![
            decl_field(
                "resourceAttributes",
                build_resource_attributes_type(authorize_with_selectors),
            ),
            decl_field(
                "nonResourceAttributes",
                build_non_resource_attributes_type(),
            ),
            decl_field("user", decl_string()),
            decl_field("groups", decl_string_list()),
            decl_field("extra", DeclType::map(decl_string_list(), -1)),
            decl_field("uid", decl_string()),
        ],
    )
}

/// `mustBuildEnv` (compile.go:173-205) and the check half of
/// `CompileCELExpression`: the `StoredExpressions` environment of `set`
/// (compile.go:91) with the single variable `request`, then the checker.
/// `None` when the expression does not parse.
pub fn check_authorization_expression(
    set: &EnvSet,
    authorize_with_selectors: bool,
    expression: &str,
) -> Option<PolicyCheck> {
    check_parsed(set, authorize_with_selectors, expression).map(|(_, check)| check)
}

/// [`check_authorization_expression`] with the tree it checked.
fn check_parsed(
    set: &EnvSet,
    authorize_with_selectors: bool,
    expression: &str,
) -> Option<(IdedExpr, PolicyCheck)> {
    let env_type = EnvType::StoredExpressions;
    let (env_set, ct) = checker_env_set(set, env_type);
    let source = expression.to_string();
    // The antlr4rust parser panics on some invalid expressions.
    let (parsed, source_info) = std::panic::catch_unwind(|| {
        kubernetes_rs_cel_checker::parser::parse_for_check(env_set.parser(ct), &source)
    })
    .ok()?
    .ok()?;
    let request = build_request_type(authorize_with_selectors);
    // Stored expressions keep the keyword escaping of the old environments.
    let provider = DeclTypeProvider::new(
        std::slice::from_ref(&request),
        Arc::new(checker::MapProvider::new()),
        true,
    );
    let mut env = env_set.env(ct, checker::Container::default(), Arc::new(provider));
    env.add_ident(checker::VariableDecl::new(REQUEST, request.dtype()))
        .ok();
    let locator = checker::SourceLocator::new(&source_info, expression);
    let (ast, errs) = checker::check(&parsed, &mut env, &locator);
    let errors: Vec<String> = errs.errors().iter().map(|e| e.message.clone()).collect();
    let output = errors
        .is_empty()
        .then(|| ast.output_type().cloned())
        .flatten();
    let check = PolicyCheck {
        display: errs.to_display_string(Some(expression)),
        errors,
        output,
    };
    Some((parsed, check))
}
