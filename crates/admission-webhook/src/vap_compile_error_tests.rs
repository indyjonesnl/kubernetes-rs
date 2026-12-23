//! The decision message of a ValidatingAdmissionPolicy expression that does
//! not compile.
//!
//! `activation.Evaluate` (apiserver/pkg/admission/plugin/cel/activation.go:
//! 126-132) answers `compilation error: <CompilationResult.Error>`, whose
//! detail is `compilation failed: <issues>` (compile.go:186), and
//! `validating.ErrorType` (validating/errors.go:31) reads that prefix.

use crate::cel_evaluators::{
    audit_annotations_budgeted, validate_budgeted, AuditAnnotationOutcome, MatchConditionEvaluator,
    MatchOutcome, ValidationItem, ValidationOutcome,
};
use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
use kubernetes_rs_common::resources::MatchCondition;

const BROKEN: &str = "1 +";
const PREFIX: &str = "compilation error: compilation failed: ";

fn error_of(expression: &str) -> String {
    let items = [ValidationItem {
        expression,
        message_expression: None,
        message: Some("static"),
    }];
    let c = CELContext::new();
    let out = validate_budgeted(&items, &mut CELEvaluator::new(), &c, &c, &[]).unwrap();
    match out.as_slice() {
        [ValidationOutcome::Error { message }] => message.clone(),
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn validation_reports_a_compilation_error() {
    let message = error_of(BROKEN);
    assert!(message.starts_with(PREFIX), "{message}");
}

#[test]
fn validation_runtime_error_is_not_a_compilation_error() {
    let message = error_of("1 / 0 == 1");
    assert!(
        message.starts_with("expression '1 / 0 == 1' resulted in error: "),
        "{message}"
    );
}

#[test]
fn audit_annotation_error_is_the_evaluation_error() {
    // validator.go: `auditAnnotationResult.Error = evalResult.Error.Error()`.
    let out = audit_annotations_budgeted(
        &[("k", BROKEN)],
        &mut CELEvaluator::new(),
        &CELContext::new(),
        &[],
    )
    .unwrap();
    match out.as_slice() {
        [AuditAnnotationOutcome::Error { message }] => {
            assert!(message.starts_with(PREFIX), "{message}")
        }
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn match_condition_reports_a_compilation_error() {
    let conditions = [MatchCondition {
        name: "c".into(),
        expression: BROKEN.into(),
    }];
    let outcome =
        MatchConditionEvaluator::new().evaluate_with_context(&conditions, &CELContext::new());
    match outcome {
        MatchOutcome::Error(message) => assert!(message.starts_with(PREFIX), "{message}"),
        other => panic!("expected an error, got {other:?}"),
    }
}
