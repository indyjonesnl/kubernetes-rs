//! The Kubernetes `regex` CEL library (`find`, `findAll`).
//!
//! Cases from `staging/src/k8s.io/apiserver/pkg/cel/library/regex.go` doc
//! comments and `library/regex_test.go`.

use kubernetes_rs_common::cel::{CELContext, CELEvaluator};

fn eval(expr: &str) -> Result<bool, String> {
    CELEvaluator::new()
        .evaluate(expr, &CELContext::new())
        .map_err(|e| e.to_string())
}

#[test]
fn find_returns_first_match_or_empty() {
    assert_eq!(eval("'abc 123'.find('[0-9]+') == '123'"), Ok(true));
    assert_eq!(eval("'abc 123'.find('xyz') == ''"), Ok(true));
    assert_eq!(eval("'123 abc 456'.find('[0-9]+') == '123'"), Ok(true));
}

#[test]
fn find_all_matches_with_optional_limit() {
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+') == ['123', '456']"),
        Ok(true)
    );
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+', 1) == ['123']"),
        Ok(true)
    );
    assert_eq!(eval("'123 abc 456'.findAll('[0-9]+', 0) == []"), Ok(true));
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+', -1) == ['123', '456']"),
        Ok(true)
    );
    assert_eq!(eval("'123 abc 456'.findAll('xyz') == []"), Ok(true));
}

#[test]
fn invalid_regex_is_an_error() {
    let err = eval("'a'.find('(')").unwrap_err();
    assert!(err.contains("Illegal regex"), "{err}");
}
