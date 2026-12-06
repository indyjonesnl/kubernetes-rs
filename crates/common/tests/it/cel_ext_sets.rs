//! `ext.Sets` evaluates at runtime. Cases from cel-go `ext/sets_test.go`
//! (`TestSets`); enabled by `environment/base.go:78-82`.

use kubernetes_rs_common::cel::{CELContext, CELEvaluator};

fn eval(expr: &str) -> bool {
    CELEvaluator::new()
        .evaluate(expr, &CELContext::new())
        .unwrap_or_else(|e| panic!("{expr}: {e}"))
}

#[test]
fn sets_contains() {
    assert!(eval("sets.contains([], [])"));
    assert!(eval("sets.contains([1], [])"));
    assert!(eval("sets.contains([1, 2, 3, 4], [2, 3])"));
    assert!(eval("sets.contains([1, 2, 3], [3, 2, 1])"));
    assert!(eval("sets.contains([1, 1, 2], [2, 2])"));
    assert!(!eval("sets.contains([1], [2])"));
    assert!(!eval("sets.contains([1, 2], [2, 3])"));
    assert!(!eval("sets.contains([], [1])"));
    // cross-type numeric equality
    assert!(eval("sets.contains([1, 2, 3], [1.0, 2u])"));
    assert!(eval("sets.contains([[1], [2, 3]], [[2, 3]])"));
}

#[test]
fn sets_equivalent() {
    assert!(eval("sets.equivalent([], [])"));
    assert!(eval("sets.equivalent([1], [1])"));
    assert!(eval("sets.equivalent([1, 2, 3], [3u, 2.0, 1])"));
    assert!(eval("sets.equivalent([1, 1], [1])"));
    assert!(!eval("sets.equivalent([1], [1, 2])"));
    assert!(!eval("sets.equivalent([1, 2], [2, 2])"));
    assert!(!eval("sets.equivalent([], [1])"));
}

#[test]
fn sets_intersects() {
    assert!(eval("sets.intersects([1], [1])"));
    assert!(eval("sets.intersects([1, 2, 3], [3, 4])"));
    assert!(eval("sets.intersects([[1], [2, 3]], [[1, 2], [2, 3]])"));
    assert!(!eval("sets.intersects([], [])"));
    assert!(!eval("sets.intersects([1], [])"));
    assert!(!eval("sets.intersects([1], [2])"));
}

/// Duplicate-heavy and nested/mixed numeric cases (sets_test.go).
#[test]
fn sets_duplicates_and_nested_numerics() {
    assert!(eval("sets.contains([1], [1, 1])"));
    assert!(eval("sets.equivalent([1, 1, 2], [2, 1])"));
    assert!(eval("sets.intersects([1, 2], [2, 2])"));
    assert!(eval("sets.equivalent([[1, 2.0], [3u]], [[1.0, 2], [3]])"));
    assert!(!eval("sets.contains([[1, 2]], [[2, 1]])"));
}
