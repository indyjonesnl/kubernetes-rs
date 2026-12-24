//! Two-variable comprehensions at evaluation. The expressions are cel-go's own
//! (`ext/comprehensions_test.go` `TestTwoVarComprehensions`).

use kubernetes_rs_cel::cel::compile_failure;
use kubernetes_rs_cel::cel_authz::compile_authorization_expression;
use kubernetes_rs_cel::cel_cost::{eval_with_cost, CostOptions};
use kubernetes_rs_cel::cel_dra::{compile_selector, SelectorCompilation};
use kubernetes_rs_cel::cel_struct::{compile, execute, new_context_for};
use serde_json::json;

fn eval(expr: &str) -> Result<cel::Value, String> {
    let program = compile(expr)?;
    let mut ctx = new_context_for(&program);
    ctx.add_variable("object", json!({"xs": [1, 2], "m": {"a": "b"}}))
        .unwrap();
    execute(&program, &ctx)
}

#[test]
fn cel_go_expressions_are_true() {
    for expr in [
        "[1, 2, 3, 4].all(i, v, i < 5 && v > 0)",
        "[1, 2, 3, 4].all(i, v, i < v)",
        "[1, 2, 3, 4].all(i, v, i > v) == false",
        "[1, 2, 3].exists(i, v, i == 2 && v == 3)",
        "[1, 2, 3].existsOne(i, v, i == 0)",
        "{'a': 'b', 'c': 'd'}.exists_one(k, v, k == 'c' && v == 'd')",
        "!{0: 0}.all(i, v, i < 5 && v > 0)",
        // An error is absorbed by a later `false`, as with one variable.
        "![0, 1].all(i, v, 1 / v > 0 && i == 0)",
        "[1, 2, 3].transformList(i, v, (i * v) + v) == [1, 4, 9]",
        "[1, 2, 3].transformList(i, v, i % 2 == 0, (i * v) + v) == [1, 9]",
        "['Hello', 'world'].transformMap(i, v, [v.lowerAscii()]) == {0: ['hello'], 1: ['world']}",
        "[1, 2, 3].transformMap(i, v, i % 2 == 0, v + 1) == {0: 2, 2: 4}",
        "{'Hello': 'world'}.transformList(k, v, k.lowerAscii() + '=' + v) == ['hello=world']",
        "{'hello': 'world'}.transformMap(k, v, v + '!') == {'hello': 'world!'}",
        "{'hello': 'world'}.transformMapEntry(k, v, {v: k}) == {'world': 'hello'}",
        "{'hello': 'world'}.transformMapEntry(k, v, {}) == {}",
        "object.xs.all(i, v, object.xs[i] == v)",
        "object.m.all(k, v, object.m[k] == v)",
        "object.all(k, v, k in object && object[k] == v)",
        // Nested: the inner variables shadow and see the outer ones.
        "[1, 2].all(i, v, [v].all(j, w, w == v && j <= i))",
        "[1, 2].all(i, v, [3].all(v, v > i))",
    ] {
        assert_eq!(eval(expr), Ok(cel::Value::Bool(true)), "{expr}");
    }
}

/// `types.InsertMapKeyValue`: keys compare as CEL values, so `1` and `1u`
/// collide, also between the entries of two inserted maps.
#[test]
fn a_duplicate_key_is_an_error() {
    for (expr, key) in [
        ("[1, 2].transformMapEntry(i, v, {'k': v})", "k"),
        (
            "[1, 2].transformMapEntry(i, v, {v == 1 ? dyn(1) : dyn(1u): v})",
            "1",
        ),
        (
            "[1, 2].transformMapEntry(i, v, {v == 1 ? dyn(1u) : dyn(1): v})",
            "1",
        ),
        (
            "[1, 2].transformMapEntry(i, v, {'a' + string(i): v, 'b': v})",
            "b",
        ),
    ] {
        let err = eval(expr).unwrap_err();
        let want = format!("insert failed: key {key} already exists");
        assert!(err.contains(&want), "{expr}: {err}");
    }
}

/// cel-go evaluates both variables as identifiers over the same fold, so the
/// cost is that of the one-variable expression.
#[test]
fn cost_is_that_of_the_one_variable_form() {
    let cost = |expr: &str| {
        let program = compile(expr).unwrap();
        let ctx = new_context_for(&program);
        let (result, cost) = eval_with_cost(program.expression(), &ctx, CostOptions::default());
        result.unwrap();
        cost
    };
    for (two, one) in [
        ("[1, 2, 3].all(i, v, v > 0)", "[1, 2, 3].all(v, v > 0)"),
        (
            "[1, 2, 3].exists(i, v, i > 5)",
            "[1, 2, 3].exists(v, v > 5)",
        ),
    ] {
        assert_eq!(cost(two), cost(one), "{two}");
    }
}

/// The environments that only check an expression (authorization webhook
/// `matchConditions`, DRA selectors, policy expressions) have
/// `ext.TwoVarComprehensions` too (`apiserver/pkg/cel/environment/base.go`).
#[test]
fn compile_checks_expand_the_two_variable_macros() {
    assert!(compile_authorization_expression(
        "request.groups.exists(i, g, i > 0 && g == 'a') || \
         request.extra.transformList(k, v, k).size() > 0",
    )
    .is_ok());
    match compile_selector("[1].transformList(i, v, 'a' + 1).size() > 0") {
        SelectorCompilation::Invalid(detail) => assert!(detail.contains("_+_"), "{detail}"),
        SelectorCompilation::Ok { .. } => panic!("the type error in the macro body is lost"),
    }
    assert_eq!(
        compile_failure("{'a': 1}.transformMap(k, v, v).size() == 1"),
        None
    );
    // The body is evaluated by the probe, not reported as undeclared.
    assert!(compile_failure("[1].all(i, v, 'a' + 1 == 2)").is_some());
}

/// The mutable accumulator of `transformMap` costs what the `{}` literal does
/// (nothing: it is constant), then each `mapInsert` and the read of the result.
#[test]
fn cost_of_a_map_transform() {
    let program = compile("[1, 2, 3].transformMap(i, v, v)").unwrap();
    let ctx = new_context_for(&program);
    let (result, cost) = eval_with_cost(program.expression(), &ctx, CostOptions::default());
    result.unwrap();
    // 3 * (accu + i + v + call) + accu
    assert_eq!(cost, 13);
}
