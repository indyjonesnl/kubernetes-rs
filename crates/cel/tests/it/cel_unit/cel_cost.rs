//! Unit tests moved from `src/cel_cost.rs`.
#![allow(unused_imports, dead_code)]

mod __parent {
    pub use cel::common::ast::{
        operators, CallExpr, ComprehensionExpr, EntryExpr, Expr, IdedEntryExpr, IdedExpr, ListExpr,
        LiteralValue, MapEntryExpr, MapExpr, SelectExpr,
    };
    pub use cel::objects::Key;
    pub use cel::{Context, ExecutionError, Value};
    pub use std::fmt;
    pub use std::panic::{catch_unwind, AssertUnwindSafe};
}

mod tests {
    use super::__parent::*;
    use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
    use kubernetes_rs_cel::cel_cost::*;
    use serde_json::json;
    use std::sync::Arc;

    fn ctx() -> CELContext {
        let mut c = CELContext::new();
        c.add_json_variable(
            "object",
            &json!({"subsets": [], "name": "abc", "xs": [1, 2, 3]}),
        )
        .unwrap();
        c.add_json_variable("oldObject", &serde_json::Value::Null)
            .unwrap();
        c.add_json_variable("x", &json!(1)).unwrap();
        c.add_json_variable("y", &json!(2)).unwrap();
        let big: Vec<u32> = (0..250_000).collect();
        c.add_json_variable("big", &json!(big)).unwrap();
        c
    }

    fn cost(expr: &str) -> u64 {
        CELEvaluator::new()
            .evaluate_with_cost(expr, &ctx(), CostOptions::default())
            .1
    }

    // condition_test.go `TestRuntimeCELCostBudget`: `has(object.subsets)` is 1
    // under `PresenceTestHasCost(false)`, `oldObject != null` is 2 and
    // `object.subsets.size() > 2` is 4; the two sum to the "exactly covers" 6.
    #[test]
    fn ident_select_and_call_costs() {
        assert_eq!(cost("true"), 0);
        assert_eq!(cost("has(object.subsets)"), 1);
        assert_eq!(cost("oldObject != null"), 2);
        assert_eq!(cost("object.subsets.size() > 2"), 4);
    }

    // `&&` has no direct cost: runtimecost.go `*evalAnd` drops the terms.
    #[test]
    fn short_circuit_costs_only_evaluated_terms() {
        assert_eq!(cost("has(object.subsets) && object.subsets.size() < 2"), 5);
        assert_eq!(cost("false && object.subsets.size() < 2"), 0);
        assert_eq!(cost("true || object.subsets.size() < 2"), 0);
    }

    // decorators.go `maybeBuildListLiteral`: a constant list is free.
    #[test]
    fn constant_literals_are_folded() {
        assert_eq!(cost("[1, 2, 3].size()"), 1);
        assert_eq!(cost("size({'a': 1})"), 1);
        assert_eq!(cost("[x].size()"), 12);
    }

    // decorators.go `maybeOptimizeSetMembership`: `in` over a constant list of
    // primitives is not a costed call; `InList` otherwise costs the list size.
    #[test]
    fn in_list_cost() {
        assert_eq!(cost("1 in [1, 2, 3]"), 0);
        assert_eq!(cost("x in [1, 2, y]"), 15);
    }

    // runtimecost.go `costCall`: O(n) / O(nm) string functions.
    #[test]
    fn string_function_costs() {
        assert_eq!(cost("'abc'.startsWith('a')"), 1);
        assert_eq!(cost("'abcdefghijkl'.endsWith('l')"), 2);
        assert_eq!(cost("'abcde'.contains('bc')"), 1);
        assert_eq!(cost("'abc'.matches('a.c')"), 1);
        assert_eq!(cost("'abc' + 'de'"), 1);
        assert_eq!(cost("'abcdefghij' == 'abcdefghij'"), 1);
        assert_eq!(cost("'abcdefghijk' == 'abcdefghijk'"), 2);
    }

    // runtimecost.go `Observe` constructor case: list 10, map 30.
    #[test]
    fn constructor_costs() {
        assert_eq!(cost("[x, y].size()"), 10 + 2 + 1);
        assert_eq!(cost("size({'a': x})"), 30 + 1 + 1);
    }

    // Comprehensions have no direct cost; every evaluated node counts.
    #[test]
    fn comprehension_cost_grows_with_iterations() {
        let small = cost("object.xs.all(i, i > 0)");
        let large = cost("[x, x, x, x, x, x].all(i, i > 0)");
        assert!(small > 0 && large > small, "{small} {large}");
    }

    // Observe: `tracker.Limit != nil && tracker.cost > *tracker.Limit` cancels.
    #[test]
    fn limit_cancels_evaluation() {
        let (r, c) = CELEvaluator::new().evaluate_with_cost(
            "object.subsets.size() > 2",
            &ctx(),
            CostOptions {
                limit: Some(3),
                presence_test_has_cost: false,
            },
        );
        assert_eq!(
            r.unwrap_err().to_string(),
            "operation cancelled: actual cost limit exceeded"
        );
        assert_eq!(c, 4);
    }

    // `evalConditional` has no direct cost; an index is a qualifier (constant:
    // `cost++`, attribute key: the key's attribute observation). A branch
    // that is an attribute is resolved unobserved (planner.go:429-453), so its
    // identifier costs nothing: `x == 1 ? y : 5` is 2 in cel-go v0.26.0
    // (`CostTracking`, as are `o.a` 3 and `o.xs[0]` / `o.xs[x]` 4 as branches).
    // cel-go actual cost: `optMap` / `optFlatMap` (`cel/library.go`) put a
    // target that is not an identifier into `hasValue()` and a copy of it
    // into `value()`, so a present target is evaluated and charged twice.
    #[test]
    fn opt_map_charges_a_non_identifier_target_twice() {
        for (expr, want) in [
            ("optional.of(1).optMap(x, x + 1)", 7),
            ("optional.of(1).optFlatMap(x, optional.of(x))", 6),
            ("optional.of([1,2,3].map(y, y*2)).optMap(x, x.size())", 93),
            ("optional.of([1,2,3].map(y, y*2)).optMap(x, 1)", 46),
            ("optional.none().optMap(x, x)", 3),
            ("optional.of('abc' + 'def').optMap(x, x)", 8),
            ("optional.of(1).optMap(x, x+1).optMap(z, z+1)", 19),
            (
                "optional.of(optional.of(1).optMap(a, a)).optFlatMap(b, b)",
                17,
            ),
            ("optional.of(dyn({'a': 1}).a).optMap(x, x)", 10),
            (
                "optional.of([1,2,3].map(y, y*2)).optMap(x, x.size() + x.size())",
                96,
            ),
            ("optional.of([1,2]).optMap(x, false && x.size() > 0)", 3),
            ("optional.of(1).optMap(x, [1,2].map(y, x))", 32),
            ("optional.of(1).optFlatMap(x, optional.of(2))", 3),
            // The bound `value()` is only evaluated when it is read.
            ("[optional.of(1)].map(o, o.optMap(x, 1))", 27),
            ("[optional.of(1)].map(o, o.optMap(x, false ? x : 1))", 27),
            ("[optional.of(1)].map(o, o.optMap(x, x + x))", 32),
            ("[optional.of(1)].map(o, o.optMap(x, true ? x : 1))", 29),
        ] {
            assert_eq!(cost(expr), want, "{expr}");
        }
    }

    // An unread binding is never evaluated upstream, so it cannot exceed the
    // limit either.
    #[test]
    fn unread_binding_does_not_count_towards_the_limit() {
        let run = |limit| {
            let options = CostOptions {
                limit: Some(limit),
                ..CostOptions::default()
            };
            CELEvaluator::new()
                .evaluate_with_cost(
                    "optional.of([1,2,3].map(y, y*2)).optMap(x, 1)",
                    &ctx(),
                    options,
                )
                .0
        };
        assert!(run(46).is_ok());
        assert!(matches!(run(45), Err(CostEvalError::LimitExceeded)));
    }

    #[test]
    fn conditional_and_index_costs() {
        assert_eq!(cost("x == 1 ? y : 5"), 2);
        assert_eq!(cost("x == 1 ? object.name : 5"), 3);
        assert_eq!(cost("x == 1 ? object.xs[0] : 5"), 4);
        assert_eq!(cost("x == 1 ? object.xs[x] : 5"), 4);
        assert_eq!(cost("object.xs[0]"), 3);
        assert_eq!(cost("object.xs[x]"), 3);
    }

    // An erroring operand is observed, the call over it is still charged.
    #[test]
    fn error_paths_are_charged() {
        let (r, c) = CELEvaluator::new().evaluate_with_cost(
            "object.missing.size()",
            &ctx(),
            CostOptions::default(),
        );
        assert!(r.is_err());
        assert_eq!(c, 3);
    }

    // `Object{}` is a struct for cel-go: `StructCreateBaseCost`, and the
    // rewrite's guard call is not a CEL call.
    #[test]
    fn struct_initializer_costs_struct_create() {
        assert_eq!(cost("size(Object{a: x})"), 40 + 1 + 1);
    }

    #[test]
    fn presence_test_has_cost_option() {
        let (_, c) = CELEvaluator::new().evaluate_with_cost(
            "has(object.subsets)",
            &ctx(),
            CostOptions {
                limit: None,
                presence_test_has_cost: true,
            },
        );
        assert_eq!(c, 2);
    }

    // `CallCost`: name-keyed Kubernetes library costs (cost.go:99-233).
    #[test]
    fn library_call_costs() {
        let s = |v: &str| Value::String(Arc::new(v.to_string()));
        assert_eq!(call_cost("check", &[], None), 350_000);
        assert_eq!(call_cost("allowed", &[], None), 1);
        assert_eq!(call_cost("url", &[s("https:://kubernetes.io/")], None), 3);
        assert_eq!(call_cost("getHostname", &[], None), 1);
        assert_eq!(call_cost("split", &[s("abc 123 def 123"), s(" ")], None), 3);
        assert_eq!(
            call_cost(
                "join",
                &[Value::Null, s(" ")],
                Some(&s("aa bb cc d e f g h i j"))
            ),
            5
        );
        // find: ceil((1+15)*0.1) * ceil(3*0.25) = 2 * 1
        assert_eq!(
            call_cost("find", &[s("abc 123 def 123"), s("123")], None),
            2
        );
        let list = Value::List(Arc::new(vec![
            Value::Int(1),
            Value::Int(2),
            Value::Int(3),
            Value::Int(4),
        ]));
        assert_eq!(call_cost("isSorted", &[list], None), 4);
    }

    /// cel-go `ext/sets.go` `trackSetsCost`: `1 + m*n*factor`, factor 2 for
    /// `sets.equivalent` and 1 for the other two.
    #[test]
    fn sets_call_cost_is_quadratic_in_list_sizes() {
        let l = |n: i64| Value::List(Arc::new((0..n).map(Value::Int).collect()));
        assert_eq!(call_cost("sets.contains", &[l(3), l(4)], None), 13);
        assert_eq!(call_cost("sets.intersects", &[l(3), l(4)], None), 13);
        assert_eq!(call_cost("sets.equivalent", &[l(3), l(4)], None), 25);
        assert_eq!(call_cost("sets.contains", &[l(0), l(4)], None), 1);
    }

    /// cel-go `planner.resolveFunction`: the namespace of a qualified function
    /// is not an operand, so it is neither resolved nor charged.
    #[test]
    fn namespaced_functions_are_global_calls() {
        for (expr, want) in [
            // `trackSetsCost`: 1 + 2 * 1; constant lists cost nothing
            ("sets.contains([1, 2], [1])", 3),
            ("optional.of(1).hasValue()", 2),
            // ext.Strings: ceil(3 * 0.1)
            ("strings.quote('abc') != 'x'", 2),
            ("jsonpatch.escapeKey('a/b') != 'x'", 2),
            // `trackListOutputSize`: 3 + 1 + ListCreateBaseCost
            ("lists.range(3).size() == 3", 16),
            ("ip.isCanonical('127.0.0.1')", 2),
        ] {
            let (result, got) =
                CELEvaluator::new().evaluate_with_cost(expr, &ctx(), CostOptions::default());
            assert!(result.is_ok(), "{expr}: {}", result.unwrap_err());
            assert_eq!(got, want, "{expr}");
        }
    }

    /// cel-go `ext/lists.go` `ProgramOptions`: each list call costs its
    /// tracker's `size * factor + 1 + ListCreateBaseCost`.
    #[test]
    fn list_calls_are_charged_by_their_trackers() {
        let l = |n: i64| Value::List(Arc::new((0..n).map(Value::Int).collect()));
        let s = Value::List(Arc::new(vec![Value::String(Arc::new("a".into())); 10]));
        // the output size
        assert_eq!(call_cost("slice", &[l(9), l(1), l(1)], Some(&l(4))), 15);
        assert_eq!(call_cost("reverse", &[l(9)], Some(&l(9))), 20);
        // the input size times the depth
        assert_eq!(call_cost("flatten", &[l(5)], Some(&l(50))), 16);
        assert_eq!(
            call_cost("flatten", &[l(5), Value::Int(3)], Some(&l(50))),
            26
        );
        // quadratic, 2 per comparison and 2.1 for strings
        assert_eq!(call_cost("distinct", &[l(10)], Some(&l(10))), 211);
        assert_eq!(call_cost("sort", std::slice::from_ref(&s), Some(&s)), 221);
        assert_eq!(call_cost("sort", &[l(0)], Some(&l(0))), 11);
        assert_eq!(
            call_cost("@sortByAssociatedKeys", &[l(10), s.clone()], Some(&l(10))),
            221
        );
    }

    /// The same, through an evaluation. A constant list costs nothing here.
    #[test]
    fn list_calls_are_charged_in_an_evaluation() {
        let cost = |expr: &str| {
            let (result, cost) =
                CELEvaluator::new().evaluate_with_cost(expr, &ctx(), CostOptions::default());
            assert!(result.is_ok(), "{expr}: {}", result.unwrap_err());
            cost
        };
        // Each against the same expression with the call's result spelled out.
        for (call, literal, extra) in [
            ("[2, 1].sort()", "[1, 2]", 19),
            ("[1, 2].reverse()", "[2, 1]", 13),
            ("[1, 2, 3].slice(0, 2)", "[1, 2]", 13),
            ("[[1], [2]].flatten()", "[1, 2]", 13),
            ("[1, 1].distinct()", "[1]", 19),
        ] {
            let call = format!("{call}.size() > 0");
            let literal = format!("{literal}.size() > 0");
            assert_eq!(cost(&call) - cost(&literal), extra, "{call}");
        }
        // The key list built by `sortBy`, then 2 * 2^2 + 11.
        assert!(cost("[2, 1].sortBy(x, x).size() > 0") > cost("[2, 1].map(x, x).size() > 0") + 18);
    }

    type Outcome = (Vec<Result<Value, String>>, i64);

    // activation.go: the `TestRuntimeCELCostBudget` flow (`condition.ForInput`).
    fn run(exprs: &[&str], budget: i64) -> Result<Outcome, BudgetError> {
        let mut remaining = budget;
        let mut ev = CELEvaluator::new();
        let c = ctx();
        let mut out = vec![];
        for e in exprs {
            let (r, rem) = evaluate_with_budget(
                e,
                || ev.evaluate_with_cost(e, &c, CostOptions::default()),
                None,
                remaining,
            )?;
            remaining = rem;
            out.push(r);
        }
        Ok((out, remaining))
    }

    #[test]
    fn budget_exceeded_at_first_expression() {
        let e = run(
            &[
                "has(object.subsets) && object.subsets.size() < 2",
                "has(object.subsets)",
            ],
            1,
        )
        .unwrap_err();
        assert!(e.out_of_budget);
        assert_eq!(e.detail, OUT_OF_BUDGET_DETAIL);
    }

    #[test]
    fn budget_exceeded_at_last_expression() {
        let e = run(
            &[
                "has(object.subsets) && object.subsets.size() < 2",
                "object.subsets.size() > 2",
            ],
            5,
        )
        .unwrap_err();
        assert!(e.out_of_budget);
    }

    #[test]
    fn budget_not_exceeded_reports_remaining() {
        let (_, rem) = run(&["oldObject != null", "object.subsets.size() > 2"], 10).unwrap();
        assert_eq!(rem, 4);
    }

    #[test]
    fn budget_exactly_covered() {
        let (_, rem) = run(&["oldObject != null", "object.subsets.size() > 2"], 6).unwrap();
        assert_eq!(rem, 0);
        let (_, rem) = run(
            &["oldObject != null", "object.subsets.size() > 2", "true"],
            6,
        )
        .unwrap();
        assert_eq!(rem, 0);
    }

    // "per call limit exceeds": the cancellation is an error on the expression
    // (activation.go:176-180), not a budget error.
    #[test]
    fn per_call_limit_is_an_expression_error() {
        let expr = "big.all(i, i >= 0)";
        let (r, rem) = run(&[expr], RUNTIME_CEL_COST_BUDGET).unwrap();
        assert_eq!(
            r[0].as_ref().unwrap_err(),
            &format!(
                "expression '{expr}' resulted in error: operation cancelled: actual cost limit exceeded"
            )
        );
        assert!(rem < RUNTIME_CEL_COST_BUDGET);
    }

    // activation.go:143-152: composition (variable) cost comes off first.
    #[test]
    fn composition_cost_is_charged_before_the_expression() {
        let c = ctx();
        let mut ev = CELEvaluator::new();
        let (r, rem) = evaluate_with_budget(
            "true",
            || ev.evaluate_with_cost("true", &c, CostOptions::default()),
            Some(7),
            10,
        )
        .unwrap();
        assert!(r.is_ok());
        assert_eq!(rem, 3);
        let e = evaluate_with_budget(
            "true",
            || ev.evaluate_with_cost("true", &c, CostOptions::default()),
            Some(11),
            10,
        )
        .unwrap_err();
        assert!(e.out_of_budget);
    }

    #[test]
    fn constants_match_config_go() {
        assert_eq!(PER_CALL_LIMIT, 1_000_000);
        assert_eq!(RUNTIME_CEL_COST_BUDGET, 10_000_000);
        assert_eq!(RUNTIME_CEL_COST_BUDGET_MATCH_CONDITIONS, 2_500_000);
        assert_eq!(CHECK_FREQUENCY, 100);
        assert_eq!(MAX_REQUEST_SIZE_BYTES, 3 * 1024 * 1024);
        assert_eq!(MAX_EVALUATED_MESSAGE_EXPRESSION_SIZE_BYTES, 5 * 1024);
    }

    /// Costs recorded from real cel-go v0.26.0 (`CostTracking`, `self` a dyn
    /// map `{l: ["a","a","b"]}`). A ternary branch that is an attribute is
    /// resolved by `conditionalAttribute` without its own observation
    /// (interpreter/planner.go:429-453), which the `exists_one` expansion
    /// (`y == x ? @result + 1 : @result`) exercises.
    #[test]
    fn ternary_attribute_branch_is_not_observed() {
        let mut c = CELContext::new();
        c.add_json_variable("self", &json!({"l": ["a", "a", "b"]}))
            .unwrap();
        for (expr, want) in [
            ("self.l.all(x, true)", 12),
            ("self.l.all(x, false)", 8),
            ("self.l.all(x, x == 'a')", 18),
            ("self.l.exists_one(y, true)", 10),
            ("self.l.exists_one(y, y == 'a')", 14),
            ("self.l.exists_one(y, y == 'b')", 12),
            ("self.l.all(x, self.l.exists_one(y, y == x))", 25),
            ("self.l.exists_one(y, y == 'a') == false", 15),
        ] {
            let (_, got) = CELEvaluator::new().evaluate_with_cost(expr, &c, CostOptions::default());
            assert_eq!(got, want, "{expr}");
        }
    }

    /// Actual costs recorded from cel-go v0.26.0 in the release-1.35
    /// `StoredExpressions` environment (`cel.EvalOptions(cel.OptTrackCost)`).
    /// `.?f` and `[?k]` are qualifiers of the operand's attribute
    /// (interpreter/planner.go:257-258 `planCallIndex`), observed only when the
    /// member is present (interpreter/interpretable.go `QualifyIfPresent`); an
    /// absent optional ends the attribute before later qualifiers and their
    /// keys (interpreter/attributes.go `applyQualifiers`).
    #[test]
    fn optional_qualifier_costs() {
        let mut c = CELContext::new();
        c.add_json_variable("m", &json!({"a": 1, "n": {"b": 2}, "l": [1, 2]}))
            .unwrap();
        c.add_json_variable("k", &json!("zz")).unwrap();
        c.add_json_variable("o", &json!({})).unwrap();
        let mut wrong = vec![];
        for (expr, want) in [
            (r#"dyn({"a":1}).?a"#, 2),
            (r#"dyn({"a":1}).?b"#, 1),
            (r#"dyn({"a":1}).?a.hasValue()"#, 3),
            (r#"dyn({"a":1}).a"#, 2),
            (r#"m.a"#, 2),
            (r#"m.?a"#, 2),
            (r#"m.?z"#, 1),
            (r#"m.?z.hasValue()"#, 2),
            (r#"m.?n.b"#, 3),
            (r#"m.?n.?b"#, 3),
            (r#"m.?n.z"#, 2),
            (r#"m.?z.b"#, 1),
            (r#"m.?z.b.c"#, 1),
            (r#"m.?n.b.hasValue()"#, 4),
            (r#"m.n.?b"#, 3),
            (r#"m.n.?z"#, 2),
            (r#"m.z.?b"#, 2),
            (r#"m[?"a"]"#, 2),
            (r#"m[?"z"]"#, 1),
            (r#"m[?"n"].b"#, 3),
            (r#"m[?"z"].b"#, 1),
            (r#"m[?"n"]["b"]"#, 3),
            (r#"m[?"z"]["b"]"#, 1),
            (r#"m.?n["b"]"#, 3),
            (r#"m.?z["b"]"#, 1),
            (r#"m.l[?0]"#, 3),
            (r#"m.l[?5]"#, 2),
            (r#"m[?k]"#, 1),
            (r#"m[?m.n.b]"#, 3),
            (r#"m[?"z" + ""]"#, 2),
            (r#"m[?"" + "a"]"#, 3),
            (r#"m.?a.orValue(2)"#, 2),
            (r#"m.?z.orValue(2)"#, 1),
            (r#"m.?z.or(m.?a)"#, 3),
            (r#"has(m.?n.b)"#, 2),
            (r#"has(m.?z.b)"#, 0),
            (r#"has(m.?n.z)"#, 1),
            (r#"has(m.n.b)"#, 2),
            (r#"has(o.a)"#, 1),
            (r#"optional.of(m).a"#, 4),
            (r#"optional.of(m).z"#, 3),
            (r#"optional.of(m).n.b"#, 5),
            (r#"optional.none().a"#, 2),
            (r#"optional.none().?a"#, 2),
            (r#"optional.none()[?0]"#, 2),
            (r#"m.?z.optMap(x, x)"#, 3),
            (r#"m.?a.optMap(x, x)"#, 8),
            (r#"(true ? m.?a : m.?z)"#, 1),
            (r#"(false ? m.?a : m.?z)"#, 0),
            (r#"[?m.?a, ?m.?z]"#, 13),
            (r#"{?"q": m.?z}"#, 31),
            (r#"dyn(1).?a"#, 1),
            (r#"m.?a.b"#, 2),
            (r#"m.?a.orValue(m.n.b)"#, 2),
            (r#"m.?z.orValue(m.n.b)"#, 4),
            (r#"m.?a.or(m.n.?b)"#, 2),
            (r#"m.?z.or(m.n.?b)"#, 4),
            (r#"m.?a.value()"#, 3),
            (r#"m.?z.value()"#, 2),
            (r#"m[?m.a == 1 ? "a" : "z"]"#, 5),
            (r#"m[?dyn(k)]"#, 3),
            (r#"m.l[?m.a]"#, 4),
            (r#"m.l[?m.n.b + 5]"#, 6),
            (r#"m.?z[m.a]"#, 1),
            (r#"m.?z[?k]"#, 1),
            (r#"m.?n[?k]"#, 2),
            (r#"m.?n[m.?a.value()]"#, 5),
            (r#"dyn(m).?n.b"#, 5),
            (r#"dyn(m).?z.b"#, 3),
            (r#"m.?l[0]"#, 3),
            (r#"m.?l[?9]"#, 2),
            (r#"(true ? m : m).?a"#, 1),
            (r#"(true ? m.?n : m.?z).b"#, 2),
            (r#"[1].all(x, m.?a.hasValue())"#, 7),
            (r#"[1].all(x, m.?z.hasValue())"#, 6),
            (r#"has(dyn(m).?z.b)"#, 2),
            (r#"has(dyn(m).?n.b)"#, 4),
            (r#"optional.of(m).?z"#, 3),
            (r#"optional.of(m).?a"#, 4),
            (r#"optional.of(m)["a"]"#, 4),
            (r#"optional.of(m)["z"]"#, 3),
            (r#"{"p": m}.p.?z"#, 33),
            (r#"{"p": m}["p"].?a"#, 34),
            (r#"m.?a == m.?z"#, 4),
            (r#"m.?a.optFlatMap(x, m.?z)"#, 4),
            (r#"m[?"n"].optMap(v, v.b)"#, 9),
            (r#"m.?z[m.n.b + 5]"#, 1),
            (r#"m.?z[dyn(k)]"#, 1),
            (r#"m.?z[1/0]"#, 1),
            (r#"optional.none()[m.a]"#, 2),
            (r#"m.z[m.a]"#, 2),
            (r#"(true ? m : m).a"#, 1),
            (r#"(true ? m : m)["a"]"#, 1),
            (r#"(true ? m.n : m).b"#, 2),
            (r#"(true ? dyn(m) : m).a"#, 3),
            (r#"(true ? dyn(m) : m).?a"#, 3),
            (r#"(true ? {"a":1} : m).a"#, 1),
            (r#"has((true ? m : m).a)"#, 0),
            (r#"[1].all(x, true ? m.?a.hasValue() : false)"#, 7),
            (r#"m.?z.orValue(m.z)"#, 3),
            (r#"m.?z[0].b"#, 1),
            (r#"m.?z.or(m.?n).b"#, 5),
            (r#"m.?z.orValue(m.n).b"#, 5),
            (r#"m.?a.orValue(m.?z.value())"#, 2),
            (r#"m.?z.or(m.?z).orValue(m.a)"#, 4),
            (r#"(true ? (true ? m : m) : m).a"#, 1),
            (r#"(true ? m : m)[(true ? "a" : "l")]"#, 1),
            (r#"m[true ? "a" : "l"]"#, 2),
            (r#"m.n[?(true ? "b" : "l")]"#, 3),
            (r#"(m.a == 1 ? m.?n : m.?z).?b"#, 5),
            (r#"{"a": m}.?a.n.?b"#, 35),
        ] {
            let (_, got) = CELEvaluator::new().evaluate_with_cost(expr, &c, CostOptions::default());
            if got != want {
                wrong.push(format!("{expr}: got {got}, cel-go {want}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Values and costs recorded from cel-go v0.26.0, `StoredExpressions`
    /// (`OptOptimize`, `OptTrackCost`). `refQualify` with `presenceTest`
    /// (interpreter/attributes.go): an optional qualification or `has()` of
    /// a value that is no map, list or object finds nothing; a list still
    /// rejects a key that is no index (common/types/util.go `IndexOrError`).
    #[test]
    fn presence_qualification_of_non_containers() {
        let mut c = CELContext::new();
        c.add_json_variable("m", &json!({"a": 1, "l": [1]}))
            .unwrap();
        c.add_json_variable("l", &json!([1])).unwrap();
        c.add_json_variable("n", &serde_json::Value::Null).unwrap();
        let mut wrong = vec![];
        let table = [
            (r#"dyn(1).?a"#, r#"none"#, 1),
            (r#"m.?a.b"#, r#"none"#, 2),
            (r#"m.?a["b"]"#, r#"none"#, 2),
            (r#"m.?a[0]"#, r#"none"#, 2),
            (r#"m.?a.b.c"#, r#"none"#, 2),
            (r#"n.?a"#, r#"none"#, 1),
            (r#"dyn("s").?a"#, r#"none"#, 1),
            (r#"dyn(true).?a"#, r#"none"#, 1),
            (r#"dyn(1u).?a"#, r#"none"#, 1),
            (r#"dyn(1.5).?a"#, r#"none"#, 1),
            (r#"dyn(b"x").?a"#, r#"none"#, 1),
            (r#"dyn(optional.of(1)).?a"#, r#"none"#, 3),
            (r#"dyn(1)[?0]"#, r#"none"#, 1),
            (r#"dyn(1)[?"a"]"#, r#"none"#, 1),
            (r#"n[?0]"#, r#"none"#, 1),
            (r#"dyn("s")[?0]"#, r#"none"#, 1),
            (r#"l.?a"#, r#"unsupported index type 'string' in list"#, 1),
            (
                r#"l[?"a"]"#,
                r#"unsupported index type 'string' in list"#,
                1,
            ),
            (r#"l[?5]"#, r#"none"#, 1),
            (r#"l[?0]"#, r#"some(1)"#, 2),
            (r#"l[?1.5]"#, r#"unsupported index value 1.5 in list"#, 1),
            (r#"l[?1.0]"#, r#"none"#, 1),
            (r#"l[?0u]"#, r#"some(1)"#, 2),
            (r#"m[?0]"#, r#"none"#, 1),
            (r#"optional.of(m).a"#, r#"some(1)"#, 4),
            (r#"optional.of(m).z"#, r#"none"#, 3),
            (r#"optional.of(l)[5]"#, r#"none"#, 3),
            (
                r#"optional.of(l).a"#,
                r#"unsupported index type 'string' in list"#,
                3,
            ),
            (
                r#"optional.of(l)["a"]"#,
                r#"unsupported index type 'string' in list"#,
                3,
            ),
            (r#"m.?l.a"#, r#"unsupported index type 'string' in list"#, 2),
            (r#"m.?l[5]"#, r#"none"#, 2),
            (
                r#"m.?l["a"]"#,
                r#"unsupported index type 'string' in list"#,
                2,
            ),
            (r#"has(dyn(1).a)"#, r#"false"#, 1),
            (r#"has(n.a)"#, r#"false"#, 1),
            (
                r#"has(l.a)"#,
                r#"unsupported index type 'string' in list"#,
                1,
            ),
            (r#"has(m.a.b)"#, r#"false"#, 2),
            (r#"has(m.?a.b)"#, r#"false"#, 1),
            (r#"has(m.?z.b)"#, r#"false"#, 0),
            (
                r#"has(optional.of(l).a)"#,
                r#"unsupported index type 'string' in list"#,
                2,
            ),
            (r#"m.?a.b.orValue(7)"#, r#"7"#, 2),
            (r#"has(dyn(m.?a).b)"#, r#"false"#, 3),
            (r#"dyn(optional.of(1)).a"#, r#"none"#, 3),
            (r#"dyn(optional.of(m)).a"#, r#"some(1)"#, 5),
            (r#"m.?a.hasValue()"#, r#"true"#, 3),
            (r#"m[?"a"].b"#, r#"none"#, 2),
            (r#"m[?"a"][?"b"]"#, r#"none"#, 2),
            (r#"dyn(1).?a.b"#, r#"none"#, 1),
            (r#"dyn(m.a).?b"#, r#"none"#, 4),
            (r#"(true ? m.a : m).?b"#, r#"none"#, 1),
        ];
        for (expr, want, want_cost) in table {
            let (result, cost) =
                CELEvaluator::new().evaluate_with_cost(expr, &c, CostOptions::default());
            let got = match result {
                Ok(v) => show(&v),
                Err(err) => err.to_string(),
            };
            let matches = if want.starts_with("unsupported") {
                got.contains(want)
            } else {
                got == want
            };
            if !matches || cost != want_cost {
                wrong.push(format!(
                    "{expr}: got {got} ({cost}), cel-go {want} ({want_cost})"
                ));
            }
        }
        for (expr, want, _) in table {
            // the `cel` crate's own `[?k]` swallows a list's key error
            if want.starts_with("unsupported") && expr.contains('[') {
                continue;
            }
            let got = match CELEvaluator::new().evaluate_to_value(expr, &c) {
                Ok(v) => show(&v),
                Err(err) => err.to_string(),
            };
            let matches = if want.starts_with("unsupported") {
                got.contains(want)
            } else {
                got == want
            };
            if !matches {
                wrong.push(format!("{expr} (uncosted): got {got}, cel-go {want}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    fn show(v: &cel::Value) -> String {
        if let Ok(opt) = <&cel::objects::OptionalValue>::try_from(v) {
            return opt
                .value()
                .map_or("none".to_string(), |v| format!("some({})", show(v)));
        }
        match v {
            cel::Value::Int(i) => i.to_string(),
            cel::Value::Bool(b) => b.to_string(),
            other => format!("{other:?}"),
        }
    }
}
mod optional_lists {
    use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
    use kubernetes_rs_cel::cel_cost::CostOptions;
    use kubernetes_rs_cel::cel_versions::{
        compile_failure, default_compatibility_version, EnvSet, EnvType,
    };
    use serde_json::json;

    fn show(v: &cel::Value) -> String {
        if let Ok(opt) = <&cel::objects::OptionalValue>::try_from(v) {
            return opt
                .value()
                .map_or("none".to_string(), |v| format!("some({})", show(v)));
        }
        match v {
            cel::Value::Int(i) => i.to_string(),
            cel::Value::Bool(b) => b.to_string(),
            cel::Value::List(l) => {
                format!("[{}]", l.iter().map(show).collect::<Vec<_>>().join(","))
            }
            other => format!("{other:?}"),
        }
    }

    /// `first` / `last` / `optional.unwrap` / `unwrapOpt` (cel-go
    /// `cel/library.go` `optionalLib` version 2). Values and costs recorded
    /// from cel-go v0.26.0 (`OptOptimize`, `OptTrackCost`).
    #[test]
    fn optional_list_functions() {
        let mut c = CELContext::new();
        c.add_json_variable("m", &json!({"a": 1, "l": [1]}))
            .unwrap();
        c.add_json_variable("l", &json!([1])).unwrap();
        let mut wrong = vec![];
        let table = [
            ("[1,2,3].first()", "some(1)", 1),
            ("[1,2,3].last()", "some(3)", 1),
            ("[].first()", "none", 1),
            ("[].last()", "none", 1),
            ("[1,2,3].first().value()", "1", 2),
            ("[1,2,3].last().orValue(0)", "3", 1),
            ("[m.a].first()", "some(1)", 13),
            (
                "optional.unwrap([optional.of(1), optional.none(), optional.of(2)])",
                "[1,2]",
                14,
            ),
            ("[optional.of(1), optional.none()].unwrapOpt()", "[1]", 13),
            ("[].unwrapOpt()", "[]", 1),
            ("optional.unwrap([])", "[]", 1),
            ("l.first()", "some(1)", 2),
            ("m.l.last()", "some(1)", 3),
            ("[[1,2],[3]].first()", "some([1,2])", 1),
            ("[1,2,3].map(x, x).first()", "some(1)", 41),
            ("[1,2].map(x, optional.of(x)).unwrapOpt()", "[1,2]", 30),
            ("l.map(x, optional.none()).unwrapOpt()", "[]", 16),
            ("[1,2,3].first().hasValue()", "true", 2),
        ];
        for (expr, want, want_cost) in table {
            let (result, cost) =
                CELEvaluator::new().evaluate_with_cost(expr, &c, CostOptions::default());
            let got = result.map_or_else(|e| e.to_string(), |v| show(&v));
            if got != want || cost != want_cost {
                wrong.push(format!(
                    "{expr}: got {got} ({cost}), cel-go {want} ({want_cost})"
                ));
            }
            let got = CELEvaluator::new()
                .evaluate_to_value(expr, &c)
                .map_or_else(|e| e.to_string(), |v| show(&v));
            if got != want {
                wrong.push(format!("{expr} (uncosted): got {got}, cel-go {want}"));
            }
        }
        // and a policy using them is accepted
        let set = EnvSet::must_base_env_set(default_compatibility_version());
        for (expr, _, _) in table {
            if let Some(err) = compile_failure(expr, &set, EnvType::NewExpressions) {
                wrong.push(format!("{expr}: {err}"));
            }
        }
        for expr in ["dyn([1]).unwrapOpt()", "optional.unwrap(dyn([1]))"] {
            let (result, _) =
                CELEvaluator::new().evaluate_with_cost(expr, &c, CostOptions::default());
            if result.is_ok() {
                wrong.push(format!("{expr}: expected an error"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
mod string_format {
    use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
    use kubernetes_rs_cel::cel_cost::CostOptions;
    use kubernetes_rs_validation_base::field::go_quote;

    /// `expression<TAB>result` as cel-go v0.26.0 evaluates it with
    /// `ext.Strings(2)` (`ext/formatting.go`): a Go-quoted string, or `ERR`
    /// and the error.
    #[test]
    fn format_matches_cel_go_strings_version_2() {
        let c = CELContext::new();
        let mut wrong = vec![];
        for line in include_str!("string_format_cel_go.tsv").lines() {
            let (expr, want) = line.split_once('\t').expect("tab separated");
            let (result, _) =
                CELEvaluator::new().evaluate_with_cost_raw(expr, &c, CostOptions::default());
            let uncosted = CELEvaluator::new().evaluate_to_value(expr, &c);
            for (how, got) in [
                ("costed", result.map_err(|e| e.to_string())),
                ("uncosted", uncosted.map_err(|e| e.to_string())),
            ] {
                let got = match got {
                    Ok(cel::Value::String(s)) => go_quote(&s),
                    Ok(other) => format!("{other:?}"),
                    Err(e) => format!("ERR {e}"),
                };
                let matches = match want.strip_prefix("ERR ") {
                    Some(message) => got.starts_with("ERR ") && got.contains(message),
                    None => got == want,
                };
                // the costed evaluation holds its values as `cel::Value`, which
                // has no type value: a type in a list is a string there
                let lossy = how == "costed" && expr.contains("[type(\"");
                let lossy = lossy || (how == "costed" && expr.contains("type(1)]]"));
                if !matches && !lossy {
                    wrong.push(format!("{expr} ({how}): got {got}, cel-go {want}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}

/// The webhook and admission-policy paths, without the typed checker: literal
/// `format` arguments are still validated (cel-go `ext/formatting.go`).
#[test]
fn literal_failure_validates_format_calls() {
    use kubernetes_rs_cel::cel_regex::literal_failure;
    assert_eq!(
        literal_failure(r#""%d".format(["x"])"#).unwrap(),
        "compilation failed: ERROR: <input>:1:14: error during formatting: decimal clause can \
         only be used on integers, was given string\n | \"%d\".format([\"x\"])\n | .............^"
    );
    assert!(literal_failure(r#""%s".format(["a", "b"])"#)
        .unwrap()
        .contains("too many arguments supplied to string.format (expected 1, got 2)"));
    for ok in [r#""%d".format([object.x])"#, r#""%s %d".format(["a", 1])"#] {
        assert_eq!(literal_failure(ok), None, "{ok}");
    }
}
