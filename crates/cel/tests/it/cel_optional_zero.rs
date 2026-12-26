//! `optional.ofNonZeroValue` on the values whose zero differs from cel 0.15's:
//! a timestamp's is year 1, not the Unix epoch
//! (cel-go `common/types/timestamp.go` `IsZeroValue`).

use cel::Value;
use kubernetes_rs_cel::cel_cost::{eval_with_cost, CostOptions};
use kubernetes_rs_cel::cel_struct::{compile, execute, new_context_for};

/// The result of `source`, the same uncosted and costed, and its cost.
#[track_caller]
fn eval(source: &str) -> (Value, u64) {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    let value = execute(&expr, &ctx).unwrap();
    let (costed, cost) = eval_with_cost(expr.expression(), &ctx, CostOptions::default());
    assert_eq!(costed.unwrap(), value, "costed {source}");
    (value, cost)
}

#[test]
fn of_non_zero_value_of_a_timestamp_is_empty_in_year_one_only() {
    let has = |t: &str| eval(&format!("optional.ofNonZeroValue({t}).hasValue()")).0;
    assert_eq!(has("timestamp(0)"), Value::Bool(true));
    assert_eq!(has("timestamp('1970-01-01T00:00:00Z')"), Value::Bool(true));
    assert_eq!(has("timestamp('0001-01-01T00:00:00Z')"), Value::Bool(false));
    assert_eq!(
        has("timestamp('0001-01-01T00:00:00.000000001Z')"),
        Value::Bool(true)
    );
}

#[test]
fn of_non_zero_value_of_other_values_and_its_cost_are_unchanged() {
    assert_eq!(
        eval("optional.ofNonZeroValue(0).hasValue()").0,
        Value::Bool(false)
    );
    assert_eq!(
        eval("optional.ofNonZeroValue('').orValue('d')").0,
        Value::String("d".to_string().into())
    );
    assert_eq!(
        eval("optional.ofNonZeroValue({'a': 1}).a.value()").0,
        Value::Int(1)
    );
    assert_eq!(
        eval("optional.ofNonZeroValue(1)").1,
        eval("optional.of(1)").1
    );
}
