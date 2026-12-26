//! `string()` of a double, timestamp and duration, as cel-go converts them
//! (`common/types/{double,timestamp,duration}.go` `ConvertToType(StringType)`).

use cel::Value;
use kubernetes_rs_cel::cel_cost::{eval_with_cost, CostOptions};
use kubernetes_rs_cel::cel_struct::{compile, execute, new_context_for};

/// The uncosted and the costed result and cost of `source`.
#[track_caller]
fn assert_string(source: &str, want: &str) {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    let want = Value::String(want.to_string().into());
    assert_eq!(execute(&expr, &ctx).unwrap(), want, "{source}");
    let (costed, _) = eval_with_cost(expr.expression(), &ctx, CostOptions::default());
    assert_eq!(costed.unwrap(), want, "costed {source}");
}

#[test]
fn string_of_a_double_is_go_percent_g() {
    assert_string("string(10.5)", "10.5");
    assert_string("string(2.0)", "2");
    assert_string("string(100000.0)", "100000");
    assert_string("string(1000000.0)", "1e+06");
    assert_string("string(1e21)", "1e+21");
    assert_string("string(0.0001)", "0.0001");
    assert_string("string(0.00001)", "1e-05");
    assert_string("string(-0.0)", "-0");
    assert_string("string(double('Inf'))", "+Inf");
    assert_string("string(double('-Inf'))", "-Inf");
    assert_string("string(double('NaN'))", "NaN");
    assert_string("string(dyn(1e21))", "1e+21");
}

#[test]
fn string_of_a_timestamp_keeps_the_offset() {
    assert_string(
        "string(timestamp('2020-01-01T00:00:00+01:00'))",
        "2020-01-01T00:00:00+01:00",
    );
    assert_string(
        "string(timestamp('2020-01-01T00:00:00.120-07:30') + duration('1h'))",
        "2020-01-01T01:00:00.12-07:30",
    );
    assert_string(
        "string(timestamp('2020-01-01T00:00:00+00:00'))",
        "2020-01-01T00:00:00Z",
    );
    assert_string(
        "string(timestamp('2009-02-13T23:31:30Z'))",
        "2009-02-13T23:31:30Z",
    );
}

#[test]
fn string_of_a_duration_is_its_float_seconds() {
    assert_string("string(duration('1000000s'))", "1000000s");
    assert_string("string(duration('-1.5s'))", "-1.5s");
    assert_string("string(duration('0s'))", "0s");
    // `Seconds()` is a float64: the nanosecond does not survive
    assert_string("string(duration('100000000s1ns'))", "100000000s");
}

#[test]
fn string_of_other_values_is_unchanged_and_the_cost_is_that_of_string() {
    assert_string("string(1u)", "1");
    assert_string("string('a')", "a");
    assert_string(
        "string(b'abcdefghijklmnopqrstuvwxyz')",
        "abcdefghijklmnopqrstuvwxyz",
    );
    let cost = |source: &str, x: Value| {
        let expr = compile(source).unwrap();
        let mut ctx = new_context_for(&expr);
        ctx.add_variable_from_value("x", x);
        eval_with_cost(expr.expression(), &ctx, CostOptions::default()).1
    };
    // the guard is free: the variable and the `string` call cost 1 each,
    // bytes by their length
    assert_eq!(cost("string(x)", Value::Float(1.5)), 2);
    let bytes = Value::Bytes(b"abcdefghijklmnopqrstuvwxyz".to_vec().into());
    assert_eq!(cost("string(x)", bytes), 4);
    // a conversion of a constant is folded (`maybeOptimizeConstUnary`)
    assert_eq!(cost("string(1.5)", Value::Null), 0);
}
