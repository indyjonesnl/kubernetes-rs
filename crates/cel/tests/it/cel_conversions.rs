//! `double()`, `duration()` and `timestamp()` of a string
//! (cel-go `common/types/string.go` `ConvertToType`).

use cel::Value;
use kubernetes_rs_cel::cel_cost::{eval_with_cost, CostOptions};
use kubernetes_rs_cel::cel_struct::{compile, execute, new_context_for};

/// The uncosted result of `source`, which the costed one agrees with.
#[track_caller]
fn eval(source: &str) -> Option<Value> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    let value = execute(&expr, &ctx).ok();
    let (costed, _) = eval_with_cost(expr.expression(), &ctx, CostOptions::default());
    assert_eq!(costed.ok(), value, "costed {source}");
    value
}

#[track_caller]
fn assert_true(source: &str) {
    assert_eq!(eval(source), Some(Value::Bool(true)), "{source}");
}

#[track_caller]
fn assert_error(source: &str) {
    assert_eq!(eval(source), None, "{source}");
}

#[test]
fn double_of_a_string_is_parse_float() {
    assert_true("double('1.5') == 1.5");
    assert_true("double('-Inf') < 0.0");
    assert_true("double('infinity') > 0.0");
    assert_true("double(dyn(2)) == 2.0");
    assert_error("double('1e400')");
    assert_error("double('-1e400')");
    assert_error("double('+nan')");
    assert_error("double(' 1')");
}

#[test]
fn duration_of_a_string_is_parse_duration() {
    assert_true("duration('1us') == duration('1000ns')");
    assert_true("duration('1µs') == duration('1000ns')");
    assert_true("duration('1\u{3bc}s') == duration('1000ns')");
    assert_true("duration(dyn('-1h30m')) == duration('-5400s')");
    assert_error("duration('1d')");
    assert_error("duration('1')");
}

#[test]
fn timestamp_of_a_string_is_go_rfc3339() {
    assert_true("timestamp('1970-01-01T00:00:01Z') == timestamp(1)");
    assert_true("timestamp('1970-01-01T01:00:00,5+01:00').getMilliseconds() == 500");
    assert_error("timestamp('2020-01-01t00:00:00Z')");
    assert_error("timestamp('2020-01-01T00:00:00z')");
    assert_error("timestamp('2020-01-01 00:00:00Z')");
    assert_error("timestamp('2020-12-31T23:59:60Z')");
    assert_error("timestamp(dyn('2020-01-01 00:00:00Z'))");
    assert_error("timestamp('0000-01-01T00:00:00Z')");
    // Go truncates to nanoseconds and takes a one-digit hour
    assert_true(
        "timestamp('1970-01-01T00:00:00.1234567899999Z') \
         == timestamp(0) + duration('123456789ns')",
    );
    assert_true("timestamp('1970-01-01T1:00:00Z') == timestamp(3600)");
    assert_true("timestamp('1970-01-01T23:59:00+23:59') == timestamp(0)");
    // no timestamp of this crate holds such a zone
    assert_error("timestamp('1970-01-02T00:00:00+24:00')");
}

#[test]
fn the_guard_costs_nothing() {
    let cost = |source: &str, x: &str| {
        let expr = compile(source).unwrap();
        let mut ctx = new_context_for(&expr);
        ctx.add_variable_from_value("x", Value::String(x.to_string().into()));
        eval_with_cost(expr.expression(), &ctx, CostOptions::default()).1
    };
    // the variable and the conversion
    assert_eq!(cost("duration(x)", "1s"), 2);
    // a conversion of a constant is folded
    assert_eq!(cost("duration('1s')", ""), 0);
}

/// `strconv.ParseFloat(s, 64)` of Go, as bits; `None` for an error.
const PARSE_FLOAT: &[(&str, Option<u64>)] = &[
    ("0x1p2", Some(0x4010000000000000)),
    ("0X1P-2", Some(0x3fd0000000000000)),
    ("0x1.8p1", Some(0x4008000000000000)),
    ("-0x.8p0", Some(0xbfe0000000000000)),
    ("0x1", None),
    ("0x", None),
    ("0xp1", None),
    ("0x1p", None),
    ("0x_1p0", Some(0x3ff0000000000000)),
    ("0x1_0p0", Some(0x4030000000000000)),
    ("0x1__0p0", None),
    ("1_000", Some(0x408f400000000000)),
    ("_1", None),
    ("1_", None),
    ("0x1_p0", None),
    ("0x1p1023", Some(0x7fe0000000000000)),
    ("0x1p1024", None),
    ("-0x1p1024", None),
    ("0x1p-1074", Some(0x0000000000000001)),
    ("0x1p-1075", Some(0x0000000000000000)),
    ("0x1p-1076", Some(0x0000000000000000)),
    ("0x1.fffffffffffff8p1023", None),
    ("0x1.fffffffffffff7ffp1023", Some(0x7fefffffffffffff)),
    ("0x1.00000000000008p0", Some(0x3ff0000000000000)),
    ("0x1.00000000000018p0", Some(0x3ff0000000000002)),
    ("0x1.000000000000080000000001p0", Some(0x3ff0000000000001)),
    ("0x0p999999", Some(0x0000000000000000)),
    ("0x1p999999999999", None),
    ("0x10000000000000000000p0", Some(0x44b0000000000000)),
    ("0x0000000000000000000001.0p4", Some(0x4030000000000000)),
    ("0x1p+4", Some(0x4030000000000000)),
    ("0x1p4_0", Some(0x4270000000000000)),
    ("0x1.p4", Some(0x4030000000000000)),
    ("0x.p4", None),
    ("0x1.2.3p4", None),
    ("0x1e5p0", Some(0x407e500000000000)),
    ("0x1p4x", None),
    ("0xAp0", Some(0x4024000000000000)),
    ("1p4", None),
    ("NAN", Some(0x7ff8000000000001)),
    ("nAn", Some(0x7ff8000000000001)),
    ("+nan", None),
    ("-nan", None),
    ("INF", Some(0x7ff0000000000000)),
    ("+iNfInItY", Some(0x7ff0000000000000)),
    ("-infinity", Some(0xfff0000000000000)),
    ("infin", None),
    ("1e400", None),
    ("1e-400", Some(0x0000000000000000)),
    ("1.", Some(0x3ff0000000000000)),
    (".5", Some(0x3fe0000000000000)),
    (".", None),
    ("e1", None),
    ("1e", None),
    ("+1.5", Some(0x3ff8000000000000)),
    ("1.5 ", None),
    ("100_0.5", Some(0x408f440000000000)),
    ("4.9e-324", Some(0x0000000000000001)),
    ("1e+_1", None),
    ("1e1_0", Some(0x4202a05f20000000)),
];

#[test]
fn double_of_a_string_matches_go() {
    let expr = compile("double(x)").unwrap();
    for (s, want) in PARSE_FLOAT {
        let mut ctx = new_context_for(&expr);
        ctx.add_variable_from_value("x", Value::String(s.to_string().into()));
        let got = match execute(&expr, &ctx) {
            Ok(Value::Float(f)) => Some(f),
            Ok(other) => panic!("{s}: {other:?}"),
            Err(_) => None,
        };
        match (got, want.map(f64::from_bits)) {
            (Some(got), Some(want)) if want.is_nan() => assert!(got.is_nan(), "{s}: {got}"),
            (got, want) => assert_eq!(got.map(f64::to_bits), want.map(f64::to_bits), "{s}"),
        }
    }
}
