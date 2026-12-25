//! Arithmetic and comparison past `i128`, where upstream's `resource.Quantity`
//! is an `inf.Dec` (`apimachinery/pkg/api/resource/quantity.go`).

use cel::Value;
use kubernetes_rs_cel::cel_struct::{compile, execute_raw, new_context_for};

fn t(source: &str) {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    assert_eq!(execute_raw(&expr, &ctx), Ok(Value::Bool(true)), "{source}");
}

#[test]
fn add_and_sub_past_i128() {
    const MAX: &str = "170141183460469231731687303715884105727";
    t(&format!(
        r#"quantity("{MAX}").add(1).isGreaterThan(quantity("{MAX}"))"#
    ));
    t(&format!(
        r#"quantity("{MAX}").add(1).sub(1) == quantity("{MAX}")"#
    ));
    t(&format!(r#"!quantity("{MAX}").add(1).isInteger()"#));
    t(&format!(r#"sign(quantity("-{MAX}").sub(2)) == -1"#));
}

/// `ParseQuantity` takes a number of any width (`quantity.go:352-397`).
#[test]
fn parses_numbers_past_i128() {
    const WIDE: &str = "1000000000000000000000000000000000000000";
    t(&format!(r#"isQuantity("{WIDE}")"#));
    t(&format!(r#"quantity("{WIDE}") == quantity("1e39")"#));
    t(&format!(r#"quantity("-{WIDE}").isLessThan(quantity("0"))"#));
    t(&format!(r#"!quantity("{WIDE}").isInteger()"#));
    // `BinarySI` is capped at the `int64` maximum.
    t(&format!(
        r#"quantity("{WIDE}Ki") == quantity("9223372036854775807")"#
    ));
    // Past `Nano`, digits round away from zero.
    t(&format!(
        r#"quantity("0.{WIDE}1") == quantity("100000001n")"#
    ));
}

/// Non-zero values below `Nano` round away from zero (`quantity.go:371-377`).
#[test]
fn parses_below_nano_by_rounding_up() {
    t(r#"quantity("0.1n") == quantity("1n")"#);
    t(r#"quantity("-0.1n") == quantity("-1n")"#);
    t(r#"quantity("1e-10") == quantity("1n")"#);
    t(r#"quantity("1.0000000001") == quantity("1000000001n")"#);
}

/// `inf.Dec` aligns operands however far apart their scales are.
#[test]
fn add_and_sub_across_distant_scales() {
    t(r#"quantity("1e20000").add(1).isGreaterThan(quantity("1e20000"))"#);
    t(r#"quantity("1e20000").add(1).sub(quantity("1e20000")) == quantity("1")"#);
    // The sum left `int64Amount` for `inf.Dec`, which `AsInt64` refuses
    // whatever the value (`quantity.go:517-520`).
    t(r#"!quantity("1e20000").add(1).sub(quantity("1e20000")).isInteger()"#);
}

#[test]
fn compare_past_i128_is_exact() {
    const MAX: &str = "170141183460469231731687303715884105727";
    t(&format!(
        r#"quantity("{MAX}e2").isGreaterThan(quantity("{MAX}e1"))"#
    ));
    t(&format!(
        r#"quantity("-{MAX}e2").isLessThan(quantity("-{MAX}e1"))"#
    ));
    t(r#"quantity("1e1000000000").isGreaterThan(quantity("1"))"#);
}
