//! `kubernetes.quantity` (cel_k8s_libs.rs), evaluated through the public CEL
//! entry points. Ported from `TestQuantity` in upstream
//! `library/quantity_test.go`.

use cel::Value;
use kubernetes_rs_common::cel_struct::{compile, execute_raw, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    execute_raw(&expr, &ctx)
}

fn t(source: &str) {
    assert_eq!(eval(source).unwrap(), Value::Bool(true), "{source}");
}

fn f(source: &str) {
    assert_eq!(eval(source).unwrap(), Value::Bool(false), "{source}");
}

fn int(source: &str, want: i64) {
    assert_eq!(eval(source).unwrap(), Value::Int(want), "{source}");
}

#[test]
fn parse() {
    t(r#"quantity("12Mi") == quantity("12582912")"#);
    assert!(eval(r#"quantity("10Mo")"#).is_err());
    assert!(eval(r#"quantity("10Mm")"#).is_err());
}

#[test]
fn is_quantity() {
    t(r#"isQuantity("20")"#);
    t(r#"isQuantity("20M")"#);
    t(r#"isQuantity("20Mi")"#);
    f(r#"isQuantity("20Mo")"#);
    f(r#"isQuantity("10Mm")"#);
}

#[test]
fn equality() {
    t(r#"quantity("200M") == quantity("200M")"#);
    t(r#"quantity("200M") == quantity("0.2G") && quantity("0.2G") == quantity("200M")"#);
    t(
        r#"quantity("2M") == quantity("0.002G") && quantity("2000k") == quantity("2M") && quantity("0.002G") == quantity("2000k")"#,
    );
    f(r#"quantity("200M") == quantity("0.3G")"#);
}

#[test]
fn comparison() {
    t(r#"quantity("50M").isLessThan(quantity("50Mi"))"#);
    t(r#"quantity("50M").isLessThan(quantity("100M"))"#);
    f(r#"quantity("100M").isLessThan(quantity("50M"))"#);
    t(r#"quantity("50Mi").isGreaterThan(quantity("50M"))"#);
    t(r#"quantity("150Mi").isGreaterThan(quantity("100Mi"))"#);
    f(r#"quantity("50M").isGreaterThan(quantity("100M"))"#);
    int(r#"quantity("200M").compareTo(quantity("0.2G"))"#, 0);
    int(r#"quantity("50M").compareTo(quantity("50Mi"))"#, -1);
    int(r#"quantity("50Mi").compareTo(quantity("50M"))"#, 1);
}

#[test]
fn arithmetic() {
    t(r#"quantity("50k").add(quantity("20")) == quantity("50.02k")"#);
    f(r#"quantity("50k").add(20).isLessThan(quantity("50020"))"#);
    t(r#"quantity("50k").sub(quantity("20")) == quantity("49.98k")"#);
    t(r#"quantity("50k").sub(20) == quantity("49980")"#);
    int(
        r#"quantity("50k").add(20).sub(quantity("100k")).asInteger()"#,
        -49980,
    );
    int(
        r#"quantity("50k").add(20).sub(quantity("100k")).sub(-50000).asInteger()"#,
        20,
    );
}

#[test]
fn conversions() {
    int(r#"quantity("50k").asInteger()"#, 50000);
    let err = eval(r#"quantity("9999999999999999999999999999999999999G").asInteger()"#);
    assert!(err.unwrap_err().contains("cannot convert value to integer"));
    f(r#"quantity("9999999999999999999999999999999999999G").isInteger()"#);
    t(r#"quantity("50").isInteger()"#);
    f(r#"quantity("1500m").isInteger()"#);
    assert_eq!(
        eval(r#"quantity("50.703k").asApproximateFloat()"#).unwrap(),
        Value::Float(50703.0)
    );
    int(r#"sign(quantity("-3"))"#, -1);
    int(r#"sign(quantity("0"))"#, 0);
    int(r#"sign(quantity("-1"))"#, -1);
    int(r#"sign(quantity("2Gi"))"#, 1);
}

#[test]
fn wrong_receiver_is_an_error() {
    assert!(eval(r#"quantity("1").add("x")"#).is_err());
}

/// `int64Amount.AsInt64` (amount.go:78-88) rejects a negative scale, so a
/// whole value parsed with milli scale is not an integer, while `50k` is.
#[test]
fn integer_conversion_follows_int64_amount_representation() {
    f(r#"quantity("2000m").isInteger()"#);
    let err = eval(r#"quantity("2000m").asInteger()"#);
    assert!(err.unwrap_err().contains("cannot convert value to integer"));
    t(r#"quantity("50k").isInteger()"#);
    t(r#"quantity("50000000G").isInteger()"#);
    int(r#"quantity("50k").sub(20000).asInteger()"#, 30000);
}

/// `quantityAddInt`/`quantitySubInt` convert the int operand with
/// `resource.NewQuantity(n, resource.DecimalExponent)`; the receiver's format
/// wins unless it is zero (`Quantity.Add`).
#[test]
fn int_operand_arithmetic() {
    t(r#"quantity("1").add(1) == quantity("2")"#);
    t(r#"quantity("1").sub(1) == quantity("0")"#);
    int(r#"quantity("1").add(1).asInteger()"#, 2);
    int(r#"sign(quantity("1").sub(1))"#, 0);
    t(r#"quantity("1Ki").add(1) == quantity("1025")"#);
}

#[test]
fn sign_is_global_only() {
    assert!(eval(r#"quantity("1").sign()"#).is_err());
}
