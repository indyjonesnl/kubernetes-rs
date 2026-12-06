//! `kubernetes.Semver` (cel_semver.rs), evaluated through the public CEL entry
//! points. Ported from `TestSemver` in upstream `library/semver_test.go`, plus
//! the `blang/semver` `Parse`/`Compare` edge cases the library inherits.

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
    t(r#"semver("1.2.3") == semver("1.2.3")"#);
    let err = eval(r#"semver("v1.0")"#).unwrap_err();
    assert!(err.contains("No Major.Minor.Patch elements found"), "{err}");
}

#[test]
fn is_semver() {
    t(r#"isSemver("1.2.3-beta.1+build.1")"#);
    f(r#"isSemver("")"#);
    f(r#"isSemver("v1.0.0")"#);
    f(r#"isSemver(" 1.0.0")"#);
    f(r#"isSemver("1. 0.0")"#);
    f(r#"isSemver("1.0.0 ")"#);
    f(r#"isSemver("01.01.01")"#);
    f(r#"isSemver("1")"#);
    f(r#"isSemver("1.1")"#);
}

#[test]
fn is_semver_normalize() {
    f(r#"isSemver("", true)"#);
    f(r#"isSemver(" 1.0.0", true)"#);
    f(r#"isSemver("1. 0.0", true)"#);
    f(r#"isSemver("1.0.0 ", true)"#);
    t(r#"isSemver("v1.0.0", true)"#);
    t(r#"isSemver("01.01.01", true)"#);
    t(r#"isSemver("1", true)"#);
    t(r#"isSemver("1.1", true)"#);
}

#[test]
fn equality() {
    t(r#"semver("v01.01", true) == semver("1.1.0")"#);
    t(r#"semver("1.2.3") == semver("1.2.3")"#);
    f(r#"semver("1.2.3") == semver("1.0.0")"#);
    // `Version.EQ` ignores build metadata.
    t(r#"semver("1.2.3+a") == semver("1.2.3+b")"#);
}

#[test]
fn comparison() {
    t(r#"semver("1.0.0").isLessThan(semver("1.2.3"))"#);
    f(r#"semver("1.0.0").isLessThan(semver("1.0.0"))"#);
    t(r#"semver("1.2.3").isGreaterThan(semver("1.0.0"))"#);
    f(r#"semver("1.0.0").isGreaterThan(semver("1.0.0"))"#);
    int(r#"semver("1.2.3").compareTo(semver("1.2.3"))"#, 0);
    int(r#"semver("1.0.0").compareTo(semver("1.2.3"))"#, -1);
    int(r#"semver("1.2.3").compareTo(semver("1.0.0"))"#, 1);
}

#[test]
fn prerelease_precedence() {
    // semver.org section 11.
    let chain = [
        "1.0.0-alpha",
        "1.0.0-alpha.1",
        "1.0.0-alpha.beta",
        "1.0.0-beta",
        "1.0.0-beta.2",
        "1.0.0-beta.11",
        "1.0.0-rc.1",
        "1.0.0",
    ];
    for w in chain.windows(2) {
        t(&format!(
            r#"semver("{}").isLessThan(semver("{}"))"#,
            w[0], w[1]
        ));
    }
}

#[test]
fn parts() {
    int(r#"semver("1.2.3").major()"#, 1);
    int(r#"semver("1.2.3").minor()"#, 2);
    int(r#"semver("1.2.3").patch()"#, 3);
}

#[test]
fn parse_errors() {
    for bad in [
        "1.2.3-",
        "1.2.3-01",
        "1.2.3+",
        "1.2.3+a_b",
        "1.2.x",
        "a.2.3",
        "1..3",
        "99999999999999999999.0.0",
    ] {
        f(&format!(r#"isSemver("{bad}")"#));
    }
}

#[test]
fn normalize_rejects_short_version_with_metadata() {
    let err = eval(r#"semver("1.2-beta", true)"#).unwrap_err();
    assert!(
        err.contains("short version cannot contain PreRelease/Build meta data"),
        "{err}"
    );
}

#[test]
fn quantity_comparisons_still_dispatch() {
    t(r#"quantity("50M").isLessThan(quantity("50Mi"))"#);
    int(r#"quantity("50Mi").compareTo(quantity("50M"))"#, 1);
}

#[test]
fn mixed_receivers_are_an_error() {
    assert!(eval(r#"semver("1.0.0").isLessThan(quantity("1"))"#).is_err());
    assert!(eval(r#"quantity("1").compareTo(semver("1.0.0"))"#).is_err());
}
