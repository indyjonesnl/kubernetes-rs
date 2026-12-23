//! `ext.Strings` / `ext.Lists` evaluate at runtime.
//!
//! Upstream: `apiserver/pkg/cel/environment/base.go:60-207` (`baseOpts`) and
//! cel-go `ext/strings_test.go`, `ext/lists_test.go`. The checker already
//! declares these libraries; the runtime context must evaluate them.

use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};

fn eval(expr: &str) -> bool {
    CELEvaluator::new()
        .evaluate(expr, &CELContext::new())
        .unwrap_or_else(|e| panic!("{expr}: {e}"))
}

#[test]
fn strings_extension_evaluates() {
    for expr in [
        "'TacoCat'.lowerAscii() == 'tacocat'",
        "'tacocat'.upperAscii() == 'TACOCAT'",
        "'hello'.charAt(1) == 'e'",
        "'hello mellow'.indexOf('ello') == 1",
        "'hello mellow'.lastIndexOf('ello') == 7",
        "'hello world'.replace('o', '0') == 'hell0 w0rld'",
        "'a,b,c'.split(',') == ['a', 'b', 'c']",
        "'tacocat'.substring(4) == 'cat'",
        "'  trim me '.trim() == 'trim me'",
        "['a', 'b'].join('-') == 'a-b'",
        "'%d items'.format([3]) == '3 items'",
        "strings.quote('a\"b') == '\"a\\\\\"b\"'",
    ] {
        assert!(eval(expr), "{expr}");
    }
}

#[test]
fn lists_extension_evaluates() {
    for expr in [
        "[1, 2, 3, 4].slice(1, 3) == [2, 3]",
        "[[1], [2, [3]]].flatten() == [1, 2, [3]]",
        "[1, 1, 2].distinct() == [1, 2]",
        "[1, 2, 3].reverse() == [3, 2, 1]",
        "[3, 1, 2].sort() == [1, 2, 3]",
        "lists.range(3) == [0, 1, 2]",
        "[{'n': 2}, {'n': 1}].sortBy(e, e.n) == [{'n': 1}, {'n': 2}]",
    ] {
        assert!(eval(expr), "{expr}");
    }
}

/// The compile paths outside the checker word a macro's variable errors as
/// cel-go does (`parser/macro.go`, `cel/library.go`).
#[test]
fn macro_variable_errors_are_cel_gos() {
    use kubernetes_rs_cel::cel::parse_failure;
    use kubernetes_rs_cel::cel_struct::compile;
    for (expr, want) in [
        ("[1].map(1, x)", "argument is not an identifier"),
        ("[1].filter(1, true)", "argument is not an identifier"),
        ("[1].all(1, true)", "argument must be a simple name"),
        (
            "optional.of(1).optMap(1, 2)",
            "optMap() variable name must be a simple identifier",
        ),
        (
            "[1].all(__result__, true)",
            "iteration variable overwrites accumulator variable",
        ),
    ] {
        let err = compile(expr).err().expect(expr);
        assert!(err.contains(want), "{expr}: {err}");
        let err = parse_failure(expr).expect(expr);
        assert!(err.contains(want), "{expr}: {err}");
    }
}

/// `sortBy` and the two-variable macros are expanded, and so report their
/// errors, only from 1.34 and 1.32 (`environment/base.go`).
#[test]
fn gated_macro_errors_follow_the_compatibility_version() {
    use kubernetes_rs_cel::cel_versions::{compile_failure, EnvSet, EnvType};
    use kubernetes_rs_common::feature_gates::Version;
    for (expr, minor, want) in [
        ("[1].sortBy(1, x)", 34, "argument is not an identifier"),
        ("[1].all(1, x, true)", 32, "argument must be a simple name"),
    ] {
        let failure = |minor: u32, env| {
            let set = EnvSet::must_base_env_set(Version::major_minor(1, minor));
            compile_failure(expr, &set, env).unwrap_or_default()
        };
        let new = EnvType::NewExpressions;
        assert!(failure(minor, new).contains(want), "{expr}");
        assert!(!failure(minor - 1, new).contains(want), "{expr}");
        let stored = failure(minor - 1, EnvType::StoredExpressions);
        assert!(stored.contains(want), "{expr}");
    }
}

/// A two-argument `existsOne` is no macro in cel-go (`parser/macro.go` has
/// `exists_one` only), so no compile path may expand it.
#[test]
fn one_variable_exists_one_camel_case_is_not_expanded() {
    use kubernetes_rs_cel::cel::parse_failure;
    use kubernetes_rs_cel::cel_struct::compile;
    use kubernetes_rs_cel::cel_versions::{compile_failure, EnvSet, EnvType};
    use kubernetes_rs_common::feature_gates::Version;
    let expr = "[1].existsOne(x, true)";
    assert!(compile(expr).is_ok(), "a plain call parses");
    assert!(CELEvaluator::new()
        .evaluate(expr, &CELContext::new())
        .is_err());
    // `parse_failure` tolerates the undeclared `x`; the library check after it
    // reports the call.
    assert_eq!(parse_failure(expr), None);
    let set = EnvSet::must_base_env_set(Version::major_minor(1, 34));
    let failure = compile_failure(expr, &set, EnvType::NewExpressions).unwrap_or_default();
    assert!(
        failure.contains("undeclared reference to 'existsOne'"),
        "{failure}"
    );
    assert!(eval("[1].exists_one(x, true)"));
}
