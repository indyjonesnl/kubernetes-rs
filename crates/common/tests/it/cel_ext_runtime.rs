//! `ext.Strings` / `ext.Lists` evaluate at runtime.
//!
//! Upstream: `apiserver/pkg/cel/environment/base.go:60-207` (`baseOpts`) and
//! cel-go `ext/strings_test.go`, `ext/lists_test.go`. The checker already
//! declares these libraries; the runtime context must evaluate them.

use kubernetes_rs_common::cel::{CELContext, CELEvaluator};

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
