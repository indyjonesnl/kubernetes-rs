//! The Kubernetes `regex` CEL library (`find`, `findAll`).
//!
//! Cases from `staging/src/k8s.io/apiserver/pkg/cel/library/regex.go` doc
//! comments and `library/regex_test.go`.

use kubernetes_rs_common::cel::{CELContext, CELEvaluator};

fn eval(expr: &str) -> Result<bool, String> {
    CELEvaluator::new()
        .evaluate(expr, &CELContext::new())
        .map_err(|e| e.to_string())
}

#[test]
fn find_returns_first_match_or_empty() {
    assert_eq!(eval("'abc 123'.find('[0-9]+') == '123'"), Ok(true));
    assert_eq!(eval("'abc 123'.find('xyz') == ''"), Ok(true));
    assert_eq!(eval("'123 abc 456'.find('[0-9]+') == '123'"), Ok(true));
}

#[test]
fn find_all_matches_with_optional_limit() {
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+') == ['123', '456']"),
        Ok(true)
    );
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+', 1) == ['123']"),
        Ok(true)
    );
    assert_eq!(eval("'123 abc 456'.findAll('[0-9]+', 0) == []"), Ok(true));
    assert_eq!(
        eval("'123 abc 456'.findAll('[0-9]+', -1) == ['123', '456']"),
        Ok(true)
    );
    assert_eq!(eval("'123 abc 456'.findAll('xyz') == []"), Ok(true));
}

#[test]
fn invalid_regex_is_an_error() {
    let err = eval("'a'.find('(')").unwrap_err();
    assert!(err.contains("Illegal regex"), "{err}");
}

// Expected values below were produced by Go 1.24.2 `regexp`
// (`FindAllString` / `FindString`), the engine behind upstream's library.

fn all(s: &str, re: &str, n: i64) -> Vec<String> {
    use cel::Value;
    let mut ctx = CELContext::new();
    ctx.add_variable("s".into(), Value::String(s.to_string().into()));
    ctx.add_variable("re".into(), Value::String(re.to_string().into()));
    let out = CELEvaluator::new()
        .evaluate_to_value(&format!("s.findAll(re, {n})"), &ctx)
        .unwrap();
    let Value::List(items) = out else {
        panic!("not a list: {out:?}")
    };
    items
        .iter()
        .map(|i| match i {
            Value::String(x) => x.to_string(),
            o => panic!("{o:?}"),
        })
        .collect()
}

fn v(xs: &[&str]) -> Vec<String> {
    xs.iter().map(|s| s.to_string()).collect()
}

#[test]
fn perl_classes_are_ascii_only_as_in_go() {
    assert_eq!(all("héllo wörld", r"\w+", -1), v(&["h", "llo", "w", "rld"]));
    assert_eq!(all("١٢٣ 456", r"\d+", -1), v(&["456"]));
    assert_eq!(all("a\u{a0}b\u{2003}c d", r"\s", -1), v(&[" "]));
    assert!(all("\u{a0}a\u{2003}", r"\s+", -1).is_empty());
    assert_eq!(all("éa", r"\ba", -1), v(&["a"]));
    assert_eq!(all("aé", r"a\b", -1), v(&["a"]));
    assert!(all("éa", r"\Ba", -1).is_empty());
    assert_eq!(all("é1 ٣", r"\W", -1), v(&["é", " ", "٣"]));
    assert_eq!(all("é1 ٣", r"\D", -1), v(&["é", " ", "٣"]));
    assert_eq!(all("é a\u{a0}", r"\S+", -1), v(&["é", "a\u{a0}"]));
}

#[test]
fn perl_classes_inside_brackets_are_ascii_only() {
    assert_eq!(all("é1_ ", r"[\w]+", -1), v(&["1_"]));
    assert_eq!(all("é١1", r"[\d]+", -1), v(&["1"]));
    assert!(all("a\u{a0}", r"[\s]+", -1).is_empty());
    assert_eq!(all("é1", r"[^\w]", -1), v(&["é"]));
    assert_eq!(all("é1", r"[\W]", -1), v(&["é"]));
}

#[test]
fn escaped_backslash_is_not_a_perl_class() {
    assert!(all("a\\b", r"\\w", -1).is_empty());
    assert_eq!(all("x\\d", r"\\d", -1), v(&["\\d"]));
}

#[test]
fn unicode_properties_and_folding_stay_unicode() {
    assert_eq!(all("αβγ abc", r"\p{Greek}+", -1), v(&["αβγ"]));
    assert_eq!(all("ǅ", "(?i)ǆ", -1), v(&["ǅ"]));
    assert_eq!(all("K s", r"(?i)\w+", -1), v(&["K", "s"]));
    assert_eq!(all("aé", "[[:alpha:]]+", -1), v(&["a"]));
}

#[test]
fn dot_and_anchors_follow_go() {
    assert_eq!(all("a\nb", ".", -1), v(&["a", "b"]));
    assert_eq!(all("a\nb\n", "(?m)^.$", -1), v(&["a", "b"]));
    assert_eq!(all("a\nb", "$", -1), v(&[""]));
}

#[test]
fn go_only_syntax_is_translated() {
    assert_eq!(all("a.b", r"\Qa.b\E", -1), v(&["a.b"]));
    assert_eq!(all("[a]", "[[]a", -1), v(&["[a"]));
    assert_eq!(all("a&b", "[a&&b]+", -1), v(&["a&b"]));
}

#[test]
fn zero_length_matches_follow_go_find_all_string() {
    assert_eq!(all("abc", "", -1), v(&["", "", "", ""]));
    assert_eq!(all("baaab", "a*", -1), v(&["", "aaa", ""]));
    assert_eq!(all("abc", "x*", -1), v(&["", "", "", ""]));
    assert_eq!(eval("'abc'.find('') == ''"), Ok(true));
}

#[test]
fn find_all_limits_follow_go() {
    assert!(all("aaa", "a", 0).is_empty());
    assert_eq!(all("aaa", "a", 2), v(&["a", "a"]));
    assert_eq!(all("aaa", "a", 9223372036854775807), v(&["a", "a", "a"]));
}

#[test]
fn illegal_regex_carries_the_go_syntax_error() {
    for (re, want) in [
        ("(", "error parsing regexp: missing closing ): `(`"),
        ("a**", "invalid nested repetition operator: `**`"),
        (r"\1", "invalid escape sequence: `\\1`"),
        ("(?=a)", "invalid or unsupported Perl syntax: `(?=`"),
        ("[z-a]", "invalid character class range: `z-a`"),
    ] {
        let err = eval(&format!("'a'.find('{}') == ''", re.replace('\\', "\\\\"))).unwrap_err();
        assert!(err.contains("Illegal regex"), "{err}");
        assert!(err.contains(want), "{re}: {err}");
        let err = eval(&format!(
            "'a'.findAll('{}') == []",
            re.replace('\\', "\\\\")
        ))
        .unwrap_err();
        assert!(err.contains(want), "findAll {re}: {err}");
    }
}
