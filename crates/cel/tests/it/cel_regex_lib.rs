//! The Kubernetes `regex` CEL library (`find`, `findAll`).
//!
//! Cases from `staging/src/k8s.io/apiserver/pkg/cel/library/regex.go` doc
//! comments and `library/regex_test.go`.

use kubernetes_rs_cel::cel::{CELContext, CELEvaluator};
use kubernetes_rs_cel::cel_checker_shadow::{compile_rule, RuleCompilation, SelfScope};
use kubernetes_rs_cel::cel_env::ExpectedOutput;
use kubernetes_rs_cel::cel_regex::{literal_failure, program_failure};
use kubernetes_rs_cel::cel_schema_types::schema_decl_type;
use kubernetes_rs_cel::cel_versions::{EnvSet, EnvType};
use kubernetes_rs_common::feature_gates::Version;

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

/// Go's tables are Unicode 15.0.0 (`unicode.Version`, go1.26.8) while the
/// `regex` crate carries Unicode 16, so code points assigned in 16 must be
/// unassigned here as in Go. Expected values are Go `regexp` results: a
/// differential run of every `\p{Name}` / `\P{Name}` over all code points
/// against go1.26.8 had no mismatch.
#[test]
fn unicode_classes_use_go_unicode_15_tables() {
    // U+1C89 CYRILLIC CAPITAL LETTER TJE and U+10D50 GARAY CAPITAL LETTER A:
    // assigned in Unicode 16, so in no category or script for Go.
    for ch in [r"Ᲊ", r"\U00010D50"] {
        for pat in [
            r"\\p{L}",
            r"\\p{Lu}",
            r"\\pL",
            r"\\p{Cyrillic}",
            r"\\p{Assigned}",
            r"[\\p{L}]",
            r"[^\\P{L}]",
            r"\\p{^Cn}",
            r"\\P{^L}",
        ] {
            assert_eq!(
                eval(&format!("'{ch}'.find('{pat}') == ''")),
                Ok(true),
                "{pat} on {ch}"
            );
        }
        for pat in [
            r"\\P{L}",
            r"\\P{Lu}",
            r"\\p{Cn}",
            r"\\p{Unassigned}",
            r"\\pC",
            r"\\p{Other}",
            r"[^\\p{L}]",
            r"[\\P{Assigned}]",
        ] {
            assert_eq!(
                eval(&format!("'{ch}'.find('{pat}') == '{ch}'")),
                Ok(true),
                "{pat} on {ch}"
            );
        }
    }
    // Assigned in Unicode 15.0 and earlier: unchanged.
    assert_eq!(eval(r"'Ж'.find('\\p{Cyrillic}') == 'Ж'"), Ok(true));
    assert_eq!(eval(r"'Ж'.find('\\p{Lu}') == 'Ж'"), Ok(true));
    assert_eq!(eval(r"'a'.find('\\P{L}') == ''"), Ok(true));
    assert_eq!(eval(r"'1'.find('\\P{L}') == '1'"), Ok(true));
    assert_eq!(eval(r"'͸'.find('\\p{Cn}') == '͸'"), Ok(true));
    assert_eq!(eval(r"'͸'.find('\\p{Assigned}') == ''"), Ok(true));
    assert_eq!(eval(r"'￾'.find('\\p{Cn}') == '￾'"), Ok(true));
    assert_eq!(eval(r"'\u0001'.find('\\pC') == '\u0001'"), Ok(true));
    assert_eq!(eval(r"'\u0001'.find('\\p{Cn}') == ''"), Ok(true));
}

/// U+1171E AHOM CONSONANT SIGN MEDIAL RA is `Mn` in Unicode 15 (Go) and `Mc`
/// in 16.
#[test]
fn unicode_marks_follow_go_unicode_15() {
    assert_eq!(
        eval(r"'\U0001171E'.find('\\p{Mn}') == '\U0001171E'"),
        Ok(true)
    );
    assert_eq!(eval(r"'\U0001171E'.find('\\p{Mc}') == ''"), Ok(true));
    assert_eq!(
        eval(r"'\U0001171E'.find('\\p{M}') == '\U0001171E'"),
        Ok(true)
    );
    assert_eq!(
        eval(r"'\U0001171E'.find('\\P{Mc}') == '\U0001171E'"),
        Ok(true)
    );
}

/// `cel.OptimizeRegex` (`library/regex.go` `ProgramOptions`) compiles a
/// constant pattern when the program is built.
#[test]
fn an_invalid_constant_pattern_fails_program_creation() {
    for expr in [
        "'a'.find('(') == ''",
        "'a'.findAll('(').size() == 0",
        "['a'].all(x, x.findAll('(', 1).size() == 0)",
        "{'a': 'b'}.?a.orValue('').find('(') == ''",
        "[[?optional.none()], ['a']].size() > 0 && 'a'.find('(') == ''",
    ] {
        assert_eq!(
            program_failure(expr).as_deref(),
            Some("program instantiation failed: error parsing regexp: missing closing ): `(`"),
            "{expr}"
        );
    }
    for expr in [
        "'a'.find('a+') == 'a'",
        "['('].all(p, 'a'.find(p) == '')",
        "find('(') == ''",
    ] {
        assert_eq!(program_failure(expr), None, "{expr}");
    }
}

/// `compileRule` (compilation.go:241-244, :274-277).
#[test]
fn crd_rules_report_the_instantiation_failure() {
    let scope = SelfScope {
        decl: schema_decl_type(
            &serde_json::from_value(serde_json::json!({"type": "string"})).unwrap(),
            true,
        )
        .unwrap(),
        optional_old_self: false,
    };
    let env = EnvSet::must_base_env_set(Version::major_minor(1, 35));
    for (expected, expr, prefix) in [
        (ExpectedOutput::Bool, "self.find('(') == ''", "program"),
        (
            ExpectedOutput::String,
            "self.find('(')",
            "messageExpression",
        ),
    ] {
        let got = compile_rule(expr, &env, EnvType::NewExpressions, &scope, expected);
        let want =
            format!("{prefix} instantiation failed: error parsing regexp: missing closing ): `(`");
        assert_eq!(got, RuleCompilation::Failed(want), "{expr}");
    }
}

/// Go's fold tables are Unicode 15: the pairs Unicode 16 added do not fold.
#[test]
fn case_folding_follows_unicode_15() {
    for expr in [
        "'\u{19B}'.find('(?i)\\\\x{A7DC}') == ''",
        "'\u{A7DC}'.find('(?i)\u{19B}') == ''",
        "'\u{19B}'.find('(?i)\\\\p{Lu}') == ''",
        "'\u{19B}'.find('(?i)[^\u{A7DC}]') == '\u{19B}'",
        "'\u{A7DC}'.find('(?i)\u{A7DC}') == '\u{A7DC}'",
        "'\u{1C89}'.find('(?i:x|\u{1C8A})') == ''",
        "'ABC'.find('(?i)abc') == 'ABC'",
    ] {
        assert_eq!(eval(expr), Ok(true), "{expr}");
    }
}

/// The literal validators run with the check, before the program is built.
#[test]
fn invalid_literals_fail_the_compilation() {
    for (expr, function) in [
        ("duration('1x') == duration('1s')", "duration"),
        ("[1].all(x, timestamp('nope') == timestamp(x))", "timestamp"),
        ("'a'.matches('(')", "matches"),
    ] {
        let got = literal_failure(expr).unwrap_or_default();
        assert!(
            got.starts_with("compilation failed: ERROR: <input>:1:")
                && got.contains(&format!("invalid {function} argument")),
            "{expr}: {got}"
        );
    }
    for expr in [
        "duration('1h') > duration('1s')",
        "duration(object.d) > duration('1s')",
        "'a'.matches('a+')",
    ] {
        assert_eq!(literal_failure(expr), None, "{expr}");
    }
}
