//! Go `encoding/json` syntax-error wording (scanner.go `checkValid`).
use kubernetes_rs_common::patch::gojson::syntax_error;

#[test]
fn go_syntax_errors() {
    let cases: &[(&str, Option<&str>)] = &[
        ("", Some("unexpected end of JSON input")),
        ("  ", Some("unexpected end of JSON input")),
        (
            "not json",
            Some("invalid character 'o' in literal null (expecting 'u')"),
        ),
        (
            "{bad",
            Some("invalid character 'b' looking for beginning of object key string"),
        ),
        ("{\"a\" 1}", Some("invalid character '1' after object key")),
        (
            "{\"a\":1 \"b\"}",
            Some("invalid character '\"' after object key:value pair"),
        ),
        ("[1 2]", Some("invalid character '2' after array element")),
        ("[1,", Some("unexpected end of JSON input")),
        (
            "1e+",
            Some("invalid character ' ' in exponent of numeric literal"),
        ),
        ("\"abc", Some("unexpected end of JSON input")),
        ("{\"a\"", Some("unexpected end of JSON input")),
        ("{} x", Some("invalid character 'x' after top-level value")),
        (
            "tru",
            Some("invalid character ' ' in literal true (expecting 'e')"),
        ),
        (
            "trux",
            Some("invalid character 'x' in literal true (expecting 'e')"),
        ),
        ("-", Some("invalid character ' ' in numeric literal")),
        ("-a", Some("invalid character 'a' in numeric literal")),
        (
            "1.",
            Some("invalid character ' ' after decimal point in numeric literal"),
        ),
        (
            "1.x",
            Some("invalid character 'x' after decimal point in numeric literal"),
        ),
        (
            "1e+x",
            Some("invalid character 'x' in exponent of numeric literal"),
        ),
        (
            "\"\\x\"",
            Some("invalid character 'x' in string escape code"),
        ),
        (
            "\"\\u12g4\"",
            Some("invalid character 'g' in \\u hexadecimal character escape"),
        ),
        (
            "\"a\nb\"",
            Some("invalid character '\\n' in string literal"),
        ),
        (
            "'",
            Some("invalid character '\\'' looking for beginning of value"),
        ),
        (
            "\u{e9}",
            Some("invalid character '\u{c3}' looking for beginning of value"),
        ),
        ("{\"a\":[1,{\"b\":null}],\"c\":-0.5e3}", None),
        ("[]", None),
        ("{ }", None),
        (" 12 ", None),
    ];
    for (input, want) in cases {
        assert_eq!(
            syntax_error(input.as_bytes()).as_deref(),
            *want,
            "{input:?}"
        );
    }
}

#[test]
fn nesting_beyond_ten_thousand_is_an_error() {
    let deep = "[".repeat(10001);
    assert_eq!(
        syntax_error(deep.as_bytes()).as_deref(),
        Some("invalid character '[' exceeded max depth")
    );
    assert_eq!(
        syntax_error("[".repeat(10000).as_bytes()).as_deref(),
        Some("unexpected end of JSON input")
    );
}
