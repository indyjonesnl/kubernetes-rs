//! `kubernetes.format` (cel_format.rs), evaluated through the public CEL entry
//! points. Ported from `TestFormat` in upstream `library/format_test.go`; the
//! `uri` table is the output of Go 1.24 `url.ParseRequestURI` on each input.

use cel::objects::OptionalValue;
use cel::Value;
use kubernetes_rs_cel::cel_struct::{compile, execute_raw, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    execute_raw(&expr, &ctx)
}

/// The `optional<list<string>>` a `validate` returns: `None` for
/// `optional.none()`.
fn errors_of(v: Value) -> Option<Vec<String>> {
    let opt = <&OptionalValue>::try_from(&v).expect("optional");
    opt.value().map(|l| match l {
        Value::List(items) => items
            .iter()
            .map(|i| match i {
                Value::String(s) => s.to_string(),
                other => panic!("not a string: {other:?}"),
            })
            .collect(),
        other => panic!("not a list: {other:?}"),
    })
}

fn validate(source: &str) -> Option<Vec<String>> {
    errors_of(eval(source).unwrap())
}

fn t(source: &str) {
    assert_eq!(eval(source).unwrap(), Value::Bool(true), "{source}");
}

fn f(source: &str) {
    assert_eq!(eval(source).unwrap(), Value::Bool(false), "{source}");
}

#[test]
fn success_cases_are_optional_none() {
    for src in [
        r#"format.dns1123Label().validate("my-label-name")"#,
        r#"format.dns1123Subdomain().validate("apiextensions.k8s.io")"#,
        r#"format.dns1035Label().validate("my-label-name")"#,
        r#"format.qualifiedName().validate("apiextensions.k8s.io/v1beta1")"#,
        r#"format.dns1123LabelPrefix().validate("my-label-prefix-")"#,
        r#"format.dns1123SubdomainPrefix().validate("mysubdomain.prefix.-")"#,
        r#"format.dns1035LabelPrefix().validate("my-label-prefix-")"#,
        r#"format.uri().validate("http://example.com")"#,
        r#"format.uuid().validate("123e4567-e89b-12d3-a456-426614174000")"#,
        r#"format.byte().validate("aGVsbG8=")"#,
        r#"format.date().validate("2021-01-01")"#,
        r#"format.datetime().validate("2021-01-01T00:00:00Z")"#,
        r#"format.date().validate("2020-01-01")"#,
        r#"format.datetime().validate("2020-01-01T00:00:00Z")"#,
        r#"format.qualifiedName().validate("my.name")"#,
        r#"format.labelValue().validate("my-cool-label-Value")"#,
    ] {
        assert_eq!(validate(src), None, "{src}");
    }
}

fn one(msg: &str) -> Option<Vec<String>> {
    Some(vec![msg.to_string()])
}

#[test]
fn dns_failures() {
    let label = "a lowercase RFC 1123 label must consist of lower case alphanumeric characters or '-', and must start and end with an alphanumeric character (e.g. 'my-name',  or '123-abc', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?')";
    let subdomain = r#"a lowercase RFC 1123 subdomain must consist of lower case alphanumeric characters, '-' or '.', and must start and end with an alphanumeric character (e.g. 'example.com', regex used for validation is '[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*')"#;
    let dns1035 = "a DNS-1035 label must consist of lower case alphanumeric characters or '-', start with an alphabetic character, and end with an alphanumeric character (e.g. 'my-name',  or 'abc-123', regex used for validation is '[a-z]([-a-z0-9]*[a-z0-9])?')";
    assert_eq!(
        validate(r#"format.dns1123Label().validate("contains a space")"#),
        one(label)
    );
    assert_eq!(
        validate(r#"format.dns1123Subdomain().validate("contains a space")"#),
        one(subdomain)
    );
    assert_eq!(
        validate(r#"format.dns1035Label().validate("contains a space")"#),
        one(dns1035)
    );
    assert_eq!(
        validate(r#"format.dns1123LabelPrefix().validate("contains a space-")"#),
        one(label)
    );
    assert_eq!(
        validate(r#"format.dns1123SubdomainPrefix().validate("contains a space-")"#),
        one(subdomain)
    );
    assert_eq!(
        validate(r#"format.dns1035LabelPrefix().validate("contains a space-")"#),
        one(dns1035)
    );
}

#[test]
fn name_and_label_failures() {
    assert_eq!(
        validate(r#"format.qualifiedName().validate("contains a space")"#),
        one("name part must consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character (e.g. 'MyName',  or 'my.name',  or '123-abc', regex used for validation is '([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9]')")
    );
    assert_eq!(
        validate("format.labelValue().validate(\"my-cool-label-Value!!\\n\\n!!!\")"),
        one("a valid label must be an empty string or consist of alphanumeric characters, '-', '_' or '.', and must start and end with an alphanumeric character (e.g. 'MyValue',  or 'my_value',  or '12345', regex used for validation is '(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?')")
    );
}

#[test]
fn crd_format_failures() {
    assert_eq!(
        validate(r#"format.byte().validate("aGVsbG8")"#),
        one("invalid base64")
    );
    assert_eq!(
        validate(r#"format.date().validate("2020-01-32")"#),
        one("invalid date")
    );
    assert_eq!(
        validate(r#"format.datetime().validate("2020-01-32T00:00:00Z")"#),
        one("invalid datetime")
    );
    assert_eq!(
        validate(r#"format.uuid().validate("not-a-uuid")"#),
        one("does not match the UUID format")
    );
    // Leap days and the strfmt time-of-day bounds.
    assert_eq!(validate(r#"format.date().validate("2024-02-29")"#), None);
    assert!(validate(r#"format.date().validate("2023-02-29")"#).is_some());
    assert!(validate(r#"format.datetime().validate("2020-01-01T24:00:00Z")"#).is_some());
    assert_eq!(
        validate(r#"format.datetime().validate("2020-01-01T23:59:59.5+01:00")"#),
        None
    );
}

const ALL: [&str; 13] = [
    "dns1123Label",
    "dns1123Subdomain",
    "dns1035Label",
    "qualifiedName",
    "dns1123LabelPrefix",
    "dns1123SubdomainPrefix",
    "dns1035LabelPrefix",
    "labelValue",
    "uri",
    "uuid",
    "byte",
    "date",
    "datetime",
];

#[test]
fn named_lookup_and_comparison() {
    f(r#"format.named("unknown").hasValue()"#);
    for lhs in ALL {
        t(&format!(r#"format.named("{lhs}").hasValue()"#));
        t(&format!(
            r#"format.named("{lhs}").value() == format.{lhs}()"#
        ));
        for rhs in ALL {
            if lhs != rhs {
                f(&format!("format.{lhs}() == format.{rhs}()"));
            }
        }
    }
}

#[test]
fn uri_matches_go_parse_request_uri() {
    let cases: &[(&str, Option<&str>)] = &[
        ("http://example.com", None),
        ("http://example.com/a/b?x=1", None),
        ("/abs/path", None),
        (
            "relative/path",
            Some("parse \"relative/path\": invalid URI for request"),
        ),
        ("", Some("parse \"\": empty url")),
        ("*", None),
        ("http:", None),
        ("mailto:a@b.c", None),
        (":foo", Some("parse \":foo\": missing protocol scheme")),
        ("http://[::1]:80/x", None),
        (
            "http://[::1",
            Some("parse \"http://[::1\": missing ']' in host"),
        ),
        (
            "http://host:port/",
            Some("parse \"http://host:port/\": invalid port \":port\" after host"),
        ),
        ("http://host:80/", None),
        (
            "http://a b/",
            Some("parse \"http://a b/\": invalid character \" \" in host name"),
        ),
        (
            "http://a%zz/",
            Some("parse \"http://a%zz/\": invalid URL escape \"%zz\""),
        ),
        (
            "http://us er@host/",
            Some("parse \"http://us er@host/\": net/url: invalid userinfo"),
        ),
        ("http://u:p@host/", None),
        (
            "http://host/%zz",
            Some("parse \"http://host/%zz\": invalid URL escape \"%zz\""),
        ),
        ("http://host/a b", None),
        ("a:b", None),
        (
            "1http://x",
            Some("parse \"1http://x\": invalid URI for request"),
        ),
        ("http://[fe80::1%25en0]/", None),
        ("http://[fe80::1%25en0]:8080/", None),
        ("http://[::1]/", None),
        // Go 1.26 parseHost: a '[' anywhere but position 0 (CVE-2025-47912).
        (
            "http://foo[bar]/",
            Some("parse \"http://foo[bar]/\": invalid IP-literal"),
        ),
        (
            "http://example[1]/",
            Some("parse \"http://example[1]/\": invalid IP-literal"),
        ),
        (
            "http://[[::1]]/",
            Some("parse \"http://[[::1]]/\": invalid IP-literal"),
        ),
        (
            "http://[1.2.3.4]/",
            Some("parse \"http://[1.2.3.4]/\": invalid IP-literal"),
        ),
        (
            "http://[foo]/",
            Some("parse \"http://[foo]/\": invalid host: ParseAddr(\"foo\"): unable to parse IP"),
        ),
        // `urlstrictcolons=0` (Kubernetes' `godebug default=go1.25`): only what
        // follows the last colon is the port.
        ("http://a:b:80/", None),
        ("https://::1", None),
        ("ftp://a:b:80/", None),
        (
            "http://a:80:b/",
            Some("parse \"http://a:80:b/\": invalid port \":b\" after host"),
        ),
        (
            "http://[fe80::1%25en0%0a]/",
            Some("parse \"http://[fe80::1%25en0%0a]/\": invalid URL escape \"%0a\""),
        ),
        (
            "http://[::1]x/",
            Some("parse \"http://[::1]x/\": invalid port \"x\" after host"),
        ),
        (
            "http://host/path\x01",
            Some("parse \"http://host/path\\x01\": net/url: invalid control character in URL"),
        ),
        ("?x", Some("parse \"?x\": invalid URI for request")),
        ("/?", None),
        ("//host/x", None),
        (
            "http://%41/",
            Some("parse \"http://%41/\": invalid URL escape \"%41\""),
        ),
        ("http://h/%e4%b8%96", None),
        ("HTTP://EXAMPLE.com", None),
        ("http://host:/", None),
        ("http://ho\"st/", None),
        (
            "http://us<er@host/",
            Some("parse \"http://us<er@host/\": net/url: invalid userinfo"),
        ),
        ("/a\"b", None),
        (
            "ünï://x",
            Some("parse \"ünï://x\": invalid URI for request"),
        ),
        ("http://ü/", None),
        (
            "http://host/\x7f",
            Some("parse \"http://host/\\x7f\": net/url: invalid control character in URL"),
        ),
        ("http:///path", None),
        ("http://u@/x", None),
        ("http://@host", None),
        (
            "http://[::1]:99x/",
            Some("parse \"http://[::1]:99x/\": invalid port \":99x\" after host"),
        ),
        ("1:2", Some("parse \"1:2\": invalid URI for request")),
    ];
    for (input, want) in cases {
        let expr = compile("format.uri().validate(s)").unwrap();
        let mut ctx = new_context_for(&expr);
        ctx.add_variable_from_value("s", *input);
        let got = errors_of(execute_raw(&expr, &ctx).unwrap());
        let want = want.map(|m| vec![m.to_string()]);
        assert_eq!(got, want, "input {input:?}");
    }
}

/// Go `regexp` `$` (no `(?m)`) matches only at the end of the text, so a valid
/// value followed by a newline is invalid.
#[test]
fn trailing_newline_is_invalid() {
    for src in [
        r#"format.uuid().validate("123e4567-e89b-12d3-a456-426614174000\n")"#,
        r#"format.byte().validate("aGVsbG8=\n")"#,
        r#"format.datetime().validate("2021-01-01T00:00:00Z\n")"#,
        r#"format.date().validate("2021-01-01\n")"#,
    ] {
        assert!(validate(src).is_some(), "{src}");
    }
}

/// `CostEstimator.CallCost` `validate` (library/cost.go:211-234):
/// `ceil((1+len)*0.1) * ceil(MaxRegexSize*0.25)`.
#[test]
fn validate_cost_uses_max_regex_size() {
    use kubernetes_rs_cel::cel_cost::call_cost;
    let long = "a".repeat(100);
    let cases: &[(&str, u64)] = &[
        ("format.dns1123Label()", 30),
        ("format.dns1123SubdomainPrefix()", 60),
        ("format.qualifiedName()", 60),
        ("format.labelValue()", 40),
        ("format.uri()", 1103),
        ("format.byte()", 84),
        ("format.uuid()", 69),
        ("format.date()", 71),
        ("format.datetime()", 71),
    ];
    for (src, regex_size) in cases {
        let Value::Opaque(_) = eval(src).unwrap() else {
            panic!("{src}");
        };
        let fmt = eval(src).unwrap();
        let want = 11 * ((*regex_size as f64) * 0.25).ceil() as u64;
        let got = call_cost("validate", &[fmt, Value::String(long.clone().into())], None);
        assert_eq!(got, want, "{src}");
    }
    // The empty string still pays for the regex (the `1 +`).
    let fmt = eval("format.dns1123Label()").unwrap();
    assert_eq!(
        call_cost(
            "validate",
            &[fmt, Value::String(String::new().into())],
            None
        ),
        8
    );
}

/// The runtime cost tracker charges `validate` (not the default 1).
#[test]
fn validate_is_charged_by_the_cost_tracker() {
    use kubernetes_rs_cel::cel_cost::{eval_with_cost, CostOptions};
    let src = format!(r#"format.dns1123Label().validate("{}")"#, "a".repeat(100));
    let expr = compile(&src).unwrap();
    let ctx = new_context_for(&expr);
    let (res, cost) = eval_with_cost(expr.expression(), &ctx, CostOptions::default());
    res.unwrap();
    assert!(cost >= 88, "cost {cost}");
}
