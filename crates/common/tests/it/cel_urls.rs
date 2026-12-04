//! `kubernetes.urls` (cel_urls.rs), evaluated through the public CEL entry
//! points. Cases ported from upstream
//! `apiextensions-apiserver/pkg/apiserver/schema/cel/validation_test.go`
//! ("URL parsing") and `library/cost_test.go` (`TestURLsCost`), plus edge
//! cases whose expected values were taken from Go 1.24 `net/url` itself.
//!
//! These live here, not in `src/cel_urls.rs`: the lib is built with
//! `test = false`, so a `#[cfg(test)]` module in `src` never runs.

use cel::Value;
use kubernetes_rs_common::cel_struct::{compile, execute_raw, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    execute_raw(&expr, &ctx)
}

fn assert_true(source: &str) {
    assert_eq!(eval(source), Ok(Value::Bool(true)), "{source}");
}

#[test]
fn validation_test_url_parsing() {
    for e in [
        "url('/path').getScheme() == ''",
        "url('https://example.com/').getScheme() == 'https'",
        "url('https://example.com:80/').getHost() == 'example.com:80'",
        "url('https://example.com/').getHost() == 'example.com'",
        "url('https://[::1]:80/').getHost() == '[::1]:80'",
        "url('https://[::1]/').getHost() == '[::1]'",
        "url('/path').getHost() == ''",
        "url('https://example.com:80/').getHostname() == 'example.com'",
        "url('https://127.0.0.1/').getHostname() == '127.0.0.1'",
        "url('https://[::1]/').getHostname() == '::1'",
        "url('/path').getHostname() == ''",
        "url('https://example.com:80/').getPort() == '80'",
        "url('https://example.com/').getPort() == ''",
        "url('/path').getPort() == ''",
        "url('https://example.com/path').getEscapedPath() == '/path'",
        "url('https://example.com/with space/').getEscapedPath() == '/with%20space/'",
        "url('https://example.com').getEscapedPath() == ''",
        "url('https://example.com/path?k1=a&k2=b&k2=c').getQuery() == { 'k1': ['a'], 'k2': ['b', 'c']}",
        "url('https://example.com/path?key with spaces=value with spaces').getQuery() == { 'key with spaces': ['value with spaces']}",
        "url('https://example.com/path?').getQuery() == {}",
        "url('https://example.com/path').getQuery() == {}",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getScheme() == 'https'",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getHost() == 'kubernetes.io:80'",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getHostname() == 'kubernetes.io'",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getPort() == '80'",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getEscapedPath() == '/docs/home'",
        "url('https://user:pass@kubernetes.io:80/docs/home?k1=a&k2=b&k2=c#anchor').getQuery() == {'k1': ['a'], 'k2': ['b', 'c']}",
        "isURL('https://user:pass@example.com:80/path?query=val#fragment')",
        "isURL('/path') == true",
        "isURL('https://a:b:c/') == false",
        "isURL('../relative-path') == false",
    ] {
        assert_true(e);
    }
}

#[test]
fn url_conversion_errors() {
    assert!(eval("url('https://a:b:c/')").is_err());
    assert!(eval("url('../relative-path')").is_err());
    assert!(eval("url('')").is_err());
    let err = eval("url('https://a:b:c/')").unwrap_err();
    assert!(
        err.contains("URL parse error during conversion from string"),
        "{err}"
    );
}

#[test]
fn net_url_edge_cases_match_go() {
    for e in [
        "isURL('') == false",
        "isURL('foo:bar')",
        "isURL('mailto:x@y.z')",
        "isURL('http://[::1') == false",
        "isURL('https://example.com/a%zz') == false",
        "isURL('https://ex ample.com/') == false",
        "isURL('https://example.com:abc/') == false",
        "isURL('https://[fe80::1%25en0]:80/')",
        // rootless path after a scheme is opaque, with no host or path
        "url('foo:bar').getScheme() == 'foo' && url('foo:bar').getHost() == ''",
        "url('foo:bar').getEscapedPath() == ''",
        // scheme is lowercased
        "url('HTTPS://Example.com/').getScheme() == 'https'",
        "url('https://u:p@h:8080/p%2Fq?x=1#f g').getEscapedPath() == '/p%2Fq'",
        "url('https://u:p@h:8080/p%2Fq?x=1#f g').getHost() == 'h:8080'",
        "url('https://[fe80::1%25en0]:80/').getHostname() == 'fe80::1%en0'",
        "url('/a b?c d#e').getQuery() == {'c d': ['']}",
        // an unparsable pair is dropped; ';' invalidates its pair
        "url('http://h/p?a=%zz&b=2&c;d=1').getQuery() == {'b': ['2']}",
        "url('http://h/p?a=1&a=2&b').getQuery() == {'a': ['1', '2'], 'b': ['']}",
        "url('http://h/p?q=a+b%20c').getQuery() == {'q': ['a b c']}",
    ] {
        assert_true(e);
    }
}

#[test]
fn url_equality_compares_string_form() {
    // TestURLsCost operands: `url(...) == url(...)`.
    assert_true("url('https://kubernetes.io/') == url('https://kubernetes.io/')");
    assert_true("url('http://x.b') != url('http://x.c')");
    // URL.String() normalises the scheme case and the escaping of the path.
    assert_true("url('HTTP://x.b/a b') == url('http://x.b/a%20b')");
}

#[test]
fn wrong_receiver_is_an_error() {
    assert!(eval("'https://example.com'.getScheme()").is_err());
    assert!(eval("isURL(1)").is_err());
    assert!(eval("url(1)").is_err());
}
