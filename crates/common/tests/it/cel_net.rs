//! `kubernetes.net.ip` / `kubernetes.net.cidr` (cel_net.rs), evaluated through
//! the public CEL entry points. Cases ported from upstream
//! `library/ip_test.go` (`TestIP`) and `library/cidr_test.go` (`TestCIDR`),
//! plus the rejection rules documented in `library/ip.go` / `cidr.go`.
//!
//! These live here, not in `src/cel_net.rs`: the lib is built with
//! `test = false`, so a `#[cfg(test)]` module in `src` never runs.

use cel::Value;
use kubernetes_rs_common::cel_struct::{compile, execute_raw, new_context_for};

fn eval(source: &str) -> Result<Value, String> {
    let expr = compile(source).unwrap();
    let ctx = new_context_for(&expr);
    execute_raw(&expr, &ctx)
}

fn t(source: &str) {
    assert_eq!(eval(source), Ok(Value::Bool(true)), "{source}");
}

fn f(source: &str) {
    assert_eq!(eval(source), Ok(Value::Bool(false)), "{source}");
}

fn err_contains(source: &str, want: &str) {
    let e = eval(source).expect_err(source);
    assert!(e.contains(want), "{source}: {e}");
}

#[test]
fn ip_parse_and_values() {
    t("ip('192.168.0.1') == ip('192.168.0.1')");
    t("ip('192.168.0.1') != ip('192.168.0.2')");
    t("ip('2001:db8::68') == ip('2001:db8::68')");
    t("ip('2001:db8::0:68') == ip('2001:db8::68')");
    t("type(ip('192.168.0.1')) == net.IP");
    assert_eq!(
        eval("string(ip('192.168.0.1'))"),
        Ok(Value::String("192.168.0.1".to_string().into()))
    );
    // the canonical text of a non-canonical input
    assert_eq!(
        eval("string(ip('2001:DB8::0:68'))"),
        Ok(Value::String("2001:db8::68".to_string().into()))
    );
    err_contains(
        "ip('192.168.0.1.0')",
        "IP Address \"192.168.0.1.0\" parse error during conversion from string: ParseAddr(\"192.168.0.1.0\"): IPv4 address too long",
    );
    err_contains(
        "ip('2001:db8:::68')",
        "IP Address \"2001:db8:::68\" parse error during conversion from string: ParseAddr(\"2001:db8:::68\"): each colon-separated field must have at least one digit (at \":68\")",
    );
}

#[test]
fn ip_rejection_rules() {
    // library/ip.go docs: no 4in6, no zones, no leading zeros, bad octets.
    err_contains(
        "ip('::ffff:1.2.3.4')",
        "IPv4-mapped IPv6 address \"::ffff:1.2.3.4\" is not allowed",
    );
    err_contains(
        "ip('fe80::1%eth0')",
        "IP address \"fe80::1%eth0\" with zone value is not allowed",
    );
    err_contains("ip('01.2.3.4')", "IPv4 field has octet with leading zero");
    err_contains("ip('127.0.0.256')", "IPv4 field has value >255");
    err_contains("ip(':::1')", "ParseAddr");
    err_contains("ip('abc')", "unable to parse IP");
    f("isIP('::ffff:1.2.3.4')");
    f("isIP('fe80::1%eth0')");
    f("isIP('01.2.3.4')");
    f("isIP('127.0.0.256')");
    f("isIP(':::1')");
    t("isIP('127.0.0.1')");
    t("isIP('::1')");
}

#[test]
fn ip_is_canonical() {
    t("ip.isCanonical('127.0.0.1')");
    t("ip.isCanonical('2001:db8::68')");
    t("ip.isCanonical('2001:db8::abcd')");
    f("ip.isCanonical('2001:DB8::ABCD')");
    f("ip.isCanonical('2001:db8::0:0:0:abcd')");
    err_contains(
        "ip.isCanonical('127.0.0.1.0')",
        "IP Address \"127.0.0.1.0\" parse error during conversion from string: ParseAddr(\"127.0.0.1.0\"): IPv4 address too long",
    );
    err_contains(
        "ip.isCanonical('2001:db8:::68')",
        "each colon-separated field must have at least one digit (at \":68\")",
    );
}

#[test]
fn ip_family_and_predicates() {
    t("ip('192.168.0.1').family() == 4");
    t("ip('2001:db8::68').family() == 6");
    t("ip('0.0.0.0').isUnspecified()");
    f("ip('127.0.0.1').isUnspecified()");
    t("ip('::').isUnspecified()");
    f("ip('::1').isUnspecified()");
    t("ip('127.0.0.1').isLoopback()");
    f("ip('1.2.3.4').isLoopback()");
    f("ip('192.168.0.1').isLoopback()");
    t("ip('::1').isLoopback()");
    f("ip('2001:db8::abcd').isLoopback()");
    t("ip('224.0.0.1').isLinkLocalMulticast()");
    f("ip('224.0.1.1').isLinkLocalMulticast()");
    t("ip('ff02::1').isLinkLocalMulticast()");
    f("ip('fd00::1').isLinkLocalMulticast()");
    t("ip('169.254.169.254').isLinkLocalUnicast()");
    f("ip('192.168.0.1').isLinkLocalUnicast()");
    t("ip('fe80::1').isLinkLocalUnicast()");
    f("ip('fd80::1').isLinkLocalUnicast()");
    t("ip('192.168.0.1').isGlobalUnicast()");
    f("ip('255.255.255.255').isGlobalUnicast()");
    f("ip('0.0.0.0').isGlobalUnicast()");
    t("ip('2001:db8::abcd').isGlobalUnicast()");
    f("ip('ff00::1').isGlobalUnicast()");
    f("ip('::1').isGlobalUnicast()");
    f("ip('fe80::1').isGlobalUnicast()");
}

#[test]
fn cidr_parse_and_values() {
    t("cidr('192.168.0.0/24') == cidr('192.168.0.0/24')");
    t("cidr('2001:db8::/32') == cidr('2001:db8::/32')");
    t("type(cidr('192.168.0.0/24')) == net.CIDR");
    assert_eq!(
        eval("string(cidr('192.168.0.1/24'))"),
        Ok(Value::String("192.168.0.1/24".to_string().into()))
    );
    err_contains(
        "cidr('192.168.0.0/')",
        "network address parse error during conversion from string: network address parse error during conversion from string: netip.ParsePrefix(\"192.168.0.0/\"): bad bits after slash: \"\"",
    );
    err_contains(
        "cidr('2001:db8::/')",
        "network address parse error during conversion from string: network address parse error during conversion from string: netip.ParsePrefix(\"2001:db8::/\"): bad bits after slash: \"\"",
    );
    err_contains("cidr('192.168.0.0/33')", "prefix length out of range");
    err_contains("cidr('::1/129')", "prefix length out of range");
    err_contains("cidr('192.168.0.0')", "no '/'");
    err_contains(
        "cidr('::ffff:1.2.3.4/24')",
        "IPv4-mapped IPv6 address \"::ffff:1.2.3.4/24\" is not allowed",
    );
    err_contains(
        "cidr('fe80::1%eth0/64')",
        "IPv6 zones cannot be present in a prefix",
    );
    err_contains("cidr('192.168.0.0/024')", "bad bits after slash");
    // cidr.go does not reject non-zero host bits (only the doc comment says so)
    t("isCIDR('192.168.0.1/16')");
    t("isCIDR('192.168.0.0/16')");
    t("isCIDR('::1/128')");
    f("isCIDR('192.168.0.0/33')");
    f("isCIDR('::1/129')");
}

#[test]
fn cidr_contains() {
    t("cidr('192.168.0.0/24').containsIP(ip('192.168.0.1'))");
    f("cidr('192.168.0.0/24').containsIP(ip('192.168.1.1'))");
    t("cidr('192.168.0.0/24').containsIP('192.168.0.1')");
    f("cidr('192.168.0.0/24').containsIP('192.168.1.1')");
    f("cidr('192.168.0.0/24').containsIP('::1')");
    t("cidr('192.168.0.0/24').containsCIDR(cidr('192.168.0.0/25'))");
    t("cidr('192.168.0.0/24').containsCIDR(cidr('192.168.0.1/32'))");
    f("cidr('192.168.0.0/24').containsCIDR(cidr('192.168.0.0/23'))");
    f("cidr('192.168.0.0/24').containsCIDR(cidr('192.169.0.1/32'))");
    t("cidr('192.168.0.0/24').containsCIDR('192.168.0.0/25')");
    f("cidr('192.168.0.0/24').containsCIDR('192.168.0.0/23')");
    t("cidr('192.168.0.0/16').containsCIDR('192.168.10.0/24')");
    t("cidr('2001:db8::/32').containsIP(ip('2001:db8::1'))");
    f("cidr('2001:db8::/32').containsIP(ip('2001:dc8::1'))");
    t("cidr('2001:db8::/32').containsIP('2001:db8::1')");
    f("cidr('2001:db8::/32').containsIP('2001:dc8::1')");
    t("cidr('2001:db8::/32').containsCIDR(cidr('2001:db8::/33'))");
    f("cidr('2001:db8::/32').containsCIDR(cidr('2001:db8::/31'))");
    t("cidr('2001:db8::/32').containsCIDR('2001:db8::/33')");
    f("cidr('2001:db8::/32').containsCIDR('2001:db8::/31')");
    t("cidr('0.0.0.0/0').containsIP('8.8.8.8')");
    // a bad string argument is the string conversion's error
    err_contains(
        "cidr('192.168.0.0/24').containsIP('nope')",
        "unable to parse IP",
    );
    err_contains("cidr('192.168.0.0/24').containsCIDR('nope')", "no '/'");
}

#[test]
fn cidr_ip_masked_prefix_length() {
    t("cidr('192.168.0.0/24').ip() == ip('192.168.0.0')");
    t("cidr('192.168.0.1/24').ip() == ip('192.168.0.1')");
    t("cidr('192.168.0.1/24').ip().family() == 4");
    t("cidr('::1/128').ip() == ip('::1')");
    t("cidr('::1/128').ip().family() == 6");
    t("cidr('2001:db8::/32').ip() == ip('2001:db8::')");
    t("cidr('192.168.0.0/24').masked() == cidr('192.168.0.0/24')");
    t("cidr('192.168.0.1/24').masked() == cidr('192.168.0.0/24')");
    t("cidr('192.168.0.0/24') == cidr('192.168.0.0/24').masked()");
    f("cidr('192.168.0.1/24') == cidr('192.168.0.1/24').masked()");
    t("cidr('2001:db8:1::/32').masked() == cidr('2001:db8::/32')");
    t("cidr('10.1.2.3/0').masked() == cidr('0.0.0.0/0')");
    t("cidr('10.1.2.3/32').masked() == cidr('10.1.2.3/32')");
    t("cidr('192.168.0.0/24').prefixLength() == 24");
    t("cidr('192.168.0.0/16').prefixLength() == 16");
    t("cidr('2001:db8::/32').prefixLength() == 32");
    t("cidr('::1/128').prefixLength() == 128");
}

#[test]
fn wrong_types_are_errors() {
    assert!(eval("isIP(1)").is_err());
    assert!(eval("ip(1)").is_err());
    assert!(eval("isIP(cidr('192.168.0.0/24'))").is_err());
    assert!(eval("ip('1.2.3.4').containsIP('1.2.3.4')").is_err());
    assert!(eval("ip('1.2.3.4').prefixLength()").is_err());
    assert!(eval("cidr('1.2.3.0/24').family()").is_err());
    // the standard `string` overloads still work
    assert_eq!(eval("string(1)"), Ok(Value::String("1".to_string().into())));
}
