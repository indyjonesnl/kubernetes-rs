//! The Kubernetes CEL `kubernetes.format` library: `format.named(string)`,
//! the constant formats `format.dns1123Label()` ... `format.datetime()` and
//! the receiver `<Format>.validate(string) -> optional<list<string>>`.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/format.go`
//! (`ConstantFormats`, `formatLibraryDecls`, `formatValidate`, the
//! `format.<name>` zero-argument functions in `CompileOptions`) and the value
//! type `apiserver/pkg/cel/format.go` (`Format`, `Equal`: same `Name`).
//!
//! Validators are the existing ports of `apimachinery` validation
//! ([`kubernetes_rs_validation_base::metav1`], [`kubernetes_rs_validation_base::objectmeta`]) and, for
//! the CRD formats, of `kube-openapi/pkg/validation/strfmt` (`IsUUID`,
//! `IsDate`, `IsDateTime`, `govalidator.IsBase64`) and Go's
//! `net/url.ParseRequestURI` (`parse`, `parseAuthority`, `parseHost`,
//! `unescape`, `validUserinfo`, error strings included).
//!
//! The upstream doc comment also lists `string.format(list)`; that is
//! `ext.Strings`, not this library.
//!
//! The format value is a `cel::Value::Opaque` of type
//! `kubernetes.NamedFormat`; `validate` returns the optional value
//! (`types.OptionalNone` / `types.OptionalOf(list)`).
//!
//! Go quotes (`%q`) in the `uri` error use [`go_quote`], which treats every
//! valid non-ASCII character as printable.

use std::sync::{Arc, OnceLock};

use cel::extractors::This;
use cel::objects::{Opaque, OptionalValue};
use cel::{Context, ExecutionError, Value};
use regex::Regex;

use kubernetes_rs_validation_base::metav1::{
    is_dns1035_label, is_qualified_name, is_valid_label_value,
};
use kubernetes_rs_validation_base::objectmeta::{
    mask_trailing_dash, name_is_dns_label, name_is_dns_subdomain,
};

type R = Result<Value, ExecutionError>;

const FORMAT_TYPE: &str = "kubernetes.NamedFormat";

/// `Format.ValidateFunc`.
type ValidateFn = fn(&str) -> Vec<String>;

/// `apiservercel.Format`: `Name`, `ValidateFunc` and `MaxRegexSize`.
#[derive(Clone, Copy)]
struct FormatVal {
    name: &'static str,
    validate: ValidateFn,
    /// `Format.MaxRegexSize`: the regex size the cost estimator assumes.
    max_regex_size: u64,
}

/// The `MaxRegexSize` of a `kubernetes.NamedFormat` value, for the runtime
/// cost of `validate` (`library/cost.go:211-234`).
pub(crate) fn max_regex_size(v: &Value) -> Option<u64> {
    match v {
        Value::Opaque(o) => o.downcast_ref::<FormatVal>().map(|f| f.max_regex_size),
        _ => None,
    }
}

/// Whether `format.<name>` is a function of the library (`format.named` or a
/// constant format).
pub(crate) fn is_format_function(name: &str) -> bool {
    name == "named" || CONSTANT_FORMATS.iter().any(|(k, ..)| *k == name)
}

/// `strfmt.UUIDPattern` (kube-openapi `pkg/validation/strfmt/default.go`); only
/// its length is used (`MaxRegexSize: len(strfmt.UUIDPattern)`).
const GO_UUID_PATTERN: &str =
    "(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}$";
/// `strfmt.DateTimePattern` (`pkg/validation/strfmt/time.go:56`).
const GO_DATE_TIME_PATTERN: &str =
    "^([0-9]{2}):([0-9]{2}):([0-9]{2})(.[0-9]+)?(z|([+-][0-9]{2}:[0-9]{2}))$";
/// `base64Length` and `urlLength` (`library/format.go:36-38`).
const BASE64_LENGTH: u64 = 84;
const URL_LENGTH: u64 = 1103;

impl PartialEq for FormatVal {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}
impl Eq for FormatVal {}
impl std::fmt::Debug for FormatVal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Format({})", self.name)
    }
}

impl Opaque for FormatVal {
    fn runtime_type_name(&self) -> &str {
        FORMAT_TYPE
    }
}

/// `apimachineryvalidation.NameIsDNS1035Label`.
fn name_is_dns1035_label(name: &str, prefix: bool) -> Vec<String> {
    let name = if prefix {
        mask_trailing_dash(name)
    } else {
        name.to_string()
    };
    is_dns1035_label(&name)
}

fn uri(s: &str) -> Vec<String> {
    match parse_request_uri(s) {
        Ok(()) => Vec::new(),
        Err(e) => vec![format!("parse {}: {e}", go_quote(s.as_bytes()))],
    }
}

fn uuid(s: &str) -> Vec<String> {
    static RX: OnceLock<Regex> = OnceLock::new();
    let rx = RX.get_or_init(|| {
        // `strfmt.UUIDPattern`
        Regex::new(r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}\z")
            .expect("static regex")
    });
    if rx.is_match(s) {
        Vec::new()
    } else {
        vec!["does not match the UUID format".to_string()]
    }
}

fn byte(s: &str) -> Vec<String> {
    static RX: OnceLock<Regex> = OnceLock::new();
    let rx = RX.get_or_init(|| {
        // `govalidator.Base64`
        Regex::new(
            r"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{4})\z",
        )
        .expect("static regex")
    });
    if rx.is_match(s) {
        Vec::new()
    } else {
        vec!["invalid base64".to_string()]
    }
}

/// `strfmt.IsDate`: `time.Parse("2006-01-02", s)`.
fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let digits = |r: std::ops::Range<usize>| -> Option<u32> {
        let part = &s[r];
        if part.bytes().all(|c| c.is_ascii_digit()) {
            part.parse().ok()
        } else {
            None
        }
    };
    let (Some(y), Some(m), Some(d)) = (digits(0..4), digits(5..7), digits(8..10)) else {
        return false;
    };
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let dim = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    (1..=dim).contains(&d)
}

fn date(s: &str) -> Vec<String> {
    if is_date(s) {
        Vec::new()
    } else {
        vec!["invalid date".to_string()]
    }
}

/// `strfmt.IsDateTime`.
fn is_date_time(s: &str) -> bool {
    static RX: OnceLock<Regex> = OnceLock::new();
    if s.len() < 4 {
        return false;
    }
    let lower = s.to_lowercase();
    let mut parts = lower.split('t');
    let (Some(d), Some(t)) = (parts.next(), parts.next()) else {
        return false;
    };
    if !is_date(d) {
        return false;
    }
    let rx = RX.get_or_init(|| {
        // `strfmt.DateTimePattern` (its `.` is unescaped upstream).
        Regex::new(r"^([0-9]{2}):([0-9]{2}):([0-9]{2})(.[0-9]+)?(z|([+-][0-9]{2}:[0-9]{2}))\z")
            .expect("static regex")
    });
    let Some(m) = rx.captures(t) else {
        return false;
    };
    &m[1] <= "23" && &m[2] <= "59" && &m[3] <= "59"
}

fn datetime(s: &str) -> Vec<String> {
    if is_date_time(s) {
        Vec::new()
    } else {
        vec!["invalid datetime".to_string()]
    }
}

/// `ConstantFormats` (key, `Name`, `ValidateFunc`, `MaxRegexSize`).
const CONSTANT_FORMATS: &[(&str, &str, ValidateFn, u64)] = &[
    (
        "dns1123Label",
        "DNS1123Label",
        |s| name_is_dns_label(s, false),
        30,
    ),
    (
        "dns1123Subdomain",
        "DNS1123Subdomain",
        |s| name_is_dns_subdomain(s, false),
        60,
    ),
    (
        "dns1035Label",
        "DNS1035Label",
        |s| name_is_dns1035_label(s, false),
        30,
    ),
    ("qualifiedName", "QualifiedName", is_qualified_name, 60),
    (
        "dns1123LabelPrefix",
        "DNS1123LabelPrefix",
        |s| name_is_dns_label(s, true),
        30,
    ),
    (
        "dns1123SubdomainPrefix",
        "DNS1123SubdomainPrefix",
        |s| name_is_dns_subdomain(s, true),
        60,
    ),
    (
        "dns1035LabelPrefix",
        "DNS1035LabelPrefix",
        |s| name_is_dns1035_label(s, true),
        30,
    ),
    ("labelValue", "LabelValue", is_valid_label_value, 40),
    ("uri", "URI", uri, URL_LENGTH),
    ("uuid", "uuid", uuid, GO_UUID_PATTERN.len() as u64),
    ("byte", "byte", byte, BASE64_LENGTH),
    ("date", "date", date, GO_DATE_TIME_PATTERN.len() as u64),
    (
        "datetime",
        "datetime",
        datetime,
        GO_DATE_TIME_PATTERN.len() as u64,
    ),
];

fn format_value(name: &'static str, validate: ValidateFn, max_regex_size: u64) -> Value {
    Value::Opaque(Arc::new(FormatVal {
        name,
        validate,
        max_regex_size,
    }))
}

/// Register the library; the checker declares it in
/// `cel-checker/src/table.rs` `format()`.
pub fn register(ctx: &mut Context<'_, '_>) {
    use crate::cel_struct::add_function;

    // `format.named`
    add_function(ctx, "format.named", |name: Arc<String>| -> R {
        let found = CONSTANT_FORMATS
            .iter()
            .find(|(key, _, _, _)| *key == name.as_str());
        Ok(Value::Opaque(Arc::new(match found {
            Some((_, n, v, m)) => OptionalValue::of(format_value(n, *v, *m)),
            None => OptionalValue::none(),
        })))
    });
    // `format.<name>()`
    for (key, name, validate, max) in CONSTANT_FORMATS {
        let (name, validate, max) = (*name, *validate, *max);
        add_function(ctx, &format!("format.{key}"), move || -> R {
            Ok(format_value(name, validate, max))
        });
    }
    // `formatValidate`
    add_function(ctx, "validate", |This(this): This<Value>, s: Value| -> R {
        let bad = || ExecutionError::no_such_overload("validate", Vec::new());
        let f = match &this {
            Value::Opaque(o) => o.downcast_ref::<FormatVal>().ok_or_else(bad)?,
            _ => return Err(bad()),
        };
        let Value::String(s) = &s else {
            return Err(bad());
        };
        let errs = (f.validate)(s);
        Ok(Value::Opaque(Arc::new(if errs.is_empty() {
            OptionalValue::none()
        } else {
            OptionalValue::of(Value::List(Arc::new(
                errs.into_iter()
                    .map(|e| Value::String(Arc::new(e)))
                    .collect(),
            )))
        })))
    });
}

// --- Go `net/url.ParseRequestURI` (url.go) --------------------------------

/// `strconv.Quote` of `b` (a string, with invalid UTF-8 bytes as `\xNN`).
fn go_quote(b: &[u8]) -> String {
    fn push_chars(out: &mut String, s: &str) {
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\u{7}' => out.push_str("\\a"),
                '\u{8}' => out.push_str("\\b"),
                '\u{c}' => out.push_str("\\f"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{b}' => out.push_str("\\v"),
                c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                    out.push_str(&format!("\\x{:02x}", c as u32))
                }
                c if c.is_control() && (c as u32) < 0x10000 => {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                }
                c if c.is_control() => out.push_str(&format!("\\U{:08x}", c as u32)),
                c => out.push(c),
            }
        }
    }
    let mut out = String::from("\"");
    let mut rest = b;
    loop {
        match std::str::from_utf8(rest) {
            Ok(s) => {
                push_chars(&mut out, s);
                break;
            }
            Err(e) => {
                let n = e.valid_up_to();
                push_chars(&mut out, std::str::from_utf8(&rest[..n]).unwrap_or(""));
                out.push_str(&format!("\\x{:02x}", rest[n]));
                rest = &rest[n + 1..];
            }
        }
    }
    out.push('"');
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Encoding {
    Path,
    UserPassword,
    Host,
    Zone,
}

fn ishex(c: u8) -> bool {
    c.is_ascii_hexdigit()
}

fn unhex(c: u8) -> u8 {
    match c {
        b'0'..=b'9' => c - b'0',
        b'a'..=b'f' => c - b'a' + 10,
        _ => c - b'A' + 10,
    }
}

/// `shouldEscape` for the host and zone modes (the only ones `unescape`
/// consults it for).
fn should_escape_host(c: u8) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    !matches!(
        c,
        b'!' | b'$'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b'+'
            | b','
            | b';'
            | b'='
            | b':'
            | b'['
            | b']'
            | b'<'
            | b'>'
            | b'"'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
    )
}

/// `unescape`, reporting only validity (`EscapeError` / `InvalidHostError`).
fn unescape(s: &[u8], mode: Encoding) -> Result<(), String> {
    let escape_err = |b: &[u8]| format!("invalid URL escape {}", go_quote(b));
    let mut i = 0;
    while i < s.len() {
        match s[i] {
            b'%' => {
                if i + 2 >= s.len() || !ishex(s[i + 1]) || !ishex(s[i + 2]) {
                    let end = (i + 3).min(s.len());
                    return Err(escape_err(&s[i..end]));
                }
                if mode == Encoding::Host && unhex(s[i + 1]) < 8 && &s[i..i + 3] != b"%25" {
                    return Err(escape_err(&s[i..i + 3]));
                }
                if mode == Encoding::Zone {
                    let v = unhex(s[i + 1]) << 4 | unhex(s[i + 2]);
                    if &s[i..i + 3] != b"%25" && v != b' ' && should_escape_host(v) {
                        return Err(escape_err(&s[i..i + 3]));
                    }
                }
                i += 3;
            }
            c => {
                if matches!(mode, Encoding::Host | Encoding::Zone)
                    && c < 0x80
                    && should_escape_host(c)
                {
                    return Err(format!(
                        "invalid character {} in host name",
                        go_quote(&s[i..i + 1])
                    ));
                }
                i += 1;
            }
        }
    }
    Ok(())
}

/// `validOptionalPort`: empty or `^:\d*$`.
fn valid_optional_port(port: &[u8]) -> bool {
    match port.split_first() {
        None => true,
        Some((b':', rest)) => rest.iter().all(u8::is_ascii_digit),
        Some(_) => false,
    }
}

fn rfind(s: &[u8], c: u8) -> Option<usize> {
    s.iter().rposition(|b| *b == c)
}

fn find(s: &[u8], c: u8) -> Option<usize> {
    s.iter().position(|b| *b == c)
}

/// Decodes the `%XX` escapes of an already-validated `unescape` input.
fn unescape_bytes(s: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        if s[i] == b'%' && i + 2 < s.len() {
            out.push(unhex(s[i + 1]) << 4 | unhex(s[i + 2]));
            i += 3;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    out
}

/// `netip.ParseAddr` as `parseHost` uses it on an IP-literal: `Ok(is4)`
/// when the text is an address, `Err` with Go's `invalid host: ...` text.
fn parse_addr_is4(addr: &[u8]) -> Result<bool, String> {
    let quoted = go_quote(addr);
    let fail = |why: &str| format!("invalid host: ParseAddr({quoted}): {why}");
    let text = std::str::from_utf8(addr).map_err(|_| fail("unable to parse IP"))?;
    for c in text.chars() {
        if c == ':' {
            // IPv6, with an optional non-empty `%zone`.
            let (ip, zone) = match text.split_once('%') {
                Some((ip, zone)) => (ip, Some(zone)),
                None => (text, None),
            };
            if zone == Some("") {
                return Err(fail("zone must be a non-empty string"));
            }
            return ip
                .parse::<std::net::Ipv6Addr>()
                .map(|_| false)
                .map_err(|_| fail("unable to parse IP"));
        }
        if c == '.' {
            if text.contains('%') {
                return Err(fail("IPv4 address with zone"));
            }
            return text
                .parse::<std::net::Ipv4Addr>()
                .map(|_| true)
                .map_err(|_| fail("unable to parse IP"));
        }
    }
    Err(fail("unable to parse IP"))
}

/// `parseHost` (Go 1.26: the `LastIndex(host, "[") > 0` rejection from
/// CVE-2025-47912, `netip.ParseAddr` validation of IP-literals, and the
/// strict-colons rule for http/https, `GODEBUG` `urlstrictcolons` unset).
fn parse_host(scheme: &[u8], host: &[u8]) -> Result<(), String> {
    match rfind(host, b'[') {
        Some(open) if open > 0 => return Err("invalid IP-literal".to_string()),
        Some(open) => {
            let close = rfind(host, b']').ok_or_else(|| "missing ']' in host".to_string())?;
            let colon_port = &host[close + 1..];
            if !valid_optional_port(colon_port) {
                return Err(format!("invalid port {} after host", go_quote(colon_port)));
            }
            unescape(colon_port, Encoding::Host)?;
            let hostname = &host[open + 1..close];
            let unescaped = if let Some(zone) = hostname.windows(3).position(|w| w == b"%25") {
                unescape(&hostname[..zone], Encoding::Host)?;
                unescape(&hostname[zone..], Encoding::Zone)?;
                let mut v = unescape_bytes(&hostname[..zone]);
                v.extend(unescape_bytes(&hostname[zone..]));
                v
            } else {
                unescape(hostname, Encoding::Host)?;
                unescape_bytes(hostname)
            };
            if parse_addr_is4(&unescaped)? {
                return Err("invalid IP-literal".to_string());
            }
            return Ok(());
        }
        None => {}
    }
    if let Some(first) = find(host, b':') {
        let mut i = first;
        let last = rfind(host, b':').unwrap_or(first);
        if last != first
            && !(scheme.eq_ignore_ascii_case(b"http") || scheme.eq_ignore_ascii_case(b"https"))
        {
            i = last;
        }
        let colon_port = &host[i..];
        if !valid_optional_port(colon_port) {
            return Err(format!("invalid port {} after host", go_quote(colon_port)));
        }
    }
    unescape(host, Encoding::Host)
}

/// `validUserinfo`.
fn valid_userinfo(s: &str) -> bool {
    s.chars().all(|r| {
        r.is_ascii_alphanumeric()
            || matches!(
                r,
                '-' | '.'
                    | '_'
                    | ':'
                    | '~'
                    | '!'
                    | '$'
                    | '&'
                    | '\''
                    | '('
                    | ')'
                    | '*'
                    | '+'
                    | ','
                    | ';'
                    | '='
                    | '%'
                    | '@'
            )
    })
}

/// `parseAuthority`.
fn parse_authority(scheme: &[u8], authority: &[u8]) -> Result<(), String> {
    let at = rfind(authority, b'@');
    parse_host(
        scheme,
        match at {
            Some(i) => &authority[i + 1..],
            None => authority,
        },
    )?;
    let Some(i) = at else {
        return Ok(());
    };
    let userinfo = &authority[..i];
    // Go ranges over runes; a non-UTF-8 byte is U+FFFD, which is invalid.
    let valid = std::str::from_utf8(userinfo)
        .map(valid_userinfo)
        .unwrap_or(false);
    if !valid {
        return Err("net/url: invalid userinfo".to_string());
    }
    match find(userinfo, b':') {
        None => unescape(userinfo, Encoding::UserPassword),
        Some(c) => {
            unescape(&userinfo[..c], Encoding::UserPassword)?;
            unescape(&userinfo[c + 1..], Encoding::UserPassword)
        }
    }
}

/// `getScheme`: the scheme and the rest, or an error.
fn get_scheme(raw: &[u8]) -> Result<(&[u8], &[u8]), String> {
    for (i, &c) in raw.iter().enumerate() {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' => {}
            b'0'..=b'9' | b'+' | b'-' | b'.' => {
                if i == 0 {
                    return Ok((&[], raw));
                }
            }
            b':' => {
                if i == 0 {
                    return Err("missing protocol scheme".to_string());
                }
                return Ok((&raw[..i], &raw[i + 1..]));
            }
            _ => return Ok((&[], raw)),
        }
    }
    Ok((&[], raw))
}

/// `url.ParseRequestURI(raw)`: `parse(raw, true)`; `Err` is the inner error
/// (the caller adds the `parse "<url>": ` prefix of `*url.Error`).
fn parse_request_uri(raw: &str) -> Result<(), String> {
    let raw = raw.as_bytes();
    if raw.iter().any(|&b| b < b' ' || b == 0x7f) {
        return Err("net/url: invalid control character in URL".to_string());
    }
    if raw.is_empty() {
        return Err("empty url".to_string());
    }
    if raw == b"*" {
        return Ok(());
    }
    let (scheme, mut rest) = get_scheme(raw)?;
    if rest.last() == Some(&b'?') && rest.iter().filter(|&&b| b == b'?').count() == 1 {
        rest = &rest[..rest.len() - 1];
    } else if let Some(q) = find(rest, b'?') {
        rest = &rest[..q];
    }
    if rest.first() != Some(&b'/') {
        if !scheme.is_empty() {
            // Opaque (rootless) path.
            return Ok(());
        }
        return Err("invalid URI for request".to_string());
    }
    if !scheme.is_empty() && rest.starts_with(b"//") {
        let authority = &rest[2..];
        let (authority, path) = match find(authority, b'/') {
            Some(i) => (&authority[..i], &authority[i..]),
            None => (authority, &authority[authority.len()..]),
        };
        parse_authority(scheme, authority)?;
        rest = path;
    }
    unescape(rest, Encoding::Path)
}
