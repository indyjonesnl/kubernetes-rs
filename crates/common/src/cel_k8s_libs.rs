//! The CEL `kubernetes.quantity` and `kubernetes.urls` libraries.
//!
//! Ported from `staging/src/k8s.io/apiserver/pkg/cel/library/quantity.go`
//! (`quantityLibraryDecls`, the bindings) and `library/urls.go`
//! (`urlLibraryDecls`, `stringToUrl`, ...), with the value types from
//! `apiserver/pkg/cel/types.go` (`Quantity`, `URL`). The URL parsing is a port
//! of Go's `net/url` (`Parse`, `ParseRequestURI`, `EscapedPath`, `Hostname`,
//! `Port`, `Query`), because the WHATWG parser behind the `url` crate accepts
//! and normalises different inputs.
//!
//! The values are `cel::Value::Opaque`; the functions are registered on every
//! context (`cel_struct::context_with`) and only act on values of their type.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use cel::extractors::This;
use cel::objects::{Key, Opaque};
use cel::{Context, ExecutionError, Value};

use crate::quantity::{Format, Quantity};

const QUANTITY_TYPE: &str = "kubernetes.Quantity";
const URL_TYPE: &str = "kubernetes.URL";

type R = Result<Value, ExecutionError>;

/// `apiservercel.Quantity`: equal when `Cmp == 0`.
#[derive(Clone, Debug)]
struct QuantityVal(Quantity, bool);

impl PartialEq for QuantityVal {
    fn eq(&self, other: &Self) -> bool {
        self.0.cmp_value(&other.0) == std::cmp::Ordering::Equal
    }
}
impl Eq for QuantityVal {}
impl Opaque for QuantityVal {
    fn runtime_type_name(&self) -> &str {
        QUANTITY_TYPE
    }
}

/// `apiservercel.URL`: compared by its parsed fields.
#[derive(Clone, Debug, PartialEq, Eq)]
struct UrlVal(GoUrl);

impl Opaque for UrlVal {
    fn runtime_type_name(&self) -> &str {
        URL_TYPE
    }
}

fn opaque<T: Opaque>(v: T) -> Value {
    Value::Opaque(Arc::new(v))
}

fn downcast<T: Opaque>(v: &Value) -> Option<&T> {
    match v {
        Value::Opaque(o) => o.downcast_ref::<T>(),
        _ => None,
    }
}

fn no_such_overload(name: &str) -> ExecutionError {
    ExecutionError::no_such_overload(name, Vec::new())
}

fn fail(function: &str, msg: impl Into<String>) -> ExecutionError {
    ExecutionError::function_error(function, msg.into())
}

/// `Quantity.AsApproximateFloat64`.
fn as_approximate_float(q: &Quantity) -> f64 {
    (q.mantissa as f64) * 10f64.powi(q.scale)
}

fn quantity_arg<'a>(v: &'a Value, name: &str) -> Result<&'a QuantityVal, ExecutionError> {
    downcast::<QuantityVal>(v).ok_or_else(|| no_such_overload(name))
}

fn url_arg<'a>(v: &'a Value, name: &str) -> Result<&'a GoUrl, ExecutionError> {
    downcast::<UrlVal>(v)
        .map(|u| &u.0)
        .ok_or_else(|| no_such_overload(name))
}

fn string_value(s: String) -> Value {
    Value::String(Arc::new(s))
}

/// Register both libraries' functions (`quantityLibraryDecls`,
/// `urlLibraryDecls`).
pub fn register(ctx: &mut Context<'_, '_>) {
    use crate::cel_struct::add_function;

    // --- kubernetes.quantity (quantity.go:150-190, bindings :200-386)
    add_function(ctx, "quantity", |s: Arc<String>| -> R {
        match Quantity::parse_go(&s) {
            Ok((q, i)) => Ok(opaque(QuantityVal(q, i))),
            Err(e) => Err(fail("quantity", e.to_string())),
        }
    });
    add_function(ctx, "isQuantity", |s: Arc<String>| -> R {
        Ok(Value::Bool(Quantity::parse(&s).is_ok()))
    });
    // `sign` is a plain (non-member) overload upstream: `sign(q)`.
    add_function(ctx, "sign", |q: Value| -> R {
        let q = quantity_arg(&q, "sign")?;
        Ok(Value::Int(match q.0.mantissa.signum() {
            1 => 1,
            -1 => -1,
            _ => 0,
        }))
    });
    add_function(
        ctx,
        "isGreaterThan",
        |This(this): This<Value>, other: Value| -> R {
            let a = quantity_arg(&this, "isGreaterThan")?;
            let b = quantity_arg(&other, "isGreaterThan")?;
            Ok(Value::Bool(
                a.0.cmp_value(&b.0) == std::cmp::Ordering::Greater,
            ))
        },
    );
    add_function(
        ctx,
        "isLessThan",
        |This(this): This<Value>, other: Value| -> R {
            let a = quantity_arg(&this, "isLessThan")?;
            let b = quantity_arg(&other, "isLessThan")?;
            Ok(Value::Bool(a.0.cmp_value(&b.0) == std::cmp::Ordering::Less))
        },
    );
    add_function(
        ctx,
        "compareTo",
        |This(this): This<Value>, other: Value| -> R {
            let a = quantity_arg(&this, "compareTo")?;
            let b = quantity_arg(&other, "compareTo")?;
            Ok(Value::Int(a.0.cmp_value(&b.0) as i64))
        },
    );
    add_function(ctx, "asApproximateFloat", |This(this): This<Value>| -> R {
        let q = quantity_arg(&this, "asApproximateFloat")?;
        Ok(Value::Float(as_approximate_float(&q.0)))
    });
    add_function(ctx, "asInteger", |This(this): This<Value>| -> R {
        let q = quantity_arg(&this, "asInteger")?;
        match q.0.as_int64(q.1) {
            Some(v) => Ok(Value::Int(v)),
            None => Err(fail("asInteger", "cannot convert value to integer")),
        }
    });
    add_function(ctx, "isInteger", |This(this): This<Value>| -> R {
        let q = quantity_arg(&this, "isInteger")?;
        Ok(Value::Bool(q.0.as_int64(q.1).is_some()))
    });
    // `add` / `sub`: (Quantity) and (int) overloads, applied to a copy.
    fn combine(
        name: &str,
        this: &Value,
        other: &Value,
        f: impl Fn(&Quantity, &Quantity) -> Option<Quantity>,
    ) -> R {
        let a = quantity_arg(this, name)?;
        let b = match other {
            Value::Int(i) => QuantityVal(Quantity::from_value(*i, Format::DecimalExponent), true),
            v => quantity_arg(v, name)?.clone(),
        };
        let q = f(&a.0, &b.0).ok_or_else(|| fail(name, "quantity overflow"))?;
        // `int64Amount.Add` keeps the int64 form unless it overflows
        // (`amount.go:42-76`); any `inf.Dec` operand makes the sum a Dec.
        let int64 = a.1 && b.1 && i64::try_from(q.mantissa).is_ok();
        Ok(opaque(QuantityVal(q, int64)))
    }
    add_function(ctx, "add", |This(this): This<Value>, other: Value| -> R {
        combine("add", &this, &other, Quantity::add)
    });
    add_function(ctx, "sub", |This(this): This<Value>, other: Value| -> R {
        combine("sub", &this, &other, Quantity::sub)
    });

    // --- kubernetes.urls (urls.go:60-100, bindings :105-248)
    add_function(ctx, "url", |s: Arc<String>| -> R {
        // `ParseRequestURI` gates the conversion; `Parse` builds the value
        // (it keeps a fragment out of the path and query).
        if let Err(e) = parse_url(&s, true) {
            return Err(fail(
                "url",
                format!("URL parse error during conversion from string: {e}"),
            ));
        }
        match parse_url(&s, false) {
            Ok(u) => Ok(opaque(UrlVal(u))),
            Err(e) => Err(fail(
                "url",
                format!("URL parse error during conversion from string: {e}"),
            )),
        }
    });
    add_function(ctx, "isURL", |s: Arc<String>| -> R {
        Ok(Value::Bool(parse_url(&s, true).is_ok()))
    });
    add_function(ctx, "getScheme", |This(this): This<Value>| -> R {
        Ok(string_value(url_arg(&this, "getScheme")?.scheme.clone()))
    });
    add_function(ctx, "getHost", |This(this): This<Value>| -> R {
        Ok(string_value(url_arg(&this, "getHost")?.host.clone()))
    });
    add_function(ctx, "getHostname", |This(this): This<Value>| -> R {
        let (host, _) = split_host_port(&url_arg(&this, "getHostname")?.host);
        Ok(string_value(host))
    });
    add_function(ctx, "getPort", |This(this): This<Value>| -> R {
        let (_, port) = split_host_port(&url_arg(&this, "getPort")?.host);
        Ok(string_value(port))
    });
    add_function(ctx, "getEscapedPath", |This(this): This<Value>| -> R {
        Ok(string_value(
            url_arg(&this, "getEscapedPath")?.escaped_path(),
        ))
    });
    add_function(ctx, "getQuery", |This(this): This<Value>| -> R {
        let u = url_arg(&this, "getQuery")?;
        let mut m: HashMap<Key, Value> = HashMap::new();
        for (k, vs) in parse_query(&u.raw_query) {
            let list = vs.into_iter().map(string_value).collect::<Vec<_>>();
            m.insert(Key::String(Arc::new(k)), Value::List(Arc::new(list)));
        }
        Ok(Value::Map(cel::objects::Map { map: Arc::new(m) }))
    });
}

// ---------------------------------------------------------------------------
// Go net/url
// ---------------------------------------------------------------------------

/// The fields of Go's `url.URL` that the library reads.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct GoUrl {
    scheme: String,
    opaque: String,
    host: String,
    path: String,
    raw_path: String,
    raw_query: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Path,
    Host,
    Zone,
    UserPassword,
    QueryComponent,
    Fragment,
}

/// `url.Error` text: `parse "<url>": <err>` (`op` is always `parse`).
struct UrlError(String);

impl fmt::Display for UrlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Go's `strconv.Quote` for the subset a URL can carry.
fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32))
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn url_err(raw: &str, msg: impl AsRef<str>) -> UrlError {
    UrlError(format!("parse {}: {}", go_quote(raw), msg.as_ref()))
}

/// `shouldEscape` (`net/url/url.go`).
fn should_escape(c: u8, mode: Mode) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    if matches!(mode, Mode::Host | Mode::Zone) {
        // §3.2.2 sub-delims plus ':', '[', ']' and the host-invalid '<', '>', '"'.
        if b"!$&'()*+,;=:[]<>\"".contains(&c) {
            return false;
        }
    }
    match c {
        b'-' | b'_' | b'.' | b'~' => return false,
        b'$' | b'&' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?' | b'@' => match mode {
            Mode::Path => return c == b'?',
            Mode::UserPassword => return matches!(c, b'@' | b'/' | b'?' | b':'),
            Mode::QueryComponent => return true,
            Mode::Fragment => return false,
            _ => {}
        },
        _ => {}
    }
    // Fragments additionally leave `!()*` unescaped.
    !(mode == Mode::Fragment && matches!(c, b'!' | b'(' | b')' | b'*'))
}

fn unhex(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// `unescape` (`net/url/url.go`). The error is Go's `EscapeError` /
/// `InvalidHostError` text.
fn unescape(s: &str, mode: Mode) -> Result<String, String> {
    let b = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let h1 = b.get(i + 1).copied().and_then(unhex);
                let h2 = b.get(i + 2).copied().and_then(unhex);
                let (Some(h1), Some(h2)) = (h1, h2) else {
                    let end = (i + 3).min(b.len());
                    return Err(format!(
                        "invalid URL escape {}",
                        go_quote(&String::from_utf8_lossy(&b[i..end]))
                    ));
                };
                // Host: percent-encoding is only allowed for non-ASCII bytes
                // (RFC 3986 §3.2.2) and for "%25" (the zone separator).
                if mode == Mode::Host && h1 < 8 && &b[i..i + 3] != b"%25" {
                    return Err(format!(
                        "invalid URL escape {}",
                        go_quote(&String::from_utf8_lossy(&b[i..i + 3]))
                    ));
                }
                out.push((h1 << 4) | h2);
                i += 3;
            }
            b'+' if mode == Mode::QueryComponent => {
                out.push(b' ');
                i += 1;
            }
            c => {
                if matches!(mode, Mode::Host | Mode::Zone) && c < 0x80 && should_escape(c, mode) {
                    return Err(format!(
                        "invalid character {} in host name",
                        go_quote(&(c as char).to_string())
                    ));
                }
                out.push(c);
                i += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// `escape` (`net/url/url.go`).
fn escape(s: &str, mode: Mode) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        if should_escape(c, mode) {
            out.push_str(&format!("%{c:02X}"));
        } else {
            out.push(c as char);
        }
    }
    out
}

/// `validEncoded` (`net/url/url.go`).
fn valid_encoded(s: &str, mode: Mode) -> bool {
    for &c in s.as_bytes() {
        match c {
            b'!' | b'$' | b'&' | b'\'' | b'(' | b')' | b'*' | b'+' | b',' | b';' | b'=' | b':'
            | b'@' | b'[' | b']' | b'%' => {}
            c => {
                if should_escape(c, mode) {
                    return false;
                }
            }
        }
    }
    true
}

fn valid_optional_port(port: &str) -> bool {
    if port.is_empty() {
        return true;
    }
    let Some(rest) = port.strip_prefix(':') else {
        return false;
    };
    rest.bytes().all(|b| b.is_ascii_digit())
}

/// `splitHostPort` (`net/url/url.go`).
fn split_host_port(host_port: &str) -> (String, String) {
    let mut host = host_port.to_string();
    let mut port = String::new();
    if let Some(colon) = host_port.rfind(':') {
        if valid_optional_port(&host_port[colon..]) {
            host = host_port[..colon].to_string();
            port = host_port[colon + 1..].to_string();
        }
    }
    if host.starts_with('[') && host.ends_with(']') && host.len() >= 2 {
        host = host[1..host.len() - 1].to_string();
    }
    (host, port)
}

/// `getScheme`: `(scheme, rest)`; an error is "missing protocol scheme".
fn get_scheme(raw: &str) -> Result<(String, String), String> {
    for (i, c) in raw.char_indices() {
        match c {
            'a'..='z' | 'A'..='Z' => {}
            '0'..='9' | '+' | '-' | '.' => {
                if i == 0 {
                    return Ok((String::new(), raw.to_string()));
                }
            }
            ':' => {
                if i == 0 {
                    return Err("missing protocol scheme".to_string());
                }
                return Ok((raw[..i].to_string(), raw[i + 1..].to_string()));
            }
            _ => return Ok((String::new(), raw.to_string())),
        }
    }
    Ok((String::new(), raw.to_string()))
}

/// `parseHost`.
fn parse_host(host: &str) -> Result<String, String> {
    if host.starts_with('[') {
        let Some(i) = host.rfind(']') else {
            return Err("missing ']' in host".to_string());
        };
        let colon_port = &host[i + 1..];
        if !valid_optional_port(colon_port) {
            return Err(format!("invalid port {} after host", go_quote(colon_port)));
        }
        // A zone is introduced by "%25"; the part after it is unescaped as a zone.
        if let Some(zone) = host[..i].find("%25") {
            let h1 = unescape(&host[..zone], Mode::Host)?;
            let h2 = unescape(&host[zone..i], Mode::Zone)?;
            let h3 = unescape(&host[i..], Mode::Host)?;
            return Ok(format!("{h1}{h2}{h3}"));
        }
    } else if let Some(i) = host.rfind(':') {
        let colon_port = &host[i..];
        if !valid_optional_port(colon_port) {
            return Err(format!("invalid port {} after host", go_quote(colon_port)));
        }
    }
    unescape(host, Mode::Host)
}

/// `validUserinfo`.
fn valid_userinfo(s: &str) -> bool {
    s.bytes().all(|r| {
        r.is_ascii_alphanumeric()
            || matches!(
                r,
                b'-' | b'.'
                    | b'_'
                    | b':'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b'%'
                    | b'@'
            )
    })
}

/// `parseAuthority`: the host (the user info is validated, not kept).
fn parse_authority(authority: &str) -> Result<String, String> {
    let Some(i) = authority.rfind('@') else {
        return parse_host(authority);
    };
    let host = parse_host(&authority[i + 1..])?;
    let userinfo = &authority[..i];
    if !valid_userinfo(userinfo) {
        return Err("net/url: invalid userinfo".to_string());
    }
    if !userinfo.contains(':') {
        unescape(userinfo, Mode::UserPassword)?;
    } else {
        let (u, p) = userinfo.split_once(':').unwrap_or((userinfo, ""));
        unescape(u, Mode::UserPassword)?;
        unescape(p, Mode::UserPassword)?;
    }
    Ok(host)
}

/// `url.ParseRequestURI` validity, as `govalidator.IsRequestURI` uses it for
/// the `uri` format.
pub(crate) fn parse_request_uri_ok(raw: &str) -> bool {
    parse_url(raw, true).is_ok()
}

/// `Parse` (`via_request == false`, a fragment is cut first) and
/// `ParseRequestURI` (`via_request == true`).
fn parse_url(raw: &str, via_request: bool) -> Result<GoUrl, UrlError> {
    let (u, _frag) = if via_request {
        (raw, None)
    } else {
        match raw.split_once('#') {
            Some((u, f)) => (u, Some(f)),
            None => (raw, None),
        }
    };
    parse_inner(u, via_request).map_err(|e| url_err(raw, e))
}

fn parse_inner(raw: &str, via_request: bool) -> Result<GoUrl, String> {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("net/url: invalid control character in URL".to_string());
    }
    if raw.is_empty() && via_request {
        return Err("empty url".to_string());
    }
    let mut url = GoUrl::default();
    if raw == "*" {
        url.path = "*".to_string();
        return Ok(url);
    }
    let (scheme, mut rest) = get_scheme(raw)?;
    url.scheme = scheme.to_ascii_lowercase();
    if rest.ends_with('?') && rest.matches('?').count() == 1 {
        rest.pop();
    } else if let Some((r, q)) = rest.split_once('?') {
        url.raw_query = q.to_string();
        rest = r.to_string();
    }
    if !rest.starts_with('/') {
        if !url.scheme.is_empty() {
            url.opaque = rest;
            return Ok(url);
        }
        if via_request {
            return Err("invalid URI for request".to_string());
        }
        let segment = rest.split('/').next().unwrap_or("");
        if segment.contains(':') {
            return Err("first path segment in URL cannot contain colon".to_string());
        }
    }
    if (!url.scheme.is_empty() || (!via_request && !rest.starts_with("///")))
        && rest.starts_with("//")
    {
        let after = &rest[2..];
        let (authority, remainder) = match after.find('/') {
            Some(i) => (&after[..i], &after[i..]),
            None => (after, ""),
        };
        url.host = parse_authority(authority)?;
        rest = remainder.to_string();
    }
    // setPath
    let path = unescape(&rest, Mode::Path)?;
    let escp = escape(&path, Mode::Path);
    url.raw_path = if rest == escp { String::new() } else { rest };
    url.path = path;
    Ok(url)
}

impl GoUrl {
    /// `URL.EscapedPath`.
    fn escaped_path(&self) -> String {
        if !self.raw_path.is_empty() && valid_encoded(&self.raw_path, Mode::Path) {
            if let Ok(p) = unescape(&self.raw_path, Mode::Path) {
                if p == self.path {
                    return self.raw_path.clone();
                }
            }
        }
        if self.path == "*" {
            return "*".to_string();
        }
        escape(&self.path, Mode::Path)
    }
}

/// `url.ParseQuery`, errors dropped as `URL.Query` does.
fn parse_query(query: &str) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for pair in query.split('&') {
        if pair.contains(';') || pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let (Ok(k), Ok(v)) = (
            unescape(k, Mode::QueryComponent),
            unescape(v, Mode::QueryComponent),
        ) else {
            continue;
        };
        match out.iter_mut().find(|(key, _)| *key == k) {
            Some((_, vs)) => vs.push(v),
            None => out.push((k, vec![v])),
        }
    }
    out
}
