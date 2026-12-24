//! The W3C Baggage propagator of `tracing.Propagators()`
//! (`component-base/tracing/utils.go`): a port of OpenTelemetry Go's
//! `propagation/baggage.go` (Extract / Inject) and `baggage/baggage.go`
//! (parsing, escaping and the W3C limits).

use axum::http::{HeaderMap, HeaderValue};
use std::collections::BTreeMap;

const BAGGAGE_HEADER: &str = "baggage";
const MAX_MEMBERS: usize = 64;
const MAX_BYTES_PER_BAGGAGE_STRING: usize = 8192;

/// A list-member's property: a key, with or without a value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Property {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Member {
    pub value: String,
    pub properties: Vec<Property>,
}

/// `baggage.Baggage`: the members by key. Go's map has no order; this one
/// writes them sorted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Baggage(BTreeMap<String, Member>);

/// `safeKeyCharset`: the RFC 7230 token characters.
fn is_key_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c)
}

/// `safeValueCharset`: visible ASCII but `"`, `,`, `;` and `\`.
fn is_value_char(c: u8) -> bool {
    c.is_ascii_graphic() && !matches!(c, b'"' | b',' | b';' | b'\\')
}

fn validate_key(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_key_char)
}

/// `valueEscape`: percent-encodes `%` and what a value may not hold.
fn value_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.bytes() {
        if c == b'%' || !is_value_char(c) {
            out.push_str(&format!("%{c:02X}"));
        } else {
            out.push(c as char);
        }
    }
    out
}

/// `url.PathUnescape`, then `replaceInvalidUTF8Sequences`: each byte that is
/// not part of valid UTF-8 becomes U+FFFD. A bad escape is a
/// `url.EscapeError`, which quotes at most its three bytes.
fn path_unescape(s: &str) -> Result<String, String> {
    let mut bytes = Vec::with_capacity(s.len());
    let mut rest = s.as_bytes();
    while let Some((&c, tail)) = rest.split_first() {
        if c != b'%' {
            bytes.push(c);
            rest = tail;
            continue;
        }
        let digit = |i: usize| tail.get(i).and_then(|&d| (d as char).to_digit(16));
        let (Some(hi), Some(lo)) = (digit(0), digit(1)) else {
            let escape = String::from_utf8_lossy(&rest[..rest.len().min(3)]);
            return Err(format!("invalid URL escape {escape:?}"));
        };
        bytes.push((hi * 16 + lo) as u8);
        rest = &tail[2..];
    }
    let mut out = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        out.push_str(chunk.valid());
        out.extend(chunk.invalid().iter().map(|_| char::REPLACEMENT_CHARACTER));
    }
    Ok(out)
}

/// `parseProperty`. An empty string is an empty property, which is never
/// written.
fn parse_property(s: &str) -> Result<Property, String> {
    if s.is_empty() {
        return Ok(Property::default());
    }
    parse_property_internal(s).ok_or_else(|| format!("invalid baggage list-member property: {s:?}"))
}

/// `parsePropertyInternal`.
fn parse_property_internal(s: &str) -> Option<Property> {
    let space = [' ', '\t'];
    let s = s.trim_start_matches(space);
    let key_end = s.bytes().position(|c| !is_key_char(c)).unwrap_or(s.len());
    if key_end == 0 {
        return None;
    }
    let (key, rest) = s.split_at(key_end);
    let rest = rest.trim_start_matches(space);
    if rest.is_empty() {
        return Some(Property {
            key: key.to_string(),
            value: None,
        });
    }
    let value = rest.strip_prefix('=')?.trim_start_matches(space);
    let value = value.trim_end_matches(space);
    if !value.bytes().all(is_value_char) {
        return None;
    }
    Some(Property {
        key: key.to_string(),
        value: Some(path_unescape(value).ok()?),
    })
}

/// `parseMember`.
fn parse_member(s: &str) -> Result<(String, Member), String> {
    let (key_value, properties) = match s.split_once(';') {
        Some((kv, p)) => (
            kv,
            p.split(';').map(parse_property).collect::<Result<_, _>>()?,
        ),
        None => (s, Vec::new()),
    };
    let Some((k, v)) = key_value.split_once('=') else {
        return Err(format!("invalid baggage list-member: {s:?}"));
    };
    let (key, raw) = (k.trim(), v.trim());
    if !validate_key(key) {
        return Err(format!("invalid key: {key:?}"));
    }
    if !raw.bytes().all(is_value_char) {
        return Err(format!("invalid value: {v:?}"));
    }
    let member = Member {
        value: path_unescape(raw).map_err(|e| format!("invalid value: {e}"))?,
        properties,
    };
    Ok((key.to_string(), member))
}

const TOO_MANY_MEMBERS: &str = "too many list-members in baggage-string";
const TOO_LARGE: &str = "baggage-string too large";

/// `errors.Join`: one message per line, `None` when there is none.
fn join_errors(errors: Vec<String>) -> Option<String> {
    (!errors.is_empty()).then(|| errors.join("\n"))
}

/// `Member.String`: empty for a key that cannot be written.
fn member_string(key: &str, member: &Member) -> String {
    if !validate_key(key) {
        return String::new();
    }
    let mut out = format!("{key}={}", value_escape(&member.value));
    if !member.properties.is_empty() {
        let properties: Vec<String> = member
            .properties
            .iter()
            .filter(|p| validate_key(&p.key))
            .map(|p| match &p.value {
                Some(v) => format!("{}={}", p.key, value_escape(v)),
                None => p.key.clone(),
            })
            .collect();
        out.push(';');
        out.push_str(&properties.join(";"));
    }
    out
}

impl Baggage {
    /// `baggage.Parse`: invalid members are skipped, and parsing stops at 64
    /// members or 8192 bytes. The partial result comes with an error that
    /// says what was left out.
    pub fn parse(s: &str) -> (Self, Option<String>) {
        let mut members: BTreeMap<String, Member> = BTreeMap::new();
        let mut sizes: BTreeMap<String, usize> = BTreeMap::new();
        let mut total = 0;
        let mut errors = Vec::new();
        if s.is_empty() {
            return (Self(members), None);
        }
        for member in s.split(',') {
            if members.len() >= MAX_MEMBERS {
                errors.push(TOO_MANY_MEMBERS.to_string());
                break;
            }
            let (key, member) = match parse_member(member) {
                Ok(parsed) => parsed,
                Err(e) => {
                    errors.push(e);
                    continue;
                }
            };
            let mut size = member_string(&key, &member).len();
            if !members.contains_key(&key) && !members.is_empty() {
                size += 1; // the comma, for new keys
            }
            let new_total = total - sizes.get(&key).copied().unwrap_or(0) + size;
            if new_total > MAX_BYTES_PER_BAGGAGE_STRING {
                errors.push(TOO_LARGE.to_string());
                break;
            }
            sizes.insert(key.clone(), size);
            members.insert(key, member);
            total = new_total;
        }
        (Self(members), join_errors(errors))
    }

    /// `baggage.New`: the later of two equal keys wins, and members beyond the
    /// limits are dropped and reported.
    fn new(members: Vec<(String, Member)>) -> (Self, Option<String>) {
        let mut all: BTreeMap<String, Member> = members.into_iter().collect();
        let mut errors = Vec::new();
        if all.len() > MAX_MEMBERS {
            errors.push(TOO_MANY_MEMBERS.to_string());
        }
        while all.len() > MAX_MEMBERS {
            all.pop_last();
        }
        let mut total = 0;
        all.retain(|key, member| {
            let size = member_string(key, member).len() + usize::from(total > 0);
            let keep = total + size <= MAX_BYTES_PER_BAGGAGE_STRING;
            if keep {
                total += size;
            } else {
                errors.push(format!("{TOO_LARGE}: {}", total + size));
            }
            keep
        });
        (Self(all), join_errors(errors))
    }

    /// `Baggage.Extract` over every `baggage` header (`extractMultiBaggage`);
    /// `None` when there is no member, so the context keeps what it had.
    ///
    /// Errors go where OpenTelemetry's default `ErrorHandler` sends them, the
    /// standard logger, which `component-base/logs` writes at klog info.
    pub fn extract(headers: &HeaderMap) -> Option<Self> {
        Self::extract_with(headers, |e| tracing::info!("{e}"))
    }

    /// `extract`, handing each error to `handle`.
    fn extract_with(headers: &HeaderMap, mut handle: impl FnMut(String)) -> Option<Self> {
        let mut members = Vec::new();
        for value in headers.get_all(BAGGAGE_HEADER) {
            let (current, error) = Self::parse(&String::from_utf8_lossy(value.as_bytes()));
            error.into_iter().for_each(&mut handle);
            members.extend(current.0);
            if members.len() >= MAX_MEMBERS {
                break;
            }
        }
        let (baggage, error) = Self::new(members);
        error.into_iter().for_each(handle);
        (!baggage.0.is_empty()).then_some(baggage)
    }

    /// `Baggage.Inject`: the header is set only when there is something to say.
    pub fn inject(&self, headers: &mut HeaderMap) {
        let value = self.to_header();
        if value.is_empty() {
            return;
        }
        if let Ok(v) = HeaderValue::from_str(&value) {
            headers.insert(BAGGAGE_HEADER, v);
        }
    }

    pub fn member(&self, key: &str) -> Option<&Member> {
        self.0.get(key)
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `Baggage.String`.
    pub fn to_header(&self) -> String {
        self.0
            .iter()
            .map(|(k, m)| member_string(k, m))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_members_properties_and_escapes() {
        let b = Baggage::parse(" k1 = a%20b%2Cc ;p1; p2 = v2 ,bad key=1,k2=,k3=%zz,noequals").0;
        assert_eq!(b.len(), 2);
        let k1 = b.member("k1").unwrap();
        assert_eq!(k1.value, "a b,c");
        assert_eq!(k1.properties[0].key, "p1");
        assert_eq!(k1.properties[1].value.as_deref(), Some("v2"));
        assert_eq!(b.member("k2").unwrap().value, "");
        assert_eq!(b.to_header(), "k1=a%20b%2Cc;p1;p2=v2,k2=");
    }

    #[test]
    fn invalid_utf8_is_replaced_byte_by_byte() {
        let b = Baggage::parse("k=%FF%FEx").0;
        assert_eq!(b.member("k").unwrap().value, "\u{fffd}\u{fffd}x");
    }

    #[test]
    fn the_last_duplicate_wins_and_the_limits_hold() {
        assert_eq!(Baggage::parse("a=1,a=2").0.to_header(), "a=2");
        let many: Vec<String> = (0..80).map(|i| format!("k{i}=v")).collect();
        assert_eq!(Baggage::parse(&many.join(",")).0.len(), MAX_MEMBERS);
        let big = format!("a={},b=1", "x".repeat(MAX_BYTES_PER_BAGGAGE_STRING - 2));
        assert_eq!(Baggage::parse(&big).0.len(), 1);
    }

    #[test]
    fn extract_reads_every_header_and_inject_writes_one() {
        let mut headers = HeaderMap::new();
        assert_eq!(Baggage::extract(&headers), None);
        headers.append(BAGGAGE_HEADER, HeaderValue::from_static("a=1"));
        headers.append(BAGGAGE_HEADER, HeaderValue::from_static("b=2"));
        let baggage = Baggage::extract(&headers).unwrap();
        let mut out = HeaderMap::new();
        baggage.inject(&mut out);
        assert_eq!(out[BAGGAGE_HEADER], "a=1,b=2");
        let mut empty = HeaderMap::new();
        Baggage::default().inject(&mut empty);
        assert!(empty.is_empty());
    }

    #[test]
    fn parse_reports_what_it_leaves_out() {
        let error = |s: &str| Baggage::parse(s).1;
        assert_eq!(error(""), None);
        assert_eq!(error("a=1;p"), None);
        for (input, want) in [
            ("noequals", r#"invalid baggage list-member: "noequals""#),
            ("bad key=1", r#"invalid key: "bad key""#),
            ("k= a b", r#"invalid value: " a b""#),
            ("k=%zz9", r#"invalid value: invalid URL escape "%zz""#),
            ("k=%a", r#"invalid value: invalid URL escape "%a""#),
            ("k=1;=v", r#"invalid baggage list-member property: "=v""#),
            (
                "k=1;p=%q",
                r#"invalid baggage list-member property: "p=%q""#,
            ),
            ("a=1,", r#"invalid baggage list-member: """#),
        ] {
            assert_eq!(error(input).as_deref(), Some(want), "{input}");
        }
        assert_eq!(
            error("x,a=1,y").unwrap(),
            "invalid baggage list-member: \"x\"\ninvalid baggage list-member: \"y\""
        );
        let many: Vec<String> = (0..65).map(|i| format!("k{i}=v")).collect();
        assert_eq!(error(&many.join(",")).as_deref(), Some(TOO_MANY_MEMBERS));
        let big = format!("a={}", "x".repeat(MAX_BYTES_PER_BAGGAGE_STRING));
        assert_eq!(error(&big).as_deref(), Some(TOO_LARGE));
    }

    #[test]
    fn extract_hands_every_error_to_the_handler() {
        let extract = |values: &[String]| {
            let mut headers = HeaderMap::new();
            for v in values {
                headers.append(BAGGAGE_HEADER, v.parse().unwrap());
            }
            let mut errors = Vec::new();
            let baggage = Baggage::extract_with(&headers, |e| errors.push(e));
            (baggage, errors)
        };
        // A header with nothing valid is still reported.
        let (baggage, errors) = extract(&["x".to_string(), "y".to_string()]);
        assert_eq!(baggage, None);
        assert_eq!(errors.len(), 2);
        // `New` reports the limits the headers break only together.
        let half = "x".repeat(MAX_BYTES_PER_BAGGAGE_STRING / 2);
        let (baggage, errors) = extract(&[format!("a={half}"), format!("b={half}")]);
        assert_eq!(baggage.unwrap().len(), 1);
        assert_eq!(errors, [format!("{TOO_LARGE}: 8197")]);
        let header = |from: usize| {
            let members: Vec<String> = (from..from + 40).map(|i| format!("k{i}=v")).collect();
            members.join(",")
        };
        let (baggage, errors) = extract(&[header(0), header(40)]);
        assert_eq!(baggage.unwrap().len(), MAX_MEMBERS);
        assert_eq!(errors, [TOO_MANY_MEMBERS]);
    }
}
