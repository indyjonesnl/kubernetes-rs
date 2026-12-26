//! KYAML, the explicit subset of YAML of `-o kyaml`: port of
//! `sigs.k8s.io/yaml/kyaml` (`kyaml.go`) as `KYAMLPrinter`
//! (cli-runtime/pkg/printers/kyaml.go) drives it, over the JSON form of an
//! object. JSON carries no comments or aliases, so those paths are left out.
//!
//! `json.Marshal` writes a typed object in Go field order and an unstructured
//! one (a map) in key order; the printer keeps whichever it is given. A
//! `Value` is always in key order, so [`to_kyaml_typed`] restores the former
//! from `go_field_order.json` (`scripts/gen-go-field-order.py`).

use std::collections::HashMap;
use std::sync::LazyLock;

use anyhow::{bail, Result};
use chrono::NaiveDate;
use kubernetes_rs_common::go_json;
use regex::Regex;
use serde_json::Value;

static SEXAGESIMAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[+-]?[1-9][0-9_]*(:[0-5]?[0-9])+(\.[0-9_]*)?$").expect("valid regex")
});
static HEX_FLOAT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[+-]?0[xX]([0-9a-fA-F]+(\.[0-9a-fA-F]*)?|\.[0-9a-fA-F]+)[pP][+-]?[0-9]+$")
        .expect("valid regex")
});
/// The `allowedTimestampFormats`: date, optionally a time after `T`/`t` with a
/// zone, or after a space without one.
static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"^([0-9]{4})-([0-9]{1,2})-([0-9]{1,2})",
        r"(?:(?:[Tt]([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,][0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2}))",
        r"|(?: ([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})(?:[.,][0-9]+)?))?$",
    ))
    .expect("valid regex")
});
/// `unicode.IsLetter || unicode.IsNumber`.
static LETTER_OR_NUMBER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[\p{L}\p{N}]$").expect("valid regex"));
/// `unicode.IsPrint`: `PrintRanges = {L, M, N, P, S}` plus ASCII space only.
/// Not `Zs`: that is `IsGraphic` (Go unicode/graphic.go).
static PRINTABLE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[\p{L}\p{M}\p{N}\p{P}\p{S} ]$").expect("valid regex"));

#[derive(serde::Deserialize)]
struct FieldOrder {
    /// `apiVersion/kind` to definition.
    gvk: HashMap<String, String>,
    /// Definition to `(JSON name, definition of the field or "")`, as
    /// `definition` of [`render_node`].
    defs: HashMap<String, Vec<(String, String)>>,
}

static FIELD_ORDER: LazyLock<FieldOrder> = LazyLock::new(|| {
    serde_json::from_str(include_str!("go_field_order.json")).expect("valid generated table")
});

const FOLD: &str = "\\\n";

/// `Encoder.FromObject` of an unstructured object: one document, with the
/// `---` header and a trailing newline.
pub fn to_kyaml(value: &Value) -> Result<String> {
    document(value, "")
}

/// `Encoder.FromObject` of a typed object, fields in Go declaration order. A
/// kind without a Go struct in the table is printed as unstructured.
pub fn to_kyaml_typed(value: &Value) -> Result<String> {
    let text = |key: &str| value.get(key).and_then(Value::as_str).unwrap_or_default();
    let gvk = format!("{}/{}", text("apiVersion"), text("kind"));
    let definition = FIELD_ORDER.gvk.get(&gvk).map_or("", String::as_str);
    document(value, definition)
}

/// [`to_kyaml_typed`] for a Go type that is decoded into whatever kind the
/// input names, so the type, not the object, gives the definition.
pub fn to_kyaml_as(value: &Value, definition: &str) -> Result<String> {
    document(value, definition)
}

fn document(value: &Value, definition: &str) -> Result<String> {
    Ok(format!("---\n{}\n", render(value, definition, false)?))
}

/// `Encoder.Marshal` of an unstructured object: no `---` header and no final
/// newline. `compact` is `Encoder.Compact`, everything on one line;
/// `KYAMLPrinter` leaves it off.
pub fn marshal(value: &Value, compact: bool) -> Result<String> {
    render(value, "", compact)
}

fn render(value: &Value, definition: &str, compact: bool) -> Result<String> {
    // json.Marshal, then the YAML parser reads that JSON back.
    let value = yaml_read(value)?;
    let mut out = String::new();
    render_node(&value, definition, 0, compact, &mut out);
    Ok(out)
}

/// The strings of `value` as go.yaml.in/yaml/v3 reads them from Go's JSON.
/// `json.Marshal` leaves DEL, the C1 controls and U+FFFE/F raw, which the
/// reader refuses (readerc.go), except NEL, which is a line break to it and is
/// folded.
fn yaml_read(value: &Value) -> Result<Value> {
    Ok(match value {
        Value::String(s) => Value::String(read_scalar(s)?),
        Value::Array(items) => Value::Array(items.iter().map(yaml_read).collect::<Result<_>>()?),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| Ok((read_scalar(k)?, yaml_read(v)?)))
                .collect::<Result<_>>()?,
        ),
        other => other.clone(),
    })
}

fn read_scalar(s: &str) -> Result<String> {
    if s.chars()
        .any(|c| matches!(c, '\u{7f}'..='\u{84}' | '\u{86}'..='\u{9f}' | '\u{fffe}' | '\u{ffff}'))
    {
        bail!("error decoding: yaml: control characters are not allowed");
    }
    Ok(fold_nel(s))
}

/// Line folding in a double quoted scalar (scannerc.go): the spaces around a
/// run of breaks go, one break becomes a space and `n` become `n - 1`
/// newlines.
fn fold_nel(s: &str) -> String {
    let mut parts = s.split('\u{85}').peekable();
    let mut out = parts.next().unwrap_or_default().to_string();
    let mut breaks = 0;
    while let Some(part) = parts.next() {
        breaks += 1;
        let mut part = part.trim_start_matches(' ');
        if parts.peek().is_some() {
            part = part.trim_end_matches(' ');
            if part.is_empty() {
                continue;
            }
        }
        out.truncate(out.trim_end_matches(' ').len());
        if breaks == 1 {
            out.push(' ');
        } else {
            out.push_str(&"\n".repeat(breaks - 1));
        }
        out.push_str(part);
        breaks = 0;
    }
    out
}

/// `definition` names the Go struct of `value` (or of its elements), after a
/// `*` that of the values of a map; "" for scalars, other maps and unstructured
/// content.
fn render_node(value: &Value, definition: &str, indent: usize, compact: bool, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        // As `json.Marshal` wrote it (`floatEncoder`): 1.0 is `1`.
        Value::Number(_) => out.push_str(&go_json::marshal(value)),
        Value::String(s) => render_string(s, indent + 1, false, compact, out),
        Value::Array(items) => render_sequence(items, definition, indent, compact, out),
        Value::Object(map) => {
            // A map of structs: every value has the definition after the `*`.
            let element = definition.strip_prefix('*').unwrap_or_default();
            let fields = FIELD_ORDER.defs.get(definition);
            let declared = fields.into_iter().flatten().filter_map(|(name, child)| {
                map.get_key_value(name)
                    .map(|(key, value)| (key, value, child.as_str()))
            });
            // A map or unstructured content, in key order. A struct has only
            // its declared fields: decoding into the Go type drops unknown ones
            // (`UniversalDecoder`, apimachinery serializer/json/json.go
            // `unmarshal`, which only reports them when strict).
            let others = map
                .iter()
                .filter(|_| fields.is_none())
                .map(|(key, value)| (key, value, element));
            let entries: Vec<_> = declared.chain(others).collect();
            if entries.is_empty() {
                out.push_str("{}");
                return;
            }
            // Keys are lazily quoted and always on one line.
            if compact {
                // `renderCompactMapping`.
                out.push('{');
                for (i, (key, value, child)) in entries.into_iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    render_string(key, 0, true, true, out);
                    out.push_str(": ");
                    render_node(value, child, 0, compact, out);
                }
                out.push('}');
                return;
            }
            out.push_str("{\n");
            for (key, value, child) in entries {
                write_indent(indent + 1, out);
                render_string(key, indent + 1, true, true, out);
                out.push_str(": ");
                render_node(value, child, indent + 1, compact, out);
                out.push_str(",\n");
            }
            write_indent(indent, out);
            out.push('}');
        }
    }
}

fn render_sequence(
    items: &[Value],
    definition: &str,
    indent: usize,
    compact: bool,
    out: &mut String,
) {
    if items.is_empty() {
        out.push_str("[]");
        return;
    }
    if compact {
        // `renderCompactSequence`.
        out.push('[');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            render_node(item, definition, 0, compact, out);
        }
        out.push(']');
        return;
    }
    // Sequences of only maps and sequences cuddle their brackets.
    if items.iter().all(|v| v.is_object() || v.is_array()) {
        out.push('[');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            render_node(item, definition, indent, compact, out);
        }
        out.push(']');
        return;
    }
    out.push_str("[\n");
    write_indent(indent, out);
    for item in items {
        write_indent(1, out);
        render_node(item, definition, indent + 1, compact, out);
        out.push_str(",\n");
        write_indent(indent, out);
    }
    out.push(']');
}

/// `writeIndent`: `const indentString = "  "`, two spaces per level
/// (vendor/sigs.k8s.io/yaml/kyaml/kyaml.go:800, release-1.35).
fn write_indent(level: usize, out: &mut String) {
    for _ in 0..level {
        out.push_str("  ");
    }
}

/// `renderString`; `lazy` (`flagLazyQuote`, mapping keys) quotes only when
/// needed, `compact` (`flagCompact`) keeps it on one line.
fn render_string(val: &str, indent: usize, lazy: bool, compact: bool, out: &mut String) {
    let multi = val.contains('\n');
    if lazy && !multi && !needs_quotes(val) {
        out.push_str(val);
        return;
    }
    let folded = multi && !compact;
    let mut buf = String::from("\"");
    if folded {
        buf.push_str(FOLD);
    }
    for r in val.chars() {
        append_escaped_rune(r, indent, compact, &mut buf);
    }
    if folded {
        if !buf.ends_with('\n') {
            buf.push_str(FOLD);
        }
        write_indent(indent, &mut buf);
    }
    buf.push('"');
    out.push_str(&buf);
}

fn append_escaped_rune(r: char, indent: usize, compact: bool, buf: &mut String) {
    if buf.ends_with('\n') {
        write_indent(indent, buf);
        // Leading whitespace of a source line is escaped to survive; other
        // lines get one space so they stay vertically aligned.
        buf.push(if r.is_whitespace() && r != '\n' {
            '\\'
        } else {
            ' '
        });
    }
    match r {
        '\n' => {
            buf.push_str("\\n");
            if !compact {
                buf.push_str(FOLD);
            }
        }
        // `compactEscapeMap` and `regularEscapeMap` (kyaml.go): the latter
        // keeps a literal tab. These override the tab case of the switch in
        // `appendEscapedRune`; `TestRenderStringEscapes` pins both.
        '\t' => buf.push_str(if compact { "\\t" } else { "\t" }),
        '"' | '\\' => {
            buf.push('\\');
            buf.push(r);
        }
        _ if PRINTABLE.is_match(r.encode_utf8(&mut [0; 4])) => buf.push(r),
        '\x07' => buf.push_str("\\a"),
        '\x08' => buf.push_str("\\b"),
        '\x0c' => buf.push_str("\\f"),
        '\r' => buf.push_str("\\r"),
        '\x0b' => buf.push_str("\\v"),
        '\0' => buf.push_str("\\0"),
        '\x1b' => buf.push_str("\\e"),
        '\u{85}' => buf.push_str("\\N"),
        '\u{a0}' => buf.push_str("\\_"),
        '\u{2028}' => buf.push_str("\\L"),
        '\u{2029}' => buf.push_str("\\P"),
        _ => {
            let code = u32::from(r);
            let escaped = if code < 0x20 || code == 0x7f {
                format!("\\x{code:02x}")
            } else if code < 0x1_0000 {
                format!("\\u{code:04x}")
            } else {
                format!("\\U{code:08x}")
            };
            buf.push_str(&escaped);
        }
    }
}

fn needs_quotes(s: &str) -> bool {
    if s.is_empty() || is_type_ambiguous(s) {
        return true;
    }
    let count = s.chars().count();
    !s.chars().enumerate().all(|(i, r)| {
        LETTER_OR_NUMBER.is_match(r.encode_utf8(&mut [0; 4]))
            || r == '_'
            || (i > 0 && i + 1 < count && matches!(r, '-' | '.' | '/'))
    })
}

/// Whether a YAML parser might read the unquoted string as another type.
fn is_type_ambiguous(s: &str) -> bool {
    let lower = s.to_lowercase();
    if s.len() <= 5
        && matches!(
            lower.as_str(),
            "null" | "~" | "" | "true" | "y" | "yes" | "on" | "false" | "n" | "no" | "off"
        )
    {
        return true;
    }
    // `strconv.ParseBool`.
    if matches!(
        s,
        "1" | "t" | "T" | "TRUE" | "true" | "True" | "0" | "f" | "F" | "FALSE" | "false" | "False"
    ) {
        return true;
    }
    let number = s.replace('_', "");
    if parses_as_int(&number) || parses_as_float(&number) || SEXAGESIMAL.is_match(s) {
        return true;
    }
    if s.len() <= 5 && matches!(lower.as_str(), ".inf" | "-.inf" | "+.inf" | ".nan") {
        return true;
    }
    is_timestamp(s)
}

/// `strconv.ParseInt(s, 0, 64)` succeeds.
fn parses_as_int(s: &str) -> bool {
    let (sign, rest) = match s.as_bytes().first() {
        Some(b'+' | b'-') => s.split_at(1),
        _ => ("", s),
    };
    let lower = rest.to_ascii_lowercase();
    let (radix, digits) = match lower.get(..2) {
        Some("0x") => (16, &lower[2..]),
        Some("0o") => (8, &lower[2..]),
        Some("0b") => (2, &lower[2..]),
        _ if lower.len() > 1 && lower.starts_with('0') => (8, &lower[1..]),
        _ => (10, lower.as_str()),
    };
    !digits.starts_with(['+', '-'])
        && i64::from_str_radix(&format!("{sign}{digits}"), radix).is_ok()
}

/// `strconv.ParseFloat(s, 64)` succeeds; an out of range value is an error.
fn parses_as_float(s: &str) -> bool {
    if HEX_FLOAT.is_match(s) {
        return !hex_float_overflows(s);
    }
    s.parse::<f64>()
        .is_ok_and(|f| !f.is_infinite() || s.to_ascii_lowercase().contains("inf"))
}

/// The range error of `strconv.ParseFloat` for a string `HEX_FLOAT` matched:
/// the value rounds (half to even) to 2^1024 or more (`atofHex`,
/// strconv/atof.go). Underflow is no error.
fn hex_float_overflows(s: &str) -> bool {
    let Some((mantissa, exponent)) = s.split_once(['p', 'P']) else {
        return false;
    };
    let mantissa = mantissa.trim_start_matches(['+', '-']);
    let digits = &mantissa[2..];
    let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let bits: String = integer
        .chars()
        .chain(fraction.chars())
        .filter_map(|c| c.to_digit(16))
        .map(|d| format!("{d:04b}"))
        .collect();
    let bits = bits.trim_start_matches('0');
    if bits.is_empty() {
        return false;
    }
    let exponent: i64 = exponent.parse().unwrap_or(if exponent.starts_with('-') {
        i64::MIN
    } else {
        i64::MAX
    });
    // The power of two of the leading one bit.
    let top = (bits.len() as i64 - 1 - 4 * fraction.len() as i64).saturating_add(exponent);
    // At 2^1023, 53 one bits and a set 54th round up to 2^1024.
    top > 1023 || (top == 1023 && bits.len() >= 54 && bits.bytes().take(54).all(|b| b == b'1'))
}

/// `parseTimestamp`.
fn is_timestamp(s: &str) -> bool {
    let Some(c) = TIMESTAMP.captures(s) else {
        return false;
    };
    let field = |i: usize| c.get(i).and_then(|m| m.as_str().parse::<u32>().ok());
    let date = field(1)
        .zip(field(2))
        .zip(field(3))
        .and_then(|((y, m), d)| NaiveDate::from_ymd_opt(i32::try_from(y).ok()?, m, d));
    let in_range = |i: usize, max: u32| field(i).is_none_or(|v| v < max);
    date.is_some()
        && in_range(4, 24)
        && in_range(5, 60)
        && in_range(6, 60)
        && in_range(7, 24)
        && in_range(8, 60)
        && in_range(9, 60)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn kyaml(value: &Value) -> String {
        to_kyaml(value).unwrap()
    }

    /// `TestRenderStringEscapes` (kyaml_test.go, sigs.k8s.io/yaml v1.6.0):
    /// each rune alone, regular and compact.
    #[test]
    fn render_string_escapes() {
        let same = [
            ('\\', r#""\\""#),
            ('"', r#""\"""#),
            ('\x07', r#""\a""#),
            ('\x08', r#""\b""#),
            ('\x0c', r#""\f""#),
            ('\r', r#""\r""#),
            ('\x0b', r#""\v""#),
            ('\0', r#""\0""#),
            ('\x1b', r#""\e""#),
            ('\u{85}', r#""\N""#),
            ('\u{a0}', r#""\_""#),
            ('\u{2028}', r#""\L""#),
            ('\u{2029}', r#""\P""#),
            ('\x01', r#""\x01""#),
            ('\u{ffff}', r#""\uffff""#),
            ('\u{10ffff}', r#""\U0010ffff""#),
        ];
        let cases = same
            .iter()
            .map(|&(input, expect)| (input, expect, expect))
            .chain([
                ('\n', "\"\\\n \\n\\\n\"", "\"\\n\""),
                ('\t', "\"\t\"", "\"\\t\""),
            ]);
        for (input, regular, compact) in cases {
            for (is_compact, expect) in [(false, regular), (true, compact)] {
                let mut out = String::new();
                render_string(&input.to_string(), 0, false, is_compact, &mut out);
                assert_eq!(out, expect, "{input:?} compact={is_compact}");
            }
        }
    }

    /// `TestIsTypeAmbiguous` (kyaml_test.go).
    #[test]
    fn type_ambiguity() {
        for plain in [
            "regular",
            "abc123",
            "hello_world",
            "hello-world",
            "1:60",
            "12345:60.00",
        ] {
            assert!(!is_type_ambiguous(plain), "{plain}");
        }
        for ambiguous in [
            "yes",
            "YES",
            "y",
            "Y",
            "no",
            "NO",
            "n",
            "N",
            "on",
            "ON",
            "off",
            "OFF",
            "1234",
            "_1_2_3_4_",
            "0123",
            "+123",
            "-123",
            "123456789012345678901234567890",
            "0777",
            "0o777",
            "0xff",
            "0xFF",
            ".inf",
            "-.inf",
            "+.inf",
            ".nan",
            ".INF",
            ".NAN",
            "1e10",
            "1E10",
            "2006",
            "2006-1-2",
            "2006-1-2T15:4:5.999999999-08:00",
            "2006-1-2t15:4:5.999999999-08:00",
            "2006-1-2 14:4:5.999999999",
            "1:00",
            "12345:59",
            "1:2:3:4:5:00:00:01",
            "1:00.0",
            "12345:59.59",
            "1:2:3:4:5:00:00:01.02",
            "null",
            "Null",
            "NULL",
            "~",
        ] {
            assert!(is_type_ambiguous(ambiguous), "{ambiguous}");
        }
    }

    /// `Marshal` and `FromObject` of one case, as upstream's `test` closure.
    fn check(value: Value, regular: &str, compact: &str) {
        assert_eq!(marshal(&value, false).unwrap(), regular, "{value}");
        assert_eq!(marshal(&value, true).unwrap(), compact, "{value}");
        assert_eq!(kyaml(&value), format!("---\n{regular}\n"));
    }

    /// `TestKYAMLOutput` (kyaml_test.go), each Go input as `json.Marshal`
    /// writes it; the expected texts are upstream's, dedented.
    #[test]
    fn output_table() {
        for text in [
            "0",
            "123",
            "-123",
            "1234",
            "-1234",
            "123456",
            "-123456",
            "12345678900",
            "-12345678900",
            "3.5",
            "-3.5",
            "true",
            "false",
            "null",
            r#""""#,
            r#""abc""#,
            "{}",
            "[]",
        ] {
            check(serde_json::from_str(text).unwrap(), text, text);
        }
        check(
            json!("This\n is a\n  multi-line\n string"),
            "\"\\\n   This\\n\\\n  \\ is a\\n\\\n  \\  multi-line\\n\\\n  \\ string\\\n  \"",
            r#""This\n is a\n  multi-line\n string""#,
        );
        check(
            json!({"I": 0, "S": ""}),
            "{\n  I: 0,\n  S: \"\",\n}",
            r#"{I: 0, S: ""}"#,
        );
        check(
            json!({"I": 1, "S": "one"}),
            "{\n  I: 1,\n  S: \"one\",\n}",
            r#"{I: 1, S: "one"}"#,
        );
        check(json!([1, 2, 3]), "[\n  1,\n  2,\n  3,\n]", "[1, 2, 3]");
        check(json!([0, 0, 0]), "[\n  0,\n  0,\n  0,\n]", "[0, 0, 0]");
        check(
            json!([{"I": 1}, {"I": 2}, {"I": 3}]),
            "[{\n  I: 1,\n}, {\n  I: 2,\n}, {\n  I: 3,\n}]",
            "[{I: 1}, {I: 2}, {I: 3}]",
        );
        check(
            json!([[1, 2, 3], [4, 5, 6], [7, 8, 9]]),
            "[[\n  1,\n  2,\n  3,\n], [\n  4,\n  5,\n  6,\n], [\n  7,\n  8,\n  9,\n]]",
            "[[1, 2, 3], [4, 5, 6], [7, 8, 9]]",
        );
        check(
            json!([{"a": 1, "b": 2}, {"c": 3, "d": 4}, {"e": 5, "f": 6}]),
            "[{\n  a: 1,\n  b: 2,\n}, {\n  c: 3,\n  d: 4,\n}, {\n  e: 5,\n  \"f\": 6,\n}]",
            r#"[{a: 1, b: 2}, {c: 3, d: 4}, {e: 5, "f": 6}]"#,
        );
        check(
            json!({"1\n 2\n  \n3": 123, "4\n 5\n  \n6": 456}),
            "{\n  \"1\\n 2\\n  \\n3\": 123,\n  \"4\\n 5\\n  \\n6\": 456,\n}",
            r#"{"1\n 2\n  \n3": 123, "4\n 5\n  \n6": 456}"#,
        );
    }

    /// The string-keyed maps of `TestKYAMLOutput`: each key with whether the
    /// output quotes it, in output order.
    #[test]
    fn output_table_maps() {
        let quoted: [&[&str]; 10] = [
            &["1", "2", "3"],
            &[
                "ON", "On", "TRUE", "True", "YES", "Yes", "on", "true", "yes",
            ],
            &[
                "FALSE", "False", "NO", "No", "OFF", "Off", "false", "no", "off",
            ],
            &["-1", "1", "_1", "__1__2__"],
            &["+.inf", "-.inf", ".inf", ".nan", "3.14"],
            &["not safe", "with\\backslash"],
            &["-", "-leading-dash", "trailing-dash-"],
            &[".", ".leading.dot", "trailing.dot."],
            &["/", "/leading/slash", "trailing/slash/"],
            &[
                "11:00",
                "2006",
                "2006-1-2",
                "2006-1-2T15:4:5.999999999-08:00",
            ],
        ];
        for keys in quoted {
            // None of these needs escaping beyond a backslash.
            let written: Vec<String> = keys
                .iter()
                .map(|k| format!("\"{}\"", k.replace('\\', "\\\\")))
                .collect();
            check_map(keys, &written);
        }
        check_map(&["a", "b", "c"], &["a", "b", "c"].map(String::from));
        let plain = [
            "_",
            "_with_underscore_",
            "safe",
            "with-dash",
            "with.dot",
            "with/slash",
        ];
        check_map(&plain, &plain.map(String::from));
        check_map(
            &["NULL", "Null", "null", "unambiguous", "~"],
            &[
                r#""NULL""#,
                r#""Null""#,
                r#""null""#,
                "unambiguous",
                r#""~""#,
            ]
            .map(String::from),
        );
    }

    /// A map of `keys` to 1, 2, ... in order, `written` being those keys as
    /// printed.
    fn check_map(keys: &[&str], written: &[String]) {
        let value = keys
            .iter()
            .zip(1..)
            .map(|(k, v): (&&str, u32)| (k.to_string(), json!(v)))
            .collect();
        let pairs: Vec<String> = written
            .iter()
            .zip(1..)
            .map(|(k, v): (&String, u32)| format!("{k}: {v}"))
            .collect();
        let regular: String = pairs.iter().map(|p| format!("  {p},\n")).collect();
        check(
            Value::Object(value),
            &format!("{{\n{regular}}}"),
            &format!("{{{}}}", pairs.join(", ")),
        );
    }

    #[test]
    fn maps_lists_and_scalars() {
        let value = json!({
            "a": [{"b": 1}, {}],
            "c": ["x", true, null],
            "d": {},
            "no": [],
        });
        assert_eq!(
            kyaml(&value),
            "---\n{\n  a: [{\n    b: 1,\n  }, {}],\n  c: [\n    \"x\",\n    true,\n    null,\n  ],\n  d: {},\n  \"no\": [],\n}\n"
        );
    }

    #[test]
    fn other_spaces_are_not_printable() {
        assert_eq!(kyaml(&json!("a b\u{2002}c")), "---\n\"a b\\u2002c\"\n");
    }

    #[test]
    fn a_hex_float_out_of_range_is_not_a_number() {
        for number in [
            "0x1p1023",
            "0x1.fffffffffffffp1023",
            "0x0p999999",
            "0x1p-999999",
        ] {
            assert!(needs_quotes(number), "{number}");
        }
        for text in ["0x1p999999", "0x1p1024", "0x1.fffffffffffff8p1023"] {
            assert!(!parses_as_float(text), "{text}");
        }
    }

    #[test]
    fn keys_are_quoted_only_when_ambiguous() {
        for plain in ["apiVersion", "app.kubernetes.io/name", "a_b", "v1"] {
            assert!(!needs_quotes(plain), "{plain}");
        }
        for quoted in [
            "",
            "true",
            "Off",
            "~",
            "1",
            "0x1f",
            "1e3",
            "1_000",
            "11:00",
            ".NaN",
            "2001-12-14",
            "-a",
            "a b",
        ] {
            assert!(needs_quotes(quoted), "{quoted}");
        }
        assert!(is_timestamp("2001-2-3t4:5:6Z"));
        assert!(!is_timestamp("2001-13-14"));
    }

    #[test]
    fn multi_line_strings_are_folded() {
        assert_eq!(
            kyaml(&json!({"k": "one\n  two\n"})),
            "---\n{\n  k: \"\\\n     one\\n\\\n    \\  two\\n\\\n    \",\n}\n"
        );
        assert_eq!(
            kyaml(&json!("q\"\\\u{1b}\u{1}")),
            "---\n\"q\\\"\\\\\\e\\x01\"\n"
        );
    }

    /// `json.Marshal` of a struct keeps the declaration order (`TypeMeta` is
    /// Kind then APIVersion); map keys and unstructured objects are sorted.
    #[test]
    fn typed_objects_are_written_in_go_field_order() {
        let config_map = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"namespace": "ns", "name": "c"},
            "data": {"kind": "k", "apiVersion": "a"},
        });
        assert_eq!(
            to_kyaml_typed(&config_map).unwrap(),
            "---\n{\n  kind: \"ConfigMap\",\n  apiVersion: \"v1\",\n  metadata: {\n    name: \"c\",\n    namespace: \"ns\",\n  },\n  data: {\n    apiVersion: \"a\",\n    kind: \"k\",\n  },\n}\n"
        );
        assert!(kyaml(&config_map).starts_with("---\n{\n  apiVersion: \"v1\",\n  data: {"));
    }

    /// Decoding into the Go type drops what it does not declare, also inside
    /// lists and maps of structs.
    #[test]
    fn typed_objects_drop_unknown_fields() {
        let slice = json!({
            "apiVersion": "resource.k8s.io/v1",
            "kind": "ResourceSlice",
            "unknown": 1,
            "metadata": {"name": "s", "unknown": 1},
            "spec": {"devices": [{"name": "d", "unknown": 1, "attributes": {
                "a": {"string": "x", "unknown": 1},
                "b": {"unknown": 1},
            }}]},
        });
        let out = to_kyaml_typed(&slice).unwrap();
        assert!(!out.contains("unknown"), "{out}");
        assert!(out.contains("b: {}"), "{out}");
        assert!(out.contains("string: \"x\""), "{out}");
        assert!(kyaml(&slice).contains("unknown"));
    }

    /// Elements of a list take the order of their struct (clientcmd v1
    /// `Config`, `NamedCluster`, `Cluster`).
    #[test]
    fn a_kubeconfig_is_written_in_go_field_order() {
        let config = json!({
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [{"cluster": {"insecure-skip-tls-verify": true, "server": "s"}, "name": "n"}],
            "current-context": "",
        });
        let out = to_kyaml_typed(&config).unwrap();
        let at = |needle: &str| out.find(needle).expect("printed");
        assert!(at("kind") < at("apiVersion"));
        assert!(at("name:") < at("cluster: {"));
        assert!(at("server:") < at("insecure-skip-tls-verify:"));
        assert!(at("clusters:") < at("current-context"));
    }

    /// Go prints integral and tiny floats differently from serde_json.
    #[test]
    fn numbers_are_written_as_go_marshals_them() {
        let value = json!([1.0, -0.0, 1.5, 1e-7, 1e20, 1e21]);
        assert_eq!(
            kyaml(&value),
            "---\n[\n  1,\n  -0,\n  1.5,\n  1e-7,\n  100000000000000000000,\n  1e+21,\n]\n"
        );
    }

    #[test]
    fn the_yaml_reader_folds_nel_and_refuses_other_controls() {
        assert_eq!(kyaml(&json!("a \u{85} b")), "---\n\"a b\"\n");
        assert_eq!(fold_nel("a\u{85}\u{85}b"), "a\nb");
        assert_eq!(fold_nel("a\u{85}"), "a ");
        assert!(to_kyaml(&json!({"k": "\u{7f}"})).is_err());
    }
}
