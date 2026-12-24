//! `encoding/json` `Marshal` of an unstructured value
//! (`map[string]interface{}`): sorted keys, no whitespace, `<`, `>`, `&`,
//! U+2028 and U+2029 escaped (encode.go `appendString` with `escapeHTML`), and
//! floats formatted as `floatEncoder` does.
//!
//! Numbers are taken as they are: an integer is an `int64`, as
//! `apimachinery/pkg/util/json` decodes it (`convertNumber`). A port of code
//! that unmarshals with `encoding/json` instead, where every number becomes a
//! `float64`, has to convert them before it marshals.

use serde_json::Value;

/// `json.Marshal(v)`.
pub fn marshal(v: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, v);
    out
}

fn write_value(out: &mut String, v: &Value) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        // Beyond `int64` it is a `float64` upstream too.
        Value::Number(n) => match n.as_i64() {
            Some(i) => out.push_str(&i.to_string()),
            None => write_float(out, n.as_f64().unwrap_or(0.0)),
        },
        Value::String(s) => write_string(out, s),
        Value::Array(a) => {
            out.push('[');
            for (i, item) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, item);
            }
            out.push(']');
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(out, key);
                out.push(':');
                write_value(out, &m[key]);
            }
            out.push('}');
        }
    }
}

fn write_string(out: &mut String, s: &str) {
    // serde_json escapes quotes, backslashes and control characters as Go
    // does; the rest of `escapeHTML` is added here.
    let quoted = Value::from(s).to_string();
    for c in quoted.chars() {
        match c {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
}

/// `floatEncoder` (encode.go): the shortest digits, in `'f'` form unless the
/// exponent is `< -6` or `>= 21`, then `'e'` with a cleaned exponent.
fn write_float(out: &mut String, f: f64) {
    // Rust's `{:e}` is the shortest round-trip form, `d.ddde<exp>`.
    let s = format!("{f:e}");
    let (mantissa, exp) = s.split_once('e').unwrap_or((&s, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if f != 0.0 && !(-6..21).contains(&exp) {
        out.push_str(mantissa);
        out.push('e');
        if exp >= 0 {
            out.push('+');
        }
        out.push_str(&exp.to_string());
        return;
    }
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let digits = mantissa.replace('.', "");
    out.push_str(sign);
    if exp < 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat(exp.unsigned_abs() as usize - 1));
        out.push_str(&digits);
        return;
    }
    // Digits before the decimal point.
    let point = exp as usize + 1;
    if point >= digits.len() {
        out.push_str(&digits);
        out.push_str(&"0".repeat(point - digits.len()));
    } else {
        out.push_str(&digits[..point]);
        out.push('.');
        out.push_str(&digits[point..]);
    }
}
