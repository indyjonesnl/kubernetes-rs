//! The part of Go's `fmt` a template can reach: `Print`, `Println` and
//! `Printf` over [`Value`]s.

use super::value::Value;

#[derive(Default, Clone, Copy)]
struct Spec {
    minus: bool,
    plus: bool,
    sharp: bool,
    space: bool,
    zero: bool,
    width: Option<usize>,
    precision: Option<usize>,
}

/// Shortest (`precision == None`) or rounded significant digits and the
/// decimal exponent.
fn digits(f: f64, precision: Option<usize>) -> (String, i32) {
    let s = match precision {
        Some(p) => format!("{:.*e}", p, f),
        None => format!("{f:e}"),
    };
    let (mantissa, exponent) = s.split_once('e').unwrap_or((&s, "0"));
    (
        mantissa.chars().filter(char::is_ascii_digit).collect(),
        exponent.parse().unwrap_or(0),
    )
}

fn exponential(mantissa: &str, exponent: i32, e: char) -> String {
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}{e}{sign}{:02}", exponent.abs())
}

/// `strconv.FormatFloat(f, verb, precision, 64)` without the sign.
fn float_digits(f: f64, verb: char, precision: Option<usize>) -> String {
    let f = f.abs();
    match verb {
        'f' | 'F' => format!("{:.*}", precision.unwrap_or(6), f),
        'e' | 'E' => {
            let s = format!("{:.*e}", precision.unwrap_or(6), f);
            let (mantissa, exponent) = s.split_once('e').unwrap_or((&s, "0"));
            exponential(mantissa, exponent.parse().unwrap_or(0), verb)
        }
        _ => {
            let e = if verb == 'G' { 'E' } else { 'e' };
            let (mut d, exponent) = digits(f, precision.map(|p| p.max(1) - 1));
            while d.len() > 1 && d.ends_with('0') {
                d.pop();
            }
            // %e is used if the exponent is less than -4 or at least the
            // precision; 6 for the shortest representation.
            let limit = match precision {
                None => 6,
                Some(p) => {
                    let p = p.max(1) as i32;
                    let n = d.len() as i32;
                    if p > n && n > exponent {
                        n
                    } else {
                        p
                    }
                }
            };
            if exponent < -4 || exponent >= limit {
                let mantissa = if d.len() > 1 {
                    format!("{}.{}", &d[..1], &d[1..])
                } else {
                    d
                };
                exponential(&mantissa, exponent, e)
            } else if exponent < 0 {
                format!("0.{}{d}", "0".repeat((-exponent - 1) as usize))
            } else {
                let point = exponent as usize + 1;
                if d.len() <= point {
                    format!("{d}{}", "0".repeat(point - d.len()))
                } else {
                    format!("{}.{}", &d[..point], &d[point..])
                }
            }
        }
    }
}

/// `strconv.Quote`.
pub(super) fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x07' => out.push_str("\\a"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x0b' => out.push_str("\\v"),
            c if c < ' ' || c == '\x7f' => out.push_str(&format!("\\x{:02x}", c as u32)),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn pad(body: String, spec: Spec, numeric: bool) -> String {
    let len = body.chars().count();
    let Some(width) = spec.width.filter(|w| *w > len) else {
        return body;
    };
    let fill = width - len;
    if spec.minus {
        body + &" ".repeat(fill)
    } else if spec.zero && numeric {
        let sign = usize::from(body.starts_with(['-', '+', ' ']));
        format!("{}{}{}", &body[..sign], "0".repeat(fill), &body[sign..])
    } else if spec.zero {
        "0".repeat(fill) + &body
    } else {
        " ".repeat(fill) + &body
    }
}

fn sign(negative: bool, spec: Spec) -> &'static str {
    if negative {
        "-"
    } else if spec.plus {
        "+"
    } else if spec.space {
        " "
    } else {
        ""
    }
}

fn integer(i: i64, verb: char, spec: Spec) -> Option<String> {
    let u = i.unsigned_abs();
    let (mut body, prefix) = match verb {
        'd' | 'v' => (u.to_string(), ""),
        'b' => (format!("{u:b}"), "0b"),
        'o' => (format!("{u:o}"), "0"),
        'O' => (format!("{u:o}"), "0o"),
        'x' => (format!("{u:x}"), "0x"),
        'X' => (format!("{u:X}"), "0X"),
        'c' => {
            let c = u32::try_from(i).ok().and_then(char::from_u32);
            return Some(pad(c.unwrap_or('\u{FFFD}').to_string(), spec, false));
        }
        'q' => {
            let c = u32::try_from(i).ok().and_then(char::from_u32);
            let quoted = quote(&c.unwrap_or('\u{FFFD}').to_string());
            let inner = &quoted[1..quoted.len() - 1];
            return Some(pad(format!("'{inner}'"), spec, false));
        }
        _ => return None,
    };
    if let Some(p) = spec.precision {
        body = format!("{body:0>p$}");
    }
    if verb == 'O' || (spec.sharp && verb != 'd' && verb != 'v') {
        body = format!("{prefix}{body}");
    }
    let spec = Spec {
        zero: spec.zero && spec.precision.is_none(),
        ..spec
    };
    Some(pad(format!("{}{body}", sign(i < 0, spec)), spec, true))
}

fn string(s: &str, verb: char, spec: Spec) -> Option<String> {
    let cut = |s: &str| match spec.precision {
        Some(p) => s.chars().take(p).collect::<String>(),
        None => s.to_string(),
    };
    let body = match verb {
        's' | 'v' => cut(s),
        'q' => quote(&cut(s)),
        'x' | 'X' => {
            let n = spec.precision.unwrap_or(s.len());
            let prefix = match (spec.sharp, verb) {
                (false, _) => "",
                (true, 'x') => "0x",
                (true, _) => "0X",
            };
            let bytes: Vec<String> = s
                .bytes()
                .take(n)
                .map(|b| match verb {
                    'x' => format!("{b:02x}"),
                    _ => format!("{b:02X}"),
                })
                .collect();
            if spec.space {
                let parts: Vec<String> = bytes.iter().map(|b| format!("{prefix}{b}")).collect();
                parts.join(" ")
            } else if bytes.is_empty() {
                String::new()
            } else {
                format!("{prefix}{}", bytes.concat())
            }
        }
        _ => return None,
    };
    Some(pad(body, spec, false))
}

fn format_value(v: &Value, verb: char, spec: Spec, top: bool) -> String {
    let bad = |v: &Value| format!("%!{verb}({}={})", v.type_name(), sprint_one(v));
    match v {
        Value::Missing | Value::Null => match verb {
            'v' => pad("<nil>".to_string(), spec, false),
            _ => format!("%!{verb}(<nil>)"),
        },
        Value::Bool(b) => match verb {
            't' | 'v' => pad(b.to_string(), spec, false),
            _ => bad(v),
        },
        Value::Int(i) | Value::Int64(i) => integer(*i, verb, spec).unwrap_or_else(|| bad(v)),
        Value::Float(f) => match verb {
            'v' | 'g' | 'G' | 'f' | 'F' | 'e' | 'E' => {
                let verb = if verb == 'v' { 'g' } else { verb };
                let body = float_digits(*f, verb, spec.precision);
                let negative = f.is_sign_negative();
                pad(format!("{}{body}", sign(negative, spec)), spec, true)
            }
            _ => bad(v),
        },
        Value::String(s) => string(s, verb, spec).unwrap_or_else(|| bad(v)),
        Value::List(list) => {
            let items: Vec<String> = list
                .iter()
                .map(|x| format_value(x, verb, spec, false))
                .collect();
            format!("[{}]", items.join(" "))
        }
        Value::Map(map) => {
            let items: Vec<String> = map
                .iter()
                .map(|(k, x)| {
                    format!(
                        "{}:{}",
                        string(k, verb, spec).unwrap_or_else(|| bad(&Value::string(k.as_str()))),
                        format_value(x, verb, spec, false)
                    )
                })
                .collect();
            let open = if top && spec.sharp { "" } else { "map" };
            format!("{open}[{}]", items.join(" "))
        }
    }
}

/// `%v` of one value.
pub(super) fn sprint_one(v: &Value) -> String {
    format_value(v, 'v', Spec::default(), true)
}

/// `fmt.Sprint`: a space between operands when neither is a string.
pub(super) fn sprint(args: &[Value]) -> String {
    let mut out = String::new();
    let mut previous_string = false;
    for (i, arg) in args.iter().enumerate() {
        let is_string = matches!(arg, Value::String(_));
        if i > 0 && !is_string && !previous_string {
            out.push(' ');
        }
        out.push_str(&sprint_one(arg));
        previous_string = is_string;
    }
    out
}

/// `fmt.Sprintln`.
pub(super) fn sprintln(args: &[Value]) -> String {
    let parts: Vec<String> = args.iter().map(sprint_one).collect();
    parts.join(" ") + "\n"
}

/// A width or precision larger than this is rejected, as `fmt` does.
const MAX_WIDTH: i64 = 1_000_000;

/// `fmt.Sprintf`, without explicit argument indexes.
pub(super) fn sprintf(format: &str, args: &[Value]) -> String {
    let mut out = String::new();
    let mut chars = format.chars().peekable();
    let mut used = 0;
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let mut spec = Spec::default();
        while let Some(&flag) = chars.peek() {
            match flag {
                '-' => spec.minus = true,
                '+' => spec.plus = true,
                '#' => spec.sharp = true,
                ' ' => spec.space = true,
                '0' => spec.zero = true,
                _ => break,
            }
            chars.next();
        }
        // Width, then precision, each a number or `*`.
        for precision in [false, true] {
            if precision {
                if chars.peek() != Some(&'.') {
                    break;
                }
                chars.next();
            }
            let mut n: Option<i64> = precision.then_some(0);
            if chars.peek() == Some(&'*') {
                chars.next();
                n = match args.get(used) {
                    Some(v)
                        if v.as_int()
                            .is_some_and(|i| i.unsigned_abs() <= MAX_WIDTH as u64) =>
                    {
                        v.as_int()
                    }
                    _ => {
                        out.push_str(if precision {
                            "%!(BADPREC)"
                        } else {
                            "%!(BADWIDTH)"
                        });
                        None
                    }
                };
                used += usize::from(used < args.len());
            } else {
                while let Some(d) = chars.peek().and_then(|c| c.to_digit(10)) {
                    chars.next();
                    n = Some((n.unwrap_or(0) * 10 + i64::from(d)).min(MAX_WIDTH));
                }
            }
            match n {
                Some(w) if precision => spec.precision = usize::try_from(w).ok(),
                Some(w) => {
                    spec.minus |= w < 0;
                    spec.width = Some(w.unsigned_abs() as usize);
                }
                None => {}
            }
        }
        let Some(verb) = chars.next() else {
            out.push_str("%!(NOVERB)");
            break;
        };
        if verb == '%' {
            out.push('%');
            continue;
        }
        let Some(arg) = args.get(used) else {
            out.push_str(&format!("%!{verb}(MISSING)"));
            continue;
        };
        used += 1;
        if verb == 'T' {
            out.push_str(&pad(arg.type_name().to_string(), spec, false));
        } else {
            out.push_str(&format_value(arg, verb, spec, true));
        }
    }
    if used < args.len() {
        let extra: Vec<String> = args[used..]
            .iter()
            .map(|a| match a {
                Value::Missing | Value::Null => "<nil>".to_string(),
                a => format!("{}={}", a.type_name(), sprint_one(a)),
            })
            .collect();
        out.push_str(&format!("%!(EXTRA {})", extra.join(", ")));
    }
    out
}
