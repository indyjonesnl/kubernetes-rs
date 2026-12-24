//! Port of Go's `text/template/funcs.go`, plus kubectl's `exists`
//! (cli-runtime/pkg/printers/jsonpath.go) and `base64decode`
//! (printers/template.go).

use super::format::{sprint, sprintf, sprintln};
use super::value::Value;
use base64::Engine as _;

const NAMES: &[&str] = &[
    "and",
    "base64decode",
    "call",
    "eq",
    "exists",
    "ge",
    "gt",
    "html",
    "index",
    "js",
    "le",
    "len",
    "lt",
    "ne",
    "not",
    "or",
    "print",
    "printf",
    "println",
    "slice",
    "urlquery",
];

pub(super) fn is_function(name: &str) -> bool {
    NAMES.contains(&name)
}

/// (fixed parameters, variadic).
pub(super) fn arity(name: &str) -> (usize, bool) {
    match name {
        "base64decode" | "len" | "not" => (1, false),
        "ge" | "gt" | "le" | "lt" | "ne" => (2, false),
        "and" | "or" | "call" | "eq" | "exists" | "index" | "printf" | "slice" => (1, true),
        _ => (0, true),
    }
}

/// Whether the parameter at `index` is a Go `string`.
pub(super) fn wants_string(name: &str, index: usize) -> bool {
    index == 0 && matches!(name, "base64decode" | "printf")
}

#[derive(PartialEq, Eq)]
enum Basic {
    Bool,
    Int,
    Float,
    String,
    Invalid,
}

fn basic(v: &Value) -> Basic {
    match v {
        Value::Bool(_) => Basic::Bool,
        Value::Int(_) | Value::Int64(_) => Basic::Int,
        Value::Float(_) => Basic::Float,
        Value::String(_) => Basic::String,
        _ => Basic::Invalid,
    }
}

const BAD_TYPE: &str = "invalid type for comparison";
const INCOMPATIBLE: &str = "incompatible types for comparison";

fn eq(args: &[Value]) -> Result<bool, String> {
    let (first, rest) = args
        .split_first()
        .ok_or("missing argument for comparison")?;
    if rest.is_empty() {
        return Err("missing argument for comparison".to_string());
    }
    for other in rest {
        let equal = match (first, other) {
            (Value::Bool(a), Value::Bool(b)) => a == b,
            _ if first.as_int().is_some() && other.as_int().is_some() => {
                first.as_int() == other.as_int()
            }
            (Value::Float(a), Value::Float(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            _ if first.is_invalid() || other.is_invalid() => {
                first.is_invalid() && other.is_invalid()
            }
            _ if basic(first) != basic(other) => return Err(INCOMPATIBLE.to_string()),
            _ => {
                return Err(format!(
                    "non-comparable type {}: {}",
                    sprint(std::slice::from_ref(other)),
                    other.type_name()
                ))
            }
        };
        if equal {
            return Ok(true);
        }
    }
    Ok(false)
}

fn lt(a: &Value, b: &Value) -> Result<bool, String> {
    if basic(a) == Basic::Invalid || basic(b) == Basic::Invalid {
        return Err(BAD_TYPE.to_string());
    }
    match (a, b) {
        _ if a.as_int().is_some() && b.as_int().is_some() => Ok(a.as_int() < b.as_int()),
        (Value::Float(a), Value::Float(b)) => Ok(a < b),
        (Value::String(a), Value::String(b)) => Ok(a < b),
        (Value::Bool(_), Value::Bool(_)) => Err(BAD_TYPE.to_string()),
        _ => Err(INCOMPATIBLE.to_string()),
    }
}

fn index_arg(index: &Value, cap: usize) -> Result<usize, String> {
    match index.as_int() {
        Some(x) if x < 0 || x as u64 > cap as u64 => Err(format!("index out of range: {x}")),
        Some(x) => Ok(x as usize),
        None if index.is_invalid() => Err("cannot index slice/array with nil".to_string()),
        None => Err(format!(
            "cannot index slice/array with type {}",
            index.type_name()
        )),
    }
}

fn index(item: &Value, indexes: &[Value]) -> Result<Value, String> {
    if item.is_invalid() {
        return Err("index of untyped nil".to_string());
    }
    let mut item = item.clone();
    for i in indexes {
        item = match &item {
            Value::List(list) => {
                let x = index_arg(i, list.len())?;
                list.get(x)
                    .cloned()
                    .ok_or_else(|| "reflect: slice index out of range".to_string())?
            }
            Value::String(s) => {
                let x = index_arg(i, s.len())?;
                let byte = s
                    .as_bytes()
                    .get(x)
                    .ok_or("reflect: string index out of range")?;
                Value::Int(i64::from(*byte))
            }
            Value::Map(map) => match i {
                Value::String(key) => map.get(key.as_ref()).cloned().unwrap_or(Value::Null),
                v if v.is_invalid() => {
                    return Err("value is nil; should be of type string".to_string())
                }
                v => {
                    return Err(format!(
                        "value has type {}; should be string",
                        v.type_name()
                    ))
                }
            },
            v if v.is_invalid() => return Err("index of nil pointer".to_string()),
            v => return Err(format!("can't index item of type {}", v.type_name())),
        };
    }
    Ok(item)
}

fn slice(item: &Value, indexes: &[Value]) -> Result<Value, String> {
    if indexes.len() > 3 {
        return Err(format!("too many slice indexes: {}", indexes.len()));
    }
    let len = match item {
        Value::String(s) => {
            if indexes.len() == 3 {
                return Err("cannot 3-index slice a string".to_string());
            }
            s.len()
        }
        Value::List(list) => list.len(),
        v if v.is_invalid() => return Err("slice of untyped nil".to_string()),
        v => return Err(format!("can't slice item of type {}", v.type_name())),
    };
    let mut idx = [0, len, len];
    for (i, index) in indexes.iter().enumerate() {
        idx[i] = index_arg(index, len)?;
    }
    if idx[0] > idx[1] {
        return Err(format!("invalid slice index: {} > {}", idx[0], idx[1]));
    }
    if indexes.len() == 3 && idx[1] > idx[2] {
        return Err(format!("invalid slice index: {} > {}", idx[1], idx[2]));
    }
    Ok(match item {
        Value::String(s) => {
            Value::string(String::from_utf8_lossy(&s.as_bytes()[idx[0]..idx[1]]).into_owned())
        }
        Value::List(list) => Value::list(list[idx[0]..idx[1]].to_vec()),
        _ => unreachable!("checked above"),
    })
}

fn exists(item: &Value, indexes: &[Value]) -> bool {
    let mut item = item.clone();
    for i in indexes {
        let position = i.as_int().and_then(|x| usize::try_from(x).ok());
        let next = match (&item, i) {
            (Value::List(list), _) => position.and_then(|x| list.get(x).cloned()),
            (Value::String(s), _) => position
                .and_then(|x| s.as_bytes().get(x))
                .map(|b| Value::Int(i64::from(*b))),
            (Value::Map(map), Value::String(key)) => map.get(key.as_ref()).cloned(),
            _ => None,
        };
        let Some(next) = next else { return false };
        item = next;
    }
    !item.is_invalid()
}

/// `evalArgs`: what `html`, `js` and `urlquery` escape.
fn eval_args(args: &[Value]) -> String {
    let printable: Vec<Value> = args
        .iter()
        .map(|a| {
            if a.is_invalid() {
                Value::string("<no value>")
            } else {
                a.clone()
            }
        })
        .collect();
    sprint(&printable)
}

fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\0' => out.push('\u{FFFD}'),
            c => out.push(c),
        }
    }
    out
}

fn js_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str(r"\\"),
            '\'' => out.push_str(r"\'"),
            '"' => out.push_str("\\\""),
            '<' => out.push_str(r"\u003C"),
            '>' => out.push_str(r"\u003E"),
            '&' => out.push_str(r"\u0026"),
            '=' => out.push_str(r"\u003D"),
            c if c < ' ' => out.push_str(&format!("\\u00{:02X}", c as u32)),
            c if !c.is_ascii() && c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

/// `url.QueryEscape`.
fn query_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Run a function whose argument count is already checked. `and` and `or`
/// short-circuit and are evaluated by the caller.
pub(super) fn call(name: &str, args: &[Value]) -> Result<Value, String> {
    Ok(match name {
        "not" => Value::Bool(!args[0].truth()),
        "len" => match &args[0] {
            Value::List(l) => Value::Int(l.len() as i64),
            Value::Map(m) => Value::Int(m.len() as i64),
            Value::String(s) => Value::Int(s.len() as i64),
            v if v.is_invalid() => return Err("len of nil pointer".to_string()),
            v => return Err(format!("len of type {}", v.type_name())),
        },
        "index" => index(&args[0], &args[1..])?,
        "slice" => slice(&args[0], &args[1..])?,
        "exists" => Value::Bool(exists(&args[0], &args[1..])),
        "print" => Value::string(sprint(args)),
        "println" => Value::string(sprintln(args)),
        "printf" => match &args[0] {
            Value::String(format) => Value::string(sprintf(format, &args[1..])),
            _ => unreachable!("checked by the caller"),
        },
        "html" => Value::string(html_escape(&eval_args(args))),
        "js" => Value::string(js_escape(&eval_args(args))),
        "urlquery" => Value::string(query_escape(&eval_args(args))),
        "base64decode" => match &args[0] {
            Value::String(s) => {
                // `base64.StdEncoding` ignores newlines.
                let clean: String = s.chars().filter(|c| !matches!(c, '\r' | '\n')).collect();
                let data = base64::engine::general_purpose::STANDARD
                    .decode(clean)
                    .map_err(|e| {
                        use base64::DecodeError as E;
                        match e {
                            E::InvalidByte(at, _) | E::InvalidLastSymbol(at, _) => format!(
                                "base64 decode failed: illegal base64 data at input byte {at}"
                            ),
                            e => format!("base64 decode failed: {e}"),
                        }
                    })?;
                Value::string(String::from_utf8_lossy(&data).into_owned())
            }
            _ => unreachable!("checked by the caller"),
        },
        "eq" => Value::Bool(eq(args)?),
        "ne" => Value::Bool(!eq(args)?),
        "lt" => Value::Bool(lt(&args[0], &args[1])?),
        "le" => Value::Bool(lt(&args[0], &args[1])? || eq(args)?),
        "gt" => Value::Bool(!(lt(&args[0], &args[1])? || eq(args)?)),
        "ge" => Value::Bool(!lt(&args[0], &args[1])?),
        // Template data holds no functions.
        "call" if args[0].is_invalid() => return Err("call of nil".to_string()),
        "call" => return Err(format!("non-function of type {}", args[0].type_name())),
        _ => return Err(format!("{name:?} is not a defined function")),
    })
}
