//! `string.format(list)` as k8s 1.35 runs it: `ext.Strings(2)` (apiserver
//! `pkg/cel/environment/base.go`), which below version 4 is cel-go's
//! `ext/formatting.go`. The `cel` crate implements `formatting_v2.go`, so the
//! call is compiled to [`STRING_FORMAT_FN`] instead.

use cel::common::types::{
    CelBool, CelBytes, CelDouble, CelDuration, CelInt, CelString, CelTimestamp, CelType, CelUInt,
    Kind, LIST_TYPE, STRING_TYPE,
};
use cel::common::value::{CowVal, Val};
use cel::{Env, ExecutionError};
use kubernetes_rs_cel_checker::format_string::parse_format_string;
use kubernetes_rs_validation_base::field::go_quote;

pub(crate) const STRING_FORMAT_FN: &str = "__stringFormat";
const DEFAULT_PRECISION: usize = 6;
/// No double has more digits after the point; the rest are zeros.
const EXACT_FRACTION_DIGITS: usize = 1074;

pub(crate) fn register(env: &mut Env) {
    env.add_member_overload(
        STRING_FORMAT_FN,
        "string_format",
        STRING_TYPE,
        vec![LIST_TYPE],
        format,
    )
    .unwrap_or_else(|e| panic!("cannot declare CEL function format: {e}"));
}

fn format<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let error = |message: String| ExecutionError::function_error("format", message);
    let [this, list] = args.as_slice() else {
        return Err(ExecutionError::invalid_argument_count(2, args.len()));
    };
    let this = this
        .downcast_ref::<CelString>()
        .ok_or_else(|| error("receiver is not a string".to_string()))?;
    let mut items = Vec::new();
    let mut iter = list
        .as_iterable()
        .ok_or_else(|| error("argument is not a list".to_string()))?
        .iter();
    while let Some(item) = iter.next() {
        items.push(item);
    }
    let (out, _) = parse_format_string(this.inner(), items.len(), false, |verb, precision, i| {
        clause(verb, precision, items[i])
    })
    .map_err(error)?;
    Ok(CowVal::owned(CelString::from(out)))
}

fn clause(verb: char, precision: Option<usize>, val: &dyn Val) -> Result<String, String> {
    let given = |accepted: &str| format!("{accepted}, was given {}", val.get_type().name());
    let kind = val.get_type().kind();
    let int = val.downcast_ref::<CelInt>().map(|i| *i.inner());
    let uint = val.downcast_ref::<CelUInt>().map(|u| *u.inner());
    let sign = |i: i64| if i < 0 { "-" } else { "" };
    match verb {
        's' => string(val),
        'd' => decimal(val).ok_or_else(|| given("decimal clause can only be used on integers")),
        'f' => {
            let d = number(val)
                .ok_or_else(|| given("fixed-point clause can only be used on doubles"))?;
            Ok(fixed(d, precision.unwrap_or(DEFAULT_PRECISION)))
        }
        'e' => {
            let d = number(val)
                .ok_or_else(|| given("scientific clause can only be used on doubles"))?;
            // upstream's `%{p}e` makes the precision a width
            Ok(scientific(d, precision.unwrap_or(DEFAULT_PRECISION)))
        }
        'b' => match (int, uint, val.downcast_ref::<CelBool>()) {
            (Some(i), ..) => Ok(format!("{}{:b}", sign(i), i.unsigned_abs())),
            (_, Some(u), _) => Ok(format!("{u:b}")),
            (.., Some(b)) => Ok(u8::from(*b.inner()).to_string()),
            _ => Err(given("only integers and bools can be formatted as binary")),
        },
        'o' => match (int, uint) {
            (Some(i), _) => Ok(format!("{}{:o}", sign(i), i.unsigned_abs())),
            (_, Some(u)) => Ok(format!("{u:o}")),
            _ => Err(given("octal clause can only be used on integers")),
        },
        _ => {
            let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let lower = match kind {
                Kind::String => val
                    .downcast_ref::<CelString>()
                    .map(|s| hex(s.inner().as_bytes())),
                Kind::Bytes => val.downcast_ref::<CelBytes>().map(|b| hex(b.inner())),
                _ => int
                    .map(|i| format!("{}{:x}", sign(i), i.unsigned_abs()))
                    .or_else(|| uint.map(|u| format!("{u:x}"))),
            }
            .ok_or_else(|| {
                given("only integers, byte buffers, and strings can be formatted as hex")
            })?;
            Ok(if verb == 'X' {
                lower.to_ascii_uppercase()
            } else {
                lower
            })
        }
    }
}

fn decimal(val: &dyn Val) -> Option<String> {
    val.downcast_ref::<CelInt>()
        .map(|i| i.inner().to_string())
        .or_else(|| val.downcast_ref::<CelUInt>().map(|u| u.inner().to_string()))
}

/// What `%f` and `%e` take: a double, or the name of a non-finite one.
fn number(val: &dyn Val) -> Option<f64> {
    if let Some(d) = val.downcast_ref::<CelDouble>() {
        return Some(*d.inner());
    }
    match val.downcast_ref::<CelString>()?.inner() {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

/// `golang.org/x/text` `en_US` symbols of a double without digits.
fn symbol(d: f64) -> Option<&'static str> {
    if d.is_nan() {
        Some("NaN")
    } else if d.is_infinite() {
        Some(if d > 0.0 { "∞" } else { "-∞" })
    } else {
        None
    }
}

/// `message.Printer`'s `%.{precision}f` in `en_US`: digits grouped by
/// thousands.
fn fixed(d: f64, precision: usize) -> String {
    if let Some(s) = symbol(d) {
        return s.to_string();
    }
    let exact = precision.min(EXACT_FRACTION_DIGITS);
    let mut digits = format!("{:.exact$}", d.abs());
    digits.extend(std::iter::repeat_n('0', precision - exact));
    let integer = digits.find('.').unwrap_or(digits.len());
    let mut out = String::from(if d.is_sign_negative() { "-" } else { "" });
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && i < integer && (integer - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `message.Printer`'s `%{width}e` in `en_US`: `1.234500 × 10⁰³`, six digits
/// after the point, padded to `width` characters.
fn scientific(d: f64, width: usize) -> String {
    let value = symbol(d).map_or_else(
        || {
            let formatted = format!("{d:.DEFAULT_PRECISION$e}");
            let (mantissa, exponent) = formatted.split_once('e').unwrap_or((&formatted, "0"));
            let (minus, exponent) = match exponent.strip_prefix('-') {
                Some(e) => ("⁻", e),
                None => ("", exponent),
            };
            let superscript: String = format!("{exponent:0>2}")
                .chars()
                .filter_map(|c| c.to_digit(10))
                .filter_map(|n| "⁰¹²³⁴⁵⁶⁷⁸⁹".chars().nth(n as usize))
                .collect();
            format!("{mantissa}\u{202f}×\u{202f}10{minus}{superscript}")
        },
        str::to_string,
    );
    let padding = width.saturating_sub(value.chars().count());
    " ".repeat(padding) + &value
}

/// Go's `fmt.Sprintf("%g", d)` (`Double.ConvertToType(StringType)`).
fn shortest(d: f64) -> String {
    if d.is_nan() {
        return "NaN".to_string();
    }
    if d.is_infinite() {
        return if d > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    let formatted = format!("{d:e}");
    let (mantissa, exponent) = formatted.split_once('e').unwrap_or((&formatted, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    // `strconv` switches to `%e` below -4 and from 6 for the shortest form
    if !(-4..6).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exponent.unsigned_abs())
    } else {
        d.to_string()
    }
}

/// Go's `time.RFC3339Nano`.
fn rfc3339_nano(t: &CelTimestamp) -> String {
    let t = t.inner();
    let fraction = match t.timestamp_subsec_nanos() {
        0 => String::new(),
        n => format!(".{n:09}").trim_end_matches('0').to_string(),
    };
    let offset = match t.offset().local_minus_utc() {
        0 => "Z".to_string(),
        _ => t.format("%:z").to_string(),
    };
    format!("{}{fraction}{offset}", t.format("%Y-%m-%dT%H:%M:%S"))
}

/// `strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "s"`.
fn duration(d: &CelDuration) -> String {
    let d = d.inner();
    let seconds = d.num_seconds() as f64 + f64::from(d.subsec_nanos()) / 1e9;
    format!("{seconds}s")
}

fn utf8(bytes: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(bytes).map_err(|_| {
        "could not convert argument \"invalid UTF-8 in bytes, cannot convert to string\" to string"
            .to_string()
    })
}

/// `FormatString`, the `%s` clause.
fn string(val: &dyn Val) -> Result<String, String> {
    let formatted = match val.get_type().kind() {
        Kind::List => return list(val),
        Kind::Map => return map(val),
        Kind::Int | Kind::UInt => decimal(val),
        Kind::Double => val
            .downcast_ref::<CelDouble>()
            .map(|d| shortest(*d.inner())),
        Kind::Boolean => val.downcast_ref::<CelBool>().map(|b| b.inner().to_string()),
        Kind::String => val
            .downcast_ref::<CelString>()
            .map(|s| s.inner().to_string()),
        Kind::Bytes => val
            .downcast_ref::<CelBytes>()
            .map(|b| utf8(b.inner()).map(str::to_string))
            .transpose()?,
        Kind::Timestamp => val.downcast_ref::<CelTimestamp>().map(rfc3339_nano),
        Kind::Duration => val.downcast_ref::<CelDuration>().map(duration),
        Kind::Type => val.downcast_ref::<CelType>().map(|t| t.name().to_string()),
        Kind::NullType => Some("null".to_string()),
        _ => None,
    };
    formatted.ok_or_else(|| {
        format!(
            "string clause can only be used on strings, bools, bytes, ints, doubles, maps, \
             lists, types, durations, and timestamps, was given {}",
            val.get_type().name()
        )
    })
}

/// A member of a list or map: `clauseForType`, then `quoteForCEL`.
fn member(val: &dyn Val) -> Result<String, String> {
    Ok(match val.get_type().kind() {
        Kind::String => go_quote(&string(val)?),
        Kind::Bytes => format!("b{}", go_quote(&string(val)?)),
        Kind::Timestamp => format!("timestamp({})", go_quote(&string(val)?)),
        Kind::Duration => format!("duration({})", go_quote(&string(val)?)),
        Kind::Double => {
            let d = val.downcast_ref::<CelDouble>().map_or(0.0, |d| *d.inner());
            if d.is_finite() {
                format!("{d:.DEFAULT_PRECISION$}")
            } else {
                go_quote(&shortest(d))
            }
        }
        Kind::Int
        | Kind::UInt
        | Kind::Boolean
        | Kind::NullType
        | Kind::Type
        | Kind::List
        | Kind::Map => string(val)?,
        _ => {
            return Err(format!(
                "no formatting function for {}",
                val.get_type().name()
            ))
        }
    })
}

fn list(val: &dyn Val) -> Result<String, String> {
    let mut iter = val.as_iterable().ok_or("not a list")?.iter();
    let mut members = Vec::new();
    while let Some(item) = iter.next() {
        members.push(member(item)?);
    }
    Ok(format!("[{}]", members.join(", ")))
}

fn map(val: &dyn Val) -> Result<String, String> {
    let values = val.as_indexer().ok_or("not a map")?;
    let mut keys = val.as_iterable().ok_or("not a map")?.iter();
    let mut entries = Vec::new();
    while let Some(key) = keys.next() {
        if !matches!(
            key.get_type().kind(),
            Kind::String | Kind::Boolean | Kind::Int | Kind::UInt
        ) {
            return Err(format!(
                "no formatting function for map key of type {}",
                key.get_type().name()
            ));
        }
        let value = values.get(key).map_err(|e| e.to_string())?;
        entries.push((member(key)?, member(value.as_ref())?));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let entries: Vec<String> = entries.iter().map(|(k, v)| format!("{k}:{v}")).collect();
    Ok(format!("{{{}}}", entries.join(", ")))
}
