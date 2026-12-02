//! Port of the kube-openapi schema validator as `apiextensions-apiserver`
//! drives it for custom resources, with upstream's exact error list.
//!
//! Upstream:
//! - `staging/src/k8s.io/apiextensions-apiserver/pkg/apiserver/validation/validation.go`
//!   (`ValidateCustomResource`, `kubeOpenAPIResultToFieldErrors`,
//!   `ConvertJSONSchemaPropsWithPostProcess`) and `formats.go`
//!   (`StripUnsupportedFormatsPostProcessorForVersion`).
//! - `vendor/k8s.io/kube-openapi/pkg/validation/validate`: `schema.go`,
//!   `type.go`, `validator.go`, `values.go`, `object_validator.go`,
//!   `slice_validator.go`, `schema_props.go`, `result.go`,
//!   `schema_messages.go`, `formats.go`.
//! - `.../validation/errors/schema.go` (error constructors and message
//!   templates) and `.../validation/strfmt` (the format registry).
//!
//! The Go values the validator sees come from `apimachinery/pkg/util/json`,
//! which decodes a JSON number as `int64` when it is an integer and as
//! `float64` otherwise. `serde_json::Value` numbers carry the same split
//! (`as_i64` vs float), so `Int`/`Float` below mirror Go's `reflect.Int64`/
//! `reflect.Float64` kinds, and `null` is Go's `nil`.

use crate::correlated::Corr;
use crate::resources::crd::{
    JSONSchemaProps, JSONSchemaPropsOrArray, JSONSchemaPropsOrBool, JSONSchemaPropsOrStringArray,
};
use crate::validation::field::{BadValue, Error as FieldError, ErrorType, Path};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Go value kinds
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Nil,
    Bool,
    Int,
    Float,
    Str,
    Slice,
    Map,
}

fn kind_of(v: &Value) -> Kind {
    match v {
        Value::Null => Kind::Nil,
        Value::Bool(_) => Kind::Bool,
        Value::Number(n) => {
            if n.is_i64() {
                Kind::Int
            } else {
                Kind::Float
            }
        }
        Value::String(_) => Kind::Str,
        Value::Array(_) => Kind::Slice,
        Value::Object(_) => Kind::Map,
    }
}

fn as_f64(v: &Value) -> f64 {
    v.as_f64().unwrap_or(0.0)
}

// ---------------------------------------------------------------------------
// Go formatting helpers (fmt %v, %q, encoding/json floats)
// ---------------------------------------------------------------------------

/// `(digits, exp10)` of the shortest round-trip form: `d.ddd * 10^exp`.
fn shortest(f: f64) -> (String, i32) {
    let s = format!("{:e}", f.abs());
    let (mant, exp) = s.split_once('e').unwrap_or((&s, "0"));
    (mant.replace('.', ""), exp.parse().unwrap_or(0))
}

fn fmt_e(neg: bool, digits: &str, exp: i32, clean_exp: bool) -> String {
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    out.push_str(&digits[..1]);
    if digits.len() > 1 {
        out.push('.');
        out.push_str(&digits[1..]);
    }
    out.push('e');
    out.push(if exp < 0 { '-' } else { '+' });
    let a = exp.abs();
    if clean_exp {
        out.push_str(&a.to_string());
    } else {
        out.push_str(&format!("{a:02}"));
    }
    out
}

fn fmt_f(neg: bool, digits: &str, exp: i32) -> String {
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    let dp = exp + 1; // digits before the decimal point
    if dp <= 0 {
        out.push_str("0.");
        out.push_str(&"0".repeat((-dp) as usize));
        out.push_str(digits);
    } else if (dp as usize) >= digits.len() {
        out.push_str(digits);
        out.push_str(&"0".repeat(dp as usize - digits.len()));
    } else {
        out.push_str(&digits[..dp as usize]);
        out.push('.');
        out.push_str(&digits[dp as usize..]);
    }
    out
}

/// `fmt.Sprintf("%v", float64)`: strconv `%g` with the shortest digits
/// (`fmt/print.go` `fmtFloat`, `case 'v'`), which switches to the exponent
/// form when `exp < -4 || exp >= 6` (`strconv/ftoa.go`, `eprec = 6`).
fn go_fmt_v_f64(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    let (digits, exp) = shortest(f);
    let eprec = 6;
    if exp < -4 || exp >= eprec {
        fmt_e(f < 0.0, &digits, exp, false)
    } else {
        fmt_f(f < 0.0, &digits, exp)
    }
}

/// `encoding/json` float encoding (`floatEncoder`): `'f'` unless the
/// exponent is `< -6` or `>= 21`, then `'e'` with a cleaned exponent.
fn go_json_f64(f: f64) -> String {
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    let (digits, exp) = shortest(f);
    let abs_lt = exp < -6;
    let abs_ge = exp >= 21;
    if abs_lt || abs_ge {
        fmt_e(f < 0.0, &digits, exp, true)
    } else {
        fmt_f(f < 0.0, &digits, exp)
    }
}

/// `strconv.Quote`.
pub(crate) fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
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
            c if c.is_control() => {
                if (c as u32) < 0x10000 {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                } else {
                    out.push_str(&format!("\\U{:08x}", c as u32))
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `json.Marshal` of a decoded value (map keys sorted, HTML-escaped strings,
/// Go float formatting).
fn go_json(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => match n.as_i64() {
            Some(i) => i.to_string(),
            None => go_json_f64(n.as_f64().unwrap_or(0.0)),
        },
        Value::String(s) => go_json_str(s),
        Value::Array(a) => {
            let items: Vec<String> = a.iter().map(go_json).collect();
            format!("[{}]", items.join(","))
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let items: Vec<String> = keys
                .iter()
                .map(|k| format!("{}:{}", go_json_str(k), go_json(&m[*k])))
                .collect();
            format!("{{{}}}", items.join(","))
        }
    }
}

fn go_json_str(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// `fmt.Sprintf("%v", x)` for a decoded JSON value.
fn go_sprint_v(v: &Value) -> String {
    match v {
        Value::Null => "<nil>".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => match n.as_i64() {
            Some(i) => i.to_string(),
            None => go_fmt_v_f64(n.as_f64().unwrap_or(0.0)),
        },
        Value::String(s) => s.clone(),
        Value::Array(a) => {
            let items: Vec<String> = a.iter().map(go_sprint_v).collect();
            format!("[{}]", items.join(" "))
        }
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let items: Vec<String> = keys
                .iter()
                .map(|k| format!("{}:{}", k, go_sprint_v(&m[*k])))
                .collect();
            format!("map[{}]", items.join(" "))
        }
    }
}

// ---------------------------------------------------------------------------
// errors (kube-openapi pkg/validation/errors/schema.go)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Code {
    Composite,
    InvalidType,
    Required,
    TooLong,
    TooShort,
    Pattern,
    Enum,
    MultipleOf,
    Max,
    Min,
    Unique,
    MaxItems,
    MinItems,
    TooFewProperties,
    TooManyProperties,
    UnallowedProperty,
    MultipleOfMustBePositive,
}

/// What `err.Value` held. `Absent` is Go's nil `interface{}`.
#[derive(Clone, Debug)]
enum Val {
    Absent,
    Data(Value),
    Str(String),
    Int(i64),
    Float(f64),
}

#[derive(Clone, Debug)]
struct OaError {
    /// False for `errors.New(CompositeErrorCode, ...)` (an `apiError`, not a
    /// `*errors.Validation`).
    validation: bool,
    name: String,
    code: Code,
    value: Val,
    valid: Option<i64>,
    values: Vec<Value>,
    message: String,
}

impl OaError {
    fn v(code: Code, name: &str, value: Val, valid: Option<i64>, message: String) -> Self {
        Self {
            validation: true,
            name: name.to_string(),
            code,
            value,
            valid,
            values: Vec::new(),
            message,
        }
    }
    fn composite(message: String) -> Self {
        Self {
            validation: false,
            name: String::new(),
            code: Code::Composite,
            value: Val::Absent,
            valid: None,
            values: Vec::new(),
            message,
        }
    }
}

const IN: &str = "body";

fn invalid_type_with_data(name: &str, type_name: &str, value: &str) -> OaError {
    OaError::v(
        Code::InvalidType,
        name,
        Val::Str(value.to_string()),
        None,
        format!(
            "{name} in {IN} must be of type {type_name}: {}",
            go_quote(value)
        ),
    )
}

fn invalid_type_name(type_name: &str) -> OaError {
    OaError::v(
        Code::InvalidType,
        "",
        Val::Str(type_name.to_string()),
        None,
        format!("{type_name} is an invalid type name"),
    )
}

fn required_err(name: &str) -> OaError {
    OaError::v(
        Code::Required,
        name,
        Val::Absent,
        None,
        format!("{name} in {IN} is required"),
    )
}

fn max_msg(name: &str, max: &str, exclusive: bool) -> String {
    if exclusive {
        format!("{name} in {IN} should be less than {max}")
    } else {
        format!("{name} in {IN} should be less than or equal to {max}")
    }
}

fn min_msg(name: &str, min: &str, exclusive: bool) -> String {
    if exclusive {
        format!("{name} in {IN} should be greater than {min}")
    } else {
        format!("{name} in {IN} should be greater than or equal to {min}")
    }
}

// ---------------------------------------------------------------------------
// Result (validate/result.go)
// ---------------------------------------------------------------------------

#[derive(Default, Clone, Debug)]
struct Res {
    errors: Vec<OaError>,
    match_count: i64,
}

impl Res {
    fn merge(&mut self, other: Res) {
        for e in other.errors {
            self.add_error(e);
        }
        self.match_count += other.match_count;
    }
    /// `AddErrors`: messages are kept unique.
    fn add_error(&mut self, e: OaError) {
        if !self.errors.iter().any(|x| x.message == e.message) {
            self.errors.push(e);
        }
    }
    fn is_valid(&self) -> bool {
        self.errors.is_empty()
    }
    fn s_err(e: OaError) -> Res {
        Res {
            errors: vec![e],
            match_count: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// Effective schema (ConvertJSONSchemaPropsWithPostProcess)
// ---------------------------------------------------------------------------

/// `StripUnsupportedFormatsPostProcessorForVersion(1.35)`: the formats
/// supported at 1.35, compared after `-` removal.
fn supported_format(format: &str) -> bool {
    let normalized = format.replace('-', "");
    matches!(
        normalized.as_str(),
        "bsonobjectid"
            | "uri"
            | "email"
            | "hostname"
            | "ipv4"
            | "ipv6"
            | "cidr"
            | "mac"
            | "uuid"
            | "uuid3"
            | "uuid4"
            | "uuid5"
            | "isbn"
            | "isbn10"
            | "isbn13"
            | "creditcard"
            | "ssn"
            | "hexcolor"
            | "rgbcolor"
            | "byte"
            | "password"
            | "date"
            | "duration"
            | "datetime"
            | "k8sshortname"
            | "k8slongname"
    )
}

fn eff_format(s: &JSONSchemaProps) -> &str {
    match s.format.as_deref() {
        Some(f) if !f.is_empty() && supported_format(f) => f,
        _ => "",
    }
}

/// `out.Type` after conversion: `x-kubernetes-int-or-string` forces
/// `[integer, string]`.
fn eff_types(s: &JSONSchemaProps) -> Vec<&str> {
    if s.x_kubernetes_int_or_string == Some(true) {
        return vec!["integer", "string"];
    }
    match s.type_.as_deref() {
        Some(t) if !t.is_empty() => vec![t],
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Validators
// ---------------------------------------------------------------------------

/// `SchemaValidator.Validate`.
fn validate(schema: &JSONSchemaProps, path: &str, data: &Value, ctx: Ctx<'_>) -> Res {
    let mut result = Res::default();
    let kind = kind_of(data);
    if kind == Kind::Nil {
        result.merge(type_validate(schema, path, data));
        result.merge(common_validate(schema, path, data));
        return result;
    }
    // validators: type, props, string, format, number, slice, common, object
    if type_applies(schema) {
        result.merge(type_validate(schema, path, data));
        result.match_count += 1;
    }
    result.merge(props_validate(schema, path, data, ctx));
    result.match_count += 1;
    if kind == Kind::Str {
        result.merge(string_validate(schema, path, data));
        result.match_count += 1;
    }
    if kind == Kind::Str && known_format(eff_format(schema)).is_some() {
        result.merge(format_validate(schema, path, data));
        result.match_count += 1;
    }
    if kind == Kind::Int || kind == Kind::Float {
        result.merge(number_validate(schema, path, data));
        result.match_count += 1;
    }
    if kind == Kind::Slice {
        result.merge(slice_validate(schema, path, data, ctx));
        result.match_count += 1;
    }
    result.merge(common_validate(schema, path, data));
    result.match_count += 1;
    if kind == Kind::Map {
        result.merge(object_validate(schema, path, data, ctx));
        result.match_count += 1;
    }
    result.match_count += 1;
    result
}

fn type_applies(s: &JSONSchemaProps) -> bool {
    !eff_types(s).is_empty() || !eff_format(s).is_empty()
}

/// `swag.IsFloat64AJSONInteger`.
fn is_float64_a_json_integer(f: f64) -> bool {
    const MAX: f64 = 9007199254740991.0;
    const EPSILON: f64 = 1e-9;
    if f.is_nan() || f.is_infinite() || f < -MAX || f > MAX {
        return false;
    }
    let fa = f.abs();
    let g = if f < 0.0 {
        (f as i64) as u64 as f64
    } else {
        (f as u64) as f64
    };
    let ga = g.abs();
    let diff = (f - g).abs();
    if f == g {
        return true;
    }
    if f == (f as i64) as f64 || f == (f as u64) as f64 {
        return true;
    }
    if f == 0.0 || g == 0.0 || diff < f64::from_bits(1) {
        return diff < EPSILON * f64::from_bits(1);
    }
    diff / (fa + ga).min(f64::MAX) < EPSILON
}

fn type_validate(schema: &JSONSchemaProps, path: &str, data: &Value) -> Res {
    let types = eff_types(schema);
    let format = eff_format(schema);
    let nullable = schema.nullable.unwrap_or(false);
    let mut result = Res {
        match_count: 1,
        ..Res::default()
    };
    let kind = kind_of(data);
    if kind == Kind::Nil {
        if !types.is_empty() && !types.contains(&"null") && !nullable {
            return Res::s_err(invalid_type_with_data(path, &types.join(","), "null"));
        }
        return result;
    }
    let (sch_type, dfmt) = match kind {
        Kind::Bool => ("boolean", ""),
        Kind::Str => ("string", ""),
        Kind::Int => ("integer", "int64"),
        Kind::Float => ("number", "float64"),
        Kind::Slice => ("array", ""),
        Kind::Map => ("object", ""),
        Kind::Nil => unreachable!(),
    };
    let is_lower_int = format == "int64" && dfmt == "int32";
    let is_lower_float = format == "float64" && dfmt == "float32";
    let is_float_int = sch_type == "number"
        && is_float64_a_json_integer(as_f64(data))
        && types.contains(&"integer");
    let is_int_float = sch_type == "integer" && types.contains(&"number");
    if kind != Kind::Str
        && kind != Kind::Slice
        && !format.is_empty()
        && !(types.contains(&sch_type)
            || dfmt == format
            || is_float_int
            || is_int_float
            || is_lower_int
            || is_lower_float)
    {
        return Res::s_err(invalid_type_with_data(path, format, dfmt));
    }
    if !(types.contains(&"number") || types.contains(&"integer"))
        && !format.is_empty()
        && (kind == Kind::Str || kind == Kind::Slice)
    {
        return result;
    }
    if !(types.contains(&sch_type) || is_float_int || is_int_float) {
        return Res::s_err(invalid_type_with_data(path, &types.join(","), sch_type));
    }
    result.match_count = 1;
    result
}

/// `basicCommonValidator.Validate`: enum membership with Go's
/// `reflect` `ConvertibleTo` + `DeepEqual` comparison.
fn common_validate(schema: &JSONSchemaProps, path: &str, data: &Value) -> Res {
    let Some(enum_values) = schema.enum_.as_ref().filter(|e| !e.is_empty()) else {
        return Res::default();
    };
    for ev in enum_values {
        if enum_equal(data, ev) {
            return Res::default();
        }
    }
    let mut e = OaError::v(
        Code::Enum,
        path,
        match data {
            Value::Null => Val::Absent,
            other => Val::Data(other.clone()),
        },
        None,
        format!(
            "{path} in {IN} should be one of [{}]",
            enum_values
                .iter()
                .map(go_sprint_v)
                .collect::<Vec<_>>()
                .join(" ")
        ),
    );
    e.values = enum_values.clone();
    Res::s_err(e)
}

fn enum_equal(data: &Value, ev: &Value) -> bool {
    if ev.is_null() {
        return false; // actualType == nil: skipped
    }
    match (data, ev) {
        (Value::Null, _) => false,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::String(a), Value::String(b)) => a == b,
        // `expectedValue.Convert(actualType)`: enum values decode (apimachinery
        // json) as int64 when integral and float64 otherwise, and the data is
        // converted to the enum value's type first, so a float64 data value is
        // truncated when compared with an int64 enum value (`1.5` matches `1`).
        (Value::Number(a), Value::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(x), Some(y)) => x == y,
            (Some(x), None) => Some(x as f64) == b.as_f64(),
            (None, Some(y)) => a.as_f64().map(|f| f as i64) == Some(y),
            (None, None) => a.as_f64() == b.as_f64(),
        },
        // int64 -> string conversion yields the code point's UTF-8.
        (Value::Number(n), Value::String(s)) => match n.as_i64() {
            Some(i) => {
                let c = u32::try_from(i)
                    .ok()
                    .and_then(char::from_u32)
                    .unwrap_or('\u{FFFD}');
                s.chars().count() == 1 && s.starts_with(c)
            }
            None => false,
        },
        (Value::Array(a), Value::Array(b)) => a == b,
        (Value::Object(a), Value::Object(b)) => a == b,
        _ => false,
    }
}

fn string_validate(schema: &JSONSchemaProps, path: &str, data: &Value) -> Res {
    let Value::String(s) = data else {
        return Res::default();
    };
    let runes = s.chars().count() as i64;
    if let Some(max) = schema.max_length {
        if runes > max {
            return Res::s_err(OaError::v(
                Code::TooLong,
                path,
                Val::Str(s.clone()),
                Some(max),
                format!("{path} in {IN} should be at most {max} chars long"),
            ));
        }
    }
    if let Some(min) = schema.min_length {
        if runes < min {
            return Res::s_err(OaError::v(
                Code::TooShort,
                path,
                Val::Str(s.clone()),
                Some(min),
                format!("{path} in {IN} should be at least {min} chars long"),
            ));
        }
    }
    if let Some(pattern) = schema.pattern.as_deref().filter(|p| !p.is_empty()) {
        let fail = |shown: String| {
            Res::s_err(OaError::v(
                Code::Pattern,
                path,
                Val::Str(s.clone()),
                None,
                format!("{path} in {IN} should match '{shown}'"),
            ))
        };
        if let Err(e) = crate::validation::go_regexp::compile(pattern) {
            return fail(format!("{pattern}, but pattern is invalid: {e}"));
        }
        match crate::schema_validation::compile_regex_cached(pattern) {
            Ok(re) => {
                if !re.is_match(s) {
                    return fail(pattern.to_string());
                }
            }
            Err(e) => return fail(format!("{pattern}, but pattern is invalid: {e}")),
        }
    }
    Res::default()
}

fn format_validate(schema: &JSONSchemaProps, path: &str, data: &Value) -> Res {
    let Value::String(s) = data else {
        return Res::default();
    };
    let format = eff_format(schema);
    let Some(check) = known_format(format) else {
        return Res::s_err(invalid_type_name(format));
    };
    if !check(s) {
        return Res::s_err(invalid_type_with_data(path, format, s));
    }
    Res::default()
}

fn number_validate(schema: &JSONSchemaProps, path: &str, data: &Value) -> Res {
    let mut res = Res::default();
    let mut r_multiple = Res::default();
    let mut r_min = Res::default();
    let mut r_max = Res::default();
    let is_int = kind_of(data) == Kind::Int;
    let iv = data.as_i64().unwrap_or(0);
    let fv = as_f64(data);

    if let Some(factor) = schema.multiple_of {
        if is_int {
            let f = factor as i64;
            if f <= 0 {
                r_multiple.add_error(OaError::v(
                    Code::MultipleOfMustBePositive,
                    path,
                    Val::Int(f),
                    None,
                    format!("factor MultipleOf declared for {path} must be positive: {f}"),
                ));
            } else {
                let mult = iv.wrapping_div(f);
                if mult.wrapping_mul(f) != iv {
                    r_multiple.add_error(OaError::v(
                        Code::MultipleOf,
                        path,
                        Val::Int(iv),
                        None,
                        format!("{path} in {IN} should be a multiple of {f}"),
                    ));
                }
            }
        } else if factor <= 0.0 {
            r_multiple.add_error(OaError::v(
                Code::MultipleOfMustBePositive,
                path,
                Val::Float(factor),
                None,
                format!(
                    "factor MultipleOf declared for {path} must be positive: {}",
                    go_fmt_v_f64(factor)
                ),
            ));
        } else {
            let mult = if factor < 1.0 {
                1.0 / factor * fv
            } else {
                fv / factor
            };
            if !is_float64_a_json_integer(mult) {
                r_multiple.add_error(OaError::v(
                    Code::MultipleOf,
                    path,
                    Val::Float(fv),
                    None,
                    format!(
                        "{path} in {IN} should be a multiple of {}",
                        go_fmt_v_f64(factor)
                    ),
                ));
            }
        }
    }
    if let Some(max) = schema.maximum {
        let excl = schema.exclusive_maximum.unwrap_or(false);
        if is_int {
            let m = max as i64;
            if (!excl && iv > m) || (excl && iv >= m) {
                r_max.add_error(OaError::v(
                    Code::Max,
                    path,
                    Val::Int(iv),
                    None,
                    max_msg(path, &m.to_string(), excl),
                ));
            }
        } else if (!excl && fv > max) || (excl && fv >= max) {
            r_max.add_error(OaError::v(
                Code::Max,
                path,
                Val::Float(fv),
                None,
                max_msg(path, &go_fmt_v_f64(max), excl),
            ));
        }
    }
    if let Some(min) = schema.minimum {
        let excl = schema.exclusive_minimum.unwrap_or(false);
        if is_int {
            let m = min as i64;
            if (!excl && iv < m) || (excl && iv <= m) {
                r_min.add_error(OaError::v(
                    Code::Min,
                    path,
                    Val::Int(iv),
                    None,
                    min_msg(path, &m.to_string(), excl),
                ));
            }
        } else if (!excl && fv < min) || (excl && fv <= min) {
            r_min.add_error(OaError::v(
                Code::Min,
                path,
                Val::Float(fv),
                None,
                min_msg(path, &go_fmt_v_f64(min), excl),
            ));
        }
    }
    res.merge(r_multiple);
    res.merge(r_min);
    res.merge(r_max);
    res.match_count += 1;
    res
}

fn slice_validate(schema: &JSONSchemaProps, path: &str, data: &Value, ctx: Ctx<'_>) -> Res {
    let mut result = Res::default();
    let Value::Array(arr) = data else {
        return result;
    };
    let size = arr.len();
    let items = schema.items.as_deref();
    if let Some(JSONSchemaPropsOrArray::Schema(item)) = items {
        for (i, v) in arr.iter().enumerate() {
            result.merge(index_validate(ctx, i, item, &format!("{path}[{i}]"), v));
        }
    }
    let mut items_size = 0;
    if let Some(JSONSchemaPropsOrArray::Schemas(list)) = items {
        if !list.is_empty() {
            items_size = list.len();
            for (i, s) in list.iter().enumerate() {
                if arr.len() <= i {
                    break;
                }
                result.merge(index_validate(ctx, i, s, &format!("{path}[{i}]"), &arr[i]));
            }
        }
    }
    if let Some(additional) = schema.additional_items.as_deref() {
        if items_size < size {
            let allows = !matches!(additional, JSONSchemaPropsOrBool::Bool(false));
            let tuple = matches!(items, Some(JSONSchemaPropsOrArray::Schemas(l)) if !l.is_empty());
            if tuple && !allows {
                result.add_error(OaError::composite(
                    "array doesn't allow for additional items".into(),
                ));
            }
            if let JSONSchemaPropsOrBool::Schema(extra) = additional {
                // Upstream's loop bound is `size-itemsSize+1` (kept as is).
                let end = (size as i64 - items_size as i64 + 1).max(0) as usize;
                for (i, v) in arr.iter().enumerate().take(end).skip(items_size) {
                    result.merge(index_validate(ctx, i, extra, &format!("{path}[{i}]"), v));
                }
            }
        }
    }
    if let Some(min) = schema.min_items {
        if (size as i64) < min {
            result.add_error(OaError::v(
                Code::MinItems,
                path,
                Val::Int(size as i64),
                Some(min),
                format!("{path} in {IN} should have at least {min} items"),
            ));
        }
    }
    if let Some(max) = schema.max_items {
        if (size as i64) > max {
            result.add_error(OaError::v(
                Code::MaxItems,
                path,
                Val::Int(size as i64),
                Some(max),
                format!("{path} in {IN} should have at most {max} items"),
            ));
        }
    }
    if schema.unique_items == Some(true) {
        let mut unique: Vec<&Value> = Vec::new();
        for v in arr {
            if unique.contains(&v) {
                result.add_error(OaError::v(
                    Code::Unique,
                    path,
                    Val::Absent,
                    None,
                    format!("{path} in {IN} shouldn't contain duplicates"),
                ));
                break;
            }
            unique.push(v);
        }
    }
    result.match_count += 1;
    result
}

fn go_regex_matches(pattern: &str, s: &str) -> bool {
    // `regexp.MatchString` ignores a pattern that does not compile.
    crate::schema_validation::compile_regex_cached(pattern)
        .map(|re| re.is_match(s))
        .unwrap_or(false)
}

fn object_validate(schema: &JSONSchemaProps, path: &str, data: &Value, ctx: Ctx<'_>) -> Res {
    let Value::Object(val) = data else {
        return Res::default();
    };
    let num_keys = val.len() as i64;
    let mut res = Res::default();
    let props = schema.properties.as_ref();
    let pattern_props = schema.pattern_properties.as_ref();

    if let Some(min) = schema.min_properties {
        if num_keys < min {
            res.add_error(OaError::v(
                Code::TooFewProperties,
                path,
                Val::Int(num_keys),
                Some(min),
                format!("{path} in {IN} should have at least {min} properties"),
            ));
        }
    }
    if let Some(max) = schema.max_properties {
        if num_keys > max {
            res.add_error(OaError::v(
                Code::TooManyProperties,
                path,
                Val::Int(num_keys),
                Some(max),
                format!("{path} in {IN} should have at most {max} properties"),
            ));
        }
    }

    let additional = schema.additional_properties.as_deref();
    let forbids = matches!(additional, Some(JSONSchemaPropsOrBool::Bool(false)));
    if forbids {
        for k in val.keys() {
            let regular = props.is_some_and(|p| p.contains_key(k));
            let matched =
                pattern_props.is_some_and(|pp| pp.keys().any(|pk| go_regex_matches(pk, k)));
            if !regular && !matched {
                res.add_error(OaError::v(
                    Code::UnallowedProperty,
                    path,
                    Val::Str(k.clone()),
                    None,
                    format!("{path}.{k} in {IN} is a forbidden property"),
                ));
            }
        }
    } else {
        for (key, value) in val {
            let regular = props.is_some_and(|p| p.contains_key(key));
            let mut matched = false;
            if let Some(pp) = pattern_props {
                for (k, sch) in pp {
                    if go_regex_matches(k, key) {
                        matched = true;
                        res.merge(field_validate(
                            ctx,
                            key,
                            sch,
                            &format!("{path}.{key}"),
                            value,
                        ));
                    }
                }
            }
            if !(regular || matched) {
                if let Some(JSONSchemaPropsOrBool::Schema(extra)) = additional {
                    res.merge(field_validate(
                        ctx,
                        key,
                        extra,
                        &format!("{path}.{key}"),
                        value,
                    ));
                }
            }
        }
    }

    if let Some(props) = props {
        for (name, sch) in props {
            let r_name = if path.is_empty() {
                name.clone()
            } else {
                format!("{path}.{name}")
            };
            if let Some(v) = val.get(name) {
                res.merge(field_validate(ctx, name, sch, &r_name, v));
            }
        }
    }
    if let Some(required) = schema.required.as_ref() {
        for k in required {
            if !val.contains_key(k) {
                res.add_error(required_err(&format!("{path}.{k}")));
            }
        }
    }
    if let Some(pp) = pattern_props {
        for (key, value) in val {
            let regular = props.is_some_and(|p| p.contains_key(key));
            let mut matched = false;
            let mut patterns = Vec::new();
            for k in pp.keys() {
                if go_regex_matches(k, key) {
                    matched = true;
                    patterns.push(k);
                }
            }
            if !regular && matched {
                for pname in patterns {
                    if let Some(v) = pp.get(pname) {
                        res.merge(field_validate(ctx, key, v, &format!("{path}.{key}"), value));
                    }
                }
            }
        }
    }
    res
}

fn props_validate(schema: &JSONSchemaProps, path: &str, data: &Value, ctx: Ctx<'_>) -> Res {
    let mut main = Res::default();
    let any_of = schema.any_of.as_deref().unwrap_or(&[]);
    let one_of = schema.one_of.as_deref().unwrap_or(&[]);
    let all_of = schema.all_of.as_deref().unwrap_or(&[]);

    if !any_of.is_empty() {
        let mut best: Option<Res> = None;
        let mut first_success: Option<Res> = None;
        let mut succeeded = false;
        for sub in any_of {
            let result = validate(sub, path, data, ctx);
            if result.is_valid() {
                best = None;
                succeeded = true;
                if first_success.is_none() {
                    first_success = Some(result);
                }
                break;
            }
            if best
                .as_ref()
                .is_none_or(|b| result.match_count > b.match_count)
            {
                best = Some(result);
            }
        }
        if !succeeded {
            main.add_error(OaError::composite(format!(
                "{} must validate at least one schema (anyOf)",
                go_quote(path)
            )));
        }
        if let Some(b) = best {
            main.merge(b);
        } else if let Some(f) = first_success {
            main.merge(f);
        }
    }

    if !one_of.is_empty() {
        let mut best: Option<Res> = None;
        let mut first_success: Option<Res> = None;
        let mut validated = 0;
        for sub in one_of {
            let result = validate(sub, path, data, ctx);
            if result.is_valid() {
                validated += 1;
                best = None;
                if first_success.is_none() {
                    first_success = Some(result);
                }
                continue;
            }
            if validated == 0
                && best
                    .as_ref()
                    .is_none_or(|b| result.match_count > b.match_count)
            {
                best = Some(result);
            }
        }
        if validated != 1 {
            let additional = if validated == 0 {
                "Found none valid".to_string()
            } else {
                format!("Found {validated} valid alternatives")
            };
            main.add_error(OaError::composite(format!(
                "{} must validate one and only one schema (oneOf). {additional}",
                go_quote(path)
            )));
            if let Some(b) = best {
                main.merge(b);
            }
        } else if let Some(f) = first_success {
            main.merge(f);
        }
    }

    if !all_of.is_empty() {
        let mut validated = 0;
        for sub in all_of {
            let result = validate(sub, path, data, ctx);
            if result.is_valid() {
                validated += 1;
            }
            main.merge(result);
        }
        if validated != all_of.len() {
            let additional = if validated == 0 {
                ". None validated"
            } else {
                ""
            };
            main.add_error(OaError::composite(format!(
                "{} must validate all the schemas (allOf){additional}",
                go_quote(path)
            )));
        }
    }

    if let Some(not) = schema.not.as_deref() {
        if validate(not, path, data, ctx).is_valid() {
            main.add_error(OaError::composite(format!(
                "{} must not validate the schema (not)",
                go_quote(path)
            )));
        }
    }

    if let (Some(deps), Value::Object(obj)) = (schema.dependencies.as_ref(), data) {
        for key in obj.keys() {
            match deps.get(key) {
                Some(JSONSchemaPropsOrStringArray::Schema(s)) => {
                    main.merge(validate(s, &format!("{path}.{key}"), data, None));
                }
                Some(JSONSchemaPropsOrStringArray::Strings(props)) => {
                    for dep in props {
                        if !obj.contains_key(dep) {
                            main.add_error(OaError::composite(format!(
                                "{} has a dependency on {dep}",
                                go_quote(path)
                            )));
                        }
                    }
                }
                None => {}
            }
        }
    }

    main.match_count += 1;
    main
}

// ---------------------------------------------------------------------------
// Ratcheting (apiextensions-apiserver `validation/ratcheting.go`)
// ---------------------------------------------------------------------------

/// The `validate.Option` a `ratchetingValueValidator` injects into the
/// `SchemaValidator` it runs (`getValidateOption`): sub-property and
/// sub-index validators come from the node's `SubPropertyValidator` /
/// `SubIndexValidator`. `None` is the default option set (plain validators
/// all the way down, as `SchemaValidatorOptions.Options()` returns nothing).
#[derive(Clone, Copy)]
struct Opts<'a> {
    corr: Corr<'a>,
    /// `ratchetingValueValidator.path == ""` (only the root).
    root: bool,
}

type Ctx<'a> = Option<Opts<'a>>;

/// `ratchetingValueValidator.Validate`: run the validator with this node's
/// options, then ratchet: an invalid result whose value equals its old value
/// keeps only its match count (`MergeAsWarnings` into an empty `Result`).
fn ratchet_validate(corr: Corr<'_>, schema: &JSONSchemaProps, path: &str) -> Res {
    let ctx = Some(Opts {
        corr,
        root: path.is_empty(),
    });
    let res = validate(schema, path, corr.new, ctx);
    if res.is_valid() {
        return res;
    }
    if corr.deep_equal() {
        return Res {
            errors: Vec::new(),
            match_count: res.match_count,
        };
    }
    res
}

/// `Options.NewValidatorForField` (`SubPropertyValidator`): a ratcheting
/// child when the old value correlates, a plain validator otherwise. The root
/// object's `kind`/`apiVersion` are never ratcheted.
fn field_validate(
    ctx: Ctx<'_>,
    field: &str,
    schema: &JSONSchemaProps,
    path: &str,
    data: &Value,
) -> Res {
    let Some(r) = ctx else {
        return validate(schema, path, data, None);
    };
    let child = r.corr.key(field);
    match child {
        Some(c) if !(r.root && (field == "kind" || field == "apiVersion")) => {
            ratchet_validate(c, schema, path)
        }
        _ => validate(schema, path, data, None),
    }
}

/// `Options.NewValidatorForIndex` (`SubIndexValidator`).
fn index_validate(
    ctx: Ctx<'_>,
    i: usize,
    schema: &JSONSchemaProps,
    path: &str,
    data: &Value,
) -> Res {
    let Some(r) = ctx else {
        return validate(schema, path, data, None);
    };
    match r.corr.index(i) {
        Some(c) => ratchet_validate(c, schema, path),
        None => validate(schema, path, data, None),
    }
}

/// `validation.ValidateCustomResourceUpdate(nil, new, old, validator,
/// WithRatcheting(NewCorrelatedObject(new, old, structural)))` with the
/// `CRDValidationRatcheting` gate on (beta, default true in 1.35): the full
/// error list, with errors on unchanged correlatable sub-trees dropped.
pub fn validate_custom_resource_update(
    schema: &JSONSchemaProps,
    custom_resource: &Value,
    old: &Value,
) -> Vec<FieldError> {
    let corr = Corr {
        schema,
        new: custom_resource,
        old,
    };
    let result = ratchet_validate(corr, schema, "");
    if result.is_valid() {
        return Vec::new();
    }
    to_field_errors(&Path::nil(), result)
}

// ---------------------------------------------------------------------------
// Result -> field.ErrorList (kubeOpenAPIResultToFieldErrors)
// ---------------------------------------------------------------------------

fn bad_value(v: &Val) -> BadValue {
    match v {
        Val::Absent => BadValue::String(String::new()),
        Val::Str(s) => BadValue::String(s.clone()),
        Val::Int(i) => BadValue::I64(*i),
        Val::Float(f) => BadValue::Marshaled(go_fmt_v_f64(*f)),
        Val::Data(d) => data_bad_value(d),
    }
}

fn data_bad_value(d: &Value) -> BadValue {
    match d {
        Value::Null => BadValue::Marshaled("null".into()),
        Value::Bool(b) => BadValue::Bool(*b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => BadValue::I64(i),
            None => BadValue::Marshaled(go_fmt_v_f64(n.as_f64().unwrap_or(0.0))),
        },
        Value::String(s) => BadValue::String(s.clone()),
        other => BadValue::Marshaled(go_json(other)),
    }
}

fn field_error(error_type: ErrorType, path: &Path, bad: BadValue, detail: String) -> FieldError {
    FieldError {
        error_type,
        field: path.to_string(),
        bad_value: bad,
        detail,
        origin: String::new(),
    }
}

fn to_field_errors(fld_path: &Path, result: Res) -> Vec<FieldError> {
    let mut all = Vec::new();
    for err in result.errors {
        if !err.validation {
            all.push(field_error(
                ErrorType::Invalid,
                fld_path,
                BadValue::String(String::new()),
                err.message,
            ));
            continue;
        }
        let err_path = if !err.name.is_empty() && err.name != "." {
            fld_path.child(err.name.strip_prefix('.').unwrap_or(&err.name))
        } else {
            fld_path.clone()
        };
        let fe = match err.code {
            Code::Required => FieldError::required(&err_path, ""),
            Code::Enum => {
                let values: Vec<String> = err
                    .values
                    .iter()
                    .map(|v| match v {
                        Value::String(s) => go_quote(s),
                        other => go_quote(&go_json(other)),
                    })
                    .collect();
                let detail = if values.is_empty() {
                    String::new()
                } else {
                    format!("supported values: {}", values.join(", "))
                };
                let bv = match &err.value {
                    Val::Absent => BadValue::Marshaled("null".into()),
                    other => bad_value(other),
                };
                field_error(ErrorType::NotSupported, &err_path, bv, detail)
            }
            Code::TooLong => {
                let max = err.valid.unwrap_or(-1);
                let detail = if max >= 0 {
                    let bs = if max == 1 { "byte" } else { "bytes" };
                    format!("may not be more than {max} {bs}")
                } else {
                    "value is too long".into()
                };
                field_error(ErrorType::TooLong, &err_path, BadValue::Omit, detail)
            }
            Code::MaxItems | Code::TooManyProperties => {
                let actual = match err.value {
                    Val::Int(i) => i,
                    _ => -1,
                };
                let max = err.valid.unwrap_or(-1);
                let detail = if max >= 0 {
                    let is = if max == 1 { "item" } else { "items" };
                    format!("must have at most {max} {is}")
                } else {
                    "has too many items".into()
                };
                let bv = if actual >= 0 {
                    BadValue::I64(actual)
                } else {
                    BadValue::Omit
                };
                field_error(ErrorType::TooMany, &err_path, bv, detail)
            }
            Code::InvalidType => field_error(
                ErrorType::TypeInvalid,
                &err_path,
                bad_value(&err.value),
                err.message,
            ),
            _ => field_error(
                ErrorType::Invalid,
                &err_path,
                bad_value(&err.value),
                err.message,
            ),
        };
        all.push(fe);
    }
    all
}

/// `validation.ValidateCustomResource(nil, customResource, validator)` with
/// `validator` built by `NewSchemaValidator(schema)`: the full error list.
/// `NoAdditionalItems`/`Pattern`/`Min` etc. all route through the default
/// `field.Invalid` arm exactly as upstream does.
pub fn validate_custom_resource(
    schema: &JSONSchemaProps,
    custom_resource: &Value,
) -> Vec<FieldError> {
    let result = validate(schema, "", custom_resource, None);
    if result.is_valid() {
        return Vec::new();
    }
    to_field_errors(&Path::nil(), result)
}

// ---------------------------------------------------------------------------
// strfmt registry (kube-openapi pkg/validation/strfmt)
// ---------------------------------------------------------------------------

type FormatFn = fn(&str) -> bool;

/// `Registry.ContainsName`: names are compared with `-` removed.
fn known_format(name: &str) -> Option<FormatFn> {
    if name.is_empty() {
        return None;
    }
    Some(match name.replace('-', "").as_str() {
        "bsonobjectid" => is_bson_object_id,
        "uri" => is_request_uri,
        "email" => is_email,
        "hostname" => is_hostname,
        "ipv4" => is_ipv4,
        "ipv6" => is_ipv6,
        "cidr" => is_cidr,
        "mac" => is_mac,
        "uuid" => |s| uuid_re(UUID).is_match(s),
        "uuid3" => |s| uuid_re(UUID3).is_match(s),
        "uuid4" => |s| uuid_re(UUID4).is_match(s),
        "uuid5" => |s| uuid_re(UUID5).is_match(s),
        "isbn" => |s| is_isbn(s, 10) || is_isbn(s, 13),
        "isbn10" => |s| is_isbn(s, 10),
        "isbn13" => |s| is_isbn(s, 13),
        "creditcard" => is_credit_card,
        "ssn" => is_ssn,
        "hexcolor" => |s| re(r"^#?([0-9a-fA-F]{3}|[0-9a-fA-F]{6})$").is_match(s),
        "rgbcolor" => |s| re(RGB).is_match(s),
        "byte" => |s| re(BASE64).is_match(s),
        "password" => |_| true,
        "date" => is_date,
        "datetime" => is_date_time,
        "duration" => is_duration,
        "k8sshortname" => |s| s.len() <= 63 && re(SHORT_NAME).is_match(s),
        "k8slongname" => |s| s.len() <= 253 && re(LONG_NAME).is_match(s),
        _ => return None,
    })
}

fn re(pattern: &'static str) -> regex::Regex {
    crate::schema_validation::compile_regex_cached(pattern).expect("static pattern")
}

const UUID: &str = r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}$";
const UUID3: &str = r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?3[0-9a-f]{3}-?[0-9a-f]{4}-?[0-9a-f]{12}$";
const UUID4: &str =
    r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?4[0-9a-f]{3}-?[89ab][0-9a-f]{3}-?[0-9a-f]{12}$";
const UUID5: &str =
    r"(?i)^[0-9a-f]{8}-?[0-9a-f]{4}-?5[0-9a-f]{3}-?[89ab][0-9a-f]{3}-?[0-9a-f]{12}$";
const HOSTNAME: &str = r"^([a-zA-Z0-9\p{S}\p{L}]((-?[a-zA-Z0-9\p{S}\p{L}]{0,62})?)|([a-zA-Z0-9\p{S}\p{L}](([a-zA-Z0-9-\p{S}\p{L}]{0,61}[a-zA-Z0-9\p{S}\p{L}])?)(\.)){1,}([a-zA-Z\p{L}]){2,63})$";
const RGB: &str = r"^rgb\(\s*(0|[1-9]\d?|1\d\d?|2[0-4]\d|25[0-5])\s*,\s*(0|[1-9]\d?|1\d\d?|2[0-4]\d|25[0-5])\s*,\s*(0|[1-9]\d?|1\d\d?|2[0-4]\d|25[0-5])\s*\)$";
const BASE64: &str =
    r"^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{4})$";
const CREDIT_CARD: &str = r"^(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|6(?:011|5[0-9][0-9])[0-9]{12}|3[47][0-9]{13}|3(?:0[0-5]|[68][0-9])[0-9]{11}|(?:2131|1800|35\d{3})\d{11})$";
const SHORT_NAME: &str = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$";
const LONG_NAME: &str = "^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$";

fn uuid_re(p: &'static str) -> regex::Regex {
    re(p)
}

fn is_bson_object_id(s: &str) -> bool {
    s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_request_uri(s: &str) -> bool {
    crate::cel_k8s_libs::parse_request_uri_ok(s)
}

fn is_email(s: &str) -> bool {
    crate::validation::gomail::parse_address_ok(s)
}

fn is_hostname(s: &str) -> bool {
    if !re(HOSTNAME).is_match(s) {
        return false;
    }
    if s.len() > 255 {
        return false;
    }
    s.split('.').all(|p| p.len() <= 63)
}

fn is_ipv4(s: &str) -> bool {
    crate::validation::service::parse_ip_sloppy(s).is_some() && s.contains('.')
}

fn is_ipv6(s: &str) -> bool {
    s.parse::<std::net::IpAddr>().is_ok() && s.contains(':')
}

fn is_cidr(s: &str) -> bool {
    crate::validation::service::parse_cidr_sloppy(s).is_some()
}

/// `xtoi2`: two hex digits, followed by `e` (or the end when `e == 0`).
fn xtoi2(s: &[u8], e: u8) -> Option<u8> {
    if s.len() > 2 && s[2] != e {
        return None;
    }
    if s.len() < 2 || !s[0].is_ascii_hexdigit() || !s[1].is_ascii_hexdigit() {
        return None;
    }
    let h = |b: u8| (b as char).to_digit(16).unwrap_or(0) as u8;
    Some(h(s[0]) * 16 + h(s[1]))
}

/// `net.ParseMAC`.
fn is_mac(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 14 {
        return false;
    }
    let n_ok = |n: usize| n == 6 || n == 8 || n == 20;
    if b[2] == b':' || b[2] == b'-' {
        if !(b.len() + 1).is_multiple_of(3) {
            return false;
        }
        let n = (b.len() + 1) / 3;
        if !n_ok(n) {
            return false;
        }
        let mut x = 0;
        for _ in 0..n {
            if xtoi2(&b[x..], b[2]).is_none() {
                return false;
            }
            x += 3;
        }
        true
    } else if b[4] == b'.' {
        if !(b.len() + 1).is_multiple_of(5) {
            return false;
        }
        let n = 2 * (b.len() + 1) / 5;
        if !n_ok(n) {
            return false;
        }
        let mut x = 0;
        let mut i = 0;
        while i < n {
            if xtoi2(&b[x..x + 2], 0).is_none() || xtoi2(&b[x + 2..], b[4]).is_none() {
                return false;
            }
            x += 5;
            i += 2;
        }
        true
    } else {
        false
    }
}

fn is_isbn(s: &str, version: u32) -> bool {
    let sanitized: String = s
        .chars()
        .filter(|c| !(c.is_whitespace() || *c == '-'))
        .collect();
    let b = sanitized.as_bytes();
    if version == 10 {
        if !re("^(?:[0-9]{9}X|[0-9]{10})$").is_match(&sanitized) {
            return false;
        }
        let mut checksum: i32 = 0;
        for (i, ch) in b.iter().take(9).enumerate() {
            checksum += (i as i32 + 1) * (*ch as i32 - '0' as i32);
        }
        if b[9] == b'X' {
            checksum += 100;
        } else {
            checksum += 10 * (b[9] as i32 - '0' as i32);
        }
        checksum % 11 == 0
    } else {
        if !re("^(?:[0-9]{13})$").is_match(&sanitized) {
            return false;
        }
        let factor = [1, 3];
        let mut checksum: i32 = 0;
        for (i, ch) in b.iter().take(12).enumerate() {
            checksum += factor[i % 2] * (*ch as i32 - '0' as i32);
        }
        (b[12] as i32 - '0' as i32) - ((10 - (checksum % 10)) % 10) == 0
    }
}

fn is_credit_card(s: &str) -> bool {
    let sanitized: String = s.chars().filter(|c| c.is_ascii_digit()).collect();
    if !re(CREDIT_CARD).is_match(&sanitized) {
        return false;
    }
    let mut sum: i64 = 0;
    let mut double = false;
    for ch in sanitized.bytes().rev() {
        let mut n = (ch - b'0') as i64;
        if double {
            n *= 2;
            if n >= 10 {
                sum += (n % 10) + 1;
            } else {
                sum += n;
            }
        } else {
            sum += n;
        }
        double = !double;
    }
    sum % 10 == 0
}

fn is_ssn(s: &str) -> bool {
    s.len() == 11 && re(r"^\d{3}[- ]?\d{2}[- ]?\d{4}$").is_match(s)
}

// -- time.Parse("2006-01-02") --------------------------------------------

fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let num = |r: &[u8]| -> Option<u32> {
        if r.iter().all(|c| c.is_ascii_digit()) {
            std::str::from_utf8(r).ok()?.parse().ok()
        } else {
            None
        }
    };
    let (Some(y), Some(m), Some(d)) = (num(&b[0..4]), num(&b[5..7]), num(&b[8..10])) else {
        return false;
    };
    if !(1..=12).contains(&m) {
        return false;
    }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if leap {
                29
            } else {
                28
            }
        }
    };
    (1..=days).contains(&d)
}

/// strfmt `IsDateTime`.
fn is_date_time(s: &str) -> bool {
    if s.len() < 4 {
        return false;
    }
    let lower = s.to_lowercase();
    let parts: Vec<&str> = lower.split('t').collect();
    if parts.len() < 2 || !is_date(parts[0]) {
        return false;
    }
    let rx = re(r"^([0-9]{2}):([0-9]{2}):([0-9]{2})(.[0-9]+)?(z|([+-][0-9]{2}:[0-9]{2}))$");
    let Some(m) = rx.captures(parts[1]) else {
        return false;
    };
    m[1] <= *"23" && m[2] <= *"59" && m[3] <= *"59"
}

// -- duration ---------------------------------------------------------------

const GO_MAX: u64 = 1 << 63;

fn leading_int(s: &[u8]) -> Option<(u64, &[u8])> {
    let mut x: u64 = 0;
    let mut i = 0;
    while i < s.len() && s[i].is_ascii_digit() {
        if x > GO_MAX / 10 {
            return None;
        }
        x = x * 10 + (s[i] - b'0') as u64;
        if x > GO_MAX {
            return None;
        }
        i += 1;
    }
    Some((x, &s[i..]))
}

fn leading_fraction(s: &[u8]) -> (u64, f64, &[u8]) {
    let mut x: u64 = 0;
    let mut scale = 1.0;
    let mut overflow = false;
    let mut i = 0;
    while i < s.len() && s[i].is_ascii_digit() {
        if !overflow {
            if x > (GO_MAX - 1) / 10 {
                overflow = true;
            } else {
                let y = x * 10 + (s[i] - b'0') as u64;
                if y > GO_MAX {
                    overflow = true;
                } else {
                    x = y;
                    scale *= 10.0;
                }
            }
        }
        i += 1;
    }
    (x, scale, &s[i..])
}

/// `time.ParseDuration`.
fn go_parse_duration(orig: &str) -> bool {
    let mut s = orig.as_bytes();
    let mut d: u64 = 0;
    let mut neg = false;
    if !s.is_empty() && (s[0] == b'-' || s[0] == b'+') {
        neg = s[0] == b'-';
        s = &s[1..];
    }
    if s == b"0" {
        return true;
    }
    if s.is_empty() {
        return false;
    }
    while !s.is_empty() {
        if !(s[0] == b'.' || s[0].is_ascii_digit()) {
            return false;
        }
        let pl = s.len();
        let Some((v0, rest)) = leading_int(s) else {
            return false;
        };
        let mut v = v0;
        s = rest;
        let pre = pl != s.len();
        let mut f = 0u64;
        let mut scale = 1.0;
        let mut post = false;
        if !s.is_empty() && s[0] == b'.' {
            s = &s[1..];
            let pl = s.len();
            let (ff, sc, rest) = leading_fraction(s);
            f = ff;
            scale = sc;
            s = rest;
            post = pl != s.len();
        }
        if !pre && !post {
            return false;
        }
        let mut i = 0;
        while i < s.len() && !(s[i] == b'.' || s[i].is_ascii_digit()) {
            i += 1;
        }
        if i == 0 {
            return false;
        }
        let unit_str = &s[..i];
        s = &s[i..];
        let unit: u64 = match std::str::from_utf8(unit_str).unwrap_or("") {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return false,
        };
        if v > GO_MAX / unit {
            return false;
        }
        v *= unit;
        if f > 0 {
            v += (f as f64 * (unit as f64 / scale)) as u64;
            if v > GO_MAX {
                return false;
            }
        }
        d += v;
        if d > GO_MAX {
            return false;
        }
    }
    if neg {
        return true;
    }
    d < GO_MAX
}

/// strfmt `ParseDuration` (validity only).
fn is_duration(s: &str) -> bool {
    if go_parse_duration(s) {
        return true;
    }
    let rx = re(r"(([0-9]+)[\t\n\x0c\r ]*([A-Za-z\x{b5}]+))");
    let groups: [&[&str]; 8] = [
        &["ns", "nano"],
        &["us", "\u{b5}s", "micro"],
        &["ms", "milli"],
        &["s", "sec"],
        &["m", "min"],
        &["h", "hr", "hour"],
        &["d", "day"],
        &["w", "wk", "week"],
    ];
    let mut ok = false;
    for m in rx.captures_iter(s) {
        if m[2].parse::<i64>().is_err() {
            return false;
        }
        let unit = m[3].trim().to_lowercase();
        for variants in groups {
            let last = variants.len() - 1;
            for (i, variant) in variants.iter().enumerate() {
                if (last == i && unit.starts_with(variant)) || variant.to_lowercase() == unit {
                    ok = true;
                }
            }
        }
    }
    ok
}
