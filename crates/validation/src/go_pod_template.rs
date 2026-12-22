//! The internal `core.PodTemplateSpec` as Kubernetes compares and prints it in
//! `spec.template: field is immutable` (`ValidateImmutableField`,
//! apimachinery/pkg/api/validation/objectmeta.go; `field.Error.ErrorBody`,
//! apimachinery/pkg/util/validation/field/errors.go:92-97).
//!
//! The internal type has no json tags, so `json.Marshal` prints Go field names
//! in declaration order, with zero values and `null`s. The field table,
//! including which v1 field each converts from (and
//! `Convert_v1_PodSpec_To_core_PodSpec`, pkg/apis/core/v1/conversion.go), is
//! generated from upstream's types by `conformance/oracle/gointernal`.

use std::collections::HashMap;

use chrono::{DateTime, SecondsFormat, Utc};
use kubernetes_rs_types::quantity::{wire, Quantity};
use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::{Map, Value};

#[derive(Deserialize)]
struct Schema {
    root: String,
    types: HashMap<String, Vec<Field>>,
}

#[derive(Deserialize)]
struct Field {
    /// The Go JSON key; empty for an embedded struct, whose fields are promoted.
    #[serde(rename = "k")]
    key: String,
    /// v1 wire names, first present wins; `^` reads the parent object, and an
    /// empty list the same object.
    #[serde(rename = "f")]
    from: Vec<String>,
    #[serde(rename = "t")]
    typ: Type,
    /// `omitempty`.
    #[serde(rename = "o", default)]
    omit: bool,
    /// `omitzero`.
    #[serde(rename = "z", default)]
    omit_zero: bool,
    /// A pointer the conversion always allocates.
    #[serde(rename = "a", default)]
    always: bool,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum Type {
    String,
    Bool,
    Int,
    Ptr {
        elem: Box<Type>,
    },
    List {
        elem: Box<Type>,
    },
    Map {
        elem: Box<Type>,
    },
    Struct {
        name: String,
    },
    Raw {
        zero: Value,
        /// The Go type, for types with their own `MarshalJSON`.
        #[serde(default)]
        name: std::string::String,
    },
}

// Parsed on the first rejected update only.
static SCHEMA: Lazy<Schema> = Lazy::new(|| {
    serde_json::from_str(include_str!("go_pod_template.json"))
        .expect("generated table is valid JSON")
});

#[derive(Default)]
struct Renderer {
    /// Render for comparison as `apiequality.Semantic.DeepEqual` does: empty
    /// slices and maps as `null`, and quantities by value, collected in
    /// `quantities` rather than printed (third_party/forked/golang/reflect,
    /// apimachinery/pkg/api/equality/semantic.go).
    semantic: bool,
    quantities: Vec<Quantity>,
}

/// `json.Marshal` of the internal form of a v1 `PodTemplateSpec`.
pub fn go_json(v1: &Value) -> String {
    // `json.Marshal` escapes these; they can only occur inside strings.
    render(v1, &mut Renderer::default())
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// Whether two v1 templates convert to semantically equal internal ones.
pub fn semantically_equal(a: &Value, b: &Value) -> bool {
    let semantic = |v1| {
        let mut renderer = Renderer {
            semantic: true,
            ..Renderer::default()
        };
        (render(v1, &mut renderer), renderer.quantities)
    };
    let ((a, qa), (b, qb)) = (semantic(a), semantic(b));
    a == b && qa.iter().zip(&qb).all(|(a, b)| a.cmp_value(b).is_eq())
}

fn render(v1: &Value, renderer: &mut Renderer) -> String {
    let mut out = String::new();
    renderer.structure(&SCHEMA.root, v1.as_object(), None, &mut out);
    out
}

fn parse_time(v: &Value) -> Option<DateTime<Utc>> {
    let parsed = DateTime::parse_from_rfc3339(v.as_str()?).ok()?;
    Some(parsed.with_timezone(&Utc))
}

/// Go's zero `time.Time`, midnight on 1 January of year 1.
fn is_zero_time(v: &Value) -> bool {
    parse_time(v)
        .is_some_and(|t| t.timestamp() == -62_135_596_800 && t.timestamp_subsec_nanos() == 0)
}

/// `metav1.Time.MarshalJSON` (apis/meta/v1/time.go): `null` when zero, else
/// RFC 3339 in UTC to the second. For comparison the nanoseconds stay, as
/// `a.UTC() == b.UTC()` sees them (equality/semantic.go).
fn time(raw: &Value, exact: bool, out: &mut String) {
    match parse_time(raw) {
        _ if is_zero_time(raw) => out.push_str("null"),
        Some(t) => {
            let precision = match exact {
                true => SecondsFormat::Nanos,
                false => SecondsFormat::Secs,
            };
            let text = t.to_rfc3339_opts(precision, true);
            out.push_str(&json(&Value::String(text)));
        }
        None => out.push_str(&json(raw)),
    }
}

fn json(v: &Value) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| "null".to_string())
}

impl Renderer {
    fn structure(
        &mut self,
        name: &str,
        object: Option<&Map<String, Value>>,
        parent: Option<&Map<String, Value>>,
        out: &mut String,
    ) {
        out.push('{');
        self.fields(name, object, parent, out);
        out.push('}');
    }

    fn fields(
        &mut self,
        name: &str,
        object: Option<&Map<String, Value>>,
        parent: Option<&Map<String, Value>>,
        out: &mut String,
    ) {
        for field in SCHEMA.types.get(name).into_iter().flatten() {
            let lookup = |from: &String| {
                let (source, wire) = match from.strip_prefix('^') {
                    Some(wire) => (parent, wire),
                    None => (object, from.as_str()),
                };
                source?.get(wire).filter(|v| !v.is_null())
            };
            // With an alias, the next name applies while the first is empty, not
            // only absent (`Convert_v1_PodSpec_To_core_PodSpec`).
            let has_alias = field.from.len() > 1;
            let value = field
                .from
                .iter()
                .filter_map(lookup)
                .find(|v| !(has_alias && v.as_str() == Some("")));
            // `omitzero`: absent, or written out as the zero time.
            if field.omit_zero && value.is_none_or(is_zero_time) {
                continue;
            }

            if field.key.is_empty() {
                if let Type::Struct { name } = &field.typ {
                    let inner = match field.from.is_empty() {
                        true => object,
                        false => value.and_then(Value::as_object),
                    };
                    self.fields(name, inner, parent, out);
                }
                continue;
            }

            let mut rendered = String::new();
            match &field.typ {
                // The conversion allocates it and moves fields of the
                // enclosing object into it.
                Type::Ptr { elem } if field.always => {
                    if let Type::Struct { name } = elem.as_ref() {
                        let inner = value.and_then(Value::as_object);
                        self.structure(name, inner, object, &mut rendered);
                    }
                }
                typ => self.value(typ, value, &mut rendered),
            }

            let empty = match &field.typ {
                // Only a nil pointer is empty, whatever it points at.
                Type::Ptr { .. } => value.is_none(),
                Type::Struct { .. } | Type::Raw { .. } => false,
                _ => ["\"\"", "false", "0", "null", "[]", "{}"].contains(&rendered.as_str()),
            };
            if field.omit && empty {
                continue;
            }
            if !out.ends_with('{') {
                out.push(',');
            }
            out.push_str(&json(&Value::String(field.key.clone())));
            out.push(':');
            out.push_str(&rendered);
        }
    }

    fn value(&mut self, typ: &Type, value: Option<&Value>, out: &mut String) {
        match typ {
            Type::String => out.push_str(&value.map_or_else(|| "\"\"".to_string(), json)),
            Type::Bool => out.push_str(&value.map_or_else(|| "false".to_string(), json)),
            Type::Int => out.push_str(&value.map_or_else(|| "0".to_string(), json)),
            Type::Raw { zero, name } => {
                let raw = value.unwrap_or(zero);
                match name.as_str() {
                    "resource.Quantity" => self.quantity(raw, out),
                    "v1.Time" => time(raw, self.semantic, out),
                    _ => out.push_str(&json(raw)),
                }
            }
            Type::Ptr { elem } => match value {
                Some(_) => self.value(elem, value, out),
                None => out.push_str("null"),
            },
            Type::Struct { name } => {
                self.structure(name, value.and_then(Value::as_object), None, out)
            }
            Type::List { elem } => match value.and_then(Value::as_array) {
                Some(items) if !(self.semantic && items.is_empty()) => {
                    out.push('[');
                    for (i, item) in items.iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        self.value(elem, Some(item), out);
                    }
                    out.push(']');
                }
                _ => out.push_str("null"),
            },
            Type::Map { elem } => match value.and_then(Value::as_object) {
                Some(entries) if !(self.semantic && entries.is_empty()) => {
                    let mut keys: Vec<&String> = entries.keys().collect();
                    keys.sort();
                    out.push('{');
                    for (i, key) in keys.into_iter().enumerate() {
                        if i > 0 {
                            out.push(',');
                        }
                        out.push_str(&json(&Value::String(key.clone())));
                        out.push(':');
                        self.value(elem, entries.get(key), out);
                    }
                    out.push('}');
                }
                _ => out.push_str("null"),
            },
        }
    }

    /// A quantity prints in its canonical form, as decoding leaves it.
    fn quantity(&mut self, raw: &Value, out: &mut String) {
        let text = raw
            .as_str()
            .map_or_else(|| raw.to_string(), ToString::to_string);
        let canonical = wire::canonicalize(&text);
        match Quantity::parse(&canonical) {
            Ok(quantity) if self.semantic => {
                self.quantities.push(quantity);
                out.push('q');
            }
            _ => out.push_str(&json(&Value::String(canonical))),
        }
    }
}
